# Issuance methodology

This document explains how cedar computes `cl_issuance_eth`, `eth_supply_eth`, and the APR fields in `daily_stats`. Understanding the methodology is important for interpreting the numbers correctly and for diagnosing any anomalies.

---

## Interval definition

Each row in `daily_stats` corresponds to a snapshot epoch `E` and covers the half-open interval `(E_prev, E]`, where `E_prev` is the preceding snapshot epoch. EL blocks are assigned to the interval if their slot falls within `(E_prev × 32, E × 32]`.

---

## CL issuance

CL issuance cannot be read directly from any API — there is no "total rewards paid" endpoint. Instead, cedar infers it from the change in total validator balances between consecutive snapshots, adjusted for principal flows.

The total balance tracked for issuance purposes is the sum of all nine granular balance columns in `cl_snapshots`:

```
total_balance = active_stake_gwei
              + active_exiting_gwei
              + active_slashed_gwei
              + below_min_activation_balance_gwei
              + pending_activation_gwei
              + pending_deposits_gwei
              + exited_unslashed_gwei
              + exited_slashed_gwei
              + pending_withdrawal_sweep_gwei
```

`withdrawal_done_gwei` is excluded because those validators carry a zero balance. `pending_partial_withdrawals_gwei` is excluded because it is a display-only overlay — those amounts are still counted in the validator balances above until the withdrawal sweep fires, so including them would double-count.

The issuance formula for the interval ending at epoch `E`:

```
cl_issuance_eth = (total_balance(E) - total_balance(E_prev)) / 1e9
                + withdrawals_eth_in_interval
                - deposits_eth_in_interval
```

**Intuition:**
- Deposits push balances up but are not issuance — subtract them.
- Withdrawals push balances down but are not penalties — add them back.
- What remains is genuine net reward/penalty issuance.

Deposits and withdrawals come from the `cl_transfers` table, aggregated over the interval's slot range.

The first snapshot row has `cl_issuance_eth = NULL` because there is no prior snapshot to diff against.

### Sweep-queue timing caveat

When the beacon state debits a validator's balance at their `withdrawable_epoch`, the funds enter `state.pending_withdrawals` and are swept to the EL over subsequent blocks (up to `MAX_PENDING_WITHDRAWALS_PER_PAYLOAD` per block). If a snapshot falls inside this window, the validator balance has already dropped but the EL withdrawal has not yet been recorded in `cl_transfers`. The resulting per-interval error equals `pending_sweep(E) − pending_sweep(E_prev)`, which telescopes to zero over any multi-interval window — so aggregate issuance is always correct.

---

## ETH total supply

Supply is accumulated from the anchor epoch outward in both directions:

**Forward** (anchor → present):
```
supply(E) = supply(E_prev)
          + pow_issuance_eth(E)
          + cl_issuance_eth(E)
          - el_burn_eth(E)
```

**Backward** (anchor → past):
```
supply(E_prev) = supply(E)
               - pow_issuance_eth(E)
               - cl_issuance_eth(E)
               + el_burn_eth(E)
```

If either `cl_issuance_eth` or the required EL block data is NULL for a given interval, supply propagation halts at that point and all further epochs in that direction remain NULL.

Supply is NULL for all epochs if no anchor has been set (`cedar set-supply-anchor`).

---

## Staking fraction

```
staking_fraction = active_stake_eth / eth_supply_eth
```

Note: only the *active* stake (not queues) is used in the denominator here, consistent with the definition used in the `daily_stats` chart. The chart's second line ("Active + queues") adds `entry_queue_eth` and `exit_queue_eth` separately.

`pending_partial_eth` is not added to the numerator — those funds are already counted within `active_stake_eth` until the withdrawal sweep removes them.

---

## APR calculations

APR fields are **instantaneous annualised rates** for the interval, not rolling averages. The annualisation factor uses the exact epoch-gap duration (derived from consensus-layer constants, not from stored timestamps, to avoid any timestamp offset errors):

```
interval_seconds = epoch_gap × 32 slots/epoch × 12 seconds/slot
interval_years   = interval_seconds / (365.25 × 86400)

cl_apr_validator = (cl_issuance_eth / active_stake_eth) / interval_years
el_apr_validator = (el_validator_income_eth / active_stake_eth) / interval_years
cl_apr_supply    = (cl_issuance_eth / eth_supply_eth) / interval_years
el_apr_supply    = (el_validator_income_eth / eth_supply_eth) / interval_years
```

APR fields are NULL if:
- The interval duration is zero or undefined
- `active_stake_eth` is zero or NULL
- The required input (`cl_issuance_eth`, `el_validator_income_eth`, `eth_supply_eth`) is NULL

---

## Issuance efficiency (`cl_issuance_pct`)

This field expresses CL issuance as a fraction of the theoretical maximum possible issuance for the interval, based on the Ethereum protocol's base reward formula:

```
max_issuance_eth = BASE_REWARD_FACTOR × isqrt(avg_active_gwei) × epoch_gap / 1e9
```

where `BASE_REWARD_FACTOR = 64` and `avg_active_gwei` is the average of `active_stake_gwei + active_exiting_gwei + active_slashed_gwei` at the start and end of the interval.

A value of 1.0 (100%) means validators earned the theoretical maximum; values below 1.0 indicate missed attestations, offline validators, or penalties. Values substantially below 1.0 (e.g. ~0.85) can indicate a network event such as a client bug affecting a large fraction of validators.

---

## Notes on the pre-Electra / post-Electra transition

The Electra hard fork (April 2025) changed how deposits enter the consensus layer. Before Electra, deposits were immediately assigned to validator indices with a future `activation_epoch`. After Electra, new deposits enter `state.pending_deposits` before being allocated to validator indices.

Cedar handles this by querying `pending_deposits` separately from the `/validators` endpoint and storing it in `pending_deposits_gwei`. This amount is included in `entry_queue_gwei` and in the total balance used for issuance calculations, ensuring continuity across the fork.
