# `cl_snapshots` — Column Reference

Each row represents a snapshot of the Ethereum beacon chain validator set at a given epoch. Columns track ETH at each stage of the validator lifecycle.

| Column | Kind | Validator status | Description |
|---|---|---|---|
| `epoch` | key | — | Beacon chain epoch number |
| `snapshot_timestamp` | — | — | UTC timestamp of the epoch's slot 0 |
| **Entry pipeline** | | | |
| `below_min_activation_balance_gwei` | granular | `pending_initialized` | Deposited but below the 32 ETH activation threshold |
| `pending_activation_gwei` | granular | `pending_queued` | Above threshold, queued and waiting for activation churn |
| `pending_deposits_gwei` | granular | — | Post-Electra deposits not yet entered into the validator registry (invisible to `/validators`; fetched separately) |
| `entry_queue_gwei` | **aggregate** | — | `below_min_activation_balance_gwei + pending_activation_gwei + pending_deposits_gwei` |
| **Active** | | | |
| `active_stake_gwei` | granular | `active_ongoing` | Earning rewards; the primary staking balance |
| `active_exiting_gwei` | granular | `active_exiting` | Voluntary exit initiated; still attesting until `exit_epoch` |
| `active_slashed_gwei` | granular | `active_slashed` | Slashed; serving penalty period until assigned `exit_epoch` |
| **Withdrawable** | | | |
| `exited_unslashed_gwei` | granular | `exited_unslashed` | Exited cleanly; awaiting EL sweep |
| `exited_slashed_gwei` | granular | `exited_slashed` | Slashed and exited; awaiting EL sweep (long delay: ~36 days) |
| `pending_withdrawal_sweep_gwei` | granular | `withdrawal_possible` | Principal sweep pending on the execution layer |
| **Side channel** | | | |
| `pending_partial_withdrawals_gwei` | granular | — | EIP-7002 partial withdrawal requests queued pre-debit. Display only — these amounts are still reflected in the validator balances above until `process_pending_partial_withdrawals` fires, so they are excluded from issuance calculations to avoid double-counting. |

## Notes

- `withdrawal_done` validators carry a zero balance and are safely ignored throughout.
- **`active_exiting_gwei` is granular, not an aggregate.** It covers voluntary exits only. The combined exit queue (voluntary + slashed) used in `daily_stats.exit_queue_eth` is computed at read time as `active_exiting_gwei + active_slashed_gwei`.
- **`entry_queue_gwei` is the only stored aggregate.** All other aggregates (e.g. total withdrawable, total active) are computed at query time from the granular columns.
- The total validator balance used for CL issuance calculations is the sum of all nine granular balance columns (all entries in the table above except `entry_queue_gwei` and `pending_partial_withdrawals_gwei`).
- **EIP-7251 consolidations** are not tracked here. A source validator's ETH is already counted in `active_stake_gwei`; consolidations represent an internal transfer, not a new lifecycle stage.
