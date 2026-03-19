# Database schema

Cedar stores all data in a single DuckDB file (default: `data/cedar.duckdb`). The schema is initialised automatically on first run.

---

## `mev_relay_proposer_payload_delivered`

One row per proposer payload delivered by an MEV relay. Populated from two sources:

- **xatu** parquet files (ethpandaops): the primary source, downloaded incrementally
- **Flashbots S3 dataset**: supplementary early coverage (Sep–Dec 2022)

| Column | Type | Description |
|--------|------|-------------|
| `slot` | BIGINT | Beacon chain slot |
| `epoch` | BIGINT | Beacon chain epoch |
| `relay_name` | VARCHAR | Name of the MEV relay |
| `block_number` | BIGINT | EL block number |
| `block_hash` | VARCHAR | EL block hash (used to join with `blocks`) |
| `builder_pubkey` | VARCHAR | Builder BLS public key |
| `proposer_pubkey` | VARCHAR | Proposer BLS public key |
| `proposer_fee_recipient` | VARCHAR | EL address that received the relay payment |
| `gas_limit` | BIGINT | Block gas limit |
| `gas_used` | BIGINT | Gas consumed |
| `value` | HUGEINT | Proposer payment in wei |
| `num_tx` | INTEGER | Number of transactions in the block |
| `slot_timestamp` | TIMESTAMPTZ | UTC timestamp of the slot |
| `event_date_time` | TIMESTAMPTZ | When the event was scraped by xatu |
| `source` | VARCHAR | `'xatu'` or `'flashbots'` |
| `file_date` | DATE | Date of the source file (used for incremental tracking) |

---

## `ingested_files`

Tracks which source files have been ingested to make incremental updates idempotent.

| Column | Type | Description |
|--------|------|-------------|
| `file_key` | VARCHAR PK | Logical file identifier (e.g. `xatu/2024/01/15` or `flashbots/2024-01.csv`) |
| `ingested_at` | TIMESTAMPTZ | When the file was ingested |
| `row_count` | BIGINT | Number of rows loaded from this file |

---

## `blocks`

One row per execution-layer block. Populated by the [EL] workflow.

| Column | Type | Description |
|--------|------|-------------|
| `block_number` | BIGINT PK | EL block number |
| `block_hash` | VARCHAR | EL block hash |
| `block_timestamp` | TIMESTAMPTZ | UTC timestamp from the block header |
| `slot` | BIGINT | Beacon chain slot; NULL for PoW blocks (pre-merge) |
| `proposer_pubkey` | VARCHAR | Validator BLS public key; from relay data or CL lookup |
| `builder_pubkey` | VARCHAR | Builder BLS public key; NULL if block was not via relay |
| `coinbase` | VARCHAR | The `miner` field of the EL block |
| `priority_fees_wei` | HUGEINT | Sum of priority fees across all transactions (wei) |
| `proposer_fee_recipient` | VARCHAR | Address that received the proposer's EL income |
| `proposer_el_payment_wei` | HUGEINT | Explicit relay payment or boundary-tx payment to proposer (wei) |
| `proposer_el_income_wei` | HUGEINT | Total EL income to the proposer for this block (wei) |
| `proposer_el_income_rationale` | VARCHAR | How proposer income was determined — see below |
| `burned_fees_wei` | HUGEINT | EIP-1559 burn: `gas_used × base_fee_per_gas`, summed (wei) |
| `pow_issuance_wei` | HUGEINT | PoW block reward + uncle rewards; zero post-merge (wei) |

### `proposer_el_income_rationale` values

Listed in descending order of confidence. Cedar uses the highest-confidence method available for each block.

| Value | Meaning | Confidence |
|-------|---------|------------|
| `relay_data` | Block hash found in relay table; fee recipient and payment taken directly from relay data | High / final |
| `coinbase_is_withdrawal_address` | Coinbase address matches the proposer's 0x01 or 0x02 withdrawal credential | High / final |
| `boundary_payment_to_withdrawal_address` | Final transaction sends ETH to the proposer's own withdrawal address | High / final |
| `boundary_payment_from_coinbase` | Final transaction originates from the coinbase address; recipient treated as fee recipient | Low / revisable |
| `boundary_payment_from_known_builder` | Final transaction originates from a known MEV builder address | Low / revisable |
| `assume_coinbase_is_proposer` | Fallback: all priority fees attributed to coinbase | Low / revisable |

*Boundary payment* is defined as the final transaction of the block (or the first or final transaction pre-Shapella, i.e. before block ~17,034,870).

---

## `cl_transfers`

One row per beacon-chain slot, recording aggregate CL deposit and withdrawal flows. Populated by the [CL-T] workflow. Slots with no deposits or withdrawals are still recorded (with zero counts) to make coverage explicit.

| Column | Type | Description |
|--------|------|-------------|
| `slot_number` | BIGINT PK | Beacon chain slot number |
| `deposit_count` | BIGINT | Number of deposits in the beacon block at this slot |
| `deposit_total_gwei` | BIGINT | Total value of those deposits (gwei) |
| `withdrawal_count` | BIGINT | Number of withdrawals in the beacon block at this slot |
| `withdrawal_total_gwei` | BIGINT | Total value of those withdrawals (gwei) |

---

## `cl_snapshots`

One row per sampled epoch (~daily). Each row aggregates all validator balances into lifecycle buckets. Populated by the [CL-S] workflow. All balance columns are in **gwei**.

See [cl_snapshots_schema.md](cl_snapshots_schema.md) for a detailed breakdown of each column and its relationship to the validator lifecycle.

| Column | Type | Description |
|--------|------|-------------|
| `epoch` | BIGINT PK | Beacon chain epoch of the snapshot |
| `snapshot_timestamp` | TIMESTAMPTZ | UTC timestamp of the epoch's slot 0 |
| `active_stake_gwei` | BIGINT | `active_ongoing` validator balances |
| `active_exiting_gwei` | BIGINT | `active_exiting` validator balances (voluntary exit in progress) |
| `active_slashed_gwei` | BIGINT | `active_slashed` validator balances (slashed, serving penalty period) |
| `entry_queue_gwei` | BIGINT | Aggregate: `below_min + pending_activation + pending_deposits` |
| `below_min_activation_balance_gwei` | BIGINT | Deposited but below 32 ETH activation threshold |
| `pending_activation_gwei` | BIGINT | Above threshold; awaiting activation churn |
| `pending_deposits_gwei` | BIGINT | Post-Electra deposits not yet in the validator registry |
| `pending_partial_withdrawals_gwei` | BIGINT | EIP-7002 partial withdrawal requests queued (display only — still in balances) |
| `exited_unslashed_gwei` | BIGINT | Cleanly exited; awaiting EL sweep |
| `exited_slashed_gwei` | BIGINT | Slashed and exited; awaiting EL sweep |
| `pending_withdrawal_sweep_gwei` | BIGINT | Principal sweep pending on the EL |
| `withdrawal_done_gwei` | BIGINT | Fully withdrawn; balance is zero |

---

## `supply_anchor`

A single reference point that pins the absolute ETH supply at a known epoch. Without it, cedar can track supply *changes* but not absolute supply levels.

| Column | Type | Description |
|--------|------|-------------|
| `epoch` | BIGINT PK | Epoch at which the supply was measured |
| `supply_eth` | DOUBLE | Total ETH in existence at that epoch |
| `note` | VARCHAR | Optional label (e.g. `"from beaconcha.in 2024-01-01"`) |

If multiple rows exist, the one with the lowest epoch is used as the anchor and supply is propagated forward and backward from there.

---

## `daily_stats`

One row per `cl_snapshots` epoch. The primary output table. Computed by `cedar daily-stats` from the four tables above. All monetary values are in **ETH**. APR fields are decimal fractions (0.04 = 4%). NULL indicates the required upstream data was unavailable.

| Column | Type | Description |
|--------|------|-------------|
| `epoch` | BIGINT PK | Beacon epoch (FK → `cl_snapshots.epoch`) |
| `snapshot_timestamp` | TIMESTAMPTZ | UTC timestamp of the snapshot |
| `eth_supply_eth` | DOUBLE | Total ETH supply at this snapshot; NULL if no anchor set |
| `active_stake_eth` | DOUBLE | ETH in `active_ongoing` validators |
| `entry_queue_eth` | DOUBLE | ETH pending activation (all entry pipeline stages) |
| `exit_queue_eth` | DOUBLE | ETH in exiting validators (`active_exiting` + `active_slashed`) |
| `pending_partial_eth` | DOUBLE | ETH queued for partial withdrawal (EIP-7002) |
| `staking_fraction` | DOUBLE | `active_stake / eth_supply`; NULL if no anchor |
| `cl_issuance_eth` | DOUBLE | Net CL rewards over the inter-snapshot interval (can be negative) |
| `el_burn_eth` | DOUBLE | ETH burned via EIP-1559 over the interval |
| `pow_issuance_eth` | DOUBLE | ETH issued as PoW rewards over the interval (zero post-merge) |
| `el_validator_income_eth` | DOUBLE | Aggregate EL income paid to block proposers over the interval |
| `cl_apr_validator` | DOUBLE | Annualised CL return relative to active stake |
| `el_apr_validator` | DOUBLE | Annualised EL return relative to active stake |
| `cl_apr_supply` | DOUBLE | Annualised CL return relative to total supply |
| `el_apr_supply` | DOUBLE | Annualised EL return relative to total supply |
| `cl_issuance_pct` | DOUBLE | CL issuance as a fraction of the theoretical maximum for the interval |
