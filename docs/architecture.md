# Architecture

## Overview

Cedar is a command-line tool that collects Ethereum on-chain data from local archive nodes, stores it in a local DuckDB database, and derives aggregate economics metrics from it. There is no network server, no web scraping beyond the xatu/Flashbots relay datasets, and no external API dependencies at query time — everything runs locally.

## Data collection

There are three independent data-collection workflows:

```
[EL]   reth (JSON-RPC)       →  blocks table
[CL-T] Lighthouse (REST API) →  cl_transfers table
[CL-S] Lighthouse (REST API) →  cl_snapshots table
```

All three work **backwards** from the current chain head, skipping data that has already been collected. They can be interrupted (Ctrl-C) and safely resumed.

### [EL] Block processing

For every execution-layer block, cedar fetches the block header, all transactions, and all receipts from the local reth node, then:

1. Computes `burned_fees_wei` (base fee × gas used, summed across all transactions — EIP-1559 burn).
2. Computes `priority_fees_wei` (priority fee × gas used, summed — the full fee pot before it is split).
3. Determines `pow_issuance_wei` (PoW era only: block reward + uncle rewards; zero post-merge).
4. Identifies the proposer's EL income using MEV relay data (from the `mev_relay_proposer_payload_delivered` table) or a chain of fallback heuristics — see the `proposer_el_income_rationale` field in the [database schema](database-schema.md).
5. Writes one row to the `blocks` table.

### [CL-T] CL transfer ingestion

For every beacon-chain slot, cedar queries the Lighthouse Beacon API for:

- **Deposits** (`/eth/v2/beacon/blocks/{slot}` → `body.deposits[]`)
- **Withdrawals** (`/eth/v2/beacon/blocks/{slot}` → `body.withdrawals[]`)

Aggregated deposit and withdrawal totals (in gwei) are stored in the `cl_transfers` table, one row per slot. This lightweight table is used to drive the issuance calculation rather than re-fetching block data at query time.

### [CL-S] CL snapshot aggregation

Once a day (approximately every 225 epochs), cedar queries the full validator set from Lighthouse (`/eth/v1/beacon/states/{slot}/validators`) and sums balances across all validator lifecycle stages. The result is one row in `cl_snapshots`.

The CL-S workflow waits for CL-T to cover each target epoch's slot range before snapshotting, so that CL issuance can be validated against the theoretical maximum immediately after the snapshot is written.

### MEV relay data

Before the three main workflows run, cedar ensures it has MEV relay data:

- **xatu parquet files** are downloaded from ethpandaops and loaded into `mev_relay_proposer_payload_delivered`. The update function checks for new files on every run.
- **Flashbots S3 dataset** is ingested once on first run to fill gaps in early xatu coverage (September–December 2022).

## Concurrency model

The three workflows ([EL], [CL-T], [CL-S]) run as concurrent threads under `cedar sync`. Because DuckDB connections must not be shared across OS threads, all database access is serialised through a `DbWorker` — a dedicated thread that owns the single connection and executes database calls on behalf of all three workflows via a thread-safe queue.

```
Thread [EL]   ──┐
Thread [CL-T] ──┼──→  DbWorker queue  ──→  DuckDB connection
Thread [CL-S] ──┘
```

This means database writes are always single-threaded, while the expensive network I/O (RPC calls to reth and Lighthouse) runs in parallel.

## Derived metrics

After data collection, `cedar daily-stats` computes the `daily_stats` table from the three source tables. See [issuance methodology](issuance-methodology.md) for the formulas.

```
blocks + cl_transfers + cl_snapshots + supply_anchor
    ↓
cedar daily-stats
    ↓
daily_stats  (one row per snapshot epoch, ~daily)
    ↓
cedar plot-stats
    ↓
staking_trends.png + staking_trends.html
```

## Module overview

| Module | Purpose |
|--------|---------|
| `db.py` | Schema initialisation, `get_db()`, `DbWorker` |
| `blocks.py` | [EL] workflow: block processing and proposer income attribution |
| `cl_transfers.py` | [CL-T] workflow: per-slot deposit/withdrawal ingestion |
| `cl.py` | [CL-S] workflow: daily validator balance snapshots |
| `xatu.py` | xatu parquet download and incremental ingest |
| `flashbots.py` | Flashbots S3 dataset download and ingest |
| `stats.py` | `daily_stats` computation and chart generation |
| `gaps.py` | Relay coverage gap analysis and charts |
| `cli.py` | Typer CLI wiring all commands together |
