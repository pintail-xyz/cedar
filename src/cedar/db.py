from __future__ import annotations

import concurrent.futures
import queue
import sys
import threading
import time
from typing import Any, Callable

import duckdb
from pathlib import Path

DEFAULT_DB_PATH = Path("data/cedar.duckdb")

# Ethereum mainnet Beacon Chain genesis (Unix seconds) and slot duration.
ETH_GENESIS_UNIX: int = 1606824023
ETH_SLOT_SECONDS: int = 12

# DuckDB SQL expression that converts a 'slot' column to a UTC TIMESTAMPTZ.
SLOT_TO_TS_SQL = (
    f"to_timestamp({ETH_GENESIS_UNIX} + TRY_CAST(slot AS BIGINT) * {ETH_SLOT_SECONDS})"
)


def get_db(path: Path = DEFAULT_DB_PATH) -> duckdb.DuckDBPyConnection:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(path))
    conn.execute("SET TimeZone = 'UTC'")
    _init_schema(conn)
    return conn


def _init_schema(conn: duckdb.DuckDBPyConnection) -> None:
    conn.execute("""
        CREATE TABLE IF NOT EXISTS mev_relay_proposer_payload_delivered (
            slot                   BIGINT,
            epoch                  BIGINT,
            relay_name             VARCHAR,
            block_number           BIGINT,
            block_hash             VARCHAR,
            builder_pubkey         VARCHAR,
            proposer_pubkey        VARCHAR,
            proposer_fee_recipient VARCHAR,
            gas_limit              BIGINT,
            gas_used               BIGINT,
            -- HUGEINT (signed 128-bit) safely covers practical ETH values in wei
            value                  HUGEINT,
            num_tx                 INTEGER,
            slot_timestamp         TIMESTAMPTZ,
            event_date_time        TIMESTAMPTZ,
            -- 'xatu' or 'flashbots'
            source                 VARCHAR NOT NULL,
            -- date of the source file; used for incremental update tracking
            file_date              DATE,
        )
    """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS ingested_files (
            file_key    VARCHAR PRIMARY KEY,
            ingested_at TIMESTAMPTZ DEFAULT now(),
            row_count   BIGINT,
        )
    """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS blocks (
            block_number                 BIGINT PRIMARY KEY,
            block_hash                   VARCHAR,
            block_timestamp              TIMESTAMPTZ,
            slot                         BIGINT,
            proposer_pubkey              VARCHAR,
            builder_pubkey               VARCHAR,
            coinbase                     VARCHAR,
            priority_fees_wei            HUGEINT,
            proposer_fee_recipient       VARCHAR,
            proposer_el_payment_wei      HUGEINT,
            proposer_el_income_wei       HUGEINT,
            proposer_el_income_rationale VARCHAR,
            burned_fees_wei              HUGEINT,
            pow_issuance_wei             HUGEINT,
        )
    """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS cl_transfers (
            slot_number           BIGINT PRIMARY KEY,
            deposit_count         BIGINT NOT NULL DEFAULT 0,
            deposit_total_gwei    BIGINT NOT NULL DEFAULT 0,
            withdrawal_count      BIGINT NOT NULL DEFAULT 0,
            withdrawal_total_gwei BIGINT NOT NULL DEFAULT 0,
        )
    """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS cl_snapshots (
            epoch                                BIGINT PRIMARY KEY,
            snapshot_timestamp                   TIMESTAMPTZ,
            active_stake_gwei                    BIGINT,
            active_exiting_gwei                  BIGINT,
            entry_queue_gwei                     BIGINT,
            pending_partial_withdrawals_gwei     BIGINT,
            pending_deposits_gwei                BIGINT,
            below_min_activation_balance_gwei    BIGINT,
            pending_activation_gwei              BIGINT,
            active_slashed_gwei                  BIGINT,
            exited_unslashed_gwei                BIGINT,
            exited_slashed_gwei                  BIGINT,
            pending_withdrawal_sweep_gwei        BIGINT,
            withdrawal_done_gwei                 BIGINT,
        )
    """)

    conn.execute("""
        CREATE TABLE IF NOT EXISTS supply_anchor (
            epoch      BIGINT PRIMARY KEY,
            supply_eth DOUBLE,
            note       VARCHAR,
        )
    """)

    idx_exists = conn.execute(
        "SELECT COUNT(*) FROM duckdb_indexes WHERE index_name = 'idx_blocks_slot'"
    ).fetchone()[0]
    if not idx_exists:
        print("Building idx_blocks_slot on blocks(slot) — one-time cost…", file=sys.stderr)
        conn.execute("CREATE INDEX idx_blocks_slot ON blocks(slot)")

    conn.execute("""
        CREATE TABLE IF NOT EXISTS daily_stats (
            epoch                   BIGINT PRIMARY KEY,
            snapshot_timestamp      TIMESTAMPTZ,
            eth_supply_eth          DOUBLE,
            active_stake_eth        DOUBLE,
            entry_queue_eth         DOUBLE,
            exit_queue_eth          DOUBLE,
            pending_partial_eth     DOUBLE,
            staking_fraction        DOUBLE,
            cl_issuance_eth         DOUBLE,
            el_burn_eth             DOUBLE,
            pow_issuance_eth        DOUBLE,
            el_validator_income_eth DOUBLE,
            cl_apr_validator        DOUBLE,
            el_apr_validator        DOUBLE,
            cl_apr_supply           DOUBLE,
            el_apr_supply           DOUBLE,
            cl_issuance_pct         DOUBLE,
        )
    """)
    conn.execute(
        "ALTER TABLE daily_stats ADD COLUMN IF NOT EXISTS cl_issuance_pct DOUBLE"
    )


class DbWorker:
    """Serializes all DuckDB access to a single dedicated thread.

    DuckDB connections must not be shared across OS threads even with external
    locking — internal per-thread state gets corrupted.  DbWorker owns the
    connection exclusively; all three concurrent workflows submit DB calls here
    via db.run(lambda conn: ...) which executes on the worker thread and blocks
    the caller until the result is ready.
    """

    def __init__(self, conn: duckdb.DuckDBPyConnection) -> None:
        self._conn = conn
        self._queue: queue.SimpleQueue = queue.SimpleQueue()
        self._thread = threading.Thread(
            target=self._loop, name="db-worker", daemon=True
        )
        self._thread.start()

    def run(self, fn: Callable[[duckdb.DuckDBPyConnection], Any]) -> Any:
        """Execute fn(conn) on the DB thread; block the caller until it returns."""
        fut: concurrent.futures.Future = concurrent.futures.Future()
        self._queue.put((fn, fut))
        return fut.result()

    @property
    def queue_depth(self) -> int:
        """Approximate number of pending operations waiting in the queue."""
        return self._queue.qsize()

    def stop(self) -> None:
        """Drain pending work, stop the worker thread, and wait for it to exit."""
        self._queue.put(None)
        self._thread.join()

    def _loop(self) -> None:
        while True:
            item = self._queue.get()
            if item is None:
                break
            fn, fut = item
            t0 = time.monotonic()
            try:
                result = fn(self._conn)
                elapsed = time.monotonic() - t0
                if elapsed > 3.0:
                    import sys
                    print(
                        f"[DbWorker] slow operation: {elapsed:.1f}s  fn={getattr(fn, '__name__', repr(fn))}",
                        file=sys.stderr,
                    )
                fut.set_result(result)
            except BaseException as exc:  # noqa: BLE001
                fut.set_exception(exc)
