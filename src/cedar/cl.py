"""Workflow (c): CL validator-balance snapshots at daily epoch boundaries."""
from __future__ import annotations

import math
import signal
import threading
import time
from datetime import datetime, timezone

import duckdb
import httpx

from cedar.blocks import _beacon_get
from cedar.db import DbWorker, ETH_GENESIS_UNIX, ETH_SLOT_SECONDS

from rich.console import Console

console = Console()

# ── Constants ──────────────────────────────────────────────────────────────────

SLOTS_PER_EPOCH  = 32
EPOCH_DURATION   = SLOTS_PER_EPOCH * 12   # 384 seconds
EPOCHS_PER_DAY   = 86400 // EPOCH_DURATION  # 225
SAMPLING_EPOCHS  = EPOCHS_PER_DAY           # 225 (~one day)
BASE_REWARD_FACTOR = 64

_BALANCE_COLS = (
    "active_stake_gwei",
    "below_min_activation_balance_gwei",
    "pending_activation_gwei",
    "active_exiting_gwei",
    "active_slashed_gwei",
    "exited_unslashed_gwei",
    "exited_slashed_gwei",
    "pending_withdrawal_sweep_gwei",
    "withdrawal_done_gwei",
    "pending_deposits_gwei",
)

STATUS_BUCKET = {
    "pending_initialized": "below_min_activation_balance_gwei",
    "pending_queued":      "pending_activation_gwei",
    "active_ongoing":      "active_stake_gwei",
    "active_exiting":      "active_exiting_gwei",
    "active_slashed":      "active_slashed_gwei",
    "exited_unslashed":    "exited_unslashed_gwei",
    "exited_slashed":      "exited_slashed_gwei",
    "withdrawal_possible": "pending_withdrawal_sweep_gwei",
    "withdrawal_done":     "withdrawal_done_gwei",
}


# ── Helpers ────────────────────────────────────────────────────────────────────

def _epoch_to_timestamp(epoch: int) -> datetime:
    slot = epoch * SLOTS_PER_EPOCH
    unix = ETH_GENESIS_UNIX + slot * ETH_SLOT_SECONDS
    return datetime.fromtimestamp(unix, tz=timezone.utc)


def _current_epoch() -> int:
    now = int(time.time())
    slot = (now - ETH_GENESIS_UNIX) // ETH_SLOT_SECONDS
    return slot // SLOTS_PER_EPOCH


def _midnight_epoch(dt: datetime) -> int:
    """Return the beacon epoch whose slot-0 is closest to midnight UTC on dt's date."""
    midnight = dt.replace(hour=0, minute=0, second=0, microsecond=0)
    unix = int(midnight.timestamp())
    slot = max(0, (unix - ETH_GENESIS_UNIX) // ETH_SLOT_SECONDS)
    return slot // SLOTS_PER_EPOCH


def _get_finalized_epoch(client: httpx.Client, cl_url: str) -> int:
    """Return the current finalized epoch from the CL API."""
    resp = _beacon_get(client, cl_url, "/eth/v1/beacon/headers/finalized")
    slot = int(resp["data"]["header"]["message"]["slot"])
    return slot // SLOTS_PER_EPOCH


def _transfers_complete_for_interval(
    epoch_lo: int, epoch_hi: int, conn: duckdb.DuckDBPyConnection
) -> bool:
    """Return True iff cl_transfers has a row for every slot in [epoch_lo*32, epoch_hi*32).

    Since slot_number is the PRIMARY KEY (no duplicates), a COUNT equal to the
    expected number of slots guarantees full coverage with no gaps.
    """
    slot_lo  = epoch_lo * SLOTS_PER_EPOCH
    slot_hi  = epoch_hi * SLOTS_PER_EPOCH  # exclusive upper bound
    expected = slot_hi - slot_lo
    row = conn.execute(
        "SELECT COUNT(*) FROM cl_transfers WHERE slot_number >= ? AND slot_number < ?",
        [slot_lo, slot_hi],
    ).fetchone()
    return int(row[0]) == expected


def _anchor_epoch(conn: duckdb.DuckDBPyConnection, fallback: int | None = None) -> int:
    """Determine the grid anchor epoch.

    Priority:
    1. MIN(epoch) from existing cl_snapshots — preserves an established grid.
    2. fallback (caller-supplied, e.g. derived from the finalized epoch).
    3. Current epoch — last resort for an empty installation.
    """
    row = conn.execute("SELECT MIN(epoch) FROM cl_snapshots").fetchone()
    if row and row[0] is not None:
        return int(row[0])
    if fallback is not None:
        return fallback
    return _current_epoch()


# ── Core aggregator ────────────────────────────────────────────────────────────

def aggregate_cl_balances(epoch: int, client: httpx.Client, cl_url: str) -> dict:
    """Fetch validator balances for the given epoch and aggregate by status category."""
    state_id = epoch * SLOTS_PER_EPOCH

    resp = _beacon_get(client, cl_url, f"/eth/v1/beacon/states/{state_id}/validators")
    validators = (resp.get("data") or []) if resp else []

    buckets: dict[str, int] = {k: 0 for k in STATUS_BUCKET.values()}

    for v in validators:
        balance    = int(v.get("balance", 0))
        bucket_key = STATUS_BUCKET.get(v.get("status", ""))
        if bucket_key:
            buckets[bucket_key] += balance

    # Pending deposits (Electra+; 400/404 pre-Electra → 0)
    pending_deposits_gwei = 0
    try:
        pd_resp = client.get(
            f"{cl_url}/eth/v1/beacon/states/{state_id}/pending_deposits",
            timeout=30.0,
        )
        if pd_resp.status_code == 200:
            pd_data = pd_resp.json().get("data") or []
            pending_deposits_gwei = sum(int(d["amount"]) for d in pd_data)
    except Exception:
        pass

    # Pending partial withdrawals (Electra+; stored for display only)
    pending_partial = 0
    try:
        ppw_resp = client.get(
            f"{cl_url}/eth/v1/beacon/states/{state_id}/pending_partial_withdrawals",
            timeout=30.0,
        )
        if ppw_resp.status_code == 200:
            ppw_data = ppw_resp.json().get("data") or []
            pending_partial = sum(int(w["amount"]) for w in ppw_data)
    except Exception:
        pending_partial = 0

    return {
        "epoch":                            epoch,
        "snapshot_timestamp":               _epoch_to_timestamp(epoch),
        **buckets,
        "pending_deposits_gwei":            pending_deposits_gwei,
        "pending_partial_withdrawals_gwei": pending_partial,
    }


# ── DB write ───────────────────────────────────────────────────────────────────

def write_cl_snapshot(row: dict, conn: duckdb.DuckDBPyConnection) -> None:
    entry_queue_gwei = (
        row["below_min_activation_balance_gwei"]
        + row["pending_activation_gwei"]
        + row["pending_deposits_gwei"]
    )
    conn.execute(
        """
        INSERT INTO cl_snapshots (
            epoch, snapshot_timestamp,
            active_stake_gwei,
            below_min_activation_balance_gwei, pending_activation_gwei,
            active_exiting_gwei, active_slashed_gwei,
            exited_unslashed_gwei, exited_slashed_gwei, pending_withdrawal_sweep_gwei,
            withdrawal_done_gwei,
            entry_queue_gwei,
            pending_partial_withdrawals_gwei,
            pending_deposits_gwei
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (epoch) DO UPDATE SET
            snapshot_timestamp                   = excluded.snapshot_timestamp,
            active_stake_gwei                    = excluded.active_stake_gwei,
            below_min_activation_balance_gwei    = excluded.below_min_activation_balance_gwei,
            pending_activation_gwei              = excluded.pending_activation_gwei,
            active_exiting_gwei                  = excluded.active_exiting_gwei,
            active_slashed_gwei                  = excluded.active_slashed_gwei,
            exited_unslashed_gwei                = excluded.exited_unslashed_gwei,
            exited_slashed_gwei                  = excluded.exited_slashed_gwei,
            pending_withdrawal_sweep_gwei        = excluded.pending_withdrawal_sweep_gwei,
            withdrawal_done_gwei                 = excluded.withdrawal_done_gwei,
            entry_queue_gwei                     = excluded.entry_queue_gwei,
            pending_partial_withdrawals_gwei     = excluded.pending_partial_withdrawals_gwei,
            pending_deposits_gwei                = excluded.pending_deposits_gwei
        """,
        [
            row["epoch"],
            row["snapshot_timestamp"],
            row["active_stake_gwei"],
            row["below_min_activation_balance_gwei"],
            row["pending_activation_gwei"],
            row["active_exiting_gwei"],
            row["active_slashed_gwei"],
            row["exited_unslashed_gwei"],
            row["exited_slashed_gwei"],
            row["pending_withdrawal_sweep_gwei"],
            row["withdrawal_done_gwei"],
            entry_queue_gwei,
            row["pending_partial_withdrawals_gwei"],
            row["pending_deposits_gwei"],
        ],
    )


# ── Issuance sanity check ──────────────────────────────────────────────────────

def _check_cl_issuance(epoch: int, row: dict, conn: duckdb.DuckDBPyConnection) -> str:
    """Compare implied CL issuance for [epoch, epoch+SAMPLING_EPOCHS] against the
    theoretical maximum, using cl_transfers for deposit/withdrawal flows.

    Returns a short Rich-formatted string for inline display, e.g.:
      "issuance  98.5%"   — normal range, no markup
      "issuance [yellow] 78.2%[/yellow]"  — below 90%
      "issuance [yellow]>100%[/yellow]"   — above theoretical max
      ""                  — no later snapshot yet (first snapshot taken)
    """
    next_epoch = epoch + SAMPLING_EPOCHS
    result = conn.execute("""
        SELECT active_stake_gwei, active_exiting_gwei, active_slashed_gwei,
               below_min_activation_balance_gwei, pending_activation_gwei,
               exited_unslashed_gwei, exited_slashed_gwei,
               pending_withdrawal_sweep_gwei, pending_deposits_gwei,
               withdrawal_done_gwei
        FROM cl_snapshots WHERE epoch = ?
    """, [next_epoch]).fetchone()

    if result is None:
        return ""  # no later snapshot yet (this is the most-recent written epoch)

    snap_later = {
        "active_stake_gwei":                 result[0],
        "active_exiting_gwei":               result[1],
        "active_slashed_gwei":               result[2],
        "below_min_activation_balance_gwei": result[3],
        "pending_activation_gwei":           result[4],
        "exited_unslashed_gwei":             result[5],
        "exited_slashed_gwei":               result[6],
        "pending_withdrawal_sweep_gwei":     result[7],
        "pending_deposits_gwei":             result[8],
        "withdrawal_done_gwei":              result[9],
    }

    slot_lo = epoch      * SLOTS_PER_EPOCH  # exclusive lower bound
    slot_hi = next_epoch * SLOTS_PER_EPOCH  # inclusive upper bound

    flows = conn.execute("""
        SELECT COALESCE(SUM(deposit_total_gwei),    0) / 1e9,
               COALESCE(SUM(withdrawal_total_gwei), 0) / 1e9
        FROM cl_transfers
        WHERE slot_number > ? AND slot_number <= ?
    """, [slot_lo, slot_hi]).fetchone()
    deposits_eth, withdrawals_eth = flows[0], flows[1]

    delta_gwei = (
        sum(snap_later.get(c) or 0 for c in _BALANCE_COLS)
        - sum(row.get(c)       or 0 for c in _BALANCE_COLS)
    )
    implied_eth = delta_gwei / 1e9 + withdrawals_eth - deposits_eth

    total_active_gwei_lo = (
        (row.get("active_stake_gwei")    or 0)
        + (row.get("active_exiting_gwei") or 0)
        + (row.get("active_slashed_gwei") or 0)
    )
    total_active_gwei_hi = (
        (snap_later.get("active_stake_gwei")    or 0)
        + (snap_later.get("active_exiting_gwei") or 0)
        + (snap_later.get("active_slashed_gwei") or 0)
    )
    total_active_gwei = (total_active_gwei_lo + total_active_gwei_hi) / 2
    epoch_gap = next_epoch - epoch
    max_eth   = BASE_REWARD_FACTOR * math.isqrt(int(total_active_gwei)) * epoch_gap / 1e9

    if max_eth == 0:
        return ""

    pct = implied_eth / max_eth * 100
    if pct > 100:
        return "issuance [yellow]>100%[/yellow]"
    elif pct < 90:
        return f"issuance [yellow]{pct:.1f}%[/yellow]"
    else:
        return f"issuance {pct:.1f}%"


# ── Bisect helpers ─────────────────────────────────────────────────────────────

def _snap_from_db(epoch: int, conn: duckdb.DuckDBPyConnection) -> dict | None:
    cols = list(_BALANCE_COLS) + ["pending_partial_withdrawals_gwei", "snapshot_timestamp"]
    row = conn.execute(
        f"SELECT {', '.join(cols)} FROM cl_snapshots WHERE epoch = ?", [epoch]
    ).fetchone()
    if row is None:
        return None
    return {"epoch": epoch, **dict(zip(cols, row))}


def _issuance_interval(snap_a: dict, snap_b: dict, conn: duckdb.DuckDBPyConnection) -> dict:
    epoch_lo  = snap_a["epoch"]
    epoch_hi  = snap_b["epoch"]
    epoch_gap = epoch_hi - epoch_lo

    slot_lo = epoch_lo * SLOTS_PER_EPOCH  # exclusive lower bound
    slot_hi = epoch_hi * SLOTS_PER_EPOCH  # inclusive upper bound

    flows = conn.execute("""
        SELECT COALESCE(SUM(deposit_total_gwei),    0) / 1e9,
               COALESCE(SUM(withdrawal_total_gwei), 0) / 1e9,
               COUNT(*)
        FROM cl_transfers
        WHERE slot_number > ? AND slot_number <= ?
    """, [slot_lo, slot_hi]).fetchone()
    deposits_eth, withdrawals_eth, n_slots = flows[0], flows[1], flows[2]

    bal_lo      = sum(snap_a.get(c) or 0 for c in _BALANCE_COLS)
    bal_hi      = sum(snap_b.get(c) or 0 for c in _BALANCE_COLS)
    delta_gwei  = bal_hi - bal_lo
    implied_eth = delta_gwei / 1e9 + withdrawals_eth - deposits_eth

    total_active_gwei = (
        (snap_a.get("active_stake_gwei")    or 0)
        + (snap_a.get("active_exiting_gwei") or 0)
        + (snap_a.get("active_slashed_gwei") or 0)
        + (snap_b.get("active_stake_gwei")    or 0)
        + (snap_b.get("active_exiting_gwei") or 0)
        + (snap_b.get("active_slashed_gwei") or 0)
    ) / 2
    max_eth = BASE_REWARD_FACTOR * math.isqrt(int(total_active_gwei)) * epoch_gap / 1e9
    pct     = (implied_eth / max_eth * 100) if max_eth else 0.0

    col_deltas = {
        c: ((snap_b.get(c) or 0) - (snap_a.get(c) or 0)) / 1e9
        for c in _BALANCE_COLS
    }

    return {
        "epoch_lo":        epoch_lo,
        "epoch_hi":        epoch_hi,
        "epoch_gap":       epoch_gap,
        "implied_eth":     implied_eth,
        "max_eth":         max_eth,
        "pct":             pct,
        "deposits_eth":    deposits_eth,
        "withdrawals_eth": withdrawals_eth,
        "n_slots":         n_slots,
        "bal_delta_eth":   delta_gwei / 1e9,
        "col_deltas":      col_deltas,
    }


def _bisect_worker(
    epoch_lo: int,
    epoch_hi: int,
    snap_lo: dict,
    snap_hi: dict,
    client: httpx.Client,
    cl_url: str,
    conn: duckdb.DuckDBPyConnection,
    depth: int,
) -> None:
    indent = "  " * depth

    if epoch_hi - epoch_lo == 1:
        info = _issuance_interval(snap_lo, snap_hi, conn)
        console.print(f"\n{indent}[bold red]Terminal interval: epoch {epoch_lo} → {epoch_hi}[/bold red]")
        console.print(
            f"{indent}  implied={info['implied_eth']:+,.3f} ETH  "
            f"max={info['max_eth']:,.3f} ETH  ({info['pct']:.1f}%)"
        )
        console.print(
            f"{indent}  CL: deposits={info['deposits_eth']:,.3f}  "
            f"withdrawals={info['withdrawals_eth']:,.3f}  slots={info['n_slots']}"
        )
        console.print(f"{indent}  Balance column deltas (ETH):")
        for col, delta in info["col_deltas"].items():
            if abs(delta) > 0.001:
                console.print(f"{indent}    {col}: {delta:+,.3f}")
        return

    mid = (epoch_lo + epoch_hi) // 2
    console.print(f"{indent}Fetching epoch {mid}…")
    snap_mid = aggregate_cl_balances(mid, client, cl_url)

    left  = _issuance_interval(snap_lo,  snap_mid, conn)
    right = _issuance_interval(snap_mid, snap_hi,  conn)

    def _anomaly_tag(info: dict) -> str:
        return "[red]ANOMALY[/red]" if info["pct"] > 100 or info["pct"] < 90 else "[green]ok[/green]"

    console.print(
        f"{indent}[{epoch_lo}, {mid}]: implied={left['implied_eth']:,.1f} "
        f"max={left['max_eth']:,.1f} ({left['pct']:.1f}%) {_anomaly_tag(left)}"
    )
    console.print(
        f"{indent}[{mid}, {epoch_hi}]: implied={right['implied_eth']:,.1f} "
        f"max={right['max_eth']:,.1f} ({right['pct']:.1f}%) {_anomaly_tag(right)}"
    )

    left_excess  = abs(left["pct"]  - 100)
    right_excess = abs(right["pct"] - 100)
    if left_excess >= right_excess:
        console.print(f"{indent}→ Bisecting left  [{epoch_lo}, {mid}]")
        _bisect_worker(epoch_lo, mid, snap_lo, snap_mid, client, cl_url, conn, depth + 1)
    else:
        console.print(f"{indent}→ Bisecting right [{mid}, {epoch_hi}]")
        _bisect_worker(mid, epoch_hi, snap_mid, snap_hi, client, cl_url, conn, depth + 1)


def bisect_issuance(
    epoch_lo: int,
    epoch_hi: int,
    cl_url: str,
    conn: duckdb.DuckDBPyConnection,
) -> None:
    """Binary-search for the epoch interval responsible for an issuance anomaly."""
    with httpx.Client(follow_redirects=True, timeout=120.0) as client:
        snap_lo = _snap_from_db(epoch_lo, conn) or aggregate_cl_balances(epoch_lo, client, cl_url)
        snap_hi = _snap_from_db(epoch_hi, conn) or aggregate_cl_balances(epoch_hi, client, cl_url)
        info = _issuance_interval(snap_lo, snap_hi, conn)
        console.print(
            f"Starting range [{epoch_lo}, {epoch_hi}]: "
            f"implied={info['implied_eth']:,.1f} max={info['max_eth']:,.1f} "
            f"({info['pct']:.1f}%)"
        )
        if 90 <= info["pct"] <= 100:
            console.print("[green]No anomaly detected in this range.[/green]")
            return
        _bisect_worker(epoch_lo, epoch_hi, snap_lo, snap_hi, client, cl_url, conn, depth=0)


# ── Orchestrator ───────────────────────────────────────────────────────────────

def run(
    db: DbWorker,
    cl_url: str,
    start_epoch: int | None = None,
    end_epoch: int = 0,
    stop_event: threading.Event | None = None,
    new_transfers_event: threading.Event | None = None,
    tag: str = "[CL-S]",
    status: dict | None = None,
    debug: bool = False,
) -> None:
    """
    Snapshot CL balances from start_epoch down to end_epoch at SAMPLING_EPOCHS intervals.

    Before taking snapshot at epoch E, waits until cl_transfers has full coverage
    for the interval [E, E+SAMPLING_EPOCHS] so that the issuance check is accurate.

    db                  — DbWorker owning the DuckDB connection
    start_epoch         — highest epoch to sample (default: derived from finalized slot)
    end_epoch           — lowest epoch to sample  (default: 0, beacon chain genesis)
    stop_event          — optional event; when set, stop after current epoch
    new_transfers_event — optional event set by CL-T after each write; used to wake
                          this workflow instead of sleeping a fixed interval
    tag                 — prefix for log lines
    """
    _own_signal = stop_event is None
    _stop_ev = stop_event if stop_event is not None else threading.Event()

    if _own_signal:
        def _sigint_handler(sig, frame):
            console.print(f"\n[yellow]{tag} Interrupt — will stop after current epoch.[/yellow]")
            _stop_ev.set()
        old_handler = signal.signal(signal.SIGINT, _sigint_handler)

    try:
        # Load already-complete snapshots
        done: set[int] = db.run(lambda c: {
            e for (e,) in c.execute("""
                SELECT epoch FROM cl_snapshots
                WHERE active_stake_gwei                       IS NOT NULL
                  AND below_min_activation_balance_gwei       IS NOT NULL
                  AND pending_activation_gwei                 IS NOT NULL
                  AND active_exiting_gwei                     IS NOT NULL
                  AND active_slashed_gwei                     IS NOT NULL
                  AND exited_unslashed_gwei                   IS NOT NULL
                  AND exited_slashed_gwei                     IS NOT NULL
                  AND pending_withdrawal_sweep_gwei           IS NOT NULL
                  AND withdrawal_done_gwei                    IS NOT NULL
                  AND pending_deposits_gwei                   IS NOT NULL
                  AND pending_partial_withdrawals_gwei        IS NOT NULL
            """).fetchall()
        })

        with httpx.Client(follow_redirects=True, timeout=120.0) as client:
            if start_epoch is None:
                finalized_epoch = _get_finalized_epoch(client, cl_url)
                # Start from midnight UTC of the latest finalized day
                ts          = _epoch_to_timestamp(finalized_epoch)
                start_epoch = _midnight_epoch(ts)
                console.print(
                    f"[cyan]{tag} Latest finalized epoch: {finalized_epoch:,} "
                    f"→ starting at midnight epoch {start_epoch:,}[/cyan]"
                )

            anchor = db.run(lambda c: _anchor_epoch(c, fallback=start_epoch))
            start_epoch = anchor + ((start_epoch - anchor) // SAMPLING_EPOCHS) * SAMPLING_EPOCHS

            console.print(
                f"[cyan]{tag} Anchor epoch {anchor:,} — "
                f"range [{end_epoch:,}, {start_epoch:,}] — "
                f"{len(done):,} snapshots already taken.[/cyan]"
            )

            n_processed = 0
            n_errors    = 0

            epoch = start_epoch
            while epoch >= end_epoch and not _stop_ev.is_set():
                if epoch in done:
                    epoch -= SAMPLING_EPOCHS
                    continue

                next_epoch = epoch + SAMPLING_EPOCHS

                # Before taking this snapshot, ensure cl_transfers covers the
                # interval [epoch, next_epoch) so the issuance check is reliable.
                # Only needed when the later snapshot already exists.
                if next_epoch in done:
                    complete = db.run(
                        lambda c: _transfers_complete_for_interval(epoch, next_epoch, c)
                    )
                    if not complete:
                        slot_lo = epoch      * SLOTS_PER_EPOCH
                        slot_hi = next_epoch * SLOTS_PER_EPOCH - 1
                        now_str = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S")
                        console.print(
                            f"  {now_str}  {tag} epoch {epoch:,}: "
                            f"waiting for cl_transfers coverage "
                            f"(slots {slot_lo:,}–{slot_hi:,})…"
                        )
                        if status is not None:
                            status[tag] = (
                                f"waiting for CL-T coverage"
                                f"  epoch {epoch:,}  slots {slot_lo:,}–{slot_hi:,}"
                            )
                        while True:
                            complete = db.run(
                                lambda c: _transfers_complete_for_interval(epoch, next_epoch, c)
                            )
                            if complete or _stop_ev.is_set():
                                break
                            if debug:
                                slot_lo = epoch      * SLOTS_PER_EPOCH
                                slot_hi = next_epoch * SLOTS_PER_EPOCH
                                count = db.run(lambda c, _lo=slot_lo, _hi=slot_hi: int(
                                    c.execute(
                                        "SELECT COUNT(*) FROM cl_transfers"
                                        " WHERE slot_number >= ? AND slot_number < ?",
                                        [_lo, _hi],
                                    ).fetchone()[0]
                                ))
                                expected = slot_hi - slot_lo
                                now_str = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S")
                                console.print(
                                    f"  {now_str}  {tag} [cyan]coverage:"
                                    f" {count:,}/{expected:,} slots"
                                    f" ({100*count/expected:.1f}%)"
                                    f"  epoch {epoch:,}[/cyan]"
                                )
                            if new_transfers_event is not None:
                                # Wake as soon as CL-T writes a new slot; fall back
                                # to a 30-second poll in case the event is never set
                                # (e.g. CL-T has already finished or isn't running).
                                new_transfers_event.wait(timeout=10)
                                new_transfers_event.clear()
                            else:
                                time.sleep(10)

                    if _stop_ev.is_set():
                        break

                t0 = time.time()
                if status is not None:
                    status[tag] = f"taking snapshot  epoch {epoch:,}"
                try:
                    row = aggregate_cl_balances(epoch, client, cl_url)
                    db.run(lambda c, _r=row: write_cl_snapshot(_r, c))
                    issuance_str = db.run(lambda c, _r=row: _check_cl_issuance(epoch, _r, c))
                    done.add(epoch)
                    n_processed += 1

                    elapsed     = time.time() - t0
                    now_str     = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S")
                    dt_str      = row["snapshot_timestamp"].strftime("%Y-%m-%d")
                    active_eth  = row["active_stake_gwei"] / 1e9
                    entry_eth   = (
                        row["below_min_activation_balance_gwei"]
                        + row["pending_activation_gwei"]
                        + row["pending_deposits_gwei"]
                    ) / 1e9
                    exiting_eth = (
                        row["active_exiting_gwei"] + row["active_slashed_gwei"]
                    ) / 1e9
                    console.print(
                        f"  {now_str}  {tag} epoch {epoch:>8,}  {dt_str}"
                        f"  active={active_eth:,.0f} ETH"
                        f"  entry={entry_eth:,.0f} ETH"
                        f"  exiting={exiting_eth:,.0f} ETH"
                        + (f"  {issuance_str}" if issuance_str else "")
                        + f"  [{elapsed:.1f}s]"
                    )
                except Exception as exc:
                    console.print(f"[red]{tag} Epoch {epoch} failed: {exc}[/red]")
                    n_errors += 1

                epoch -= SAMPLING_EPOCHS

        console.print(
            f"[green]{tag} Done.[/green] snapshots={n_processed:,} errors={n_errors}"
        )
    finally:
        if _own_signal:
            signal.signal(signal.SIGINT, old_handler)
