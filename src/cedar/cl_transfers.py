"""Workflow (b): per-slot CL deposit and withdrawal tracking."""
from __future__ import annotations

import signal
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor
from concurrent.futures import wait as _futures_wait
from datetime import datetime, timezone

import duckdb
import httpx
from rich.console import Console

from cedar.blocks import _beacon_get
from cedar.db import DbWorker, ETH_GENESIS_UNIX, ETH_SLOT_SECONDS

console = Console()


# ── Helpers ────────────────────────────────────────────────────────────────────

def _get_finalized_slot(client: httpx.Client, cl_url: str) -> int:
    """Return the current finalized slot from the CL API."""
    resp = _beacon_get(client, cl_url, "/eth/v1/beacon/headers/finalized")
    return int(resp["data"]["header"]["message"]["slot"])


# ── Core slot processor ────────────────────────────────────────────────────────

def fetch_slot(slot: int, client: httpx.Client, cl_url: str) -> dict:
    """Fetch deposit and withdrawal data for a single slot from the CL beacon API.

    All data is sourced from a single GET /eth/v2/beacon/blocks/{slot} call:
      - Deposits (pre-Electra):   body.deposits[].data.amount  (Gwei, decimal)
      - Deposits (post-Electra):  body.execution_requests.deposits[].amount  (Gwei, decimal)
      - Withdrawals (post-Shapella): body.execution_payload.withdrawals[].amount  (Gwei, decimal)

    Missed slots (404 from the beacon API) are recorded as all-zero rows to mark
    that the slot has been covered.
    """
    beacon = _beacon_get(client, cl_url, f"/eth/v2/beacon/blocks/{slot}")
    if not beacon:
        # Missed slot — no block produced; record zero row for coverage
        return {
            "slot_number":        slot,
            "deposit_count":      0,
            "deposit_total_gwei": 0,
            "withdrawal_count":   0,
            "withdrawal_total_gwei": 0,
        }

    body = ((beacon.get("data") or {}).get("message") or {}).get("body", {})

    # Pre-Electra deposits (body.deposits, absent or empty post-Electra)
    pre_electra = body.get("deposits") or []
    deposit_count      = len(pre_electra)
    deposit_total_gwei = sum(int(d["data"]["amount"]) for d in pre_electra)

    # Post-Electra deposits (EIP-6110 deposit requests)
    exec_requests = body.get("execution_requests") or {}
    post_electra  = (exec_requests.get("deposits") or []) if isinstance(exec_requests, dict) else []
    deposit_count      += len(post_electra)
    deposit_total_gwei += sum(int(d["amount"]) for d in post_electra)

    # Withdrawals live in the execution payload (EIP-4895, post-Shapella).
    # Amounts are in Gwei, returned as decimal strings by the beacon API.
    exec_payload = body.get("execution_payload") or {}
    withdrawals  = exec_payload.get("withdrawals") or []
    withdrawal_count       = len(withdrawals)
    withdrawal_total_gwei  = sum(int(w["amount"]) for w in withdrawals)

    return {
        "slot_number":           slot,
        "deposit_count":         deposit_count,
        "deposit_total_gwei":    deposit_total_gwei,
        "withdrawal_count":      withdrawal_count,
        "withdrawal_total_gwei": withdrawal_total_gwei,
    }


# ── DB write ───────────────────────────────────────────────────────────────────

def write_slot(row: dict, conn: duckdb.DuckDBPyConnection) -> None:
    """Insert a slot row into cl_transfers; silently skip if already present."""
    conn.execute(
        """
        INSERT INTO cl_transfers (
            slot_number, deposit_count, deposit_total_gwei,
            withdrawal_count, withdrawal_total_gwei
        ) VALUES (?, ?, ?, ?, ?)
        ON CONFLICT (slot_number) DO NOTHING
        """,
        [
            row["slot_number"],
            row["deposit_count"],
            row["deposit_total_gwei"],
            row["withdrawal_count"],
            row["withdrawal_total_gwei"],
        ],
    )


# ── Orchestrator ───────────────────────────────────────────────────────────────

def run(
    db: DbWorker,
    cl_url: str,
    start_slot: int | None = None,
    end_slot: int = 0,
    workers: int = 8,
    stop_event: threading.Event | None = None,
    new_transfers_event: threading.Event | None = None,
    tag: str = "[CL-T]",
    status: dict | None = None,
    debug: bool = False,
) -> None:
    """
    Process slots from start_slot down to end_slot, populating cl_transfers.

    db                  — DbWorker owning the DuckDB connection
    start_slot          — upper slot (default: latest finalized slot from CL API)
    end_slot            — lower slot (default: 0, beacon genesis)
    workers             — parallel worker threads for slot fetching
    stop_event          — optional event; when set, stop after draining in-flight slots
    new_transfers_event — optional event; set after each write to wake the CL-S workflow
    tag                 — prefix for log lines
    """
    _own_signal = stop_event is None
    _stop_ev = stop_event if stop_event is not None else threading.Event()

    if _own_signal:
        def _sigint_handler(sig, frame):
            console.print(f"\n[yellow]{tag} Interrupt — draining in-flight slots then stopping.[/yellow]")
            _stop_ev.set()
        old_handler = signal.signal(signal.SIGINT, _sigint_handler)

    try:
        with httpx.Client(follow_redirects=True, timeout=30.0) as client:
            if start_slot is None:
                start_slot = _get_finalized_slot(client, cl_url)
                console.print(f"[cyan]{tag} Latest finalized slot: {start_slot:,}[/cyan]")

            # Load already-processed slots into memory to skip them
            done: set[int] = db.run(
                lambda c: {
                    s for (s,) in c.execute(
                        "SELECT slot_number FROM cl_transfers WHERE slot_number BETWEEN ? AND ?",
                        [end_slot, start_slot],
                    ).fetchall()
                }
            )

            total = start_slot - end_slot + 1
            console.print(
                f"[cyan]{tag} Slots [{end_slot:,}, {start_slot:,}] — "
                f"{len(done):,} already processed, "
                f"{total - len(done):,} remaining.[/cyan]"
            )

            n_processed        = 0
            n_errors           = 0
            run_start          = time.time()
            last_slot_ts       = ""  # human-readable timestamp of most-recently written slot
            last_progress_time = time.time()  # for stall detection

            # In debug mode wrap fetch_slot to time individual fetches.
            if debug:
                def _fetch(slot: int) -> dict:
                    t0 = time.time()
                    result = fetch_slot(slot, client, cl_url)
                    elapsed = time.time() - t0
                    if elapsed > 10.0:
                        now_str = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S")
                        console.print(
                            f"  {now_str}  {tag} [yellow]slow fetch:"
                            f" slot {slot:,} took {elapsed:.1f}s[/yellow]"
                        )
                    return result
            else:
                def _fetch(slot: int) -> dict:
                    return fetch_slot(slot, client, cl_url)

            with ThreadPoolExecutor(max_workers=workers) as executor:
                futures: dict = {}  # future → slot_number
                n = start_slot

                def _fill_pool() -> None:
                    nonlocal n
                    while n >= end_slot and len(futures) < workers * 2 and not _stop_ev.is_set():
                        if n not in done:
                            f = executor.submit(_fetch, n)
                            futures[f] = n
                        n -= 1

                _fill_pool()

                while futures:
                    done_futs, _ = _futures_wait(
                        list(futures.keys()), timeout=0.5, return_when=FIRST_COMPLETED
                    )

                    if not done_futs:
                        # No completions in this 0.5 s window — check for stall.
                        stall_secs = time.time() - last_progress_time
                        if stall_secs >= 60:
                            in_flight = sorted(futures.values(), reverse=True)
                            now_str = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S")
                            console.print(
                                f"  {now_str}  {tag} [yellow]stall: no slot completed"
                                f" in {stall_secs:.0f}s — {len(futures)} futures in flight,"
                                f" slots {min(in_flight):,}–{max(in_flight):,}[/yellow]"
                            )
                            last_progress_time = time.time()  # reset so we don't spam every 0.5s
                    else:
                        last_progress_time = time.time()

                    for fut in done_futs:
                        slot_n = futures.pop(fut)
                        try:
                            row = fut.result()
                            db.run(lambda c, _r=row: write_slot(_r, c))
                            done.add(slot_n)
                            if new_transfers_event is not None and n_processed % 100 == 0:
                                new_transfers_event.set()
                            if status is not None:
                                elapsed = time.time() - run_start
                                rate = n_processed / elapsed if elapsed > 0 else 0.0
                                status[tag] = (
                                    f"slot {slot_n:,} ({last_slot_ts} UTC)"
                                    f"  {n_processed:,} done  {rate:.0f} slots/s"
                                )
                            # Track the slot timestamp for status reporting
                            last_slot_ts = datetime.fromtimestamp(
                                ETH_GENESIS_UNIX + slot_n * ETH_SLOT_SECONDS, tz=timezone.utc
                            ).strftime("%Y-%m-%d %H:%M")
                            n_processed += 1
                            if n_processed % 1000 == 0:
                                elapsed = time.time() - run_start
                                rate    = n_processed / elapsed if elapsed > 0 else 0.0
                                now_str = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S")
                                console.print(
                                    f"  {now_str}  {tag} slot {slot_n:>10,}"
                                    f"  ({last_slot_ts} UTC)"
                                    f"  processed={n_processed:,}"
                                    f"  errors={n_errors}"
                                    f"  [{rate:.0f} slots/s]"
                                )
                        except Exception as exc:
                            console.print(f"[red]{tag} Slot {slot_n} failed: {exc}[/red]")
                            n_errors += 1

                    if not _stop_ev.is_set():
                        _fill_pool()

        console.print(
            f"[green]{tag} Done.[/green] processed={n_processed:,} errors={n_errors}"
        )
    finally:
        if _own_signal:
            signal.signal(signal.SIGINT, old_handler)
