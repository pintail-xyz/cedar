"""Workflow (a): per-block execution-layer income."""
from __future__ import annotations

import signal
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor
from concurrent.futures import wait as _futures_wait
from contextlib import nullcontext
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import httpx
from cedar.db import DbWorker
from rich.console import Console
from rich.live import Live
from rich.table import Table

console = Console()

# ── Constants ──────────────────────────────────────────────────────────────────

ETH_GENESIS    = 1_606_824_023   # Unix timestamp of slot 0
MERGE_BLOCK    = 15_537_394      # First PoS block
EIP1559_BLOCK  = 12_965_000      # First block with baseFeePerGas
SHAPELLA_BLOCK = 17_034_870      # EIP-4895; boundary tx = last tx only from here

# Block reward by era (in wei)
BLOCK_REWARDS: dict[int, int] = {
    0:         5 * 10**18,  # Frontier–Byzantium
    4_370_000: 3 * 10**18,  # Byzantium
    7_280_000: 2 * 10**18,  # Constantinople → Merge
}

# Lowercase EL addresses of known MEV builders
KNOWN_BUILDERS: set[str] = {
    "0xdafea492d9c6733ae3d56b7ed1adb60692c98bc5",  # Flashbots
    "0x690b9a9e9aa1c9db991c7721a92d351db4fac990",  # builder0x69
    "0x95222290dd7278aa3ddd389cc1e1d165cc4bafe5",  # beaverbuild
    "0x1f9090aae28b8a3dceadf281b0f12828e676c326",  # rsync-builder
    "0xbaf6dc2e647aeb6f510f9e318856a1bcd66c5e19",  # blocknative
    "0x4838b106fce9647bdf1e7877bf73ce8b0bad5f97",  # titan
    "0x388c818ca8b9251b393131c08a736a67ccb19297",  # lido / chorus
    "0xf70da97812cb96acdf810712aa562db8dfa3dbef",  # nfactorial
    "0x0d0707963952f2fba59dd06f2b425ace40b492fe",  # builder0x0d
    "0x473780deaf4a2ac070bbba936b0cdefe7f267dfc",  # bob the builder
    "0xfeebabe6b0418ec13b30aadf129585ea9757fcb8",  # feebabe
    "0x199d5ed7f45f4ee35960cf22eade2076e95b253f",  # payload.de
    "0xaadb088f53b25ecf0c1bde4a71e7ebc4cebc92a3",  # nfactorial2
    "0x3b64216ad1a58f61538b4fa1b27327675ab7ed67",  # I can haz block?
    "0x5f927395213ee6b95de97bddcb1b2b1c0f16844",  # edennetwork
    "0x85e2b23e857c54e3a3c0f17ad0c6e6a4a1e61c4d",  # agnostic
    "0xa69babef1ca67a37ffaf7a485dfff3382056e78c",  # agnostic2
}


# ── Helpers ────────────────────────────────────────────────────────────────────

def _era_reward(block_number: int) -> int:
    reward = BLOCK_REWARDS[0]
    for start, r in sorted(BLOCK_REWARDS.items()):
        if block_number >= start:
            reward = r
    return reward


def _rpc(client: httpx.Client, url: str, method: str, params: list) -> Any:
    payload = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
    resp = client.post(url, json=payload, timeout=30.0)
    resp.raise_for_status()
    data = resp.json()
    if "error" in data:
        raise RuntimeError(f"RPC error {method}: {data['error']}")
    return data["result"]


def _rpc_batch(client: httpx.Client, url: str, calls: list[tuple[str, list]]) -> list[Any]:
    """Send multiple JSON-RPC calls in a single HTTP request and return results in call order."""
    payload = [
        {"jsonrpc": "2.0", "id": i, "method": method, "params": params}
        for i, (method, params) in enumerate(calls)
    ]
    resp = client.post(url, json=payload, timeout=30.0)
    resp.raise_for_status()
    results = resp.json()
    results.sort(key=lambda r: r["id"])
    out = []
    for i, r in enumerate(results):
        if "error" in r:
            raise RuntimeError(f"RPC batch error {calls[i][0]}: {r['error']}")
        out.append(r["result"])
    return out


def _beacon_get(client: httpx.Client, cl_url: str, path: str) -> dict:
    resp = client.get(f"{cl_url}{path}", timeout=30.0)
    if resp.status_code == 404:
        return {}
    resp.raise_for_status()
    return resp.json()


def _compute_priority_fees(receipts: list[dict], base_fee: int) -> int:
    total = 0
    prev_cum = 0
    for r in receipts:
        cum = int(r["cumulativeGasUsed"], 16)
        gas = cum - prev_cum
        effective_price = int(r["effectiveGasPrice"], 16)
        priority = max(0, effective_price - base_fee)
        total += gas * priority
        prev_cum = cum
    return total


def _find_relay_row(conn: duckdb.DuckDBPyConnection, block_hash: str) -> dict | None:
    row = conn.execute(
        """
        SELECT proposer_pubkey, builder_pubkey, proposer_fee_recipient, value
        FROM mev_relay_proposer_payload_delivered
        WHERE block_hash = ?
        LIMIT 1
        """,
        [block_hash],
    ).fetchone()
    if row is None:
        return None
    return {
        "proposer_pubkey": row[0],
        "builder_pubkey": row[1],
        "proposer_fee_recipient": row[2],
        "value": row[3],
    }


# ── Core block processor ───────────────────────────────────────────────────────

def process_block(
    block_number: int,
    conn: duckdb.DuckDBPyConnection,
    el_url: str,
    cl_url: str,
    client: httpx.Client | None = None,
) -> dict:
    """Fetch EL + CL data for block_number and return a completed row dict."""
    _own_client = client is None
    if _own_client:
        client = httpx.Client(follow_redirects=True, timeout=30.0)

    try:
        return _process_block_inner(block_number, conn, client, el_url, cl_url)
    finally:
        if _own_client:
            client.close()


def _process_block_inner(
    block_number: int,
    conn: duckdb.DuckDBPyConnection | None,
    client: httpx.Client,
    el_url: str,
    cl_url: str,
    relay_map: dict[str, dict] | None = None,
    validator_cache: dict[int, tuple] | None = None,
) -> dict:
    # Fetch block header and receipts in a single HTTP round trip
    block, receipts_raw = _rpc_batch(client, el_url, [
        ("eth_getBlockByNumber", [hex(block_number), False]),
        ("eth_getBlockReceipts", [hex(block_number)]),
    ])

    if block is None:
        raise ValueError(f"Block {block_number} not found")
    receipts: list[dict] = receipts_raw or []

    block_hash   = block["hash"]
    coinbase     = block["miner"].lower()
    timestamp    = int(block["timestamp"], 16)
    gas_used     = int(block["gasUsed"], 16)
    tx_hashes: list[str] = block.get("transactions", [])
    uncle_hashes: list   = block.get("uncles", [])
    base_fee_hex = block.get("baseFeePerGas")
    base_fee     = int(base_fee_hex, 16) if base_fee_hex else 0

    priority_fees_wei = _compute_priority_fees(receipts, base_fee)
    burned_fees_wei   = gas_used * base_fee

    is_pow = block_number < MERGE_BLOCK
    if is_pow:
        era_reward       = _era_reward(block_number)
        pow_issuance_wei = era_reward + len(uncle_hashes) * era_reward // 32
    else:
        pow_issuance_wei = 0

    # Derive slot from EL block timestamp. For PoS blocks the consensus rules
    # mandate timestamp == genesis + slot * 12, so this is always authoritative.
    slot = ((timestamp - ETH_GENESIS) // 12) if not is_pow else None

    # Relay data lookup
    relay_row = (
        relay_map.get(block_hash) if relay_map is not None
        else _find_relay_row(conn, block_hash)
    )
    if relay_row:
        return {
            "block_number":                  block_number,
            "block_hash":                    block_hash,
            "block_timestamp":               timestamp,
            "slot":                          slot,
            "proposer_pubkey":               relay_row["proposer_pubkey"],
            "builder_pubkey":                relay_row["builder_pubkey"],
            "coinbase":                      coinbase,
            "priority_fees_wei":             priority_fees_wei,
            "proposer_fee_recipient":        relay_row["proposer_fee_recipient"],
            "proposer_el_payment_wei":       relay_row["value"],
            "proposer_el_income_wei":        priority_fees_wei,
            "proposer_el_income_rationale":  "relay_data",
            "burned_fees_wei":               burned_fees_wei,
            "pow_issuance_wei":              pow_issuance_wei,
        }

    # PoW shortcut — no relay data, no CL concept of proposer
    if is_pow:
        return {
            "block_number":                  block_number,
            "block_hash":                    block_hash,
            "block_timestamp":               timestamp,
            "slot":                          None,
            "proposer_pubkey":               None,
            "builder_pubkey":                None,
            "coinbase":                      coinbase,
            "priority_fees_wei":             priority_fees_wei,
            "proposer_fee_recipient":        coinbase,
            "proposer_el_payment_wei":       None,
            "proposer_el_income_wei":        priority_fees_wei,
            "proposer_el_income_rationale":  "assume_coinbase_is_proposer",
            "burned_fees_wei":               burned_fees_wei,
            "pow_issuance_wei":              pow_issuance_wei,
        }

    # Non-relay post-merge block: fetch CL beacon block for proposer info
    beacon_block = _beacon_get(client, cl_url, f"/eth/v2/beacon/blocks/{slot}")

    proposer_pubkey = None
    withdrawal_addr: str | None = None

    msg = (beacon_block.get("data") or {}).get("message") or {}
    proposer_index = msg.get("proposer_index")
    if proposer_index is not None:
        idx = int(proposer_index)
        cached = validator_cache.get(idx) if validator_cache is not None else None
        if cached is not None:
            proposer_pubkey, withdrawal_addr = cached
        else:
            val_resp = _beacon_get(
                client, cl_url,
                f"/eth/v1/beacon/states/{slot}/validators/{proposer_index}",
            )
            if val_resp and "data" in val_resp:
                validator       = val_resp["data"]["validator"]
                proposer_pubkey = validator.get("pubkey")
                wc              = validator.get("withdrawal_credentials", "")
                if len(wc) >= 4 and wc[:4] in ("0x01", "0x02"):
                    withdrawal_addr = ("0x" + wc[-40:]).lower()
            if validator_cache is not None:
                validator_cache[idx] = (proposer_pubkey, withdrawal_addr)

    # Rationale chain
    rationale:              str | None = None
    proposer_el_payment_wei: int | None = None
    proposer_fee_recipient:  str | None = None
    proposer_el_income_wei:  int | None = None

    # a. coinbase_is_withdrawal_address
    if withdrawal_addr and coinbase == withdrawal_addr:
        rationale             = "coinbase_is_withdrawal_address"
        proposer_fee_recipient = coinbase
        proposer_el_income_wei = priority_fees_wei

    # b–d. boundary tx checks
    if rationale is None and tx_hashes:
        if block_number >= SHAPELLA_BLOCK:
            boundary_hashes = [tx_hashes[-1]]
        else:
            seen: list[str] = []
            for h in (tx_hashes[0], tx_hashes[-1]):
                if h not in seen:
                    seen.append(h)
            boundary_hashes = seen

        for bh in boundary_hashes:
            btx = _rpc(client, el_url, "eth_getTransactionByHash", [bh])
            if not btx:
                continue
            btx_to    = (btx.get("to") or "").lower()
            btx_from  = (btx.get("from") or "").lower()
            btx_value = int(btx.get("value", "0x0"), 16)

            # b. payment to withdrawal address
            if withdrawal_addr and btx_to == withdrawal_addr:
                rationale              = "boundary_payment_to_withdrawal_address"
                proposer_fee_recipient = withdrawal_addr
                proposer_el_payment_wei = btx_value
                proposer_el_income_wei  = btx_value
                break

            # c. payment from coinbase
            if btx_from == coinbase:
                rationale              = "boundary_payment_from_coinbase"
                proposer_fee_recipient = btx_to or coinbase
                proposer_el_payment_wei = btx_value
                proposer_el_income_wei  = btx_value
                break

            # d. payment from known builder
            if btx_from in KNOWN_BUILDERS:
                rationale              = "boundary_payment_from_known_builder"
                proposer_fee_recipient = btx_to or coinbase
                proposer_el_payment_wei = btx_value
                proposer_el_income_wei  = btx_value
                break

    # e. fallback
    if rationale is None:
        rationale              = "assume_coinbase_is_proposer"
        proposer_fee_recipient = coinbase
        proposer_el_income_wei = priority_fees_wei

    return {
        "block_number":                  block_number,
        "block_hash":                    block_hash,
        "block_timestamp":               timestamp,
        "slot":                          slot,
        "proposer_pubkey":               proposer_pubkey,
        "builder_pubkey":                None,
        "coinbase":                      coinbase,
        "priority_fees_wei":             priority_fees_wei,
        "proposer_fee_recipient":        proposer_fee_recipient,
        "proposer_el_payment_wei":       proposer_el_payment_wei,
        "proposer_el_income_wei":        proposer_el_income_wei,
        "proposer_el_income_rationale":  rationale,
        "burned_fees_wei":               burned_fees_wei,
        "pow_issuance_wei":              pow_issuance_wei,
    }


# ── DB write ───────────────────────────────────────────────────────────────────

def write_block(row: dict, conn: duckdb.DuckDBPyConnection) -> None:
    """Insert a processed block row into the blocks table."""
    slot = row["slot"]
    if slot is not None:
        unix = ETH_GENESIS + slot * 12
    else:
        unix = row["block_timestamp"]
    ts = datetime.fromtimestamp(unix, tz=timezone.utc)
    conn.execute(
        """
        INSERT INTO blocks (
            block_number, block_hash, block_timestamp, slot,
            proposer_pubkey, builder_pubkey, coinbase,
            priority_fees_wei, proposer_fee_recipient, proposer_el_payment_wei,
            proposer_el_income_wei, proposer_el_income_rationale,
            burned_fees_wei, pow_issuance_wei
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            row["block_number"],
            row["block_hash"],
            ts,
            row["slot"],
            row["proposer_pubkey"],
            row["builder_pubkey"],
            row["coinbase"],
            row["priority_fees_wei"],
            row["proposer_fee_recipient"],
            row["proposer_el_payment_wei"],
            row["proposer_el_income_wei"],
            row["proposer_el_income_rationale"],
            row["burned_fees_wei"],
            row["pow_issuance_wei"],
        ],
    )


# ── Orchestrator ───────────────────────────────────────────────────────────────

def _load_relay_map(
    conn: duckdb.DuckDBPyConnection, lower: int, upper: int
) -> dict[str, dict]:
    """Preload relay rows for [lower, upper] into a block_hash-keyed dict.

    Avoids DB access from worker threads (DuckDB allows only one writer).
    Uses ANY_VALUE to deduplicate multiple relay entries per block.
    """
    rows = conn.execute(
        """
        SELECT block_hash,
               ANY_VALUE(proposer_pubkey),
               ANY_VALUE(builder_pubkey),
               ANY_VALUE(proposer_fee_recipient),
               ANY_VALUE(value)
        FROM mev_relay_proposer_payload_delivered
        WHERE block_number BETWEEN ? AND ?
        GROUP BY block_hash
        """,
        [lower, upper],
    ).fetchall()

    return {
        row[0]: {
            "proposer_pubkey":        row[1],
            "builder_pubkey":         row[2],
            "proposer_fee_recipient": row[3],
            "value":                  row[4],
        }
        for row in rows
    }


def run(
    db: DbWorker,
    el_url: str,
    cl_url: str,
    start: int | None = None,
    end: int | None = None,
    data_dir: Path = Path("data"),
    workers: int = 8,
    stop_event: threading.Event | None = None,
    tag: str = "[EL]",
    status: dict | None = None,
    debug: bool = False,
) -> None:
    """
    Process blocks from `start` down to `end`, skipping already-done blocks.

    db         — DbWorker owning the DuckDB connection (all DB calls go through it)
    start      — upper block (default: max block in relay table)
    end        — lower block (default: 0)
    workers    — parallel worker threads for block fetching/processing
    stop_event — optional event; when set, stop after draining in-flight blocks
    tag        — prefix for log lines (used when running concurrently)
    """
    # Signal handling: only register a SIGINT handler if we own the stop signal
    # (i.e. we're running standalone, not inside the concurrent run command).
    _own_signal = stop_event is None
    _stop_ev = stop_event if stop_event is not None else threading.Event()

    if _own_signal:
        def _sigint_handler(sig, frame):
            console.print(f"\n[yellow]{tag} Interrupt — draining in-flight blocks then stopping.[/yellow]")
            _stop_ev.set()
        old_handler = signal.signal(signal.SIGINT, _sigint_handler)

    try:
        # Determine range
        if start is not None:
            upper = start
        else:
            row = db.run(
                lambda c: c.execute(
                    "SELECT MAX(block_number) FROM mev_relay_proposer_payload_delivered"
                ).fetchone()
            )
            upper = int(row[0]) if (row and row[0] is not None) else MERGE_BLOCK
        lower = end if end is not None else 0

        # Already-processed set (loaded once into memory)
        done: set[int] = db.run(
            lambda c: {bn for (bn,) in c.execute("SELECT block_number FROM blocks").fetchall()}
        )

        # Preload relay data for range — avoids DB access from worker threads
        relay_map = db.run(lambda c: _load_relay_map(c, lower, upper))

        console.print(
            f"[cyan]{tag} Range [{lower:,}, {upper:,}] — {len(done):,} blocks already processed, "
            f"{len(relay_map):,} relay rows loaded.[/cyan]"
        )

        # Validator cache: index → (pubkey, withdrawal_addr).
        validator_cache: dict[int, tuple] = {}

        ranged_mode = start is not None and end is not None
        total = upper - lower + 1

        last_update_time   = time.time()
        forward_top        = upper
        n_processed        = 0
        n_errors           = 0
        last_row_data: dict | None = None
        run_start_time     = time.time()
        last_progress_time = time.time()

        def _status_line() -> str:
            elapsed = time.time() - run_start_time
            rate = n_processed / elapsed if elapsed > 0 else 0.0
            if last_row_data is not None:
                block_dt = datetime.fromtimestamp(
                    last_row_data["block_timestamp"], tz=timezone.utc
                ).strftime("%Y-%m-%d %H:%M:%S")
            else:
                block_dt = "…"
            return (
                f"  {block_dt} UTC  "
                f"{n_processed:,}/{total:,} blocks  "
                f"[{rate:.1f} blk/s]"
            )

        _UPDATE_INTERVAL = 6 * 3600  # seconds between xatu refreshes

        live_ctx = Live("", console=console, refresh_per_second=4) if ranged_mode else nullcontext()
        with live_ctx as live:
          with httpx.Client(follow_redirects=True, timeout=30.0) as client:
            with ThreadPoolExecutor(max_workers=workers) as executor:
                futures: dict = {}  # future → block_number
                n = upper

                def _fill_pool() -> None:
                    nonlocal n
                    while n >= lower and len(futures) < workers * 2 and not _stop_ev.is_set():
                        if n not in done:
                            f = executor.submit(
                                _process_block_inner, n, None, client, el_url, cl_url,
                                relay_map, validator_cache,
                            )
                            futures[f] = n
                        n -= 1

                _fill_pool()

                while futures:
                    done_futs, _ = _futures_wait(
                        list(futures.keys()), timeout=0.5, return_when=FIRST_COMPLETED
                    )

                    if not done_futs:
                        stall_secs = time.time() - last_progress_time
                        if stall_secs >= 60:
                            in_flight = sorted(futures.values(), reverse=True)
                            now_str = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S")
                            console.print(
                                f"  {now_str}  {tag} [yellow]stall: no block completed"
                                f" in {stall_secs:.0f}s — {len(futures)} futures in flight,"
                                f" blocks {min(in_flight):,}–{max(in_flight):,}[/yellow]"
                            )
                            last_progress_time = time.time()
                    else:
                        last_progress_time = time.time()

                    for fut in done_futs:
                        block_n = futures.pop(fut)
                        try:
                            row_data = fut.result()
                            db.run(lambda c, _r=row_data: write_block(_r, c))
                            done.add(block_n)
                            last_row_data = row_data
                            n_processed += 1
                            if status is not None:
                                elapsed = time.time() - run_start_time
                                rate = n_processed / elapsed if elapsed > 0 else 0.0
                                block_dt = datetime.fromtimestamp(
                                    row_data["block_timestamp"], tz=timezone.utc
                                ).strftime("%Y-%m-%d %H:%M UTC")
                                status[tag] = (
                                    f"block {block_n:,} ({block_dt})"
                                    f"  {n_processed:,} done  {rate:.1f} blk/s"
                                )
                            if n_processed % 100 == 0:
                                if ranged_mode and live is not None:
                                    live.update(_status_line())
                                else:
                                    elapsed = time.time() - run_start_time
                                    rate = n_processed / elapsed if elapsed > 0 else 0.0
                                    block_dt = datetime.fromtimestamp(
                                        last_row_data["block_timestamp"], tz=timezone.utc
                                    ).strftime("%Y-%m-%d %H:%M")
                                    now_str = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S")
                                    console.print(
                                        f"  {now_str}  {tag} block {block_n:>10,}  ({block_dt} UTC)"
                                        f"  processed={n_processed:,}  errors={n_errors}"
                                        f"  [{rate:.1f} blocks/s]"
                                    )
                        except Exception as exc:
                            console.print(f"[red]{tag} Block {block_n} failed: {exc}[/red]")
                            n_errors += 1

                    # Periodic xatu update (standalone mode only)
                    if _own_signal and time.time() - last_update_time >= _UPDATE_INTERVAL:
                        if futures:
                            _futures_wait(list(futures.keys()))
                            for fut, block_n in list(futures.items()):
                                futures.pop(fut)
                                try:
                                    row_data = fut.result()
                                    db.run(lambda c, _r=row_data: write_block(_r, c))
                                    done.add(block_n)
                                    n_processed += 1
                                except Exception:
                                    n_errors += 1
                        if live is not None:
                            live.stop()
                        # _periodic_update uses the conn directly; safe here because
                        # we've drained all pending db.run() futures above.
                        _periodic_update(
                            db._conn, client, el_url, cl_url, done, forward_top, data_dir,
                            validator_cache=validator_cache,
                        )
                        if live is not None:
                            live.start()
                        def _reload(c):
                            row = c.execute(
                                "SELECT MAX(block_number) FROM mev_relay_proposer_payload_delivered"
                            ).fetchone()
                            if row and row[0] is not None:
                                new_top = int(row[0])
                                if new_top > forward_top:
                                    return new_top, _load_relay_map(c, forward_top + 1, new_top)
                            return forward_top, {}
                        new_top, new_entries = db.run(_reload)
                        relay_map.update(new_entries)
                        forward_top = new_top
                        last_update_time = time.time()

                    if not _stop_ev.is_set():
                        _fill_pool()

          if ranged_mode and live is not None:
              live.update(_status_line())

        console.print(
            f"[green]{tag} Done.[/green] processed={n_processed:,} errors={n_errors}"
        )
    finally:
        if _own_signal:
            signal.signal(signal.SIGINT, old_handler)


def _periodic_update(
    conn: duckdb.DuckDBPyConnection,
    client: httpx.Client,
    el_url: str,
    cl_url: str,
    done: set[int],
    forward_top: int,
    data_dir: Path,
    validator_cache: dict[int, tuple] | None = None,
) -> None:
    """Run xatu update and process any new blocks above forward_top."""
    from cedar import xatu

    console.print("[cyan]Running periodic xatu update…[/cyan]")
    xatu.run_update(conn, data_dir)

    new_top_row = conn.execute(
        "SELECT MAX(block_number) FROM mev_relay_proposer_payload_delivered"
    ).fetchone()
    new_top = int(new_top_row[0]) if (new_top_row and new_top_row[0] is not None) else forward_top

    for fn in range(forward_top + 1, new_top + 1):
        if fn in done:
            continue
        try:
            row_data = _process_block_inner(
                fn, conn, client, el_url, cl_url,
                validator_cache=validator_cache,
            )
            write_block(row_data, conn)
            done.add(fn)
        except Exception as exc:
            console.print(f"[red]Forward block {fn} failed: {exc}[/red]")


# ── Spot-check ─────────────────────────────────────────────────────────────────

def spot_check(
    conn: duckdb.DuckDBPyConnection,
    el_url: str,
    cl_url: str,
    n_samples: int = 100,
) -> None:
    """Sample processed blocks and verify priority_fees; cross-check relay_data rows."""
    sample_rows = conn.execute(
        f"""
        SELECT block_number, proposer_el_income_wei, proposer_fee_recipient,
               proposer_el_income_rationale
        FROM blocks
        WHERE block_number >= {MERGE_BLOCK}
        ORDER BY RANDOM()
        LIMIT {n_samples}
        """
    ).fetchall()

    if not sample_rows:
        console.print("[yellow]No post-merge blocks in blocks table.[/yellow]")
        return

    results_by_rationale: dict[str, list[bool]] = {}
    discrepancies: list[dict] = []

    with httpx.Client(follow_redirects=True, timeout=30.0) as client:
        for block_number, stored_income, stored_recipient, rationale in sample_rows:
            try:
                block = _rpc(client, el_url, "eth_getBlockByNumber", [hex(block_number), False])
                receipts: list[dict] = (
                    _rpc(client, el_url, "eth_getBlockReceipts", [hex(block_number)]) or []
                )
                base_fee_hex = block.get("baseFeePerGas")
                base_fee     = int(base_fee_hex, 16) if base_fee_hex else 0
                computed_pf  = _compute_priority_fees(receipts, base_fee)

                pf_rationales = {
                    "relay_data",
                    "coinbase_is_withdrawal_address",
                    "assume_coinbase_is_proposer",
                }
                if rationale in pf_rationales:
                    match = (computed_pf == stored_income)
                else:
                    match = True

                if rationale == "relay_data":
                    relay = _find_relay_row(conn, block["hash"])
                    if relay:
                        match = match and (
                            (relay["proposer_fee_recipient"] or "").lower()
                            == (stored_recipient or "").lower()
                        )

                results_by_rationale.setdefault(rationale, []).append(match)

                if not match:
                    discrepancies.append({
                        "block":     block_number,
                        "rationale": rationale,
                        "stored":    stored_income,
                        "computed":  computed_pf,
                        "stored_recipient": stored_recipient,
                    })

            except Exception as exc:
                console.print(f"[red]Spot-check block {block_number} failed: {exc}[/red]")

    table = Table(title="Spot-check results")
    table.add_column("Rationale",  style="cyan")
    table.add_column("Samples",    justify="right")
    table.add_column("Matches",    justify="right")
    table.add_column("Match rate", justify="right")

    for rationale in sorted(results_by_rationale):
        matches = results_by_rationale[rationale]
        n_match = sum(matches)
        n_total = len(matches)
        rate    = f"{100 * n_match / n_total:.1f}%" if n_total else "N/A"
        color   = "green" if n_match == n_total else "red"
        table.add_row(rationale, str(n_total), str(n_match), f"[{color}]{rate}[/{color}]")

    console.print(table)

    if discrepancies:
        console.print(f"\n[red]{len(discrepancies)} discrepanc(ies):[/red]")
        for d in discrepancies:
            console.print(
                f"  block {d['block']:,} ({d['rationale']}): "
                f"stored={d['stored']}  computed={d['computed']}"
            )
    else:
        console.print("[green]All spot-checked blocks match.[/green]")
