"""Daily stats computation: ETH supply, staking composition, APRs."""
from __future__ import annotations

import math
from typing import Optional

import duckdb
from rich.console import Console
from rich.live import Live

from cedar.db import ETH_SLOT_SECONDS

# Beacon chain constants (duplicated from cl.py to avoid circular import)
_SLOTS_PER_EPOCH    = 32
_EPOCH_DURATION     = _SLOTS_PER_EPOCH * ETH_SLOT_SECONDS  # 384 seconds
_BASE_REWARD_FACTOR = 64


# ── helpers ────────────────────────────────────────────────────────────────────

def _coverage_slot_bounds(conn: duckdb.DuckDBPyConnection) -> tuple[int, int]:
    """Return (lo_slot, hi_slot): the slot range covered by both blocks and cl_transfers.

    Used by the plot function to restrict charts to fully-covered epochs.
    """
    el = conn.execute(
        "SELECT MIN(slot), MAX(slot) FROM blocks WHERE slot IS NOT NULL AND slot > 0"
    ).fetchone()
    cl = conn.execute(
        "SELECT MIN(slot_number), MAX(slot_number) FROM cl_transfers"
    ).fetchone()
    min_el, max_el = el[0] or 0, el[1] or 0
    min_cl, max_cl = cl[0] or 0, cl[1] or 0
    return max(min_el, min_cl), min(max_el, max_cl)


def _el_slot_bounds(conn: duckdb.DuckDBPyConnection) -> tuple[int, int]:
    """Return (min_slot, max_slot) of ingested EL blocks data."""
    row = conn.execute(
        "SELECT MIN(slot), MAX(slot) FROM blocks WHERE slot IS NOT NULL AND slot > 0"
    ).fetchone()
    return (row[0] or 0), (row[1] or 0)


def _safe_div(num: Optional[float], den: Optional[float]) -> Optional[float]:
    if num is None or den is None or den == 0:
        return None
    return num / den


# ── public API ─────────────────────────────────────────────────────────────────

def set_supply_anchor(
    conn: duckdb.DuckDBPyConnection,
    epoch: int,
    supply_eth: float,
    note: str = "",
) -> None:
    conn.execute(
        "INSERT OR REPLACE INTO supply_anchor (epoch, supply_eth, note) VALUES (?, ?, ?)",
        [epoch, supply_eth, note],
    )
    print(f"Supply anchor set: epoch={epoch}, supply={supply_eth:,.2f} ETH")
    print("Re-run `cedar daily-stats` to propagate the new anchor.")


def _load_el_flows(conn: duckdb.DuckDBPyConnection) -> dict[int, dict]:
    # blocks and cl_transfers are aggregated in separate CTEs to avoid the cross-product
    # fanout that occurs when both are joined to snap_intervals in the same SELECT.
    # Each table is then joined by epoch to produce one row per snapshot interval.
    _slots_per_epoch = _SLOTS_PER_EPOCH  # 32
    rows = conn.execute(f"""
        WITH snap_intervals AS (
            SELECT
                epoch,
                COALESCE(LAG(epoch) OVER (ORDER BY epoch), 0) AS prev_epoch
            FROM cl_snapshots
        ),
        block_flows AS (
            SELECT
                i.epoch,
                COALESCE(SUM(b.burned_fees_wei),        0) / 1e18 AS el_burn_eth,
                COALESCE(SUM(b.pow_issuance_wei),       0) / 1e18 AS pow_issuance_eth,
                COALESCE(SUM(b.proposer_el_income_wei), 0) / 1e18 AS el_validator_income_eth
            FROM snap_intervals i
            LEFT JOIN blocks b
                ON b.slot >  i.prev_epoch * {_slots_per_epoch}
               AND b.slot <= i.epoch      * {_slots_per_epoch}
            GROUP BY i.epoch
        ),
        transfer_flows AS (
            SELECT
                i.epoch,
                COALESCE(SUM(t.deposit_total_gwei),    0) / 1e9 AS deposits_eth,
                COALESCE(SUM(t.withdrawal_total_gwei), 0) / 1e9 AS withdrawals_eth
            FROM snap_intervals i
            LEFT JOIN cl_transfers t
                ON t.slot_number >  i.prev_epoch * {_slots_per_epoch}
               AND t.slot_number <= i.epoch      * {_slots_per_epoch}
            GROUP BY i.epoch
        )
        SELECT
            b.epoch,
            b.el_burn_eth,
            b.pow_issuance_eth,
            b.el_validator_income_eth,
            t.deposits_eth,
            t.withdrawals_eth
        FROM block_flows b
        JOIN transfer_flows t ON t.epoch = b.epoch
    """).fetchall()

    return {
        row[0]: {
            "el_burn_eth":             row[1],
            "pow_issuance_eth":        row[2],
            "el_validator_income_eth": row[3],
            "deposits_eth":            row[4],
            "withdrawals_eth":         row[5],
        }
        for row in rows
    }


def _compute_cl_issuance(
    snap_curr: dict,
    snap_prev: Optional[dict],
    deposits_eth: float,
    withdrawals_eth: float,
) -> Optional[float]:
    if snap_prev is None:
        return None

    # CL issuance = change in total validator balance + withdrawals out - deposits in.
    #
    # Total validator balance is the sum of all granular status buckets plus
    # pending_deposits_gwei (post-Electra deposits not yet in the validator registry).
    #
    # `pending_partial_withdrawals_gwei` is deliberately excluded here.  That field
    # counts requests sitting in the pre-debit queue; their amounts are still reflected
    # in the validator balances until `process_pending_partial_withdrawals` fires,
    # so including them would double-count.
    #
    # Known limitation — sweep-queue timing gap: when the beacon state debits a
    # validator's balance at `withdrawable_epoch`, the corresponding payout enters
    # `state.pending_withdrawals` and is swept to the EL over subsequent blocks (up to
    # MAX_PENDING_WITHDRAWALS_PER_PAYLOAD per block).  If a snapshot falls inside this
    # window, the validator balance has already dropped but
    # `withdrawal_total_value_gwei` has not yet been credited in full.  The resulting
    # per-period error equals `pending_cl_sweep(E) - pending_cl_sweep(E_prev)`, which
    # telescopes to zero over any multi-day window — so aggregate issuance is always
    # correct.  Fixing per-period accuracy would require storing per-entry
    # pending_partial_withdrawals data to reconstruct the in-flight sweep queue; see
    # the project docs for the proposed schema/collection/reconstruction design.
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
    delta_gwei = (
        sum(snap_curr.get(c) or 0 for c in _BALANCE_COLS)
        - sum(snap_prev.get(c) or 0 for c in _BALANCE_COLS)
    )
    return (delta_gwei / 1e9) + withdrawals_eth - deposits_eth


def compute_daily_stats(conn: duckdb.DuckDBPyConnection, export_path: Optional["Path"] = None) -> None:
    _con = Console(stderr=True)

    # 1. Load all snapshots sorted ascending
    with _con.status("Loading CL snapshots…"):
        snap_rows = conn.execute("""
            SELECT epoch, snapshot_timestamp,
                   active_stake_gwei, active_exiting_gwei,
                   entry_queue_gwei, pending_partial_withdrawals_gwei,
                   pending_deposits_gwei,
                   active_slashed_gwei,
                   below_min_activation_balance_gwei, pending_activation_gwei,
                   exited_unslashed_gwei, exited_slashed_gwei, pending_withdrawal_sweep_gwei,
                   withdrawal_done_gwei
            FROM cl_snapshots
            ORDER BY epoch ASC
        """).fetchall()

    if not snap_rows:
        print("No cl_snapshots found. Run `cedar aggregate-cl` first.")
        return

    snapshots = [
        {
            "epoch":                              snap[0],
            "snapshot_timestamp":                 snap[1],
            "active_stake_gwei":                  snap[2],
            "active_exiting_gwei":                snap[3],
            "entry_queue_gwei":                   snap[4],
            "pending_partial_withdrawals_gwei":   snap[5],
            "pending_deposits_gwei":              snap[6],
            "active_slashed_gwei":                snap[7],
            "below_min_activation_balance_gwei":  snap[8],
            "pending_activation_gwei":            snap[9],
            "exited_unslashed_gwei":              snap[10],
            "exited_slashed_gwei":                snap[11],
            "pending_withdrawal_sweep_gwei":      snap[12],
            "withdrawal_done_gwei":               snap[13],
        }
        for snap in snap_rows
    ]

    epochs = [s["epoch"] for s in snapshots]
    snap_by_epoch = {s["epoch"]: s for s in snapshots}

    # 2. EL flows (one SQL query — largest query, may take a while)
    with _con.status("Loading EL flows (blocks + cl_transfers join)…"):
        el_flows = _load_el_flows(conn)

    # EL coverage bounds: epochs whose slot interval falls outside this range
    # have no ingested blocks data — their EL-derived fields are set to NULL.
    min_el_slot, max_el_slot = _el_slot_bounds(conn)

    def _el_covered(epoch: int, prev_epoch: int) -> bool:
        return (
            prev_epoch * _SLOTS_PER_EPOCH >= min_el_slot
            and epoch * _SLOTS_PER_EPOCH <= max_el_slot + 1
        )

    # 3. Supply anchor
    anchor_row = conn.execute(
        "SELECT epoch, supply_eth FROM supply_anchor ORDER BY epoch LIMIT 1"
    ).fetchone()
    anchor_epoch = anchor_row[0] if anchor_row else None
    anchor_supply = anchor_row[1] if anchor_row else None

    # 4. Compute cl_issuance per epoch
    cl_issuance: dict[int, Optional[float]] = {}
    for i, snap in enumerate(snapshots):
        ep = snap["epoch"]
        prev = snapshots[i - 1] if i > 0 else None
        flows = el_flows.get(ep, {})
        cl_issuance[ep] = _compute_cl_issuance(
            snap, prev,
            flows.get("deposits_eth", 0.0),
            flows.get("withdrawals_eth", 0.0),
        )

    # 5. Accumulate supply from anchor outward
    supply: dict[int, Optional[float]] = {ep: None for ep in epochs}

    if anchor_epoch is not None:
        # Snap the anchor to the nearest snapshot epoch if it doesn't land on the grid.
        if anchor_epoch in snap_by_epoch:
            grid_anchor = anchor_epoch
        else:
            grid_anchor = min(epochs, key=lambda e: abs(e - anchor_epoch))
        supply[grid_anchor] = anchor_supply

        # forward pass
        anchor_idx = epochs.index(grid_anchor)
        if anchor_idx is not None:
            for i in range(anchor_idx + 1, len(epochs)):
                ep = epochs[i]
                prev_ep = epochs[i - 1]
                prev_supply = supply[prev_ep]
                if prev_supply is None:
                    continue
                flows = el_flows.get(ep, {})
                cl = cl_issuance.get(ep)
                if cl is None or not _el_covered(ep, prev_ep):
                    supply[ep] = None
                else:
                    supply[ep] = (
                        prev_supply
                        + flows.get("pow_issuance_eth", 0.0)
                        + cl
                        - flows.get("el_burn_eth", 0.0)
                    )

            # backward pass
            for i in range(anchor_idx - 1, -1, -1):
                ep = epochs[i]
                next_ep = epochs[i + 1]
                next_supply = supply[next_ep]
                if next_supply is None:
                    continue
                flows = el_flows.get(next_ep, {})
                cl = cl_issuance.get(next_ep)
                if cl is None or not _el_covered(next_ep, ep):
                    supply[ep] = None
                else:
                    supply[ep] = (
                        next_supply
                        - flows.get("pow_issuance_eth", 0.0)
                        - cl
                        + flows.get("el_burn_eth", 0.0)
                    )

    # 6. Compute APRs and upsert rows
    total = len(snapshots)
    processed = 0
    with Live(console=_con, refresh_per_second=10) as live:
        for i, snap in enumerate(snapshots):
            ep = snap["epoch"]
            prev = snapshots[i - 1] if i > 0 else None
            prev_epoch = prev["epoch"] if prev is not None else 0
            flows = el_flows.get(ep, {})
            el_avail = _el_covered(ep, prev_epoch)

            active_stake_eth = snap["active_stake_gwei"] / 1e9
            exit_queue_eth   = (
                (snap.get("active_exiting_gwei") or 0)
                + (snap.get("active_slashed_gwei") or 0)
            ) / 1e9
            entry_queue_eth  = snap["entry_queue_gwei"] / 1e9
            pending_partial  = snap["pending_partial_withdrawals_gwei"] / 1e9
            eth_supply       = supply[ep]
            cl_iso           = cl_issuance[ep]
            el_income        = flows.get("el_validator_income_eth", 0.0) if el_avail else None
            el_burn          = flows.get("el_burn_eth", 0.0)             if el_avail else None
            pow_iso          = flows.get("pow_issuance_eth", 0.0)        if el_avail else None

            staking_fraction = _safe_div(active_stake_eth, eth_supply)

            # interval duration — derived from epoch gap, not from DB timestamps,
            # so it is immune to any stored-timestamp offset errors.
            interval_years: Optional[float] = None
            if prev is not None:
                secs = (snap["epoch"] - prev["epoch"]) * _EPOCH_DURATION
                if secs > 0:
                    interval_years = secs / (365.25 * 86400)

            cl_apr_validator = _safe_div(_safe_div(cl_iso, active_stake_eth), interval_years)
            el_apr_validator = _safe_div(_safe_div(el_income, active_stake_eth), interval_years)
            cl_apr_supply    = _safe_div(_safe_div(cl_iso, eth_supply), interval_years)
            el_apr_supply    = _safe_div(_safe_div(el_income, eth_supply), interval_years)

            # CL issuance as a fraction of the theoretical maximum.  Uses the
            # average active stake over the interval (snap_prev + snap_curr) so
            # that epochs with large validator inflows don't produce a ratio > 1.
            cl_issuance_pct: Optional[float] = None
            if prev is not None and cl_iso is not None:
                epoch_gap = snap["epoch"] - prev["epoch"]
                avg_active_gwei = (
                    (prev.get("active_stake_gwei")    or 0)
                    + (prev.get("active_exiting_gwei") or 0)
                    + (prev.get("active_slashed_gwei") or 0)
                    + (snap.get("active_stake_gwei")    or 0)
                    + (snap.get("active_exiting_gwei") or 0)
                    + (snap.get("active_slashed_gwei") or 0)
                ) / 2
                max_eth = _BASE_REWARD_FACTOR * math.isqrt(int(avg_active_gwei)) * epoch_gap / 1e9
                if max_eth > 0:
                    cl_issuance_pct = cl_iso / max_eth

            conn.execute("""
                INSERT INTO daily_stats (
                    epoch, snapshot_timestamp,
                    eth_supply_eth, active_stake_eth, entry_queue_eth, exit_queue_eth,
                    pending_partial_eth, staking_fraction,
                    cl_issuance_eth, el_burn_eth, pow_issuance_eth, el_validator_income_eth,
                    cl_apr_validator, el_apr_validator, cl_apr_supply, el_apr_supply,
                    cl_issuance_pct
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (epoch) DO UPDATE SET
                    snapshot_timestamp      = excluded.snapshot_timestamp,
                    eth_supply_eth          = excluded.eth_supply_eth,
                    active_stake_eth        = excluded.active_stake_eth,
                    entry_queue_eth         = excluded.entry_queue_eth,
                    exit_queue_eth          = excluded.exit_queue_eth,
                    pending_partial_eth     = excluded.pending_partial_eth,
                    staking_fraction        = excluded.staking_fraction,
                    cl_issuance_eth         = excluded.cl_issuance_eth,
                    el_burn_eth             = excluded.el_burn_eth,
                    pow_issuance_eth        = excluded.pow_issuance_eth,
                    el_validator_income_eth = excluded.el_validator_income_eth,
                    cl_apr_validator        = excluded.cl_apr_validator,
                    el_apr_validator        = excluded.el_apr_validator,
                    cl_apr_supply           = excluded.cl_apr_supply,
                    el_apr_supply           = excluded.el_apr_supply,
                    cl_issuance_pct         = excluded.cl_issuance_pct
            """, [
                ep,
                snap["snapshot_timestamp"],
                eth_supply,
                active_stake_eth,
                entry_queue_eth,
                exit_queue_eth,
                pending_partial,
                staking_fraction,
                cl_iso,
                el_burn,
                pow_iso,
                el_income,
                cl_apr_validator,
                el_apr_validator,
                cl_apr_supply,
                el_apr_supply,
                cl_issuance_pct,
            ])
            processed += 1
            date_str = snap["snapshot_timestamp"].strftime("%Y-%m-%d")
            live.update(f"Processing {date_str}  {processed}/{total}  ({processed / total * 100:.1f}%)")

    # 8. Summary
    first_ts = snapshots[0]["snapshot_timestamp"]
    last_ts  = snapshots[-1]["snapshot_timestamp"]
    supply_populated = anchor_epoch is not None
    print(
        f"daily_stats: {processed} epochs processed  "
        f"({first_ts.date()} → {last_ts.date()})  "
        f"supply={'populated' if supply_populated else 'NULL (no anchor set)'}"
    )

    if export_path is not None:
        from pathlib import Path as _Path
        export_path = _Path(export_path)
        export_path.parent.mkdir(parents=True, exist_ok=True)
        conn.execute(f"COPY daily_stats TO '{export_path}' (FORMAT PARQUET)")
        print(f"Exported to {export_path}")


def parse_events(path: str) -> "list[tuple]":
    """Parse ``# YYYY-MM-DD: Title`` headings from a markdown file.

    Returns a sorted list of (timestamp, label, full_title, description) tuples.
    """
    import re
    import pandas as pd

    events: list = []
    pattern = re.compile(r"^#\s+(\d{4}-\d{2}-\d{2}):\s+(.+)$")
    current: tuple | None = None
    desc_lines: list[str] = []

    def flush() -> None:
        if current is not None:
            events.append((*current, " ".join(desc_lines).strip()))

    with open(path) as f:
        for line in f:
            m = pattern.match(line.strip())
            if m:
                flush()
                date_str, title = m.group(1), m.group(2)
                current = (pd.Timestamp(date_str, tz="UTC"), title, title)
                desc_lines = []
            elif current is not None:
                stripped = line.strip()
                if stripped:
                    desc_lines.append(stripped)
    flush()
    return sorted(events)


def plot_validator_stats(
    conn: duckdb.DuckDBPyConnection,
    output: "Path",
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    full_range: bool = False,
    events_path: Optional[str] = None,
) -> None:
    """Three-pane staking trends chart (PNG + HTML): staking fraction, queues, validator APR."""
    import json
    import math
    import matplotlib.dates as mdates
    import matplotlib.pyplot as plt
    import matplotlib.ticker as mticker
    import pandas as pd
    import plotly.graph_objects as go
    from plotly.subplots import make_subplots
    from pathlib import Path as _Path

    # ── query ────────────────────────────────────────────────────────────────
    conditions = ["cl_apr_validator IS NOT NULL"]
    params: list = []

    if not full_range:
        lo_slot, hi_slot = _coverage_slot_bounds(conn)
        lo_epoch = (lo_slot // _SLOTS_PER_EPOCH) + 1
        hi_epoch = hi_slot // _SLOTS_PER_EPOCH
        conditions += ["el_apr_validator IS NOT NULL", "epoch >= ?", "epoch <= ?"]
        params += [lo_epoch, hi_epoch]

    if start_date:
        conditions.append("(snapshot_timestamp AT TIME ZONE 'UTC')::DATE >= ?")
        params.append(start_date)
    if end_date:
        conditions.append("(snapshot_timestamp AT TIME ZONE 'UTC')::DATE <= ?")
        params.append(end_date)

    where = " AND ".join(conditions)
    rows = conn.execute(f"""
        SELECT snapshot_timestamp, staking_fraction,
               active_stake_eth, eth_supply_eth,
               entry_queue_eth, exit_queue_eth,
               cl_apr_validator, el_apr_validator
        FROM daily_stats
        WHERE {where}
        ORDER BY snapshot_timestamp ASC
    """, params).fetchall()

    if not rows:
        print("No data in daily_stats. Run `cedar daily-stats` first.")
        return

    # Build a pandas DataFrame with a UTC-aware index (mirrors stakechart's df)
    df = pd.DataFrame(rows, columns=[
        "snapshot_timestamp", "staking_fraction",
        "active_stake_eth", "eth_supply_eth",
        "entry_queue_eth", "exit_queue_eth",
        "cl_apr_validator", "el_apr_validator",
    ])
    df["snapshot_timestamp"] = pd.to_datetime(df["snapshot_timestamp"], utc=True)
    df = df.set_index("snapshot_timestamp").sort_index()

    # Derived columns
    df["entry_queue_eth"] = df["entry_queue_eth"].fillna(0)
    df["exit_queue_eth"]  = df["exit_queue_eth"].fillna(0)
    df["total_in_protocol_fraction"] = (
        (df["active_stake_eth"] + df["entry_queue_eth"] + df["exit_queue_eth"])
        / df["eth_supply_eth"]
    )

    events: list = []
    if events_path:
        events = parse_events(events_path)

    output = _Path(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    html_output = output.with_suffix(".html")

    # ── colour palette (matches stakechart exactly) ───────────────────────────
    ACCENT_BLUE   = "#2170C4"
    ACCENT_ORANGE = "#D4780A"
    ACCENT_GREEN  = "#2A8A3E"
    ACCENT_RED    = "#C0392B"
    BG_PAGE       = "#FFFFFF"
    BG_PANEL      = "#F7F8FA"
    GRID_COLOR    = "#E8EBF2"
    TEXT_COLOR    = "#2C3040"
    DOTTED_COLOR  = "#6B7FA8"
    SPINE_COLOR   = "#C0C5D0"
    EVENT_COLOR   = "#8877AA"

    # =========================================================================
    # PNG (matplotlib)
    # =========================================================================
    plt.rcParams.update({
        "figure.facecolor": BG_PAGE,
        "axes.facecolor":   BG_PANEL,
        "axes.edgecolor":   SPINE_COLOR,
        "axes.labelcolor":  TEXT_COLOR,
        "xtick.color":      TEXT_COLOR,
        "ytick.color":      TEXT_COLOR,
        "text.color":       TEXT_COLOR,
        "grid.color":       GRID_COLOR,
        "grid.linewidth":   0.7,
        "font.family":      "DejaVu Sans",
        "font.size":        9,
    })

    fig, axes = plt.subplots(
        3, 1,
        figsize=(14, 10),
        sharex=True,
        gridspec_kw={"height_ratios": [8, 2, 2], "hspace": 0.08},
    )
    fig.patch.set_facecolor(BG_PAGE)

    dates = df.index.to_pydatetime()

    # Pane 1 – staking fraction
    ax1 = axes[0]
    frac       = df["staking_fraction"] * 100
    total_frac = df["total_in_protocol_fraction"] * 100

    ax1.fill_between(dates, frac, alpha=0.25, color=ACCENT_BLUE)
    ax1.plot(dates, frac, color=ACCENT_BLUE, linewidth=1.5, label="Active stake")
    ax1.plot(dates, total_frac, color=DOTTED_COLOR, linewidth=1.2, linestyle=":",
             label="Active + queues")
    ax1.set_ylabel("% of ETH supply", color=TEXT_COLOR)
    ax1.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f"{v:.0f}%"))
    ax1.set_ylim(bottom=0)
    ax1.grid(True, axis="both")
    ax1.set_title("Ethereum Staking Trends", color=TEXT_COLOR, fontsize=13, pad=10, loc="left")
    leg1 = ax1.legend(frameon=False, loc="upper left")
    for t in leg1.get_texts():
        t.set_color(TEXT_COLOR)

    # Pane 2 – entry/exit queues
    ax2 = axes[1]
    entry = df["entry_queue_eth"] / df["eth_supply_eth"] * 100
    exit_ = -df["exit_queue_eth"] / df["eth_supply_eth"] * 100

    ax2.fill_between(dates, entry, 0, alpha=0.35, color=ACCENT_GREEN, where=entry >= 0)
    ax2.plot(dates, entry, color=ACCENT_GREEN, linewidth=1.2, label="Entry queue")
    ax2.fill_between(dates, exit_, 0, alpha=0.35, color=ACCENT_RED, where=exit_ <= 0)
    ax2.plot(dates, exit_, color=ACCENT_RED, linewidth=1.2, label="Exit queue")
    ax2.axhline(0, color=GRID_COLOR, linewidth=0.8)
    ax2.set_ylabel("% of ETH supply", color=TEXT_COLOR)
    ax2.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f"{abs(v):.1f}%"))
    ax2.grid(True, axis="both")
    leg2 = ax2.legend(frameon=False, loc="upper left")
    for t in leg2.get_texts():
        t.set_color(TEXT_COLOR)

    # Pane 3 – stacked validator APR
    ax3 = axes[2]
    cl_apr = df["cl_apr_validator"].dropna() * 100
    el_apr = df["el_apr_validator"].dropna() * 100
    cl = cl_apr
    el = el_apr.reindex(cl_apr.index)
    d_apr = cl.index.to_pydatetime()
    total_apr = cl + el

    ax3.fill_between(d_apr, cl, alpha=0.4, color=ACCENT_BLUE, label="CL APR")
    ax3.plot(d_apr, cl, color=ACCENT_BLUE, linewidth=1.2)
    ax3.fill_between(d_apr, cl, total_apr, alpha=0.4, color=ACCENT_ORANGE, label="EL APR")
    ax3.plot(d_apr, total_apr, color=ACCENT_ORANGE, linewidth=1.2)
    ax3.set_ylim(bottom=0)
    ax3.set_ylabel("Validator APR", color=TEXT_COLOR)
    ax3.yaxis.set_major_formatter(mticker.FuncFormatter(lambda v, _: f"{v:.1f}%"))
    ax3.grid(True, axis="both")
    leg3 = ax3.legend(frameon=False, loc="upper right")
    for t in leg3.get_texts():
        t.set_color(TEXT_COLOR)

    # Event markers
    y_levels = [0.97, 0.80]
    for i, (date, label, *_rest) in enumerate(events):
        for ax in axes:
            ax.axvline(date, color=EVENT_COLOR, linewidth=0.8, linestyle="--", alpha=0.55, zorder=2)
        y_pos = y_levels[i % len(y_levels)]
        axes[0].text(
            date, y_pos, f" {label}",
            transform=axes[0].get_xaxis_transform(),
            rotation=90, va="top", ha="center",
            fontsize=6.5, color=TEXT_COLOR, alpha=0.8, clip_on=True,
        )

    # Shared x-axis
    ax3.xaxis.set_major_locator(mdates.YearLocator())
    ax3.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))
    ax3.xaxis.set_minor_locator(mdates.MonthLocator(bymonth=[4, 7, 10]))
    ax3.set_xlim(left=dates[0], right=dates[-1])
    fig.autofmt_xdate(rotation=0, ha="center")

    for ax in axes:
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)
        ax.spines["left"].set_color(SPINE_COLOR)
        ax.spines["bottom"].set_color(SPINE_COLOR)

    fig.savefig(output, dpi=150, bbox_inches="tight", facecolor=BG_PAGE)
    plt.close(fig)
    print(f"Saved: {output}")

    # =========================================================================
    # HTML (plotly)
    # =========================================================================
    pfig = make_subplots(
        rows=3, cols=1,
        shared_xaxes=True,
        row_heights=[8 / 12, 2 / 12, 2 / 12],
        vertical_spacing=0.04,
        subplot_titles=["Staking Ratio", "Entry / Exit Queues", "Validator APR"],
    )
    for ann in pfig.layout.annotations:
        ann.update(font=dict(size=11, color=TEXT_COLOR), xanchor="left", x=0)

    pdates = df.index.strftime("%Y-%m-%d")

    # Pane 1
    pfig.add_trace(go.Scatter(
        x=pdates, y=frac,
        fill="tozeroy", fillcolor="rgba(33,112,196,0.25)",
        line=dict(color=ACCENT_BLUE, width=1.5),
        name="Active stake", legend="legend",
        hovertemplate="%{y:.1f}%<extra></extra>",
    ), row=1, col=1)
    pfig.add_trace(go.Scatter(
        x=pdates, y=total_frac,
        line=dict(color=DOTTED_COLOR, width=1.2, dash="dot"),
        name="Active + queues", legend="legend",
        hovertemplate="%{y:.1f}%<extra></extra>",
    ), row=1, col=1)

    # Pane 2
    pfig.add_trace(go.Scatter(
        x=pdates, y=entry,
        fill="tozeroy", fillcolor="rgba(42,138,62,0.35)",
        line=dict(color=ACCENT_GREEN, width=1.2),
        name="Entry queue", legend="legend2", showlegend=False,
        hovertemplate="Entry queue: %{y:.2f}%<extra></extra>",
    ), row=2, col=1)
    pfig.add_trace(go.Scatter(
        x=pdates, y=exit_,
        customdata=(-exit_),
        fill="tozeroy", fillcolor="rgba(192,57,43,0.35)",
        line=dict(color=ACCENT_RED, width=1.2),
        name="Exit queue", legend="legend2", showlegend=False,
        hovertemplate="Exit queue: %{customdata:.2f}%<extra></extra>",
    ), row=2, col=1)

    # Pane 3
    cl_dates = cl.index.strftime("%Y-%m-%d")
    el_mask  = el.notna()
    el_dates = cl.index[el_mask].strftime("%Y-%m-%d")
    pfig.add_trace(go.Scatter(
        x=el_dates, y=total_apr[el_mask],
        customdata=el[el_mask],
        fill="tozeroy", fillcolor="rgba(212,120,10,0.4)",
        line=dict(color=ACCENT_ORANGE, width=1.2),
        name="EL APR", legend="legend3", showlegend=False,
        hovertemplate="EL APR: %{customdata:.2f}%<extra></extra>",
    ), row=3, col=1)
    pfig.add_trace(go.Scatter(
        x=cl_dates, y=cl,
        fill="tozeroy", fillcolor="#A1C2E4",
        line=dict(color=ACCENT_BLUE, width=1.2),
        name="CL APR", legend="legend3", showlegend=False,
        hovertemplate="CL APR: %{y:.2f}%<extra></extra>",
    ), row=3, col=1)

    # Event markers (plotly)
    sorted_events = sorted(events, key=lambda e: e[0])
    MIN_SEP = 60
    if sorted_events:
        origin = sorted_events[0][0]
        pos    = [(e[0] - origin).days for e in sorted_events]
        for _ in range(300):
            moved = False
            for j in range(len(pos) - 1):
                gap = pos[j + 1] - pos[j]
                if gap < MIN_SEP:
                    push = (MIN_SEP - gap) / 2
                    pos[j]     -= push
                    pos[j + 1] += push
                    moved = True
            if not moved:
                break
        label_dates = [origin + pd.Timedelta(days=float(d)) for d in pos]

        for i, (date, label, _title, description) in enumerate(sorted_events):
            pfig.add_shape(
                type="line",
                x0=date, x1=date, y0=0, y1=1,
                xref="x", yref="paper",
                line=dict(color=EVENT_COLOR, width=0.8, dash="dash"),
                opacity=0.55,
            )
            pfig.add_annotation(
                x=label_dates[i], y=0.99,
                yref="y domain", xref="x",
                text=f"  {label}  ",
                textangle=-90, showarrow=False,
                xanchor="center", yanchor="top",
                font=dict(size=10, color=EVENT_COLOR),
                bgcolor="rgba(255,255,255,0.82)",
                bordercolor=SPINE_COLOR, borderpad=3,
            )

    # Layout
    pfig.update_layout(
        paper_bgcolor=BG_PAGE,
        plot_bgcolor=BG_PANEL,
        hovermode="x unified",
        title=dict(
            text="Ethereum Staking Trends",
            font=dict(size=16, color=TEXT_COLOR),
            x=0, xanchor="left",
        ),
        font=dict(family="DejaVu Sans, sans-serif", size=11, color=TEXT_COLOR),
        legend=dict(
            x=0.99, y=0.40, xanchor="right", yanchor="bottom",
            bgcolor="rgba(255,255,255,0.7)", bordercolor=SPINE_COLOR, borderwidth=1,
        ),
        margin=dict(t=120, b=40, l=60, r=20),
    )
    pfig.update_xaxes(
        showgrid=True, gridcolor=GRID_COLOR,
        tickformat="%Y", dtick="M12",
        showline=True, linecolor=SPINE_COLOR,
        mirror=False, hoverformat="%Y-%m-%d", showspikes=False,
    )
    pfig.update_yaxes(
        showgrid=True, gridcolor=GRID_COLOR,
        showline=True, linecolor=SPINE_COLOR,
        mirror=False, rangemode="tozero",
    )
    pfig.update_yaxes(title_text="% of ETH supply", row=1, col=1)
    pfig.update_yaxes(title_text="APR", row=3, col=1)

    y2_abs_max = max(float(entry.max()), float((-exit_).max()))
    step = 2.0
    n_ticks = math.ceil(y2_abs_max / step)
    y2_tickvals = [round(i * step, 10) for i in range(-n_ticks, n_ticks + 1)]
    y2_ticktext = [f"{abs(v):.0f}" for v in y2_tickvals]
    pfig.update_yaxes(
        title_text="%", row=2, col=1,
        rangemode="normal",
        tickvals=y2_tickvals, ticktext=y2_ticktext,
    )

    # JavaScript for event info box and tracking line
    events_json = json.dumps([
        {
            "ms":    int(date.timestamp() * 1000),
            "date":  date.strftime("%Y-%m-%d"),
            "label": label,
            "desc":  description,
        }
        for date, label, _title, description in sorted_events
    ])

    post_script = f"""
(function() {{
    var el = document.getElementById('stakechart');
    var baseShapes      = JSON.parse(JSON.stringify(el.layout.shapes      || []));
    var baseAnnotations = JSON.parse(JSON.stringify(el.layout.annotations || []));
    var SUBTITLE_COUNT  = 3;
    var events          = {events_json};
    var lastNearestIdx  = -1;
    var isHighlighting  = false;

    var box = document.createElement('div');
    box.style.cssText = [
        'position:absolute','width:640px',
        'background:rgba(255,255,255,0.96)','border:1px solid #C0C5D0',
        'border-radius:4px','padding:10px 13px',
        'font-family:"DejaVu Sans",sans-serif','font-size:12px',
        'color:#2C3040','line-height:1.5','display:none',
        'pointer-events:none','z-index:10','box-sizing:border-box',
    ].join(';');
    el.style.position = 'relative';
    el.appendChild(box);

    function positionBox() {{
        var fl = el._fullLayout;
        if (!fl) return;
        box.style.top   = '4px';
        box.style.right = (fl.margin.r + 8) + 'px';
    }}
    positionBox();
    el.on('plotly_relayout', positionBox);

    var trackLine = document.createElement('div');
    trackLine.style.cssText = [
        'position:absolute','width:1px','background:#8899AA',
        'pointer-events:none','display:none','z-index:5',
    ].join(';');
    el.appendChild(trackLine);

    function moveTrackLine(clientX) {{
        var fl = el._fullLayout;
        if (!fl) return;
        var rect = el.getBoundingClientRect();
        trackLine.style.left   = (clientX - rect.left) + 'px';
        trackLine.style.top    = fl.margin.t + 'px';
        trackLine.style.height = (fl.height - fl.margin.t - fl.margin.b) + 'px';
        trackLine.style.display = 'block';
    }}

    function highlightEvent(idx) {{
        var shapes = JSON.parse(JSON.stringify(baseShapes));
        var s = shapes[idx];
        if (s) {{
            s.line.color = '#2C3040'; s.line.width = 2.0;
            s.line.dash = 'solid';    s.opacity = 1.0;
            shapes.splice(idx, 1); shapes.push(s);
        }}
        var annotations = JSON.parse(JSON.stringify(baseAnnotations));
        var ann = annotations[SUBTITLE_COUNT + idx];
        if (ann) {{
            ann.font.color = '#2C3040'; ann.font.size = 12;
            ann.bgcolor = 'rgba(255,255,255,0.97)';
            ann.bordercolor = '#2C3040';
            annotations.splice(SUBTITLE_COUNT + idx, 1);
            annotations.push(ann);
        }}
        isHighlighting = true;
        Plotly.relayout(el, {{ shapes: shapes, annotations: annotations }})
              .then(function() {{ isHighlighting = false; }});
    }}

    function restoreBase() {{
        isHighlighting = true;
        Plotly.relayout(el, {{ shapes: baseShapes, annotations: baseAnnotations }})
              .then(function() {{ isHighlighting = false; }});
    }}

    el.on('plotly_hover', function(data) {{
        if (!data.points || !data.points.length || !events.length) return;
        var x = new Date(data.points[0].x).getTime();
        if (data.event) moveTrackLine(data.event.clientX);
        var nearestIdx = 0, nearest = events[0];
        var minDist = Math.abs(x - events[0].ms);
        events.forEach(function(ev, i) {{
            var d = Math.abs(x - ev.ms);
            if (d < minDist) {{ minDist = d; nearest = ev; nearestIdx = i; }}
        }});
        if (nearestIdx !== lastNearestIdx) {{
            lastNearestIdx = nearestIdx;
            highlightEvent(nearestIdx);
        }}
        box.innerHTML =
            '<div style="font-weight:600;color:#8899AA;margin-bottom:5px;">' +
            '&#x1F4C5; ' + nearest.date + ' \u2014 ' + nearest.label + '</div>' +
            '<div>' + nearest.desc + '</div>';
        box.style.display = 'block';
    }});

    el.on('plotly_unhover', function() {{
        if (isHighlighting) return;
        trackLine.style.display = 'none';
        box.style.display = 'none';
        if (lastNearestIdx !== -1) {{
            lastNearestIdx = -1;
            restoreBase();
        }}
    }});

    el.addEventListener('mousemove', function(e) {{
        if (trackLine.style.display !== 'none') moveTrackLine(e.clientX);
    }});
}})();
"""
    pfig.write_html(
        str(html_output),
        include_plotlyjs="cdn",
        div_id="stakechart",
        post_script=post_script,
        config={"displayModeBar": False},
    )
    print(f"Saved: {html_output}")


def show_daily_stats(
    conn: duckdb.DuckDBPyConnection,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    n: int = 30,
) -> None:
    from rich.console import Console
    from rich.table import Table

    conditions = []
    params: list = []
    if start_date:
        conditions.append("(snapshot_timestamp AT TIME ZONE 'UTC')::DATE >= ?")
        params.append(start_date)
    if end_date:
        conditions.append("(snapshot_timestamp AT TIME ZONE 'UTC')::DATE <= ?")
        params.append(end_date)

    where = ("WHERE " + " AND ".join(conditions)) if conditions else ""
    sql = f"""
        SELECT epoch, snapshot_timestamp,
               eth_supply_eth, active_stake_eth,
               cl_issuance_eth, el_burn_eth,
               cl_apr_validator, el_apr_validator,
               cl_issuance_pct
        FROM daily_stats
        {where}
        ORDER BY epoch DESC
        LIMIT {n}
    """
    rows = conn.execute(sql, params).fetchall()

    table = Table(title="Daily Stats", show_lines=False)
    table.add_column("epoch",          style="cyan",    justify="right")
    table.add_column("date",           style="white")
    table.add_column("supply ETH",     style="green",   justify="right")
    table.add_column("active stake",   style="blue",    justify="right")
    table.add_column("cl_issuance",    style="yellow",  justify="right")
    table.add_column("el_burn",        style="red",     justify="right")
    table.add_column("cl_apr%",        style="magenta", justify="right")
    table.add_column("el_apr%",        style="magenta", justify="right")
    table.add_column("issuance_eff%",  style="cyan",    justify="right")

    def fmt_eth(v: Optional[float]) -> str:
        return f"{v:>16,.2f}" if v is not None else "N/A"

    def fmt_apr(v: Optional[float]) -> str:
        return f"{v * 100:.2f}%" if v is not None else "N/A"

    def fmt_pct(v: Optional[float]) -> str:
        return f"{v * 100:.1f}%" if v is not None else "N/A"

    for row in rows:
        epoch, ts, supply, stake, cl_iso, el_burn, cl_apr, el_apr, iso_pct = row
        table.add_row(
            str(epoch),
            str(ts.date()),
            fmt_eth(supply),
            fmt_eth(stake),
            fmt_eth(cl_iso),
            fmt_eth(el_burn),
            fmt_apr(cl_apr),
            fmt_apr(el_apr),
            fmt_pct(iso_pct),
        )

    Console().print(table)
