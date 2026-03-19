"""Gap analysis and coverage visualisation for MEV relay data."""
from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pandas as pd
from rich.console import Console
from rich.table import Table

console = Console()


def _daily_presence(conn: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    """Return a DataFrame of (relay_name, source, event_date) for every relay/day with data."""
    return conn.execute("""
        SELECT
            relay_name,
            source,
            DATE_TRUNC('day', slot_timestamp)::DATE AS event_date
        FROM mev_relay_proposer_payload_delivered
        WHERE slot_timestamp IS NOT NULL
        GROUP BY relay_name, source, DATE_TRUNC('day', slot_timestamp)::DATE
        ORDER BY relay_name, event_date
    """).df()


def compute_gaps(conn: duckdb.DuckDBPyConnection) -> list[dict]:
    """
    For each relay, find contiguous date ranges with no data.

    Returns a list of dicts: {relay_name, gap_start, gap_end} where gap_start and
    gap_end are ISO date strings (inclusive).  Only gaps *within* each relay's
    observed date range are reported; missing data before the relay's first
    appearance or after its last appearance is not reported as a gap.
    """
    df = _daily_presence(conn)
    if df.empty:
        return []

    gaps: list[dict] = []

    for relay, group in df.groupby("relay_name"):
        dates: set[date] = {d.date() if hasattr(d, "date") else d for d in group["event_date"].tolist()}
        first = min(dates)
        last = max(dates)

        gap_start: date | None = None
        d = first
        while d <= last:
            if d not in dates:
                if gap_start is None:
                    gap_start = d
            else:
                if gap_start is not None:
                    gaps.append(
                        {
                            "relay_name": relay,
                            "gap_start": gap_start.isoformat(),
                            "gap_end": (d - timedelta(days=1)).isoformat(),
                        }
                    )
                    gap_start = None
            d += timedelta(days=1)

        if gap_start is not None:
            gaps.append(
                {
                    "relay_name": relay,
                    "gap_start": gap_start.isoformat(),
                    "gap_end": last.isoformat(),
                }
            )

    return gaps


def print_gaps(conn: duckdb.DuckDBPyConnection) -> None:
    """Print a rich table of gaps to the console."""
    gaps = compute_gaps(conn)
    if not gaps:
        console.print("[green]No gaps found.[/green]")
        return

    table = Table(title="MEV Relay Data Gaps", show_lines=True)
    table.add_column("Relay", style="cyan")
    table.add_column("Gap start")
    table.add_column("Gap end")
    table.add_column("Days", justify="right")

    for g in gaps:
        start = date.fromisoformat(g["gap_start"])
        end = date.fromisoformat(g["gap_end"])
        days = (end - start).days + 1
        table.add_row(g["relay_name"], g["gap_start"], g["gap_end"], str(days))

    console.print(table)


def save_gaps_json(conn: duckdb.DuckDBPyConnection, output: Path) -> None:
    gaps = compute_gaps(conn)
    output.write_text(json.dumps(gaps, indent=2))
    console.print(f"Gap report saved to {output} ({len(gaps)} gaps).")


SLOTS_PER_DAY = 86_400 // 12  # 7200 — slots are every 12 seconds


def plot_payload_rate(conn: duckdb.DuckDBPyConnection, output: Path) -> None:
    """
    Save a line chart showing the daily percentage of slots with a delivered payload.

    Calculated as COUNT(DISTINCT block_hash) per day divided by SLOTS_PER_DAY.
    """
    import matplotlib.dates as mdates
    import matplotlib.pyplot as plt

    df = conn.execute("""
        SELECT
            DATE_TRUNC('day', slot_timestamp)::DATE AS event_date,
            COUNT(DISTINCT block_hash) AS delivered_blocks
        FROM mev_relay_proposer_payload_delivered
        WHERE slot_timestamp IS NOT NULL
        GROUP BY DATE_TRUNC('day', slot_timestamp)::DATE
        ORDER BY event_date
    """).df()

    if df.empty:
        console.print("[yellow]No data to plot payload rate.[/yellow]")
        return

    df["pct"] = df["delivered_blocks"] / SLOTS_PER_DAY * 100

    fig, ax = plt.subplots(figsize=(14, 4))
    ax.plot(df["event_date"], df["pct"], linewidth=1, color="#4C72B0")
    ax.set_xlabel("Date")
    ax.set_ylabel("% of slots")
    ax.set_title("Daily Payload Delivery Rate (% of slots)")
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m"))
    ax.xaxis.set_major_locator(mdates.MonthLocator(interval=3))
    ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"{v:.1f}%"))
    ax.set_ylim(0, 100)
    ax.grid(True, axis="both", alpha=0.3, linestyle="--")
    fig.autofmt_xdate()

    plt.tight_layout()
    output.parent.mkdir(parents=True, exist_ok=True)
    plt.savefig(output, dpi=150, bbox_inches="tight")
    plt.close()
    console.print(f"Payload rate chart saved to {output}")


def plot_coverage(conn: duckdb.DuckDBPyConnection, output: Path) -> None:
    """
    Save a horizontal bar chart showing per-relay data coverage.

    Each relay occupies one row.  Coloured segments indicate dates with data;
    white breaks indicate gaps.
    """
    import matplotlib.dates as mdates
    import matplotlib.pyplot as plt
    from matplotlib.patches import Patch

    SOURCE_COLOURS = {"flashbots": "#E87722", "xatu": "#4C72B0"}

    df = _daily_presence(conn)
    if df.empty:
        console.print("[yellow]No data to plot.[/yellow]")
        return

    relays = sorted(df["relay_name"].unique(), key=lambda r: df[df["relay_name"] == r]["event_date"].min())
    n = len(relays)
    relay_source = df.groupby("relay_name")["source"].first()

    fig, ax = plt.subplots(figsize=(14, max(3, n * 0.7)))

    for i, relay in enumerate(relays):
        dates: set[date] = set(df[df["relay_name"] == relay]["event_date"].tolist())
        if not dates:
            continue

        first = min(dates)
        last = max(dates)

        # Build contiguous covered segments
        segments: list[tuple[date, date]] = []  # (start_inclusive, end_exclusive)
        seg_start: date | None = None
        d = first
        while d <= last:
            if d in dates:
                if seg_start is None:
                    seg_start = d
            else:
                if seg_start is not None:
                    segments.append((seg_start, d))
                    seg_start = None
            d += timedelta(days=1)
        if seg_start is not None:
            segments.append((seg_start, last + timedelta(days=1)))

        bars = [
            (mdates.date2num(s), mdates.date2num(e) - mdates.date2num(s))
            for s, e in segments
        ]
        colour = SOURCE_COLOURS.get(relay_source.get(relay, ""), "#888888")
        ax.broken_barh(bars, (i - 0.4, 0.8), facecolors=colour, alpha=0.85)

    legend_handles = [
        Patch(facecolor=c, alpha=0.85, label=src.capitalize())
        for src, c in SOURCE_COLOURS.items()
    ]
    ax.legend(handles=legend_handles, loc="upper right", title="Data source")

    ax.set_yticks(range(n))
    ax.set_yticklabels(relays, fontsize=9)
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y-%m"))
    ax.xaxis.set_major_locator(mdates.MonthLocator(interval=3))
    fig.autofmt_xdate()
    ax.set_xlabel("Date")
    ax.set_title("MEV Relay Data Coverage")
    ax.grid(True, axis="x", alpha=0.3, linestyle="--")
    ax.invert_yaxis()  # first relay at top

    plt.tight_layout()
    output.parent.mkdir(parents=True, exist_ok=True)
    plt.savefig(output, dpi=150, bbox_inches="tight")
    plt.close()
    console.print(f"Coverage chart saved to {output}")
