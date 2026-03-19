"""Command-line interface for cedar."""
from __future__ import annotations

import signal
import threading
from pathlib import Path
from typing import Annotated, Optional

import httpx
import typer

from cedar.db import DEFAULT_DB_PATH, DbWorker, get_db

app = typer.Typer(help="Consensus Economics Data Aggregation and Reporting")

# ── shared option types ────────────────────────────────────────────────────────

DbOpt = Annotated[
    Path,
    typer.Option("--db", help="Path to DuckDB database file.", show_default=True),
]
DataDirOpt = Annotated[
    Path,
    typer.Option("--data-dir", help="Root directory for downloaded raw files.", show_default=True),
]
DEFAULT_DATA_DIR = Path("data")

_DEFAULT_EL = "http://localhost:8545"
_DEFAULT_CL = "http://localhost:5052"

ElOpt = Annotated[
    str,
    typer.Option("--el", help="Execution-layer RPC URL (reth).", show_default=True),
]
ClOpt = Annotated[
    str,
    typer.Option("--cl", help="Consensus-layer REST URL (lighthouse).", show_default=True),
]
WorkersOpt = Annotated[
    int,
    typer.Option("--workers", help="Parallel worker threads."),
]


# ── preflight checks ───────────────────────────────────────────────────────────

def _check_el(el_url: str) -> None:
    """Verify the execution-layer client is reachable; exit on failure."""
    try:
        resp = httpx.post(
            el_url,
            json={"jsonrpc": "2.0", "id": 1, "method": "eth_blockNumber", "params": []},
            timeout=10.0,
        )
        resp.raise_for_status()
    except Exception:
        typer.echo(f"Unable to query API for Execution client at {el_url}", err=True)
        raise typer.Exit(1)


def _check_cl(cl_url: str) -> None:
    """Verify the consensus-layer client is reachable; exit on failure."""
    try:
        resp = httpx.get(f"{cl_url}/eth/v1/node/version", timeout=10.0)
        resp.raise_for_status()
    except Exception:
        typer.echo(f"Unable to query API for Consensus client at {cl_url}", err=True)
        raise typer.Exit(1)


# ── sync (concurrent orchestrator) ────────────────────────────────────────────

@app.command("sync")
def run_cmd(
    db: DbOpt = DEFAULT_DB_PATH,
    data_dir: DataDirOpt = DEFAULT_DATA_DIR,
    el: ElOpt = _DEFAULT_EL,
    cl: ClOpt = _DEFAULT_CL,
    workers: WorkersOpt = 8,
    debug: bool = typer.Option(False, "--debug", help="Enable verbose diagnostic logging."),
) -> None:
    """Full sync: ingest relay data, then run all three workflows concurrently.

    \b
    Steps:
      1. Check flashbots data is present; ingest if missing.
      2. Update xatu relay parquet files.
      3. Start three concurrent workflows:
           [EL]   process EL blocks for income / burn / PoW issuance
           [CL-T] populate cl_transfers with per-slot deposits and withdrawals
           [CL-S] take daily CL validator-balance snapshots (waits for [CL-T])
    """
    from cedar import xatu, flashbots, blocks as blocks_mod
    from cedar import cl_transfers as cl_transfers_mod
    from cedar import cl as cl_module
    from rich.console import Console

    _check_el(el)
    _check_cl(cl)

    console = Console()
    conn = get_db(db)

    # ── Step 1: flashbots ──────────────────────────────────────────────────────
    row = conn.execute(
        "SELECT COUNT(*) FROM ingested_files WHERE file_key LIKE 'flashbots/%'"
    ).fetchone()
    if not row or row[0] == 0:
        console.print("[cyan]No flashbots data found — running ingest-flashbots…[/cyan]")
        flashbots.run_full_ingest(conn, data_dir)

    # ── Step 2: xatu update ───────────────────────────────────────────────────
    xatu.run_update(conn, data_dir)

    # ── Step 3: concurrent workflows ──────────────────────────────────────────
    stop_event           = threading.Event()
    new_transfers_event  = threading.Event()  # CL-T signals CL-S when new slots are written
    workflow_status: dict[str, str] = {}

    errors: list[str] = []

    # All three workflows share ONE DbWorker which owns the single DuckDB
    # connection.  The DbWorker's dedicated thread is the only OS thread that
    # ever touches the connection, eliminating all DuckDB thread-safety issues.
    #
    # IMPORTANT: reuse the connection opened above for startup — do NOT open a
    # second connection to the same file.  DuckDB's WAL checkpointing blocks
    # when a second connection is open (even if idle), causing all db.run()
    # callers to hang indefinitely.
    db_worker = DbWorker(conn)

    def _sigint_handler(sig, frame):
        console.print("\n[yellow]Stopping all workflows after current operations…[/yellow]")
        for wf_tag, msg in sorted(workflow_status.items()):
            console.print(f"  [cyan]{wf_tag}[/cyan] {msg}")
        console.print(f"  [cyan]DbWorker[/cyan] queue depth: {db_worker.queue_depth}")
        stop_event.set()

    old_handler = signal.signal(signal.SIGINT, _sigint_handler)

    def _run_el() -> None:
        try:
            blocks_mod.run(
                db_worker, el, cl,
                data_dir=data_dir,
                workers=workers,
                stop_event=stop_event,
                tag="[EL]",
                status=workflow_status,
                debug=debug,
            )
        except Exception as exc:
            errors.append(f"[EL] {exc}")
            console.print(f"[red][EL] workflow error: {exc}[/red]")

    def _run_cl_transfers() -> None:
        try:
            cl_transfers_mod.run(
                db_worker, cl,
                workers=workers,
                stop_event=stop_event,
                new_transfers_event=new_transfers_event,
                tag="[CL-T]",
                status=workflow_status,
                debug=debug,
            )
        except Exception as exc:
            errors.append(f"[CL-T] {exc}")
            console.print(f"[red][CL-T] workflow error: {exc}[/red]")

    def _run_cl_snapshots() -> None:
        try:
            cl_module.run(
                db_worker, cl_url=cl,
                stop_event=stop_event,
                new_transfers_event=new_transfers_event,
                tag="[CL-S]",
                status=workflow_status,
                debug=debug,
            )
        except Exception as exc:
            errors.append(f"[CL-S] {exc}")
            console.print(f"[red][CL-S] workflow error: {exc}[/red]")

    threads = [
        threading.Thread(target=_run_el,            name="workflow-el",            daemon=True),
        threading.Thread(target=_run_cl_transfers,  name="workflow-cl-transfers",  daemon=True),
        threading.Thread(target=_run_cl_snapshots,  name="workflow-cl-snapshots",  daemon=True),
    ]

    try:
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        db_worker.stop()
    finally:
        signal.signal(signal.SIGINT, old_handler)

    if errors:
        for e in errors:
            console.print(f"[red]Workflow failed: {e}[/red]")
        raise typer.Exit(1)

    console.print("[green]All workflows complete.[/green]")


# ── data ingestion ─────────────────────────────────────────────────────────────

@app.command("ingest-xatu")
def ingest(
    db: DbOpt = DEFAULT_DB_PATH,
    data_dir: DataDirOpt = DEFAULT_DATA_DIR,
    start: Annotated[
        Optional[str],
        typer.Option("--start", help="Start date (YYYY-MM-DD). Defaults to 2022-09-01."),
    ] = None,
    end: Annotated[
        Optional[str],
        typer.Option("--end", help="End date (YYYY-MM-DD). Defaults to yesterday."),
    ] = None,
) -> None:
    """Full ingest of xatu parquet files (download + load into DuckDB)."""
    from datetime import date
    from cedar import xatu

    start_date = date.fromisoformat(start) if start else xatu.XATU_START_DATE
    end_date   = date.fromisoformat(end)   if end   else None

    conn = get_db(db)
    xatu.run_full_ingest(conn, data_dir, start=start_date, end=end_date)


@app.command()
def ingest_flashbots(
    db: DbOpt = DEFAULT_DB_PATH,
    data_dir: DataDirOpt = DEFAULT_DATA_DIR,
) -> None:
    """Download and ingest the Flashbots public relay dataset from S3."""
    from cedar import flashbots

    conn = get_db(db)
    flashbots.run_full_ingest(conn, data_dir)


# ── workflow (a): EL blocks ────────────────────────────────────────────────────

@app.command("process-blocks")
def process_blocks(
    db: DbOpt = DEFAULT_DB_PATH,
    data_dir: DataDirOpt = DEFAULT_DATA_DIR,
    el: ElOpt = _DEFAULT_EL,
    cl: ClOpt = _DEFAULT_CL,
    start: Annotated[
        Optional[int],
        typer.Option("--start", help="Upper block number (default: max in relay table)."),
    ] = None,
    end: Annotated[
        Optional[int],
        typer.Option("--end", help="Lower block number (default: 0)."),
    ] = None,
    workers: WorkersOpt = 8,
) -> None:
    """Workflow (a): process blocks top-down, computing per-block EL income."""
    from cedar import blocks

    _check_el(el)
    _check_cl(cl)
    conn = get_db(db)
    db_worker = DbWorker(conn)
    try:
        blocks.run(db_worker, el, cl, start=start, end=end, data_dir=data_dir, workers=workers)
    finally:
        db_worker.stop()


# ── workflow (b): CL transfers ─────────────────────────────────────────────────

@app.command("ingest-cl-transfers")
def ingest_cl_transfers(
    db: DbOpt = DEFAULT_DB_PATH,
    cl: ClOpt = _DEFAULT_CL,
    start: Annotated[
        Optional[int],
        typer.Option("--start", help="Upper slot number (default: latest finalized slot)."),
    ] = None,
    end: Annotated[
        Optional[int],
        typer.Option("--end", help="Lower slot number (default: 0, beacon genesis)."),
    ] = None,
    workers: WorkersOpt = 8,
) -> None:
    """Workflow (b): populate cl_transfers with per-slot deposits and withdrawals."""
    from cedar import cl_transfers

    _check_cl(cl)
    conn = get_db(db)
    db_worker = DbWorker(conn)
    try:
        cl_transfers.run(db_worker, cl, start_slot=start, end_slot=end if end is not None else 0, workers=workers)
    finally:
        db_worker.stop()


# ── workflow (c): CL snapshots ─────────────────────────────────────────────────

@app.command("aggregate-cl")
def aggregate_cl(
    db: DbOpt = DEFAULT_DB_PATH,
    cl: ClOpt = _DEFAULT_CL,
    start_epoch: Annotated[
        Optional[int],
        typer.Option("--start-epoch", help="Highest epoch to snapshot (default: derived from finalized slot)."),
    ] = None,
    end_epoch: Annotated[
        int,
        typer.Option("--end-epoch", help="Lowest epoch to snapshot (default: 0, beacon genesis)."),
    ] = 0,
) -> None:
    """Workflow (c): snapshot CL validator balances at daily intervals, top-down.

    Waits for cl_transfers coverage before each snapshot so the issuance check
    can run immediately.  Run `cedar ingest-cl-transfers` concurrently or first.
    """
    from cedar import cl as cl_module

    _check_cl(cl)
    conn = get_db(db)
    db_worker = DbWorker(conn)
    try:
        cl_module.run(db_worker, cl_url=cl, start_epoch=start_epoch, end_epoch=end_epoch)
    finally:
        db_worker.stop()


# ── stats ──────────────────────────────────────────────────────────────────────

@app.command("set-supply-anchor")
def set_supply_anchor_cmd(
    epoch: Annotated[int, typer.Option("--epoch", help="Epoch for the supply anchor.")] = ...,
    supply_eth: Annotated[float, typer.Option("--supply-eth", help="Total ETH supply at that epoch.")] = ...,
    note: Annotated[str, typer.Option("--note", help="Optional label / source.")] = "",
    db: DbOpt = DEFAULT_DB_PATH,
) -> None:
    """Set a known ETH supply value used as anchor for daily-stats accumulation."""
    from cedar import stats

    conn = get_db(db)
    stats.set_supply_anchor(conn, epoch, supply_eth, note)


@app.command("daily-stats")
def daily_stats_cmd(
    db: DbOpt = DEFAULT_DB_PATH,
    export: Annotated[
        bool,
        typer.Option("--export", "-e", help="Export daily_stats to a Parquet file after computing."),
    ] = False,
    export_path: Annotated[
        Path,
        typer.Option("--export-path", help="Parquet export path (default: data/daily_stats.parquet)."),
    ] = Path("data/daily_stats.parquet"),
) -> None:
    """Compute (or refresh) the daily_stats table from cl_snapshots + blocks + cl_transfers."""
    from cedar import stats

    conn = get_db(db)
    stats.compute_daily_stats(conn, export_path=export_path if export else None)


@app.command("plot-stats")
def plot_stats_cmd(
    db: DbOpt = DEFAULT_DB_PATH,
    output: Annotated[
        Path,
        typer.Option("--output", "-o", help="Output PNG path (HTML saved alongside with .html extension)."),
    ] = Path("data/staking_trends.png"),
    start: Annotated[
        Optional[str],
        typer.Option("--start", help="Start date (YYYY-MM-DD)."),
    ] = None,
    end: Annotated[
        Optional[str],
        typer.Option("--end", help="End date (YYYY-MM-DD)."),
    ] = None,
    full_range: Annotated[
        bool,
        typer.Option("--full-range", help="Plot all epochs with CL data; EL fields are NULL where blocks haven't been synced yet."),
    ] = False,
    events: Annotated[
        Optional[Path],
        typer.Option("--events", help="Markdown file with key events (# YYYY-MM-DD: Title format)."),
    ] = None,
) -> None:
    """Plot staking trends to PNG and interactive HTML.

    \b
    Produces a three-pane chart:
      1. Active stake (and total in-protocol) as % of ETH supply
      2. Entry / exit queue sizes
      3. Validator APR (CL + EL stacked)
    """
    from cedar import stats

    conn = get_db(db)
    stats.plot_validator_stats(
        conn, output,
        start_date=start, end_date=end,
        full_range=full_range,
        events_path=str(events) if events else None,
    )


# ── debug functions ────────────────────────────────────────────────────────────

@app.command("plot-relay-gaps", rich_help_panel="Debug functions")
def plot(
    db: DbOpt = DEFAULT_DB_PATH,
    output: Annotated[
        Path,
        typer.Option("--output", "-o", help="Output image path (PNG or SVG)."),
    ] = Path("data/relay_coverage.png"),
) -> None:
    """Generate a relay-coverage chart and save it to disk."""
    from cedar import gaps as gaps_mod

    conn = get_db(db)
    gaps_mod.plot_coverage(conn, output)
    rate_output = output.with_stem(
        output.stem.replace("relay_coverage", "payload_rate")
        if "relay_coverage" in output.stem
        else output.stem + "_payload_rate"
    )
    gaps_mod.plot_payload_rate(conn, rate_output)


@app.command("spot-check", rich_help_panel="Debug functions")
def spot_check(
    db: DbOpt = DEFAULT_DB_PATH,
    el: ElOpt = _DEFAULT_EL,
    cl: ClOpt = _DEFAULT_CL,
    samples: Annotated[
        int,
        typer.Option("--samples", help="Number of blocks to sample."),
    ] = 100,
) -> None:
    """Spot-check processed blocks by re-fetching priority fees from the EL node."""
    from cedar import blocks

    _check_el(el)
    _check_cl(cl)
    conn = get_db(db)
    blocks.spot_check(conn, el, cl, n_samples=samples)


@app.command("bisect-issuance", rich_help_panel="Debug functions")
def bisect_issuance_cmd(
    db: DbOpt = DEFAULT_DB_PATH,
    cl: ClOpt = _DEFAULT_CL,
    epoch_lo: Annotated[int, typer.Option("--epoch-lo", help="Lower boundary epoch.")] = ...,
    epoch_hi: Annotated[int, typer.Option("--epoch-hi", help="Upper boundary epoch.")] = ...,
) -> None:
    """Binary-search for the epoch interval responsible for an issuance anomaly."""
    from cedar import cl as cl_module

    _check_cl(cl)
    conn = get_db(db)
    cl_module.bisect_issuance(epoch_lo, epoch_hi, cl_url=cl, conn=conn)
