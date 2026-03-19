"""Download and ingest xatu mev_relay_proposer_payload_delivered parquet files."""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import duckdb
import httpx
from rich.console import Console
from rich.progress import BarColumn, Progress, TaskProgressColumn, TextColumn, TimeRemainingColumn

from cedar.db import SLOT_TO_TS_SQL

console = Console()

# MEV-boost launched around the Merge (Sep 15 2022); earlier dates return 404.
XATU_START_DATE = date(2022, 9, 1)

_URL_TEMPLATE = (
    "https://data.ethpandaops.io/xatu/mainnet/databases/default/"
    "mev_relay_proposer_payload_delivered/{year}/{month}/{day}.parquet"
)


def _url(d: date) -> str:
    return _URL_TEMPLATE.format(year=d.year, month=d.month, day=d.day)


def _local_path(data_dir: Path, d: date) -> Path:
    return data_dir / "xatu" / str(d.year) / f"{d.month:02d}" / f"{d.day:02d}.parquet"


def _file_key(d: date) -> str:
    return f"xatu/{d.isoformat()}"


def download_date(d: date, data_dir: Path, client: httpx.Client) -> Path | None:
    """Download xatu parquet for date d. Returns local path, or None if unavailable."""
    dest = _local_path(data_dir, d)
    if dest.exists():
        return dest

    dest.parent.mkdir(parents=True, exist_ok=True)
    url = _url(d)
    try:
        with client.stream("GET", url) as r:
            if r.status_code == 404:
                return None
            r.raise_for_status()
            with dest.open("wb") as f:
                for chunk in r.iter_bytes(chunk_size=65_536):
                    f.write(chunk)
    except (httpx.HTTPStatusError, httpx.RequestError) as exc:
        dest.unlink(missing_ok=True)
        console.print(f"[red]Failed {url}: {exc}[/red]")
        return None

    return dest


def _parquet_cols(conn: duckdb.DuckDBPyConnection, path: Path) -> set[str]:
    """Return the lowercase column names present in a parquet file."""
    rows = conn.execute(
        f"DESCRIBE SELECT * FROM read_parquet('{path}') LIMIT 0"
    ).fetchall()
    return {r[0].lower() for r in rows}


def ingest_file(conn: duckdb.DuckDBPyConnection, path: Path, file_date: date) -> int:
    """Ingest one xatu parquet file. Returns row count ingested (0 if already done)."""
    key = _file_key(file_date)
    if conn.execute("SELECT 1 FROM ingested_files WHERE file_key = ?", [key]).fetchone():
        return 0

    try:
        cols = _parquet_cols(conn, path)
    except Exception as exc:
        console.print(f"[red]Cannot read schema of {path}: {exc}[/red]")
        raise

    def sel(field: str, cast_as: str | None = None) -> str:
        """Return 'TRY_CAST(field AS type) AS field' or 'NULL AS field' if absent."""
        if field not in cols:
            return f"NULL AS {field}"
        if cast_as:
            return f"TRY_CAST({field} AS {cast_as}) AS {field}"
        return f"{field}"

    # value is UInt256 in xatu; HUGEINT covers all practical MEV payment sizes.
    value_expr = (
        "TRY_CAST(value AS HUGEINT) AS value" if "value" in cols else "NULL AS value"
    )

    path_str = str(path).replace("'", "''")

    # Count rows in parquet so we can record the ingested row count.
    n = conn.execute(f"SELECT COUNT(*) FROM read_parquet('{path_str}')").fetchone()[0]

    try:
        conn.execute(f"""
            INSERT INTO mev_relay_proposer_payload_delivered
                (slot, epoch, relay_name, block_number, block_hash, builder_pubkey,
                 proposer_pubkey, proposer_fee_recipient, gas_limit, gas_used, value,
                 num_tx, slot_timestamp, event_date_time, source, file_date)
            SELECT
                {sel('slot',                 'BIGINT')},
                {sel('epoch',                'BIGINT')},
                {sel('relay_name')},
                {sel('block_number',         'BIGINT')},
                {sel('block_hash')},
                {sel('builder_pubkey')},
                {sel('proposer_pubkey')},
                {sel('proposer_fee_recipient')},
                {sel('gas_limit',            'BIGINT')},
                {sel('gas_used',             'BIGINT')},
                {value_expr},
                {sel('num_tx',               'INTEGER')},
                {SLOT_TO_TS_SQL}             AS slot_timestamp,
                {sel('event_date_time',      'TIMESTAMP')},
                'xatu'                       AS source,
                DATE '{file_date.isoformat()}' AS file_date
            FROM read_parquet('{path_str}')
        """)
    except Exception as exc:
        # Surface the parquet schema to help diagnose column name / type mismatches.
        schema = conn.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{path_str}') LIMIT 0"
        ).fetchdf()
        console.print(f"[red]Insert failed for {path}.[/red]")
        console.print(schema[["column_name", "column_type"]].to_string(index=False))
        raise

    conn.execute(
        "INSERT INTO ingested_files (file_key, ingested_at, row_count) VALUES (?, ?, ?)",
        [key, datetime.now(timezone.utc), n],
    )
    return n


def run_full_ingest(
    conn: duckdb.DuckDBPyConnection,
    data_dir: Path,
    start: date = XATU_START_DATE,
    end: date | None = None,
    prior_last: date | None = None,
) -> None:
    """Download and ingest all available xatu parquet files from start to end.

    prior_last: the last date already in the DB before this run, used as a
    fallback when no files are downloaded so that trailing unavailable dates
    (dataset not yet published) are not misreported as gaps.
    """
    if end is None:
        end = date.today() - timedelta(days=1)

    dates = [start + timedelta(days=i) for i in range((end - start).days + 1)]
    n_downloaded = n_rows = 0
    unavailable_dates: list[date] = []
    last_available: date | None = None

    with httpx.Client(timeout=120.0, follow_redirects=True) as client:
        with Progress(
            TextColumn("[progress.description]{task.description}"),
            BarColumn(),
            TaskProgressColumn(),
            TimeRemainingColumn(),
            console=console,
        ) as progress:
            task = progress.add_task("xatu", total=len(dates))
            for d in dates:
                progress.update(task, description=f"xatu {d}")
                path = download_date(d, data_dir, client)
                if path is None:
                    unavailable_dates.append(d)
                else:
                    last_available = d
                    n_downloaded += 1
                    n_rows += ingest_file(conn, path, d)
                progress.advance(task)

    # Split unavailable dates into genuine gaps (before the latest successful
    # download) and trailing dates (after it, expected when recent files aren't
    # published yet).  When nothing was downloaded this run, use prior_last as
    # the reference so that "not yet published" trailing dates aren't reported
    # as gaps.
    effective_last = last_available if last_available is not None else prior_last
    if effective_last is not None:
        gaps = [d for d in unavailable_dates if d < effective_last]
        has_trailing = any(d > effective_last for d in unavailable_dates)
    else:
        gaps = unavailable_dates
        has_trailing = False

    def _compress_ranges(dates_list: list[date]) -> str:
        """Compress a sorted list of dates into a human-readable range string."""
        dates_list = sorted(dates_list)
        ranges: list[str] = []
        range_start = range_end = dates_list[0]
        for d in dates_list[1:]:
            if (d - range_end).days == 1:
                range_end = d
            else:
                ranges.append(str(range_start) if range_start == range_end else f"{range_start}–{range_end}")
                range_start = range_end = d
        ranges.append(str(range_start) if range_start == range_end else f"{range_start}–{range_end}")
        return ", ".join(ranges)

    parts: list[str] = [f"{n_downloaded} files downloaded"]
    if gaps:
        parts.append(f"{len(gaps)} date gap{'s' if len(gaps) != 1 else ''} ({_compress_ranges(gaps)})")
    if effective_last is not None:
        parts.append(f"latest available date: {effective_last}")

    console.print(f"[green]xatu:[/green] {', '.join(parts)}, {n_rows:,} new rows inserted.")


def run_update(conn: duckdb.DuckDBPyConnection, data_dir: Path) -> None:
    """Download and ingest any xatu files not yet in the database."""
    row = conn.execute(
        "SELECT MAX(CAST(SUBSTR(file_key, 6) AS DATE)) "
        "FROM ingested_files WHERE file_key LIKE 'xatu/%'"
    ).fetchone()
    last: date | None = row[0] if (row and row[0]) else None
    start = (last + timedelta(days=1)) if last else XATU_START_DATE
    end = date.today() - timedelta(days=1)

    if start > end:
        console.print("[green]xatu data is already up to date.[/green]")
        return

    console.print(f"Fetching xatu from {start} to {end}…")
    run_full_ingest(conn, data_dir, start=start, end=end, prior_last=last)
