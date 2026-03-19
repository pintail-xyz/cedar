"""Download and ingest the Flashbots public boost-relay dataset from S3."""
from __future__ import annotations

import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import httpx
from rich.console import Console
from rich.progress import BarColumn, Progress, TaskProgressColumn, TextColumn, TimeRemainingColumn

from cedar.db import SLOT_TO_TS_SQL

console = Console()


_S3_BUCKET = "https://flashbots-boost-relay-public.s3.us-east-2.amazonaws.com"
_S3_NS = "{http://s3.amazonaws.com/doc/2006-03-01/}"
_KEY_PREFIX = "data/1_payloads-delivered/monthly/"


def list_s3_files(client: httpx.Client, prefix: str = _KEY_PREFIX) -> list[str]:
    """Return all S3 object keys whose name starts with prefix."""
    keys: list[str] = []
    continuation_token: str | None = None

    while True:
        params: dict[str, str] = {"list-type": "2", "prefix": prefix}
        if continuation_token:
            params["continuation-token"] = continuation_token

        r = client.get(_S3_BUCKET + "/", params=params)
        r.raise_for_status()

        root = ET.fromstring(r.text)
        for content in root.findall(f"{_S3_NS}Contents"):
            key = content.findtext(f"{_S3_NS}Key")
            if key and key.endswith(".csv"):
                keys.append(key)

        if root.findtext(f"{_S3_NS}IsTruncated") != "true":
            break
        continuation_token = root.findtext(f"{_S3_NS}NextContinuationToken")

    return keys


def download_file(key: str, data_dir: Path, client: httpx.Client) -> Path:
    """Download one S3 object. Returns local path (skips download if already present)."""
    filename = key.split("/")[-1]
    dest = data_dir / "flashbots" / filename
    dest.parent.mkdir(parents=True, exist_ok=True)

    if dest.exists():
        return dest

    url = f"{_S3_BUCKET}/{key}"
    with client.stream("GET", url) as r:
        r.raise_for_status()
        with dest.open("wb") as f:
            for chunk in r.iter_bytes(chunk_size=65_536):
                f.write(chunk)

    return dest


def _csv_cols(conn: duckdb.DuckDBPyConnection, path: Path) -> set[str]:
    rows = conn.execute(
        f"DESCRIBE SELECT * FROM read_csv_auto('{path}') LIMIT 0"
    ).fetchall()
    return {r[0].lower() for r in rows}


def ingest_file(conn: duckdb.DuckDBPyConnection, path: Path) -> int:
    """Ingest one Flashbots CSV file. Returns rows inserted (0 if already done)."""
    file_key = f"flashbots/{path.name}"
    if conn.execute("SELECT 1 FROM ingested_files WHERE file_key = ?", [file_key]).fetchone():
        return 0

    path_str = str(path).replace("'", "''")
    cols = _csv_cols(conn, path)

    def sel(field: str, cast_as: str | None = None) -> str:
        if field not in cols:
            return f"NULL AS {field}"
        if cast_as:
            return f"TRY_CAST({field} AS {cast_as}) AS {field}"
        return field

    # event_date_time: from source timestamp columns only; NULL if absent.
    if "timestamp_ms" in cols:
        ts_expr = "epoch_ms(TRY_CAST(timestamp_ms AS BIGINT)) AS event_date_time"
    elif "timestamp" in cols:
        ts_expr = "to_timestamp(TRY_CAST(timestamp AS BIGINT)) AS event_date_time"
    else:
        ts_expr = "NULL AS event_date_time"

    if "timestamp_ms" in cols:
        file_date_expr = "DATE_TRUNC('day', epoch_ms(TRY_CAST(timestamp_ms AS BIGINT)))::DATE AS file_date"
    elif "timestamp" in cols:
        file_date_expr = "DATE_TRUNC('day', to_timestamp(TRY_CAST(timestamp AS BIGINT)))::DATE AS file_date"
    else:
        file_date_expr = "NULL AS file_date"

    n = conn.execute(f"SELECT COUNT(*) FROM read_csv_auto('{path_str}')").fetchone()[0]

    conn.execute(f"""
        INSERT INTO mev_relay_proposer_payload_delivered
            (slot, epoch, relay_name, block_number, block_hash, builder_pubkey,
             proposer_pubkey, proposer_fee_recipient, gas_limit, gas_used, value,
             num_tx, slot_timestamp, event_date_time, source, file_date)
        SELECT
            {sel('slot',                 'BIGINT')},
            TRY_CAST(slot AS BIGINT) // 32     AS epoch,
            'flashbots'                        AS relay_name,
            {sel('block_number',         'BIGINT')},
            {sel('block_hash')},
            {sel('builder_pubkey')},
            {sel('proposer_pubkey')},
            {sel('proposer_fee_recipient')},
            {sel('gas_limit',            'BIGINT')},
            {sel('gas_used',             'BIGINT')},
            TRY_CAST(value AS HUGEINT)         AS value,
            {sel('num_tx',               'INTEGER')},
            {SLOT_TO_TS_SQL}                   AS slot_timestamp,
            {ts_expr},
            'flashbots'                        AS source,
            {file_date_expr}
        FROM read_csv_auto('{path_str}')
    """)

    conn.execute(
        "INSERT INTO ingested_files (file_key, ingested_at, row_count) VALUES (?, ?, ?)",
        [file_key, datetime.now(timezone.utc), n],
    )
    return n


def run_full_ingest(conn: duckdb.DuckDBPyConnection, data_dir: Path) -> None:
    """List, download, and ingest all Flashbots proposer_payload_delivered files."""
    with httpx.Client(timeout=120.0, follow_redirects=True) as client:
        console.print("Listing Flashbots S3 bucket…")
        keys = list_s3_files(client)

    if not keys:
        console.print("[yellow]No Flashbots files found.[/yellow]")
        return

    console.print(f"Found {len(keys)} Flashbots file(s).")
    n_rows = 0

    with httpx.Client(timeout=120.0, follow_redirects=True) as client:
        with Progress(
            TextColumn("[progress.description]{task.description}"),
            BarColumn(),
            TaskProgressColumn(),
            TimeRemainingColumn(),
            console=console,
        ) as progress:
            task = progress.add_task("flashbots", total=len(keys))
            for key in keys:
                progress.update(task, description=f"flashbots {key.split('/')[-1]}")
                path = download_file(key, data_dir, client)
                n_rows += ingest_file(conn, path)
                progress.advance(task)

    console.print(
        f"[green]flashbots:[/green] {len(keys)} files, {n_rows:,} new rows inserted."
    )
