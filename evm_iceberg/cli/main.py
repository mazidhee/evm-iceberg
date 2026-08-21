from __future__ import annotations

import asyncio
import csv
import os
import sys
from datetime import datetime, timezone
from typing import Any

import typer
from rich.console import Console
from rich.table import Table

app = typer.Typer(add_completion=False, help="EVM-Iceberg operator CLI")
console = Console()


def _apply_env(overrides: dict[str, Any]) -> None:
    for key, value in overrides.items():
        if value is None:
            continue
        os.environ[key] = str(value)


def _load_runtime_modules() -> dict[str, Any]:
    from extractor import main as extractor_main
    from extractor.checkpoint import get_checkpoint
    from extractor.dlq_replayer import replay_dlq
    from extractor.reconciler import reconcile_range
    from extractor.rpc_client import AsyncRPCClient
    from extractor.rpc_probes import run_all_probes
    from extractor.trace_normalizer import flatten_geth_trace, normalize_oe_trace
    from extractor.validators import validate_block_bundle
    from extractor.normalizer import (
        normalize_block,
        normalize_log,
        normalize_receipt,
        normalize_transaction,
    )
    from writer.iceberg_catalog import ensure_tables, get_catalog, iceberg_identifier

    return {
        "extractor_main": extractor_main,
        "get_checkpoint": get_checkpoint,
        "replay_dlq": replay_dlq,
        "reconcile_range": reconcile_range,
        "AsyncRPCClient": AsyncRPCClient,
        "run_all_probes": run_all_probes,
        "flatten_geth_trace": flatten_geth_trace,
        "normalize_oe_trace": normalize_oe_trace,
        "validate_block_bundle": validate_block_bundle,
        "normalize_block": normalize_block,
        "normalize_log": normalize_log,
        "normalize_receipt": normalize_receipt,
        "normalize_transaction": normalize_transaction,
        "ensure_tables": ensure_tables,
        "get_catalog": get_catalog,
        "iceberg_identifier": iceberg_identifier,
    }


def _chain_label(chain_id: int) -> str:
    labels = {1: "Ethereum Mainnet", 137: "Polygon", 42161: "Arbitrum", 8453: "Base"}
    return labels.get(chain_id, "Unknown EVM Chain")


def _pretty_timestamp(value: datetime | None) -> str:
    if value is None:
        return "unknown"
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.isoformat()


@app.command()
def extract(
    chain: int = typer.Option(..., "--chain", min=1, help="Chain ID"),
    rpc_url: str = typer.Option(..., "--rpc-url", help="Archive node RPC URL"),
    start_block: int | None = typer.Option(None, "--start-block", help="Start block"),
    end_block: int | None = typer.Option(None, "--end-block", help="End block"),
    concurrency: int | None = typer.Option(None, "--concurrency", min=1, help="RPC concurrency"),
    trace_method: str | None = typer.Option(None, "--trace-method", help="Force trace method"),
) -> None:
    _apply_env(
        {
            "CHAIN_ID": chain,
            "RPC_URL": rpc_url,
            "START_BLOCK": start_block,
            "END_BLOCK": end_block,
            "RPC_CONCURRENCY_BLOCK": concurrency,
            "RPC_CONCURRENCY_TRACE": max(1, concurrency // 5) if concurrency else None,
            "TRACE_METHOD": trace_method,
        }
    )
    modules = _load_runtime_modules()
    asyncio.run(modules["extractor_main"].run())


@app.command()
def probe(
    rpc_url: str = typer.Option(..., "--rpc-url", help="Archive node RPC URL"),
    chain: int = typer.Option(1, "--chain", help="Expected chain ID"),
) -> None:
    _apply_env({"RPC_URL": rpc_url, "CHAIN_ID": chain})
    modules = _load_runtime_modules()

    async def _run() -> dict[str, Any]:
        client = modules["AsyncRPCClient"](rpc_url=rpc_url)
        await client.connect()
        try:
            return await modules["run_all_probes"](client)
        finally:
            await client.close()

    result = asyncio.run(_run())
    console.print_json(data=result)


@app.command()
def validate(
    chain: int = typer.Option(..., "--chain", min=1, help="Chain ID"),
    rpc_url: str = typer.Option(..., "--rpc-url", help="Archive node RPC URL"),
    block: int = typer.Option(..., "--block", min=0, help="Block number"),
) -> None:
    _apply_env({"CHAIN_ID": chain, "RPC_URL": rpc_url})
    modules = _load_runtime_modules()

    async def _run() -> dict[str, Any]:
        client = modules["AsyncRPCClient"](rpc_url=rpc_url)
        await client.connect()
        try:
            capabilities = await modules["run_all_probes"](client)
            raw_block, raw_receipts = await client.get_block_with_receipts(
                block, receipt_method=capabilities["receipt_method"]
            )
            block_bundle = modules["validate_block_bundle"](raw_block, raw_receipts, block)
            normalized_block = modules["normalize_block"](block_bundle[0], chain)
            transactions = []
            for tx in block_bundle[1]:
                transactions.append(modules["normalize_transaction"](tx, normalized_block))
            receipts = [modules["normalize_receipt"](receipt) for receipt in block_bundle[2]]
            transaction_lookup = {tx["tx_index"]: tx for tx in transactions}
            logs = []
            for log in block_bundle[3]:
                tx_index = int(log.transactionIndex or 0)
                tx = transaction_lookup.get(tx_index)
                if tx is None and transactions:
                    tx = transactions[0]
                if tx is None:
                    tx = {"tx_index": 0, "tx_hash": b""}
                logs.append(modules["normalize_log"](log, normalized_block, tx))
            return {
                "capabilities": capabilities,
                "block": normalized_block,
                "transactions": len(transactions),
                "receipts": len(receipts),
                "logs": len(logs),
            }
        finally:
            await client.close()

    console.print_json(data=asyncio.run(_run()))


@app.command()
def tables(
    chain: int = typer.Option(..., "--chain", min=1, help="Chain ID"),
    catalog_type: str = typer.Option("sqlite", "--catalog-type", help="Iceberg catalog type"),
) -> None:
    _apply_env({"CHAIN_ID": chain, "ICEBERG_CATALOG_TYPE": catalog_type})
    modules = _load_runtime_modules()
    catalog = modules["get_catalog"](catalog_type)
    modules["ensure_tables"](catalog, chain)

    table = Table(title=f"EVM-Iceberg tables for chain {chain} ({_chain_label(chain)})")
    table.add_column("Table")
    table.add_column("Rows", justify="right")
    table.add_column("Latest Snapshot", justify="right")
    table.add_column("Location")

    for table_name in ("blocks", "transactions", "logs", "traces"):
        identifier = modules["iceberg_identifier"](chain, table_name)
        try:
            loaded = catalog.load_table(identifier)
            count = loaded.scan().to_arrow().num_rows
            snapshots = loaded.inspect.snapshots()
            latest_snapshot = "none"
            if snapshots.num_rows:
                latest_snapshot = str(snapshots.column("snapshot_id").to_pylist()[-1])
            location = getattr(loaded, "location", lambda: "unknown")()
        except Exception as exc:
            count = -1
            latest_snapshot = f"error: {exc}"
            location = "unknown"
        table.add_row(table_name, str(count), latest_snapshot, str(location))

    console.print(table)


def _prepare_duckdb_connection(catalog: Any, chain: int) -> Any:
    import duckdb

    modules = _load_runtime_modules()
    modules["ensure_tables"](catalog, chain)

    conn = duckdb.connect(database=":memory:")
    conn.execute("INSTALL httpfs")
    conn.execute("LOAD httpfs")

    from writer.config import MINIO_ACCESS_KEY, MINIO_ENDPOINT, MINIO_SECRET_KEY, MINIO_USE_SSL

    conn.execute(f"SET s3_region='us-east-1'")
    conn.execute(f"SET s3_access_key_id='{MINIO_ACCESS_KEY}'")
    conn.execute(f"SET s3_secret_access_key='{MINIO_SECRET_KEY}'")
    conn.execute(f"SET s3_endpoint='{MINIO_ENDPOINT}'")
    conn.execute(f"SET s3_use_ssl={'true' if MINIO_USE_SSL else 'false'}")
    conn.execute("SET s3_url_style='path'")
    return conn


def _register_views(conn: duckdb.DuckDBPyConnection, catalog: Any, chain: int) -> None:
    modules = _load_runtime_modules()
    for table_name in ("blocks", "transactions", "logs", "traces"):
        identifier = modules["iceberg_identifier"](chain, table_name)
        table = catalog.load_table(identifier)
        file_info = table.inspect.files()
        if file_info.num_rows == 0:
            continue
        files = [str(path) for path in file_info.column("file_path").to_pylist() if path]
        if not files:
            continue
        file_list = ", ".join(f"'{path}'" for path in files)
        conn.execute(
            f"CREATE OR REPLACE TEMP VIEW {table_name} AS SELECT * FROM read_parquet([{file_list}])"
        )


@app.command()
def query(
    sql: str = typer.Argument(..., help="SQL query to execute"),
    chain: int = typer.Option(..., "--chain", min=1, help="Chain ID"),
    catalog_type: str = typer.Option("sqlite", "--catalog-type", help="Iceberg catalog type"),
    output: str = typer.Option("table", "--output", help="Output format: table or csv"),
) -> None:
    _apply_env({"CHAIN_ID": chain, "ICEBERG_CATALOG_TYPE": catalog_type})
    modules = _load_runtime_modules()
    catalog = modules["get_catalog"](catalog_type)
    conn = _prepare_duckdb_connection(catalog, chain)
    _register_views(conn, catalog, chain)
    result = conn.execute(sql)
    rows = result.fetchall()
    columns = [desc[0] for desc in result.description]

    if output.lower() == "csv":
        csv_writer = csv.writer(sys.stdout)
        csv_writer.writerow(columns)
        for row in rows:
            csv_writer.writerow(["" if value is None else value for value in row])
        return

    result_table = Table(title="Query Result")
    for column in columns:
        result_table.add_column(column)
    for row in rows:
        result_table.add_row(*["" if value is None else str(value) for value in row])
    console.print(result_table)


@app.command(name="replay-dlq")
def replay_dlq_command(
    chain: int = typer.Option(..., "--chain", min=1, help="Chain ID"),
    limit: int | None = typer.Option(None, "--limit", min=1, help="Optional replay limit"),
) -> None:
    _apply_env({"CHAIN_ID": chain})
    modules = _load_runtime_modules()
    asyncio.run(modules["replay_dlq"](chain, limit=limit))


@app.command()
def reconcile(
    chain: int = typer.Option(..., "--chain", min=1, help="Chain ID"),
    start: int = typer.Option(..., "--start", min=0, help="Start block"),
    end: int = typer.Option(..., "--end", min=0, help="End block"),
) -> None:
    _apply_env({"CHAIN_ID": chain})
    modules = _load_runtime_modules()
    missing = asyncio.run(modules["reconcile_range"](chain, start, end))
    if missing:
        console.print_json(data={"missing_blocks": missing})
    else:
        console.print_json(data={"missing_blocks": []})


@app.command()
def status(
    chain: int = typer.Option(..., "--chain", min=1, help="Chain ID"),
    rpc_url: str | None = typer.Option(None, "--rpc-url", help="Optional RPC URL for live probe"),
    catalog_type: str = typer.Option("sqlite", "--catalog-type", help="Iceberg catalog type"),
) -> None:
    _apply_env({"CHAIN_ID": chain, "RPC_URL": rpc_url, "ICEBERG_CATALOG_TYPE": catalog_type})
    modules = _load_runtime_modules()

    checkpoint = None
    try:
        checkpoint = asyncio.run(modules["get_checkpoint"](chain))
    except Exception:
        checkpoint = None

    info = Table(title="EVM-Iceberg Pipeline Status")
    info.add_column("Field")
    info.add_column("Value")
    info.add_row("Chain", f"{chain} ({_chain_label(chain)})")
    info.add_row("Checkpoint", str(checkpoint) if checkpoint is not None else "unknown")
    info.add_row("RPC URL", rpc_url or os.environ.get("RPC_URL", "unset"))
    info.add_row("Catalog", catalog_type)
    info.add_row("Timestamp", _pretty_timestamp(datetime.now(timezone.utc)))
    console.print(info)


if __name__ == "__main__":
    app()