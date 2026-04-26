import argparse
import logging
import sys

from writer.config import CHAIN_ID, ICEBERG_CATALOG_TYPE
from writer.iceberg_catalog import get_catalog, iceberg_identifier

logger = logging.getLogger("scripts.validate_queries")


def _configure_logging(verbose: bool) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%H:%M:%S",
        stream=sys.stdout,
    )


def _load_table(catalog, chain_id: int, table_name: str):
    identifier = iceberg_identifier(chain_id, table_name)
    return catalog.load_table(identifier)


def _check_blocks_count(blocks_table) -> bool:
    data = blocks_table.scan().to_arrow()
    print(f"blocks_count={data.num_rows}")
    return True


def _check_failed_transactions(transactions_table) -> bool:
    con = transactions_table.scan().to_duckdb(table_name="transactions")
    failed_tx_count = con.execute(
        "SELECT COUNT(*) FROM transactions WHERE status = false"
    ).fetchone()[0]
    print(f"failed_transactions_count={failed_tx_count}")
    return True


def _check_top_senders(transactions_table) -> bool:
    con = transactions_table.scan().to_duckdb(table_name="transactions")
    rows = con.execute(
        """
        SELECT from_address, COUNT(*) AS tx_count
        FROM transactions
        GROUP BY 1
        ORDER BY 2 DESC
        LIMIT 10
        """
    ).fetchall()
    print("top_senders:")
    for idx, row in enumerate(rows, start=1):
        sender, count = row
        print(f"  {idx}. from_address={sender!r} tx_count={count}")
    return True


def _check_time_travel(blocks_table) -> bool:
    snapshots = blocks_table.inspect.snapshots()
    if snapshots.num_rows == 0:
        logger.warning("time_travel=skipped reason=no_snapshots")
        print("time_travel_snapshot_id=none count=0 skipped=true")
        return True

    snapshot_ids = snapshots.column("snapshot_id").to_pylist()
    snapshot_id = int(snapshot_ids[-1])
    count_at_snapshot = blocks_table.scan(snapshot_id=snapshot_id).to_arrow().num_rows
    print(f"time_travel_snapshot_id={snapshot_id} count={count_at_snapshot}")
    return True


def _check_partition_pruning(transactions_table) -> None:
    total_files = len(list(transactions_table.scan().plan_files()))
    try:
        filtered_files = len(
            list(
                transactions_table.scan(
                    row_filter="block_timestamp > '2024-06-01T00:00:00+00:00'"
                ).plan_files()
            )
        )
        print(
            f"partition_pruning total_files={total_files} filtered_files={filtered_files}"
        )
    except Exception as exc:
        logger.warning("partition_pruning=skipped reason=%s", exc)
        print(f"partition_pruning total_files={total_files} skipped=true reason={exc}")


def _check_cross_chain(catalog, primary_chain_id: int) -> None:
    primary = _load_table(catalog, primary_chain_id, "transactions")
    primary_count = primary.scan().to_arrow().num_rows

    try:
        secondary = _load_table(catalog, 137, "transactions")
    except Exception:
        print("cross_chain=skipped chain=137 reason=table_not_found")
        return

    secondary_count = secondary.scan().to_arrow().num_rows
    combined = primary_count + secondary_count
    print(
        f"cross_chain chain_{primary_chain_id}={primary_count} chain_137={secondary_count} combined={combined}"
    )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Validate Iceberg query behavior and metadata assumptions."
    )
    parser.add_argument("--chain", type=int, default=CHAIN_ID)
    parser.add_argument("--catalog-type", type=str, default=ICEBERG_CATALOG_TYPE)
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()

    _configure_logging(args.verbose)

    try:
        catalog = get_catalog(args.catalog_type)
    except Exception as exc:
        logger.error("Failed to load Iceberg catalog: %s", exc, exc_info=True)
        return 1

    try:
        blocks = _load_table(catalog, args.chain, "blocks")
        transactions = _load_table(catalog, args.chain, "transactions")
        logs = _load_table(catalog, args.chain, "logs")
        _ = logs
    except Exception as exc:
        logger.error(
            "Failed to load required tables for chain=%d: %s",
            args.chain,
            exc,
            exc_info=True,
        )
        return 1

    checks_ok = True

    try:
        checks_ok = checks_ok and _check_blocks_count(blocks)
    except Exception as exc:
        logger.error("check_blocks_count failed: %s", exc, exc_info=True)
        checks_ok = False

    try:
        checks_ok = checks_ok and _check_failed_transactions(transactions)
    except Exception as exc:
        logger.error("check_failed_transactions failed: %s", exc, exc_info=True)
        checks_ok = False

    try:
        checks_ok = checks_ok and _check_top_senders(transactions)
    except Exception as exc:
        logger.error("check_top_senders failed: %s", exc, exc_info=True)
        checks_ok = False

    try:
        checks_ok = checks_ok and _check_time_travel(blocks)
    except Exception as exc:
        logger.error("check_time_travel failed: %s", exc, exc_info=True)
        checks_ok = False

    _check_partition_pruning(transactions)
    _check_cross_chain(catalog, args.chain)

    if checks_ok:
        logger.info("Validation suite complete: required checks passed")
        return 0

    logger.error("Validation suite complete: one or more required checks failed")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
