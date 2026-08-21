from __future__ import annotations

import logging

from writer.iceberg_catalog import ensure_tables, get_catalog, iceberg_identifier

logger = logging.getLogger("extractor.reconciler")


async def reconcile_range(chain_id: int, start: int, end: int) -> list[int]:
    catalog = get_catalog("sqlite")
    ensure_tables(catalog, chain_id)
    table = catalog.load_table(iceberg_identifier(chain_id, "blocks"))

    try:
        existing = set(
            int(value)
            for value in table.scan(
                row_filter=f"block_number >= {start} and block_number <= {end}"
            ).to_arrow().column("block_number").to_pylist()
        )
    except Exception:
        existing = set()

    expected = set(range(start, end + 1))
    missing = sorted(expected - existing)
    if missing:
        logger.warning(
            "Reconciliation found %d missing blocks for chain=%d range=[%d,%d]",
            len(missing),
            chain_id,
            start,
            end,
        )
    return missing