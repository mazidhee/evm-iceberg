from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

pytest.importorskip("msgspec")

import msgspec

from extractor.normalizer import normalize_block, normalize_transaction
from extractor.trace_normalizer import flatten_geth_trace
from extractor.validators import RawBlock
from writer.batch_buffer import BatchBuffer
from writer.schemas import BLOCKS_SCHEMA, TRANSACTIONS_SCHEMA, TRACES_SCHEMA
from writer.schemas.validator import validate_record


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


def _load(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_writer_buffer_accepts_normalized_fixture_rows() -> None:
    raw_block = msgspec.json.decode(json.dumps(_load("geth_block.json")).encode(), type=RawBlock)
    normalized_block = normalize_block(raw_block, chain_id=1)
    transaction = normalize_transaction(raw_block.transactions[0], normalized_block)
    trace_row = flatten_geth_trace(_load("geth_trace.json")[0], 0, "0x" + transaction["tx_hash"].hex(), [])
    enriched_trace = {
        **trace_row[0],
        "chain_id": normalized_block["chain_id"],
        "block_number": normalized_block["block_number"],
        "block_hash": normalized_block["block_hash"],
        "block_timestamp": normalized_block["block_timestamp"],
    }

    buffer = BatchBuffer(batch_size=1, flush_interval=3600.0, chain_id=1)
    buffer.add("blocks", validate_record(normalized_block, BLOCKS_SCHEMA), 19_000_000, datetime.now(timezone.utc))
    buffer.add("transactions", validate_record(transaction, TRANSACTIONS_SCHEMA), 19_000_000, datetime.now(timezone.utc))
    buffer.add("traces", validate_record(enriched_trace, TRACES_SCHEMA), 19_000_000, datetime.now(timezone.utc))

    results = await buffer.snapshot_and_clear()

    assert results["blocks"].table.num_rows == 1
    assert results["transactions"].table.num_rows == 1
    assert results["traces"].table.num_rows == 1