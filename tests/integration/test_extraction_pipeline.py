from __future__ import annotations

import json
from pathlib import Path

import pytest

pytest.importorskip("msgspec")

import msgspec

from extractor.normalizer import normalize_block, normalize_transaction
from extractor.trace_normalizer import flatten_geth_trace
from extractor.validators import RawBlock


FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"


def _load(name: str) -> dict:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


@pytest.mark.integration
@pytest.mark.parametrize("fixture_name", ["geth_block.json", "erigon_block.json"])
def test_block_fixtures_normalize_to_same_shape(fixture_name: str) -> None:
    raw_block = msgspec.json.decode(json.dumps(_load(fixture_name)).encode(), type=RawBlock)
    normalized = normalize_block(raw_block, chain_id=1)

    assert normalized["chain_id"] == 1
    assert normalized["block_number"] == 19_000_000
    assert normalized["tx_count"] == 1
    assert normalized["block_hash"] == bytes.fromhex("aa" * 32)

    transaction = normalize_transaction(raw_block.transactions[0], normalized)
    assert transaction["tx_index"] == 0
    assert transaction["input_function_selector"] == bytes.fromhex("a9059cbb")
    assert transaction["value_wei"] == "1000000000000000000"


@pytest.mark.integration
def test_trace_fixture_normalizes_to_rows() -> None:
    trace_rows = flatten_geth_trace(_load("geth_trace.json")[0], 0, "0x" + "cc" * 32, [])

    assert len(trace_rows) == 2
    assert trace_rows[0]["trace_address"] == []
    assert trace_rows[1]["trace_address"] == [0]
    assert trace_rows[1]["trace_source"] == "debug_traceBlock"