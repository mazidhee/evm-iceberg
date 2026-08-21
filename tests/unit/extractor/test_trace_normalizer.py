from datetime import datetime, timezone

from extractor.trace_normalizer import flatten_geth_trace, normalize_oe_trace


def test_flatten_geth_trace_preserves_tree_structure() -> None:
    rows = flatten_geth_trace(
        {
            "type": "CALL",
            "from": "0x" + "11" * 20,
            "to": "0x" + "22" * 20,
            "gas": "0x5208",
            "gasUsed": "0x1000",
            "input": "0x1234",
            "calls": [
                {
                    "type": "DELEGATECALL",
                    "from": "0x" + "11" * 20,
                    "to": "0x" + "33" * 20,
                    "gas": "0x1000",
                    "gasUsed": "0x0200",
                    "input": "0x",
                    "calls": [],
                }
            ],
        },
        tx_index=3,
        tx_hash="0x" + "aa" * 32,
        trace_address=[],
    )

    assert [row["trace_address"] for row in rows] == [[], [0]]
    assert rows[0]["subtraces"] == 1
    assert rows[1]["call_type"] == "DELEGATECALL"


def test_normalize_oe_trace_builds_canonical_row() -> None:
    row = normalize_oe_trace(
        {
            "type": "call",
            "traceAddress": [0, 1],
            "transactionPosition": 5,
            "transactionHash": "0x" + "bb" * 32,
            "action": {
                "from": "0x" + "11" * 20,
                "to": "0x" + "22" * 20,
                "value": "0x10",
                "gas": "0x5208",
                "input": "0x1234",
            },
            "result": {"gasUsed": "0x0400", "output": "0xabcd"},
            "subtraces": 2,
        },
        {
            "chain_id": 1,
            "block_number": 1,
            "block_hash": b"\x00" * 32,
            "block_timestamp": datetime.now(timezone.utc),
        },
    )

    assert row["call_type"] == "CALL"
    assert row["trace_address"] == [0, 1]
    assert row["trace_source"] == "trace_block"