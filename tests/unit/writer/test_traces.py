from __future__ import annotations

import orjson
import pytest

pytest.importorskip("confluent_kafka")

from writer import main as writer_main


class _FakeBuffer:
    def __init__(self) -> None:
        self.calls: list[tuple[str, object, int, object]] = []

    def add(self, table_name: str, record_batch, block_number: int, block_timestamp) -> None:
        self.calls.append((table_name, record_batch, block_number, block_timestamp))


def test_process_message_adds_traces(monkeypatch) -> None:
    monkeypatch.setattr(writer_main, "validate_record", lambda record, schema: record)
    monkeypatch.setattr(writer_main, "_send_to_dlq", lambda *args, **kwargs: None)

    payload = {
        "block": {
            "chain_id": 1,
            "block_number": 123,
            "block_timestamp": "2024-01-01T00:00:00+00:00",
        },
        "transactions": [{"tx_hash": "0x01"}],
        "logs": [{"log_index": 0}],
        "traces": [{"trace_address": [], "trace_source": "trace_block"}],
    }

    buffer = _FakeBuffer()
    result = writer_main._process_message(orjson.dumps(payload), buffer, writer_main._HealthState())

    assert result is True
    assert [call[0] for call in buffer.calls] == ["blocks", "transactions", "logs", "traces"]