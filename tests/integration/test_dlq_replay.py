from __future__ import annotations

import asyncio
from dataclasses import dataclass

import orjson
import pytest

pytest.importorskip("confluent_kafka")

from extractor import dlq_replayer


@dataclass
class _FakeMessage:
    payload: bytes

    def error(self):
        return None

    def value(self) -> bytes:
        return self.payload


class _FakeConsumer:
    def __init__(self, payloads: list[bytes]) -> None:
        self.payloads = payloads
        self.committed = 0

    def subscribe(self, topics):
        self.topics = topics

    def poll(self, timeout: float):
        if not self.payloads:
            return None
        return _FakeMessage(self.payloads.pop(0))

    def commit(self, msg, asynchronous: bool = False):
        self.committed += 1

    def close(self):
        return None


class _FakeBroker:
    def __init__(self) -> None:
        self.published: list[dict] = []

    async def connect(self) -> None:
        return None

    async def disconnect(self) -> None:
        return None

    async def publish(self, block_data: dict) -> None:
        self.published.append(block_data)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_dlq_replay_republishes_valid_payload(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_broker = _FakeBroker()
    fake_consumer = _FakeConsumer([
        orjson.dumps({
            "raw_payload": {
                "block": {"chain_id": 1, "block_number": 1},
                "transactions": [],
                "logs": [],
                "traces": [],
            }
        })
    ])

    monkeypatch.setattr(dlq_replayer, "Broker", lambda: fake_broker)
    monkeypatch.setattr(dlq_replayer.confluent_kafka, "Consumer", lambda cfg: fake_consumer)

    await dlq_replayer.replay_dlq(chain_id=1, limit=1)

    assert len(fake_broker.published) == 1