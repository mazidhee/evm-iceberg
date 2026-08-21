from __future__ import annotations

import pytest

from extractor import checkpoint


class _FakeRedis:
    def __init__(self) -> None:
        self.values: dict[str, str] = {}

    async def get(self, key: str):
        return self.values.get(key)

    async def set(self, key: str, value: str) -> None:
        self.values[key] = value

    async def aclose(self) -> None:
        return None


@pytest.mark.asyncio
async def test_checkpoint_round_trip(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _FakeRedis()
    monkeypatch.setattr(checkpoint, "_client", lambda: fake)

    assert await checkpoint.get_checkpoint(1) is None

    await checkpoint.set_checkpoint(1, 19_000_123)

    assert await checkpoint.get_checkpoint(1) == 19_000_123