from __future__ import annotations

import pytest

pytest.importorskip("msgspec")

from extractor.rpc_client import AsyncRPCClient


@pytest.mark.asyncio
async def test_fetch_traces_returns_builtins(monkeypatch: pytest.MonkeyPatch) -> None:
    client = AsyncRPCClient(rpc_url="http://example.invalid")

    async def _trace_block(block_number: int):
        return [{"trace_address": [0], "transactionHash": "0x" + "11" * 32}]

    monkeypatch.setattr(client, "trace_block", _trace_block)

    traces = await client.fetch_traces(123, "trace_block")

    assert traces[0]["trace_address"] == [0]
    assert traces[0]["transactionHash"] == "0x" + "11" * 32
