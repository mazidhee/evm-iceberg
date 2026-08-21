from __future__ import annotations

import redis.asyncio as aioredis

from extractor.config import CHAIN_ID, REDIS_HOST, REDIS_PORT


def _client() -> aioredis.Redis:
    return aioredis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)


def _key(chain_id: int) -> str:
    return f"extractor:{chain_id}:checkpoint"


async def get_checkpoint(chain_id: int = CHAIN_ID) -> int | None:
    client = _client()
    try:
        value = await client.get(_key(chain_id))
        if value is None:
            return None
        return int(value)
    finally:
        await client.aclose()


async def set_checkpoint(chain_id: int, block_number: int) -> None:
    client = _client()
    try:
        await client.set(_key(chain_id), str(block_number))
    finally:
        await client.aclose()