import base64
import logging
from datetime import datetime, timezone
from typing import Any, Optional

import orjson
import redis.asyncio as aioredis
from confluent_kafka import Producer

from extractor.config import (
    CHAIN_ID,
    IDEMPOTENCY_TTL,
    KAFKA_ACKS,
    KAFKA_BATCH_SIZE,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_CLIENT_ID,
    KAFKA_COMPRESSION,
    KAFKA_ENABLE_IDEMPOTENCE,
    KAFKA_FLUSH_TIMEOUT,
    KAFKA_LINGER_MS,
    KAFKA_TOPIC_DLQ,
    KAFKA_TOPIC_RAW,
    REDIS_HOST,
    REDIS_PORT,
)
from shared.metrics import (
    extractor_blocks_published_total,
    extractor_blocks_skipped_dedup_total,
    extractor_dlq_published_total,
)

logger = logging.getLogger("extractor.broker")


def _json_default(obj: Any) -> str:
    if isinstance(obj, bytes):
        return base64.b64encode(obj).decode()
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")


class Broker:
    def __init__(self) -> None:
        self._redis: Optional[aioredis.Redis] = None
        self._producer: Optional[Producer] = None

    async def connect(self) -> None:
        """Open connections to Redis and initialize the Kafka producer."""
        self._redis = aioredis.Redis(
            host=REDIS_HOST,
            port=REDIS_PORT,
            decode_responses=False,
        )
        await self._redis.ping()
        logger.info("Redis connected @ %s:%s", REDIS_HOST, REDIS_PORT)

        self._producer = Producer(
            {
                "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
                "client.id": KAFKA_CLIENT_ID,
                "acks": KAFKA_ACKS,
                "enable.idempotence": str(KAFKA_ENABLE_IDEMPOTENCE).lower(),
                "linger.ms": KAFKA_LINGER_MS,
                "batch.num.messages": KAFKA_BATCH_SIZE,
                "compression.type": KAFKA_COMPRESSION,
                "message.max.bytes": 10485760,
            }
        )
        logger.info(
            "Kafka producer ready (raw=%s, dlq=%s)", KAFKA_TOPIC_RAW, KAFKA_TOPIC_DLQ
        )

    async def disconnect(self) -> None:
        """Flush pending Kafka messages and close all connections."""
        if self._producer:
            self._producer.flush(timeout=KAFKA_FLUSH_TIMEOUT)
        if self._redis:
            await self._redis.aclose()
        logger.info("Broker shut down")

    async def is_new_block(self, block_number: int) -> bool:
        """Check whether a block has already been extracted.

        Uses Redis SETNX with a TTL to atomically mark a block as seen.
        If the key already exists, the block is a duplicate.

        Args:
            block_number: The block height to check.

        Returns:
            True if this is the first time we've seen this block.
            False if it's a duplicate.
        """
        key = f"extractor:{CHAIN_ID}:seen:{block_number}"
        was_set = await self._redis.set(key, b"1", nx=True, ex=IDEMPOTENCY_TTL)
        if not was_set:
            logger.debug("Block %d duplicate — skipped", block_number)
            extractor_blocks_skipped_dedup_total.labels(chain_id=str(CHAIN_ID)).inc()
        return bool(was_set)

    async def unmark_block(self, block_number: int) -> None:
        key = f"extractor:{CHAIN_ID}:seen:{block_number}"
        await self._redis.delete(key)

    async def publish(self, block_data: dict) -> None:
        """Serialize and publish a normalized block payload to Kafka.

        Args:
            block_data: The output of ``normalize_full_block()``, containing
                "block", "transactions", "receipts", and "logs" keys.

        Raises:
            BufferError: If the Kafka internal buffer is full.
        """
        block_number = block_data["block"]["block_number"]
        self._producer.produce(
            topic=KAFKA_TOPIC_RAW,
            value=orjson.dumps(
                block_data, default=_json_default, option=orjson.OPT_NON_STR_KEYS
            ),
            key=str(block_number).encode(),
        )
        self._producer.poll(0)
        extractor_blocks_published_total.labels(chain_id=str(CHAIN_ID)).inc()

    async def publish_dlq(
        self, block_number: int, error_type: str, error_message: str, raw_payload: dict
    ) -> None:
        """Publish a validation failure to the DLQ topic.

        Args:
            block_number: The block height.
            error_type: The string type of the error (e.g. ValidationError).
            error_message: Detailed error message.
            raw_payload: The raw RPC response that failed validation.
        """
        dlq_msg = {
            "block_number": block_number,
            "error_type": error_type,
            "error_message": error_message,
            "raw_payload": raw_payload,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        self._producer.produce(
            topic=KAFKA_TOPIC_DLQ,
            value=orjson.dumps(
                dlq_msg, default=_json_default, option=orjson.OPT_NON_STR_KEYS
            ),
            key=str(block_number).encode(),
        )
        self._producer.poll(0)
        extractor_dlq_published_total.labels(chain_id=str(CHAIN_ID)).inc()

    def flush(self) -> int:
        """Flush pending Kafka messages synchronously.

        Returns:
            The number of messages still in the queue after flush
            (0 on success).
        """
        if not self._producer:
            return 0
        remaining = self._producer.flush(timeout=KAFKA_FLUSH_TIMEOUT)
        if remaining > 0:
            logger.warning("Kafka flush incomplete: %d messages pending", remaining)
        return remaining
