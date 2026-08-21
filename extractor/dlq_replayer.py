from __future__ import annotations

import asyncio
import logging

import confluent_kafka
import orjson

from extractor.broker import Broker
from extractor.config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC_DLQ, KAFKA_TOPIC_RAW

logger = logging.getLogger("extractor.dlq_replayer")


async def replay_dlq(chain_id: int, limit: int | None = None) -> None:
    broker = Broker()
    await broker.connect()
    consumer = confluent_kafka.Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": f"evm-iceberg-dlq-replay-{chain_id}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([KAFKA_TOPIC_DLQ])

    processed = success = failed = 0
    try:
        while limit is None or processed < limit:
            msg = await asyncio.get_running_loop().run_in_executor(None, consumer.poll, 1.0)
            if msg is None:
                break
            if msg.error():
                logger.warning("DLQ replay consumer error: %s", msg.error())
                continue

            processed += 1
            try:
                payload = orjson.loads(msg.value())
                raw_payload = payload.get("raw_payload")
                if raw_payload is None:
                    raise ValueError("DLQ payload missing raw_payload")
                await broker.publish(raw_payload)
                consumer.commit(msg, asynchronous=False)
                success += 1
            except Exception as exc:
                failed += 1
                logger.warning("DLQ replay failed for message %d: %s", processed, exc)

    finally:
        consumer.close()
        await broker.disconnect()
        logger.info(
            "Replayed %d blocks. Success: %d. Still failing: %d.",
            processed,
            success,
            failed,
        )