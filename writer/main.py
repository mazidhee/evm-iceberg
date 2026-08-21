import asyncio
import json
import logging
import signal
import sys
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
import threading

import orjson
from confluent_kafka import Consumer, KafkaError
from prometheus_client import start_http_server

from shared.metrics import (
    writer_dlq_published_total,
    writer_schema_validation_failures_total,
)
from writer.batch_buffer import BatchBuffer
from writer.config import (
    CHAIN_ID,
    KAFKA_BROKER,
    KAFKA_DLQ_TOPIC,
    KAFKA_GROUP,
    KAFKA_TOPIC,
    LOG_LEVEL,
    PARQUET_BATCH_SIZE,
    PARQUET_FLUSH_INTERVAL_SECONDS,
    WRITER_HEALTH_PORT,
)
from writer.dlq import send_to_dlq
from writer.parquet_writer import ParquetWriter
from writer.schemas import BLOCKS_SCHEMA, LOGS_SCHEMA, TRANSACTIONS_SCHEMA, TRACES_SCHEMA
from writer.schemas.validator import SchemaValidationError, validate_record

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL.upper(), logging.INFO),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%H:%M:%S",
    stream=sys.stdout,
)
logger = logging.getLogger("writer")


def _parse_block_timestamp(value) -> datetime:
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value
    if isinstance(value, str):
        dt = datetime.fromisoformat(value)
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt
    return datetime.now(timezone.utc)


def _send_to_dlq(raw_msg_bytes: bytes, reason: str) -> None:
    send_to_dlq(KAFKA_BROKER, KAFKA_DLQ_TOPIC, raw_msg_bytes, reason)
    writer_dlq_published_total.labels(chain_id=str(CHAIN_ID)).inc()
    logger.warning("DLQ: %s", reason)


class _HealthState:
    def __init__(self) -> None:
        self.buffer_size = 0
        self.last_flush = None


class _HealthHandler(BaseHTTPRequestHandler):
    state: _HealthState

    def do_GET(self) -> None:  # noqa: N802
        if self.path != "/health":
            self.send_response(404)
            self.end_headers()
            return

        payload = {
            "status": "ok",
            "buffer_size": self.state.buffer_size,
            "last_flush": self.state.last_flush,
        }
        encoded = json.dumps(payload, default=str).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def log_message(self, format: str, *args) -> None:  # noqa: A003
        return


def _start_health_server(state: _HealthState) -> HTTPServer:
    handler = type("WriterHealthHandler", (_HealthHandler,), {"state": state})
    server = HTTPServer(("0.0.0.0", WRITER_HEALTH_PORT), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


def _process_message(
    raw_value: bytes,
    buffer: BatchBuffer,
    health_state: _HealthState,
) -> bool:
    try:
        data = orjson.loads(raw_value)
    except Exception as e:
        _send_to_dlq(raw_value, f"JSON decode: {e}")
        return False

    block_data = data.get("block") or {}

    msg_chain_id = block_data.get("chain_id")
    if msg_chain_id != CHAIN_ID:
        logger.error(
            "Chain ID mismatch: expected %d, got %s — skipping",
            CHAIN_ID,
            msg_chain_id,
        )
        return True

    block_number = block_data.get("block_number") or 0
    block_ts = _parse_block_timestamp(block_data.get("block_timestamp"))

    try:
        rb = validate_record(block_data, BLOCKS_SCHEMA)
        buffer.add("blocks", rb, block_number, block_ts)
        health_state.buffer_size += 1
    except SchemaValidationError as exc:
        writer_schema_validation_failures_total.labels(chain_id=str(CHAIN_ID)).inc()
        logger.error("Block %d schema error: %s", block_number, exc)
        _send_to_dlq(raw_value, str(exc))

    for tx in data.get("transactions") or []:
        try:
            rb = validate_record(tx, TRANSACTIONS_SCHEMA)
            buffer.add("transactions", rb, block_number, block_ts)
            health_state.buffer_size += 1
        except SchemaValidationError as exc:
            writer_schema_validation_failures_total.labels(chain_id=str(CHAIN_ID)).inc()
            logger.error("Tx schema error (block %d): %s", block_number, exc)
            _send_to_dlq(raw_value, str(exc))

    for log in data.get("logs") or []:
        try:
            rb = validate_record(log, LOGS_SCHEMA)
            buffer.add("logs", rb, block_number, block_ts)
            health_state.buffer_size += 1
        except SchemaValidationError as exc:
            writer_schema_validation_failures_total.labels(chain_id=str(CHAIN_ID)).inc()
            logger.error("Log schema error (block %d): %s", block_number, exc)
            _send_to_dlq(raw_value, str(exc))

    for trace in data.get("traces") or []:
        try:
            rb = validate_record(trace, TRACES_SCHEMA)
            buffer.add("traces", rb, block_number, block_ts)
            health_state.buffer_size += 1
        except SchemaValidationError as exc:
            writer_schema_validation_failures_total.labels(chain_id=str(CHAIN_ID)).inc()
            logger.error("Trace schema error (block %d): %s", block_number, exc)
            _send_to_dlq(raw_value, str(exc))

    return True


async def _flush_and_commit(
    buffer: BatchBuffer,
    writer: ParquetWriter,
    consumer: Consumer,
    health_state: _HealthState,
) -> None:
    """Flush all buffered records to Parquet and commit the Kafka offset.

    This function enforces the pipeline's core durability contract: the Kafka
    consumer offset is advanced **only after every Parquet write has succeeded**.
    If any write raises an exception the error is logged at CRITICAL severity and
    the exception is re-raised immediately, leaving the offset uncommitted so that
    Docker can restart the process and the consumer group will replay from the last
    safe position. Because Parquet files are named by block range, re-writing the
    same range on replay is a safe idempotent overwrite.

    Args:
        buffer: The BatchBuffer whose contents are to be flushed. A snapshot is
            taken atomically so that new records arriving during an async write
            are not lost.
        writer: The ParquetWriter responsible for materialising Arrow tables to
            the object store or local filesystem.
        consumer: The Kafka Consumer whose offset will be committed synchronously
            once all writes have succeeded.
    """
    flush_start = time.monotonic()
    results = await buffer.snapshot_and_clear()

    row_summary: dict[str, int] = {}

    for table_name, result in results.items():
        if result is None:
            continue
        try:
            await writer.write_batch(
                table_name,
                result.table,
                result.block_range,
                CHAIN_ID,
                result.first_timestamp,
            )
            row_summary[table_name] = result.table.num_rows
        except Exception as exc:
            logger.critical(
                "Parquet write failed for table '%s': %s — crashing to preserve offset",
                table_name,
                exc,
                exc_info=True,
            )
            raise

    consumer.commit(asynchronous=False)
    health_state.buffer_size = 0
    health_state.last_flush = datetime.now(timezone.utc).isoformat()

    elapsed = time.monotonic() - flush_start
    summary_parts = ", ".join(f"{t}={n}" for t, n in row_summary.items())
    logger.info("Flush complete in %.2fs | %s", elapsed, summary_parts)


async def run() -> None:
    """Top-level async entry point for the Phase 2 Parquet writer.

    Subscribes to the configured Kafka topic, deserialises each block envelope,
    validates every record against its Arrow schema, accumulates valid records in
    a BatchBuffer, and periodically flushes the buffer to Parquet via
    _flush_and_commit. Invalid records are forwarded to the dead-letter queue so
    that a single bad message never halts the pipeline.

    The Kafka offset is committed only after all Parquet writes for a batch have
    succeeded. On any write failure the process crashes intentionally; Docker
    restarts it and the consumer group replays from the last committed offset.

    Responds to SIGTERM and SIGINT with a graceful drain: the remaining buffer is
    flushed before the consumer is closed. If the final flush fails the error is
    logged but the process exits cleanly, since the operator is stopping the
    service deliberately.
    """
    start_http_server(9101)
    logger.info("Prometheus metrics server started on port 9101")
    shutdown_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    health_state = _HealthState()
    health_server = _start_health_server(health_state)

    def _on_signal():
        logger.warning("Shutdown signal received — draining buffer before exit")
        shutdown_event.set()

    loop.add_signal_handler(signal.SIGTERM, _on_signal)
    loop.add_signal_handler(signal.SIGINT, _on_signal)

    parquet_writer = ParquetWriter()
    parquet_writer.connect()

    buffer = BatchBuffer(
        batch_size=PARQUET_BATCH_SIZE,
        flush_interval=PARQUET_FLUSH_INTERVAL_SECONDS,
        chain_id=CHAIN_ID,
    )

    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BROKER,
            "group.id": KAFKA_GROUP,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "fetch.message.max.bytes": 10485760,
            "session.timeout.ms": 30000,
            "max.poll.interval.ms": 300000,
        }
    )
    consumer.subscribe([KAFKA_TOPIC])
    logger.info(
        "Writer LIVE | chain=%d | topic=%s | group=%s | batch=%d | interval=%.0fs",
        CHAIN_ID,
        KAFKA_TOPIC,
        KAFKA_GROUP,
        PARQUET_BATCH_SIZE,
        PARQUET_FLUSH_INTERVAL_SECONDS,
    )

    try:
        while not shutdown_event.is_set():
            msg = await loop.run_in_executor(None, consumer.poll, 1.0)

            if msg is None:
                if buffer.should_flush():
                    await _flush_and_commit(buffer, parquet_writer, consumer, health_state)
                continue

            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.error("Kafka error: %s", msg.error())
                continue

            _process_message(msg.value(), buffer, health_state)

            if buffer.should_flush():
                await _flush_and_commit(buffer, parquet_writer, consumer, health_state)

    except Exception as exc:
        logger.critical("Writer crashed: %s", exc, exc_info=True)
        raise
    finally:
        if buffer.has_data():
            logger.info("Flushing remaining buffer before shutdown...")
            try:
                await _flush_and_commit(buffer, parquet_writer, consumer, health_state)
            except Exception as exc:
                logger.error(
                    "Final flush failed: %s — data may be replayed on restart", exc
                )
        consumer.close()
        health_server.shutdown()
        logger.info("Writer shut down")


def main() -> None:
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
