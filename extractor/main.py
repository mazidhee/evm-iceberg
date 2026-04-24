import asyncio
import logging
import signal
import sys
import time

from prometheus_client import start_http_server
from pydantic import ValidationError

from extractor.broker import Broker
from extractor.config import (
    BATCH_SIZE,
    CHAIN_ID,
    END_BLOCK,
    LOG_LEVEL,
    LOG_PROGRESS_EVERY,
    RPC_URL,
    START_BLOCK,
)
from extractor.normalizer import (
    hex_to_bytes,
    normalize_block,
    normalize_log,
    normalize_receipt,
    normalize_transaction,
)
from extractor.rpc_client import AsyncRPCClient
from extractor.rpc_probes import run_all_probes
from extractor.validators import validate_block_bundle
from shared.metrics import (
    extractor_checkpoint_block,
    extractor_kafka_lag_blocks,
    extractor_validation_failures_total,
)

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL.upper(), logging.INFO),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%H:%M:%S",
    stream=sys.stdout,
)
logger = logging.getLogger("extractor")


async def extract_block(
    rpc: AsyncRPCClient, broker: Broker, block_number: int, capabilities: dict
) -> bool:
    """Fetch, validate, deduplicate, normalize, and publish a single block."""
    if not await broker.is_new_block(block_number):
        return False

    receipt_method = capabilities["receipt_method"]
    raw_block, raw_receipts = await rpc.get_block_with_receipts(
        block_number, receipt_method=receipt_method
    )

    if raw_block is None:
        logger.warning("Block %d returned null — does not exist yet", block_number)
        return False

    try:
        val_block, val_txs, val_receipts, val_logs = validate_block_bundle(
            raw_block, raw_receipts, block_number
        )
    except ValidationError as e:
        logger.error("Validation failed for block %d: %s", block_number, e)
        extractor_validation_failures_total.labels(chain_id=str(CHAIN_ID)).inc()
        raw_payload = {"block": raw_block, "receipts": raw_receipts}
        await broker.publish_dlq(
            block_number=block_number,
            error_type="ValidationError",
            error_message=str(e),
            raw_payload=raw_payload,
        )
        return False

    norm_block = normalize_block(val_block, CHAIN_ID)

    norm_receipts_list = [normalize_receipt(r) for r in val_receipts]
    receipt_map = {rec["tx_hash"]: rec for rec in norm_receipts_list}

    norm_txs = []
    for tx in val_txs:
        ntx = normalize_transaction(tx, norm_block)
        rec = receipt_map.get(ntx["tx_hash"])
        if rec:
            ntx["status"] = rec["status"]
            ntx["gas_used"] = rec["gas_used"]
            ntx["effective_gas_price"] = rec["effective_gas_price"]
            ntx["contract_address"] = rec["contract_address"]
            ntx["cumulative_gas_used"] = rec["cumulative_gas_used"]
        norm_txs.append(ntx)

    tx_by_hash = {t["tx_hash"]: t for t in norm_txs}
    norm_logs = []
    for log in val_logs:
        tx_hash_bytes = hex_to_bytes(log.transactionHash)
        tx_match = tx_by_hash.get(tx_hash_bytes)
        if tx_match:
            norm_logs.append(normalize_log(log, norm_block, tx_match))

    block_data = {
        "block": norm_block,
        "transactions": norm_txs,
        "logs": norm_logs,
    }

    await broker.publish(block_data)
    extractor_checkpoint_block.labels(chain_id=str(CHAIN_ID)).set(block_number)
    return True


async def extract_batch(
    rpc: AsyncRPCClient,
    broker: Broker,
    block_numbers: list[int],
    capabilities: dict,
) -> tuple[int, int]:
    """Extract a batch of blocks concurrently."""
    tasks = [extract_block(rpc, broker, bn, capabilities) for bn in block_numbers]
    results = await asyncio.gather(*tasks, return_exceptions=True)

    published = 0
    failed = 0

    for i, result in enumerate(results):
        if isinstance(result, Exception):
            logger.error(
                "Block %d failed: %s", block_numbers[i], result, exc_info=result
            )
            failed += 1
        elif result:
            published += 1

    return published, failed


async def run() -> None:
    start_http_server(9100)
    logger.info("Prometheus metrics server started on port 9100")
    shutdown_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _handle_shutdown() -> None:
        logger.warning("Received SIGTERM/SIGINT, initiating graceful shutdown...")
        shutdown_event.set()

    loop.add_signal_handler(signal.SIGINT, _handle_shutdown)
    loop.add_signal_handler(signal.SIGTERM, _handle_shutdown)

    rpc = AsyncRPCClient()
    broker = Broker()

    await rpc.connect()
    await broker.connect()

    try:
        capabilities = await run_all_probes(rpc)
    except Exception as e:
        logger.error("Startup probes failed: %s. Exiting.", e)
        await rpc.close()
        await broker.disconnect()
        return

    head = capabilities["head_block"]
    end = END_BLOCK
    if end <= 0:
        end = head
        logger.info("END_BLOCK resolved to chain head: %d", end)

    total = end - START_BLOCK + 1
    logger.info(
        "LIVE | chain=%s | rpc=%s | blocks=[%d..%d] | total=%d | batch=%d",
        CHAIN_ID,
        RPC_URL,
        START_BLOCK,
        end,
        total,
        BATCH_SIZE,
    )

    total_published = 0
    total_failed = 0
    t0 = time.monotonic()

    try:
        for batch_start in range(START_BLOCK, end + 1, BATCH_SIZE):
            if shutdown_event.is_set():
                logger.info("Shutdown requested. Breaking extraction loop.")
                break

            batch_end = min(batch_start + BATCH_SIZE, end + 1)
            numbers = list(range(batch_start, batch_end))

            published, failed = await extract_batch(rpc, broker, numbers, capabilities)
            total_published += published
            total_failed += failed

            done = batch_end - START_BLOCK
            if done % LOG_PROGRESS_EVERY < BATCH_SIZE or batch_end > end:
                elapsed = time.monotonic() - t0
                rate = done / elapsed if elapsed > 0 else 0
                remaining_blocks = total - done
                eta = remaining_blocks / rate if rate > 0 else 0

                # Fetch fresh head to calculate lag
                try:
                    current_head = await rpc.eth_block_number()
                    lag = max(current_head - batch_end, 0)
                    extractor_kafka_lag_blocks.labels(chain_id=str(CHAIN_ID)).set(lag)
                except Exception:
                    lag = -1

                logger.info(
                    "PROGRESS | %d/%d (%.1f%%) | pub=%d fail=%d | %.1f blk/s | ETA: %.1fs | lag=%d",
                    done,
                    total,
                    (done / total) * 100,
                    total_published,
                    total_failed,
                    rate,
                    eta,
                    lag,
                )
                broker.flush()
    except Exception as e:
        logger.error("Fatal error in extraction loop: %s", e, exc_info=True)
    finally:
        elapsed = time.monotonic() - t0
        rate = total_published / elapsed if elapsed > 0 else 0
        logger.info(
            "DONE | published=%d failed=%d | %.1fs | %.1f blk/s",
            total_published,
            total_failed,
            elapsed,
            rate,
        )
        logger.info("Flushing broker buffers...")
        broker.flush()
        await broker.disconnect()
        await rpc.close()


def main() -> None:
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
