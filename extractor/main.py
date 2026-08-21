import asyncio
import json
import logging
import signal
import sys
import time
from collections import deque
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, HTTPServer
import threading

import httpx
from prometheus_client import start_http_server

from extractor.broker import Broker
from extractor.config import (
    AIMD_DECREASE_FACTOR,
    AIMD_INCREASE_STEP,
    AIMD_INITIAL_WINDOW,
    AIMD_MAX_WINDOW,
    AIMD_MIN_WINDOW,
    BATCH_GAS_SAMPLE_SIZE,
    BATCH_GAS_TARGET,
    BATCH_SIZE_MAX,
    BATCH_SIZE_MIN,
    CHECKPOINT_INTERVAL,
    CHAIN_ID,
    EXTRACTOR_HEALTH_PORT,
    END_BLOCK,
    LOG_LEVEL,
    LOG_PROGRESS_EVERY,
    RPC_URL,
    START_BLOCK,
)
from extractor.exceptions import RPCRateLimitError
from extractor.normalizer import (
    hex_to_bytes,
    normalize_block,
    normalize_log,
    normalize_receipt,
    normalize_transaction,
)
from extractor.checkpoint import get_checkpoint, set_checkpoint
from extractor.rpc_client import AsyncRPCClient
from extractor.rpc_probes import run_all_probes
from extractor.trace_normalizer import flatten_geth_trace, normalize_oe_trace
from extractor.validators import validate_block_bundle
from shared.metrics import (
    extractor_aimd_window,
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


@dataclass
class ExtractResult:
    block_number: int
    published: bool
    failed: bool
    congested: bool
    rpc_ok: bool
    skipped: bool
    gas_used: int | None


class AIMDController:
    def __init__(
        self,
        initial_window: int,
        min_window: int,
        max_window: int,
        decrease_factor: float,
        increase_step: int,
    ) -> None:
        self._window = max(min_window, min(initial_window, max_window))
        self._min_window = min_window
        self._max_window = max_window
        self._decrease_factor = decrease_factor
        self._increase_step = increase_step
        self._successes = 0

    @property
    def window(self) -> int:
        return self._window

    def record(self, result: ExtractResult) -> int:
        if result.congested:
            decreased = int(self._window * self._decrease_factor)
            self._window = max(self._min_window, decreased if decreased > 0 else 1)
            self._successes = 0
            return self._window

        if result.rpc_ok:
            self._successes += 1
            if self._successes >= self._window:
                self._window = min(self._max_window, self._window + self._increase_step)
                self._successes = 0
        return self._window


class BatchSizer:
    def __init__(
        self,
        target_gas: int,
        min_size: int,
        max_size: int,
        sample_size: int,
    ) -> None:
        self._target_gas = target_gas
        self._min_size = max(1, min_size)
        self._max_size = max(self._min_size, max_size)
        self._samples: deque[int] = deque(maxlen=sample_size)

    def update(self, gas_used: int | None) -> None:
        if gas_used is None:
            return
        if gas_used <= 0:
            return
        self._samples.append(gas_used)

    def next_size(self, current_window: int) -> int:
        if self._samples:
            avg = sum(self._samples) / len(self._samples)
        else:
            avg = self._target_gas / max(1, current_window)
        if avg <= 0:
            return self._min_size
        estimate = int(self._target_gas / avg)
        if estimate < self._min_size:
            return self._min_size
        if estimate > self._max_size:
            return self._max_size
        return estimate


class _HealthState:
    def __init__(self) -> None:
        self.checkpoint: int | None = None
        self.circuit_breaker = "closed"


class _HealthHandler(BaseHTTPRequestHandler):
    state: _HealthState

    def do_GET(self) -> None:  # noqa: N802
        if self.path != "/health":
            self.send_response(404)
            self.end_headers()
            return

        payload = {
            "status": "ok",
            "checkpoint": self.state.checkpoint,
            "circuit_breaker": self.state.circuit_breaker,
        }
        encoded = json.dumps(payload).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def log_message(self, format: str, *args) -> None:  # noqa: A003
        return


def _start_health_server(state: _HealthState) -> HTTPServer:
    handler = type("ExtractorHealthHandler", (_HealthHandler,), {"state": state})
    server = HTTPServer(("0.0.0.0", EXTRACTOR_HEALTH_PORT), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


class WorkerPool:
    def __init__(
        self,
        rpc: AsyncRPCClient,
        broker: Broker,
        capabilities: dict,
        work_queue: asyncio.Queue,
        result_queue: asyncio.Queue,
        max_workers: int,
        initial_window: int,
    ) -> None:
        self._rpc = rpc
        self._broker = broker
        self._capabilities = capabilities
        self._work_queue = work_queue
        self._result_queue = result_queue
        self._max_workers = max_workers
        self._window = max(1, min(initial_window, max_workers))
        self._active = 0
        self._cond = asyncio.Condition()
        self._tasks: list[asyncio.Task] = []
        self._stop_event = asyncio.Event()

    async def start(self) -> None:
        for idx in range(self._max_workers):
            self._tasks.append(asyncio.create_task(self._worker(idx)))

    async def stop(self) -> None:
        self._stop_event.set()
        for _ in range(self._max_workers):
            self._work_queue.put_nowait(None)
        await asyncio.gather(*self._tasks, return_exceptions=True)

    async def set_window(self, new_window: int) -> None:
        self._window = max(1, min(new_window, self._max_workers))
        async with self._cond:
            self._cond.notify_all()

    async def _acquire_slot(self) -> None:
        async with self._cond:
            await self._cond.wait_for(lambda: self._active < self._window)
            self._active += 1

    async def _release_slot(self) -> None:
        async with self._cond:
            self._active -= 1
            self._cond.notify_all()

    async def _worker(self, worker_id: int) -> None:
        while True:
            if self._stop_event.is_set():
                return
            block_number = await self._work_queue.get()
            if block_number is None:
                self._work_queue.task_done()
                return

            await self._acquire_slot()
            try:
                result = await extract_block(
                    self._rpc,
                    self._broker,
                    block_number,
                    self._capabilities,
                )
            except Exception as exc:
                logger.error(
                    "Worker %d crashed on block %d: %s",
                    worker_id,
                    block_number,
                    exc,
                    exc_info=True,
                )
                result = ExtractResult(
                    block_number=block_number,
                    published=False,
                    failed=True,
                    congested=False,
                    rpc_ok=False,
                    skipped=False,
                    gas_used=None,
                )
            finally:
                await self._release_slot()
                self._work_queue.task_done()

            await self._result_queue.put(result)


async def extract_block(
    rpc: AsyncRPCClient, broker: Broker, block_number: int, capabilities: dict
) -> ExtractResult:
    if not await broker.is_new_block(block_number):
        return ExtractResult(
            block_number=block_number,
            published=False,
            failed=False,
            congested=False,
            rpc_ok=False,
            skipped=True,
            gas_used=None,
        )

    receipt_method = capabilities["receipt_method"]

    try:
        raw_block, raw_receipts = await rpc.get_block_with_receipts(
            block_number, receipt_method=receipt_method
        )
    except RPCRateLimitError:
        await broker.unmark_block(block_number)
        return ExtractResult(
            block_number=block_number,
            published=False,
            failed=True,
            congested=True,
            rpc_ok=False,
            skipped=False,
            gas_used=None,
        )
    except httpx.TimeoutException:
        await broker.unmark_block(block_number)
        return ExtractResult(
            block_number=block_number,
            published=False,
            failed=True,
            congested=True,
            rpc_ok=False,
            skipped=False,
            gas_used=None,
        )
    except httpx.HTTPStatusError as exc:
        is_rate = exc.response is not None and exc.response.status_code == 429
        await broker.unmark_block(block_number)
        return ExtractResult(
            block_number=block_number,
            published=False,
            failed=True,
            congested=is_rate,
            rpc_ok=False,
            skipped=False,
            gas_used=None,
        )
    except Exception:
        await broker.unmark_block(block_number)
        return ExtractResult(
            block_number=block_number,
            published=False,
            failed=True,
            congested=False,
            rpc_ok=False,
            skipped=False,
            gas_used=None,
        )

    if not raw_block:
        logger.warning("Block %d returned null — does not exist yet", block_number)
        await broker.unmark_block(block_number)
        return ExtractResult(
            block_number=block_number,
            published=False,
            failed=True,
            congested=False,
            rpc_ok=True,
            skipped=False,
            gas_used=None,
        )

    trace_rows: list[dict] = []

    try:
        val_block, val_txs, val_receipts, val_logs = validate_block_bundle(
            raw_block, raw_receipts, block_number
        )
    except Exception as exc:
        logger.error("Validation failed for block %d: %s", block_number, exc)
        extractor_validation_failures_total.labels(chain_id=str(CHAIN_ID)).inc()
        raw_payload = {"block": raw_block, "receipts": raw_receipts}
        await broker.publish_dlq(
            block_number=block_number,
            error_type="ValidationError",
            error_message=str(exc),
            raw_payload=raw_payload,
        )
        return ExtractResult(
            block_number=block_number,
            published=False,
            failed=True,
            congested=False,
            rpc_ok=True,
            skipped=False,
            gas_used=None,
        )

    norm_block = normalize_block(val_block, CHAIN_ID)
    gas_used = norm_block.get("gas_used")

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

    trace_method = capabilities.get("trace_method")
    if trace_method:
        try:
            raw_traces = await rpc.fetch_traces(block_number, trace_method)
            if trace_method == "trace_block":
                trace_rows = [normalize_oe_trace(trace, norm_block) for trace in raw_traces]
            else:
                for trace in raw_traces:
                    trace_rows.extend(
                        flatten_geth_trace(
                            trace,
                            int(trace.get("transactionPosition") or 0),
                            trace.get("transactionHash") or "0x",
                            [],
                        )
                    )
                for row in trace_rows:
                    row["chain_id"] = norm_block["chain_id"]
                    row["block_number"] = norm_block["block_number"]
                    row["block_hash"] = norm_block["block_hash"]
                    row["block_timestamp"] = norm_block["block_timestamp"]
        except Exception as exc:
            logger.warning("Trace fetch failed for block %d: %s", block_number, exc)
            trace_rows = []

    block_data = {
        "block": norm_block,
        "transactions": norm_txs,
        "logs": norm_logs,
        "traces": trace_rows,
    }

    try:
        await broker.publish(block_data)
    except Exception as exc:
        logger.error("Publish failed for block %d: %s", block_number, exc)
        await broker.unmark_block(block_number)
        return ExtractResult(
            block_number=block_number,
            published=False,
            failed=True,
            congested=False,
            rpc_ok=True,
            skipped=False,
            gas_used=gas_used,
        )

    extractor_checkpoint_block.labels(chain_id=str(CHAIN_ID)).set(block_number)
    return ExtractResult(
        block_number=block_number,
        published=True,
        failed=False,
        congested=False,
        rpc_ok=True,
        skipped=False,
        gas_used=gas_used,
    )


async def run() -> None:
    """Run the extractor with AIMD concurrency and gas-based adaptive batching."""
    start_http_server(9100)
    logger.info("Prometheus metrics server started on port 9100")

    shutdown_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    health_state = _HealthState()
    health_server = _start_health_server(health_state)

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
    except Exception as exc:
        logger.error("Startup probes failed: %s. Exiting.", exc)
        await rpc.close()
        await broker.disconnect()
        return

    health_state.circuit_breaker = rpc.circuit_breaker_state

    head = capabilities["head_block"]
    end = END_BLOCK
    if end <= 0:
        end = head
        logger.info("END_BLOCK resolved to chain head: %d", end)

    work_queue: asyncio.Queue[int | None] = asyncio.Queue()
    result_queue: asyncio.Queue[ExtractResult] = asyncio.Queue()

    max_workers = max(1, AIMD_MAX_WINDOW)

    aimd = AIMDController(
        initial_window=AIMD_INITIAL_WINDOW,
        min_window=AIMD_MIN_WINDOW,
        max_window=max_workers,
        decrease_factor=AIMD_DECREASE_FACTOR,
        increase_step=AIMD_INCREASE_STEP,
    )
    extractor_aimd_window.labels(chain_id=str(CHAIN_ID)).set(aimd.window)

    batch_sizer = BatchSizer(
        target_gas=BATCH_GAS_TARGET,
        min_size=BATCH_SIZE_MIN,
        max_size=BATCH_SIZE_MAX,
        sample_size=BATCH_GAS_SAMPLE_SIZE,
    )

    pool = WorkerPool(
        rpc=rpc,
        broker=broker,
        capabilities=capabilities,
        work_queue=work_queue,
        result_queue=result_queue,
        max_workers=max_workers,
        initial_window=aimd.window,
    )
    await pool.start()

    total_published = 0
    total_failed = 0
    total_skipped = 0
    processed = 0
    enqueued = 0
    t0 = time.monotonic()

    try:
        checkpoint = await get_checkpoint(CHAIN_ID)
        if START_BLOCK > 0 and checkpoint is not None:
            logger.warning(
                "Explicit start block %d overrides checkpoint %d",
                START_BLOCK,
                checkpoint,
            )

        if START_BLOCK > 0:
            effective_start = START_BLOCK
        elif checkpoint is not None:
            effective_start = checkpoint + 1
            logger.info("Resuming from checkpoint block %d", checkpoint)
        else:
            effective_start = START_BLOCK

        total = end - effective_start + 1
        if total <= 0:
            logger.info("No blocks to process after checkpoint resolution")
            return

        logger.info(
            "LIVE | chain=%s | rpc=%s | blocks=[%d..%d] | total=%d | aimd_initial=%d",
            CHAIN_ID,
            RPC_URL,
            effective_start,
            end,
            total,
            AIMD_INITIAL_WINDOW,
        )

        next_block = effective_start
        processed = 0
        enqueued = 0

        def enqueue_blocks(desired_batch: int) -> None:
            nonlocal next_block, enqueued
            pending = enqueued - processed
            to_add = desired_batch - pending
            while to_add > 0 and next_block <= end:
                work_queue.put_nowait(next_block)
                next_block += 1
                enqueued += 1
                to_add -= 1

        initial_batch = batch_sizer.next_size(aimd.window)
        enqueue_blocks(initial_batch)

        while processed < total and not shutdown_event.is_set():
            try:
                result = await asyncio.wait_for(result_queue.get(), timeout=1.0)
            except asyncio.TimeoutError:
                continue

            processed += 1
            if result.published:
                total_published += 1
            if result.failed:
                total_failed += 1
            if result.skipped:
                total_skipped += 1

            batch_sizer.update(result.gas_used)

            new_window = aimd.record(result)
            extractor_aimd_window.labels(chain_id=str(CHAIN_ID)).set(new_window)
            await pool.set_window(new_window)
            health_state.circuit_breaker = rpc.circuit_breaker_state

            desired_batch = batch_sizer.next_size(new_window)
            enqueue_blocks(desired_batch)

            if processed % LOG_PROGRESS_EVERY == 0 or processed == total:
                elapsed = time.monotonic() - t0
                rate = processed / elapsed if elapsed > 0 else 0
                remaining_blocks = total - processed
                eta = remaining_blocks / rate if rate > 0 else 0

                try:
                    current_head = await rpc.eth_block_number()
                    lag = max(current_head - (effective_start + processed), 0)
                    extractor_kafka_lag_blocks.labels(chain_id=str(CHAIN_ID)).set(lag)
                except Exception:
                    lag = -1

                logger.info(
                    "PROGRESS | %d/%d (%.1f%%) | pub=%d fail=%d skip=%d | window=%d | batch=%d | %.1f blk/s | ETA: %.1fs | lag=%d",
                    processed,
                    total,
                    (processed / total) * 100,
                    total_published,
                    total_failed,
                    total_skipped,
                    aimd.window,
                    desired_batch,
                    rate,
                    eta,
                    lag,
                )
                broker.flush()

            if processed % CHECKPOINT_INTERVAL == 0:
                last_block = effective_start + processed - 1
                await set_checkpoint(CHAIN_ID, last_block)
                health_state.checkpoint = last_block
    except Exception as exc:
        logger.error("Fatal error in extraction loop: %s", exc, exc_info=True)
    finally:
        if processed > 0:
            last_block = effective_start + processed - 1
            await set_checkpoint(CHAIN_ID, last_block)
            health_state.checkpoint = last_block
        await pool.stop()
        elapsed = time.monotonic() - t0
        rate = total_published / elapsed if elapsed > 0 else 0
        logger.info(
            "DONE | published=%d failed=%d skipped=%d | %.1fs | %.1f blk/s",
            total_published,
            total_failed,
            total_skipped,
            elapsed,
            rate,
        )
        logger.info("Flushing broker buffers...")
        broker.flush()
        await broker.disconnect()
        await rpc.close()
        health_server.shutdown()


def main() -> None:
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
