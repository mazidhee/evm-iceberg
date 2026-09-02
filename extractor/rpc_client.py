import asyncio
import enum
import json as _json
import logging
import random
import threading
import time
import urllib.request
from typing import Any, Optional

import httpx
import msgspec

from extractor.config import (
    ALERT_WEBHOOK_URL,
    CHAIN_ID,
    HTTP_POOL_HEADROOM,
    RPC_CIRCUIT_BREAKER_THRESHOLD,
    RPC_CIRCUIT_BREAKER_TIMEOUT,
    RPC_CONCURRENCY_BLOCK,
    RPC_CONCURRENCY_TRACE,
    RPC_MAX_RETRIES,
    RPC_METHOD_NOT_FOUND_CODE,
    RPC_RATE_LIMIT_BLOCK_RPS,
    RPC_RATE_LIMIT_TRACE_RPS,
    RPC_RETRY_BASE_DELAY,
    RPC_RETRY_MAX_DELAY,
    RPC_TIMEOUT,
    RPC_URL,
)
from extractor.exceptions import (
    CircuitBreakerOpenError,
    RPCError,
    RPCMethodNotFoundError,
    RPCRateLimitError,
)
from extractor.rate_limiter import TokenBucketRateLimiter
from extractor.validators import RawBlock, RawReceipt, RawTrace
from shared.metrics import (
    extractor_circuit_breaker_state,
    extractor_rpc_errors_total,
    extractor_rpc_latency_seconds,
    extractor_rpc_requests_total,
    extractor_rpc_retries_total,
)

logger = logging.getLogger("extractor.rpc")  


class RPCErrorObject(msgspec.Struct, kw_only=True, forbid_unknown=False):
    code: int
    message: str | None = None
    data: object | None = None


class RPCResponseStr(msgspec.Struct, kw_only=True, forbid_unknown=False):
    jsonrpc: str | None = None
    id: int | str | None = None
    result: str | None = None
    error: RPCErrorObject | None = None


class RPCResponseBlock(msgspec.Struct, kw_only=True, forbid_unknown=False):
    jsonrpc: str | None = None
    id: int | str | None = None
    result: RawBlock | None = None
    error: RPCErrorObject | None = None


class RPCResponseReceipt(msgspec.Struct, kw_only=True, forbid_unknown=False):
    jsonrpc: str | None = None
    id: int | str | None = None
    result: RawReceipt | None = None
    error: RPCErrorObject | None = None


class RPCResponseReceipts(msgspec.Struct, kw_only=True, forbid_unknown=False):
    jsonrpc: str | None = None
    id: int | str | None = None
    result: list[RawReceipt] | None = None
    error: RPCErrorObject | None = None


class RPCResponseTraces(msgspec.Struct, kw_only=True, forbid_unknown=False):
    jsonrpc: str | None = None
    id: int | str | None = None
    result: list[RawTrace] | None = None
    error: RPCErrorObject | None = None


_DECODER_STR = msgspec.json.Decoder(type=RPCResponseStr)
_DECODER_BLOCK = msgspec.json.Decoder(type=RPCResponseBlock)
_DECODER_RECEIPT = msgspec.json.Decoder(type=RPCResponseReceipt)
_DECODER_RECEIPTS = msgspec.json.Decoder(type=RPCResponseReceipts)
_DECODER_TRACES = msgspec.json.Decoder(type=RPCResponseTraces)


def _fire_webhook(url: str, payload: dict) -> None:
    try:
        data = _json.dumps(payload).encode()
        req = urllib.request.Request(
            url, data=data, headers={"Content-Type": "application/json"}, method="POST"
        )
        urllib.request.urlopen(req, timeout=5)
    except Exception as exc:
        logger.warning("Webhook alert delivery failed: %s", exc)


class CircuitState(enum.Enum):
    CLOSED = "CLOSED"
    OPEN = "OPEN"
    HALF_OPEN = "HALF_OPEN"


class CircuitBreaker:
    def __init__(self, threshold: int, timeout: float):
        """Three-state circuit breaker for RPC fault isolation.

        Args:
            threshold: Number of consecutive failures before opening.
            timeout: Seconds to wait in OPEN state before transitioning
                to HALF_OPEN and allowing a single probe request.
        """
        self._threshold = threshold
        self._timeout = timeout
        self._state = CircuitState.CLOSED
        self._consecutive_failures = 0
        self._opened_at = 0.0

    @property
    def state(self) -> CircuitState:
        """Return the current state, auto-transitioning OPEN → HALF_OPEN."""
        if self._state == CircuitState.OPEN:
            if time.monotonic() - self._opened_at >= self._timeout:
                self._state = CircuitState.HALF_OPEN
                logger.info("Circuit breaker → HALF_OPEN (attempting probe)")
        return self._state

    def check(self) -> None:
        """Raise CircuitBreakerOpenError if the circuit is OPEN.

        Raises:
            CircuitBreakerOpenError: If the breaker is in OPEN state and
                the timeout has not yet elapsed.
        """
        current = self.state
        if current == CircuitState.OPEN:
            remaining = self._timeout - (time.monotonic() - self._opened_at)
            raise CircuitBreakerOpenError(self._consecutive_failures, remaining)

    def record_success(self) -> None:
        """Record a successful RPC call. Resets the breaker to CLOSED."""
        if self._state != CircuitState.CLOSED:
            logger.info("Circuit breaker → CLOSED (success recorded)")
        self._consecutive_failures = 0
        self._state = CircuitState.CLOSED
        extractor_circuit_breaker_state.labels(chain_id=str(CHAIN_ID)).set(0)

    def record_failure(self) -> None:
        """Record a failed RPC call. Opens the breaker if threshold is reached."""
        self._consecutive_failures += 1
        if self._consecutive_failures >= self._threshold:
            self._state = CircuitState.OPEN
            self._opened_at = time.monotonic()
            logger.error(
                "Circuit breaker → OPEN after %d consecutive failures. "
                "Pausing for %.0fs",
                self._consecutive_failures,
                self._timeout,
            )
            if ALERT_WEBHOOK_URL:
                threading.Thread(
                    target=_fire_webhook,
                    args=(
                        ALERT_WEBHOOK_URL,
                        {
                            "event": "circuit_breaker_open",
                            "chain_id": CHAIN_ID,
                            "consecutive_failures": self._consecutive_failures,
                            "timeout_seconds": self._timeout,
                        },
                    ),
                    daemon=True,
                ).start()
            extractor_circuit_breaker_state.labels(chain_id=str(CHAIN_ID)).set(1)


class AsyncRPCClient:
    def __init__(
        self,
        rpc_url: str = RPC_URL,
        timeout: float = RPC_TIMEOUT,
    ) -> None:
        self._rpc_url = rpc_url
        self._timeout = timeout
        self._client: Optional[httpx.AsyncClient] = None
        self._request_id = 0

        max_concurrency = RPC_CONCURRENCY_BLOCK + RPC_CONCURRENCY_TRACE
        self._sem_block = asyncio.Semaphore(RPC_CONCURRENCY_BLOCK)
        self._sem_trace = asyncio.Semaphore(RPC_CONCURRENCY_TRACE)

        self._rl_block = TokenBucketRateLimiter(RPC_RATE_LIMIT_BLOCK_RPS)
        self._rl_trace = TokenBucketRateLimiter(RPC_RATE_LIMIT_TRACE_RPS)

        self._breaker = CircuitBreaker(
            threshold=RPC_CIRCUIT_BREAKER_THRESHOLD,
            timeout=RPC_CIRCUIT_BREAKER_TIMEOUT,
        )
        extractor_circuit_breaker_state.labels(chain_id=str(CHAIN_ID)).set(0)

        self._pool_size = max_concurrency + HTTP_POOL_HEADROOM

    @property
    def circuit_breaker_state(self) -> str:
        return self._breaker.state.value.lower()

    async def connect(self) -> None:
        """Open the HTTP connection pool and verify the node is reachable."""
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(self._timeout),
            limits=httpx.Limits(
                max_connections=self._pool_size,
                max_keepalive_connections=self._pool_size,
            ),
            http2=True,
        )
        head = await self.eth_block_number()
        logger.info(
            "RPC connected | url=%s | head=%d | block_concurrency=%d | trace_concurrency=%d",
            self._rpc_url,
            head,
            RPC_CONCURRENCY_BLOCK,
            RPC_CONCURRENCY_TRACE,
        )

    async def close(self) -> None:
        """Close the HTTP connection pool."""
        if self._client:
            await self._client.aclose()
            self._client = None

    def _next_id(self) -> int:
        self._request_id += 1
        return self._request_id

    def _select_semaphore(self, method: str) -> asyncio.Semaphore:
        """Return the appropriate semaphore based on RPC method cost.

        Args:
            method: The JSON-RPC method name.

        Returns:
            The trace semaphore for trace/debug methods, block semaphore
            for everything else.
        """
        if method.startswith("trace_") or method.startswith("debug_"):
            return self._sem_trace
        return self._sem_block

    def _select_rate_limiter(self, method: str) -> TokenBucketRateLimiter:
        """Return the appropriate rate limiter based on RPC method cost.

        Args:
            method: The JSON-RPC method name.

        Returns:
            The trace rate limiter for trace/debug methods, block rate
            limiter for everything else.
        """
        if method.startswith("trace_") or method.startswith("debug_"):
            return self._rl_trace
        return self._rl_block

    async def _call(
        self, method: str, params: list, decoder: Optional[msgspec.json.Decoder] = None
    ) -> Any:
        """Execute a JSON-RPC call with circuit breaker, rate limiting,
        per-method semaphore, and exponential backoff with jitter.

        Args:
            method: The RPC method name.
            params: Positional parameters for the RPC call.

        Returns:
            The "result" field from the JSON-RPC response.

        Raises:
            RPCMethodNotFoundError: If the node does not support this method.
            RPCError: If all retries are exhausted on an RPC-level error.
            CircuitBreakerOpenError: If the circuit breaker is currently open.
            httpx.TimeoutException: If all retries are exhausted on timeout.
        """
        if self._client is None:
            raise RuntimeError("RPC client is not connected; call connect() first")

        self._breaker.check()

        payload = {
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
            "id": self._next_id(),
        }

        semaphore = self._select_semaphore(method)
        rate_limiter = self._select_rate_limiter(method)
        last_exc: Optional[Exception] = None

        for attempt in range(1, RPC_MAX_RETRIES + 1):
            try:
                await rate_limiter.acquire()
                extractor_rpc_requests_total.labels(
                    chain_id=str(CHAIN_ID), method=method
                ).inc()

                start_time = time.monotonic()
                async with semaphore:
                    resp = await self._client.post(self._rpc_url, json=payload)
                    resp.raise_for_status()
                    if decoder is not None:
                        raw_bytes = await resp.aread()
                        try:
                            body_decoded = decoder.decode(raw_bytes)
                        except Exception as exc:
                            raise RPCError(-1, f"RPC decode error: {exc}") from exc
                    else:
                        body = resp.json()

                extractor_rpc_latency_seconds.labels(
                    chain_id=str(CHAIN_ID), method=method
                ).observe(time.monotonic() - start_time)

                # unified error handling for both decoded structs and dicts
                if decoder is not None:
                    err = getattr(body_decoded, "error", None)
                    result = getattr(body_decoded, "result", None)
                    if err is not None:
                        code = getattr(err, "code", -1)
                        msg = getattr(err, "message", str(err))

                        extractor_rpc_errors_total.labels(
                            chain_id=str(CHAIN_ID), method=method, error=str(code)
                        ).inc()

                        if code == RPC_METHOD_NOT_FOUND_CODE:
                            self._breaker.record_success()
                            raise RPCMethodNotFoundError(method)

                        if (
                            "limit" in (msg or "").lower()
                            or "rate" in (msg or "").lower()
                        ):
                            raise RPCRateLimitError(msg)

                        raise RPCError(code, msg)

                    self._breaker.record_success()
                    return result
                else:
                    if "error" in body and body["error"] is not None:
                        err = body["error"]
                        code = err.get("code", -1)
                        msg = err.get("message", str(err))

                        extractor_rpc_errors_total.labels(
                            chain_id=str(CHAIN_ID), method=method, error=str(code)
                        ).inc()

                        if code == RPC_METHOD_NOT_FOUND_CODE:
                            self._breaker.record_success()
                            raise RPCMethodNotFoundError(method)

                        if "limit" in msg.lower() or "rate" in msg.lower():
                            raise RPCRateLimitError(msg)

                        raise RPCError(code, msg)

                    self._breaker.record_success()
                    return body.get("result")

            except RPCMethodNotFoundError:
                raise

            except RPCRateLimitError as exc:
                last_exc = exc
                jitter = random.uniform(0, 0.5)
                delay = min(
                    RPC_RETRY_BASE_DELAY * (2 ** (attempt - 1)) + jitter,
                    RPC_RETRY_MAX_DELAY,
                )
                logger.warning(
                    "%s attempt %d/%d rate-limited: %s — retrying in %.2fs",
                    method,
                    attempt,
                    RPC_MAX_RETRIES,
                    exc,
                    delay,
                )
                extractor_rpc_retries_total.labels(
                    chain_id=str(CHAIN_ID), method=method
                ).inc()
                await asyncio.sleep(delay)

            except (
                httpx.TimeoutException,
                httpx.ConnectError,
                httpx.HTTPStatusError,
                RPCError,
            ) as exc:
                last_exc = exc
                self._breaker.record_failure()

                try:
                    self._breaker.check()
                except CircuitBreakerOpenError:
                    raise

                jitter = random.uniform(0, 0.5)
                delay = min(
                    RPC_RETRY_BASE_DELAY * (2 ** (attempt - 1)) + jitter,
                    RPC_RETRY_MAX_DELAY,
                )
                logger.warning(
                    "%s attempt %d/%d failed: %s — retrying in %.2fs",
                    method,
                    attempt,
                    RPC_MAX_RETRIES,
                    exc,
                    delay,
                )
                extractor_rpc_retries_total.labels(
                    chain_id=str(CHAIN_ID), method=method
                ).inc()
                await asyncio.sleep(delay)

        assert last_exc is not None  # loop ran at least once
        raise last_exc

    async def eth_block_number(self) -> int:
        """Return the current chain head block number."""
        result = await self._call("eth_blockNumber", [], decoder=_DECODER_STR)
        return int(result, 16)

    async def eth_chain_id(self) -> int:
        """Return the chain ID reported by the connected node."""
        result = await self._call("eth_chainId", [], decoder=_DECODER_STR)
        return int(result, 16)

    async def eth_get_block_by_number(
        self,
        block_number: int,
        full_txs: bool = True,
    ) -> Any:
        """Fetch a single block by number.

        Args:
            block_number: The block height to fetch.
            full_txs: If True, include full transaction objects.
                If False, only transaction hashes.

        Returns:
            The raw block dict.
        """
        res = await self._call(
            "eth_getBlockByNumber",
            [hex(block_number), full_txs],
            decoder=_DECODER_BLOCK,
        )
        return res if res is not None else None

    async def eth_get_block_receipts(self, block_number: int) -> Any:
        """Fetch all receipts for a block in a single RPC call.

        Args:
            block_number: The block height.

        Returns:
            A list of receipt dicts.

        Raises:
            RPCMethodNotFoundError: If the method is not supported by the connected node.
        """
        res = await self._call(
            "eth_getBlockReceipts",
            [hex(block_number)],
            decoder=_DECODER_RECEIPTS,
        )
        return res if res is not None else []

    async def eth_get_transaction_receipt(self, tx_hash: str) -> Any:
        """Fetch a single transaction receipt by hash.

        Args:
            tx_hash: The transaction hash as a hex string.

        Returns:
            The receipt dict.
        """
        res = await self._call(
            "eth_getTransactionReceipt",
            [tx_hash],
            decoder=_DECODER_RECEIPT,
        )
        return res if res is not None else None

    async def trace_block(self, block_number: int) -> Any:
        """Fetch internal traces via OpenEthereum-format trace_block.

        Args:
            block_number: The block height.

        Returns:
            A list of trace dicts in OpenEthereum action format.

        Raises:
            RPCMethodNotFoundError: If the method is not supported.
        """
        res = await self._call(
            "trace_block", [hex(block_number)], decoder=_DECODER_TRACES
        )
        return res if res is not None else []

    async def debug_trace_block(self, block_number: int) -> Any:
        """Fetch internal traces via Geth-format debug_traceBlockByNumber.

        Uses the callTracer to get structured call trees rather than
        raw opcode logs.

        Args:
            block_number: The block height.

        Returns:
            A list of trace result dicts in Geth callTracer format.

        Raises:
            RPCMethodNotFoundError: If the method is not supported.
        """
        res = await self._call(
            "debug_traceBlockByNumber",
            [hex(block_number), {"tracer": "callTracer"}],
            decoder=_DECODER_TRACES,
        )
        return res if res is not None else []

    async def fetch_traces(self, block_number: int, method: str | None) -> list[dict]:
        """Fetch traces for a block using the detected trace method.

        Returns an empty list when tracing is unavailable or disabled.
        The payload is converted to builtins so downstream code can treat
        both RPC formats uniformly.
        """
        if method is None:
            return []

        if method == "trace_block":
            traces = await self.trace_block(block_number)
        elif method == "debug_traceBlock":
            traces = await self.debug_trace_block(block_number)
        else:
            raise ValueError(f"Unsupported trace method: {method}")

        return [msgspec.to_builtins(trace) for trace in traces]

    async def get_receipts(self, block_number: int, receipt_method: str) -> list[dict]:
        """Fetch all receipts for a block using the detected method.

        Args:
            block_number: The block height.
            receipt_method: Either "batch_receipts" to use
                eth_getBlockReceipts, or "per_tx_receipts" to fetch
                each receipt individually.

        Returns:
            A list of receipt dicts. Empty list if the block has
            no transactions.
        """
        if receipt_method == "batch_receipts":
            try:
                return await self.eth_get_block_receipts(block_number)
            except RPCMethodNotFoundError:
                pass

        block = await self.eth_get_block_by_number(block_number, full_txs=False)
        if not block or not block.get("transactions"):
            return []

        tasks = [
            self.eth_get_transaction_receipt(tx_hash)
            for tx_hash in block["transactions"]
        ]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        return [r for r in results if isinstance(r, dict)]

    async def get_block_with_receipts(
        self,
        block_number: int,
        receipt_method: str = "batch_receipts",
    ) -> tuple[dict, list[dict]]:
        """Fetch a block and its receipts concurrently.

        Args:
            block_number: The block height.
            receipt_method: The receipt fetching strategy detected
                at startup by rpc_probes.

        Returns:
            A tuple of (block_dict, receipts_list). block_dict is None
            if the block does not exist yet.
        """
        block, receipts = await asyncio.gather(
            self.eth_get_block_by_number(block_number, full_txs=True),
            self.get_receipts(block_number, receipt_method),
        )
        return block, receipts
