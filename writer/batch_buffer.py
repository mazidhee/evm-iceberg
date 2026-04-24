import asyncio
import logging
import time
from dataclasses import dataclass
from datetime import datetime

import pyarrow as pa

from shared.metrics import writer_buffer_size_records

logger = logging.getLogger(__name__)

_KNOWN_TABLES = frozenset({"blocks", "transactions", "logs", "traces"})


@dataclass
class _TableState:
    batches: list[pa.RecordBatch]
    record_count: int
    min_block: int | None
    max_block: int | None
    first_timestamp: datetime | None


@dataclass
class FlushResult:
    table: pa.Table
    block_range: tuple[int, int]
    first_timestamp: datetime


class BatchBuffer:
    """
    Accumulates PyArrow RecordBatches per EVM table (blocks, transactions, logs, traces)
    and drives flush decisions based on block count and elapsed wall-clock time.

    Flush is triggered when the number of accumulated block-table rows reaches
    `batch_size`, or when `flush_interval` seconds have elapsed since the last flush
    and the buffer contains at least one record. Block count is the canonical trigger:
    only rows added to the "blocks" table increment the internal counter.

    `snapshot_and_clear` atomically takes ownership of all buffered data and resets
    state so that new records may be accumulated immediately while the caller writes
    Parquet outside the lock. If that write fails the buffer is intentionally left
    empty; the caller must crash the process so Kafka replays from the last committed
    offset.

    The asyncio.Lock is created in `__init__` and must not be shared across event
    loops. All public methods except `snapshot_and_clear` are synchronous and perform
    no I/O or coroutine yields, making them safe to call from within an asyncio task
    without any await overhead.
    """

    def __init__(self, batch_size: int, flush_interval: float, chain_id: int) -> None:
        self._batch_size = batch_size
        self._flush_interval = flush_interval
        self._chain_id = str(chain_id)
        self._lock = asyncio.Lock()
        self._block_count = 0
        self._last_flush_time = time.monotonic()
        self._states: dict[str, _TableState] = {
            table: _TableState(
                batches=[],
                record_count=0,
                min_block=None,
                max_block=None,
                first_timestamp=None,
            )
            for table in _KNOWN_TABLES
        }

    def add(
        self,
        table_name: str,
        record_batch: pa.RecordBatch,
        block_number: int,
        block_timestamp: datetime,
    ) -> None:
        if table_name not in _KNOWN_TABLES:
            raise KeyError(
                f"Unknown table: {table_name!r}. Must be one of {set(_KNOWN_TABLES)}"
            )

        state = self._states[table_name]
        state.batches.append(record_batch)
        state.record_count += record_batch.num_rows

        if state.min_block is None or block_number < state.min_block:
            state.min_block = block_number
        if state.max_block is None or block_number > state.max_block:
            state.max_block = block_number
        if state.first_timestamp is None:
            state.first_timestamp = block_timestamp

        if table_name == "blocks":
            self._block_count += 1

        writer_buffer_size_records.labels(
            chain_id=self._chain_id, table=table_name
        ).set(state.record_count)

    def should_flush(self) -> bool:
        if not self.has_data():
            return False
        if self._block_count >= self._batch_size:
            return True
        elapsed = time.monotonic() - self._last_flush_time
        return elapsed >= self._flush_interval

    def has_data(self) -> bool:
        return any(state.batches for state in self._states.values())

    async def snapshot_and_clear(self) -> dict[str, "FlushResult | None"]:
        """
        Atomically snapshot all table buffers, reset internal state, and return the
        captured data.

        Acquires the asyncio lock for the full duration of the snapshot, table
        concatenation, and state reset. The `pa.Table.from_batches` call is performed
        inside the lock because it is a fast, purely in-memory operation with no I/O or
        coroutine yields; holding the lock across it keeps the snapshot indivisible
        without meaningful latency cost.

        Returns a dict mapping every known table name to a `FlushResult` if that table
        held at least one RecordBatch, or `None` if it was empty.

        After the lock is released:
        - `_block_count` is 0.
        - `_last_flush_time` is reset to `time.monotonic()`.
        - Every per-table Prometheus gauge is zeroed.
        - Each `_TableState` is freshly initialised with empty lists and `None` extrema.

        Caller contract: if the Parquet write that follows this call fails, the buffer
        is already cleared and the data is gone. The caller must crash the process
        (raise / propagate the exception) so the Kafka consumer restarts and replays
        from the last committed offset. Do not attempt to re-insert the returned
        snapshot data back into this buffer.
        """
        async with self._lock:
            results: dict[str, FlushResult | None] = {}

            for table_name in _KNOWN_TABLES:
                state = self._states[table_name]

                if not state.batches:
                    results[table_name] = None
                else:
                    assert state.min_block is not None
                    assert state.max_block is not None
                    assert state.first_timestamp is not None
                    arrow_table = pa.Table.from_batches(state.batches)
                    results[table_name] = FlushResult(
                        table=arrow_table,
                        block_range=(state.min_block, state.max_block),
                        first_timestamp=state.first_timestamp,
                    )

                self._states[table_name] = _TableState(
                    batches=[],
                    record_count=0,
                    min_block=None,
                    max_block=None,
                    first_timestamp=None,
                )
                writer_buffer_size_records.labels(
                    chain_id=self._chain_id, table=table_name
                ).set(0)

            self._block_count = 0
            self._last_flush_time = time.monotonic()

            return results
