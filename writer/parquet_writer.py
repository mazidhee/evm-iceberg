import asyncio
import json as _json
import logging
import threading
import time
import urllib.request
from datetime import datetime

import pyarrow as pa
import pyarrow.fs
import pyarrow.parquet as pq

from shared.metrics import (
    writer_bytes_written_total,
    writer_iceberg_commit_failures_total,
    writer_iceberg_commit_latency_seconds,
    writer_iceberg_commits_total,
    writer_parquet_files_written_total,
    writer_write_latency_seconds,
)
from writer.config import (
    ALERT_WEBHOOK_URL,
    CHAIN_ID,
    ICEBERG_CATALOG_TYPE,
    MINIO_ACCESS_KEY,
    MINIO_BUCKET,
    MINIO_ENDPOINT,
    MINIO_SECRET_KEY,
    MINIO_USE_SSL,
    PARQUET_COMPRESSION,
    PARQUET_ROW_GROUP_SIZE,
)
from writer.iceberg_catalog import ensure_tables, get_catalog, iceberg_identifier

logger = logging.getLogger("writer.parquet")


def _fire_webhook_if_configured(payload: dict) -> None:
    if not ALERT_WEBHOOK_URL:
        return
    threading.Thread(
        target=_fire_webhook,
        args=(ALERT_WEBHOOK_URL, payload),
        daemon=True,
    ).start()


def _fire_webhook(url: str, payload: dict) -> None:
    try:
        data = _json.dumps(payload).encode()
        req = urllib.request.Request(
            url, data=data, headers={"Content-Type": "application/json"}, method="POST"
        )
        urllib.request.urlopen(req, timeout=5)
    except Exception as exc:
        logger.warning("Webhook alert delivery failed: %s", exc)


def _iceberg_file_registered(table, file_path: str) -> bool:
    current_snapshot = getattr(table, "current_snapshot", None)
    has_current_snapshot = callable(current_snapshot)
    snapshot = current_snapshot() if has_current_snapshot else None

    try:
        files = table.inspect.files()
    except Exception as exc:
        if has_current_snapshot and snapshot is None:
            logger.debug(
                "Iceberg table has no snapshots; file not registered | file=%s | error=%s",
                file_path,
                exc,
            )
            return False
        raise

    if files.num_rows == 0:
        return False
    return file_path in set(files.column("file_path").to_pylist())


class ParquetWriter:
    def __init__(self) -> None:
        self._fs: pa.fs.S3FileSystem | None = None
        self._bucket: str = MINIO_BUCKET
        self._catalog = None

    def connect(self) -> None:
        """Initialise the S3FileSystem and verify that the target bucket exists.

        Must be called once before any call to ``write_batch``.  The method is
        intentionally synchronous,  it is expected to run during the startup
        phase of the pipeline, before the asyncio event loop is busy.

        Raises:
            RuntimeError: If MinIO is unreachable at the configured endpoint, or
                if the target bucket does not exist.  The message includes the
                endpoint and bucket name so the operator can act immediately.
        """
        fs = pa.fs.S3FileSystem(
            access_key=MINIO_ACCESS_KEY,
            secret_key=MINIO_SECRET_KEY,
            endpoint_override=MINIO_ENDPOINT,
            scheme="https" if MINIO_USE_SSL else "http",
        )
        try:
            info = fs.get_file_info(MINIO_BUCKET)
        except Exception as exc:
            raise RuntimeError(
                f"Cannot reach MinIO at {MINIO_ENDPOINT}: {exc}"
            ) from exc
        if info.type == pa.fs.FileType.NotFound:
            raise RuntimeError(
                f"MinIO bucket '{MINIO_BUCKET}' does not exist. "
                "Create it before starting the writer."
            )
        # Only commit to self._fs after the bucket check passes so callers
        # never hold a reference to a filesystem that failed validation.
        self._fs = fs

        catalog = get_catalog(ICEBERG_CATALOG_TYPE)
        ensure_tables(catalog, CHAIN_ID)
        self._catalog = catalog

        logger.info(
            "MinIO connected | endpoint=%s | bucket=%s | ssl=%s",
            MINIO_ENDPOINT,
            MINIO_BUCKET,
            MINIO_USE_SSL,
        )
        logger.info(
            "Iceberg catalog ready | mode=%s | chain=%d",
            ICEBERG_CATALOG_TYPE,
            CHAIN_ID,
        )

    async def write_batch(
        self,
        table_name: str,
        table: pa.Table,
        block_range: tuple[int, int],
        chain_id: int,
        first_timestamp: datetime,
    ) -> str:
        """Write table to MinIO as a Parquet file using an atomic tmp-then-rename pattern.

        The blocking I/O is executed in the default thread executor so that the
        asyncio event loop is never stalled.  The final path follows the Hive
        partition layout::

            {bucket}/{chain_id}/{table_name}/year={year}/month={MM}/{name}_{start}_{end}.parquet

        Parquet metrics are emitted *after* a successful write, then the file is
        committed to Iceberg before returning.  On failure the exception
        propagates unchanged — no swallowing, no retry — so that ``main.py``
        receives the raw error and can crash-restart the process.

        Args:
            table_name:       Logical name of the EVM table (e.g. ``"blocks"``).
            table:            Arrow table whose contents will be serialised.
            block_range:      ``(start_block, end_block)`` inclusive range
                              represented by *table*.
            chain_id:         EVM chain identifier used for partitioning and
                              metric labels.
            first_timestamp:  ``datetime`` of the first block in *table*; drives
                              the ``year=`` / ``month=`` partition directories.

        Returns:
            The fully-qualified path of the committed Parquet file, including
            the bucket name as the leading path component (as required by
            PyArrow's S3FileSystem).

        Raises:
            RuntimeError: If ``connect()`` has not been called prior to this
                method.
            Any exception raised by PyArrow, the underlying S3 transport, or the
            Iceberg commit path is re-raised as-is.  Callers must not assume the
            tmp file has been cleaned up when an exception is raised mid-write.
            If Iceberg commit fails after the Parquet write succeeds, the
            Parquet file is intentionally left in MinIO as an orphaned file.
        """
        if self._fs is None:
            raise RuntimeError(
                "ParquetWriter.connect() must be called before write_batch()."
            )

        start, end = block_range
        year = first_timestamp.year
        month = first_timestamp.month
        base = f"{self._bucket}/{chain_id}/{table_name}/year={year}/month={month:02d}"
        filename = f"{table_name}_{start}_{end}"
        final_path = f"{base}/{filename}.parquet"
        tmp_path = f"{base}/{filename}.tmp.parquet"

        t0 = time.monotonic()
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, self._write_sync, table, tmp_path, final_path)
        elapsed = time.monotonic() - t0

        # Best-effort size probe; a failure here must not mask a successful write.
        fs = self._fs
        try:
            info = fs.get_file_info(final_path)
            file_bytes = info.size if info.size is not None else 0
        except Exception:
            file_bytes = 0

        chain_str = str(chain_id)
        writer_parquet_files_written_total.labels(
            chain_id=chain_str, table=table_name
        ).inc()
        writer_bytes_written_total.labels(chain_id=chain_str, table=table_name).inc(
            file_bytes
        )
        writer_write_latency_seconds.labels(
            chain_id=chain_str, table=table_name
        ).observe(elapsed)

        logger.info(
            "Parquet written | table=%s | blocks=[%d,%d] | rows=%d | bytes=%d | %.2fs",
            table_name,
            start,
            end,
            table.num_rows,
            file_bytes,
            elapsed,
        )

        iceberg_file_path = f"s3://{final_path}"
        commit_t0 = time.monotonic()
        try:
            await loop.run_in_executor(
                None,
                self._commit_to_iceberg_sync,
                table_name,
                iceberg_file_path,
                chain_id,
            )
        except Exception as exc:
            writer_iceberg_commit_failures_total.labels(chain_id=chain_str).inc()
            logger.critical(
                "Iceberg commit failed | table=%s | orphaned_parquet=%s | error=%s",
                table_name,
                iceberg_file_path,
                exc,
                exc_info=True,
            )
            _fire_webhook_if_configured(
                {
                    "event": "iceberg_commit_failed",
                    "chain_id": chain_id,
                    "table": table_name,
                    "orphaned_parquet": iceberg_file_path,
                    "error": str(exc),
                }
            )
            raise
        commit_elapsed = time.monotonic() - commit_t0
        writer_iceberg_commits_total.labels(chain_id=chain_str, table=table_name).inc()
        writer_iceberg_commit_latency_seconds.labels(
            chain_id=chain_str, table=table_name
        ).observe(commit_elapsed)
        logger.info(
            "Iceberg commit complete | table=%s | file=%s | %.2fs",
            table_name,
            iceberg_file_path,
            commit_elapsed,
        )
        return final_path

    def _commit_to_iceberg_sync(
        self, table_name: str, file_path: str, chain_id: int
    ) -> None:
        if self._catalog is None:
            raise RuntimeError(
                "ParquetWriter.connect() must be called before _commit_to_iceberg_sync()."
            )

        identifier = iceberg_identifier(chain_id, table_name)
        table = self._catalog.load_table(identifier)

        if _iceberg_file_registered(table, file_path):
            logger.info(
                "Iceberg file already registered | table=%s | file=%s",
                table_name,
                file_path,
            )
            return

        try:
            table.add_files(
                file_paths=[file_path],
                snapshot_properties={
                    "evm-iceberg.writer": "parquet_writer",
                    "evm-iceberg.table": table_name,
                },
                check_duplicate_files=True,
            )
        except Exception:
            table = self._catalog.load_table(identifier)
            if _iceberg_file_registered(table, file_path):
                logger.info(
                    "Iceberg file already registered | table=%s | file=%s",
                    table_name,
                    file_path,
                )
                return
            raise

    def _write_sync(
        self,
        table: pa.Table,
        tmp_path: str,
        final_path: str,
    ) -> None:
        if self._fs is None:
            raise RuntimeError(
                "ParquetWriter.connect() must be called before _write_sync()."
            )
        fs = self._fs
        pq.write_table(
            table,
            tmp_path,
            filesystem=fs,
            compression=PARQUET_COMPRESSION,
            row_group_size=PARQUET_ROW_GROUP_SIZE,
            write_statistics=True,
            use_dictionary=True,
            data_page_size=1_048_576,
        )
        fs.copy_file(tmp_path, final_path)
        fs.delete_file(tmp_path)
