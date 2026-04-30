from prometheus_client import Counter, Gauge, Histogram

extractor_blocks_published_total = Counter(
    "extractor_blocks_published_total", "Total blocks published to Kafka", ["chain_id"]
)
extractor_blocks_skipped_dedup_total = Counter(
    "extractor_blocks_skipped_dedup_total",
    "Total blocks skipped due to deduplication",
    ["chain_id"],
)
extractor_dlq_published_total = Counter(
    "extractor_dlq_published_total", "Total blocks sent to DLQ", ["chain_id"]
)
extractor_validation_failures_total = Counter(
    "extractor_validation_failures_total", "Total validation failures", ["chain_id"]
)
extractor_rpc_requests_total = Counter(
    "extractor_rpc_requests_total", "Total RPC requests", ["chain_id", "method"]
)
extractor_rpc_errors_total = Counter(
    "extractor_rpc_errors_total", "Total RPC errors", ["chain_id", "method", "error"]
)
extractor_rpc_latency_seconds = Histogram(
    "extractor_rpc_latency_seconds", "RPC request latency", ["chain_id", "method"]
)
extractor_rpc_retries_total = Counter(
    "extractor_rpc_retries_total", "Total RPC retries", ["chain_id", "method"]
)
extractor_circuit_breaker_state = Gauge(
    "extractor_circuit_breaker_state",
    "Circuit breaker state (0=closed, 1=open)",
    ["chain_id"],
)
extractor_kafka_lag_blocks = Gauge(
    "extractor_kafka_lag_blocks", "Kafka lag in blocks", ["chain_id"]
)
extractor_checkpoint_block = Gauge(
    "extractor_checkpoint_block", "Current checkpoint block", ["chain_id"]
)
extractor_aimd_window = Gauge(
    "extractor_aimd_window", "AIMD concurrency window", ["chain_id"]
)

writer_buffer_size_records = Gauge(
    "writer_buffer_size_records", "Buffer size in records", ["chain_id", "table"]
)
writer_parquet_files_written_total = Counter(
    "writer_parquet_files_written_total",
    "Total parquet files written",
    ["chain_id", "table"],
)
writer_bytes_written_total = Counter(
    "writer_bytes_written_total", "Total bytes written", ["chain_id", "table"]
)
writer_write_latency_seconds = Histogram(
    "writer_write_latency_seconds", "Write latency", ["chain_id", "table"]
)
writer_iceberg_commits_total = Counter(
    "writer_iceberg_commits_total", "Total Iceberg commits", ["chain_id", "table"]
)
writer_iceberg_commit_latency_seconds = Histogram(
    "writer_iceberg_commit_latency_seconds",
    "Iceberg commit latency",
    ["chain_id", "table"],
)
writer_iceberg_commit_failures_total = Counter(
    "writer_iceberg_commit_failures_total",
    "Total Iceberg commit failures",
    ["chain_id"],
)
writer_dlq_published_total = Counter(
    "writer_dlq_published_total", "Total blocks sent to DLQ from writer", ["chain_id"]
)
writer_schema_validation_failures_total = Counter(
    "writer_schema_validation_failures_total",
    "Total schema validation failures",
    ["chain_id"],
)
