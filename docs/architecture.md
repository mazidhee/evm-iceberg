# Architecture

EVM-Iceberg is a chain-agnostic extractor and lakehouse writer for EVM data.

## Pipeline

- Extractor: fetches blocks, receipts, and traces from an archive node.
- Writer: validates Arrow schemas, writes Parquet, and commits Iceberg snapshots.
- CLI: operator entrypoint for extraction, validation, queries, replay, and reconciliation.
- Monitoring: Prometheus metrics, alerts, and Grafana dashboards.

## Design Constraints

- Chain-aware keys and topics use `chain_id`.
- Raw RPC data is validated before normalization.
- All writes are idempotent.
- Numeric blockchain values avoid floating point coercion.

## Operational Flow

1. Run `evm-iceberg probe` to detect RPC capability support.
2. Run `evm-iceberg extract` to publish normalized blocks to Kafka.
3. Run the writer to land Parquet and Iceberg files in MinIO.
4. Query data with `evm-iceberg query` or DuckDB.