# Production Deployment

This repository is designed for a simple local stack and a production object-store/catalog deployment.

## Local

- `docker compose up -d`
- Prometheus and Grafana can be added with the monitoring overlay.

## Production

- Use a managed Kafka cluster or a durable self-hosted KRaft deployment.
- Use Redis persistence for idempotency and checkpoint state.
- Use S3-compatible storage for Parquet files.
- Use an Iceberg REST catalog for shared table metadata.

## Operational Notes

- Keep extractor and writer health checks enabled.
- Alert on DLQ growth, checkpoint stagnation, and Iceberg commit failures.