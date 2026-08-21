import os

from dotenv import load_dotenv

load_dotenv()

CHAIN_ID = int(os.getenv("CHAIN_ID", "1"))

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", f"evm.{CHAIN_ID}.blocks.raw")
KAFKA_DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", f"evm.{CHAIN_ID}.blocks.dlq")
KAFKA_GROUP = os.getenv("KAFKA_GROUP", f"evm-iceberg-writer-{CHAIN_ID}")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "evm-iceberg")
MINIO_USE_SSL = os.getenv("MINIO_USE_SSL", "false").lower() == "true"

PARQUET_BATCH_SIZE = int(os.getenv("PARQUET_BATCH_SIZE", "10000"))
PARQUET_FLUSH_INTERVAL_SECONDS = float(
    os.getenv("PARQUET_FLUSH_INTERVAL_SECONDS", "60.0")
)
PARQUET_COMPRESSION = os.getenv("PARQUET_COMPRESSION", "snappy")
PARQUET_ROW_GROUP_SIZE = int(os.getenv("PARQUET_ROW_GROUP_SIZE", "131072"))
WRITER_HEALTH_PORT = int(os.getenv("WRITER_HEALTH_PORT", "9103"))

ICEBERG_CATALOG_TYPE = os.getenv("ICEBERG_CATALOG_TYPE", "sqlite")
ICEBERG_CATALOG_URI = os.getenv("ICEBERG_CATALOG_URI", "sqlite:///catalog.db")
ICEBERG_WAREHOUSE = os.getenv("ICEBERG_WAREHOUSE", f"s3://{MINIO_BUCKET}/iceberg")
ICEBERG_REST_URI = os.getenv("ICEBERG_REST_URI", "")

ALERT_WEBHOOK_URL = os.getenv("ALERT_WEBHOOK_URL", "")

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
