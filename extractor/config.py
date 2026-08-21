import os

from dotenv import load_dotenv

load_dotenv()

CHAIN_ID = int(os.getenv("CHAIN_ID", "1"))

RPC_URL = os.getenv("RPC_URL", "https://ethereum-rpc.publicnode.com")
RPC_TIMEOUT = float(os.getenv("RPC_TIMEOUT", "30.0"))
RPC_MAX_RETRIES = int(os.getenv("RPC_MAX_RETRIES", "5"))
RPC_RETRY_BASE_DELAY = float(os.getenv("RPC_RETRY_BASE_DELAY", "0.5"))
RPC_RETRY_MAX_DELAY = float(os.getenv("RPC_RETRY_MAX_DELAY", "60.0"))
RPC_CONCURRENCY_BLOCK = int(os.getenv("RPC_CONCURRENCY_BLOCK", "50"))
RPC_CONCURRENCY_TRACE = int(os.getenv("RPC_CONCURRENCY_TRACE", "10"))
RPC_RATE_LIMIT_BLOCK_RPS = float(os.getenv("RPC_RATE_LIMIT_BLOCK_RPS", "50"))
RPC_RATE_LIMIT_TRACE_RPS = float(os.getenv("RPC_RATE_LIMIT_TRACE_RPS", "10"))
HTTP_POOL_HEADROOM = int(os.getenv("HTTP_POOL_HEADROOM", "10"))

AIMD_INITIAL_WINDOW = int(os.getenv("AIMD_INITIAL_WINDOW", "10"))
AIMD_MIN_WINDOW = int(os.getenv("AIMD_MIN_WINDOW", "5"))
AIMD_MAX_WINDOW = int(os.getenv("AIMD_MAX_WINDOW", str(RPC_CONCURRENCY_BLOCK)))
AIMD_DECREASE_FACTOR = float(os.getenv("AIMD_DECREASE_FACTOR", "0.5"))
AIMD_INCREASE_STEP = int(os.getenv("AIMD_INCREASE_STEP", "1"))

BATCH_GAS_TARGET = int(os.getenv("BATCH_GAS_TARGET", "100000000"))
BATCH_GAS_SAMPLE_SIZE = int(os.getenv("BATCH_GAS_SAMPLE_SIZE", "20"))
BATCH_SIZE_MIN = int(os.getenv("BATCH_SIZE_MIN", "1"))
BATCH_SIZE_MAX = int(os.getenv("BATCH_SIZE_MAX", "100"))

RPC_CIRCUIT_BREAKER_THRESHOLD = int(os.getenv("RPC_CIRCUIT_BREAKER_THRESHOLD", "10"))
RPC_CIRCUIT_BREAKER_TIMEOUT = float(os.getenv("RPC_CIRCUIT_BREAKER_TIMEOUT", "60.0"))

RPC_RATE_LIMIT_CODE = int(os.getenv("RPC_RATE_LIMIT_CODE", "-32005"))
RPC_METHOD_NOT_FOUND_CODE = int(os.getenv("RPC_METHOD_NOT_FOUND_CODE", "-32601"))

START_BLOCK = int(os.getenv("START_BLOCK", "0"))
END_BLOCK = int(os.getenv("END_BLOCK", "100"))
BATCH_SIZE = int(os.getenv("EXTRACTOR_BATCH_SIZE", "10"))
CHECKPOINT_INTERVAL = int(os.getenv("CHECKPOINT_INTERVAL", "100"))
EXTRACTOR_HEALTH_PORT = int(os.getenv("EXTRACTOR_HEALTH_PORT", "9102"))

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
IDEMPOTENCY_TTL = int(os.getenv("IDEMPOTENCY_TTL", "86400"))

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", f"evm.{CHAIN_ID}.blocks.raw")
KAFKA_TOPIC_DLQ = os.getenv("KAFKA_TOPIC_DLQ", f"evm.{CHAIN_ID}.blocks.dlq")
KAFKA_CLIENT_ID = os.getenv("KAFKA_CLIENT_ID", "extractor")
KAFKA_ACKS = os.getenv("KAFKA_ACKS", "all")
KAFKA_ENABLE_IDEMPOTENCE = (
    os.getenv("KAFKA_ENABLE_IDEMPOTENCE", "true").lower() == "true"
)
KAFKA_LINGER_MS = os.getenv("KAFKA_LINGER_MS", "50")
KAFKA_BATCH_SIZE = os.getenv("KAFKA_BATCH_SIZE", "500")
KAFKA_COMPRESSION = os.getenv("KAFKA_COMPRESSION", "lz4")
KAFKA_FLUSH_TIMEOUT = int(os.getenv("KAFKA_FLUSH_TIMEOUT", "10"))

ALERT_WEBHOOK_URL = os.getenv("ALERT_WEBHOOK_URL", "")

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
LOG_PROGRESS_EVERY = int(os.getenv("LOG_PROGRESS_EVERY", "100"))
