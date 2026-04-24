import pyarrow as pa

LOGS_SCHEMA = pa.schema(
    [
        pa.field("chain_id", pa.uint64(), nullable=False),
        pa.field("block_number", pa.uint64(), nullable=False),
        pa.field("block_hash", pa.binary(32), nullable=False),
        pa.field("tx_index", pa.uint32(), nullable=False),
        pa.field("tx_hash", pa.binary(32), nullable=False),
        pa.field("log_index", pa.uint32(), nullable=False),
        pa.field("block_timestamp", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("address", pa.binary(20), nullable=False),
        pa.field("topic0", pa.binary(32), nullable=True),
        pa.field("topic1", pa.binary(32), nullable=True),
        pa.field("topic2", pa.binary(32), nullable=True),
        pa.field("topic3", pa.binary(32), nullable=True),
        pa.field("data", pa.binary(), nullable=True),
        pa.field("removed", pa.bool_(), nullable=False),
    ]
)
