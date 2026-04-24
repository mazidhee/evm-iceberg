import pyarrow as pa

BLOCKS_SCHEMA = pa.schema(
    [
        pa.field("chain_id", pa.uint64(), nullable=False),
        pa.field("block_number", pa.uint64(), nullable=False),
        pa.field("block_hash", pa.binary(32), nullable=False),
        pa.field("parent_hash", pa.binary(32), nullable=False),
        pa.field("block_timestamp", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("base_fee_per_gas", pa.string(), nullable=True),
        pa.field("gas_limit", pa.uint64(), nullable=False),
        pa.field("gas_used", pa.uint64(), nullable=False),
        pa.field("gas_used_pct", pa.float32(), nullable=False),
        pa.field("miner", pa.binary(20), nullable=False),
        pa.field("difficulty", pa.string(), nullable=True),
        pa.field("total_difficulty", pa.string(), nullable=True),
        pa.field("nonce", pa.binary(8), nullable=True),
        pa.field("tx_count", pa.uint32(), nullable=False),
        pa.field("size_bytes", pa.uint32(), nullable=False),
        pa.field("extra_data", pa.binary(), nullable=True),
        pa.field("withdrawals_root", pa.binary(32), nullable=True),
        pa.field("blob_gas_used", pa.uint64(), nullable=True),
        pa.field("excess_blob_gas", pa.uint64(), nullable=True),
        pa.field("extracted_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)
