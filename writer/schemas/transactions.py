import pyarrow as pa

TRANSACTIONS_SCHEMA = pa.schema(
    [
        pa.field("chain_id", pa.uint64(), nullable=False),
        pa.field("block_number", pa.uint64(), nullable=False),
        pa.field("block_hash", pa.binary(32), nullable=False),
        pa.field("tx_index", pa.uint32(), nullable=False),
        pa.field("tx_hash", pa.binary(32), nullable=False),
        pa.field("tx_type", pa.uint8(), nullable=False),
        pa.field("block_timestamp", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("from_address", pa.binary(20), nullable=False),
        pa.field("to_address", pa.binary(20), nullable=True),
        pa.field("value_wei", pa.string(), nullable=False),
        pa.field("gas_limit", pa.uint64(), nullable=False),
        pa.field("gas_used", pa.uint64(), nullable=True),
        pa.field("gas_price_wei", pa.string(), nullable=True),
        pa.field("max_fee_per_gas", pa.string(), nullable=True),
        pa.field("max_priority_fee", pa.string(), nullable=True),
        pa.field("effective_gas_price", pa.string(), nullable=True),
        pa.field("max_fee_per_blob_gas", pa.string(), nullable=True),
        pa.field("blob_versioned_hashes", pa.list_(pa.binary(32)), nullable=True),
        pa.field("input_data", pa.binary(), nullable=True),
        pa.field("input_function_selector", pa.binary(4), nullable=True),
        pa.field("status", pa.bool_(), nullable=True),
        pa.field("contract_address", pa.binary(20), nullable=True),
        pa.field("cumulative_gas_used", pa.uint64(), nullable=True),
        pa.field("access_list_json", pa.string(), nullable=True),
        pa.field("nonce", pa.uint64(), nullable=False),
        pa.field("v", pa.uint64(), nullable=True),
        pa.field("r", pa.string(), nullable=True),
        pa.field("s", pa.string(), nullable=True),
    ]
)
