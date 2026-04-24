import pyarrow as pa

TRACES_SCHEMA = pa.schema(
    [
        pa.field("chain_id", pa.uint64(), nullable=False),
        pa.field("block_number", pa.uint64(), nullable=False),
        pa.field("block_hash", pa.binary(32), nullable=False),
        pa.field("block_timestamp", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("tx_index", pa.uint32(), nullable=True),
        pa.field("tx_hash", pa.binary(32), nullable=True),
        pa.field("trace_address", pa.list_(pa.uint32()), nullable=False),
        pa.field("subtraces", pa.uint32(), nullable=False),
        pa.field("call_type", pa.string(), nullable=False),
        pa.field("from_address", pa.binary(20), nullable=True),
        pa.field("to_address", pa.binary(20), nullable=True),
        pa.field("value_wei", pa.string(), nullable=True),
        pa.field("gas", pa.uint64(), nullable=True),
        pa.field("gas_used", pa.uint64(), nullable=True),
        pa.field("input_data", pa.binary(), nullable=True),
        pa.field("output_data", pa.binary(), nullable=True),
        pa.field("created_contract", pa.binary(20), nullable=True),
        pa.field("create_init_code", pa.binary(), nullable=True),
        pa.field("error", pa.string(), nullable=True),
        pa.field("revert_reason", pa.binary(), nullable=True),
        pa.field("trace_source", pa.string(), nullable=False),
    ]
)
