import logging
from datetime import datetime, timezone
from typing import Any, Optional

from extractor.validators import RawBlock, RawLog, RawReceipt, RawTransaction, RawTrace

logger = logging.getLogger("extractor.normalizer")


def hex_to_int(value: Optional[str]) -> Optional[int]:
    """Convert a hex-encoded string to a Python int."""
    if value is None or value == "":
        return None
    if isinstance(value, int):
        return value
    try:
        return int(value, 16)
    except (ValueError, TypeError):
        return None


def hex_to_bytes(value: Optional[str]) -> Optional[bytes]:
    """Convert a hex-encoded string to bytes."""
    if not value or value == "0x":
        return None
    if value.startswith("0x"):
        value = value[2:]
    try:
        return bytes.fromhex(value)
    except ValueError:
        return None


def wei_to_str(value: Optional[str]) -> Optional[str]:
    """Convert a hex-encoded wei value to a decimal string."""
    if value is None or value == "":
        return None
    if value in ("0x0", "0x", "0x00"):
        return "0"
    try:
        return str(int(value, 16))
    except (ValueError, TypeError):
        return "0"


def timestamp_to_datetime(value: Optional[str]) -> Optional[datetime]:
    """Convert a hex-encoded unix timestamp to a UTC datetime."""
    ts = hex_to_int(value)
    if ts is None:
        return None
    return datetime.fromtimestamp(ts, tz=timezone.utc)


def extract_function_selector(input_data: Optional[bytes]) -> Optional[bytes]:
    """Extract the first 4 bytes of input data (the function selector)."""
    if input_data and len(input_data) >= 4:
        return input_data[:4]
    return None


def normalize_block(raw: RawBlock, chain_id: int) -> dict:
    """Normalize a validated RawBlock to the internal BLOCKS_SCHEMA format.

    Args:
        raw: A validated RawBlock Pydantic model.
        chain_id: The chain ID for this extraction run.

    Returns:
        A dict matching BLOCKS_SCHEMA.
    """
    ts = timestamp_to_datetime(raw.timestamp)
    gas_limit = hex_to_int(raw.gasLimit) or 0
    gas_used = hex_to_int(raw.gasUsed) or 0
    
    gas_used_pct = float(gas_used) / float(gas_limit) if gas_limit > 0 else 0.0

    return {
        "chain_id": chain_id,
        "block_number": hex_to_int(raw.number),
        "block_hash": hex_to_bytes(raw.hash),
        "parent_hash": hex_to_bytes(raw.parentHash),
        "block_timestamp": ts,
        "base_fee_per_gas": wei_to_str(raw.baseFeePerGas),
        "gas_limit": gas_limit,
        "gas_used": gas_used,
        "gas_used_pct": gas_used_pct,
        "miner": hex_to_bytes(raw.miner),
        "difficulty": wei_to_str(raw.difficulty),
        "total_difficulty": wei_to_str(raw.totalDifficulty),
        "nonce": hex_to_bytes(raw.nonce),
        "tx_count": len(raw.transactions or []),
        "size_bytes": hex_to_int(raw.size) or 0,
        "extra_data": hex_to_bytes(raw.extraData),
        "withdrawals_root": hex_to_bytes(raw.withdrawalsRoot),
        "blob_gas_used": hex_to_int(raw.blobGasUsed),
        "excess_blob_gas": hex_to_int(raw.excessBlobGas),
        "extracted_at": datetime.now(timezone.utc),
    }


def normalize_transaction(raw: RawTransaction, block: dict) -> dict:
    """Normalize a validated RawTransaction to TRANSACTIONS_SCHEMA format.

    Args:
        raw: A validated RawTransaction model.
        block: The normalized parent block dict (provides chain_id, timestamp).

    Returns:
        A dict matching TRANSACTIONS_SCHEMA.
    """
    input_data = hex_to_bytes(raw.input)
    selector = extract_function_selector(input_data)
    
    blob_hashes = None
    if raw.blobVersionedHashes:
        blob_hashes = [hex_to_bytes(h) for h in raw.blobVersionedHashes if h]

    return {
        "chain_id": block["chain_id"],
        "block_number": block["block_number"],
        "block_hash": block["block_hash"],
        "tx_index": hex_to_int(raw.transactionIndex),
        "tx_hash": hex_to_bytes(raw.hash),
        "tx_type": hex_to_int(raw.type) or 0,
        "block_timestamp": block["block_timestamp"],
        "from_address": hex_to_bytes(raw.from_),
        "to_address": hex_to_bytes(raw.to),
        "value_wei": wei_to_str(raw.value) or "0",
        "gas_limit": hex_to_int(raw.gas) or 0,
        "gas_used": None,  # From receipt
        "gas_price_wei": wei_to_str(raw.gasPrice),
        "max_fee_per_gas": wei_to_str(raw.maxFeePerGas),
        "max_priority_fee": wei_to_str(raw.maxPriorityFeePerGas),
        "effective_gas_price": None,  # From receipt
        "max_fee_per_blob_gas": wei_to_str(raw.maxFeePerBlobGas),
        "blob_versioned_hashes": blob_hashes,
        "input_data": input_data,
        "input_function_selector": selector,
        "status": None,  # From receipt
        "contract_address": None,  # From receipt
        "cumulative_gas_used": None,  # From receipt
        "access_list_json": str(raw.accessList) if raw.accessList else None,
        "nonce": hex_to_int(raw.nonce) or 0,
        "v": hex_to_int(raw.v),
        "r": wei_to_str(raw.r),
        "s": wei_to_str(raw.s),
    }


def normalize_receipt(raw: RawReceipt) -> dict:
    """Normalize a validated RawReceipt.

    Args:
        raw: A validated RawReceipt model.

    Returns:
        A dict with receipt metadata to be merged into the transaction.
    """
    status = hex_to_int(raw.status)
    return {
        "tx_hash": hex_to_bytes(raw.transactionHash),
        "status": bool(status) if status is not None else None,
        "gas_used": hex_to_int(raw.gasUsed),
        "cumulative_gas_used": hex_to_int(raw.cumulativeGasUsed),
        "effective_gas_price": wei_to_str(raw.effectiveGasPrice),
        "contract_address": hex_to_bytes(raw.contractAddress),
    }


def normalize_log(raw: RawLog, block: dict, tx: dict) -> dict:
    """Normalize a validated RawLog to LOGS_SCHEMA format.

    Args:
        raw: A validated RawLog model.
        block: The normalized parent block dict.
        tx: The normalized parent transaction dict.

    Returns:
        A dict matching LOGS_SCHEMA.
    """
    topics = raw.topics or []
    
    return {
        "chain_id": block["chain_id"],
        "block_number": block["block_number"],
        "block_hash": block["block_hash"],
        "tx_index": tx["tx_index"],
        "tx_hash": tx["tx_hash"],
        "log_index": hex_to_int(raw.logIndex),
        "block_timestamp": block["block_timestamp"],
        "address": hex_to_bytes(raw.address),
        "topic0": hex_to_bytes(topics[0]) if len(topics) > 0 else None,
        "topic1": hex_to_bytes(topics[1]) if len(topics) > 1 else None,
        "topic2": hex_to_bytes(topics[2]) if len(topics) > 2 else None,
        "topic3": hex_to_bytes(topics[3]) if len(topics) > 3 else None,
        "data": hex_to_bytes(raw.data),
        "removed": bool(raw.removed),
    }
