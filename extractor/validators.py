import logging
from typing import Optional

from pydantic import BaseModel, field_validator

logger = logging.getLogger("extractor.validators")

HexStr = str


def _is_hex(value: Optional[str]) -> bool:
    """Check if a string looks like a valid hex value."""
    if value is None:
        return True
    if not isinstance(value, str):
        return False
    if value in ("0x", "0x0"):
        return True
    return value.startswith("0x")


class RawLog(BaseModel):
    address: Optional[HexStr] = None
    topics: Optional[list[HexStr]] = None
    data: Optional[HexStr] = None
    blockNumber: Optional[HexStr] = None
    transactionHash: Optional[HexStr] = None
    transactionIndex: Optional[HexStr] = None
    blockHash: Optional[HexStr] = None
    logIndex: Optional[HexStr] = None
    removed: Optional[bool] = None

    model_config = {"extra": "allow"}


class RawReceipt(BaseModel):
    transactionHash: Optional[HexStr] = None
    transactionIndex: Optional[HexStr] = None
    blockHash: Optional[HexStr] = None
    blockNumber: Optional[HexStr] = None
    from_: Optional[HexStr] = None
    to: Optional[HexStr] = None
    cumulativeGasUsed: Optional[HexStr] = None
    gasUsed: Optional[HexStr] = None
    effectiveGasPrice: Optional[HexStr] = None
    contractAddress: Optional[HexStr] = None
    logs: Optional[list[RawLog]] = None
    logsBloom: Optional[HexStr] = None
    status: Optional[HexStr] = None
    type: Optional[HexStr] = None

    model_config = {"extra": "allow", "populate_by_name": True}

    @field_validator("from_", mode="before")
    @classmethod
    def _alias_from(cls, v, info):
        """Handle 'from' field which is a Python reserved word."""
        return v


class RawTransaction(BaseModel):
    blockHash: Optional[HexStr] = None
    blockNumber: Optional[HexStr] = None
    hash: Optional[HexStr] = None
    transactionIndex: Optional[HexStr] = None
    type: Optional[HexStr] = None
    nonce: Optional[HexStr] = None
    from_: Optional[HexStr] = None
    to: Optional[HexStr] = None
    value: Optional[HexStr] = None
    gas: Optional[HexStr] = None
    gasPrice: Optional[HexStr] = None
    maxFeePerGas: Optional[HexStr] = None
    maxPriorityFeePerGas: Optional[HexStr] = None
    maxFeePerBlobGas: Optional[HexStr] = None
    input: Optional[HexStr] = None
    v: Optional[HexStr] = None
    r: Optional[HexStr] = None
    s: Optional[HexStr] = None
    accessList: Optional[list[dict]] = None
    blobVersionedHashes: Optional[list[HexStr]] = None
    chainId: Optional[HexStr] = None

    model_config = {"extra": "allow", "populate_by_name": True}

    @field_validator("from_", mode="before")
    @classmethod
    def _alias_from(cls, v, info):
        return v


class RawBlock(BaseModel):
    number: Optional[HexStr] = None
    hash: Optional[HexStr] = None
    parentHash: Optional[HexStr] = None
    timestamp: Optional[HexStr] = None
    miner: Optional[HexStr] = None
    gasLimit: Optional[HexStr] = None
    gasUsed: Optional[HexStr] = None
    baseFeePerGas: Optional[HexStr] = None
    difficulty: Optional[HexStr] = None
    totalDifficulty: Optional[HexStr] = None
    size: Optional[HexStr] = None
    nonce: Optional[HexStr] = None
    extraData: Optional[HexStr] = None
    transactions: Optional[list] = None
    withdrawalsRoot: Optional[HexStr] = None
    blobGasUsed: Optional[HexStr] = None
    excessBlobGas: Optional[HexStr] = None
    model_config = {"extra": "allow"}


class ErigonRawBlock(RawBlock):
    withdrawals: Optional[list] = None
    uncles: Optional[list] = None
    mixHash: Optional[HexStr] = None
    receiptsRoot: Optional[HexStr] = None
    stateRoot: Optional[HexStr] = None
    transactionsRoot: Optional[HexStr] = None
    logsBloom: Optional[HexStr] = None


class GethRawBlock(RawBlock):
    mixHash: Optional[HexStr] = None
    receiptsRoot: Optional[HexStr] = None
    stateRoot: Optional[HexStr] = None
    transactionsRoot: Optional[HexStr] = None
    logsBloom: Optional[HexStr] = None


class RawTrace(BaseModel):
    """Flexible trace model that accepts both OpenEthereum and Geth formats.

    OpenEthereum (trace_block) fields: action, result, subtraces,
    traceAddress, type, blockNumber, transactionHash, transactionPosition.

    Geth (debug_traceBlock) fields: type, from, to, value, gas, gasUsed,
    input, output, calls, error, revertReason.
    """

    type: Optional[str] = None
    action: Optional[dict] = None
    result: Optional[dict] = None
    subtraces: Optional[int] = None
    traceAddress: Optional[list[int]] = None
    blockNumber: Optional[int] = None
    blockHash: Optional[HexStr] = None
    transactionHash: Optional[HexStr] = None
    transactionPosition: Optional[int] = None
    error: Optional[str] = None

    from_: Optional[HexStr] = None
    to: Optional[HexStr] = None
    value: Optional[HexStr] = None
    gas: Optional[HexStr] = None
    gasUsed: Optional[HexStr] = None
    input: Optional[HexStr] = None
    output: Optional[HexStr] = None
    calls: Optional[list[dict]] = None
    revertReason: Optional[HexStr] = None

    model_config = {"extra": "allow", "populate_by_name": True}

    @field_validator("from_", mode="before")
    @classmethod
    def _alias_from(cls, v, info):
        return v


def validate_block(raw: dict) -> RawBlock:
    """Validate a raw block dict from the RPC.

    Args:
        raw: The raw JSON dict from eth_getBlockByNumber.

    Returns:
        A validated RawBlock model instance.

    Raises:
        pydantic.ValidationError: If required fields are malformed.
    """
    return RawBlock.model_validate(raw)


def validate_transaction(raw: dict) -> RawTransaction:
    """Validate a raw transaction dict from a block's transaction list.

    Args:
        raw: A single transaction dict.

    Returns:
        A validated RawTransaction model instance.

    Raises:
        pydantic.ValidationError: If required fields are malformed.
    """
    if "from" in raw:
        raw = {**raw, "from_": raw["from"]}
    return RawTransaction.model_validate(raw)


def validate_receipt(raw: dict) -> RawReceipt:
    """Validate a raw receipt dict from the RPC.

    Args:
        raw: A single receipt dict.

    Returns:
        A validated RawReceipt model instance.

    Raises:
        pydantic.ValidationError: If required fields are malformed.
    """
    if "from" in raw:
        raw = {**raw, "from_": raw["from"]}
    return RawReceipt.model_validate(raw)


def validate_log(raw: dict) -> RawLog:
    """Validate a raw log dict from a receipt's logs array.

    Args:
        raw: A single log entry dict.

    Returns:
        A validated RawLog model instance.

    Raises:
        pydantic.ValidationError: If required fields are malformed.
    """
    return RawLog.model_validate(raw)


def validate_trace(raw: dict) -> RawTrace:
    """Validate a raw trace dict from trace_block or debug_traceBlock.

    Args:
        raw: A single trace dict in either OpenEthereum or Geth format.

    Returns:
        A validated RawTrace model instance.

    Raises:
        pydantic.ValidationError: If required fields are malformed.
    """
    if "from" in raw:
        raw = {**raw, "from_": raw["from"]}
    return RawTrace.model_validate(raw)


def validate_block_bundle(
    raw_block: dict,
    raw_receipts: list[dict],
    block_number: int,
) -> tuple[RawBlock, list[RawTransaction], list[RawReceipt], list[RawLog]]:
    """Validate an entire block bundle: block, transactions, receipts, logs.

    This is the top-level validation function called from the extraction
    loop. It validates every piece of raw RPC data before it reaches the
    normalizer. Any validation failure here should route the entire block
    to the DLQ.

    Args:
        raw_block: The raw block dict from eth_getBlockByNumber.
        raw_receipts: The list of raw receipt dicts.
        block_number: The block number (for error reporting).

    Returns:
        A tuple of (block, transactions, receipts, logs) where each
        element is a validated Pydantic model or list of models.

    Raises:
        pydantic.ValidationError: If any piece of the bundle is malformed.
    """
    block = validate_block(raw_block)

    transactions = []
    for tx in raw_block.get("transactions", []):
        if isinstance(tx, dict):
            transactions.append(validate_transaction(tx))

    receipts = []
    logs = []
    for r in raw_receipts:
        if not isinstance(r, dict):
            continue
        receipt = validate_receipt(r)
        receipts.append(receipt)
        for log_entry in r.get("logs", []):
            logs.append(validate_log(log_entry))

    logger.debug(
        "Block %d validated: %d txs, %d receipts, %d logs",
        block_number,
        len(transactions),
        len(receipts),
        len(logs),
    )
    return block, transactions, receipts, logs
