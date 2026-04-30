import msgspec

HexStr = str
HexInt = int | str


class RawLog(msgspec.Struct, kw_only=True, forbid_unknown=False):
    address: HexStr | None = None
    topics: list[HexStr] | None = None
    data: HexStr | None = None
    blockNumber: HexInt | None = None
    transactionHash: HexStr | None = None
    transactionIndex: HexInt | None = None
    blockHash: HexStr | None = None
    logIndex: HexInt | None = None
    removed: bool | None = None


class RawReceipt(msgspec.Struct, kw_only=True, forbid_unknown=False):
    transactionHash: HexStr | None = None
    transactionIndex: HexInt | None = None
    blockHash: HexStr | None = None
    blockNumber: HexInt | None = None
    from_: HexStr | None = msgspec.field(default=None, name="from")
    to: HexStr | None = None
    cumulativeGasUsed: HexInt | None = None
    gasUsed: HexInt | None = None
    effectiveGasPrice: HexStr | None = None
    contractAddress: HexStr | None = None
    logs: list[RawLog] | None = None
    logsBloom: HexStr | None = None
    status: HexStr | None = None
    type: HexStr | None = None


class RawTransaction(msgspec.Struct, kw_only=True, forbid_unknown=False):
    blockHash: HexStr | None = None
    blockNumber: HexInt | None = None
    hash: HexStr | None = None
    transactionIndex: HexInt | None = None
    type: HexInt | None = None
    nonce: HexInt | None = None
    from_: HexStr | None = msgspec.field(default=None, name="from")
    to: HexStr | None = None
    value: HexStr | None = None
    gas: HexInt | None = None
    gasPrice: HexStr | None = None
    maxFeePerGas: HexStr | None = None
    maxPriorityFeePerGas: HexStr | None = None
    maxFeePerBlobGas: HexStr | None = None
    input: HexStr | None = None
    v: HexInt | None = None
    r: HexStr | None = None
    s: HexStr | None = None
    accessList: list[dict] | None = None
    blobVersionedHashes: list[HexStr] | None = None
    chainId: HexStr | None = None


class RawBlock(msgspec.Struct, kw_only=True, forbid_unknown=False):
    number: HexInt | None = None
    hash: HexStr | None = None
    parentHash: HexStr | None = None
    timestamp: HexInt | None = None
    miner: HexStr | None = None
    gasLimit: HexInt | None = None
    gasUsed: HexInt | None = None
    baseFeePerGas: HexStr | None = None
    difficulty: HexStr | None = None
    totalDifficulty: HexStr | None = None
    size: HexInt | None = None
    nonce: HexStr | None = None
    extraData: HexStr | None = None
    transactions: list[RawTransaction] | None = None
    withdrawalsRoot: HexStr | None = None
    blobGasUsed: HexInt | None = None
    excessBlobGas: HexInt | None = None


class ErigonRawBlock(RawBlock, forbid_unknown=False):
    withdrawals: list[dict] | None = None
    uncles: list[HexStr] | None = None
    mixHash: HexStr | None = None
    receiptsRoot: HexStr | None = None
    stateRoot: HexStr | None = None
    transactionsRoot: HexStr | None = None
    logsBloom: HexStr | None = None


class GethRawBlock(RawBlock, forbid_unknown=False):
    mixHash: HexStr | None = None
    receiptsRoot: HexStr | None = None
    stateRoot: HexStr | None = None
    transactionsRoot: HexStr | None = None
    logsBloom: HexStr | None = None


class RawTrace(msgspec.Struct, kw_only=True, forbid_unknown=False):
    type: str | None = None
    action: dict | None = None
    result: dict | None = None
    subtraces: int | None = None
    traceAddress: list[int] | None = None
    blockNumber: int | None = None
    blockHash: HexStr | None = None
    transactionHash: HexStr | None = None
    transactionPosition: int | None = None
    error: str | None = None

    from_: HexStr | None = msgspec.field(default=None, name="from")
    to: HexStr | None = None
    value: HexStr | None = None
    gas: HexStr | None = None
    gasUsed: HexStr | None = None
    input: HexStr | None = None
    output: HexStr | None = None
    calls: list[dict] | None = None
    revertReason: HexStr | None = None


def validate_block_bundle(
    raw_block: RawBlock,
    raw_receipts: list[RawReceipt],
    block_number: int,
) -> tuple[RawBlock, list[RawTransaction], list[RawReceipt], list[RawLog]]:
    transactions = raw_block.transactions or []
    receipts = raw_receipts or []
    logs: list[RawLog] = []

    for receipt in receipts:
        if receipt.logs:
            logs.extend(receipt.logs)

    return raw_block, list(transactions), list(receipts), logs
