import logging

from extractor.config import CHAIN_ID
from extractor.exceptions import ChainIdMismatchError, RPCMethodNotFoundError
from extractor.rpc_client import AsyncRPCClient

logger = logging.getLogger("extractor.probes")


async def probe_chain_id(client: AsyncRPCClient) -> int:
    """Query the node for its chain ID and validate against config.

    Args:
        client: A connected AsyncRPCClient instance.

    Returns:
        The chain ID reported by the node.

    Raises:
        ChainIdMismatchError: If the node's chain ID does not match
            the CHAIN_ID in config.
    """
    node_chain_id = await client.eth_chain_id()

    if node_chain_id != CHAIN_ID:
        raise ChainIdMismatchError(expected=CHAIN_ID, actual=node_chain_id)

    logger.info("Chain ID probe: OK (chain_id=%d)", node_chain_id)
    return node_chain_id


async def probe_receipt_method(client: AsyncRPCClient) -> str:
    """Detect whether the node supports batch receipt fetching.

    Tries eth_getBlockReceipts on a recent block. If the method is
    not found, falls back to per-transaction receipt fetching.

    Args:
        client: A connected AsyncRPCClient instance.

    Returns:
        "batch_receipts" if eth_getBlockReceipts is supported,
        "per_tx_receipts" otherwise.
    """
    head = await client.eth_block_number()
    test_block = max(head - 5, 0)

    try:
        result = await client.eth_get_block_receipts(test_block)
    except RPCMethodNotFoundError:
        logger.info(
            "Receipt probe: per_tx_receipts (eth_getBlockReceipts not supported, "
            "falling back to eth_getTransactionReceipt)"
        )
        return "per_tx_receipts"

    if result is not None:
        logger.info(
            "Receipt probe: batch_receipts (eth_getBlockReceipts supported, "
            "tested on block %d)",
            test_block,
        )
        return "batch_receipts"

    logger.info(
        "Receipt probe: per_tx_receipts (eth_getBlockReceipts not supported, "
        "falling back to eth_getTransactionReceipt)"
    )
    return "per_tx_receipts"


async def probe_trace_method(client: AsyncRPCClient) -> str | None:
    """Detect which trace method the node supports.

    Tries trace_block first (OpenEthereum/Erigon format), then falls
    back to debug_traceBlockByNumber (Geth format). Returns None if
    neither is available.

    Args:
        client: A connected AsyncRPCClient instance.

    Returns:
        "trace_block" if OpenEthereum format is supported,
        "debug_traceBlock" if Geth format is supported,
        None if traces are not available on this node.
    """
    head = await client.eth_block_number()
    test_block = max(head - 5, 0)

    try:
        result = await client.trace_block(test_block)
        if result is not None:
            logger.info(
                "Trace probe: trace_block (OpenEthereum format, tested on block %d)",
                test_block,
            )
            return "trace_block"
    except RPCMethodNotFoundError:
        pass

    try:
        result = await client.debug_trace_block(test_block)
        if result is not None:
            logger.info(
                "Trace probe: debug_traceBlock (Geth format, tested on block %d)",
                test_block,
            )
            return "debug_traceBlock"
    except RPCMethodNotFoundError:
        pass

    logger.warning(
        "Trace probe: NONE — neither trace_block nor debug_traceBlockByNumber "
        "is supported. Trace extraction will be skipped."
    )
    return None


async def run_all_probes(client: AsyncRPCClient) -> dict:
    """Run all startup probes and return a capabilities dict.

    This is the single entry point called from extractor/main.py at
    startup. It validates the chain ID, detects the receipt method,
    and detects the trace method.

    Args:
        client: A connected AsyncRPCClient instance.

    Returns:
        A dict with keys:
            chain_id: int
            receipt_method: "batch_receipts" | "per_tx_receipts"
            trace_method: "trace_block" | "debug_traceBlock" | None
            head_block: int

    Raises:
        ChainIdMismatchError: If chain ID validation fails.
    """
    chain_id = await probe_chain_id(client)
    receipt_method = await probe_receipt_method(client)
    trace_method = await probe_trace_method(client)
    head_block = await client.eth_block_number()

    capabilities = {
        "chain_id": chain_id,
        "receipt_method": receipt_method,
        "trace_method": trace_method,
        "head_block": head_block,
    }

    logger.info(
        "All probes complete | chain=%d | receipts=%s | traces=%s | head=%d",
        chain_id,
        receipt_method,
        trace_method or "DISABLED",
        head_block,
    )
    return capabilities
