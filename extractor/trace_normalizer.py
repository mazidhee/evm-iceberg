from __future__ import annotations

from collections.abc import Iterable
from typing import Any


def _hex_to_int(value: str | int | None) -> int | None:
    if value is None:
        return None
    if isinstance(value, int):
        return value
    if not value:
        return None
    return int(value, 16)


def _hex_to_bytes(value: str | None) -> bytes | None:
    if not value:
        return None
    text = value[2:] if value.startswith("0x") else value
    if text == "":
        return None
    return bytes.fromhex(text)


def flatten_geth_trace(
    call: dict,
    tx_index: int,
    tx_hash: str,
    trace_address: list[int],
) -> list[dict]:
    rows: list[dict] = []
    children = call.get("calls", []) or []
    row = {
        "tx_index": tx_index,
        "tx_hash": _hex_to_bytes(tx_hash),
        "trace_address": trace_address,
        "subtraces": len(children),
        "call_type": str(call.get("type", "CALL")).upper(),
        "from_address": _hex_to_bytes(call.get("from")),
        "to_address": _hex_to_bytes(call.get("to")),
        "value_wei": str(_hex_to_int(call.get("value"))) if call.get("value") else None,
        "gas": _hex_to_int(call.get("gas")),
        "gas_used": _hex_to_int(call.get("gasUsed")),
        "input_data": _hex_to_bytes(call.get("input")),
        "output_data": _hex_to_bytes(call.get("output")),
        "created_contract": _hex_to_bytes(call.get("to")) if str(call.get("type", "")).upper() in {"CREATE", "CREATE2"} else None,
        "create_init_code": _hex_to_bytes(call.get("input")) if str(call.get("type", "")).upper() in {"CREATE", "CREATE2"} else None,
        "error": call.get("error"),
        "revert_reason": _hex_to_bytes(call.get("revertReason")),
        "trace_source": "debug_traceBlock",
    }
    rows.append(row)

    for index, child in enumerate(children):
        rows.extend(flatten_geth_trace(child, tx_index, tx_hash, trace_address + [index]))

    return rows


def normalize_oe_trace(raw: dict, block: dict) -> dict:
    action = raw.get("action") or {}
    result = raw.get("result") or {}
    tx_hash = raw.get("transactionHash")
    trace_address = raw.get("traceAddress") or []
    trace_type = str(raw.get("type", "call")).upper()

    return {
        "chain_id": block["chain_id"],
        "block_number": block["block_number"],
        "block_hash": block["block_hash"],
        "block_timestamp": block["block_timestamp"],
        "tx_index": raw.get("transactionPosition"),
        "tx_hash": _hex_to_bytes(tx_hash),
        "trace_address": list(trace_address),
        "subtraces": int(raw.get("subtraces") or 0),
        "call_type": trace_type,
        "from_address": _hex_to_bytes(action.get("from")),
        "to_address": _hex_to_bytes(action.get("to")),
        "value_wei": str(_hex_to_int(action.get("value"))) if action.get("value") else None,
        "gas": _hex_to_int(action.get("gas")),
        "gas_used": _hex_to_int(result.get("gasUsed") or raw.get("gasUsed")),
        "input_data": _hex_to_bytes(action.get("input")),
        "output_data": _hex_to_bytes(result.get("output")),
        "created_contract": _hex_to_bytes(result.get("address")) if trace_type in {"CREATE", "CREATE2"} else None,
        "create_init_code": _hex_to_bytes(action.get("init")) if trace_type in {"CREATE", "CREATE2"} else None,
        "error": raw.get("error"),
        "revert_reason": _hex_to_bytes(raw.get("revertReason")),
        "trace_source": "trace_block",
    }