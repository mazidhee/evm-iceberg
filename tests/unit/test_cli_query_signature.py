from __future__ import annotations

from inspect import signature

from evm_iceberg.cli.main import query


def test_query_accepts_output_option() -> None:
    assert "output" in signature(query).parameters