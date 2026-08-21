# Contributing

## Adding a Chain

- Set `CHAIN_ID`.
- Verify the RPC compatibility matrix.
- Update any chain-specific defaults or docs.

## Adding a Schema Field

- Update the canonical schema in `writer/schemas/`.
- Update extractor normalization.
- Add or extend tests for schema validation.

## Adding a CLI Command

- Add the Typer command in `evm_iceberg/cli/main.py`.
- Keep the command idempotent.
- Add a smoke test for import or behavior.