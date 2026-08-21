# Multi-Chain Support

EVM-Iceberg uses `chain_id` everywhere.

## Adding a Chain

1. Set `CHAIN_ID`.
2. Point `RPC_URL` at a chain-specific archive node.
3. Run the extractor and writer with the same chain ID.

## Namespace Layout

- Kafka topics: `evm.{chain_id}.blocks.raw` and `evm.{chain_id}.blocks.dlq`
- Redis keys: `extractor:{chain_id}:seen:{block_number}` and `extractor:{chain_id}:checkpoint`
- Iceberg namespace: `{chain_id}.blocks`, `{chain_id}.transactions`, `{chain_id}.logs`, `{chain_id}.traces`