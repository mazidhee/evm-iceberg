# RPC Compatibility

This project supports both trace families used by EVM clients:

- `trace_block` for OpenEthereum-style trace output.
- `debug_traceBlockByNumber` for Geth-style call traces.

## Probe Order

1. Validate `chain_id`.
2. Detect receipt support via `eth_getBlockReceipts`.
3. Detect trace support and select the active trace format.

## Notes

- Erigon and Nethermind are typically best for full trace coverage.
- Cloud providers may require paid tiers for trace endpoints.
- When traces are unavailable, extraction continues without them.