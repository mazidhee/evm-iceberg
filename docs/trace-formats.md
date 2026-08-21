# Trace Formats

The extractor normalizes both trace families into the `traces` table.

## OpenEthereum Format

- Flat list of trace records.
- Each record carries a `traceAddress` array.
- This maps directly to the relational trace schema.

## Geth Call Trace Format

- Nested call tree.
- Flattened recursively into rows.
- Child position becomes the next element of `trace_address`.

## Output Contract

- `trace_address` is always present.
- `trace_source` records the originating RPC format.
- Revert data and created contract details are preserved when available.