# Benchmarks

Test environment:

- Machine: 4 vCPU / 8GB RAM / 100GB SSD
- RPC: archive node with trace access
- Chain: Ethereum Mainnet (`chain_id=1`)

## Benchmarks

- `bench_extraction.py` measures extraction throughput by concurrency.
- `bench_storage.py` compares JSON and Parquet size.
- `bench_query.py` measures query latency against Iceberg-backed Parquet.