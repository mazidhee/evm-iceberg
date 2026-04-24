<div align="center">

# EVM-Iceberg 🧊

**Turn any EVM blockchain into a queryable data lake.**

Extract → Buffer → Transform → Query

[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Python 3.12+](https://img.shields.io/badge/python-3.12+-blue.svg)](https://www.python.org/downloads/)
[![Docker](https://img.shields.io/badge/docker-compose-blue.svg)](https://docs.docker.com/compose/)
[![Kafka](https://img.shields.io/badge/Apache-Kafka-231F20.svg)](https://kafka.apache.org/)
[![Iceberg](https://img.shields.io/badge/Apache-Iceberg-4285F4.svg)](https://iceberg.apache.org/)

[Getting Started](#getting-started) · [How It Works](#how-it-works) · [Roadmap](#roadmap) · [Contributing](#contributing)

</div>

---

Blockchains are terrible databases. If you want to analyze a year of Ethereum transactions you have two options: pay Dune $350/month or spend a week writing a janky script that polls an RPC one block at a time and dumps everything into a CSV.

EVM-Iceberg is the third option. You just point it at an archive node, tell it what block range you want, and walk away. It literally handles the rest:

- Pulls blocks in parallel batches (not one at a time)
- Buffers everything through Kafka so nothing gets lost if your storage hiccups
- Deduplicates using Redis so you never get corrupt double-counted data
- Writes compressed Parquet files organized into Apache Iceberg tables
- You query the result with DuckDB, Trino, Spark, or plain Python (whatever you want really)

The output is the same table format that Netflix, Apple, and Snowflake use internally for their data platforms. Except it lives on your machine, costs you nothing, and you own every byte.

---

## Some thoughts

I built this because I needed clean blockchain data for my projects and every existing option was either too expensive, too slow, or gave me CSVs that fell apart at scale.

The specific problems:

**Speed.** Public RPCs rate-limit you to ~25 requests/second. Extracting 20 million blocks at that pace takes over a week. EVM-Iceberg batches 50+ concurrent requests and uses Kafka as a buffer so the extractor never blocks waiting for disk.

**Duplicates.** Network issues and RPC retries cause duplicate blocks. If your dataset has duplicates, your statistical models are wrong and you won't know it until the results don't reproduce. Every block passes through a Redis idempotency lock before it touches Kafka. If we've seen it, we skip it. Period.

**Storage.** A CSV with 500 million transaction rows is ~200GB and takes minutes to query. The same data in compressed Parquet is ~25GB and queries in seconds because Parquet is columnar, it only reads the columns you ask for. Iceberg adds time-travel, schema evolution, and partition pruning on top of that so your queries stay fast as the dataset grows.

**Portability.** Data stuck in a proprietary database is useless to anyone who doesn't have that database. Parquet files on disk (or S3) are universal. Any tool in the modern data stack reads them.

---

**Four tables are produced:**

| Table | What's in it |
|---|---|
| `blocks` | Block number, timestamp, gas used, base fee, miner, tx count |
| `transactions` | Hash, from, to, value (wei), gas, input calldata, status |
| `logs` | Contract address, topics, data — every event emitted |
| `traces` | Internal calls: CALL, DELEGATECALL, CREATE, SELFDESTRUCT |

The `traces` table is the valuable one. This is the data that companies like Nansen and Arkham charge thousands of dollars for. It captures what happens *inside* smart contracts — when Uniswap routes a swap through multiple pools, those intermediate calls only show up in traces.

---

## Getting Started

### Prerequisites
- Docker and Docker Compose
- An Ethereum archive node URL (self-hosted Erigon/Reth, or Alchemy/QuickNode with archive access)

### Run

```bash
# Clone
git clone https://github.com/astrovine/evm-iceberg.git
cd evm-iceberg

# Set your RPC URL
cp .env.example .env
# Edit .env → set RPC_URL=https://eth-mainnet.g.alchemy.com/v2/YOUR_KEY

# Launch the full pipeline
docker compose up -d

# Check everything is healthy
docker compose ps

# Start extracting (last 100k blocks as a test)
docker compose exec extractor python -m extractor.cli extract \
  --start-block 20000000 \
  --end-block 20100000 \
  --concurrency 50

# Query the results
docker compose exec query duckdb -c \
  "SELECT COUNT(*) FROM iceberg_scan('s3://evm-data/ethereum/transactions')"
```

### CLI

```bash
pip install evm-iceberg

# Extract
evm-iceberg extract --rpc-url $RPC_URL --start 19000000 --end 20000000

# Check progress
evm-iceberg status

# Query
evm-iceberg query "SELECT from_address, COUNT(*) as tx_count FROM transactions GROUP BY 1 ORDER BY 2 DESC LIMIT 10"
```

---

## Supported Chains

EVM-Iceberg is chain-agnostic. If it speaks JSON-RPC, it works. Change the `RPC_URL` environment variable:

| Chain | RPC Example |
|---|---|
| Ethereum | `https://eth-mainnet.g.alchemy.com/v2/KEY` |
| Polygon | `https://polygon-mainnet.g.alchemy.com/v2/KEY` |
| Arbitrum | `https://arb-mainnet.g.alchemy.com/v2/KEY` |
| Base | `https://base-mainnet.g.alchemy.com/v2/KEY` |
| Optimism | `https://opt-mainnet.g.alchemy.com/v2/KEY` |
| Any EVM chain | Any JSON-RPC endpoint with archive access |

---


## Contributing

EVM-Iceberg is open source and contributions are welcome.

### How to contribute

1. **Fork** the repo
2. **Create a branch** from `main` (`git checkout -b feat/your-feature`)
3. **Write your code** — follow existing patterns, add docstrings
4. **Test** — make sure `docker compose up -d` still works and existing functionality isn't broken
5. **Open a PR** — describe what you changed and why

### What we need help with

- **Chain-specific adapters** — Some chains have quirks in their RPC responses. If you run a specific chain and find edge cases, PRs are very welcome.
- **Schema improvements** — Better Arrow schemas, decoded event signatures, ABI parsing
- **Query recipes** — Example queries for common research tasks (MEV detection, whale tracking, gas analysis)
- **Documentation** — Usage guides, tutorials, blog posts
- **Performance** — Faster extraction, smarter batching, compression tuning

### Code style

- Python 3.12+
- Type hints everywhere
- `asyncio` for all I/O
- Docstrings on public functions
- Keep modules focused — one concern per file

---

## License

Apache License 2.0 — see [LICENSE](LICENSE) for details.

Use it, fork it, build on it, sell products built with data you extracted using it. Just don't claim you wrote it.

---

## Execution Video
>
> A walkthrough showing the full pipeline: Extractor pulling blocks from an archive node, Kafka buffering, Writer materializing Parquet files, and a DuckDB query returning results from the Iceberg table.

---

<div align="center">

For anyone who is tired of paying for their own data.

</div>
