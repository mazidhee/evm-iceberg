<div align="center">

# Frost (EVM-Iceberg) 🧊

A lean Python pipeline for turning EVM chain data into queryable Iceberg tables.

[![License: Apache 2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)](https://www.python.org/downloads/)
[![Docker](https://img.shields.io/badge/docker-compose-blue.svg)](https://docs.docker.com/compose/)
[![Kafka](https://img.shields.io/badge/Apache-Kafka-231F20.svg)](https://kafka.apache.org/)
[![Iceberg](https://img.shields.io/badge/Apache-Iceberg-4285F4.svg)](https://iceberg.apache.org/)

</div>

---

## What this project does

Frost is a lightweight data pipeline for pulling EVM(Ethereum Virtual Machine) blockchain data from RPC endpoints and converting it into structured, query-friendly datasets.

In the current shape, it is designed to:

- fetch blocks and related transaction data from an EVM node
- normalize and validate the payloads
- buffer or stage records for downstream processing
- write output into Parquet/Iceberg-friendly structures
- support analytics work with tools like DuckDB and other lakehouse-friendly systems

---

## Current status

This project is in an active MVP phase.

The codebase already contains a meaningful amount of implementation work across:

- extraction and RPC handling
- normalization and validation
- buffering / staging logic
- writer and table generation
- Docker orchestration for local development

It is not a finished production platform yet, but it is a solid foundation for a leaner version of the pipeline.

---

## Project structure

```text
.
├── README.md
├── docker-compose.yml
├── pyproject.toml
├── extractor/
│   ├── main.py
│   ├── rpc_client.py
│   ├── normalizer.py
│   ├── validators.py
│   ├── checkpoint.py
│   └── ...
├── writer/
│   ├── main.py
│   ├── parquet_writer.py
│   ├── iceberg_catalog.py
│   ├── schemas/
│   └── ...
├── shared/
├── docs/
├── tests/
└── scripts/
```

---

## Lore

The goal is to make blockchain data easier to work with.

Instead of stitching together ad hoc scripts for each dataset, I built frost with the aim of providing a reusable pipeline that turns raw EVM data into structured tables suitable for analysis.

That means:

- less custom ETL code
- easier querying over large datasets
- better separation between extraction, validation, and storage
- a cleaner base for future feature work

---

## Data model

The current design is centered around the core EVM tables:

| Table | Purpose |
|---|---|
| `blocks` | block metadata and block-level facts |
| `transactions` | transaction-level records |
| `logs` | emitted events and contract logs |
| `traces` | internal call-level execution data |

This is the foundation for downstream analytics, validation, and modeling work.

---

## Quick start

### Prerequisites

- Python 3.10+
- Docker + Docker Compose
- Access to an EVM archive RPC endpoint

### Local setup

```bash
git clone <repo-url>
cd jars
python -m venv .venv
./.venv/Scripts/python -m pip install -U pip
pip install -r requirements.txt
```

If this repo is used via Poetry instead of raw pip, then the expected install path is through the project dependency manager defined in [pyproject.toml](pyproject.toml).

### Run the stack

```bash
docker compose up -d
```

### Verify the pipeline

```bash
docker compose ps
```

Use the project’s extractor and writer entrypoints to begin a test run against a known block range and RPC source.

---

## Roadmap

### Current phase

- core pipeline structure in place
- extraction/writer flow established
- orchestration and schema groundwork included
- validation and finishing touches still underway

### Next iteration

- stabilize CLI and package entrypoints
- verify runtime behavior in a clean environment
- add meaningful smoke tests
- tighten configuration and deployment assumptions
- improve docs and operational clarity

---

## Contributing

Contributions are welcome, especially in the areas below:

- CLI packaging and entrypoint cleanup
- runtime validation and smoke tests
- schema quality and normalization fixes
- docs and operational setup improvements
- deployment and environment hardening

---

## License

Apache 2.0

See [LICENSE](LICENSE) for details.
