# Iceberg Partition Evolution Runbook: `month(block_timestamp)` → `day(block_timestamp)`

## Purpose

This runbook describes how to evolve an existing Iceberg table from monthly partitioning to daily partitioning without rewriting historical data files.

This is a metadata-only change for future writes. Existing files remain valid and queryable.

## Why this matters for EVM datasets

EVM workloads often have both broad historical scans and narrow recent-time filters. A monthly partition is efficient for long-range analytics, but can be too coarse for high-selectivity windows (for example, “last 7 days” or “single day around an incident”).

Partition evolution lets you tighten future partition granularity while preserving historical snapshots and avoiding expensive full rewrites.

## Current default

The writer currently creates tables with a partition field equivalent to:

- `month(block_timestamp)`

and sort order per table:

- `blocks`: `block_number ASC`
- `transactions`: `block_number ASC, tx_index ASC`
- `logs`: `block_number ASC, log_index ASC`
- `traces`: `block_number ASC, tx_index ASC`

## Preconditions

- Pipeline is healthy and writing normally.
- Catalog is reachable.
- You have operator access to run one-time metadata updates.
- You understand that this changes partitioning for **newly committed files only**.

## Migration example (transactions table)

~~~python
from pyiceberg.transforms import DayTransform
from writer.config import CHAIN_ID, ICEBERG_CATALOG_TYPE
from writer.iceberg_catalog import get_catalog, iceberg_identifier

catalog = get_catalog(ICEBERG_CATALOG_TYPE)
table = catalog.load_table(iceberg_identifier(CHAIN_ID, "transactions"))

with table.update_spec() as update:
    update.add_field("block_timestamp", DayTransform(), "block_timestamp_day")
~~~

This adds a new partition field for future files. Historical files continue using the prior spec.

## What changes after migration

- Existing files remain attached to the previous spec (`month(block_timestamp)`).
- New files are written under the new active spec (`day(block_timestamp)`).
- Iceberg metadata tracks both specs and plans mixed-spec queries correctly.
- No data rewrite is required.

## Validation steps

### 1) Verify active partition spec

~~~python
print(table.spec())
~~~

Confirm `block_timestamp_day` is present.

### 2) Verify snapshot progression

~~~python
snapshots = table.inspect.snapshots()
print(snapshots)
~~~

After new writes, you should see newer snapshots referencing new manifests.

### 3) Verify partition distribution

~~~python
partitions = table.inspect.partitions()
print(partitions)
~~~

You should observe partitions generated under different specs as data spans old and new writes.

### 4) Verify files

~~~python
files = table.inspect.files()
print(files)
~~~

Use this to confirm newly appended files exist and are queryable.

## Practical pruning check

You can inspect planned files before and after a filter:

~~~python
total_tasks = list(table.scan().plan_files())
filtered_tasks = list(
    table.scan(
        row_filter="block_timestamp >= '2024-06-01T00:00:00+00:00'"
    ).plan_files()
)

print(f"total_files={len(total_tasks)} filtered_files={len(filtered_tasks)}")
~~~

A lower `filtered_files` count indicates effective pruning. Exact counts depend on file layout, write cadence, and data distribution.

## DuckDB plan verification workflow

If you query Iceberg through DuckDB, validate with `EXPLAIN` before and after migration windows:

- Run your target query with timestamp predicates.
- Compare scanned file counts and execution profile.
- Confirm reduced scan footprint for narrow date windows on post-migration data.

## Rollback and forward strategy

Partition evolution is additive. You can evolve again without rewriting history.

### Forward (recommended)

If daily is still too coarse/fine, add another partition field (for example, hour/day/month variants) and set the newest desired strategy for future writes.

### Rollback behavior

There is no destructive “undo historical files” operation needed. Historical files stay under their original spec. To effectively roll back future behavior, evolve to a new spec that reflects your desired partitioning going forward.

## Operational cautions

- Run partition evolution in a maintenance window or low-ingest period.
- Validate planner behavior before and after deployment.
- Do not manually edit or move committed Parquet files.
- Do not bypass Iceberg metadata when changing partition strategy.
- Keep snapshot retention policies aligned with your recovery requirements.

## Change checklist

- [ ] Confirm target table and chain namespace.
- [ ] Apply `update_spec()` change.
- [ ] Validate `table.spec()` output.
- [ ] Ingest new data.
- [ ] Validate `inspect.snapshots()`, `inspect.partitions()`, and `inspect.files()`.
- [ ] Run query-plan comparison for representative predicates.
- [ ] Record migration timestamp and snapshot IDs in ops notes.