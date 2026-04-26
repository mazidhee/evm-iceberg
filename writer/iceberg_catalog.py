import logging
from collections.abc import Iterable
from typing import Any

from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.table.sorting import NullOrder
from pyiceberg.transforms import IdentityTransform, MonthTransform

from writer.config import (
    ICEBERG_CATALOG_TYPE,
    ICEBERG_CATALOG_URI,
    ICEBERG_REST_URI,
    ICEBERG_WAREHOUSE,
    MINIO_ACCESS_KEY,
    MINIO_ENDPOINT,
    MINIO_SECRET_KEY,
    MINIO_USE_SSL,
    PARQUET_COMPRESSION,
)
from writer.schemas import (
    BLOCKS_SCHEMA,
    LOGS_SCHEMA,
    TRACES_SCHEMA,
    TRANSACTIONS_SCHEMA,
)

logger = logging.getLogger("writer.iceberg")

_TABLES = {
    "blocks": (BLOCKS_SCHEMA, ["block_number"]),
    "transactions": (TRANSACTIONS_SCHEMA, ["block_number", "tx_index"]),
    "logs": (LOGS_SCHEMA, ["block_number", "log_index"]),
    "traces": (TRACES_SCHEMA, ["block_number", "tx_index"]),
}

_TABLE_PROPERTIES = {
    "format-version": "2",
    "write.parquet.compression-codec": PARQUET_COMPRESSION,
    "write.metadata.metrics.default": "full",
}


def iceberg_identifier(chain_id: int, table_name: str) -> tuple[str, str]:
    return (str(chain_id), table_name)


def table_location(chain_id: int, table_name: str) -> str:
    return f"{ICEBERG_WAREHOUSE.rstrip('/')}/{chain_id}/{table_name}"


def get_catalog(mode: str) -> Catalog:
    catalog_mode = (mode or ICEBERG_CATALOG_TYPE).strip().lower()
    logger.info(
        "Loading Iceberg catalog | mode=%s | warehouse=%s",
        catalog_mode,
        ICEBERG_WAREHOUSE,
    )

    if catalog_mode in {"sqlite", "sql"}:
        catalog = load_catalog(
            "evm_iceberg",
            **{
                "type": "sql",
                "uri": ICEBERG_CATALOG_URI,
                "warehouse": ICEBERG_WAREHOUSE,
                "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
                "s3.endpoint": _s3_endpoint(),
                "s3.access-key-id": MINIO_ACCESS_KEY,
                "s3.secret-access-key": MINIO_SECRET_KEY,
                "s3.path-style-access": "true",
                "s3.region": "us-east-1",
            },
        )
        create_tables = getattr(catalog, "create_tables", None)
        if callable(create_tables):
            create_tables()
        return catalog

    if catalog_mode == "rest":
        return load_catalog(
            "evm_iceberg",
            **{
                "type": "rest",
                "uri": ICEBERG_REST_URI or ICEBERG_CATALOG_URI,
                "warehouse": ICEBERG_WAREHOUSE,
                "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
                "s3.endpoint": _s3_endpoint(),
                "s3.access-key-id": MINIO_ACCESS_KEY,
                "s3.secret-access-key": MINIO_SECRET_KEY,
                "s3.path-style-access": "true",
                "s3.region": "us-east-1",
            },
        )

    raise ValueError(f"Unsupported Iceberg catalog type: {mode}")


def ensure_namespace(catalog: Catalog, chain_id: int) -> None:
    namespace = (str(chain_id),)
    namespaces = {_as_tuple(item) for item in catalog.list_namespaces()}

    if namespace in namespaces:
        logger.info("Iceberg namespace exists | namespace=%s", namespace[0])
        return

    catalog.create_namespace(namespace)
    logger.info("Iceberg namespace created | namespace=%s", namespace[0])


def ensure_tables(catalog: Catalog, chain_id: int) -> None:
    ensure_namespace(catalog, chain_id)

    for table_name, (arrow_schema, sort_fields) in _TABLES.items():
        identifier = iceberg_identifier(chain_id, table_name)

        if _table_exists(catalog, identifier):
            table = catalog.load_table(identifier)
            logger.info(
                "Iceberg table exists | table=%s.%s",
                identifier[0],
                identifier[1],
            )
        else:
            table = catalog.create_table(
                identifier=identifier,
                schema=arrow_schema,
                location=table_location(chain_id, table_name),
                properties=_TABLE_PROPERTIES,
            )
            logger.info(
                "Iceberg table created | table=%s.%s | location=%s",
                identifier[0],
                identifier[1],
                table_location(chain_id, table_name),
            )

        _ensure_partition_and_sort(table, sort_fields)


def _s3_endpoint() -> str:
    if MINIO_ENDPOINT.startswith(("http://", "https://")):
        return MINIO_ENDPOINT
    scheme = "https" if MINIO_USE_SSL else "http"
    return f"{scheme}://{MINIO_ENDPOINT}"


def _table_exists(catalog: Catalog, identifier: tuple[str, str]) -> bool:
    table_exists = getattr(catalog, "table_exists", None)
    if callable(table_exists):
        return bool(table_exists(identifier))

    namespace = (identifier[0],)
    return identifier in {_as_tuple(item) for item in catalog.list_tables(namespace)}


def _ensure_partition_and_sort(table: Any, sort_fields: Iterable[str]) -> None:
    table_name = _table_name(table)

    try:
        spec = table.spec()
        existing_partitions = {field.name for field in spec.fields}
    except Exception as exc:
        existing_partitions = set()
        logger.warning(
            "Unable to inspect Iceberg partition spec | table=%s | error=%s",
            table_name,
            exc,
        )

    if "block_timestamp_month" not in existing_partitions:
        try:
            with table.update_spec() as update:
                update.add_field(
                    "block_timestamp",
                    MonthTransform(),
                    "block_timestamp_month",
                )
            logger.info(
                "Iceberg partition added | table=%s | partition=block_timestamp_month",
                table_name,
            )
        except Exception as exc:
            logger.warning(
                "Unable to update Iceberg partition spec | table=%s | error=%s",
                table_name,
                exc,
            )

    try:
        current_sort = table.sort_order()
        has_sort = bool(current_sort.fields)
    except Exception as exc:
        has_sort = False
        logger.warning(
            "Unable to inspect Iceberg sort order | table=%s | error=%s",
            table_name,
            exc,
        )

    if not has_sort:
        try:
            with table.update_sort_order() as update:
                for field in sort_fields:
                    update.asc(
                        field,
                        IdentityTransform(),
                        NullOrder.NULLS_LAST,
                    )
            logger.info(
                "Iceberg sort order added | table=%s | fields=%s",
                table_name,
                ",".join(sort_fields),
            )
        except Exception as exc:
            logger.warning(
                "Unable to update Iceberg sort order | table=%s | error=%s",
                table_name,
                exc,
            )


def _table_name(table: Any) -> str:
    name = getattr(table, "name", None)
    if callable(name):
        return str(name())

    identifier = getattr(table, "identifier", None)
    if callable(identifier):
        return ".".join(_as_tuple(identifier()))

    identifier = getattr(table, "_identifier", None)
    if isinstance(identifier, tuple):
        return ".".join(str(part) for part in identifier)

    return repr(table)


def _as_tuple(value: Any) -> tuple[str, ...]:
    if isinstance(value, str):
        return (value,)
    if isinstance(value, Iterable):
        return tuple(str(part) for part in value)
    return (str(value),)
