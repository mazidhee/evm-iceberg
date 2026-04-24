import base64
import logging
from datetime import datetime, timezone
from typing import Any

import pyarrow as pa
from pyarrow import ArrowInvalid

logger = logging.getLogger("writer.schemas.validator")


class SchemaValidationError(Exception):
    """Raised when a record field cannot be validated or coerced to its declared PyArrow type."""

    def __init__(
        self, field_name: str, expected_type: pa.DataType, received: Any
    ) -> None:
        self.field_name = field_name
        self.expected_type = expected_type
        self.received = received

        repr_str = repr(received)
        if len(repr_str) > 120:
            repr_str = repr_str[:120]

        super().__init__(
            f"Field '{field_name}': expected {expected_type}, "
            f"got {type(received).__name__} = {repr_str}"
        )


def _coerce_scalar(value: Any, arrow_type: pa.DataType, field_name: str) -> Any:
    # Fixed-size binary  e.g. pa.binary(32), pa.binary(20), pa.binary(4)
    if pa.types.is_fixed_size_binary(arrow_type):
        expected_size: int = arrow_type.byte_width
        if isinstance(value, bytes):
            if len(value) != expected_size:
                raise ValueError(
                    f"Field '{field_name}': fixed-size binary({expected_size}) expected "
                    f"{expected_size} bytes, got {len(value)}"
                )
            return value
        if isinstance(value, str):
            raw = base64.b64decode(value)
            if len(raw) != expected_size:
                raise ValueError(
                    f"Field '{field_name}': fixed-size binary({expected_size}) expected "
                    f"{expected_size} bytes after base64 decode, got {len(raw)}"
                )
            return raw
        raise TypeError(
            f"Cannot coerce {type(value).__name__} to fixed_size_binary({expected_size})"
        )

    # Variable-length binary  e.g. pa.binary(), pa.large_binary()
    if pa.types.is_binary(arrow_type) or pa.types.is_large_binary(arrow_type):
        if isinstance(value, bytes):
            return value
        if isinstance(value, str):
            return base64.b64decode(value)
        raise TypeError(f"Cannot coerce {type(value).__name__} to binary")

    # Timestamp  e.g. pa.timestamp("us", tz="UTC")
    if pa.types.is_timestamp(arrow_type):
        if isinstance(value, datetime):
            if value.tzinfo is None:
                value = value.replace(tzinfo=timezone.utc)
            return value
        if isinstance(value, str):
            dt = datetime.fromisoformat(value)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt
        if isinstance(value, (int, float)):
            return datetime.fromtimestamp(value, tz=timezone.utc)
        raise TypeError(f"Cannot coerce {type(value).__name__} to timestamp")

    # List  e.g. pa.list_(pa.binary(32)), pa.list_(pa.uint32())
    if pa.types.is_list(arrow_type):
        if not isinstance(value, list):
            raise TypeError(f"Cannot coerce {type(value).__name__} to list")
        item_type: pa.DataType = arrow_type.value_type
        # Binary element types require per-element base64 decoding.
        if (
            pa.types.is_fixed_size_binary(item_type)
            or pa.types.is_binary(item_type)
            or pa.types.is_large_binary(item_type)
        ):
            coerced_items = []
            for i, elem in enumerate(value):
                sub_field = f"{field_name}[{i}]"
                try:
                    coerced_items.append(_coerce_scalar(elem, item_type, sub_field))
                except SchemaValidationError:
                    raise  # already carries the precise sub-field name; don't re-wrap
                except (TypeError, ValueError, OverflowError) as exc:
                    raise SchemaValidationError(sub_field, item_type, elem) from exc
            return coerced_items
        # Non-binary element types (e.g. uint32 for trace_address): pass through.
        return value

    # Integer  e.g. pa.uint64(), pa.uint32(), pa.uint8()
    if pa.types.is_integer(arrow_type):
        # bool is a subclass of int in Python, yeah reject it explicitly to
        if isinstance(value, bool):
            raise TypeError(
                f"Cannot coerce bool to integer type (field '{field_name}')"
            )
        return int(value)

    # Floating-point  e.g. pa.float32(), pa.float64()
    if pa.types.is_floating(arrow_type):
        return float(value)

    if pa.types.is_boolean(arrow_type):
        return bool(value)

    if pa.types.is_string(arrow_type) or pa.types.is_large_string(arrow_type):
        return str(value)
    return value


def validate_record(record: dict, schema: pa.Schema) -> pa.RecordBatch:
    """Validate and coerce a single normalised record dict against a PyArrow schema.

    Accepts a flat dictionary whose keys correspond to field names declared in
    *schema*.  For each field the function performs type coercion so that values
    arriving from Kafka — serialised by the extractor with ``orjson`` — are
    converted back to native Python types that PyArrow can accept without error:

    **Binary fields** (``pa.binary()``, ``pa.large_binary()``, and the
    fixed-size ``pa.binary(N)`` variants):
        ``orjson`` encodes Python ``bytes`` objects as standard Base-64 strings.
        If the incoming value is a ``str`` it is decoded with
        ``base64.b64decode``; if it is already ``bytes`` it is returned
        unchanged.  For fixed-size fields the decoded byte length is verified
        against the declared byte width and a ``ValueError`` is raised if there
        is a mismatch.

    **Timestamp fields** (``pa.timestamp(…)``):
        ``orjson`` serialises ``datetime`` objects as ISO-8601 strings such as
        ``"2024-01-01T12:00:00+00:00"``.  If the incoming value is a ``str`` it
        is parsed with ``datetime.fromisoformat``; if it is already a
        ``datetime`` it is used directly; if it is an ``int`` or ``float`` it is
        interpreted as a Unix epoch timestamp.  In all cases a naïve
        ``datetime`` (one without ``tzinfo``) is treated as UTC by attaching
        ``timezone.utc``.

    **List fields** (``pa.list_(…)``):
        The value must be a Python ``list``.  When the declared element type is
        binary, the same Base-64 decoding logic described above is applied to
        each element individually, using ``"{field_name}[{i}]"`` as the
        sub-field name in any error messages.  Other element types (e.g.
        ``pa.uint32()`` for ``trace_address``) are forwarded to PyArrow
        unchanged.

    **Integer fields** (e.g. ``pa.uint64()``, ``pa.uint32()``, ``pa.uint8()``):
        Converted via ``int()``.  ``bool`` values are explicitly rejected
        because ``bool`` is a subclass of ``int`` in Python and would otherwise
        silently coerce ``True`` / ``False`` to ``1`` / ``0``.

    **Float / boolean / string fields**:
        Converted via ``float()``, ``bool()``, and ``str()`` respectively.

    **Missing fields**:
        A field absent from *record* is treated as ``None``.  Nullable schema
        fields accept ``None``; non-nullable fields raise
        ``SchemaValidationError`` immediately.

    Parameters
    ----------
    record:
        A plain ``dict`` produced by the block extractor after JSON
        deserialisation.  Extra keys not present in *schema* are silently
        ignored.
    schema:
        The PyArrow schema describing the expected column names, types, and
        nullability constraints.

    Returns
    -------
    pa.RecordBatch
        A one-row ``RecordBatch`` whose column names, order, and types match
        *schema* exactly.

    Raises
    ------
    SchemaValidationError
        Raised in any of the following situations:

        * A required (non-nullable) field is missing or ``None`` in *record*.
        * A value cannot be coerced to the declared PyArrow type (e.g. a
          non-base64 string where binary is expected, or an unexpected Python
          type).
        * A base-64 string decodes to the wrong number of bytes for a
          fixed-size binary field.
        * PyArrow itself rejects the coerced value when building the column
          array (``ArrowInvalid``, ``TypeError``, ``ValueError``, or
          ``OverflowError`` from ``pa.array()`` are all caught and re-raised
          as ``SchemaValidationError``).
    """
    columns: dict[str, pa.Array] = {}

    for field in schema:
        raw_value = record.get(field.name)  # None when key is absent
    
        if raw_value is None and not field.nullable:
            raise SchemaValidationError(field.name, field.type, None)

        try:
            coerced = (
                _coerce_scalar(raw_value, field.type, field.name)
                if raw_value is not None
                else None
            )
            arr = pa.array([coerced], type=field.type)
        except (
            ArrowInvalid,
            TypeError,
            ValueError,
            OverflowError,
            SchemaValidationError,
        ) as exc:
            # SchemaValidationError is already fully formed (e.g. raised from
            # a recursive list-element coercion); re-raise it without wrapping.
            if isinstance(exc, SchemaValidationError):
                raise
            raise SchemaValidationError(field.name, field.type, raw_value) from exc

        columns[field.name] = arr

    return pa.RecordBatch.from_pydict(columns, schema=schema)
