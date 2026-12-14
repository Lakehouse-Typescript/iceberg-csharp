"""Canonical JSON rendering of pyarrow data, shared by the Parquet fixture generators.

The C# tests render rows read by Iceberg.Parquet into the same form (see Canonical.cs in
tests/Iceberg.Parquet.Tests), following the Iceberg value representation:

* null -> null, booleans -> true/false, integers (int/long/date days/time us/timestamps) -> numbers
* float/double -> numbers, with "NaN", "Infinity", "-Infinity" as strings
* decimal -> string with exactly `scale` fractional digits
* string -> string; binary/fixed/uuid/WKB -> upper-case hex string
* list -> array; map -> array of [key, value]; struct -> object keyed by field name
"""

from __future__ import annotations

import datetime as dt
import decimal
import math

import pyarrow as pa

EPOCH_DATE = dt.date(1970, 1, 1)


def _float(v):
    if v is None:
        return None
    v = float(v)
    if math.isnan(v):
        return "NaN"
    if math.isinf(v):
        return "Infinity" if v > 0 else "-Infinity"
    return v


def _decimal(v: decimal.Decimal, scale: int):
    if v is None:
        return None
    q = decimal.Decimal(1).scaleb(-scale)
    with decimal.localcontext() as ctx:
        ctx.prec = 80
        return format(v.quantize(q), "f")


def int_schema(t: pa.DataType) -> pa.DataType:
    """The type with temporal leaves replaced by integers (so to_pylist keeps exact units)."""
    if isinstance(t, pa.BaseExtensionType):
        return int_schema(t.storage_type)
    if pa.types.is_dictionary(t):
        return int_schema(t.value_type)
    if pa.types.is_timestamp(t) or pa.types.is_time64(t) or pa.types.is_date64(t):
        return pa.int64()
    if pa.types.is_date32(t) or pa.types.is_time32(t):
        return pa.int32()
    if pa.types.is_float16(t):
        return pa.float32()
    if pa.types.is_struct(t):
        return pa.struct([pa.field(f.name, int_schema(f.type), f.nullable) for f in t])
    if pa.types.is_map(t):
        return pa.map_(int_schema(t.key_type), int_schema(t.item_type))
    if pa.types.is_large_list(t) or pa.types.is_list(t) or pa.types.is_fixed_size_list(t):
        f = t.value_field
        return pa.list_(pa.field(f.name, int_schema(f.type), f.nullable))
    if pa.types.is_large_string(t) or pa.types.is_string_view(t):
        return pa.string()
    if pa.types.is_large_binary(t) or pa.types.is_binary_view(t):
        return pa.binary()
    return t


def to_int_table(table: pa.Table) -> pa.Table:
    columns = []
    fields = []
    for name, col in zip(table.column_names, table.columns):
        t = col.type
        if isinstance(t, pa.BaseExtensionType):
            col = pa.chunked_array([c.storage for c in col.chunks], type=t.storage_type)
            t = t.storage_type
        target = int_schema(t)
        columns.append(col.cast(target))
        fields.append(pa.field(name, target))
    return pa.Table.from_arrays(columns, schema=pa.schema(fields))


def canon(t: pa.DataType, v, path: str = "", int96: frozenset = frozenset()):
    """Renders value `v` (from the int-ified table) of original arrow type `t`."""
    if v is None:
        return None
    if isinstance(t, pa.BaseExtensionType):
        return canon(t.storage_type, v, path, int96)
    if pa.types.is_dictionary(t):
        return canon(t.value_type, v, path, int96)
    if pa.types.is_boolean(t):
        return bool(v)
    if pa.types.is_unsigned_integer(t) and t.bit_width == 64:
        v = int(v)
        return v - (1 << 64) if v >= (1 << 63) else v
    if pa.types.is_integer(t):
        return int(v)
    if pa.types.is_floating(t):
        return _float(v)
    if pa.types.is_decimal(t):
        return _decimal(v, t.scale)
    if pa.types.is_date32(t) or pa.types.is_date64(t):
        return int(v) if pa.types.is_date32(t) else int(v) // 86400000
    if pa.types.is_time32(t) or pa.types.is_time64(t):
        unit = t.unit
        v = int(v)
        return {"s": v * 1_000_000, "ms": v * 1000, "us": v, "ns": v // 1000}[unit]
    if pa.types.is_timestamp(t):
        v = int(v)
        unit = t.unit
        if unit == "ns":
            # INT96 maps to Iceberg timestamptz (microseconds); TIMESTAMP(NANOS) stays in nanoseconds.
            return v // 1000 if path in int96 else v
        return {"s": v * 1_000_000, "ms": v * 1000, "us": v}[unit]
    if pa.types.is_string(t) or pa.types.is_large_string(t) or pa.types.is_string_view(t):
        return v
    if pa.types.is_binary(t) or pa.types.is_large_binary(t) or pa.types.is_fixed_size_binary(t) or pa.types.is_binary_view(t):
        return bytes(v).hex().upper()
    if pa.types.is_struct(t):
        return {f.name: canon(f.type, v.get(f.name), f"{path}.{f.name}" if path else f.name, int96) for f in t}
    if pa.types.is_map(t):
        return [[canon(t.key_type, k, path, int96), canon(t.item_type, x, path, int96)] for k, x in v]
    if pa.types.is_list(t) or pa.types.is_large_list(t) or pa.types.is_fixed_size_list(t):
        return [canon(t.value_type, x, path, int96) for x in v]
    if pa.types.is_null(t):
        return None
    raise TypeError(f"unsupported arrow type {t}")


def canonical_rows(table: pa.Table, int96: frozenset = frozenset()):
    ints = to_int_table(table)
    types = {f.name: f.type for f in table.schema}
    rows = []
    for row in ints.to_pylist():
        rows.append({name: canon(types[name], row[name], name, int96) for name in table.column_names})
    return rows
