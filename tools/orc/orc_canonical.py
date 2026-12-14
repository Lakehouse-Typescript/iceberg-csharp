"""Canonical text form of ORC rows as read by pyarrow, following Iceberg value semantics.

The C# tests (tests/Iceberg.Orc.Tests/Canonical.cs) produce the same text from Iceberg records, so
the two readers can be compared line by line (or by SHA-256 for large files).

Value forms:
    null                 null
    boolean              true / false
    int/long/date/time   decimal integer (date = days, time = micros)
    timestamp            micros since epoch (floor of ORC nanos), or nanos when iceberg.timestamp-unit=NANOS
    float / double       f:<8 hex bits> / d:<16 hex bits> (big-endian), NaN -> f:NaN / d:NaN
    string               s:<hex of UTF-8>
    binary/fixed/geo     b:<hex>
    uuid                 u:<canonical lowercase uuid>
    decimal              n:<unscaled>/<scale>
    variant              v:<metadata hex>:<value hex>
    struct               (a,b,...)    list [a,b,...]    map {k=v,...}
"""

from __future__ import annotations

import hashlib
import struct
import uuid

import pyarrow as pa
import pyarrow.compute as pc


def _attr(field: pa.Field, key: str) -> str | None:
    meta = field.metadata or {}
    value = meta.get(key.encode())
    return value.decode() if value is not None else None


def has_union(t: pa.DataType) -> bool:
    if pa.types.is_union(t):
        return True
    if pa.types.is_struct(t):
        return any(has_union(t.field(i).type) for i in range(t.num_fields))
    if pa.types.is_map(t):
        return has_union(t.key_type) or has_union(t.item_type)
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        return has_union(t.value_type)
    return False


def canon_array(arr: pa.Array, field: pa.Field) -> list[str]:
    t = arr.type
    nulls = arr.is_null().to_pylist() if arr.null_count else [False] * len(arr)

    def wrap(values: list[str]) -> list[str]:
        return ["null" if n else v for n, v in zip(nulls, values)]

    if pa.types.is_struct(t):
        if (_attr(field, "iceberg.struct-type") or "").upper() == "VARIANT":
            names = [t.field(i).name for i in range(t.num_fields)]
            meta = arr.field(names.index("metadata")).to_pylist()
            val = arr.field(names.index("value")).to_pylist()
            return wrap([f"v:{m.hex()}:{v.hex()}" if m is not None else "null" for m, v in zip(meta, val)])
        children = [canon_array(arr.field(i), t.field(i)) for i in range(t.num_fields)]
        return wrap(["(" + ",".join(c[i] for c in children) + ")" for i in range(len(arr))])

    if pa.types.is_map(t):
        offsets = arr.offsets.to_pylist()
        keys = canon_array(arr.keys, t.key_field)
        items = canon_array(arr.items, t.item_field)
        return wrap(["{" + ",".join(f"{keys[j]}={items[j]}" for j in range(offsets[i], offsets[i + 1])) + "}"
                     for i in range(len(arr))])

    if pa.types.is_list(t) or pa.types.is_large_list(t):
        offsets = arr.offsets.to_pylist()
        values = canon_array(arr.values, t.value_field)
        return wrap(["[" + ",".join(values[offsets[i]:offsets[i + 1]]) + "]" for i in range(len(arr))])

    if pa.types.is_timestamp(t):
        nanos = (_attr(field, "iceberg.timestamp-unit") or "MICROS").upper() == "NANOS"
        raw = pc.cast(arr, pa.int64()).to_pylist()
        factor = {"s": 10**9, "ms": 10**6, "us": 10**3, "ns": 1}[t.unit]
        return wrap(["null" if v is None else str(v * factor if nanos else (v * factor) // 1000) for v in raw])

    if pa.types.is_date32(t):
        return wrap(["null" if v is None else str(v) for v in pc.cast(arr, pa.int32()).to_pylist()])

    if pa.types.is_decimal(t):
        out = []
        for v in arr.to_pylist():
            if v is None:
                out.append("null")
                continue
            sign, digits, exponent = v.as_tuple()
            unscaled = int("".join(map(str, digits)) or "0") * (10 ** (exponent + t.scale))
            out.append(f"n:{-unscaled if sign else unscaled}/{t.scale}")
        return wrap(out)

    values = arr.to_pylist()
    if pa.types.is_boolean(t):
        return ["null" if v is None else ("true" if v else "false") for v in values]
    if pa.types.is_integer(t):
        return ["null" if v is None else str(v) for v in values]
    if pa.types.is_float32(t):
        return ["null" if v is None else ("f:NaN" if v != v else "f:" + struct.pack(">f", v).hex()) for v in values]
    if pa.types.is_float64(t):
        return ["null" if v is None else ("d:NaN" if v != v else "d:" + struct.pack(">d", v).hex()) for v in values]
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return ["null" if v is None else "s:" + v.encode("utf-8").hex() for v in values]
    if pa.types.is_binary(t) or pa.types.is_large_binary(t) or pa.types.is_fixed_size_binary(t):
        if (_attr(field, "iceberg.binary-type") or "").upper() == "UUID":
            return ["null" if v is None else "u:" + str(uuid.UUID(bytes=v)) for v in values]
        return ["null" if v is None else "b:" + v.hex() for v in values]
    raise TypeError(f"unsupported arrow type {t}")


def canon_table(table: pa.Table) -> tuple[list[str], list[str]]:
    """Canonical row lines and the names of top-level columns skipped because they contain unions."""
    columns = []
    skipped = []
    for i, field in enumerate(table.schema):
        if has_union(field.type):
            skipped.append(field.name)
            continue
        columns.append(canon_array(table.column(i).combine_chunks(), field))
    lines = ["(" + ",".join(c[r] for c in columns) + ")" for r in range(table.num_rows)]
    return lines, skipped


def digest(lines: list[str]) -> str:
    h = hashlib.sha256()
    for line in lines:
        h.update(line.encode())
        h.update(b"\n")
    return h.hexdigest()
