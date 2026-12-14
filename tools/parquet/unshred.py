"""Reassembles shredded Parquet variants read by pyarrow (an independent implementation of VariantShredding.md).

pyarrow exposes a variant column as a struct {metadata, value, typed_value}; this module rebuilds the variant
value bytes from it so the C# tests can check that files written by Iceberg.Parquet round-trip exactly.
"""

from __future__ import annotations

import decimal
import struct

import pyarrow as pa

# Variant primitive type ids (VariantEncoding.md).
BOOL_TRUE, BOOL_FALSE, INT8, INT16, INT32, INT64, DOUBLE = 1, 2, 3, 4, 5, 6, 7
DECIMAL4, DECIMAL8, DECIMAL16, DATE, TS_TZ, TS_NTZ, FLOAT, BINARY, STRING, TIME, TS_TZ_NS, TS_NTZ_NS, UUID = range(8, 21)


def _min_bytes(n: int) -> int:
    return 1 if n <= 0xFF else 2 if n <= 0xFFFF else 3 if n <= 0xFFFFFF else 4


def metadata_keys(meta: bytes) -> list[str]:
    header = meta[0]
    size = ((header >> 6) & 3) + 1
    count = int.from_bytes(meta[1:1 + size], "little")
    offsets = [int.from_bytes(meta[1 + size * (i + 1):1 + size * (i + 2)], "little") for i in range(count + 1)]
    start = 1 + size * (count + 2)
    return [meta[start + offsets[i]:start + offsets[i + 1]].decode() for i in range(count)]


def _prim(type_id: int, payload: bytes = b"") -> bytes:
    return bytes([type_id << 2]) + payload


def encode_primitive(t: pa.DataType, v) -> bytes:
    if isinstance(t, pa.BaseExtensionType):
        t = t.storage_type
    if pa.types.is_boolean(t):
        return _prim(BOOL_TRUE if v else BOOL_FALSE)
    if pa.types.is_int8(t):
        return _prim(INT8, struct.pack("<b", v))
    if pa.types.is_int16(t):
        return _prim(INT16, struct.pack("<h", v))
    if pa.types.is_int32(t):
        return _prim(INT32, struct.pack("<i", v))
    if pa.types.is_int64(t):
        return _prim(INT64, struct.pack("<q", v))
    if pa.types.is_float32(t):
        return _prim(FLOAT, struct.pack("<f", v))
    if pa.types.is_float64(t):
        return _prim(DOUBLE, struct.pack("<d", v))
    if pa.types.is_date32(t):
        return _prim(DATE, struct.pack("<i", v))
    if pa.types.is_time64(t):
        return _prim(TIME, struct.pack("<q", v))
    if pa.types.is_timestamp(t):
        nanos = t.unit == "ns"
        utc = t.tz is not None
        type_id = (TS_TZ_NS if utc else TS_NTZ_NS) if nanos else (TS_TZ if utc else TS_NTZ)
        return _prim(type_id, struct.pack("<q", v))
    if pa.types.is_decimal(t):
        unscaled = int(decimal.Decimal(v).scaleb(t.scale))
        type_id, width = (DECIMAL4, 4) if t.precision <= 9 else (DECIMAL8, 8) if t.precision <= 18 else (DECIMAL16, 16)
        return _prim(type_id, bytes([t.scale]) + unscaled.to_bytes(width, "little", signed=True))
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        data = v.encode()
        return bytes([(len(data) << 2) | 1]) + data if len(data) <= 63 else _prim(STRING, struct.pack("<i", len(data)) + data)
    if pa.types.is_fixed_size_binary(t) and t.byte_width == 16:
        return _prim(UUID, bytes(v))
    if pa.types.is_binary(t) or pa.types.is_large_binary(t):
        return _prim(BINARY, struct.pack("<i", len(v)) + bytes(v))
    raise TypeError(f"cannot unshred {t}")


def encode_object(fields: list[tuple[int, bytes]]) -> bytes:
    data = b"".join(v for _, v in fields)
    id_size = _min_bytes(max((i for i, _ in fields), default=0))
    offset_size = _min_bytes(len(data))
    large = len(fields) > 255
    out = bytearray([2 | ((((1 if large else 0) << 4) | ((id_size - 1) << 2) | (offset_size - 1)) << 2)])
    out += len(fields).to_bytes(4 if large else 1, "little")
    for i, _ in fields:
        out += i.to_bytes(id_size, "little")
    offset = 0
    for _, v in fields:
        out += offset.to_bytes(offset_size, "little")
        offset += len(v)
    out += offset.to_bytes(offset_size, "little")
    return bytes(out + data)


def encode_array(elements: list[bytes]) -> bytes:
    data = b"".join(elements)
    offset_size = _min_bytes(len(data))
    large = len(elements) > 255
    out = bytearray([3 | ((((1 if large else 0) << 2) | (offset_size - 1)) << 2)])
    out += len(elements).to_bytes(4 if large else 1, "little")
    offset = 0
    for e in elements:
        out += offset.to_bytes(offset_size, "little")
        offset += len(e)
    out += offset.to_bytes(offset_size, "little")
    return bytes(out + data)


def object_fields(value: bytes, keys: list[str]) -> dict[str, bytes]:
    """Fields of an encoded object (values sliced between sorted offsets)."""
    header = value[0]
    if header & 3 != 2:
        raise ValueError("residual value is not an object")
    vh = header >> 2
    large = (vh >> 4) & 1
    id_size = ((vh >> 2) & 3) + 1
    offset_size = (vh & 3) + 1
    count_size = 4 if large else 1
    count = int.from_bytes(value[1:1 + count_size], "little")
    pos = 1 + count_size
    ids = [int.from_bytes(value[pos + i * id_size:pos + (i + 1) * id_size], "little") for i in range(count)]
    pos += count * id_size
    offsets = [int.from_bytes(value[pos + i * offset_size:pos + (i + 1) * offset_size], "little") for i in range(count + 1)]
    data = pos + (count + 1) * offset_size
    ends = sorted(set(offsets))
    result = {}
    for i in range(count):
        start = offsets[i]
        end = min(o for o in ends if o > start) if any(o > start for o in ends) else offsets[count]
        result[keys[ids[i]]] = value[data + start:data + end]
    return result


def unshred(keys: list[str], value, typed, typed_type: pa.DataType | None):
    """The encoded variant value, or None when missing (both value and typed_value null)."""
    if typed is None or typed_type is None:
        return value
    if pa.types.is_struct(typed_type):
        fields = {}
        for f in typed_type:
            group = typed[f.name]
            if group is None:
                continue
            sub = f.type.field("typed_value").type if f.type.get_field_index("typed_value") >= 0 else None
            v = unshred(keys, group.get("value"), group.get("typed_value"), sub)
            if v is not None:
                fields[f.name] = v
        if value is not None:
            for name, v in object_fields(value, keys).items():
                if name not in {f.name for f in typed_type}:
                    fields[name] = v
        ordered = sorted(fields.items(), key=lambda kv: kv[0].encode())
        return encode_object([(keys.index(name), v) for name, v in ordered])
    if pa.types.is_list(typed_type) or pa.types.is_large_list(typed_type):
        element_type = typed_type.value_type
        sub = element_type.field("typed_value").type if element_type.get_field_index("typed_value") >= 0 else None
        return encode_array([unshred(keys, e.get("value"), e.get("typed_value"), sub) or b"\x00" for e in typed])
    if value is not None:
        raise ValueError("conflicting value and typed_value")
    return encode_primitive(typed_type, typed)


def variant_columns(table: pa.Table, ints: list[dict]) -> dict:
    """{column: [[metadata hex, value hex] | None per row]} for top-level variant-shaped struct columns."""
    result = {}
    for field in table.schema:
        t = field.type
        if isinstance(t, pa.BaseExtensionType):
            t = t.storage_type
        if not pa.types.is_struct(t) or t.get_field_index("metadata") < 0 or t.get_field_index("value") < 0:
            continue
        typed_type = t.field("typed_value").type if t.get_field_index("typed_value") >= 0 else None
        column = []
        for row in ints:
            v = row[field.name]
            if v is None:
                column.append(None)
                continue
            keys = metadata_keys(v["metadata"])
            value = unshred(keys, v.get("value"), v.get("typed_value"), typed_type) or b"\x00"
            column.append([bytes(v["metadata"]).hex().upper(), value.hex().upper()])
        result[field.name] = column
    return result
