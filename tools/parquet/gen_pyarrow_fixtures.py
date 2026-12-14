"""Writes Parquet files with pyarrow (field ids, many encodings/codecs/page versions) plus expected rows.

Usage:
    python -I tools/parquet/gen_pyarrow_fixtures.py tests/Iceberg.Parquet.Tests/Fixtures

Each pyarrow/<name>.parquet has <name>.expected.json = {"schema": <Iceberg schema JSON>,
"name_mapping": <optional>, "rows": [...canonical rows...]}; the C# tests read the file with that
schema (and mapping) and compare the rows.
"""

from __future__ import annotations

import datetime as dt
import decimal
import json
import os
import shutil
import sys
import uuid
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import numpy as np  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from canonical import canonical_rows  # noqa: E402

N = 1000


def fid(name, type_, field_id, nullable=True):
    return pa.field(name, type_, nullable, metadata={"PARQUET:field_id": str(field_id)} if field_id else None)


def ice(fid_, name, type_, required=False):
    return {"id": fid_, "name": name, "type": type_, "required": required}


def schema_json(fields):
    return {"type": "struct", "schema-id": 0, "fields": fields}


# ---------------------------------------------------------------- nested data, dictionary, v1 pages

def nested_table(with_ids=True):
    i = (lambda n: n) if with_ids else (lambda n: None)
    point = pa.struct([fid("x", pa.int32(), i(4), False), fid("y", pa.string(), i(5))])
    item = pa.struct([fid("a", pa.int64(), i(9)), fid("tags", pa.list_(fid("element", pa.string(), i(11), False)), i(10))])
    arrow_schema = pa.schema([
        fid("id", pa.int64(), i(1), False),
        fid("name", pa.string(), i(2)),
        fid("pt", point, i(3)),
        fid("nums", pa.list_(fid("element", pa.int32(), i(7))), i(6)),
        fid("items", pa.list_(fid("element", item, i(8), False)), i(12)),
        fid("attrs", pa.map_(fid("key", pa.string(), i(14), False), fid("value", pa.float64(), i(15))), i(13)),
        fid("lol", pa.list_(fid("element", pa.list_(fid("element", pa.int16(), i(18))), i(17))), i(16)),
    ])
    rng = np.random.default_rng(7)
    rows = []
    for n in range(N):
        def maybe(v, k):
            return None if (n + k) % 9 == 0 else v
        rows.append({
            "id": n,
            "name": maybe(f"name-{n % 37}", 1),
            "pt": maybe({"x": n, "y": maybe(f"y{n}", 3)}, 2),
            "nums": maybe([None if k == 2 else int(rng.integers(-1000, 1000)) for k in range(n % 6)], 4),
            "items": maybe([{"a": maybe(n * k, k), "tags": maybe([f"t{t}" for t in range(k)], 5)} for k in range(n % 3)], 6),
            "attrs": maybe([(f"k{k}", None if k == 1 else k * 0.5) for k in range(n % 4)], 7),
            "lol": maybe([None if k == 1 else [None if j == 0 else j for j in range(k)] for k in range(n % 4)], 8),
        })
    table = pa.Table.from_pylist(rows, schema=arrow_schema)
    iceberg = schema_json([
        ice(1, "id", "long", True),
        ice(2, "name", "string"),
        ice(3, "pt", {"type": "struct", "fields": [ice(4, "x", "int", True), ice(5, "y", "string")]}),
        ice(6, "nums", {"type": "list", "element-id": 7, "element": "int", "element-required": False}),
        ice(12, "items", {"type": "list", "element-id": 8, "element-required": True, "element": {"type": "struct", "fields": [
            ice(9, "a", "long"),
            ice(10, "tags", {"type": "list", "element-id": 11, "element": "string", "element-required": True})]}}),
        ice(13, "attrs", {"type": "map", "key-id": 14, "key": "string", "value-id": 15, "value": "double", "value-required": False}),
        ice(16, "lol", {"type": "list", "element-id": 17, "element-required": False,
                        "element": {"type": "list", "element-id": 18, "element": "int", "element-required": False}}),
    ])
    return table, iceberg


NAME_MAPPING = [
    {"field-id": 1, "names": ["id"]},
    {"field-id": 2, "names": ["name"]},
    {"field-id": 3, "names": ["pt"], "fields": [{"field-id": 4, "names": ["x"]}, {"field-id": 5, "names": ["y"]}]},
    {"field-id": 6, "names": ["nums"], "fields": [{"field-id": 7, "names": ["element"]}]},
    {"field-id": 12, "names": ["items"], "fields": [{"field-id": 8, "names": ["element"], "fields": [
        {"field-id": 9, "names": ["a"]},
        {"field-id": 10, "names": ["tags"], "fields": [{"field-id": 11, "names": ["element"]}]}]}]},
    {"field-id": 13, "names": ["attrs"], "fields": [{"field-id": 14, "names": ["key"]}, {"field-id": 15, "names": ["value"]}]},
    {"field-id": 16, "names": ["lol"], "fields": [{"field-id": 17, "names": ["element"], "fields": [{"field-id": 18, "names": ["element"]}]}]},
]


# ---------------------------------------------------------------- flat data for encodings

def flat_table():
    rng = np.random.default_rng(11)
    ints = rng.integers(-2**31, 2**31 - 1, N, dtype=np.int64)
    arrow_schema = pa.schema([
        fid("i32", pa.int32(), 1),
        fid("i64", pa.int64(), 2),
        fid("f32", pa.float32(), 3),
        fid("f64", pa.float64(), 4),
        fid("s", pa.string(), 5),
        fid("bin", pa.binary(), 6),
        fid("fx", pa.binary(4), 7),
        fid("flag", pa.bool_(), 8),
        fid("sorted", pa.int64(), 9),
    ])
    rows = []
    for n in range(N):
        null = n % 13 == 5
        rows.append({
            "i32": None if null else int(ints[n] // 3) if n % 5 else (-2**31 if n % 2 else 2**31 - 1),
            "i64": None if null else int(ints[n]) * 1_000_003,
            "f32": None if null else float(np.float32(rng.normal())),
            "f64": None if null else (float("nan") if n % 97 == 0 else float(rng.normal()) * 1e6),
            "s": None if null else f"prefix-shared-{n // 7:05d}-{n % 3}",
            "bin": None if null else bytes(range(n % 17)),
            "fx": None if null else n.to_bytes(4, "big"),
            "flag": None if null else (n % 3 == 0),
            "sorted": n * 10,
        })
    table = pa.Table.from_pylist(rows, schema=arrow_schema)
    iceberg = schema_json([
        ice(1, "i32", "int"), ice(2, "i64", "long"), ice(3, "f32", "float"), ice(4, "f64", "double"),
        ice(5, "s", "string"), ice(6, "bin", "binary"), ice(7, "fx", "fixed[4]"), ice(8, "flag", "boolean"),
        ice(9, "sorted", "long"),
    ])
    return table, iceberg


# ---------------------------------------------------------------- logical types outside Iceberg's native set

def types_table():
    base = dt.datetime(2024, 3, 1, 12, 30, 15, 123456)
    arrow_schema = pa.schema([
        fid("ts_ms", pa.timestamp("ms"), 1),
        fid("ts_us_tz", pa.timestamp("us", tz="UTC"), 2),
        fid("ts_ns", pa.timestamp("ns"), 3),
        fid("ts_ns_tz", pa.timestamp("ns", tz="UTC"), 4),
        fid("t_ms", pa.time32("ms"), 5),
        fid("t_us", pa.time64("us"), 6),
        fid("t_ns", pa.time64("ns"), 7),
        fid("d", pa.date32(), 8),
        fid("dec_small", pa.decimal128(5, 2), 9),
        fid("dec_mid", pa.decimal128(15, 4), 10),
        fid("dec_big", pa.decimal128(30, 8), 11),
        fid("u", pa.uuid(), 12),
        fid("half", pa.float16(), 13),
        fid("i8", pa.int8(), 14),
        fid("u16", pa.uint16(), 15),
        fid("u32", pa.uint32(), 16),
        fid("ls", pa.large_string(), 17),
        fid("lb", pa.large_binary(), 18),
        fid("dict", pa.dictionary(pa.int8(), pa.string()), 19),
    ])
    rows = []
    for n in range(200):
        null = n % 11 == 3
        sign = -1 if n % 2 else 1
        when = base + dt.timedelta(days=sign * n * 37, microseconds=n * 1001)
        rows.append({
            "ts_ms": None if null else when.replace(microsecond=(when.microsecond // 1000) * 1000),
            "ts_us_tz": None if null else when.replace(tzinfo=dt.timezone.utc),
            "ts_ns": None if null else pa.scalar(int(when.timestamp() * 1e6) * 1000 + n, pa.int64()).as_py(),
            "ts_ns_tz": None if null else sign * (1_700_000_000_000_000_000 + n * 999),
            "t_ms": None if null else (n * 1_234_567) % 86_400_000,
            "t_us": None if null else (n * 1_234_567_891) % 86_400_000_000,
            "t_ns": None if null else (n * 1_234_567_891_011) % 86_400_000_000_000,
            "d": None if null else dt.date(2000, 1, 1) + dt.timedelta(days=sign * n * 101),
            "dec_small": None if null else decimal.Decimal(sign * (n * 37 % 99999)).scaleb(-2),
            "dec_mid": None if null else decimal.Decimal(sign * (n * 12345678901 % 999999999999999)).scaleb(-4),
            "dec_big": None if null else decimal.Decimal(sign * (n * 10**20 + 123456789)).scaleb(-8),
            "u": None if null else uuid.UUID(int=(n * 0x1234567890ABCDEF1234567) % (1 << 128)).bytes,
            "half": None if null else [0.5, -2.0, 65504.0, float("nan"), 1e-4][n % 5],
            "i8": None if null else (n % 256) - 128,
            "u16": None if null else n * 300,
            "u32": None if null else 4_000_000_000 + n,
            "ls": None if null else "large-" + "x" * (n % 50),
            "lb": None if null else bytes([n % 256]) * (n % 10),
            "dict": None if null else ["red", "green", "blue"][n % 3],
        })
    # ts_ns holds int nanoseconds: build those columns from integers.
    cols = {f.name: [r[f.name] for r in rows] for f in arrow_schema}
    arrays = []
    for f in arrow_schema:
        if f.name in ("ts_ns", "ts_ns_tz"):
            arrays.append(pa.array(cols[f.name], pa.int64()).cast(f.type))
        elif f.name == "t_ns":
            arrays.append(pa.array(cols[f.name], pa.int64()).cast(f.type))
        elif f.name == "t_ms":
            arrays.append(pa.array(cols[f.name], pa.int32()).cast(f.type))
        elif f.name == "t_us":
            arrays.append(pa.array(cols[f.name], pa.int64()).cast(f.type))
        elif f.name == "u":
            arrays.append(pa.ExtensionArray.from_storage(pa.uuid(), pa.array(cols[f.name], pa.binary(16))))
        elif f.name == "half":
            arrays.append(pa.array([None if v is None else np.float16(v) for v in cols[f.name]], pa.float16()))
        else:
            arrays.append(pa.array(cols[f.name], f.type))
    table = pa.Table.from_arrays(arrays, schema=arrow_schema)
    iceberg = schema_json([
        ice(1, "ts_ms", "timestamp"), ice(2, "ts_us_tz", "timestamptz"), ice(3, "ts_ns", "timestamp_ns"),
        ice(4, "ts_ns_tz", "timestamptz_ns"), ice(5, "t_ms", "time"), ice(6, "t_us", "time"), ice(7, "t_ns", "time"),
        ice(8, "d", "date"), ice(9, "dec_small", "decimal(5, 2)"), ice(10, "dec_mid", "decimal(15, 4)"),
        ice(11, "dec_big", "decimal(30, 8)"), ice(12, "u", "uuid"), ice(13, "half", "float"), ice(14, "i8", "int"),
        ice(15, "u16", "int"), ice(16, "u32", "long"), ice(17, "ls", "string"), ice(18, "lb", "binary"), ice(19, "dict", "string"),
    ])
    return table, iceberg


MANIFEST = []


def write(out: Path, name: str, table: pa.Table, iceberg: dict, dataset: str, mapping=None, **kwargs):
    """Writes <name>.parquet; rows are shared per dataset in <dataset>.expected.json."""
    pq.write_table(table, out / f"{name}.parquet", **kwargs)
    expected_path = out / f"{dataset}.expected.json"
    if not expected_path.exists():
        expected_path.write_text(json.dumps({"schema": iceberg, "rows": canonical_rows(table)}, separators=(",", ":")) + "\n")
    entry = {"file": f"{name}.parquet", "expected": expected_path.name}
    if mapping is not None:
        entry["name_mapping"] = mapping
    MANIFEST.append(entry)


def main(fixtures: Path) -> None:
    out = fixtures / "pyarrow"
    if out.exists():
        shutil.rmtree(out)
    out.mkdir(parents=True)

    nested, nested_schema = nested_table()
    write(out, "nested_v1_dict_snappy", nested, nested_schema, "nested", compression="snappy", data_page_version="1.0",
          row_group_size=300, data_page_size=2048)
    write(out, "nested_v2_zstd", nested, nested_schema, "nested", compression="zstd", data_page_version="2.0",
          use_dictionary=False, row_group_size=400, data_page_size=1024)
    write(out, "nested_v2_dict_gzip", nested, nested_schema, "nested", compression="gzip", data_page_version="2.0",
          row_group_size=1000)
    no_ids, _ = nested_table(with_ids=False)
    write(out, "nested_no_ids", no_ids, nested_schema, "nested", mapping=NAME_MAPPING, compression="none")

    flat, flat_schema = flat_table()
    for codec in ("none", "snappy", "gzip", "brotli", "lz4", "zstd"):
        write(out, f"flat_{codec}", flat, flat_schema, "flat", compression=codec, row_group_size=400)
    write(out, "flat_delta", flat, flat_schema, "flat", use_dictionary=False, data_page_version="2.0", compression="snappy",
          column_encoding={"i32": "DELTA_BINARY_PACKED", "i64": "DELTA_BINARY_PACKED", "s": "DELTA_BYTE_ARRAY",
                           "bin": "DELTA_LENGTH_BYTE_ARRAY", "fx": "DELTA_BYTE_ARRAY", "sorted": "DELTA_BINARY_PACKED",
                           "f32": "BYTE_STREAM_SPLIT", "f64": "BYTE_STREAM_SPLIT", "flag": "RLE"},
          data_page_size=512)
    write(out, "flat_bss_v1", flat, flat_schema, "flat", use_dictionary=False, data_page_version="1.0", compression="lz4",
          column_encoding={"i32": "BYTE_STREAM_SPLIT", "i64": "BYTE_STREAM_SPLIT", "fx": "BYTE_STREAM_SPLIT",
                           "f32": "BYTE_STREAM_SPLIT", "f64": "BYTE_STREAM_SPLIT", "s": "DELTA_LENGTH_BYTE_ARRAY",
                           "bin": "PLAIN", "flag": "PLAIN", "sorted": "DELTA_BINARY_PACKED"})

    types, types_schema = types_table()
    write(out, "logical_types", types, types_schema, "logical_types", compression="zstd", store_decimal_as_integer=True)
    write(out, "logical_types_flba_decimals", types, types_schema, "logical_types", compression="snappy", data_page_version="2.0")
    (out / "manifest.json").write_text(json.dumps(MANIFEST, indent=1) + "\n")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
