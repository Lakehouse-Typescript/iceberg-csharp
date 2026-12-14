"""Reads Parquet files written by Iceberg.Parquet (C#) with pyarrow and records what pyarrow sees.

Usage:
    python -I tools/parquet/verify_csharp_written.py tests/Iceberg.Parquet.Tests/Fixtures/csharp

For every <name>.parquet in the directory this writes <name>.pyarrow.json with:
  field_ids:      {dotted arrow path: PARQUET:field_id} for every field that has one
  logical_types:  {parquet column path: logical type}
  statistics:     {parquet column path: {null_count, min, max}} for row group 0 (as pyarrow decodes them)
  row_groups:     number of row groups
  rows:           canonical rows (see canonical.py); variants appear as {"metadata": hex, "value": hex}
  variants:       top-level variant columns reassembled by unshred.py: [metadata hex, value hex] per row

The C# test RoundTripInteropTests compares these with the rows it wrote. Run it after regenerating the
C# files (ICEBERG_PARQUET_REGENERATE=1 dotnet test ...).
"""

from __future__ import annotations

import json
import math
import os
import sys
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402
import pyarrow.parquet.encryption as pe  # noqa: E402

from canonical import canonical_rows, to_int_table  # noqa: E402
from unshred import variant_columns  # noqa: E402


def collect_ids(field: pa.Field, prefix: str, out: dict) -> None:
    path = f"{prefix}.{field.name}" if prefix else field.name
    md = field.metadata or {}
    if b"PARQUET:field_id" in md:
        out[path] = int(md[b"PARQUET:field_id"])
    t = field.type
    if isinstance(t, pa.BaseExtensionType):
        t = t.storage_type
    if pa.types.is_struct(t):
        for child in t:
            collect_ids(child, path, out)
    elif pa.types.is_list(t) or pa.types.is_large_list(t):
        collect_ids(t.value_field, path, out)
    elif pa.types.is_map(t):
        collect_ids(t.key_field, path, out)
        collect_ids(t.item_field, path, out)


def stat_value(v):
    if isinstance(v, bytes):
        return v.hex().upper()
    if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
        return str(v)
    if hasattr(v, "isoformat"):
        return v.isoformat()
    return v if isinstance(v, (int, float, str, bool)) or v is None else str(v)


def decryption_for(path: Path):
    """Decryption properties from the <file>.keys.json sidecar written by the C# test (None if plaintext)."""
    sidecar = path.with_name(path.name + ".keys.json")
    if not sidecar.exists():
        return None
    keys = json.loads(sidecar.read_text())
    if keys["mode"] == "explicit":
        aad = keys.get("aad_prefix")
        return pe.create_decryption_properties(keys["footer_key"].encode(), aad_prefix=aad.encode() if aad else None)
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from gen_feature_fixtures import kms  # noqa: E402
    factory, config = kms()
    return factory.file_decryption_properties(config, pe.DecryptionConfiguration())


def main(directory: Path) -> None:
    for f in sorted([*directory.glob("*.parquet"), *directory.glob("*.parquet.encrypted")]):
        decryption = decryption_for(f)
        pf = pq.ParquetFile(f, decryption_properties=decryption)
        if pf.metadata.num_row_groups and pf.metadata.row_group(0).column(0).compression == "LZO":
            continue  # pyarrow has no LZO codec: lzo_hadoop.py verifies these with liblzo2.
        table = pf.read()
        ids: dict = {}
        for field in table.schema:
            collect_ids(field, "", ids)
        schema = pf.schema
        logical = {schema.column(i).path: str(schema.column(i).logical_type) for i in range(len(schema))}
        stats = {}
        if pf.metadata.num_row_groups:
            rg = pf.metadata.row_group(0)
            for i in range(rg.num_columns):
                c = rg.column(i)
                s = c.statistics
                if s is None:
                    continue
                entry = {"null_count": s.null_count if s.has_null_count else None}
                if s.has_min_max:
                    try:
                        entry["min"] = stat_value(s.min)
                        entry["max"] = stat_value(s.max)
                    except ValueError:
                        # e.g. nanosecond timestamps outside datetime's range: use the physical values.
                        entry["min"] = stat_value(s.min_raw)
                        entry["max"] = stat_value(s.max_raw)
                stats[c.path_in_schema] = entry
        page_index = {}
        bloom = {}
        if pf.metadata.num_row_groups:
            rg = pf.metadata.row_group(0)
            for i in range(rg.num_columns):
                c = rg.column(i)
                page_index[c.path_in_schema] = [c.has_column_index, c.has_offset_index]
                if c.bloom_filter_offset:
                    bloom[c.path_in_schema] = [c.bloom_filter_offset, c.bloom_filter_length]
        result = {
            "created_by": pf.metadata.created_by,
            "page_index": page_index,
            "bloom_filters": bloom,
            "row_groups": pf.metadata.num_row_groups,
            "field_ids": ids,
            "logical_types": logical,
            "statistics": stats,
            "rows": canonical_rows(table),
            # Variants reassembled from pyarrow's view of value/typed_value (shredded or not).
            "variants": variant_columns(table, to_int_table(table).to_pylist()),
        }
        target = f.with_name(f.name + ".pyarrow.json") if f.name.endswith(".encrypted") else directory / (f.stem + ".pyarrow.json")
        target.write_text(json.dumps(result, indent=None, separators=(",", ":")) + "\n")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
