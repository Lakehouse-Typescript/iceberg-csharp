"""Copies parquet-testing corpus files into the test fixtures with pyarrow-derived expected rows.

Usage:
    python -I tools/parquet/gen_corpus_fixtures.py <parquet-testing dir> tests/Iceberg.Parquet.Tests/Fixtures [<iceberg-go table/testdata dir>]

For every readable file in <parquet-testing>/data (and data/geospatial) this writes
corpus/<name>.parquet and corpus/<name>.expected.json ({"rows": [...]}, canonical form, see
canonical.py). Files that need an expectation pyarrow cannot produce are listed in SPECIAL.
It also copies shredded_variant/ and variant/ verbatim and bad_data/ for robustness tests (with expected rows
for the bad_data files pyarrow reads), and, when
given, iceberg-go's vendored shredded_variant/ fixtures (whose case-138 differs from parquet-testing's).
"""

from __future__ import annotations

import json
import os
import shutil
import sys
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pyarrow.parquet as pq  # noqa: E402

from canonical import canonical_rows  # noqa: E402

# Not copied: large_string_map.brotli.parquet (2 GiB of data) is copied by gen_feature_fixtures.py and has its own
# test (FeatureTests.ReadsTwoGigabyteColumnData). Encrypted files are tested from features/encryption.
SKIP = {
    "large_string_map.brotli.parquet",
}

# Files pyarrow cannot read: the C# tests check them against the values their documentation gives
# (alp_extended: in-file PLAIN reference columns; flba12_timestamp.md; README "Incorrect Map Schema").
NO_EXPECTATION = {
    "alp_extended.zstd.parquet",
    "flba12_timestamp.parquet",
    "incorrect_map_schema.parquet",
}

# The documented expected values of the DELTA_* files, compared in addition to pyarrow.
EXPECT_CSV = [
    "delta_binary_packed_expect.csv",
    "delta_byte_array_expect.csv",
    "delta_encoding_optional_column_expect.csv",
    "delta_encoding_required_column_expect.csv",
]


def fix_map_no_value(rows):
    # pyarrow reads a MAP without a value column as a list of keys; Iceberg reads a map with null values.
    for r in rows:
        r["my_map_no_v"] = [[k, None] for k in r["my_map_no_v"]]
    return rows


def fix_int96_from_spark(rows):
    # pyarrow converts INT96 through int64 nanoseconds and overflows for years 9999 and 290000;
    # these are the microsecond values documented in int96_from_spark.md.
    documented = [1704141296123456, 1704070800000000, 253402225200000000, 1735599600000000, None, 9089380393200000000]
    return [{"a": v} for v in documented]


SPECIAL = {"map_no_value.parquet": fix_map_no_value, "int96_from_spark.parquet": fix_int96_from_spark}


def int96_paths(pf: pq.ParquetFile) -> frozenset:
    schema = pf.schema
    return frozenset(schema.column(i).path for i in range(len(schema)) if schema.column(i).physical_type == "INT96")


def main(src: Path, out: Path, iceberg_go: Path | None) -> None:
    corpus = out / "corpus"
    corpus.mkdir(parents=True, exist_ok=True)
    manifest = []
    files = sorted((src / "data").glob("*.parquet")) + sorted((src / "data" / "geospatial").glob("*.parquet"))
    for f in files:
        name = f.name
        if name in SKIP:
            continue
        shutil.copyfile(f, corpus / name)
        entry = {"file": name}
        if name in NO_EXPECTATION:
            entry["expected"] = None
        else:
            pf = pq.ParquetFile(f)
            table = pf.read()
            rows = canonical_rows(table, int96_paths(pf))
            if name in SPECIAL:
                rows = SPECIAL[name](rows)
            expected = corpus / (name + ".expected.json")
            expected.write_text(json.dumps({"rows": rows}, indent=None, separators=(",", ":")) + "\n")
            entry["expected"] = expected.name
            entry["rows"] = len(rows)
        manifest.append(entry)
    (corpus / "manifest.json").write_text(json.dumps(manifest, indent=1) + "\n")
    for name in EXPECT_CSV:
        shutil.copyfile(src / "data" / name, corpus / name)

    # Encrypted files (encrypted footer, and plaintext footer with encrypted columns) must be rejected.
    for name in ("uniform_encryption.parquet.encrypted", "encrypt_columns_plaintext_footer.parquet.encrypted"):
        shutil.copyfile(src / "data" / name, corpus / name)

    for d in ("shredded_variant", "variant", "bad_data"):
        target = out / d
        if target.exists():
            shutil.rmtree(target)
        shutil.copytree(src / d, target, ignore=shutil.ignore_patterns("*.py", "*.md"))

    # bad_data files pyarrow reads (ARROW-GH-43605: RLE dictionary indices with bit width 0) get expected rows too.
    for f in sorted((out / "bad_data").glob("*.parquet")):
        try:
            pf = pq.ParquetFile(f)
            table = pf.read()
        except Exception:  # noqa: BLE001 - rejected by pyarrow, the C# test expects a rejection as well
            continue
        rows = canonical_rows(table, int96_paths(pf))
        (f.parent / (f.name + ".expected.json")).write_text(json.dumps({"rows": rows}, indent=None, separators=(",", ":")) + "\n")

    if iceberg_go is not None:
        target = out / "iceberg_go_shredded_variant"
        if target.exists():
            shutil.rmtree(target)
        shutil.copytree(iceberg_go / "shredded_variant", target, ignore=shutil.ignore_patterns("*.sh", "*.md"))


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3]) if len(sys.argv) > 3 else None)
