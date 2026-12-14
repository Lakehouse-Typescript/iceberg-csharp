"""Copies PyIceberg-written data files into the Parquet test fixtures with expected rows.

Usage:
    python -I tools/parquet/gen_pyiceberg_fixtures.py tests/Iceberg.Tests/Fixtures/pyiceberg/warehouse tests/Iceberg.Parquet.Tests/Fixtures

For each table under <warehouse>/db, every data file is copied to pyiceberg/<table>/<n>.parquet with
<n>.expected.json = {"schema": <current Iceberg schema>, "rows": [...]}. Rows are keyed by the Iceberg
field names of the current schema and matched to file columns by PARQUET:field_id (missing -> null).
"""

from __future__ import annotations

import json
import os
import shutil
import sys
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pyarrow.parquet as pq  # noqa: E402

from canonical import canon, to_int_table  # noqa: E402


def current_schema(table_dir: Path) -> dict:
    latest = sorted((table_dir / "metadata").glob("*.metadata.json"))[-1]
    meta = json.loads(latest.read_text())
    sid = meta.get("current-schema-id", 0)
    return next(s for s in meta["schemas"] if s.get("schema-id", 0) == sid)


def main(warehouse: Path, out: Path) -> None:
    target_root = out / "pyiceberg"
    if target_root.exists():
        shutil.rmtree(target_root)
    for table_dir in sorted((warehouse / "db").iterdir()):
        schema = current_schema(table_dir)
        target = target_root / table_dir.name
        target.mkdir(parents=True)
        for n, f in enumerate(sorted((table_dir / "data").rglob("*.parquet"))):
            shutil.copyfile(f, target / f"{n:03d}.parquet")
            table = pq.read_table(f)
            ids = {}
            for i, field in enumerate(table.schema):
                md = field.metadata or {}
                if b"PARQUET:field_id" in md:
                    ids[int(md[b"PARQUET:field_id"])] = i
            ints = to_int_table(table).to_pylist()
            rows = []
            for row in ints:
                out_row = {}
                for field in schema["fields"]:
                    i = ids.get(field["id"])
                    if i is None:
                        out_row[field["name"]] = None
                    else:
                        name = table.schema[i].name
                        out_row[field["name"]] = canon(table.schema[i].type, row[name], name)
                rows.append(out_row)
            expected = {"source": str(f.relative_to(warehouse)), "schema": schema, "rows": rows}
            (target / f"{n:03d}.expected.json").write_text(json.dumps(expected, indent=1) + "\n")


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
