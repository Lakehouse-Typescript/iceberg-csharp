"""Verify tables written by the C# implementation with PyIceberg.

Usage:
    ICEBERG_INTEROP_OUT=/tmp/x dotnet test tests/Iceberg.Integration.Tests --filter Export_tables_for_pyiceberg
    python -I tools/interop/verify_csharp_tables.py /tmp/x [--rows]

Checks, for each exported table: PyIceberg loads the metadata, sees the same schema and snapshots, plans the
same data files (and delete files) for every snapshot, and — with --rows, for Parquet exports — reads the
same rows.
"""

import json
import sys
from pathlib import Path

from pyiceberg.table import StaticTable


def main(root: Path, read_rows: bool) -> int:
    expected = json.loads((root / "expected.json").read_text())
    failures = []
    for name, exp in expected.items():
        try:
            table = StaticTable.from_metadata(exp["metadata"])
        except Exception as e:  # noqa: BLE001 - report and continue
            failures.append(f"{name}: cannot load metadata: {e!r}")
            continue

        def check(cond, msg):
            if not cond:
                failures.append(f"{name}: {msg}")

        md = table.metadata
        check(md.format_version == exp["format_version"], f"format version {md.format_version}")
        check(md.current_snapshot_id == exp["current_snapshot_id"], "current snapshot id")
        fields = [[f.field_id, f.name] for f in table.schema().fields]
        check(fields == exp["schema"], f"schema {fields} != {exp['schema']}")
        snaps = {s.snapshot_id: s for s in md.snapshots}
        for es in exp["snapshots"]:
            s = snaps.get(es["id"])
            check(s is not None, f"snapshot {es['id']} missing")
            if s is None:
                continue
            check(s.sequence_number == es["sequence_number"], f"snapshot {es['id']} sequence {s.sequence_number}")
            check(s.summary.operation.value == es["operation"], f"snapshot {es['id']} operation {s.summary.operation}")
            if es["first_row_id"] is not None:
                check(getattr(s, "first_row_id", None) == es["first_row_id"], f"snapshot {es['id']} first-row-id")
            tasks = list(table.scan(snapshot_id=es["id"]).plan_files())
            files = sorted(t.file.file_path for t in tasks)
            check(files == es["files"], f"snapshot {es['id']} files\n  py: {files}\n  cs: {es['files']}")
            deletes = sorted({d.file_path for t in tasks for d in t.delete_files})
            check(deletes == es["delete_files"], f"snapshot {es['id']} delete files {deletes} != {es['delete_files']}")
        if read_rows:
            try:
                rows = sorted(table.scan(selected_fields=("id",)).to_arrow().column("id").to_pylist())
                check(rows == exp["rows"], f"rows {rows} != {exp['rows']}")
            except Exception as e:  # noqa: BLE001
                failures.append(f"{name}: cannot read rows: {e!r}")
        print(f"{name}: checked {len(exp['snapshots'])} snapshots")

    for f in failures:
        print("FAIL", f)
    print("OK" if not failures else f"{len(failures)} failure(s)")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(Path(sys.argv[1]), "--rows" in sys.argv[2:]))
