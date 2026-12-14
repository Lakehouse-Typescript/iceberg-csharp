"""Writes pyarrow's reading of ORC files as canonical expected outputs for the C# ORC tests.

Usage (run with TZ=UTC so files without a writer time zone decode deterministically):
    TZ=UTC python -I tools/orc/generate_expected.py <dir-with-orc-files> [<suffix>] [<max-lines>]

For every <name>.orc that pyarrow can read, writes <name><suffix> (default ".expected"):
    # rows=<count>
    # sha256=<digest of all canonical lines, each followed by \\n>
    # skipped=<top-level columns containing unions, which Iceberg cannot read>
    # attr <field path>: <ORC type attributes pyarrow exposes, e.g. iceberg.id=1;iceberg.required=true>
    <canonical row lines, only for files with at most max-lines rows (default MAX_LINES)>
Files pyarrow cannot read are listed in <dir>/pyarrow-errors.txt with the error message.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.orc as po

sys.path.insert(0, str(Path(__file__).resolve().parent))
from orc_canonical import canon_table, digest  # noqa: E402

MAX_LINES = 300

# Columns where pyarrow (Apache ORC C++) and the ORC reference implementation (Java), which Iceberg
# follows, legitimately disagree; they are excluded from the comparison and tested separately.
#   orc-file-11-format decimal1: a Hive 0.11 decimal without precision/scale. Java reads it as
#   decimal(38,10); C++ forces scale 6 and truncates.
DIVERGENT = {"apache-orc-file-11-format.orc": ["decimal1"]}


def attributes(field: pa.Field, path: str, out: list[str]) -> None:
    meta = field.metadata or {}
    if meta:
        pairs = ";".join(f"{k.decode()}={v.decode()}" for k, v in sorted(meta.items()))
        out.append(f"# attr {path}: {pairs}")
    t = field.type
    if pa.types.is_struct(t):
        for i in range(t.num_fields):
            attributes(t.field(i), f"{path}.{t.field(i).name}", out)
    elif pa.types.is_map(t):
        attributes(t.key_field, f"{path}.key", out)
        attributes(t.item_field, f"{path}.value", out)
    elif pa.types.is_list(t):
        attributes(t.value_field, f"{path}.element", out)


def main() -> None:
    directory = Path(sys.argv[1])
    suffix = sys.argv[2] if len(sys.argv) > 2 else ".expected"
    max_lines = int(sys.argv[3]) if len(sys.argv) > 3 else MAX_LINES
    errors = []
    for path in sorted(directory.glob("*.orc")):
        try:
            orc = po.ORCFile(str(path))
            table = orc.read()
            if table.num_columns == 0 and orc.nrows > table.num_rows:
                # pyarrow drops the rows of column-less files; ORC still records them.
                table = pa.table({"_": pa.nulls(orc.nrows)}).drop_columns(["_"])
        except Exception as e:  # noqa: BLE001 - record any pyarrow failure
            errors.append(f"{path.name}: {type(e).__name__}: {e}")
            continue
        divergent = DIVERGENT.get(path.name, [])
        lines, skipped = canon_table(table.drop_columns(divergent))
        skipped += divergent
        header = [f"# rows={table.num_rows}", f"# sha256={digest(lines)}"]
        if skipped:
            header.append(f"# skipped={','.join(skipped)}")
        for field in table.schema:
            attributes(field, field.name, header)
        body = lines if len(lines) <= max_lines else []
        path.with_name(path.stem + suffix).write_text("\n".join(header + body) + "\n", encoding="utf-8")
        print(f"{path.name}: {table.num_rows} rows{' (skipped ' + ','.join(skipped) + ')' if skipped else ''}")
    (directory / "pyarrow-errors.txt").write_text("".join(e + "\n" for e in errors), encoding="utf-8")
    for e in errors:
        print("pyarrow cannot read", e)


if __name__ == "__main__":
    main()
