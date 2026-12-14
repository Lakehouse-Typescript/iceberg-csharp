"""Optional cross-check: ORC Java (orc-tools.jar `data`) decodes C#-written files to the same values as pyarrow.

Usage:
    TZ=UTC [ORC_JAVA_OPTS="-D..."] python -I tools/orc/verify_with_orc_java.py <orc-tools.jar> <file.orc>...

Converts both readings to the canonical text of orc_canonical.py and reports differing values. Dates and
timestamps before 1583 are skipped: ORC Java prints them in the hybrid Julian/Gregorian calendar.
"""

from __future__ import annotations

import datetime as dt
import json
import os
import shlex
import struct
import subprocess
import sys
import uuid
from decimal import Context, Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.orc as po

sys.path.insert(0, str(Path(__file__).resolve().parent))
from orc_canonical import canon_array  # noqa: E402

EPOCH = dt.datetime(1970, 1, 1)


def attr(field: pa.Field, key: str) -> str:
    return ((field.metadata or {}).get(key.encode()) or b"").decode()


def java_canon(value, field: pa.Field) -> str | None:
    """Canonical text of an ORC Java JSON value; None when it cannot be compared (pre-1583 calendar)."""
    t = field.type
    if value is None:
        return "null"
    if pa.types.is_struct(t):
        if attr(field, "iceberg.struct-type").upper() == "VARIANT":
            return f"v:{bytes(value['metadata']).hex()}:{bytes(value['value']).hex()}"
        parts = [java_canon(value.get(t.field(i).name), t.field(i)) for i in range(t.num_fields)]
        return None if None in parts else "(" + ",".join(parts) + ")"
    if pa.types.is_map(t):
        parts = [(java_canon(e["_key"], t.key_field), java_canon(e["_value"], t.item_field)) for e in value]
        return None if any(None in p for p in parts) else "{" + ",".join(f"{k}={v}" for k, v in parts) + "}"
    if pa.types.is_list(t):
        parts = [java_canon(e, t.value_field) for e in value]
        return None if None in parts else "[" + ",".join(parts) + "]"
    if pa.types.is_timestamp(t):
        date_part, _, frac = value.partition(".")
        whole = dt.datetime.strptime(date_part, "%Y-%m-%d %H:%M:%S")
        if whole.year < 1583:
            return None
        delta = whole - EPOCH
        nanos = (delta.days * 86400 + delta.seconds) * 10**9 + int((frac or "0").ljust(9, "0")[:9])
        return str(nanos if attr(field, "iceberg.timestamp-unit").upper() == "NANOS" else nanos // 1000)
    if pa.types.is_date32(t):
        day = dt.date.fromisoformat(value)
        return None if day.year < 1583 else str((day - dt.date(1970, 1, 1)).days)
    if pa.types.is_decimal(t):
        d = Decimal(value).quantize(Decimal(1).scaleb(-t.scale), context=Context(prec=60))
        sign, digits, exponent = d.as_tuple()
        unscaled = int("".join(map(str, digits)) or "0")
        return f"n:{-unscaled if sign else unscaled}/{t.scale}"
    if pa.types.is_boolean(t):
        return "true" if value else "false"
    if pa.types.is_integer(t):
        return str(value)
    if pa.types.is_float32(t):
        return "f:NaN" if value != value else "f:" + struct.pack(">f", float(value)).hex()
    if pa.types.is_float64(t):
        return "d:NaN" if value != value else "d:" + struct.pack(">d", float(value)).hex()
    if pa.types.is_string(t):
        return "s:" + value.encode("utf-8").hex()
    if pa.types.is_binary(t):
        data = bytes(value)
        return "u:" + str(uuid.UUID(bytes=data)) if attr(field, "iceberg.binary-type").upper() == "UUID" else "b:" + data.hex()
    raise TypeError(f"unsupported type {t}")


def main() -> int:
    jar, files = sys.argv[1], sys.argv[2:]
    failures = 0
    for path in files:
        java_opts = shlex.split(os.environ.get("ORC_JAVA_OPTS", ""))
        out = subprocess.run(["java", "-Duser.timezone=UTC", *java_opts, "-jar", jar, "data", path],
                             capture_output=True, text=True, check=False)
        rows = [json.loads(line) for line in out.stdout.splitlines() if line.startswith("{")]
        table = po.ORCFile(path).read()
        if len(rows) != table.num_rows:
            print(f"{path}: ORC Java returned {len(rows)} rows, pyarrow {table.num_rows}\n{out.stderr[-2000:]}")
            failures += 1
            continue
        compared = skipped = mismatched = 0
        for i, field in enumerate(table.schema):
            expected = canon_array(table.column(i).combine_chunks(), field)
            for r, row in enumerate(rows):
                actual = java_canon(row.get(field.name), field)
                if actual is None:
                    skipped += 1
                elif actual != expected[r]:
                    mismatched += 1
                    if mismatched <= 5:
                        print(f"{path} row {r} {field.name}: java {actual[:120]} pyarrow {expected[r][:120]}")
                else:
                    compared += 1
        print(f"{Path(path).name}: {compared} values equal, {mismatched} differ, {skipped} pre-1583 values skipped")
        failures += mismatched > 0
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
