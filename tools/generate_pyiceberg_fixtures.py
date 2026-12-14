"""Generate real Iceberg tables with PyIceberg for the C# cross-implementation tests.

Usage:
    python -I tools/generate_pyiceberg_fixtures.py tests/Iceberg.Tests/Fixtures/pyiceberg

Requires: pip install "pyiceberg[sql-sqlite,pyarrow]"

Writes a warehouse with two tables plus expected.json, which records the snapshots and the
files PyIceberg plans for a set of scans so the C# planner can be compared against it.
"""

from __future__ import annotations

import datetime as dt
import json
import shutil
import sys
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyiceberg
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.expressions import (
    AlwaysTrue,
    And,
    EqualTo,
    GreaterThan,
    GreaterThanOrEqual,
    In,
    IsNull,
    LessThan,
    NotEqualTo,
    StartsWith,
)
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table.sorting import SortField, SortOrder
from pyiceberg.transforms import DayTransform, IdentityTransform, IdentityTransform as _Id
from pyiceberg.types import (
    DecimalType,
    DoubleType,
    LongType,
    NestedField,
    StringType,
    TimestampType,
)

OPS = {
    "=": EqualTo,
    "!=": NotEqualTo,
    "<": LessThan,
    ">": GreaterThan,
    ">=": GreaterThanOrEqual,
    "^=": StartsWith,
}


def to_expr(conditions):
    expr = AlwaysTrue()
    for column, op, value in conditions:
        if op == "in":
            pred = In(column, value)
        elif op == "is_null":
            pred = IsNull(column)
        else:
            pred = OPS[op](column, value)
        expr = pred if isinstance(expr, AlwaysTrue) else And(expr, pred)
    return expr


EVENTS_ARROW = pa.schema([
    pa.field("id", pa.int64(), nullable=False),
    pa.field("category", pa.string()),
    pa.field("event_ts", pa.timestamp("us")),
    pa.field("amount", pa.decimal128(10, 2)),
    pa.field("score", pa.float64()),
])

LEGACY_ARROW = pa.schema([pa.field("k", pa.int64(), nullable=False), pa.field("v", pa.string())])


def batch(start_id, rows):
    """rows: list of (category, timestamp, amount, score)."""
    return pa.table(
        {
            "id": list(range(start_id, start_id + len(rows))),
            "category": [r[0] for r in rows],
            "event_ts": [r[1] for r in rows],
            "amount": [r[2] for r in rows],
            "score": [r[3] for r in rows],
        },
        schema=EVENTS_ARROW,
    )


def ts(day, hour=0):
    return dt.datetime(2024, 1, day, hour, 0, 0)


def main(out: Path) -> None:
    if out.exists():
        shutil.rmtree(out)
    warehouse = out / "warehouse"
    warehouse.mkdir(parents=True)
    catalog = SqlCatalog(
        "fixtures",
        uri=f"sqlite:///{out / 'catalog.db'}",
        warehouse=warehouse.as_uri(),
    )
    catalog.create_namespace("db")

    # ---- events: partitioned v2 table with several kinds of commits ----
    schema = Schema(
        NestedField(1, "id", LongType(), required=True),
        NestedField(2, "category", StringType(), required=False),
        NestedField(3, "event_ts", TimestampType(), required=False),
        NestedField(4, "amount", DecimalType(10, 2), required=False),
        NestedField(5, "score", DoubleType(), required=False),
    )
    spec = PartitionSpec(
        PartitionField(source_id=2, field_id=1000, transform=IdentityTransform(), name="category"),
        PartitionField(source_id=3, field_id=1001, transform=DayTransform(), name="event_ts_day"),
    )
    order = SortOrder(SortField(source_id=1, transform=_Id()))
    events = catalog.create_table(
        "db.events", schema=schema, partition_spec=spec, sort_order=order,
        properties={"format-version": "2", "write.parquet.compression-codec": "zstd"},
    )

    events.append(batch(1, [
        ("alpha", ts(1, 1), Decimal("10.50"), 0.5),
        ("alpha", ts(1, 5), Decimal("20.00"), 1.5),
        ("beta", ts(1, 2), Decimal("5.25"), 2.5),
        ("beta", ts(2, 3), Decimal("7.75"), 3.5),
        ("gamma", ts(2, 4), Decimal("99.99"), 4.5),
    ]))
    events = catalog.load_table("db.events")
    first_snapshot = events.current_snapshot().snapshot_id

    events.append(batch(100, [
        ("alpha", ts(3, 6), Decimal("1.00"), 10.0),
        ("delta", ts(3, 7), Decimal("2.00"), 20.0),
        ("delta", ts(4, 8), Decimal("3.00"), None),
        (None, ts(4, 9), None, 40.0),
    ]))
    events = catalog.load_table("db.events")
    events.manage_snapshots().create_tag(events.current_snapshot().snapshot_id, "before-deletes").commit()
    events = catalog.load_table("db.events")

    # Whole-partition delete: metadata-only, drops files.
    events.delete(EqualTo("category", "gamma"))
    events = catalog.load_table("db.events")
    # Partial delete: copy-on-write rewrite of the alpha/day-1 file.
    events.delete(EqualTo("id", 2))
    events = catalog.load_table("db.events")

    with events.update_schema() as update:
        update.add_column("note", StringType())
    events = catalog.load_table("db.events")
    tbl = batch(200, [
        ("epsilon", ts(5, 10), Decimal("12.34"), 7.0),
        ("alpha", ts(5, 11), Decimal("56.78"), 8.0),
    ]).append_column("note", pa.array(["hello", None], pa.string()))
    events.append(tbl)
    events = catalog.load_table("db.events")
    events.manage_snapshots().create_branch(first_snapshot, "audit").commit()
    events = catalog.load_table("db.events")

    # ---- legacy: unpartitioned v1 table ----
    legacy = catalog.create_table(
        "db.legacy",
        schema=Schema(
            NestedField(1, "k", LongType(), required=True),
            NestedField(2, "v", StringType(), required=False),
        ),
        properties={"format-version": "1"},
    )
    legacy.append(pa.table({"k": [1, 2, 3], "v": ["a", "b", "c"]}, schema=LEGACY_ARROW))
    legacy = catalog.load_table("db.legacy")
    legacy.append(pa.table({"k": [4, 5], "v": ["d", None]}, schema=LEGACY_ARROW))
    legacy = catalog.load_table("db.legacy")

    scans = {
        "events": [
            [],
            [["category", "=", "alpha"]],
            [["category", "!=", "alpha"]],
            [["category", "^=", "de"]],
            [["category", "in", ["beta", "epsilon"]]],
            [["category", "is_null", None]],
            [["event_ts", ">=", "2024-01-03T00:00:00"]],
            [["event_ts", "<", "2024-01-02T00:00:00"]],
            [["id", ">", 150]],
            [["id", "=", 101]],
            [["score", ">", 15.0]],
            [["category", "=", "alpha"], ["event_ts", "<", "2024-01-03T00:00:00"]],
        ],
        "legacy": [[], [["k", ">", 3]], [["v", "=", "a"]]],
    }

    def rel(path: str) -> str:
        return str(Path(path.removeprefix("file://")).relative_to(out))

    expected = {"pyiceberg_version": pyiceberg.__version__, "warehouse": warehouse.as_uri(), "tables": {}}
    for name, table in (("events", events), ("legacy", legacy)):
        snapshots = [s.snapshot_id for s in table.metadata.snapshots]
        cases = []
        for snapshot_id in snapshots:
            for conditions in scans[name]:
                tasks = list(table.scan(row_filter=to_expr(conditions), snapshot_id=snapshot_id).plan_files())
                rows = table.scan(row_filter=to_expr(conditions), snapshot_id=snapshot_id).to_arrow().num_rows
                cases.append({
                    "snapshot_id": snapshot_id,
                    "filter": conditions,
                    "files": sorted(rel(t.file.file_path) for t in tasks),
                    "matching_rows": rows,
                })
        expected["tables"][name] = {
            "metadata": rel(table.metadata_location),
            "format_version": table.metadata.format_version,
            "current_snapshot_id": table.current_snapshot().snapshot_id,
            "snapshots": snapshots,
            "refs": {k: v.snapshot_id for k, v in table.metadata.refs.items()},
            "total_records": int(table.current_snapshot().summary["total-records"]),
            "schema_ids": [s.schema_id for s in table.metadata.schemas],
            "scans": cases,
        }

    (out / "catalog.db").unlink()
    (out / "expected.json").write_text(json.dumps(expected, indent=2) + "\n")
    print(json.dumps({k: {"snapshots": len(v["snapshots"]), "scans": len(v["scans"])} for k, v in expected["tables"].items()}))


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve())
