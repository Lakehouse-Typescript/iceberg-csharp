# Iceberg C# — Apache Iceberg tables on .NET

Manage Apache Iceberg tables in C# with .NET 10, including snapshots, schema evolution, and row-level deletes. Work with manifests, partition evolution, statistics, encryption, and catalogs across [Apache Iceberg](https://iceberg.apache.org/spec/) formats v1–v3. See the [specification coverage](docs/SPEC_COVERAGE.md) for details.

.NET 10 · [Ecosystem][lh-hub]

[Quick start](#library-examples) · [CLI](#cli) · [Shared catalogs](#shared-catalogs-and-s3-storage) · [Features](https://github.com/Lakehouse-Typescript/iceberg-csharp/blob/main/FEATURES.md) · [Guides](docs/) · [Development](#build-and-test)

## Projects

Start with `Iceberg` for catalog access, scan planning and Avro. Add
`Iceberg.Parquet` for the [local table example](#library-examples).
The storage and file format packages can be selected independently, so
a local Parquet reader needs just those two packages.

| Project | Contents |
| --- | --- |
| `src/Iceberg` | Core: types, schemas, transforms, expressions, metadata, manifests, Avro (container files and data files), scan planning, reading/writing rows, transactions and all table operations, catalogs, metrics, name mapping, variant, geo, encryption |
| `src/Iceberg.Parquet` | Parquet data files (all encodings and codecs, nested data, variant shredding, geo types) |
| `src/Iceberg.Orc` | ORC data files |
| `src/Iceberg.Puffin` | Puffin files, deletion vectors (Roaring), theta-sketch table statistics |
| `src/Iceberg.S3` | S3-compatible storage using the AWS SDK for .NET |
| `src/Iceberg.Cli` | `iceberg-cs` command-line tool |

The format and Puffin modules register themselves with the core when they are deployed alongside it
(or call `ParquetFormat.Register()`, `OrcFormat.Register()`, `PuffinModule.Register()` explicitly).

## Build and test

Use the .NET 10 SDK. The [SDK settings](global.json) select the latest installed
feature band within .NET 10. Run `dotnet test tests/Iceberg.Tests` for the core
suite, or build and test the whole solution from the repository root.

```bash
dotnet build
dotnet test
```

Create a local NuGet feed and verify installation from a fresh project.

```bash
dotnet pack Iceberg.slnx -c Release -p:Version=0.0.0-ci -o artifacts/packages
python tools/verify_packages.py artifacts/packages 0.0.0-ci
```

GitHub Actions builds, tests, and installs the packages on Linux, Windows, and macOS. A separate
Linux job runs the REST and S3 integration tests against the Apache fixture and an S3 emulator.
The packages include the notices for bundled third-party code. [Source notices](docs/third-party/NOTICE.md)

## Library examples

Run this example in Bash with the .NET 10 SDK and the local feed built above.
From the repository root, create a temporary console project.

```bash
demo=$(mktemp -d)
dotnet new console -o "$demo" --name IcebergDemo
dotnet add "$demo" package Iceberg --version 0.0.0-ci --no-restore
dotnet add "$demo" package Iceberg.Parquet --version 0.0.0-ci --no-restore
dotnet restore "$demo" --source "$PWD/artifacts/packages" --source https://api.nuget.org/v3/index.json
```

Replace `$demo/Program.cs` with the following code. Run
`dotnet run --project "$demo" --no-restore -- "$demo/warehouse"` from the repository root to create
`$demo/warehouse/db/events` and print the matching row.

```csharp
using Iceberg;
using Iceberg.Catalog;
using Iceberg.Data;
using Iceberg.Expressions;
using Iceberg.IO;
using Iceberg.Transforms;
using Iceberg.Types;

var warehouse = Path.GetFullPath(args[0]);
var catalog = new FileSystemCatalog("local", LocalFileIO.Instance, warehouse);
catalog.CreateNamespace(["db"]);

var schema = new Schema(
    NestedField.Required(1, "id", IcebergTypes.Long),
    NestedField.Optional(2, "category", IcebergTypes.String),
    NestedField.Optional(3, "ts", IcebergTypes.TimestampTz));
var spec = new PartitionSpec(0, [new PartitionField(3, 1000, "ts_day", Transform.Day)]);
var table = catalog.CreateTable(TableIdentifier.Of("db", "events"), schema, spec,
    properties: new Dictionary<string, string> { ["format-version"] = "3" });

// Write rows and commit them.
using (var writer = new TableWriter(table))
{
    writer.Write(new Record(table.Schema, 1L, "click", Values.MicrosFromTimestamp(DateTimeOffset.UtcNow)));
    var append = table.NewAppend();
    foreach (var file in writer.Complete()) append.AppendFile(file);
    append.Commit();
}

// Read with a filter (partitions, files, and rows are pruned).
foreach (var row in table.ReadRows(table.NewScan().Where(Expr.Equal("category", "click")), ["id", "_row_id"]))
    Console.WriteLine(row);

// Evolve, delete, time travel.
table.UpdateSchema().AddColumn("note", IcebergTypes.String).Commit();
table.UpdateSpec().AddField("category", Transform.Bucket(16)).Commit();
table.NewDelete().DeleteFromRowFilter(Expr.Equal("category", "spam")).Commit();
table.ManageSnapshots().CreateTag("release-1", table.CurrentSnapshot!.SnapshotId).Commit();
table.ExpireSnapshots().ExpireOlderThan(DateTimeOffset.UtcNow.AddDays(-7).ToUnixTimeMilliseconds()).Commit();
```

Row reads plan files on demand, so `table.ReadRows().First()` can return as soon as a match is found.
Pass a cancellation token to `table.ReadRows(token, scan, columns)` to stop planning and reading early.

Use `PositionDeleteWriter` for v2 position deletes and `table.NewRowDelta().DeletePositions(...)`
for v3 deletion vectors. For a branch, call `ToBranch(name)` before `DeletePositions` so the merge
uses that branch's deletes. After a v2 upgrade, the first vector for each data file incorporates
its existing position deletes. Shared delete files remain available to other data files.
Compaction with `Compaction.RewriteDataFiles(table)` preserves v3 row lineage.
Use `EqualityDeleteWriter` for v2 or v3 equality deletes. Keys can address nested fields.
A dropped key column still applies to older data files.

Filesystem tables discover the current version from the committed metadata files. They write
`version-hint.text` for other readers as a best-effort update. The initial metadata file is plain JSON.
Subsequent commits use the compression setting in the previously committed metadata, so a change to
`write.metadata.compression-codec` takes effect on the following commit. Use one catalog commit
protocol for all writers sharing a table.

If a commit throws `CommitStateUnknownException`, refresh the table and check whether the intended
change is present before starting another transaction. For a snapshot update, use its `SnapshotId`
to check the refreshed metadata. Keep the staged files until the outcome is resolved.

## Shared catalogs and S3 storage

Pass a configured `HttpClient` and an `IFileIO` to `RestCatalog`. The REST server owns table
metadata publication. Transactions send Iceberg update actions and commit requirements, then refresh
and retry when the server reports a concurrent change.

```csharp
using Amazon.S3;
using Iceberg.Catalog;
using Iceberg.IO;

using var http = new HttpClient();
using var s3 = new AmazonS3Client();
var catalog = new RestCatalog("shared", new Uri("https://catalog.example/"), http, new S3FileIO(s3));
var events = catalog.LoadTable(TableIdentifier.Of("db", "events"));
```

Reference `Iceberg.S3` for the S3 adapter and configure the AWS SDK credentials and region for
your warehouse. For an S3-compatible service, also configure the service URL and addressing style.
S3 reads use seekable range requests guarded by the object ETag. Writes use a local temporary file
and upload when the stream closes. The adapter supports multipart uploads and enforces create-if-absent
at upload time. Use a catalog that publishes metadata pointers when storing tables on S3.

The REST client accepts caller-configured HTTP authentication and table bearer tokens. It plans scans
locally and uses the supplied `IFileIO` for file access. A table that requires server-side planning or
returns read restrictions produces an error when loaded.

## CLI

Install the CLI into its own directory from the local feed built above.

```bash
dotnet tool install iceberg-cs --version 0.0.0-ci --tool-path .tools --source artifacts/packages
.tools/iceberg-cs --help
```

From the repository root, inspect the table created in the library example.
Keep the same shell so that `$demo` still points to the example directory.

```bash
table="$demo/warehouse/db/events"
.tools/iceberg-cs describe "$table"
.tools/iceberg-cs snapshots "$table"
.tools/iceberg-cs files "$table"
.tools/iceberg-cs read "$table" --columns id,_row_id --limit 20
```

## Testing against other implementations

The Release build treats warnings as errors. The test suite covers the core, Parquet, ORC, Puffin,
and full table lifecycles with multiple file formats.

- `tests/Iceberg.Tests/Fixtures/spec`: canonical metadata fixtures from apache/iceberg-go.
- `tests/Iceberg.Tests/Fixtures/pyiceberg`: tables written by PyIceberg; the C# planner must plan the same
  files for every snapshot × filter (`tools/generate_pyiceberg_fixtures.py`).
- `tools/interop/verify_csharp_tables.py`: tables written by this library (v1/v2/v3, with evolution,
  deletes and DVs) are loaded and scanned by PyIceberg and must match.
- Format modules test against the apache/parquet-testing corpus, ORC files from several writers, and
  Java-written Puffin files.
- Set `ICEBERG_REST_TEST_ENDPOINT` to a running Apache Iceberg REST fixture and run
  `dotnet test tests/Iceberg.Integration.Tests -c Release` to exercise the REST catalog. The fixture
  and test process need access to the same warehouse files. For an S3-backed fixture, also set
  `ICEBERG_S3_TEST_ENDPOINT` and `ICEBERG_S3_TEST_BUCKET`. The S3 tests use path-style requests, the
  `us-east-1` region, and the emulator credentials `iceberg-test-key` and `iceberg-test-secret`.

[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs

## Inspect formats before scanning

`Iceberg.Data.FileFormats.Registered` discovers available format modules and returns a sorted snapshot of active names, including built-in Avro. Read the property again after registering a custom format.

```csharp
Console.WriteLine(string.Join(", ", Iceberg.Data.FileFormats.Registered));
```
