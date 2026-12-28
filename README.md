# Iceberg C# — Apache Iceberg tables for .NET 10

Read and write Apache Iceberg tables in C#. Plan scans, evolve schemas and partitions, apply row-level deletes and inspect snapshots. The [format guide](docs/SPEC_COVERAGE.md) covers Iceberg v1–v3.

[Features](FEATURES.md) · [Documentation](docs/) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Third-party notices](docs/third-party/NOTICE.md)

## Quick start

From this checkout, use the .NET 10 SDK to inspect the bundled [PyIceberg events table](tests/Iceberg.Tests/Fixtures/pyiceberg/warehouse/db/events).

```sh
dotnet run --project src/Iceberg.Cli -- describe tests/Iceberg.Tests/Fixtures/pyiceberg/warehouse/db/events
```

The CLI shows the schema and partition layout. Look for five snapshots, the `audit` branch and the `before-deletes` tag.

## Guides

- [Build local NuGet packages](GUIDE.md#build-and-test) and [write your first table in C#](GUIDE.md#library-examples).
- [Connect a shared catalog and S3 storage](GUIDE.md#shared-catalogs-and-s3-storage).
- [Read rows and inspect files with the CLI](GUIDE.md#cli).
