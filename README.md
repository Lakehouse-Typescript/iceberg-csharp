# Iceberg C#

Read and write Apache Iceberg tables from .NET 10. The C# library lets you plan scans, evolve schemas and partition layouts, and apply row-level deletes. Use the CLI to inspect snapshots. The [format guide](https://github.com/Lakehouse-Typescript/iceberg-csharp/blob/main/docs/SPEC_COVERAGE.md) covers Iceberg v1–v3.

.NET 10 SDK · [Quick start](#quick-start) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/iceberg-csharp/blob/main/FEATURES.md) · [Documentation](https://github.com/Lakehouse-Typescript/iceberg-csharp/tree/main/docs/) · [Guide](https://github.com/Lakehouse-Typescript/iceberg-csharp/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Third-party notices](https://github.com/Lakehouse-Typescript/iceberg-csharp/blob/main/docs/third-party/NOTICE.md)

## Quick start

Inspect the partition layout, snapshot count and named references in the bundled [PyIceberg events table](https://github.com/Lakehouse-Typescript/iceberg-csharp/tree/main/tests/Iceberg.Tests/Fixtures/pyiceberg/warehouse/db/events). Run this command from the repository root with the .NET 10 SDK.

```sh
dotnet run --project src/Iceberg.Cli -- describe tests/Iceberg.Tests/Fixtures/pyiceberg/warehouse/db/events
```

The table uses Iceberg v2 and partitions events by category and day. The `snapshots` line shows five snapshots. The `refs` line lists the `audit` branch and `before-deletes` tag.

## Command line

Run `dotnet run --project src/Iceberg.Cli -- --help` for scan options and `dotnet run --project src/Iceberg.Cli -- --version` for the build. Replace `describe` in the quick start with `snapshots` to see all five snapshots. The [shared table example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/iceberg-local.md) reads one warehouse from three languages.

## Check available file formats

In a project that references `Iceberg`, list the registered formats and the assembly that provides each one.

```csharp
foreach (var format in Iceberg.Data.FileFormats.Registrations)
    Console.WriteLine($"{format.Name} from {format.AssemblyName}");
```

The core library reports `AVRO from Iceberg`. Add [the Parquet module](GUIDE.md#inspect-formats-before-scanning) to see `PARQUET from Iceberg.Parquet` alongside it.

## Guides

- [Build local NuGet packages](https://github.com/Lakehouse-Typescript/iceberg-csharp/blob/main/GUIDE.md#build-and-test) and [write your first table in C#](https://github.com/Lakehouse-Typescript/iceberg-csharp/blob/main/GUIDE.md#library-examples).
- [Connect a shared catalog and S3 storage](https://github.com/Lakehouse-Typescript/iceberg-csharp/blob/main/GUIDE.md#shared-catalogs-and-s3-storage).
- [Read rows and inspect files with the CLI](https://github.com/Lakehouse-Typescript/iceberg-csharp/blob/main/GUIDE.md#cli).
