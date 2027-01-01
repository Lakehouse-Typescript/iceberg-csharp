using Iceberg.Catalog;
using Iceberg.Data;
using Iceberg.Encryption;
using Iceberg.Expressions;
using Iceberg.IO;
using Iceberg.Manifests;
using Iceberg.Types;
using Record = Iceberg.Data.Record;

namespace Iceberg.Integration.Tests;

/// <summary>Table-level checks of format features: native encryption, page/row indexes, bloom filters.</summary>
[Collection("encryption")]
public class FormatFeatureTests
{
    [Fact]
    public void RegisteredFormatsIncludeAvailableModulesBeforeScanning()
    {
        var names = FileFormats.Registered;
        Assert.Contains("AVRO", names);
        Assert.Contains("PARQUET", names);
        Assert.Contains("ORC", names);
        Assert.Equal(names.Order(StringComparer.OrdinalIgnoreCase), names);
        Assert.All(names, name => Assert.True(FileFormats.TryGet(name, out _)));
    }

    [Fact]
    public void RegistrationsIdentifyTheAssemblyForEachFormat()
    {
        var registrations = FileFormats.Registrations;
        Assert.Equal(FileFormats.Registered, registrations.Select(entry => entry.Name));
        Assert.Contains(new FileFormatRegistration("AVRO", "Iceberg"), registrations);
        Assert.Contains(new FileFormatRegistration("PARQUET", "Iceberg.Parquet"), registrations);
        Assert.Contains(new FileFormatRegistration("ORC", "Iceberg.Orc"), registrations);
        foreach (var entry in registrations)
        {
            if (FileFormats.TryGet(entry.Name, out var format))
            {
                Assert.Equal(entry.AssemblyName, format.GetType().Assembly.GetName().Name);
            }
            else
            {
                Assert.Fail($"Missing format {entry.Name}");
            }
        }
    }

    private static readonly Schema Schema = new(
        NestedField.Required(1, "id", IcebergTypes.Long),
        NestedField.Optional(2, "name", IcebergTypes.String));

    private static Table NewTable(string format, int version, Dictionary<string, string> props)
    {
        Modules.EnsureLoaded();
        var catalog = new InMemoryCatalog("ff", new InMemoryFileIO(), "mem://wh");
        catalog.CreateNamespace(["db"]);
        var properties = new Dictionary<string, string>(props)
        {
            ["format-version"] = version.ToString(System.Globalization.CultureInfo.InvariantCulture),
            ["write.format.default"] = format,
            ["write.delete.format.default"] = format,
        };
        return catalog.CreateTable(TableIdentifier.Of("db", "t"), Schema, properties: properties);
    }

    private static DataFile Append(Table table, int rows)
    {
        using var w = new TableWriter(table);
        for (var i = 0; i < rows; i++)
        {
            w.Write(new Record(table.Schema, (long)i, $"name-{i % 37}"));
        }

        var file = w.Complete().Single();
        table.NewAppend().AppendFile(file).Commit();
        return file;
    }

    private static byte[] Head(IFileIO io, string path)
    {
        using var s = io.OpenRead(path);
        var b = new byte[4];
        s.ReadExactly(b);
        return b;
    }

    [Theory]
    [InlineData("parquet")]
    [InlineData("orc")]
    public void Encrypted_tables_use_native_format_encryption(string format)
    {
        Assert.True(FileFormats.Get(format).SupportsNativeEncryption);
        TestKms.Configure();
        var table = NewTable(format, 3, new() { [TableEncryption.KeyIdProperty] = "mk" });

        var file = Append(table, 100);
        Assert.NotNull(file.KeyMetadata);
        Assert.NotEqual("AGS1"u8.ToArray(), Head(table.IO, file.FilePath));
        if (format == "parquet")
        {
            Assert.Equal("PARE"u8.ToArray(), Head(table.IO, file.FilePath)); // encrypted footer mode
        }

        var eq = new EqualityDeleteWriter(table, "id");
        eq.Delete(5L);
        var deleteFile = eq.Write(table.Spec, file.Partition);
        Assert.NotNull(deleteFile.KeyMetadata);
        Assert.NotEqual("AGS1"u8.ToArray(), Head(table.IO, deleteFile.FilePath));
        table.NewRowDelta().AddDeletes(deleteFile).Commit();

        var ids = table.ReadRows(columns: ["id"]).Select(r => (long)r[0]!).ToList();
        Assert.Equal(99, ids.Count);
        Assert.DoesNotContain(5L, ids);

        // Without the key, the file's values cannot be read.
        using var raw = table.IO.OpenRead(file.FilePath);
        var unreadable = false;
        try
        {
            var rows = FileFormats.Get(format).Read(raw, table.Schema, ReadOptions.Default).Select(r => r.Row).ToList();
            unreadable = rows.All(r => r[1] is null || !((string)r[1]!).StartsWith("name-", StringComparison.Ordinal));
        }
        catch (Exception e) when (e is IcebergException or NotSupportedException or InvalidOperationException or IOException)
        {
            unreadable = true;
        }

        Assert.True(unreadable, "encrypted values were readable without the key");
    }

    [Theory]
    [InlineData("parquet")]
    [InlineData("orc")]
    public void Filters_skip_pages_row_groups_and_bloom_misses(string format)
    {
        var table = NewTable(format, 2, new()
        {
            ["write.parquet.row-group-size-bytes"] = "4096",
            ["write.parquet.page-size-bytes"] = "512",
            ["write.parquet.bloom-filter-enabled.column.name"] = "true",
            ["write.orc.row-index-stride"] = "100",
            ["write.orc.stripe-size-bytes"] = "65536",
            ["write.orc.bloom.filter.columns"] = "name",
        });
        var file = Append(table, 5000);
        var bound = Binder.Bind(table.Schema, Expr.Equal("id", 1234L));

        using (var stream = table.IO.OpenRead(file.FilePath))
        {
            var rows = FileFormats.Get(format).Read(stream, table.Schema, new ReadOptions { Filter = bound }).ToList();
            Assert.True(rows.Count < 1000, $"expected most of the file to be skipped, read {rows.Count} rows");
            var hit = Assert.Single(rows, r => (long)r.Row[0]! == 1234);
            Assert.Equal(1234, hit.Position); // positions stay exact when data is skipped
        }

        // A value absent from the bloom filters (and within min/max) reads (almost) nothing.
        using (var stream = table.IO.OpenRead(file.FilePath))
        {
            var miss = Binder.Bind(table.Schema, Expr.Equal("name", "name-1x"));
            var rows = FileFormats.Get(format).Read(stream, table.Schema, new ReadOptions { Filter = miss }).Count();
            Assert.True(rows < 1000, $"bloom filters should rule out most of the file, read {rows} rows");
        }

        Assert.Equal([1234L], table.ReadRows(table.NewScan().Where(Expr.Equal("id", 1234L)), ["id"]).Select(r => (long)r[0]!));
        Assert.Empty(table.ReadRows(table.NewScan().Where(Expr.Equal("name", "name-1x"))));
    }
}
