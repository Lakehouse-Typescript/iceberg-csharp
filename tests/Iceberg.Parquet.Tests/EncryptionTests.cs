using System.Buffers.Binary;
using System.Text;
using System.Text.Json.Nodes;
using Iceberg.Data;
using Iceberg.Expressions;
using Iceberg.Parquet.Format;
using Iceberg.Parquet.Reading;
using Iceberg.Types;

namespace Iceberg.Parquet.Tests;

/// <summary>Parquet modular encryption: parquet-testing files, pyarrow interop both ways, and round trips.</summary>
public class EncryptionTests
{
    private static string Enc(params string[] parts) => Fixtures.Path(["features", "encryption", .. parts]);

    private static List<(long Position, Record Row)> ReadAll(string path, ParquetDecryptionProperties? decryption, Schema? projection = null, ReadOptions? options = null)
    {
        using var s = File.OpenRead(path);
        projection ??= ParquetFormat.InferSchema(s, decryption);
        s.Position = 0;
        return ParquetFormat.Instance.Read(s, projection, options ?? ReadOptions.Default, decryption).ToList();
    }

    // ---------------------------------------------------------------- parquet-testing

    /// <summary>The values arrow's and parquet-mr's encryption tests write (see arrow-go encryption_read_config_test.go).</summary>
    private static void AssertTestingRow(Record row, int i, bool hasBoolean = true)
    {
        if (hasBoolean)
        {
            Assert.Equal(i % 2 == 0, row["boolean_field"]);
        }

        Assert.Equal(i * 1000L, row["int32_field"]);
        Assert.Equal([2L * i * 1_000_000_000_000, (2L * i + 1) * 1_000_000_000_000], ((List<object?>)row["int64_field"]!).Cast<long>());
        var int96 = new byte[12];
        BinaryPrimitives.WriteUInt32LittleEndian(int96, (uint)i);
        BinaryPrimitives.WriteUInt32LittleEndian(int96.AsSpan(4), (uint)(i + 1));
        BinaryPrimitives.WriteUInt32LittleEndian(int96.AsSpan(8), (uint)(i + 2));
        Assert.Equal(Converters.Int96(int96, TimeUnit.Micros), row["int96_field"]);
        Assert.Equal(i * 1.1f, row["float_field"]);
        Assert.Equal(i * 1.1111111, row["double_field"]);
        Assert.Equal(i % 2 == 0 ? Encoding.ASCII.GetBytes($"parquet{i:D3}") : null, (byte[]?)row["ba_field"]);
        Assert.Equal(Enumerable.Repeat((byte)i, 10), (byte[])row["flba_field"]!);
    }

    public static TheoryData<string> TestingFiles() =>
    [
        "uniform_encryption.parquet.encrypted",
        "encrypt_columns_and_footer.parquet.encrypted",
        "encrypt_columns_and_footer_aad.parquet.encrypted",
        "encrypt_columns_and_footer_disable_aad_storage.parquet.encrypted",
        "encrypt_columns_and_footer_ctr.parquet.encrypted",
        "encrypt_columns_plaintext_footer.parquet.encrypted",
        "encrypt_columns_plaintext_footer_ctr.parquet.encrypted",
    ];

    [Theory]
    [MemberData(nameof(TestingFiles))]
    public void DecryptsParquetTestingFilesWithKeyRetriever(string file)
    {
        var aad = file.Contains("disable_aad_storage", StringComparison.Ordinal) ? Encoding.ASCII.GetBytes("tester") : null;
        var rows = ReadAll(Enc(file), new ParquetDecryptionProperties { KeyRetriever = TestKms.KeyIds, AadPrefix = aad });
        Assert.Equal(50, rows.Count);
        for (var i = 0; i < rows.Count; i++)
        {
            Assert.Equal(i, rows[i].Position);
            AssertTestingRow(rows[i].Row, i);
        }
    }

    [Theory]
    [MemberData(nameof(TestingFiles))]
    public void DecryptsParquetTestingFilesWithExplicitKeys(string file)
    {
        var aad = file.Contains("disable_aad_storage", StringComparison.Ordinal) ? Encoding.ASCII.GetBytes("tester") : null;
        var props = new ParquetDecryptionProperties
        {
            FooterKey = TestKms.Key("kf"),
            AadPrefix = aad,
            ColumnKeys = new Dictionary<string, byte[]> { ["double_field"] = TestKms.Key("kc1"), ["float_field"] = TestKms.Key("kc2") },
        };
        var rows = ReadAll(Enc(file), props);
        for (var i = 0; i < rows.Count; i++)
        {
            AssertTestingRow(rows[i].Row, i);
        }
    }

    [Theory]
    [InlineData("uniform_encryption.parquet.encrypted")]
    [InlineData("encrypt_columns_and_footer.parquet.encrypted")]
    [InlineData("encrypt_columns_and_footer_ctr.parquet.encrypted")]
    [InlineData("encrypt_columns_and_footer_disable_aad_storage.parquet.encrypted")]
    [InlineData("encrypt_columns_plaintext_footer.parquet.encrypted")]
    public void DecryptsAes256FilesWrittenByParquetMr(string file)
    {
        var aad = file.Contains("disable_aad_storage", StringComparison.Ordinal) ? Encoding.ASCII.GetBytes("tester") : null;
        var rows = ReadAll(Enc("aes256", file), new ParquetDecryptionProperties { KeyRetriever = TestKms.Aes256KeyIds, AadPrefix = aad });
        Assert.Equal(50, rows.Count);
        for (var i = 0; i < rows.Count; i++)
        {
            AssertTestingRow(rows[i].Row, i);
        }
    }

    [Fact]
    public void DecryptsExternalKeyMaterialWithDoubleWrapping()
    {
        var retriever = TestKms.ExternalMaterial(Enc("_KEY_MATERIAL_FOR_external_key_material_java.parquet.encrypted.json"));
        var rows = ReadAll(Enc("external_key_material_java.parquet.encrypted"), new ParquetDecryptionProperties { KeyRetriever = retriever });
        Assert.Equal(100, rows.Count);
        string[] prefixes = ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"];
        for (var i = 0; i < rows.Count; i++)
        {
            Assert.Equal(i, rows[i].Row["integers"]);
            Assert.Equal(prefixes[i % 10] + i, rows[i].Row["strings"]);
        }
    }

    [Fact]
    public void AadPrefixRules()
    {
        // Not stored in the file and not supplied.
        Assert.Throws<ParquetException>(() => ReadAll(Enc("encrypt_columns_and_footer_disable_aad_storage.parquet.encrypted"),
            new ParquetDecryptionProperties { KeyRetriever = TestKms.KeyIds }));

        // Supplied but different from the stored prefix.
        Assert.Throws<ParquetException>(() => ReadAll(Enc("encrypt_columns_and_footer_aad.parquet.encrypted"),
            new ParquetDecryptionProperties { KeyRetriever = TestKms.KeyIds, AadPrefix = "wrong"u8.ToArray() }));

        // Supplied for a file written without one: the AAD no longer matches.
        Assert.Throws<ParquetException>(() => ReadAll(Enc("encrypt_columns_and_footer.parquet.encrypted"),
            new ParquetDecryptionProperties { KeyRetriever = TestKms.KeyIds, AadPrefix = "tester"u8.ToArray() }));

        // Matching prefix (stored and supplied) is fine.
        Assert.Equal(50, ReadAll(Enc("encrypt_columns_and_footer_aad.parquet.encrypted"),
            new ParquetDecryptionProperties { KeyRetriever = TestKms.KeyIds, AadPrefix = "tester"u8.ToArray() }).Count);
    }

    [Fact]
    public void WrongOrMissingKeysFail()
    {
        Assert.Throws<ParquetException>(() => ReadAll(Enc("uniform_encryption.parquet.encrypted"), null));
        Assert.Throws<ParquetException>(() => ReadAll(Enc("uniform_encryption.parquet.encrypted"),
            new ParquetDecryptionProperties { FooterKey = TestKms.Key("kc1") }));

        // Plaintext footer signed with another key: the signature check fails.
        Assert.Throws<ParquetException>(() => ReadAll(Enc("encrypt_columns_plaintext_footer.parquet.encrypted"),
            new ParquetDecryptionProperties { FooterKey = TestKms.Key("kc1"), KeyRetriever = TestKms.KeyIds }));

        // Column key missing for an encrypted column.
        Assert.Throws<ParquetException>(() => ReadAll(Enc("encrypt_columns_and_footer.parquet.encrypted"),
            new ParquetDecryptionProperties { FooterKey = TestKms.Key("kf") }));
    }

    [Fact]
    public void PlaintextFooterReadsUnencryptedColumnsWithoutKeys()
    {
        var path = Enc("encrypt_columns_plaintext_footer.parquet.encrypted");
        Schema schema;
        using (var s = File.OpenRead(path))
        {
            schema = ParquetFormat.InferSchema(s);
        }

        var plainColumns = new Schema(schema.Columns.Where(c => c.Name is not ("double_field" or "float_field")).ToArray());
        var rows = ReadAll(path, null, plainColumns);
        Assert.Equal(50, rows.Count);
        Assert.Equal(7000L, rows[7].Row["int32_field"]);

        Assert.Throws<ParquetException>(() => ReadAll(path, null, schema));
    }

    [Fact]
    public void EncryptedBloomFiltersAndPageIndexesSkipData()
    {
        // parquet-mr file with encrypted bloom filters on double_field/float_field and encrypted page indexes.
        var path = Enc("encrypt_columns_and_footer_bloom_filter.parquet.encrypted");
        var props = new ParquetDecryptionProperties { KeyRetriever = TestKms.KeyIds };
        Schema schema;
        using (var s = File.OpenRead(path))
        {
            schema = ParquetFormat.InferSchema(s, props);
        }

        var all = ReadAll(path, props, schema);
        Assert.Equal(2000, all.Count);
        for (var i = 0; i < all.Count; i++)
        {
            Assert.Equal(i + 0.5, all[i].Row["double_field"]);
            Assert.Equal(i + 0.25f, all[i].Row["float_field"]);
            Assert.Equal(i, all[i].Row["int32_field"]);
            Assert.Equal($"name_{i}", all[i].Row["name"]);
        }

        List<(long Position, Record Row)> Filtered(Expression e) => ReadAll(path, props, schema, new ReadOptions { Filter = Binder.Bind(schema, e) });

        // 7.0 lies inside [min, max] of every page that could hold it; only the encrypted bloom filter rules it out.
        Assert.Empty(Filtered(Expr.Equal("double_field", 7.0)));
        Assert.Empty(Filtered(Expr.In("float_field", 3.0f, 4.0f)));
        var hit = Filtered(Expr.Equal("double_field", 7.5));
        Assert.Contains(hit, r => r.Position == 7);
        Assert.True(hit.Count < 2000, "the encrypted page index should narrow the rows");
        Assert.All(hit, r => Assert.Equal(r.Position + 0.5, r.Row["double_field"]));

        // uniform_encryption has an encrypted offset index; rows come back with the right positions.
        var uniform = Enc("uniform_encryption.parquet.encrypted");
        var uniformProps = new ParquetDecryptionProperties { FooterKey = TestKms.Key("kf") };
        using var us = File.OpenRead(uniform);
        var uschema = ParquetFormat.InferSchema(us, uniformProps);
        var rows = ReadAll(uniform, uniformProps, uschema, new ReadOptions { Filter = Binder.Bind(uschema, Expr.GreaterThanOrEqual("int32_field", 24_000L)) });
        Assert.All(rows, r => AssertTestingRow(r.Item2, (int)r.Item1));
    }

    // ---------------------------------------------------------------- pyarrow-written files

    public static TheoryData<string> PyArrowFiles()
    {
        var data = new TheoryData<string>();
        foreach (var f in Directory.EnumerateFiles(Enc(), "pa_*.parquet.encrypted").Order())
        {
            data.Add(Path.GetFileName(f));
        }

        return data;
    }

    [Theory]
    [MemberData(nameof(PyArrowFiles))]
    public void ReadsPyArrowEncryptedFiles(string file)
    {
        var expected = JsonNode.Parse(File.ReadAllText(Enc(file + ".expected.json")))!;
        var schema = Schema.FromJson(expected["schema"]);
        List<(long Position, Record Row)> rows;
        if (file.StartsWith("pa_kms", StringComparison.Ordinal))
        {
            rows = ReadAll(Enc(file), new ParquetDecryptionProperties { KeyRetriever = TestKms.XorKms }, schema);
        }
        else
        {
            // Iceberg-style uniform encryption through ReadOptions.Encryption.
            var key = new FileEncryptionKey(Encoding.ASCII.GetBytes(expected["footer_key"]!.GetValue<string>()),
                expected["aad_prefix"] is { } aad ? Encoding.ASCII.GetBytes(aad.GetValue<string>()) : []);
            using var s = File.OpenRead(Enc(file));
            rows = ParquetFormat.Instance.Read(s, schema, new ReadOptions { Encryption = key }).ToList();
        }

        var expectedRows = expected["rows"]!.AsArray();
        Assert.Equal(expectedRows.Count, rows.Count);
        for (var i = 0; i < rows.Count; i++)
        {
            var diff = Canonical.Diff(expectedRows[i], Canonical.Row(rows[i].Row), $"row[{i}]");
            Assert.True(diff is null, $"{file}: {diff}");
        }

        // The page indexes pyarrow wrote are encrypted too; a selective filter must still return right rows.
        var filtered = ReadAll(Enc(file), file.StartsWith("pa_kms", StringComparison.Ordinal)
            ? new ParquetDecryptionProperties { KeyRetriever = TestKms.XorKms }
            : ParquetDecryptionProperties.FromKey(new FileEncryptionKey(TestKms.Key("footer_key"),
                expected["aad_prefix"] is { } a ? Encoding.ASCII.GetBytes(a.GetValue<string>()) : [])),
            schema, new ReadOptions { Filter = Binder.Bind(schema, Expr.GreaterThanOrEqual("id", 250L)) });
        Assert.Contains(filtered, r => (long)r.Row["id"]! == 299);
        Assert.All(filtered, r => Assert.Equal(r.Position, (long)r.Row["id"]!));
    }

    // ---------------------------------------------------------------- written here

    private static readonly byte[] FooterKey = TestKms.Key("footer_key");

    internal static readonly Dictionary<string, Func<ParquetEncryptionProperties>> Modes = new()
    {
        ["iceberg_uniform"] = () => new ParquetEncryptionProperties
        {
            FooterKey = FooterKey, AadPrefix = "iceberg-aad"u8.ToArray(), RandomBytes = TestKms.SeededRandom(1),
        },
        ["uniform_ctr_plaintext_footer"] = () => new ParquetEncryptionProperties
        {
            FooterKey = FooterKey, AadPrefix = "stored-aad"u8.ToArray(), StoreAadPrefix = true, Cipher = ParquetCipher.AesGcmCtrV1,
            PlaintextFooter = true, RandomBytes = TestKms.SeededRandom(2),
        },
        ["kms_columns"] = () => new ParquetEncryptionProperties
        {
            FooterKey = FooterKey,
            FooterKeyMetadata = TestKms.KeyMaterial(FooterKey, "footer_key", footer: true),
            ColumnKeys = new Dictionary<string, ParquetColumnKey>
            {
                ["s"] = new(TestKms.Key("col_key_1"), TestKms.KeyMaterial(TestKms.Key("col_key_1"), "col_key_1", footer: false)),
                ["st.y"] = new(TestKms.Key("col_key_2"), TestKms.KeyMaterial(TestKms.Key("col_key_2"), "col_key_2", footer: false)),
                ["li.list.element"] = new(TestKms.Key("col_key_1"), TestKms.KeyMaterial(TestKms.Key("col_key_1"), "col_key_1", footer: false)),
            },
            RandomBytes = TestKms.SeededRandom(3),
        },
        ["kms_columns_ctr_plaintext_footer"] = () => new ParquetEncryptionProperties
        {
            FooterKey = FooterKey,
            FooterKeyMetadata = TestKms.KeyMaterial(FooterKey, "footer_key", footer: true),
            Cipher = ParquetCipher.AesGcmCtrV1,
            PlaintextFooter = true,
            ColumnKeys = new Dictionary<string, ParquetColumnKey>
            {
                ["d"] = new(TestKms.Key("col_key_2"), TestKms.KeyMaterial(TestKms.Key("col_key_2"), "col_key_2", footer: false)),
            },
            RandomBytes = TestKms.SeededRandom(4),
        },
    };

    private static ParquetDecryptionProperties DecryptionFor(string mode) => mode switch
    {
        "iceberg_uniform" => new ParquetDecryptionProperties { FooterKey = FooterKey, AadPrefix = "iceberg-aad"u8.ToArray() },
        "uniform_ctr_plaintext_footer" => new ParquetDecryptionProperties { FooterKey = FooterKey },
        _ => new ParquetDecryptionProperties { KeyRetriever = TestKms.XorKms },
    };

    private static readonly Dictionary<string, string> WriteProperties = new()
    {
        [ParquetFormat.RowGroupSizeProperty] = "8000",
        [ParquetFormat.PageRowLimitProperty] = "25",
        [ParquetFormat.BloomFilterEnabledPrefix + "id"] = "true",
        [ParquetFormat.BloomFilterEnabledPrefix + "s"] = "true",
    };

    private static byte[] WriteEncrypted(string mode, List<Record> rows)
    {
        using var output = new MemoryStream();
        var appender = ParquetFormat.Instance.CreateAppender(output, SampleData.AllTypes, new WriteOptions { Properties = WriteProperties }, Modes[mode]());
        foreach (var r in rows)
        {
            appender.Add(r);
        }

        appender.Close();
        return output.ToArray();
    }

    public static TheoryData<string> ModeNames() => [.. Modes.Keys];

    [Theory]
    [MemberData(nameof(ModeNames))]
    public void RoundTripsEveryMode(string mode)
    {
        var rows = SampleData.Rows(120);
        var bytes = WriteEncrypted(mode, rows);
        var footerEncrypted = !mode.Contains("plaintext_footer", StringComparison.Ordinal);
        Assert.Equal(footerEncrypted ? "PARE"u8.ToArray() : "PAR1"u8.ToArray(), bytes[..4]);
        Assert.Equal(footerEncrypted ? "PARE"u8.ToArray() : "PAR1"u8.ToArray(), bytes[^4..]);

        var decryption = DecryptionFor(mode);
        using (var s = new MemoryStream(bytes))
        {
            var read = ParquetFormat.Instance.Read(s, SampleData.AllTypes, ReadOptions.Default, decryption).Select(r => r.Row).ToList();
            Assert.Equal(rows, read);
        }

        // Encrypted page indexes and bloom filters are usable.
        using (var s = new MemoryStream(bytes))
        {
            var filter = Binder.Bind(SampleData.AllTypes, Expr.GreaterThanOrEqual("id", 100));
            var read = ParquetFormat.Instance.Read(s, SampleData.AllTypes, new ReadOptions { Filter = filter }, decryption).ToList();
            Assert.True(read.Count is >= 20 and < 120);
            Assert.All(read, r => Assert.Equal((int)r.Position, r.Row["id"]));
        }

        using (var s = new MemoryStream(bytes))
        {
            var filter = Binder.Bind(SampleData.AllTypes, Expr.Equal("s", "not-there"));
            Assert.Empty(ParquetFormat.Instance.Read(s, SampleData.AllTypes, new ReadOptions { Filter = filter }, decryption));
        }

        // Without keys nothing (or, with a plaintext footer, only plaintext columns) is readable.
        using (var s = new MemoryStream(bytes))
        {
            Assert.ThrowsAny<IcebergException>(() => ParquetFormat.Instance.Read(s, SampleData.AllTypes, ReadOptions.Default).ToList());
        }
    }

    [Fact]
    public void IcebergNativeEncryptionHooks()
    {
        Assert.True(((IFileFormat)ParquetFormat.Instance).SupportsNativeEncryption);
        var key = new FileEncryptionKey(TestKms.Key("col_key_1"), "aad-from-key-metadata"u8.ToArray());
        var rows = SampleData.Rows(30);
        using var output = new MemoryStream();
        var appender = ParquetFormat.Instance.CreateAppender(output, SampleData.AllTypes, new WriteOptions { Encryption = key });
        rows.ForEach(appender.Add);
        appender.Close();
        var bytes = output.ToArray();
        Assert.Equal("PARE"u8.ToArray(), bytes[..4]);

        // The AAD prefix is not stored (readers supply it, as Iceberg Java does).
        using (var s = new MemoryStream(bytes))
        {
            Assert.Throws<ParquetException>(() => ParquetFormat.Instance.Read(s, SampleData.AllTypes,
                new ReadOptions { Encryption = key with { AadPrefix = [] } }).ToList());
        }

        using (var s = new MemoryStream(bytes))
        {
            Assert.Equal(rows, ParquetFormat.Instance.Read(s, SampleData.AllTypes, new ReadOptions { Encryption = key }).Select(r => r.Row));
        }

        // Tampering with any byte of the data is detected.
        var tampered = (byte[])bytes.Clone();
        tampered[200] ^= 1;
        using (var s = new MemoryStream(tampered))
        {
            Assert.Throws<ParquetException>(() => ParquetFormat.Instance.Read(s, SampleData.AllTypes, new ReadOptions { Encryption = key }).ToList());
        }
    }

    /// <summary>
    /// Files written here are committed byte for byte (nonces are seeded; set ICEBERG_PARQUET_REGENERATE=1 to
    /// rewrite them, then run tools/parquet/verify_csharp_written.py) and pyarrow decrypts them: uniform files
    /// with explicit keys, column-key files through its KMS-based CryptoFactory and the test KMS.
    /// </summary>
    [Theory]
    [MemberData(nameof(ModeNames))]
    public void PyArrowDecryptsFilesWrittenHere(string mode)
    {
        var rows = SampleData.Rows(40);
        var bytes = WriteEncrypted(mode, rows);
        var name = $"encrypted_{mode}.parquet.encrypted";
        if (Environment.GetEnvironmentVariable("ICEBERG_PARQUET_REGENERATE") == "1")
        {
            Directory.CreateDirectory(Path.Combine(Fixtures.SourceRoot, "csharp"));
            File.WriteAllBytes(Path.Combine(Fixtures.SourceRoot, "csharp", name), bytes);
            var keys = mode.StartsWith("kms", StringComparison.Ordinal)
                ? new JsonObject { ["mode"] = "kms" }
                : new JsonObject
                {
                    ["mode"] = "explicit",
                    ["footer_key"] = Encoding.ASCII.GetString(FooterKey),
                    ["aad_prefix"] = mode == "iceberg_uniform" ? "iceberg-aad" : null,
                };
            File.WriteAllText(Path.Combine(Fixtures.SourceRoot, "csharp", name + ".keys.json"), keys.ToJsonString());
            return;
        }

        Assert.Equal(File.ReadAllBytes(Fixtures.Path("csharp", name)), bytes);
        var pyarrow = JsonNode.Parse(File.ReadAllText(Fixtures.Path("csharp", name + ".pyarrow.json")))!;
        var read = pyarrow["rows"]!.AsArray();
        Assert.Equal(rows.Count, read.Count);
        for (var i = 0; i < rows.Count; i++)
        {
            var diff = Canonical.Diff(Canonical.Row(rows[i], pyArrowView: true), read[i], $"row[{i}]");
            Assert.True(diff is null, $"{name}: {diff}");
        }
    }
}
