using System.Security.Cryptography;
using System.Text;
using Iceberg.Data;
using Iceberg.Orc.Proto;
using Iceberg.Types;

namespace Iceberg.Orc.Tests;

/// <summary>ORC column encryption: reading other writers' encrypted files and the files this library writes.</summary>
public class EncryptionTests
{
    private static Schema InferSchema(string path)
    {
        using var stream = File.OpenRead(path);
        return OrcFormat.ReadSchema(stream);
    }

    private static List<Record> Read(string path, Schema schema, ReadOptions? options = null, IReadOnlyDictionary<string, byte[]>? keys = null)
    {
        using var stream = File.OpenRead(path);
        return OrcFormat.Instance.Read(stream, schema, options ?? ReadOptions.Default, keys).Select(r => r.Row).ToList();
    }

    [Fact]
    public void JavaEncryptedFileDecryptsWithItsMasterKey()
    {
        // Written by ORC Java 2.3.1 with InMemoryKeystore key "master" version 1 = 0x31 x 16 (orc-go test data).
        var path = Fixtures.CorpusFile("java-encrypted.orc");
        var schema = InferSchema(path);
        var key = Enumerable.Repeat((byte)0x31, 16).ToArray();

        var byName = Read(path, schema, keys: new Dictionary<string, byte[]> { ["master@1"] = key });
        Assert.Equal(["apache-secret-0", "apache-secret-1", "apache-secret-2"], byName.Select(r => (string?)r["secret"]));
        Assert.Equal([200L, 201L, 202L], byName.Select(r => (long?)r["clear"]));

        // The Iceberg file key (ReadOptions.Encryption) is tried for every key in the file.
        var byFileKey = Read(path, schema, new ReadOptions { Encryption = new FileEncryptionKey(key, []) });
        Assert.Equal(byName.Select(r => r["secret"]), byFileKey.Select(r => r["secret"]));

        // Without the key, the masked copy ("nullify") is returned.
        Assert.All(Read(path, schema), r => Assert.Null(r["secret"]));
    }

    [Theory]
    [InlineData("encrypted-sample1.orc", "Dongjoon Hyun")]
    [InlineData("encrypted-sample2.orc", "William Hyun")]
    public void SparkSamplesReturnTheirMasksWithoutTheKey(string name, string person)
    {
        // Apache ORC's examples/encrypted files: Spark wrote them through a Hadoop KMS (key "pii", in the repository's
        // kms.keystore) with masks nullify:ssn and sha256:email; "name" is not encrypted.
        var path = Fixtures.CorpusFile(name);
        var schema = InferSchema(path);
        var row = Assert.Single(Read(path, schema));
        Assert.Null(row["ssn"]);
        Assert.Equal(person, row["name"]);
        Assert.Matches("^[0-9A-F]{64}$", (string)row["email"]!);

        using var stream = File.OpenRead(path);
        var file = OrcFileReader.Open(stream);
        var encryption = file.Footer.Encryption!;
        Assert.Equal(("pii", OrcEncryptionAlgorithm.AesCtr256), (encryption.Keys[0].KeyName, encryption.Keys[0].Algorithm));
        Assert.Equal(["nullify", "sha256"], encryption.Masks.Select(m => m.Name));
        Assert.Equal([1, 2], encryption.Variants.Select(v => v.Root));
    }

    [Fact]
    public void Sha256MaskHoldsTheHashOfTheValue()
    {
        // Spark's OrcEncryptionSuite wrote sample1 from ("123456789", "dongjoon@apache.org", "Dongjoon Hyun").
        var path = Fixtures.CorpusFile("encrypted-sample1.orc");
        var row = Assert.Single(Read(path, InferSchema(path)));
        Assert.Equal(Convert.ToHexString(SHA256.HashData("dongjoon@apache.org"u8)), row["email"]);
    }

    [Fact]
    public void WrongKeyIsRejected()
    {
        var path = Fixtures.CorpusFile("java-encrypted.orc");
        var wrong = new ReadOptions { Encryption = new FileEncryptionKey(Enumerable.Repeat((byte)0x32, 16).ToArray(), []) };
        using var stream = File.OpenRead(path);
        var e = Assert.Throws<InvalidDataException>(() => OrcFormat.Instance.Read(stream, InferSchema(path), wrong));
        Assert.Contains("key", e.Message, StringComparison.Ordinal);
    }
    // ---- writing ----

    private static readonly byte[] FileKey = Enumerable.Range(0x40, 16).Select(i => (byte)i).ToArray();

    [Theory]
    [InlineData(16, "zlib")]
    [InlineData(32, "none")]
    [InlineData(16, "snappy")]
    public void EncryptedFilesRoundTripWithTheKeyAndMaskWithout(int keyLength, string codec)
    {
        var key = Enumerable.Range(1, keyLength).Select(i => (byte)(i * 7)).ToArray();
        var rows = SampleData.AllTypesRows(700, seed: 5);
        using var output = new MemoryStream();
        var appender = OrcFormat.Instance.CreateAppender(output, SampleData.AllTypes, new WriteOptions
        {
            Encryption = new FileEncryptionKey(key, [1, 2, 3]),
            Properties = new Dictionary<string, string>
            {
                ["write.orc.compression-codec"] = codec,
                ["write.orc.stripe-size-bytes"] = "40000",
                ["write.orc.row-index-stride"] = "100",
                ["write.orc.bloom.filter.columns"] = "id,s",
            },
        });
        foreach (var row in rows)
        {
            appender.Add(row);
        }

        appender.Close();
        var bytes = output.ToArray();
        Assert.True(appender.SplitOffsets!.Count > 1);
        Assert.Equal(700, appender.Metrics.RecordCount);
        var readable = new Schema(0, SampleData.AllTypes.Columns.Where(c => c.Type.TypeId != TypeId.Unknown));

        var withKey = OrcFormat.Instance.Read(new MemoryStream(bytes), readable, new ReadOptions { Encryption = new FileEncryptionKey(key, [1, 2, 3]) }).ToList();
        Assert.Equal(rows.Select(r => Canonical.Row(SampleData.AllTypes.AsStruct, r)),
            withKey.Select(r => Canonical.Row(SampleData.AllTypes.AsStruct, Pad(r.Row))));

        // Without the key every column reads its "nullify" mask, even required ones.
        var withoutKey = OrcFormat.Instance.Read(new MemoryStream(bytes), readable, ReadOptions.Default).ToList();
        Assert.Equal(700, withoutKey.Count);
        Assert.All(withoutKey, r => Assert.All(r.Row.Values, Assert.Null));

        var file = OrcFileReader.Open(new MemoryStream(bytes));
        var encryption = file.Footer.Encryption!;
        Assert.Equal(OrcKeyProviderKind.Hadoop, encryption.KeyProvider);
        Assert.Equal(("iceberg-file-key", 0u), (encryption.Keys[0].KeyName, encryption.Keys[0].KeyVersion));
        Assert.Equal(keyLength == 16 ? OrcEncryptionAlgorithm.AesCtr128 : OrcEncryptionAlgorithm.AesCtr256, encryption.Keys[0].Algorithm);
        Assert.Equal(file.Schema.Children.Select(c => c.Id), encryption.Variants.Select(v => v.Root));
        Assert.Equal("nullify", Assert.Single(encryption.Masks).Name);
        Assert.Equal(1UL, file.Footer.Stripes[0].EncryptStripeId);
        Assert.Equal(encryption.Variants.Count, file.Footer.Stripes[0].EncryptedLocalKeys.Count);
        Assert.All(file.Footer.Stripes.Skip(1), s => Assert.Empty(s.EncryptedLocalKeys));

        // Unencrypted statistics describe the masked data; the decrypted ones the real data.
        Assert.Equal(0UL, file.FileStatistics[1].NumberOfValues);
        var keyed = OrcFileReader.Open(new MemoryStream(bytes), new OrcKeyring(key, null));
        Assert.Equal(700UL, keyed.FileStatistics[1].NumberOfValues);
        Assert.Equal(700L, keyed.StripeStatistics!.Sum(s => (long)(s[1].NumberOfValues ?? 0)));
        Assert.Equal(0L, file.StripeStatistics!.Sum(s => (long)(s[1].NumberOfValues ?? 0)));

        // Filters use the decrypted row indexes and bloom filters (and only with the key).
        var filter = Expressions.Binder.Bind(readable, Expressions.Expr.Equal("id", (long)rows[333][0]!));
        var trace = new OrcReadTrace();
        var hits = OrcFormat.Instance.ReadCore(new MemoryStream(bytes), readable,
            new ReadOptions { Filter = filter, Encryption = new FileEncryptionKey(key, []) }, new OrcReadSettings { Trace = trace }).ToList();
        Assert.Contains(hits, h => h.Position == 333);
        Assert.True(hits.Count <= 100);
    }

    private static Record Pad(Record row)
    {
        // Re-insert the omitted unknown column so rows compare against the written schema.
        var values = new object?[SampleData.AllTypes.Columns.Count];
        var j = 0;
        for (var i = 0; i < values.Length; i++)
        {
            values[i] = SampleData.AllTypes.Columns[i].Type.TypeId == TypeId.Unknown ? null : row[j++];
        }

        return new Record(SampleData.AllTypes, values);
    }

    [Fact]
    public void WrongKeyForWrittenFileIsRejected()
    {
        var schema = new Schema(NestedField.Required(1, "id", IcebergTypes.Long), NestedField.Optional(2, "secret", IcebergTypes.String));
        using var output = new MemoryStream();
        using (var appender = OrcFormat.Instance.CreateAppender(output, schema, new WriteOptions { Encryption = new FileEncryptionKey(FileKey, []) }))
        {
            appender.Add(new Record(schema, 1L, "s"));
        }

        var wrong = Enumerable.Repeat((byte)9, 16).ToArray();
        Assert.Throws<InvalidDataException>(() => OrcFormat.Instance.Read(new MemoryStream(output.ToArray()), schema, new ReadOptions { Encryption = new FileEncryptionKey(wrong, []) }));
        Assert.Equal("s", Assert.Single(OrcFormat.Instance.Read(new MemoryStream(output.ToArray()), schema, new ReadOptions { Encryption = new FileEncryptionKey(FileKey, []) })).Row[1]);
    }

    [Fact]
    public void FormatAdvertisesNativeEncryption()
    {
        Assert.True(((IFileFormat)OrcFormat.Instance).SupportsNativeEncryption);
        Assert.Throws<NotSupportedException>(() => OrcFormat.Instance.CreateAppender(new MemoryStream(), new Schema(NestedField.Optional(1, "a", IcebergTypes.Int)),
            new WriteOptions { Encryption = new FileEncryptionKey(new byte[24], []) }));
    }
    [Fact]
    public void Sha256MaskIsWrittenForReadersWithoutTheKey()
    {
        var schema = new Schema(
            NestedField.Required(1, "id", IcebergTypes.Long),
            NestedField.Optional(2, "email", IcebergTypes.String),
            NestedField.Optional(3, "blob", IcebergTypes.Binary),
            NestedField.Optional(4, "contact", new StructType(NestedField.Optional(5, "phone", IcebergTypes.String), NestedField.Optional(6, "age", IcebergTypes.Int))),
            NestedField.Optional(7, "aliases", new ListType(8, IcebergTypes.String, false)));
        var contact = (StructType)schema.Columns[3].Type;
        var rows = new[]
        {
            new Record(schema, 1L, "dongjoon@apache.org", new byte[] { 1, 2, 3 }, new Record(contact, "555", 40), new List<object?> { "a", null }),
            new Record(schema, 2L, null, null, null, null),
        };
        using var output = new MemoryStream();
        using (var appender = OrcFormat.Instance.CreateAppender(output, schema, new WriteOptions
        {
            Encryption = new FileEncryptionKey(FileKey, []),
            Properties = new Dictionary<string, string> { ["write.orc.encryption.mask"] = "sha256" },
        }))
        {
            foreach (var row in rows)
            {
                appender.Add(row);
            }
        }

        var bytes = output.ToArray();
        Assert.Equal("sha256", Assert.Single(OrcFileReader.Open(new MemoryStream(bytes)).Footer.Encryption!.Masks).Name);
        var masked = OrcFormat.Instance.Read(new MemoryStream(bytes), schema, ReadOptions.Default).Select(r => r.Row).ToList();
        string Hash(string s) => Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(s)));
        Assert.Null(masked[0]["id"]);
        Assert.Equal("841626795E7D351555B835A002E3BF10669DE9B81C95A3D59E10865AC37EA7C3", masked[0]["email"]); // as in Spark's sample
        Assert.Equal(SHA256.HashData(new byte[] { 1, 2, 3 }), (byte[])masked[0]["blob"]!);
        Assert.Equal(Hash("555"), ((Record)masked[0]["contact"]!)["phone"]);
        Assert.Null(((Record)masked[0]["contact"]!)["age"]);
        Assert.Equal(new List<object?> { Hash("a"), null }, (List<object?>)masked[0]["aliases"]!);
        Assert.All(masked[1].Values, Assert.Null);

        var real = OrcFormat.Instance.Read(new MemoryStream(bytes), schema, new ReadOptions { Encryption = new FileEncryptionKey(FileKey, []) }).Select(r => r.Row).ToList();
        Assert.Equal(rows, real);
    }
}
