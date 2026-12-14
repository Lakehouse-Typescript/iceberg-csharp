using System.Security.Cryptography;
using System.Text;
using Iceberg.Data;
using Iceberg.Expressions;
using Iceberg.Types;

namespace Iceberg.Orc.Tests;

/// <summary>
/// String values longer than a .NET string can hold are <see cref="Utf8String"/>s. The code paths are exercised with
/// a lowered limit (<see cref="OrcStrings.OverrideMaxStringLength"/>), and once with a real value above the limit.
/// </summary>
public class LongStringTests(Xunit.Abstractions.ITestOutputHelper output)
{
    private static readonly Schema Schema = new(
        NestedField.Required(1, "id", IcebergTypes.Int),
        NestedField.Optional(2, "s", IcebergTypes.String),
        NestedField.Optional(3, "tags", new ListType(4, IcebergTypes.String, false)),
        NestedField.Optional(5, "attrs", new MapType(6, IcebergTypes.String, 7, IcebergTypes.String, false)));

    private const int Limit = 12;

    private static List<Record> Rows(Func<string, object> wrap) => Enumerable.Range(0, 400).Select(i => new Record(Schema,
        i,
        i % 9 == 0 ? null : wrap(i % 3 == 0 ? $"short-{i % 4}" : $"a much longer value ✓ {i % 5}"),
        new List<object?> { wrap($"tag-{i % 2}"), i % 4 == 0 ? null : wrap($"a long list element {i}") },
        new List<KeyValuePair<object?, object?>> { new(wrap($"key {i} beyond the limit"), wrap("v")) })).ToList();

    private static object Long(string s) => new Utf8String(Encoding.UTF8.GetBytes(s));

    [Theory]
    [InlineData("0.8")] // dictionary for the low-cardinality columns
    [InlineData("0")]   // direct only
    public void LongValuesReadBackAsUtf8String(string threshold)
    {
        using var _ = OrcStrings.OverrideMaxStringLength(Limit);
        var rows = Rows(s => s.Length > 5 && s.Contains("long", StringComparison.Ordinal) ? Long(s) : s);
        var (bytes, metrics, _) = OrcTestUtil.Write(Schema, rows, new Dictionary<string, string>
        {
            ["write.orc.dictionary-key-size-threshold"] = threshold,
            ["write.orc.row-index-stride"] = "100",
            ["write.orc.bloom.filter.columns"] = "s",
        });
        var read = OrcTestUtil.ReadAll(bytes, Schema);
        Assert.Equal(rows.Count, read.Count);
        for (var i = 0; i < rows.Count; i++)
        {
            Assert.True(rows[i].Equals(read[i].Row), $"row {i}");
            foreach (var value in StringsOf(read[i].Row))
            {
                // Values above the limit come back as UTF-8; the rest as strings.
                Assert.Equal(Encoding.UTF8.GetByteCount(Text(value)) > Limit, value is Utf8String);
            }
        }

        Assert.Equal(400 - 45, metrics.ValueCounts![2] - metrics.NullValueCounts![2]);
        Assert.NotNull(metrics.LowerBounds![2]);

        // Bloom filters and statistics take both representations of the literal.
        foreach (var literal in new object[] { "a much longer value ✓ 1", Long("a much longer value ✓ 1") })
        {
            var filter = Binder.Bind(Schema, Expr.Equal("s", "a much longer value ✓ 1"));
            var hits = OrcFormat.Instance.Read(new MemoryStream(bytes), Schema, new ReadOptions { Filter = filter }).ToList();
            Assert.Contains(hits, h => h.Row[1] is not null && Text(h.Row[1]!) == "a much longer value ✓ 1");
            Assert.True(StripeFilter.MightContain(
                OrcBloomFilter.FromProto(OrcFileReader.Open(new MemoryStream(bytes)).OpenStripe(0).BloomFilters(2)!.Value.Filters[1])!,
                OrcFileReader.Open(new MemoryStream(bytes)).Schema.Children[1], IcebergTypes.String, literal, false));
        }
    }

    [Fact]
    public void MasksTreatUtf8StringLikeTheSameString()
    {
        var text = "Héllo, Wörld 123 ✓ 😀";
        foreach (var description in InteropTests.RedactMasks.Append("sha256"))
        {
            var mask = ValueMask.Create(MaskDescription.Parse(description));
            var fromString = mask.Apply(IcebergTypes.String, text);
            var fromUtf8 = mask.Apply(IcebergTypes.String, Long(text));
            Assert.Equal(fromString is byte[] b1 ? Convert.ToHexString(b1) : fromString, fromUtf8 is byte[] b2 ? Convert.ToHexString(b2) : fromUtf8);
        }

        // Encrypted file with a redact mask: masked long values are also read back as Utf8String.
        using var _ = OrcStrings.OverrideMaxStringLength(Limit);
        var rows = Rows(s => s.Length > Limit ? Long(s) : s);
        using var encrypted = new MemoryStream();
        using (var appender = OrcFormat.Instance.CreateAppender(encrypted, Schema, new WriteOptions
        {
            Encryption = new FileEncryptionKey(InteropTests.EncryptionKey, []),
            Properties = new Dictionary<string, string> { ["write.orc.encryption.mask"] = "redact" },
        }))
        {
            foreach (var row in rows)
            {
                appender.Add(row);
            }
        }

        var masked = OrcFormat.Instance.Read(new MemoryStream(encrypted.ToArray()), Schema, ReadOptions.Default).ToList();
        var value = masked.Select(r => r.Row[1]).First(v => v is Utf8String);
        Assert.Equal("x xxxx xxxxxx xxxxx $ 9", Text(value!));
        var real = OrcFormat.Instance.Read(new MemoryStream(encrypted.ToArray()), Schema, new ReadOptions { Encryption = new FileEncryptionKey(InteropTests.EncryptionKey, []) }).ToList();
        Assert.Equal(rows, real.Select(r => r.Row));
    }

    [Fact]
    public void ValueAboveTheDotNetStringLimitRoundTrips()
    {
        // About 1 GiB per copy; skipped on machines without room for a few copies (the GC reports its limit after a collection).
        GC.Collect();
        if (GC.GetGCMemoryInfo().TotalAvailableMemoryBytes < 16L * 1024 * 1024 * 1024)
        {
            output.WriteLine($"skipped: only {GC.GetGCMemoryInfo().TotalAvailableMemoryBytes} bytes available");
            return;
        }

        var schema = new Schema(NestedField.Required(1, "id", IcebergTypes.Int), NestedField.Optional(2, "s", IcebergTypes.String));
        var huge = new byte[Utf8String.MaxDotNetStringLength + 1];
        huge.AsSpan().Fill((byte)'a');
        "✓"u8.CopyTo(huge.AsSpan(huge.Length - 3));
        var expectedHash = SHA256.HashData(huge);
        byte[] file;
        using (var stream = new MemoryStream())
        {
            using (var appender = OrcFormat.Instance.CreateAppender(stream, schema, new WriteOptions
            {
                Properties = new Dictionary<string, string> { ["write.orc.compression-codec"] = "none" },
            }))
            {
                appender.Add(new Record(schema, 1, new Utf8String(huge)));
                appender.Add(new Record(schema, 2, "small"));
            }

            file = stream.ToArray();
        }

        huge = null!;
        var rows = OrcFormat.Instance.Read(new MemoryStream(file), schema, ReadOptions.Default).Select(r => r.Row).ToList();
        var value = Assert.IsType<Utf8String>(rows[0][1]);
        Assert.Equal(Utf8String.MaxDotNetStringLength + 1, value.ByteLength);
        Assert.Equal(expectedHash, SHA256.HashData(value.Bytes));
        Assert.Equal("small", rows[1][1]);
    }

    private static string Text(object value) => value is Utf8String u ? Encoding.UTF8.GetString(u.Bytes) : (string)value;

    private static IEnumerable<object> StringsOf(Record row)
    {
        if (row[1] is { } s)
        {
            yield return s;
        }

        foreach (var t in ((List<object?>)row[2]!).OfType<object>())
        {
            yield return t;
        }

        foreach (var (k, v) in (List<KeyValuePair<object?, object?>>)row[3]!)
        {
            yield return k!;
            yield return v!;
        }
    }
}
