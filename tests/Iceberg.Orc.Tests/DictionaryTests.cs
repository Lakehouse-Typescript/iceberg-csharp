using Iceberg.Orc.Proto;
using Iceberg.Types;

namespace Iceberg.Orc.Tests;

/// <summary>String dictionary encoding on write (DICTIONARY_V2 when it pays off, else DIRECT_V2).</summary>
public class DictionaryTests
{
    private static readonly Schema Schema = new(
        NestedField.Required(1, "id", IcebergTypes.Int),
        NestedField.Optional(2, "category", IcebergTypes.String),
        NestedField.Optional(3, "note", IcebergTypes.String),
        NestedField.Optional(4, "tags", new ListType(5, IcebergTypes.String, false)));

    private static List<Record> Rows(int count) => Enumerable.Range(0, count).Select(i => new Record(Schema,
        i,
        i % 11 == 0 ? null : $"cat-{i % 17}",
        $"note {i} ✓",
        new List<object?> { $"t{i % 3}", i % 5 == 0 ? null : "zz" })).ToList();

    private static Dictionary<int, OrcEncodingKind> Encodings(byte[] file)
    {
        var reader = OrcFileReader.Open(new MemoryStream(file));
        var stripe = reader.OpenStripe(0);
        return Enumerable.Range(0, reader.Footer.Types.Count).ToDictionary(c => c, c => stripe.Encoding(c).Kind);
    }

    [Fact]
    public void LowCardinalityStringsUseDictionaries()
    {
        var rows = Rows(2000);
        var (bytes, _, _) = OrcTestUtil.Write(Schema, rows);
        var encodings = Encodings(bytes);
        Assert.Equal(OrcEncodingKind.DictionaryV2, encodings[2]); // 17 distinct values
        Assert.Equal(OrcEncodingKind.DirectV2, encodings[3]);     // all distinct
        Assert.Equal(OrcEncodingKind.DictionaryV2, encodings[5]); // list elements: 3 distinct
        var read = OrcTestUtil.ReadAll(bytes, Schema);
        Assert.Equal(rows.Select(r => Canonical.Row(Schema.AsStruct, r)), read.Select(r => Canonical.Row(Schema.AsStruct, r.Row)));

        var reader = OrcFileReader.Open(new MemoryStream(bytes));
        Assert.Equal(17u, reader.OpenStripe(0).Encoding(2).DictionarySize);
    }

    [Theory]
    [InlineData("write.orc.dictionary-key-size-threshold", "0", "DirectV2", "DirectV2")]
    [InlineData("orc.dictionary.key.threshold", "1", "DictionaryV2", "DictionaryV2")]
    [InlineData("orc.dictionary.key.threshold", "0.005", "DirectV2", "DirectV2")]
    public void ThresholdIsConfigurable(string property, string value, string categoryKind, string noteKind)
    {
        var category = Enum.Parse<OrcEncodingKind>(categoryKind);
        var note = Enum.Parse<OrcEncodingKind>(noteKind);
        var rows = Rows(1000);
        var (bytes, _, _) = OrcTestUtil.Write(Schema, rows, new Dictionary<string, string> { [property] = value });
        var encodings = Encodings(bytes);
        Assert.Equal((category, note), (encodings[2], encodings[3]));
        var read = OrcTestUtil.ReadAll(bytes, Schema);
        Assert.Equal(rows.Select(r => Canonical.Row(Schema.AsStruct, r)), read.Select(r => Canonical.Row(Schema.AsStruct, r.Row)));
    }

    [Fact]
    public void EncodingIsChosenPerStripe()
    {
        var rows = Enumerable.Range(0, 3000).Select(i => new Record(Schema, i, i < 1500 ? "same" : $"unique-{i}", "n", null)).ToList();
        var (bytes, _, splits) = OrcTestUtil.Write(Schema, rows, new Dictionary<string, string> { ["write.orc.stripe-size-bytes"] = "30000" });
        Assert.True(splits!.Count > 1);
        var reader = OrcFileReader.Open(new MemoryStream(bytes));
        var kinds = Enumerable.Range(0, reader.Footer.Stripes.Count).Select(s => reader.OpenStripe(s).Encoding(2).Kind).ToList();
        Assert.Equal(OrcEncodingKind.DictionaryV2, kinds[0]);
        Assert.Equal(OrcEncodingKind.DirectV2, kinds[^1]);
        Assert.Equal(rows.Select(r => r[1]), OrcTestUtil.ReadAll(bytes, Schema).Select(r => r.Row[1]));
    }
}
