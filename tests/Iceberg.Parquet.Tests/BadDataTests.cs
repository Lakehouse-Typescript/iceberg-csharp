using System.Text.Json.Nodes;
using Iceberg.Data;
using Iceberg.Parquet.Format;
using Iceberg.Parquet.Reading;
using Iceberg.Parquet.Thrift;
using Iceberg.Types;
using Iceberg.Variants;

namespace Iceberg.Parquet.Tests;

/// <summary>
/// Every file of parquet-testing's <c>bad_data/</c>: each one is either rejected on purpose, with an error naming
/// the defect, or (ARROW-GH-43605, which is valid) read exactly as pyarrow reads it.
/// </summary>
public class BadDataTests
{
    /// <summary>The defect of each rejected file, as a fragment of the error message.</summary>
    public static TheoryData<string, string> RejectedFiles() => new()
    {
        // Columns of one row group hold different numbers of rows (column 18 has fewer values than declared).
        { "ARROW-GH-41317.parquet", "fewer values" },
        // A page holds fewer repetition/definition levels than its header declares values.
        { "ARROW-GH-41321.parquet", "levels of column" },
        // The first repetition level of a column chunk is 1: the chunk does not start a record.
        { "ARROW-GH-45185.parquet", "repetition level" },
        // A required column holds nulls: its pages have fewer values than they declare.
        { "ARROW-GH-47662.parquet", "Truncated PLAIN data" },
        // FIXED_LEN_BYTE_ARRAY values written with a BYTE_ARRAY-only encoding.
        { "ARROW-RS-GH-11261-FLBA-DICT.parquet", "Unsupported encoding DeltaLengthByteArray for FixedLenByteArray" },
        // A dictionary page header declaring a negative number of values.
        { "ARROW-RS-GH-6229-DICTHEADER.parquet", "negative" },
        // A page with fewer repetition levels than values.
        { "ARROW-RS-GH-6229-LEVELS.parquet", "Truncated repetition levels" },
        // The Thrift schema is corrupted: an unknown physical type.
        { "PARQUET-1481.parquet", "physical type" },
    };

    [Theory]
    [MemberData(nameof(RejectedFiles))]
    public void RejectsCorruptFile(string file, string defect)
    {
        var e = Assert.ThrowsAny<IcebergException>(() =>
        {
            using var s = File.OpenRead(Fixtures.Path("bad_data", file));
            var schema = ParquetFormat.InferSchema(s);
            s.Position = 0;
            _ = ParquetFormat.Instance.Read(s, schema, ReadOptions.Default).Count();
        });
        Assert.True(e is ParquetException && e.Message.Contains(defect, StringComparison.OrdinalIgnoreCase), e.ToString());
    }

    /// <summary>ARROW-GH-43605: RLE dictionary indices with bit width 0 are valid (every index is 0).</summary>
    [Fact]
    public void ReadsDictionaryIndicesWithBitWidthZero()
    {
        var path = Fixtures.Path("bad_data", "ARROW-GH-43605.parquet");
        var expected = JsonNode.Parse(File.ReadAllText(path + ".expected.json"))!["rows"]!.AsArray();
        using var s = File.OpenRead(path);
        var schema = ParquetFormat.InferSchema(s);
        s.Position = 0;
        var rows = ParquetFormat.Instance.Read(s, schema, ReadOptions.Default).ToList();
        Assert.Equal(21186, rows.Count);
        Assert.Equal(expected.Count, rows.Count);
        for (var i = 0; i < rows.Count; i++)
        {
            var diff = Canonical.Diff(expected[i], Canonical.Row(rows[i].Row), $"row[{i}]");
            Assert.True(diff is null, diff);
        }
    }

    /// <summary>Every top-level file in bad_data/ has an expectation above (new files must be classified).</summary>
    [Fact]
    public void EveryBadDataFileIsClassified()
    {
        var classified = RejectedFiles().Select(r => (string)r[0]).Append("ARROW-GH-43605.parquet").Order().ToList();
        var present = Directory.EnumerateFiles(Fixtures.Path("bad_data"), "*.parquet").Select(f => Path.GetFileName(f)).Order().ToList();
        Assert.Equal(classified, present);
        var variants = Directory.EnumerateFiles(Fixtures.Path("bad_data", "variants"), "*.parquet").Select(f => Path.GetFileName(f)).Order().ToList();
        Assert.Equal(BadVariants().Select(r => (string)r[0]).Order().ToList(), variants);
    }

    // ---------------------------------------------------------------- variants

    /// <summary>The bad_data/variants files: unannotated <c>metadata</c>/<c>value</c> binaries and their defect.</summary>
    public static TheoryData<string, string> BadVariants() => new()
    {
        { "duplicate_field_offsets.parquet", "share the value" },
        { "field_id_out_of_range.parquet", "outside the dictionary" },
        { "int_overflow_in_bounds_check.parquet", "declares 2147483647 elements" },
        { "malformed_child_inside_well_formed_parent.parquet", "declares 268435456 elements" },
        { "negative_dictionary_size.parquet", "declares 4294967295 keys" },
        { "out_of_range_child_offset.parquet", "first element offset" },
        { "out_of_range_dictionary_size.parquet", "declares 255 keys" },
        { "out_of_range_element_count.parquet", "declares 268435456 elements" },
        { "over_deep_nested_children.parquet", "nested more than 500" },
        { "oversized_primitive_size.parquet", "exceeds its buffer" },
        { "short_string_length_exceeds_buffer.parquet", "short string of 7 bytes" },
        { "truncated_primitive_size.parquet", "truncated before its length" },
        { "unknown_primitive_type.parquet", "unknown primitive type 63" },
        { "variant_version_2_header.parquet", "metadata version 2" },
    };

    private static (byte[] Metadata, byte[] Value) ReadBinaries(string file)
    {
        using var s = File.OpenRead(Fixtures.Path("bad_data", "variants", file));
        var schema = ParquetFormat.InferSchema(s);
        Assert.Equal([TypeId.Binary, TypeId.Binary], schema.Columns.Select(c => c.Type.TypeId));
        s.Position = 0;
        var row = ParquetFormat.Instance.Read(s, schema, ReadOptions.Default).Single().Row;
        return ((byte[])row[0]!, (byte[])row[1]!);
    }

    [Theory]
    [MemberData(nameof(BadVariants))]
    public void ValidatorRejectsBadVariant(string file, string defect)
    {
        var (metadata, value) = ReadBinaries(file);
        var e = Assert.Throws<ParquetException>(() => VariantValidator.Validate(metadata, value));
        Assert.Contains(defect, e.Message, StringComparison.Ordinal);
    }

    /// <summary>The same bytes inside a VARIANT-annotated group: the reader rejects them.</summary>
    [Theory]
    [MemberData(nameof(BadVariants))]
    public void ReaderRejectsBadVariant(string file, string defect)
    {
        var wrapped = WrapAsVariant(File.ReadAllBytes(Fixtures.Path("bad_data", "variants", file)));
        using var s = new MemoryStream(wrapped);
        var schema = ParquetFormat.InferSchema(s);
        Assert.Equal(TypeId.Variant, Assert.Single(schema.Columns).Type.TypeId);
        s.Position = 0;
        var e = Assert.Throws<ParquetException>(() => ParquetFormat.Instance.Read(s, schema, ReadOptions.Default).ToList());
        Assert.Contains(defect, e.Message, StringComparison.Ordinal);
    }

    [Theory]
    [MemberData(nameof(BadVariants))]
    public void WriterRejectsBadVariant(string file, string defect)
    {
        var (metadata, value) = ReadBinaries(file);
        var schema = new Schema(NestedField.Optional(1, "v", IcebergTypes.Variant));
        var e = Assert.Throws<ValidationException>(() => TestIO.Write(schema, [new Record(schema, new Variant(metadata, value))]));
        Assert.Contains(defect, e.Message, StringComparison.Ordinal);
    }

    /// <summary>Nesting is limited to 500 levels below the root (as Parquet's Java variant parser does).</summary>
    [Theory]
    [InlineData(500, true)]
    [InlineData(501, false)]
    public void ValidatorLimitsNesting(int levels, bool valid)
    {
        byte[] value = [0];
        for (var i = 0; i < levels; i++)
        {
            // An array of one element with 2-byte offsets: header, count, offsets 0 and the element's length.
            value = [0x07, 1, 0, 0, (byte)value.Length, (byte)(value.Length >> 8), .. value];
        }

        byte[] metadata = [0x01, 0, 0];
        if (valid)
        {
            VariantValidator.Validate(metadata, value);
        }
        else
        {
            Assert.Contains("nested more than 500", Assert.Throws<ParquetException>(() => VariantValidator.Validate(metadata, value)).Message, StringComparison.Ordinal);
        }
    }

    /// <summary>The wrapping itself is sound: a valid variant wrapped the same way reads back.</summary>
    [Fact]
    public void WrappedValidVariantReads()
    {
        var plain = new Schema(NestedField.Required(1, "metadata", IcebergTypes.Binary), NestedField.Required(2, "value", IcebergTypes.Binary));
        var variant = Variant.Of(new Dictionary<string, object?> { ["a"] = 1L, ["b"] = new List<object?> { "x", null } });
        var file = TestIO.Write(plain, [new Record(plain, variant.Metadata, variant.Value)]).Bytes;
        using var s = new MemoryStream(WrapAsVariant(file));
        var schema = ParquetFormat.InferSchema(s);
        s.Position = 0;
        var row = ParquetFormat.Instance.Read(s, schema, ReadOptions.Default).Single().Row;
        Assert.Equal(variant, row[0]);
    }

    /// <summary>
    /// Rewrites the footer of a file with top-level <c>metadata</c> and <c>value</c> binary columns so that both
    /// sit in a required VARIANT-annotated group <c>v</c>; the column data is unchanged.
    /// </summary>
    internal static byte[] WrapAsVariant(byte[] file)
    {
        var footerLength = BitConverter.ToInt32(file, file.Length - 8);
        var footerStart = file.Length - 8 - footerLength;
        var meta = FileMetaData.Read(new CompactReader(file, footerStart, footerLength));
        var root = meta.Schema[0];
        Assert.Equal(2, root.NumChildren);
        root.NumChildren = 1;
        var group = new SchemaElement
        {
            Name = "v",
            RepetitionType = Repetition.Required,
            NumChildren = 2,
            FieldId = 1,
            LogicalType = new LogicalType(LogicalKind.Variant) { SpecificationVersion = 1 },
        };
        meta.Schema.Insert(1, group);
        meta.Schema[2].FieldId = 2;
        meta.Schema[3].FieldId = 3;
        foreach (var column in meta.RowGroups.SelectMany(rg => rg.Columns))
        {
            column.MetaData!.PathInSchema.Insert(0, "v");
        }

        var footer = meta.Serialize();
        return [.. file.AsSpan(0, footerStart), .. footer, .. BitConverter.GetBytes(footer.Length), .. "PAR1"u8];
    }
}
