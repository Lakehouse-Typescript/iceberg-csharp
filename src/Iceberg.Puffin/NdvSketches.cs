using System.Globalization;
using Iceberg.Data;
using Iceberg.Types;

namespace Iceberg.Puffin;

/// <summary>
/// NDV (number of distinct values) statistics as <c>apache-datasketches-theta-v1</c> Puffin blobs, computed the way
/// Apache Iceberg's Spark action does (<c>ThetaSketchAgg</c> + <c>NDVSketchUtil</c>): an Alpha-family theta sketch
/// (k = 4096, seed 9001) per column fed with Iceberg's single-value binary serialization of each non-null value,
/// partial sketches merged with a theta union, the result stored as a compact sketch in a zstd-compressed blob whose
/// <c>ndv</c> property is the estimate truncated to an integer.
/// </summary>
public static class NdvSketches
{
    /// <summary>The family Iceberg uses for NDV sketches.</summary>
    public const ThetaSketchFamily IcebergFamily = ThetaSketchFamily.Alpha;

    /// <summary>Creates an empty update sketch configured like Iceberg's (Alpha family by default).</summary>
    public static UpdateThetaSketch NewSketch(
        int lgNominalEntries = ThetaSketches.DefaultLgNominalEntries,
        ThetaSketchFamily family = IcebergFamily) =>
        new(lgNominalEntries, ThetaSketches.DefaultSeed, 1f, family);

    /// <summary>Builds an update sketch over the non-null values of one column of type <paramref name="type"/>.</summary>
    public static UpdateThetaSketch Compute(
        IcebergType type,
        IEnumerable<object?> values,
        int lgNominalEntries = ThetaSketches.DefaultLgNominalEntries,
        ThetaSketchFamily family = IcebergFamily)
    {
        ArgumentNullException.ThrowIfNull(values);
        CheckSupported(type);
        var sketch = NewSketch(lgNominalEntries, family);
        foreach (var value in values)
        {
            sketch.Update(type, value);
        }

        return sketch;
    }

    /// <summary>
    /// Merges partial sketches (e.g. one per data file or partition) the way Spark's final aggregation does: each
    /// partial is folded into the running result with a fresh k = 4096 theta union. A single partial goes through the
    /// union too, which trims an Alpha sketch to at most k hashes, so this is also the finishing step for one sketch.
    /// </summary>
    public static CompactThetaSketch Merge(IEnumerable<CompactThetaSketch> partials)
    {
        ArgumentNullException.ThrowIfNull(partials);
        CompactThetaSketch? result = null;
        foreach (var partial in partials)
        {
            var union = new ThetaUnion();
            if (result is not null)
            {
                union.Update(result);
            }

            union.Update(partial);
            result = union.Result();
        }

        return result ?? CompactThetaSketch.Empty();
    }

    /// <summary>The sketch Iceberg would store for one column computed from this update sketch.</summary>
    public static CompactThetaSketch Finish(UpdateThetaSketch sketch)
    {
        ArgumentNullException.ThrowIfNull(sketch);
        return Merge([sketch.Compact()]);
    }

    /// <summary>The value of the blob's <c>ndv</c> property: the estimate truncated to a long, as Java's <c>(long)</c> cast.</summary>
    public static long NdvEstimate(CompactThetaSketch sketch)
    {
        ArgumentNullException.ThrowIfNull(sketch);
        return ThetaSketches.JavaToLong(sketch.Estimate);
    }

    /// <summary>Builds the <c>apache-datasketches-theta-v1</c> blob for one column, with the <c>ndv</c> property.</summary>
    /// <param name="sketch">The column's (finished) sketch.</param>
    /// <param name="fieldId">The column's field id.</param>
    /// <param name="snapshotId">Snapshot the statistics were computed from.</param>
    /// <param name="sequenceNumber">Sequence number of that snapshot.</param>
    /// <param name="compression">Blob codec; Iceberg's Spark action uses zstd.</param>
    public static PuffinBlob ToBlob(
        CompactThetaSketch sketch,
        int fieldId,
        long snapshotId,
        long sequenceNumber,
        PuffinCompressionCodec compression = PuffinCompressionCodec.Zstd)
    {
        ArgumentNullException.ThrowIfNull(sketch);
        return new PuffinBlob
        {
            Type = StandardBlobTypes.ApacheDataSketchesThetaV1,
            Fields = [fieldId],
            SnapshotId = snapshotId,
            SequenceNumber = sequenceNumber,
            Data = sketch.Serialize(),
            Compression = compression,
            Properties = new OrderedDictionary<string, string>
            {
                [StandardBlobTypes.NdvProperty] = NdvEstimate(sketch).ToString(CultureInfo.InvariantCulture),
            },
        };
    }

    /// <summary>Reads the theta sketch stored in an <c>apache-datasketches-theta-v1</c> blob.</summary>
    /// <exception cref="ArgumentException">The blob has another type.</exception>
    public static CompactThetaSketch ReadSketch(PuffinReader reader, BlobMetadata blob)
    {
        ArgumentNullException.ThrowIfNull(reader);
        ArgumentNullException.ThrowIfNull(blob);
        if (blob.Type != StandardBlobTypes.ApacheDataSketchesThetaV1)
        {
            throw new ArgumentException($"Blob type {blob.Type} is not {StandardBlobTypes.ApacheDataSketchesThetaV1}", nameof(blob));
        }

        return CompactThetaSketch.Deserialize(reader.ReadBlob(blob));
    }

    /// <summary>True when the type has a single-value binary serialization usable for NDV sketches.</summary>
    public static bool IsSupported(IcebergType type)
    {
        ArgumentNullException.ThrowIfNull(type);
        return type.TypeId is TypeId.Boolean or TypeId.Int or TypeId.Long or TypeId.Float or TypeId.Double
            or TypeId.Date or TypeId.Time or TypeId.Timestamp or TypeId.TimestampTz or TypeId.TimestampNs
            or TypeId.TimestampTzNs or TypeId.String or TypeId.Uuid or TypeId.Fixed or TypeId.Binary or TypeId.Decimal;
    }

    /// <summary>Throws unless <see cref="IsSupported"/>.</summary>
    internal static void CheckSupported(IcebergType type)
    {
        if (!IsSupported(type))
        {
            throw new NotSupportedException($"NDV sketches are not supported for type {type}");
        }
    }
}

/// <summary>
/// Accumulates NDV theta sketches for several columns of a table while rows are scanned, then produces one
/// <c>apache-datasketches-theta-v1</c> blob per column, matching Iceberg's Spark action (Alpha sketches finished
/// through a theta union, zstd blobs, truncated <c>ndv</c>). Columns may be nested in structs, but not in lists or maps.
/// </summary>
public sealed class NdvSketchCollector
{
    private readonly List<Column> _columns = [];

    /// <param name="schema">Schema the rows are shaped by.</param>
    /// <param name="fieldIds">Primitive columns to sketch.</param>
    /// <param name="lgNominalEntries">log2 of the sketches' nominal entries.</param>
    /// <param name="family">Sketch family (Alpha, as Iceberg, by default).</param>
    public NdvSketchCollector(
        Schema schema,
        IEnumerable<int> fieldIds,
        int lgNominalEntries = ThetaSketches.DefaultLgNominalEntries,
        ThetaSketchFamily family = NdvSketches.IcebergFamily)
    {
        ArgumentNullException.ThrowIfNull(schema);
        ArgumentNullException.ThrowIfNull(fieldIds);
        foreach (var fieldId in fieldIds.Distinct())
        {
            var field = schema.FindField(fieldId) ?? throw new ArgumentException($"Field {fieldId} is not in the schema", nameof(fieldIds));
            NdvSketches.CheckSupported(field.Type);
            if (schema.IsInRepeatedField(fieldId))
            {
                throw new NotSupportedException($"Field {fieldId} is inside a list or map; NDV sketches need one value per row");
            }

            _columns.Add(new Column(fieldId, field.Type, PathTo(schema, fieldId), NdvSketches.NewSketch(lgNominalEntries, family)));
        }
    }

    /// <summary>The field ids being sketched, in order.</summary>
    public IReadOnlyList<int> FieldIds => _columns.Select(c => c.FieldId).ToArray();

    /// <summary>The update sketch of one column.</summary>
    public UpdateThetaSketch this[int fieldId] =>
        _columns.FirstOrDefault(c => c.FieldId == fieldId)?.Sketch ?? throw new KeyNotFoundException($"Field {fieldId} is not being sketched");

    /// <summary>The finished sketch Iceberg would store for one column.</summary>
    public CompactThetaSketch Result(int fieldId) => NdvSketches.Finish(this[fieldId]);

    /// <summary>Offers every sketched column of <paramref name="row"/>.</summary>
    public void Add(Record row)
    {
        ArgumentNullException.ThrowIfNull(row);
        foreach (var column in _columns)
        {
            column.Sketch.Update(column.Type, ValueAt(row, column.Path));
        }
    }

    /// <summary>Offers every row.</summary>
    public void AddAll(IEnumerable<Record> rows)
    {
        ArgumentNullException.ThrowIfNull(rows);
        foreach (var row in rows)
        {
            Add(row);
        }
    }

    /// <summary>One blob per column, in <see cref="FieldIds"/> order.</summary>
    public IReadOnlyList<PuffinBlob> ToBlobs(long snapshotId, long sequenceNumber, PuffinCompressionCodec compression = PuffinCompressionCodec.Zstd) =>
        _columns.Select(c => NdvSketches.ToBlob(NdvSketches.Finish(c.Sketch), c.FieldId, snapshotId, sequenceNumber, compression)).ToArray();

    /// <summary>Writes the blobs of every column to a Puffin statistics file.</summary>
    public PuffinWriteResult WriteTo(
        Stream output,
        long snapshotId,
        long sequenceNumber,
        PuffinCompressionCodec compression = PuffinCompressionCodec.Zstd,
        PuffinWriterOptions? options = null,
        bool leaveOpen = false)
    {
        using var writer = new PuffinWriter(output, options, leaveOpen);
        foreach (var blob in ToBlobs(snapshotId, sequenceNumber, compression))
        {
            writer.Write(blob);
        }

        return writer.Finish();
    }

    private static int[] PathTo(Schema schema, int fieldId)
    {
        var ids = new List<int>();
        for (int? id = fieldId; id is not null; id = schema.ParentId(id.Value))
        {
            ids.Insert(0, id.Value);
        }

        var positions = new int[ids.Count];
        IcebergType current = schema.AsStruct;
        for (var i = 0; i < ids.Count; i++)
        {
            var parent = current as StructType ?? throw new NotSupportedException($"Field {fieldId} is not reachable through structs");
            var position = -1;
            for (var p = 0; p < parent.Fields.Count; p++)
            {
                if (parent.Fields[p].Id == ids[i])
                {
                    position = p;
                    break;
                }
            }

            if (position < 0)
            {
                throw new NotSupportedException($"Field {fieldId} is not reachable through structs");
            }

            positions[i] = position;
            current = parent.Fields[position].Type;
        }

        return positions;
    }

    private static object? ValueAt(Record row, int[] path)
    {
        object? value = row;
        foreach (var position in path)
        {
            if (value is not Record record)
            {
                return null;
            }

            value = record[position];
        }

        return value;
    }

    private sealed record Column(int FieldId, IcebergType Type, int[] Path, UpdateThetaSketch Sketch);
}
