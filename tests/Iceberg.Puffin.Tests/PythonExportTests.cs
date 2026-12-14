using System.Text.Json;
using Iceberg.Data;
using Record = Iceberg.Data.Record;
using Iceberg.Types;

namespace Iceberg.Puffin.Tests;

/// <summary>
/// Writes C#-produced Roaring bitmaps, theta sketches, deletion-vector and statistics Puffin files, and LZ4 frames
/// so that tools/puffin/verify_csharp_outputs.py can check them with pyroaring, datasketches, pyiceberg and lz4.
/// Set PUFFIN_EXPORT_DIR to export; otherwise the outputs go to a temporary directory and are only self-checked.
/// </summary>
public class PythonExportTests
{
    [Fact]
    public void ExportOutputsForPythonVerification()
    {
        var target = Environment.GetEnvironmentVariable("PUFFIN_EXPORT_DIR");
        var dir = target ?? Directory.CreateTempSubdirectory("puffin-export-").FullName;
        try
        {
            Export(dir);
            using var reader = new PuffinReader(File.OpenRead(Path.Combine(dir, "dv.puffin")));
            Assert.Equal(3, reader.Blobs.Count);
        }
        finally
        {
            if (target is null)
            {
                Directory.Delete(dir, recursive: true);
            }
        }
    }

    private static void Export(string dir)
    {
        Directory.CreateDirectory(Path.Combine(dir, "roaring"));
        Directory.CreateDirectory(Path.Combine(dir, "theta"));
        Directory.CreateDirectory(Path.Combine(dir, "lz4"));

        foreach (var c in FixtureInputs.Cases("roaring"))
        {
            var bitmap = new RoaringPositionBitmap(FixtureInputs.RoaringPositions(c));
            bitmap.RunLengthEncode();
            File.WriteAllBytes(Path.Combine(dir, "roaring", c.GetProperty("name").GetString() + ".bin"), bitmap.Serialize(RoaringBucketLayout.Sparse));
            if (bitmap.SerializedSizeInBytes() < (1 << 20))
            {
                File.WriteAllBytes(Path.Combine(dir, "roaring", c.GetProperty("name").GetString() + ".java.bin"), bitmap.Serialize());
            }
        }

        foreach (var c in FixtureInputs.Cases("theta"))
        {
            CompactThetaSketch compact;
            if (c.GetProperty("kind").GetString() == "union")
            {
                var union = new ThetaUnion();
                foreach (var input in c.GetProperty("inputs").EnumerateArray())
                {
                    var s = new UpdateThetaSketch();
                    FixtureInputs.FeedTheta(s, input);
                    union.Update(s);
                }

                compact = union.Result();
            }
            else
            {
                var sketch = new UpdateThetaSketch(
                    c.TryGetProperty("lg_k", out var lgK) ? lgK.GetInt32() : 12,
                    samplingProbability: c.TryGetProperty("p", out var p) ? p.GetSingle() : 1f);
                FixtureInputs.FeedTheta(sketch, c);
                compact = sketch.Compact();
            }

            File.WriteAllBytes(Path.Combine(dir, "theta", c.GetProperty("name").GetString() + ".bin"), compact.Serialize());
            File.WriteAllBytes(Path.Combine(dir, "theta", c.GetProperty("name").GetString() + ".v4.bin"), compact.SerializeCompressed());
            File.WriteAllBytes(Path.Combine(dir, "theta", c.GetProperty("name").GetString() + ".v1.bin"), FixtureInputs.LegacyThetaBytes(compact, 1));
            File.WriteAllBytes(Path.Combine(dir, "theta", c.GetProperty("name").GetString() + ".v2.bin"), FixtureInputs.LegacyThetaBytes(compact, 2));
        }

        // Deletion vectors for three data files.
        var dvPositions = new Dictionary<string, List<long>>
        {
            ["s3://bucket/data/a.parquet"] = [1, 3, 5, 7, 9],
            ["s3://bucket/data/b.parquet"] = [.. Enumerable.Range(0, 70_000).Select(i => (long)i), 100_000, 100_002],
            ["s3://bucket/data/c.parquet"] = [.. FixtureInputs.Lcg(5, 20_000, 1L << 31).Select(v => v * 8).Distinct().Order()],
        };
        using (var dvWriter = new DeletionVectorWriter(File.Create(Path.Combine(dir, "dv.puffin")), "dv.puffin"))
        {
            foreach (var (file, positions) in dvPositions)
            {
                foreach (var p in positions)
                {
                    dvWriter.Delete(file, p);
                }
            }
        }

        File.WriteAllText(Path.Combine(dir, "dv.json"), JsonSerializer.Serialize(dvPositions));

        // Theta statistics with zstd blobs (uncompressed footer) and with an LZ4-compressed footer.
        var schema = new Schema(new NestedField(1, "id", IcebergTypes.Long, true), new NestedField(2, "name", IcebergTypes.String, false));
        var collector = new NdvSketchCollector(schema, [1, 2]);
        collector.AddAll(Enumerable.Range(0, 50_000).Select(i => new Record(schema, (long)i, "name-" + (i % 3000))));
        using (var output = File.Create(Path.Combine(dir, "stats-zstd.puffin")))
        {
            collector.WriteTo(output, 1, 1, PuffinCompressionCodec.Zstd);
        }

        using (var output = File.Create(Path.Combine(dir, "stats-lz4-footer.puffin")))
        {
            collector.WriteTo(output, 1, 1, PuffinCompressionCodec.Lz4, new PuffinWriterOptions { CompressFooter = true });
        }

        File.WriteAllText(Path.Combine(dir, "stats.json"), JsonSerializer.Serialize(new Dictionary<string, double>
        {
            ["1"] = collector.Result(1).Estimate,
            ["2"] = collector.Result(2).Estimate,
        }));

        File.WriteAllBytes(Path.Combine(dir, "lz4", "text.lz4"), PuffinCompression.Compress(PuffinCompressionCodec.Lz4, FixtureInputs.TextData(8000)));
        File.WriteAllBytes(Path.Combine(dir, "lz4", "random.lz4"), PuffinCompression.Compress(PuffinCompressionCodec.Lz4, FixtureInputs.RandomData(70_000)));
        File.WriteAllBytes(Path.Combine(dir, "lz4", "empty.lz4"), PuffinCompression.Compress(PuffinCompressionCodec.Lz4, []));
        File.WriteAllBytes(Path.Combine(dir, "lz4", "legacy.lz4"), Lz4Frame.CompressLegacy(FixtureInputs.TextData(2000)));

        // Every frame option, including dictionaries, for liblz4 to decode (options are encoded in the file name).
        var dictionary = FixtureInputs.Bytes("lz4", "dictionary.bin");
        foreach (var blockSize in Enum.GetValues<Lz4BlockSize>())
        {
            foreach (var linked in new[] { false, true })
            {
                foreach (var dict in new[] { "none", "id", "noid" })
                {
                    var flags = (int)blockSize + (linked ? 10 : 0);
                    var frame = Lz4Frame.Compress(FixtureInputs.TextData(5000), new Lz4FrameOptions
                    {
                        BlockSize = blockSize,
                        BlockLinked = linked,
                        BlockChecksum = linked,
                        ContentChecksum = !linked,
                        ContentSize = blockSize != Lz4BlockSize.Max1MB,
                        Dictionary = dict == "none" ? null : dictionary,
                        DictionaryId = dict == "id" ? 0xC0FFEEu : null,
                    });
                    File.WriteAllBytes(Path.Combine(dir, "lz4", $"options-{flags}-{dict}.lz4"), frame);
                }
            }
        }
    }
}
