using Iceberg.Data;

namespace Iceberg.Parquet.Tests;

internal sealed record WrittenFile(byte[] Bytes, Metrics Metrics, IReadOnlyList<long>? SplitOffsets, long ReportedLength);

internal static class TestIO
{
    public static WrittenFile Write(Schema schema, IEnumerable<Record> rows, IReadOnlyDictionary<string, string>? properties = null, MetricsConfig? metrics = null)
    {
        using var output = new MemoryStream();
        var options = new WriteOptions
        {
            Properties = properties ?? new Dictionary<string, string>(),
            Metrics = metrics ?? MetricsConfig.Default,
        };
        var appender = ParquetFormat.Instance.CreateAppender(output, schema, options);
        foreach (var row in rows)
        {
            appender.Add(row);
        }

        appender.Close();
        return new WrittenFile(output.ToArray(), appender.Metrics, appender.SplitOffsets, appender.Length);
    }

    public static List<(long Position, Record Row)> Read(byte[] file, Schema projection, ReadOptions? options = null)
    {
        using var input = new MemoryStream(file);
        return ParquetFormat.Instance.Read(input, projection, options ?? ReadOptions.Default).ToList();
    }

    public static List<Record> RoundTrip(Schema schema, IEnumerable<Record> rows, IReadOnlyDictionary<string, string>? properties = null, Schema? projection = null)
    {
        var file = Write(schema, rows, properties);
        return Read(file.Bytes, projection ?? schema).Select(r => r.Row).ToList();
    }
}
