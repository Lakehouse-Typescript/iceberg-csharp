using System.IO.Compression;
using System.Text;
using Iceberg.IO;

namespace Iceberg.Avro;

/// <summary>
/// Reads Avro object container files (the format of manifests and manifest lists).
/// Supports the <c>null</c>, <c>deflate</c>, and <c>snappy</c> codecs.
/// </summary>
public sealed class AvroFile
{
    private static readonly byte[] Magic = [(byte)'O', (byte)'b', (byte)'j', 1];

    /// <summary>A data block: its byte offset in the file and the index of its first record.</summary>
    public readonly record struct Block(long Offset, int FirstRecord);

    private AvroFile(IReadOnlyDictionary<string, byte[]> metadata, AvroSchema schema, string codec, List<AvroRecord> records, List<Block> blocks)
    {
        Blocks = blocks;
        Metadata = metadata;
        Schema = schema;
        Codec = codec;
        Records = records;
    }

    /// <summary>Key/value metadata from the file header (Iceberg stores schema, partition spec, etc. here).</summary>
    public IReadOnlyDictionary<string, byte[]> Metadata { get; }

    public AvroSchema Schema { get; }
    public string Codec { get; }
    public IReadOnlyList<AvroRecord> Records { get; }

    public IReadOnlyList<Block> Blocks { get; }

    public string? MetadataString(string key) => Metadata.TryGetValue(key, out var v) ? Encoding.UTF8.GetString(v) : null;

    public static AvroFile Read(Stream stream) => Read(AvroContainer.ReadAll(stream));

    public static AvroFile Read(byte[] data)
    {
        var container = AvroContainer.Open(data);
        var schema = container.Schema;
        var records = new List<AvroRecord>();
        var blocks = new List<Block>();
        while (container.NextBlock(out var offset, out var objectCount))
        {
            blocks.Add(new Block(offset, records.Count));
            var decoder = container.OpenBlock();
            for (var i = 0L; i < objectCount; i++)
            {
                records.Add(decoder.Read(schema) as AvroRecord
                    ?? throw new IcebergException("Avro file schema is not a record"));
            }

            container.EndBlock();
        }

        return new AvroFile(container.Metadata, schema, container.Codec, records, blocks);
    }

    internal static AvroSchema ReadSchema(Stream stream) => ReadHeader(stream).Schema;

    internal static (Dictionary<string, byte[]> Metadata, AvroSchema Schema, string Codec, byte[] Sync) ReadHeader(Stream stream)
    {
        try
        {
            Span<byte> magic = stackalloc byte[4];
            stream.ReadExactly(magic);
            if (!magic.SequenceEqual(Magic))
            {
                throw new IcebergException("Not an Avro object container file (bad magic)");
            }

            var metadata = new Dictionary<string, byte[]>(StringComparer.Ordinal);
            for (var count = ReadLong(stream); count != 0; count = ReadLong(stream))
            {
                if (count < 0)
                {
                    var blockLength = ReadLong(stream);
                    if (count == long.MinValue || blockLength < 0)
                    {
                        throw new IcebergException("Invalid metadata block in Avro header");
                    }

                    count = -count;
                }

                for (var i = 0L; i < count; i++)
                {
                    var key = Encoding.UTF8.GetString(ReadHeaderBytes(stream));
                    metadata[key] = ReadHeaderBytes(stream);
                }
            }

            var sync = new byte[16];
            stream.ReadExactly(sync);
            var schema = metadata.TryGetValue("avro.schema", out var s)
                ? AvroSchema.Parse(Encoding.UTF8.GetString(s))
                : throw new IcebergException("Avro file is missing avro.schema");
            var codec = metadata.TryGetValue("avro.codec", out var c) ? Encoding.UTF8.GetString(c) : "null";
            return (metadata, schema, codec, sync);
        }
        catch (EndOfStreamException e)
        {
            throw new IcebergException("Truncated Avro header", e);
        }
    }

    private static byte[] ReadHeaderBytes(Stream stream)
    {
        var length = ReadLong(stream);
        if (length < 0 || length > Array.MaxLength || (stream.CanSeek && length > stream.Length - stream.Position))
        {
            throw new IcebergException("Invalid metadata value length in Avro header");
        }

        var bytes = new byte[(int)length];
        stream.ReadExactly(bytes);
        return bytes;
    }

    private static long ReadLong(Stream stream)
    {
        ulong value = 0;
        for (var shift = 0; shift < 64; shift += 7)
        {
            var next = stream.ReadByte();
            if (next < 0)
            {
                throw new EndOfStreamException();
            }

            if (shift == 63 && next > 1)
            {
                break;
            }

            value |= (ulong)(next & 127) << shift;
            if ((next & 128) == 0)
            {
                return (long)(value >> 1) ^ -((long)value & 1);
            }
        }

        throw new IcebergException("Invalid variable-length integer in Avro header");
    }

    /// <summary>
    /// Decompresses one block into <paramref name="buffer"/> (grown or replaced as needed) and returns the
    /// uncompressed length.
    /// </summary>
    internal static int Decompress(string codec, byte[] data, int offset, int size, ref byte[] buffer)
    {
        switch (codec)
        {
            case "deflate":
            {
                using var input = new MemoryStream(data, offset, size, writable: false);
                using var deflate = new DeflateStream(input, CompressionMode.Decompress);
                if (buffer.Length == 0)
                {
                    buffer = new byte[Math.Max(64 * 1024, Math.Min((long)size * 4, 1 << 24))];
                }

                var total = 0;
                while (true)
                {
                    if (total == buffer.Length)
                    {
                        Array.Resize(ref buffer, checked((int)Math.Min((long)buffer.Length * 2, Array.MaxLength)));
                    }

                    var read = deflate.Read(buffer, total, buffer.Length - total);
                    if (read == 0)
                    {
                        return total;
                    }

                    total += read;
                }
            }

            case "zstandard":
                buffer = Compression.Decompress(CompressionCodec.Zstd, data.AsSpan(offset, size));
                return buffer.Length;
            case "snappy":
                // Avro appends a 4-byte CRC32 of the uncompressed data after the snappy payload.
                buffer = Snappy.Decompress(data.AsSpan(offset, size)[..^4]);
                return buffer.Length;
            default:
                throw new NotSupportedException($"Unsupported Avro codec: {codec}");
        }
    }
}

/// <summary>
/// An Avro object container file held in memory: its header, and its data blocks handed out one at a time so
/// callers can decode records as they go (or skip blocks) instead of materializing the whole file.
/// </summary>
internal sealed class AvroContainer
{
    private const int SyncLength = 16;

    private readonly byte[] _sync;
    private byte[] _block = [];
    private int _next;
    private int _blockStart;
    private int _blockSize;

    private AvroContainer(byte[] data, IReadOnlyDictionary<string, byte[]> metadata, AvroSchema schema, string codec, byte[] sync, int firstBlock)
    {
        Data = data;
        Metadata = metadata;
        Schema = schema;
        Codec = codec;
        _sync = sync;
        _next = firstBlock;
    }

    public byte[] Data { get; }
    public IReadOnlyDictionary<string, byte[]> Metadata { get; }
    public AvroSchema Schema { get; }
    public string Codec { get; }

    public string? MetadataString(string key) => Metadata.TryGetValue(key, out var v) ? Encoding.UTF8.GetString(v) : null;

    public static AvroContainer Open(byte[] data)
    {
        using var input = new MemoryStream(data, writable: false);
        var (metadata, schema, codec, sync) = AvroFile.ReadHeader(input);
        return new AvroContainer(data, metadata, schema, codec, sync, (int)input.Position);
    }

    /// <summary>Reads the rest of <paramref name="stream"/>, in one allocation when its length is known.</summary>
    public static byte[] ReadAll(Stream stream)
    {
        if (stream.CanSeek)
        {
            var remaining = stream.Length - stream.Position;
            if (remaining is >= 0 and <= int.MaxValue / 2)
            {
                var data = new byte[remaining];
                var total = 0;
                while (total < data.Length)
                {
                    var read = stream.Read(data, total, data.Length - total);
                    if (read == 0)
                    {
                        break;
                    }

                    total += read;
                }

                if (total < data.Length)
                {
                    return data[..total];
                }

                var extra = stream.ReadByte();
                if (extra < 0)
                {
                    return data;
                }

                // The stream holds more than it reported: continue with a growing buffer.
                using var rest = new MemoryStream();
                rest.Write(data);
                rest.WriteByte((byte)extra);
                stream.CopyTo(rest);
                return rest.ToArray();
            }
        }

        using var ms = new MemoryStream();
        stream.CopyTo(ms);
        return ms.ToArray();
    }

    /// <summary>Moves to the next block: its byte offset in the file and its record count.</summary>
    public bool NextBlock(out long offset, out long count)
    {
        if (_next >= Data.Length)
        {
            offset = count = 0;
            return false;
        }

        offset = _next;
        var header = new AvroDecoder(Data, _next, Data.Length - _next);
        count = header.ReadLong();
        _blockSize = checked((int)header.ReadLong());
        _blockStart = header.Position;
        if (_blockSize < 0 || (long)_blockStart + _blockSize + SyncLength > Data.Length)
        {
            throw new IcebergException("Truncated Avro block");
        }

        return true;
    }

    /// <summary>
    /// A decoder over the (decompressed) records of the current block. It is valid until the next block is opened;
    /// values it returns are copies and stay valid.
    /// </summary>
    public AvroDecoder OpenBlock()
    {
        if (Codec == "null")
        {
            return new AvroDecoder(Data, _blockStart, _blockSize);
        }

        var length = AvroFile.Decompress(Codec, Data, _blockStart, _blockSize, ref _block);
        return new AvroDecoder(_block, 0, length);
    }

    /// <summary>Checks the sync marker that ends the current block.</summary>
    public void EndBlock()
    {
        if (!Data.AsSpan(_blockStart + _blockSize, SyncLength).SequenceEqual(_sync))
        {
            throw new IcebergException("Avro sync marker mismatch");
        }

        _next = _blockStart + _blockSize + SyncLength;
    }
}
