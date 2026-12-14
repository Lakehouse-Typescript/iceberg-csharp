using System.Buffers.Binary;
using System.Collections;
using System.Security.Cryptography;
using System.Text;
using Iceberg.IO;

namespace Iceberg.Avro;

/// <summary>Encodes values in Avro binary encoding against a schema.</summary>
internal sealed class AvroEncoder(Stream output)
{
    private readonly byte[] _scratch = new byte[10];

    public void Write(AvroSchema schema, object? value)
    {
        switch (schema)
        {
            case AvroPrimitiveSchema p:
                WritePrimitive(p.Kind, value);
                return;
            case AvroRecordSchema r:
            {
                var record = value as AvroRecord ?? throw new IcebergException($"Expected a record for {r.Name}, got {value?.GetType().Name ?? "null"}");
                for (var i = 0; i < r.Fields.Count; i++)
                {
                    Write(r.Fields[i].Schema, record[i]);
                }

                return;
            }

            case AvroEnumSchema e:
            {
                var index = e.Symbols.ToList().IndexOf((string)value!);
                if (index < 0)
                {
                    throw new IcebergException($"'{value}' is not a symbol of enum {e.Name}");
                }

                WriteLong(index);
                return;
            }

            case AvroFixedSchema f:
            {
                var bytes = (byte[])value!;
                if (bytes.Length != f.Size)
                {
                    throw new IcebergException($"Fixed {f.Name} needs {f.Size} bytes, got {bytes.Length}");
                }

                output.Write(bytes);
                return;
            }

            case AvroArraySchema a:
            {
                var items = ((IEnumerable)value!).Cast<object?>().ToList();
                if (items.Count > 0)
                {
                    WriteLong(items.Count);
                    foreach (var item in items)
                    {
                        Write(a.Items, item);
                    }
                }

                WriteLong(0);
                return;
            }

            case AvroMapSchema m:
            {
                var entries = ((IEnumerable)value!).Cast<object>().Select(e => e switch
                {
                    KeyValuePair<string, object?> kv => (kv.Key, kv.Value),
                    KeyValuePair<object?, object?> kv => ((string)kv.Key!, kv.Value),
                    DictionaryEntry de => ((string)de.Key, de.Value),
                    _ => throw new IcebergException("Avro map entries must have string keys"),
                }).ToList();
                if (entries.Count > 0)
                {
                    WriteLong(entries.Count);
                    foreach (var (k, v) in entries)
                    {
                        WriteString(k);
                        Write(m.Values, v);
                    }
                }

                WriteLong(0);
                return;
            }

            case AvroUnionSchema u:
            {
                var branch = SelectBranch(u, value);
                WriteLong(branch);
                Write(u.Branches[branch], value);
                return;
            }

            default:
                throw new IcebergException($"Unsupported Avro schema {schema.Kind}");
        }
    }

    private static int SelectBranch(AvroUnionSchema u, object? value)
    {
        for (var i = 0; i < u.Branches.Count; i++)
        {
            var b = u.Branches[i];
            var matches = value switch
            {
                null => b.Kind == AvroKind.Null,
                bool => b.Kind == AvroKind.Boolean,
                int => b.Kind is AvroKind.Int or AvroKind.Long,
                long => b.Kind == AvroKind.Long,
                float => b.Kind is AvroKind.Float or AvroKind.Double,
                double => b.Kind == AvroKind.Double,
                string or Utf8String => b.Kind is AvroKind.String or AvroKind.Enum,
                byte[] bytes => b.Kind == AvroKind.Bytes || (b is AvroFixedSchema f && f.Size == bytes.Length),
                AvroRecord r => b is AvroRecordSchema rs && rs.Name == r.Schema.Name,
                IDictionary => b.Kind == AvroKind.Map,
                IEnumerable => b.Kind is AvroKind.Array or AvroKind.Map,
                _ => false,
            };
            if (matches)
            {
                return i;
            }
        }

        throw new IcebergException($"No union branch matches value of type {value?.GetType().Name ?? "null"}");
    }

    private void WritePrimitive(AvroKind kind, object? value)
    {
        switch (kind)
        {
            case AvroKind.Null:
                return;
            case AvroKind.Boolean:
                output.WriteByte((bool)value! ? (byte)1 : (byte)0);
                return;
            case AvroKind.Int:
                WriteLong(Convert.ToInt32(value, System.Globalization.CultureInfo.InvariantCulture));
                return;
            case AvroKind.Long:
                WriteLong(Convert.ToInt64(value, System.Globalization.CultureInfo.InvariantCulture));
                return;
            case AvroKind.Float:
                BinaryPrimitives.WriteSingleLittleEndian(_scratch, Convert.ToSingle(value, System.Globalization.CultureInfo.InvariantCulture));
                output.Write(_scratch, 0, 4);
                return;
            case AvroKind.Double:
                BinaryPrimitives.WriteDoubleLittleEndian(_scratch, Convert.ToDouble(value, System.Globalization.CultureInfo.InvariantCulture));
                output.Write(_scratch, 0, 8);
                return;
            case AvroKind.Bytes:
            {
                var bytes = (byte[])value!;
                WriteLong(bytes.Length);
                output.Write(bytes);
                return;
            }

            case AvroKind.String when value is Utf8String u:
                WriteLong(u.ByteLength);
                output.Write(u.Bytes);
                return;
            case AvroKind.String:
                WriteString((string)value!);
                return;
            default:
                throw new IcebergException($"Unexpected primitive {kind}");
        }
    }

    private void WriteString(string s)
    {
        var bytes = Encoding.UTF8.GetBytes(s);
        WriteLong(bytes.Length);
        output.Write(bytes);
    }

    public void WriteLong(long value)
    {
        var n = (ulong)((value << 1) ^ (value >> 63));
        var i = 0;
        while (n >= 0x80)
        {
            _scratch[i++] = (byte)(n | 0x80);
            n >>= 7;
        }

        _scratch[i++] = (byte)n;
        output.Write(_scratch, 0, i);
    }
}

/// <summary>
/// Writes Avro object container files. Supported codecs: <c>null</c>, <c>deflate</c>, <c>snappy</c>, <c>zstandard</c>.
/// </summary>
public sealed class AvroFileWriter : IDisposable
{
    private const int BlockBytes = 64 * 1024;

    private readonly Stream _output;
    private readonly AvroSchema _schema;
    private readonly string _codec;
    private readonly byte[] _sync = RandomNumberGenerator.GetBytes(16);
    private readonly AvroBuffer _block = new();
    private readonly long _start;
    private int _blockCount;
    private bool _closed;

    public AvroFileWriter(Stream output, string schemaJson, string codec = "deflate", IReadOnlyDictionary<string, string>? metadata = null)
    {
        _output = output;
        _schema = AvroSchema.Parse(schemaJson);
        _codec = codec switch
        {
            "null" or "deflate" or "snappy" or "zstandard" => codec,
            "uncompressed" or "none" => "null",
            "gzip" => "deflate",
            "zstd" => "zstandard",
            _ => throw new NotSupportedException($"Unsupported Avro codec: {codec}"),
        };
        _start = output.CanSeek ? output.Position : 0;

        var header = new AvroEncoder(output);
        output.Write("Obj\u0001"u8);
        var entries = new List<(string Key, byte[] Value)>
        {
            ("avro.schema", Encoding.UTF8.GetBytes(schemaJson)),
            ("avro.codec", Encoding.UTF8.GetBytes(_codec)),
        };
        entries.AddRange((metadata ?? new Dictionary<string, string>()).Select(kv => (kv.Key, Encoding.UTF8.GetBytes(kv.Value))));
        header.WriteLong(entries.Count);
        foreach (var (k, v) in entries)
        {
            var kb = Encoding.UTF8.GetBytes(k);
            header.WriteLong(kb.Length);
            output.Write(kb);
            header.WriteLong(v.Length);
            output.Write(v);
        }

        header.WriteLong(0);
        output.Write(_sync);
    }

    public long RecordCount { get; private set; }

    /// <summary>Bytes written so far, including the buffered (uncompressed) block.</summary>
    public long Length => (_output.CanSeek ? _output.Position - _start : 0) + _block.Count;

    /// <summary>Byte offsets of the sync markers that precede each block (split points).</summary>
    public List<long> BlockOffsets { get; } = [];

    public void Append(object datum)
    {
        if (_closed)
        {
            throw new InvalidOperationException("Writer is closed");
        }

        _block.Encoder.Write(_schema, datum);
        EndRecord();
    }

    /// <summary>
    /// The block buffer, for a caller that encodes the next record itself; it must call <see cref="EndRecord"/>
    /// once the record is complete (or truncate the buffer back if encoding fails).
    /// </summary>
    internal AvroBuffer BeginRecord()
    {
        if (_closed)
        {
            throw new InvalidOperationException("Writer is closed");
        }

        return _block;
    }

    internal void EndRecord()
    {
        _blockCount++;
        RecordCount++;
        if (_block.Count >= BlockBytes)
        {
            Flush();
        }
    }

    private void Flush()
    {
        if (_blockCount == 0)
        {
            return;
        }

        if (_output.CanSeek)
        {
            BlockOffsets.Add(_output.Position - _start);
        }

        var raw = _block.WrittenSpan;
        var payload = _codec switch
        {
            "null" => raw,
            "deflate" => Compression.Compress(CompressionCodec.Deflate, raw),
            "zstandard" => Compression.Compress(CompressionCodec.Zstd, raw),
            _ => SnappyWithCrc(raw),
        };
        var encoder = new AvroEncoder(_output);
        encoder.WriteLong(_blockCount);
        encoder.WriteLong(payload.Length);
        _output.Write(payload);
        _output.Write(_sync);
        _block.Reset();
        _blockCount = 0;
    }

    private static byte[] SnappyWithCrc(ReadOnlySpan<byte> raw)
    {
        var compressed = Snappy.Compress(raw);
        var result = new byte[compressed.Length + 4];
        compressed.CopyTo(result, 0);
        BinaryPrimitives.WriteUInt32BigEndian(result.AsSpan(compressed.Length), Crc32.Compute(raw));
        return result;
    }

    public void Close()
    {
        if (!_closed)
        {
            Flush();
            _output.Flush();
            _closed = true;
        }
    }

    public void Dispose()
    {
        Close();
        _block.Dispose();
    }
}
