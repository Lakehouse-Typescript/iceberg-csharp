using System.Text;
using Iceberg.Orc.Encodings;
using Iceberg.Orc.Proto;

namespace Iceberg.Orc;

/// <summary>Master keys available to a reader: one default key and/or keys by name (<c>name</c> or <c>name@version</c>).</summary>
internal sealed class OrcKeyring(byte[]? defaultKey, IReadOnlyDictionary<string, byte[]>? named)
{
    public static OrcKeyring Empty { get; } = new(null, null);

    public bool IsEmpty => defaultKey is null && (named is null || named.Count == 0);

    public IEnumerable<byte[]> Candidates(EncryptionKeyProto key)
    {
        if (named is not null)
        {
            if (named.TryGetValue($"{key.KeyName}@{key.KeyVersion}", out var versioned))
            {
                yield return versioned;
            }

            if (named.TryGetValue(key.KeyName, out var byName))
            {
                yield return byName;
            }
        }

        if (defaultKey is not null)
        {
            yield return defaultKey;
        }
    }
}

/// <summary>A decrypted encryption variant: its column range and keys.</summary>
internal sealed class VariantKeys(int index, int root, int lastColumn, byte[] masterKey, byte[] footerKey)
{
    private readonly Dictionary<string, byte[]> _stripeKeys = new(StringComparer.Ordinal);

    public int Index { get; } = index;
    public int Root { get; } = root;
    public int LastColumn { get; } = lastColumn;
    public byte[] FooterKey { get; } = footerKey;

    public bool Contains(int column) => column >= Root && column <= LastColumn;

    public byte[] StripeKey(byte[] encryptedLocalKey)
    {
        var id = Convert.ToHexString(encryptedLocalKey);
        if (!_stripeKeys.TryGetValue(id, out var key))
        {
            _stripeKeys[id] = key = OrcCrypto.DecryptLocalKey(masterKey, encryptedLocalKey);
        }

        return key;
    }
}

/// <summary>Reads an ORC file's tail (postscript, footer, metadata) and the streams of its stripes.</summary>
internal sealed class OrcFileReader
{
    private const int DefaultTailRead = 16 * 1024;
    private const uint CppWriterId = 1;
    private static readonly byte[] Magic = "ORC"u8.ToArray();
    private static readonly string[] BadCppBloomFilterVersions =
        ["1.6.0", "1.6.1", "1.6.2", "1.6.3", "1.6.4", "1.6.5", "1.6.6", "1.6.7", "1.6.8", "1.6.9", "1.6.10", "1.6.11", "1.7.0"];

    private readonly Stream _input;
    private readonly long _metadataOffset;
    private List<List<ColumnStatistics>>? _stripeStatistics;
    private bool _stripeStatisticsLoaded;

    private OrcFileReader(Stream input, long length, PostScript postScript, Footer footer, long metadataOffset, OrcKeyring keys)
    {
        _input = input;
        Length = length;
        PostScript = postScript;
        Footer = footer;
        _metadataOffset = metadataOffset;
        Schema = OrcType.Build(footer.Types);
        ComputeStripeEncryption();
        Variants = ResolveVariants(keys);
    }

    public long Length { get; }
    public PostScript PostScript { get; }
    public Footer Footer { get; }
    public OrcType Schema { get; }
    public OrcCompressionKind Compression => PostScript.Compression;

    public int BlockSize => PostScript.CompressionBlockSize is { } bs and > 0 ? checked((int)bs) : OrcCompression.DefaultBlockSize;

    /// <summary>Encryption variants this reader can decrypt (the others read their masked, unencrypted copy).</summary>
    public IReadOnlyList<VariantKeys> Variants { get; }

    /// <summary>Per stripe: the encryption stripe id used in IVs.</summary>
    public long[] EncryptStripeIds { get; private set; } = [];

    /// <summary>Per stripe: the encrypted local keys of every variant (inherited from earlier stripes).</summary>
    public IReadOnlyList<byte[]>[] StripeLocalKeys { get; private set; } = [];

    /// <summary>True when bloom filters must be ignored (C++ writers before 1.7.1 wrote bad ones).</summary>
    public bool HasBadBloomFilters =>
        Footer.Writer == CppWriterId
        && (Footer.SoftwareVersion is not { } v || BadCppBloomFilterVersions.Contains(v.Split('-')[0]));

    public IReadOnlyDictionary<string, byte[]> UserMetadata =>
        Footer.Metadata.GroupBy(m => m.Key).ToDictionary(g => g.Key, g => g.Last().Value, StringComparer.Ordinal);

    public static OrcFileReader Open(Stream input, OrcKeyring? keys = null)
    {
        if (!input.CanSeek)
        {
            var copy = new MemoryStream();
            input.CopyTo(copy);
            input = copy;
        }

        var length = input.Length;
        if (length <= Magic.Length)
        {
            throw new InvalidDataException($"Not an ORC file: only {length} bytes");
        }

        var tail = ReadRange(input, Math.Max(0, length - DefaultTailRead), (int)Math.Min(length, DefaultTailRead));
        var psLength = tail[^1];
        if (psLength + 1 > tail.Length)
        {
            throw new InvalidDataException("Not an ORC file: invalid postscript length");
        }

        var postScript = PostScript.Parse(tail.AsSpan(tail.Length - 1 - psLength, psLength));
        if (postScript.Magic is not null && postScript.Magic != "ORC")
        {
            throw new InvalidDataException("Not an ORC file: bad postscript magic");
        }

        if (postScript.Magic is null)
        {
            var header = ReadRange(input, 0, Magic.Length);
            if (!header.AsSpan().SequenceEqual(Magic))
            {
                throw new InvalidDataException("Not an ORC file: missing ORC magic");
            }
        }

        OrcCompression.EnsureSupported(postScript.Compression);

        var footerLength = checked((long)postScript.FooterLength);
        var metadataLength = checked((long)postScript.MetadataLength);
        var footerOffset = length - 1 - psLength - footerLength;
        var metadataOffset = footerOffset - metadataLength;
        if (footerOffset < 0 || metadataOffset < 0)
        {
            throw new InvalidDataException("Corrupt ORC file: footer lengths exceed the file size");
        }

        var tailStart = length - tail.Length;
        var footerBytes = footerOffset >= tailStart
            ? tail.AsSpan((int)(footerOffset - tailStart), (int)footerLength).ToArray()
            : ReadRange(input, footerOffset, (int)footerLength);
        var blockSize = postScript.CompressionBlockSize is { } bs and > 0 ? checked((int)bs) : OrcCompression.DefaultBlockSize;
        var footer = Footer.Parse(OrcCompression.Decompress(postScript.Compression, blockSize, footerBytes));
        return new OrcFileReader(input, length, postScript, footer, metadataOffset, keys ?? OrcKeyring.Empty);
    }

    private void ComputeStripeEncryption()
    {
        var stripes = Footer.Stripes;
        EncryptStripeIds = new long[stripes.Count];
        StripeLocalKeys = new IReadOnlyList<byte[]>[stripes.Count];
        long previous = 0;
        IReadOnlyList<byte[]> keys = [];
        for (var i = 0; i < stripes.Count; i++)
        {
            previous = stripes[i].EncryptStripeId is { } id ? checked((long)id) : previous + 1;
            EncryptStripeIds[i] = previous;
            if (stripes[i].EncryptedLocalKeys.Count > 0)
            {
                keys = stripes[i].EncryptedLocalKeys;
            }

            StripeLocalKeys[i] = keys;
        }
    }

    private List<VariantKeys> ResolveVariants(OrcKeyring keys)
    {
        var result = new List<VariantKeys>();
        if (Footer.Encryption is not { } encryption)
        {
            return result;
        }

        var attempted = false;
        for (var v = 0; v < encryption.Variants.Count; v++)
        {
            var variant = encryption.Variants[v];
            if (variant.Key < 0 || variant.Key >= encryption.Keys.Count || variant.EncryptedKey.Length == 0)
            {
                continue;
            }

            var key = encryption.Keys[variant.Key];
            var root = FindColumn(variant.Root) ?? throw new InvalidDataException($"Corrupt ORC encryption: variant root {variant.Root} is not a column");
            if (key.Algorithm is not (OrcEncryptionAlgorithm.AesCtr128 or OrcEncryptionAlgorithm.AesCtr256)
                || variant.EncryptedKey.Length != OrcCrypto.KeyLength(key.Algorithm))
            {
                continue;
            }

            // The master key unwraps local keys with its own AES size, which need not match the data algorithm
            // (ORC's Hadoop shim records AES_CTR_256 for any KMS key that is not 128 bits long).
            foreach (var master in keys.Candidates(key))
            {
                if (master.Length is not (16 or 24 or 32))
                {
                    continue;
                }

                attempted = true;

                // CTR has no integrity check: a key is right when the variant's encrypted statistics decode.
                var footerKey = OrcCrypto.DecryptLocalKey(master, variant.EncryptedKey);
                if (DecryptFileStatistics(variant, root, footerKey) is not null || variant.FileStatistics is not { Length: > 0 })
                {
                    result.Add(new VariantKeys(v, root.Id, root.MaxId, master, footerKey));
                    break;
                }
            }
        }

        if (attempted && result.Count == 0)
        {
            throw new InvalidDataException("The supplied key does not decrypt any encrypted column of this ORC file");
        }

        return result;
    }

    private OrcType? FindColumn(int id) => Schema.PreOrder().FirstOrDefault(t => t.Id == id);

    /// <summary>Decrypts and parses a variant's file statistics; null when the key is wrong.</summary>
    private List<ColumnStatistics>? DecryptFileStatistics(EncryptionVariantProto variant, OrcType root, byte[] footerKey)
    {
        if (variant.FileStatistics is not { Length: > 0 } bytes)
        {
            return null;
        }

        try
        {
            var iv = OrcCrypto.StreamIv(root.Id, (int)OrcStreamKind.FileStatistics, Footer.Stripes.Count + 1);
            var plain = OrcCompression.Decompress(Compression, BlockSize, OrcCrypto.Ctr(footerKey, iv, bytes));
            var stats = StatisticsList.Parse(plain);
            return stats.Count == root.MaxId - root.Id + 1 ? stats : null;
        }
        catch (Exception e) when (e is not OutOfMemoryException)
        {
            return null;
        }
    }

    public VariantKeys? VariantFor(int column) => Variants.FirstOrDefault(v => v.Contains(column));

    /// <summary>File statistics per column: decrypted for readable variants, otherwise as stored (masked data).</summary>
    public IReadOnlyList<ColumnStatistics> FileStatistics
    {
        get
        {
            var stats = Footer.Statistics.ToList();
            foreach (var v in Variants)
            {
                var proto = Footer.Encryption!.Variants[v.Index];
                if (DecryptFileStatistics(proto, FindColumn(v.Root)!, v.FooterKey) is { } decrypted)
                {
                    for (var i = 0; i < decrypted.Count && v.Root + i < stats.Count; i++)
                    {
                        stats[v.Root + i] = decrypted[i];
                    }
                }
            }

            return stats;
        }
    }

    /// <summary>Per-stripe column statistics from the metadata section (decrypted where possible), or null when absent.</summary>
    public List<List<ColumnStatistics>>? StripeStatistics
    {
        get
        {
            if (!_stripeStatisticsLoaded)
            {
                _stripeStatisticsLoaded = true;
                try
                {
                    _stripeStatistics = LoadStripeStatistics();
                }
                catch (InvalidDataException)
                {
                    _stripeStatistics = null;
                }
            }

            return _stripeStatistics;
        }
    }

    private List<List<ColumnStatistics>>? LoadStripeStatistics()
    {
        var length = checked((int)PostScript.MetadataLength);
        if (length == 0)
        {
            return null;
        }

        var bytes = ReadRange(_input, _metadataOffset, length);
        var stats = OrcMetadataSection.Parse(OrcCompression.Decompress(Compression, BlockSize, bytes));
        if (Footer.Encryption is not { } encryption || Variants.Count == 0)
        {
            return stats;
        }

        var offset = _metadataOffset - checked((long)(PostScript.StripeStatisticsLength ?? 0));
        for (var v = 0; v < encryption.Variants.Count; v++)
        {
            var keys = Variants.FirstOrDefault(k => k.Index == v);
            foreach (var stream in encryption.Variants[v].StripeStatistics)
            {
                var len = checked((int)stream.Length);
                if (keys is not null && stream.Kind == OrcStreamKind.StripeStatistics)
                {
                    var iv = OrcCrypto.StreamIv(stream.Column, (int)OrcStreamKind.StripeStatistics, Footer.Stripes.Count + 1);
                    var plain = OrcCompression.Decompress(Compression, BlockSize, OrcCrypto.Ctr(keys.FooterKey, iv, ReadRange(_input, offset, len)));
                    var perStripe = StatisticsList.Parse(plain);
                    for (var s = 0; s < perStripe.Count && s < stats.Count; s++)
                    {
                        if (stream.Column < stats[s].Count)
                        {
                            stats[s][stream.Column] = perStripe[s];
                        }
                    }
                }

                offset += len;
            }
        }

        return stats;
    }

    public StripeReader OpenStripe(int index)
    {
        var info = Footer.Stripes[index];
        var footerOffset = checked((long)(info.Offset + info.IndexLength + info.DataLength));
        if (footerOffset + (long)info.FooterLength > Length)
        {
            throw new InvalidDataException($"Corrupt ORC file: stripe {index} extends past the end of the file");
        }

        var footerBytes = ReadRange(_input, footerOffset, checked((int)info.FooterLength));
        var stripeFooter = StripeFooter.Parse(OrcCompression.Decompress(Compression, BlockSize, footerBytes));
        return new StripeReader(this, index, info, stripeFooter);
    }

    internal byte[] ReadRaw(long offset, int length) => ReadRange(_input, offset, length);

    private static byte[] ReadRange(Stream input, long offset, int length)
    {
        var buffer = new byte[length];
        input.Seek(offset, SeekOrigin.Begin);
        input.ReadExactly(buffer);
        return buffer;
    }

    public static string DescribeVersion(PostScript ps) => string.Join(".", ps.Version);

    public override string ToString() =>
        new StringBuilder().Append("ORC ").Append(DescribeVersion(PostScript)).Append(' ').Append(Compression).Append(' ').Append(Schema).ToString();
}

/// <summary>Access to one stripe's streams, column encodings, row indexes and bloom filters.</summary>
internal sealed class StripeReader
{
    private readonly OrcFileReader _file;
    private readonly int _stripeIndex;
    private readonly Dictionary<(int Column, OrcStreamKind Kind, int Variant), (long Offset, long Length)> _streams = [];
    private readonly Dictionary<int, List<RowIndexEntry>?> _rowIndexes = [];
    private readonly Dictionary<int, (List<BloomFilterProto> Filters, OrcStreamKind Kind)?> _bloomFilters = [];

    public StripeReader(OrcFileReader file, int stripeIndex, StripeInformation info, StripeFooter footer)
    {
        _file = file;
        _stripeIndex = stripeIndex;
        Info = info;
        Footer = footer;
        if (file.Footer.Encryption is null)
        {
            var offset = (long)info.Offset;
            foreach (var s in footer.Streams)
            {
                _streams.TryAdd((s.Column, s.Kind, -1), (offset, (long)s.Length));
                offset += (long)s.Length;
            }
        }
        else
        {
            // Encrypted files: unencrypted index, encrypted index, unencrypted data, encrypted data
            // (placeholders in the unencrypted list only cover the encrypted ranges for older readers).
            var offset = (long)info.Offset;
            foreach (var index in new[] { true, false })
            {
                foreach (var s in footer.Streams)
                {
                    if (IsIndexArea(s.Kind) == index && s.Kind is not (OrcStreamKind.EncryptedIndex or OrcStreamKind.EncryptedData))
                    {
                        _streams.TryAdd((s.Column, s.Kind, -1), (offset, (long)s.Length));
                        offset += (long)s.Length;
                    }
                }

                for (var v = 0; v < footer.Encryption.Count; v++)
                {
                    foreach (var s in footer.Encryption[v].Streams)
                    {
                        if (IsIndexArea(s.Kind) == index)
                        {
                            _streams.TryAdd((s.Column, s.Kind, v), (offset, (long)s.Length));
                            offset += (long)s.Length;
                        }
                    }
                }
            }
        }

        Timezone = OrcTimezone.ForName(footer.WriterTimezone);
    }

    private static bool IsIndexArea(OrcStreamKind kind) =>
        kind is OrcStreamKind.RowIndex or OrcStreamKind.DictionaryCount or OrcStreamKind.BloomFilter
            or OrcStreamKind.BloomFilterUtf8 or OrcStreamKind.EncryptedIndex;

    public StripeInformation Info { get; }
    public StripeFooter Footer { get; }
    public OrcTimezone Timezone { get; }
    public int RowIndexStride => (int)_file.Footer.RowIndexStride;

    public ColumnEncoding Encoding(int column)
    {
        if (_file.VariantFor(column) is { } v && v.Index < Footer.Encryption.Count)
        {
            var encodings = Footer.Encryption[v.Index].Encodings;
            var i = column - v.Root;
            return i < encodings.Count ? encodings[i] : new ColumnEncoding { Kind = OrcEncodingKind.Direct };
        }

        return column < Footer.Columns.Count ? Footer.Columns[column] : new ColumnEncoding { Kind = OrcEncodingKind.Direct };
    }

    public bool Has(int column, OrcStreamKind kind) => Locate(column, kind) is not null;

    private (long Offset, long Length, VariantKeys? Keys)? Locate(int column, OrcStreamKind kind)
    {
        var variant = _file.VariantFor(column);
        var key = (column, kind, variant?.Index ?? -1);
        return _streams.TryGetValue(key, out var range) ? (range.Offset, range.Length, variant) : null;
    }

    /// <summary>The decompressed (and decrypted) stream, or null when the stripe has none.</summary>
    public ByteInput? Get(int column, OrcStreamKind kind)
    {
        if (Locate(column, kind) is not { } range)
        {
            return null;
        }

        if (range.Length == 0)
        {
            return new ByteInput([], _file.Compression == OrcCompressionKind.None ? null : [(0, 0)]);
        }

        var raw = _file.ReadRaw(range.Offset, checked((int)range.Length));
        if (range.Keys is { } keys)
        {
            var localKeys = _file.StripeLocalKeys[_stripeIndex];
            if (keys.Index >= localKeys.Count)
            {
                throw new InvalidDataException($"Corrupt ORC encryption: stripe {_stripeIndex} has no local key for variant {keys.Index}");
            }

            var iv = OrcCrypto.StreamIv(column, (int)kind, _file.EncryptStripeIds[_stripeIndex]);
            raw = OrcCrypto.Ctr(keys.StripeKey(localKeys[keys.Index]), iv, raw);
        }

        if (_file.Compression == OrcCompressionKind.None)
        {
            return new ByteInput(raw);
        }

        var chunks = new List<(long, long)>();
        return new ByteInput(OrcCompression.Decompress(_file.Compression, _file.BlockSize, raw, chunks), chunks);
    }

    /// <summary>The stream, or an empty one (so reading values from it fails with a clear error).</summary>
    public ByteInput GetOrEmpty(int column, OrcStreamKind kind) => Get(column, kind) ?? ByteInput.Empty;

    /// <summary>The column's row index entries (one per row group), or null when the stripe has no index for it.</summary>
    public List<RowIndexEntry>? RowIndex(int column)
    {
        if (!_rowIndexes.TryGetValue(column, out var entries))
        {
            var stream = Get(column, OrcStreamKind.RowIndex);
            entries = stream is null ? null : RowIndexMessage.Parse(stream.ReadSpan(stream.Remaining));
            _rowIndexes[column] = entries;
        }

        return entries;
    }

    /// <summary>The column's bloom filters (one per row group), preferring the UTF-8 kind; null when absent.</summary>
    public (List<BloomFilterProto> Filters, OrcStreamKind Kind)? BloomFilters(int column)
    {
        if (!_bloomFilters.TryGetValue(column, out var result))
        {
            result = null;
            foreach (var kind in new[] { OrcStreamKind.BloomFilterUtf8, OrcStreamKind.BloomFilter })
            {
                if (Get(column, kind) is { } stream)
                {
                    result = (BloomFilterProto.ParseIndex(stream.ReadSpan(stream.Remaining)), kind);
                    break;
                }
            }

            _bloomFilters[column] = result;
        }

        return result;
    }
}
