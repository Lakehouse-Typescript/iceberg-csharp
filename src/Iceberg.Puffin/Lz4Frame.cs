using System.Buffers.Binary;
using System.Numerics;

namespace Iceberg.Puffin;

/// <summary>Maximum uncompressed size of the blocks of an LZ4 frame (frame descriptor BD byte).</summary>
public enum Lz4BlockSize
{
    /// <summary>64 KiB blocks.</summary>
    Max64KB = 4,

    /// <summary>256 KiB blocks.</summary>
    Max256KB = 5,

    /// <summary>1 MiB blocks.</summary>
    Max1MB = 6,

    /// <summary>4 MiB blocks (the lz4 CLI default).</summary>
    Max4MB = 7,
}

/// <summary>How <see cref="Lz4Frame.Compress"/> builds a frame.</summary>
public sealed class Lz4FrameOptions
{
    /// <summary>The Puffin default: independent 4 MiB blocks, content size and content checksum present.</summary>
    public static Lz4FrameOptions Default { get; } = new();

    /// <summary>Maximum block size.</summary>
    public Lz4BlockSize BlockSize { get; init; } = Lz4BlockSize.Max4MB;

    /// <summary>Let blocks reference the previous 64 KiB of data (better ratio; blocks cannot be decoded alone).</summary>
    public bool BlockLinked { get; init; }

    /// <summary>Append an xxHash32 checksum to every block.</summary>
    public bool BlockChecksum { get; init; }

    /// <summary>Append an xxHash32 checksum of the whole content.</summary>
    public bool ContentChecksum { get; init; } = true;

    /// <summary>Record the uncompressed size in the frame header (required by Puffin).</summary>
    public bool ContentSize { get; init; } = true;

    /// <summary>A dictionary the blocks may reference (its last 64 KiB are used); decoders need the same bytes.</summary>
    public ReadOnlyMemory<byte>? Dictionary { get; init; }

    /// <summary>The dictionary ID to record in the frame header, if any.</summary>
    public uint? DictionaryId { get; init; }
}

/// <summary>Dictionaries and limits for <see cref="Lz4Frame.Decompress"/>.</summary>
public sealed class Lz4DecompressOptions
{
    /// <summary>Accepts any sequence of LZ4, skippable and legacy frames.</summary>
    public static Lz4DecompressOptions Default { get; } = new();

    /// <summary>Dictionaries by the ID frames record in their header.</summary>
    public IReadOnlyDictionary<uint, ReadOnlyMemory<byte>>? Dictionaries { get; init; }

    /// <summary>The dictionary for frames that were compressed with one but record no dictionary ID.</summary>
    public ReadOnlyMemory<byte>? Dictionary { get; init; }

    /// <summary>Require exactly one LZ4 frame (no skippable, legacy or further frames), as Puffin does.</summary>
    public bool SingleFrame { get; init; }
}

/// <summary>
/// The LZ4 frame format (lz4_Frame_format.md, v1.6.x): frames with any combination of block size, independent or
/// linked blocks, block checksums, content size, content checksum and dictionary ID; skippable frames; the legacy
/// frame format; and concatenations of these. Puffin uses a single frame with the content size present.
/// </summary>
public static class Lz4Frame
{
    private const uint FrameMagic = 0x184D2204;
    private const uint SkippableMagicBase = 0x184D2A50;
    private const uint LegacyMagic = 0x184C2102;
    private const int LegacyBlockSize = 8 << 20;
    private const uint UncompressedBlockFlag = 0x80000000;
    private const int MaxHistory = 64 * 1024;

    private const byte FlgVersionMask = 0xC0;
    private const byte FlgVersion1 = 0x40;
    private const byte FlgBlockIndependence = 0x20;
    private const byte FlgBlockChecksum = 0x10;
    private const byte FlgContentSize = 0x08;
    private const byte FlgContentChecksum = 0x04;
    private const byte FlgReserved = 0x02;
    private const byte FlgDictionaryId = 0x01;

    /// <summary>Compresses <paramref name="data"/> into one LZ4 frame.</summary>
    public static byte[] Compress(ReadOnlySpan<byte> data, Lz4FrameOptions? options = null)
    {
        options ??= Lz4FrameOptions.Default;
        var blockMaxSize = BlockMaxSize((int)options.BlockSize);
        if (options.BlockSize is < Lz4BlockSize.Max64KB or > Lz4BlockSize.Max4MB)
        {
            throw new ArgumentOutOfRangeException(nameof(options), options.BlockSize, "Unknown LZ4 block size");
        }

        var dictionary = DictionaryTail(options.Dictionary);
        using var output = new MemoryStream(data.Length / 2 + 64);
        Span<byte> header = stackalloc byte[19];
        BinaryPrimitives.WriteUInt32LittleEndian(header, FrameMagic);
        var flg = (byte)(FlgVersion1
            | (options.BlockLinked ? 0 : FlgBlockIndependence)
            | (options.BlockChecksum ? FlgBlockChecksum : 0)
            | (options.ContentSize ? FlgContentSize : 0)
            | (options.ContentChecksum ? FlgContentChecksum : 0)
            | (options.DictionaryId is null ? 0 : FlgDictionaryId));
        header[4] = flg;
        header[5] = (byte)((int)options.BlockSize << 4);
        var length = 6;
        if (options.ContentSize)
        {
            BinaryPrimitives.WriteUInt64LittleEndian(header[length..], (ulong)data.Length);
            length += 8;
        }

        if (options.DictionaryId is { } dictId)
        {
            BinaryPrimitives.WriteUInt32LittleEndian(header[length..], dictId);
            length += 4;
        }

        header[length] = HeaderChecksum(header[4..length]);
        output.Write(header[..(length + 1)]);

        // Blocks are compressed over [dictionary tail][data] so matches can reach the dictionary (and, for linked
        // blocks, earlier data).
        var buffer = new byte[dictionary.Length + data.Length];
        dictionary.CopyTo(buffer);
        data.CopyTo(buffer.AsSpan(dictionary.Length));
        var compressed = new byte[Lz4Block.MaxCompressedLength(blockMaxSize)];
        var linkedTable = options.BlockLinked ? PrimedTable(buffer, dictionary.Length) : null;
        Span<byte> word = stackalloc byte[4];
        for (var start = 0; start < data.Length; start += blockMaxSize)
        {
            var blockStart = dictionary.Length + start;
            var blockEnd = blockStart + Math.Min(blockMaxSize, data.Length - start);
            int written;
            if (options.BlockLinked)
            {
                written = Lz4Block.Compress(buffer, 0, blockStart, blockEnd, linkedTable!, compressed);
            }
            else
            {
                // Independent blocks see only the dictionary, laid out right before the block.
                var local = new byte[dictionary.Length + blockEnd - blockStart];
                dictionary.CopyTo(local);
                buffer.AsSpan(blockStart, blockEnd - blockStart).CopyTo(local.AsSpan(dictionary.Length));
                written = Lz4Block.Compress(local, 0, dictionary.Length, local.Length, PrimedTable(local, dictionary.Length), compressed);
            }

            var raw = buffer.AsSpan(blockStart, blockEnd - blockStart);
            var stored = written < raw.Length ? compressed.AsSpan(0, written) : raw;
            BinaryPrimitives.WriteUInt32LittleEndian(word, (uint)stored.Length | (written < raw.Length ? 0 : UncompressedBlockFlag));
            output.Write(word);
            output.Write(stored);
            if (options.BlockChecksum)
            {
                BinaryPrimitives.WriteUInt32LittleEndian(word, XxHash32.Hash(stored));
                output.Write(word);
            }
        }

        BinaryPrimitives.WriteUInt32LittleEndian(word, 0); // EndMark
        output.Write(word);
        if (options.ContentChecksum)
        {
            BinaryPrimitives.WriteUInt32LittleEndian(word, XxHash32.Hash(data));
            output.Write(word);
        }

        return output.ToArray();
    }

    /// <summary>
    /// Builds a skippable frame (magic 0x184D2A50 + <paramref name="magicNibble"/>) carrying
    /// <paramref name="userData"/>, which decoders ignore.
    /// </summary>
    public static byte[] SkippableFrame(int magicNibble, ReadOnlySpan<byte> userData)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(magicNibble);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(magicNibble, 15);
        var frame = new byte[8 + userData.Length];
        BinaryPrimitives.WriteUInt32LittleEndian(frame, SkippableMagicBase + (uint)magicNibble);
        BinaryPrimitives.WriteUInt32LittleEndian(frame.AsSpan(4), (uint)userData.Length);
        userData.CopyTo(frame.AsSpan(8));
        return frame;
    }

    /// <summary>Compresses <paramref name="data"/> in the legacy frame format (independent 8 MiB blocks, no checksums).</summary>
    public static byte[] CompressLegacy(ReadOnlySpan<byte> data)
    {
        using var output = new MemoryStream(data.Length / 2 + 16);
        Span<byte> word = stackalloc byte[4];
        BinaryPrimitives.WriteUInt32LittleEndian(word, LegacyMagic);
        output.Write(word);
        var compressed = new byte[Lz4Block.MaxCompressedLength(LegacyBlockSize)];
        for (var start = 0; start < data.Length; start += LegacyBlockSize)
        {
            var block = data.Slice(start, Math.Min(LegacyBlockSize, data.Length - start));
            var written = Lz4Block.Compress(block, 0, 0, block.Length, Lz4Block.NewTable(), compressed);
            BinaryPrimitives.WriteUInt32LittleEndian(word, (uint)written);
            output.Write(word);
            output.Write(compressed.AsSpan(0, written));
        }

        return output.ToArray();
    }

    /// <summary>
    /// Decompresses a sequence of LZ4 frames, skippable frames and legacy frames, concatenating the contents (as the
    /// lz4 CLI does). Frames that record a dictionary ID are decoded with the matching dictionary from
    /// <paramref name="options"/>.
    /// </summary>
    /// <exception cref="IcebergException">The data is corrupt, or a frame needs a dictionary that was not supplied.</exception>
    public static byte[] Decompress(ReadOnlySpan<byte> data, Lz4DecompressOptions? options = null)
    {
        options ??= Lz4DecompressOptions.Default;
        var output = new Output(data.Length);
        var pos = 0;
        var frames = 0;
        do
        {
            if (data.Length - pos < 4)
            {
                throw Corrupt("missing LZ4 frame magic");
            }

            var magic = BinaryPrimitives.ReadUInt32LittleEndian(data[pos..]);
            if (frames > 0 && options.SingleFrame)
            {
                throw Corrupt($"{data.Length - pos} unexpected bytes after the LZ4 frame");
            }

            if (magic == FrameMagic)
            {
                pos = DecodeFrame(data, pos, output, options);
            }
            else if ((magic & 0xFFFFFFF0) == SkippableMagicBase && !options.SingleFrame)
            {
                if (data.Length - pos < 8)
                {
                    throw Corrupt("truncated skippable frame");
                }

                var size = BinaryPrimitives.ReadUInt32LittleEndian(data[(pos + 4)..]);
                if (size > (uint)(data.Length - pos - 8))
                {
                    throw Corrupt("skippable frame exceeds the data");
                }

                pos += 8 + (int)size;
            }
            else if (magic == LegacyMagic && !options.SingleFrame)
            {
                pos = DecodeLegacyFrame(data, pos + 4, output);
            }
            else
            {
                throw Corrupt($"unknown LZ4 frame magic 0x{magic:X8}");
            }

            frames++;
        }
        while (pos < data.Length);

        return output.ToArray();
    }

    private static int DecodeFrame(ReadOnlySpan<byte> frame, int start, Output output, Lz4DecompressOptions options)
    {
        var pos = start + 4;
        if (frame.Length - pos < 3)
        {
            throw Corrupt("truncated LZ4 frame descriptor");
        }

        var flg = frame[pos];
        var bd = frame[pos + 1];
        if ((flg & FlgVersionMask) != FlgVersion1)
        {
            throw Corrupt($"unsupported LZ4 frame version {(flg >> 6) & 3}");
        }

        if ((flg & FlgReserved) != 0 || (bd & 0x8F) != 0)
        {
            throw Corrupt("reserved LZ4 frame descriptor bits are set");
        }

        var blockSizeId = (bd >> 4) & 7;
        if (blockSizeId < 4)
        {
            throw Corrupt($"invalid LZ4 block maximum size id {blockSizeId}");
        }

        var descriptorLength = 2 + ((flg & FlgContentSize) != 0 ? 8 : 0) + ((flg & FlgDictionaryId) != 0 ? 4 : 0);
        if (frame.Length - pos < descriptorLength + 1)
        {
            throw Corrupt("truncated LZ4 frame descriptor");
        }

        var descriptor = frame.Slice(pos, descriptorLength);
        if (frame[pos + descriptorLength] != HeaderChecksum(descriptor))
        {
            throw Corrupt("LZ4 frame descriptor checksum mismatch");
        }

        var field = 2;
        long contentSize = -1;
        if ((flg & FlgContentSize) != 0)
        {
            var size = BinaryPrimitives.ReadUInt64LittleEndian(descriptor[field..]);
            if (size > (ulong)(Array.MaxLength - output.Length))
            {
                throw Corrupt($"LZ4 frame content size {size} is too large");
            }

            contentSize = (long)size;
            field += 8;
        }

        ReadOnlySpan<byte> dictionary = default;
        if ((flg & FlgDictionaryId) != 0)
        {
            var dictId = BinaryPrimitives.ReadUInt32LittleEndian(descriptor[field..]);
            if (options.Dictionaries?.TryGetValue(dictId, out var dict) != true)
            {
                throw new IcebergException(
                    $"The LZ4 frame was compressed with dictionary ID {dictId}; supply it through Lz4DecompressOptions.Dictionaries");
            }

            dictionary = DictionaryTail(dict);
        }
        else if (options.Dictionary is { } defaultDictionary)
        {
            dictionary = DictionaryTail(defaultDictionary);
        }

        pos += descriptorLength + 1;
        var blockMaxSize = BlockMaxSize(blockSizeId);
        var independent = (flg & FlgBlockIndependence) != 0;
        var blockChecksum = (flg & FlgBlockChecksum) != 0;
        var frameStart = output.Length;
        if (contentSize >= 0)
        {
            output.Reserve(contentSize);
        }

        while (true)
        {
            if (frame.Length - pos < 4)
            {
                throw Corrupt("truncated LZ4 block header");
            }

            var blockHeader = BinaryPrimitives.ReadUInt32LittleEndian(frame[pos..]);
            pos += 4;
            if (blockHeader == 0)
            {
                break; // EndMark
            }

            var uncompressed = (blockHeader & UncompressedBlockFlag) != 0;
            var blockLength = (int)(blockHeader & ~UncompressedBlockFlag);
            if (blockLength > blockMaxSize || blockLength > frame.Length - pos - (blockChecksum ? 4 : 0))
            {
                throw Corrupt("LZ4 block exceeds the frame or its maximum size");
            }

            var block = frame.Slice(pos, blockLength);
            pos += blockLength;
            if (blockChecksum)
            {
                if (BinaryPrimitives.ReadUInt32LittleEndian(frame[pos..]) != XxHash32.Hash(block))
                {
                    throw Corrupt("LZ4 block checksum mismatch");
                }

                pos += 4;
            }

            var limit = output.Length + blockMaxSize;
            if (contentSize >= 0)
            {
                limit = (int)Math.Min(limit, frameStart + contentSize);
            }

            output.Reserve(limit - output.Length);
            if (uncompressed)
            {
                if (blockLength > limit - output.Length)
                {
                    throw Corrupt("LZ4 frame content exceeds its declared size");
                }

                output.Append(block);
            }
            else
            {
                // Linked blocks see the frame's earlier output (then the dictionary); independent ones only the dictionary.
                var historyStart = independent ? output.Length : frameStart;
                output.Length += Lz4Block.Decompress(block, output.Buffer, output.Length, limit, historyStart, dictionary);
            }
        }

        var contentLength = output.Length - frameStart;
        if (contentSize >= 0 && contentLength != contentSize)
        {
            throw Corrupt($"LZ4 frame declares {contentSize} content bytes but contains {contentLength}");
        }

        if ((flg & FlgContentChecksum) != 0)
        {
            if (frame.Length - pos < 4)
            {
                throw Corrupt("truncated LZ4 content checksum");
            }

            if (BinaryPrimitives.ReadUInt32LittleEndian(frame[pos..]) != XxHash32.Hash(output.Buffer.AsSpan(frameStart, contentLength)))
            {
                throw Corrupt("LZ4 content checksum mismatch");
            }

            pos += 4;
        }

        return pos;
    }

    private static int DecodeLegacyFrame(ReadOnlySpan<byte> data, int pos, Output output)
    {
        // Legacy frames end at the end of the input or where another frame's magic number starts.
        while (data.Length - pos >= 4)
        {
            var size = BinaryPrimitives.ReadUInt32LittleEndian(data[pos..]);
            if (size == FrameMagic || size == LegacyMagic || (size & 0xFFFFFFF0) == SkippableMagicBase)
            {
                break;
            }

            pos += 4;
            if (size > (uint)(data.Length - pos) || size > Lz4Block.MaxCompressedLength(LegacyBlockSize))
            {
                throw Corrupt("legacy LZ4 block exceeds the data");
            }

            output.Reserve(LegacyBlockSize);
            output.Length += Lz4Block.Decompress(data.Slice(pos, (int)size), output.Buffer, output.Length,
                output.Length + LegacyBlockSize, output.Length, default);
            pos += (int)size;
        }

        if (pos != data.Length && data.Length - pos < 4)
        {
            throw Corrupt("truncated legacy LZ4 block");
        }

        return pos;
    }

    private static int BlockMaxSize(int id) => 1 << (8 + (2 * id));

    private static byte HeaderChecksum(ReadOnlySpan<byte> descriptor) => (byte)(XxHash32.Hash(descriptor) >> 8);

    private static ReadOnlySpan<byte> DictionaryTail(ReadOnlyMemory<byte>? dictionary)
    {
        if (dictionary is not { } dict)
        {
            return default;
        }

        var span = dict.Span;
        return span.Length > MaxHistory ? span[^MaxHistory..] : span;
    }

    private static int[] PrimedTable(ReadOnlySpan<byte> buffer, int dictionaryLength)
    {
        var table = Lz4Block.NewTable();
        Lz4Block.Prime(buffer, 0, dictionaryLength, table);
        return table;
    }

    private static IcebergException Corrupt(string message) => Lz4Block.Corrupt(message);

    /// <summary>A growable output buffer.</summary>
    private sealed class Output(int initialCapacity)
    {
        public byte[] Buffer = new byte[Math.Max(64, Math.Min(initialCapacity, 1 << 20))];

        public int Length;

        public void Reserve(long additional)
        {
            var needed = Length + additional;
            if (needed > Array.MaxLength)
            {
                throw Corrupt("LZ4 content is too large");
            }

            if (needed > Buffer.Length)
            {
                Array.Resize(ref Buffer, (int)Math.Min(Array.MaxLength, Math.Max(needed, (long)Buffer.Length * 2)));
            }
        }

        public void Append(ReadOnlySpan<byte> bytes)
        {
            Reserve(bytes.Length);
            bytes.CopyTo(Buffer.AsSpan(Length));
            Length += bytes.Length;
        }

        public byte[] ToArray() => Buffer.Length == Length ? Buffer : Buffer[..Length];
    }
}

/// <summary>xxHash32 (used by the LZ4 frame format for header, block, and content checksums).</summary>
internal static class XxHash32
{
    private const uint Prime1 = 2654435761U;
    private const uint Prime2 = 2246822519U;
    private const uint Prime3 = 3266489917U;
    private const uint Prime4 = 668265263U;
    private const uint Prime5 = 374761393U;

    public static uint Hash(ReadOnlySpan<byte> data, uint seed = 0)
    {
        var i = 0;
        uint h;
        if (data.Length >= 16)
        {
            var v1 = seed + Prime1 + Prime2;
            var v2 = seed + Prime2;
            var v3 = seed;
            var v4 = seed - Prime1;
            while (i <= data.Length - 16)
            {
                v1 = Round(v1, BinaryPrimitives.ReadUInt32LittleEndian(data[i..]));
                v2 = Round(v2, BinaryPrimitives.ReadUInt32LittleEndian(data[(i + 4)..]));
                v3 = Round(v3, BinaryPrimitives.ReadUInt32LittleEndian(data[(i + 8)..]));
                v4 = Round(v4, BinaryPrimitives.ReadUInt32LittleEndian(data[(i + 12)..]));
                i += 16;
            }

            h = BitOperations.RotateLeft(v1, 1) + BitOperations.RotateLeft(v2, 7)
                + BitOperations.RotateLeft(v3, 12) + BitOperations.RotateLeft(v4, 18);
        }
        else
        {
            h = seed + Prime5;
        }

        h += (uint)data.Length;
        for (; i + 4 <= data.Length; i += 4)
        {
            h += BinaryPrimitives.ReadUInt32LittleEndian(data[i..]) * Prime3;
            h = BitOperations.RotateLeft(h, 17) * Prime4;
        }

        for (; i < data.Length; i++)
        {
            h += data[i] * Prime5;
            h = BitOperations.RotateLeft(h, 11) * Prime1;
        }

        h ^= h >> 15;
        h *= Prime2;
        h ^= h >> 13;
        h *= Prime3;
        h ^= h >> 16;
        return h;
    }

    private static uint Round(uint acc, uint input) => BitOperations.RotateLeft(acc + (input * Prime2), 13) * Prime1;
}
