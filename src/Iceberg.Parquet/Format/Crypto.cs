using System.Buffers.Binary;
using System.Security.Cryptography;

namespace Iceberg.Parquet.Format;

/// <summary>Module types of Parquet modular encryption, used in module AADs.</summary>
internal enum ModuleType : byte
{
    Footer = 0,
    ColumnMetaData = 1,
    DataPage = 2,
    DictionaryPage = 3,
    DataPageHeader = 4,
    DictionaryPageHeader = 5,
    ColumnIndex = 6,
    OffsetIndex = 7,
    BloomFilterHeader = 8,
    BloomFilterBitset = 9,
}

/// <summary>
/// AES-GCM and AES-CTR module ciphers of Parquet modular encryption. A GCM module is
/// <c>length(4, LE) | nonce(12) | ciphertext | tag(16)</c>; a CTR module has no tag and its IV is the nonce
/// followed by a 32-bit big-endian counter starting at 1.
/// </summary>
internal static class ModuleCipher
{
    public const int NonceLength = 12;
    public const int TagLength = 16;
    public const int LengthPrefix = 4;
    public const int GcmOverhead = LengthPrefix + NonceLength + TagLength;
    public const int CtrOverhead = LengthPrefix + NonceLength;

    public static void CheckKey(byte[] key)
    {
        if (key.Length is not (16 or 24 or 32))
        {
            throw new ParquetException($"Invalid AES key length {key.Length} (expected 16, 24 or 32 bytes)");
        }
    }

    /// <summary>The module AAD: file AAD, module type, then row group, column and page ordinals as needed.</summary>
    public static byte[] ModuleAad(byte[] fileAad, ModuleType type, int rowGroup = -1, int column = -1, int page = -1)
    {
        var length = fileAad.Length + 1 + (rowGroup >= 0 ? 2 : 0) + (column >= 0 ? 2 : 0) + (page >= 0 ? 2 : 0);
        var aad = new byte[length];
        fileAad.CopyTo(aad, 0);
        var pos = fileAad.Length;
        aad[pos++] = (byte)type;
        foreach (var ordinal in new[] { rowGroup, column, page })
        {
            if (ordinal < 0)
            {
                continue;
            }

            if (ordinal > short.MaxValue)
            {
                throw new ParquetException($"Encrypted files support at most {short.MaxValue + 1} row groups, columns and pages per chunk");
            }

            BinaryPrimitives.WriteInt16LittleEndian(aad.AsSpan(pos), (short)ordinal);
            pos += 2;
        }

        return aad;
    }

    public static int ModuleLength(ReadOnlySpan<byte> module)
    {
        if (module.Length < LengthPrefix)
        {
            throw new ParquetException("Truncated encrypted module");
        }

        var length = BinaryPrimitives.ReadInt32LittleEndian(module);
        if (length < NonceLength || length > module.Length - LengthPrefix)
        {
            throw new ParquetException($"Invalid encrypted module length {length}");
        }

        return length;
    }

    public static byte[] DecryptGcm(byte[] key, ReadOnlySpan<byte> module, byte[] aad)
    {
        var length = ModuleLength(module);
        if (length < NonceLength + TagLength)
        {
            throw new ParquetException("Encrypted module is too short");
        }

        var body = module.Slice(LengthPrefix, length);
        var nonce = body[..NonceLength];
        var tag = body[^TagLength..];
        var ciphertext = body[NonceLength..^TagLength];
        var plaintext = new byte[ciphertext.Length];
        try
        {
            using var gcm = new AesGcm(key, TagLength);
            gcm.Decrypt(nonce, ciphertext, tag, plaintext, aad);
        }
        catch (CryptographicException e)
        {
            throw new ParquetException("Failed to decrypt a Parquet module: wrong key or AAD prefix, or corrupt data", e);
        }

        return plaintext;
    }

    public static byte[] DecryptCtr(byte[] key, ReadOnlySpan<byte> module)
    {
        var length = ModuleLength(module);
        var body = module.Slice(LengthPrefix, length);
        var plaintext = body[NonceLength..].ToArray();
        ApplyCtr(key, body[..NonceLength], plaintext);
        return plaintext;
    }

    public static byte[] EncryptGcm(byte[] key, ReadOnlySpan<byte> plaintext, byte[] aad, ReadOnlySpan<byte> nonce)
    {
        var module = new byte[GcmOverhead + plaintext.Length];
        BinaryPrimitives.WriteInt32LittleEndian(module, module.Length - LengthPrefix);
        nonce.CopyTo(module.AsSpan(LengthPrefix));
        using var gcm = new AesGcm(key, TagLength);
        gcm.Encrypt(nonce, plaintext, module.AsSpan(LengthPrefix + NonceLength, plaintext.Length), module.AsSpan(module.Length - TagLength), aad);
        return module;
    }

    public static byte[] EncryptCtr(byte[] key, ReadOnlySpan<byte> plaintext, ReadOnlySpan<byte> nonce)
    {
        var module = new byte[CtrOverhead + plaintext.Length];
        BinaryPrimitives.WriteInt32LittleEndian(module, module.Length - LengthPrefix);
        nonce.CopyTo(module.AsSpan(LengthPrefix));
        var data = module.AsSpan(CtrOverhead);
        plaintext.CopyTo(data);
        ApplyCtr(key, nonce, data);
        return module;
    }

    /// <summary>The GCM tag of <paramref name="plaintext"/>, used to verify plaintext-footer signatures.</summary>
    public static byte[] GcmTag(byte[] key, ReadOnlySpan<byte> plaintext, byte[] aad, ReadOnlySpan<byte> nonce)
    {
        var ciphertext = new byte[plaintext.Length];
        var tag = new byte[TagLength];
        using var gcm = new AesGcm(key, TagLength);
        gcm.Encrypt(nonce, plaintext, ciphertext, tag, aad);
        return tag;
    }

    private static void ApplyCtr(byte[] key, ReadOnlySpan<byte> nonce, Span<byte> data)
    {
        using var aes = Aes.Create();
        aes.Key = key;
        const int chunkBlocks = 4096;
        var counterBlocks = new byte[chunkBlocks * 16];
        var keystream = new byte[chunkBlocks * 16];
        uint counter = 1;
        for (var offset = 0; offset < data.Length; offset += counterBlocks.Length)
        {
            var bytes = Math.Min(counterBlocks.Length, data.Length - offset);
            var blocks = (bytes + 15) / 16;
            for (var b = 0; b < blocks; b++)
            {
                nonce.CopyTo(counterBlocks.AsSpan(b * 16));
                BinaryPrimitives.WriteUInt32BigEndian(counterBlocks.AsSpan((b * 16) + 12), counter++);
            }

            aes.EncryptEcb(counterBlocks.AsSpan(0, blocks * 16), keystream.AsSpan(0, blocks * 16), PaddingMode.None);
            var chunk = data.Slice(offset, bytes);
            for (var i = 0; i < chunk.Length; i++)
            {
                chunk[i] ^= keystream[i];
            }
        }
    }
}

/// <summary>Encryption state of one file being read or written: the file AAD, cipher mode, and keys.</summary>
internal sealed class FileCrypto
{
    public FileCrypto(bool ctr, byte[] fileAad)
    {
        Ctr = ctr;
        FileAad = fileAad;
    }

    /// <summary>AES_GCM_CTR_V1: page bodies use CTR, everything else GCM.</summary>
    public bool Ctr { get; }

    public byte[] FileAad { get; }

    public byte[] Aad(ModuleType type, int rowGroup = -1, int column = -1, int page = -1) =>
        ModuleCipher.ModuleAad(FileAad, type, rowGroup, column, page);

    /// <summary>Decrypts a page body (data or dictionary page), which uses CTR in AES_GCM_CTR_V1 files.</summary>
    public byte[] DecryptPage(byte[] key, ReadOnlySpan<byte> module, ModuleType type, int rowGroup, int column, int page) =>
        Ctr ? ModuleCipher.DecryptCtr(key, module) : ModuleCipher.DecryptGcm(key, module, Aad(type, rowGroup, column, page));

    public byte[] Decrypt(byte[] key, ReadOnlySpan<byte> module, ModuleType type, int rowGroup = -1, int column = -1, int page = -1) =>
        ModuleCipher.DecryptGcm(key, module, Aad(type, rowGroup, column, page));
}
