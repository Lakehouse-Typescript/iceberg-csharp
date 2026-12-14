using System.Security.Cryptography;
using Iceberg.Orc.Proto;

namespace Iceberg.Orc;

/// <summary>
/// AES/CTR as used by ORC column encryption: streams are encrypted after compression with a 16-byte IV of
/// column id (3 bytes), stream kind (2), encryption stripe id (3) and an 8-byte block counter.
/// </summary>
internal static class OrcCrypto
{
    public const int IvLength = 16;

    public static int KeyLength(OrcEncryptionAlgorithm algorithm) => algorithm switch
    {
        OrcEncryptionAlgorithm.AesCtr128 => 16,
        OrcEncryptionAlgorithm.AesCtr256 => 32,
        _ => throw new NotSupportedException($"Unsupported ORC encryption algorithm {algorithm}"),
    };

    public static OrcEncryptionAlgorithm AlgorithmForKey(byte[] key) => key.Length switch
    {
        16 => OrcEncryptionAlgorithm.AesCtr128,
        32 => OrcEncryptionAlgorithm.AesCtr256,
        _ => throw new NotSupportedException($"ORC encryption needs a 16- or 32-byte key (AES_CTR_128/256), got {key.Length} bytes"),
    };

    /// <summary>The IV for one stream (or statistics blob) of a column (CryptoUtils.modifyIvForStream).</summary>
    public static byte[] StreamIv(int column, int kind, long stripeId)
    {
        if (column is < 0 or > 0xFFFFFF || kind is < 0 or > 0xFFFF || stripeId is < 1 or > 0xFFFFFF)
        {
            throw new InvalidDataException($"ORC encryption IV out of range (column {column}, kind {kind}, stripe {stripeId})");
        }

        var iv = new byte[IvLength];
        iv[0] = (byte)(column >> 16);
        iv[1] = (byte)(column >> 8);
        iv[2] = (byte)column;
        iv[3] = (byte)(kind >> 8);
        iv[4] = (byte)kind;
        iv[5] = (byte)(stripeId >> 16);
        iv[6] = (byte)(stripeId >> 8);
        iv[7] = (byte)stripeId;
        return iv;
    }

    /// <summary>AES/CTR/NoPadding (encryption and decryption are the same operation); the IV is a 128-bit big-endian counter.</summary>
    public static byte[] Ctr(byte[] key, byte[] iv, ReadOnlySpan<byte> input)
    {
        var output = new byte[input.Length];
        if (input.Length == 0)
        {
            return output;
        }

        using var aes = Aes.Create();
        aes.Key = key;
        const int batchBlocks = 256;
        var counter = (byte[])iv.Clone();
        var counters = new byte[batchBlocks * 16];
        var keystream = new byte[batchBlocks * 16];
        for (var offset = 0; offset < input.Length; offset += keystream.Length)
        {
            var blocks = Math.Min(batchBlocks, (input.Length - offset + 15) / 16);
            for (var b = 0; b < blocks; b++)
            {
                counter.CopyTo(counters, b * 16);
                Increment(counter);
            }

            aes.EncryptEcb(counters.AsSpan(0, blocks * 16), keystream.AsSpan(0, blocks * 16), PaddingMode.None);
            var count = Math.Min(blocks * 16, input.Length - offset);
            for (var i = 0; i < count; i++)
            {
                output[offset + i] = (byte)(input[offset + i] ^ keystream[i]);
            }
        }

        return output;
    }

    private static void Increment(byte[] counter)
    {
        for (var i = counter.Length - 1; i >= 0; i--)
        {
            if (++counter[i] != 0)
            {
                return;
            }
        }
    }

    /// <summary>
    /// Turns an "encrypted local key" into the local key: AES/CTR with the master key and the first 16 bytes as IV.
    /// ORC's InMemoryKeystore does this directly; the Hadoop KMS shim flips the IV bits and Hadoop's
    /// KeyProviderCryptoExtension flips them back, so both arrive at the same key.
    /// </summary>
    public static byte[] DecryptLocalKey(byte[] masterKey, byte[] encryptedKey)
    {
        if (encryptedKey.Length < IvLength)
        {
            throw new InvalidDataException("ORC encrypted local key is shorter than an AES block");
        }

        return Ctr(masterKey, encryptedKey[..IvLength], encryptedKey);
    }

    /// <summary>Creates a local key the way ORC's InMemoryKeystore does: random "encrypted" bytes decrypted with the master key.</summary>
    public static (byte[] Encrypted, byte[] Local) NewLocalKey(byte[] masterKey)
    {
        var encrypted = RandomNumberGenerator.GetBytes(masterKey.Length);
        return (encrypted, DecryptLocalKey(masterKey, encrypted));
    }
}
