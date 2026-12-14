using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Security.Cryptography;
using Iceberg.Avro;
using Iceberg.IO;

namespace Iceberg.Encryption;

/// <summary>
/// The AES GCM Stream file format ("AGS1", gcm-stream-spec): <c>Magic BlockLength CipherBlock*</c>, where each
/// cipher block is <c>nonce(12) ciphertext tag(16)</c> and its AAD is the file's AAD prefix followed by the
/// block index as a 4-byte little-endian int.
/// </summary>
public static class AesGcmStream
{
    public static ReadOnlySpan<byte> Magic => "AGS1"u8;
    public const int NonceLength = 12;
    public const int TagLength = 16;
    public const int DefaultBlockLength = 1024 * 1024;

    public static byte[] Encrypt(ReadOnlySpan<byte> plaintext, byte[] key, ReadOnlySpan<byte> aadPrefix, int blockLength = DefaultBlockLength)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(blockLength, 0);
        var blocks = (plaintext.Length + blockLength - 1) / blockLength;
        var output = new byte[8 + plaintext.Length + (blocks * (NonceLength + TagLength))];
        Magic.CopyTo(output);
        BinaryPrimitives.WriteInt32LittleEndian(output.AsSpan(4), blockLength);
        using var gcm = new AesGcm(key, TagLength);
        var aad = new byte[aadPrefix.Length + 4];
        aadPrefix.CopyTo(aad);
        var pos = 8;
        for (var i = 0; i < blocks; i++)
        {
            var block = plaintext.Slice(i * blockLength, Math.Min(blockLength, plaintext.Length - (i * blockLength)));
            var nonce = output.AsSpan(pos, NonceLength);
            RandomNumberGenerator.Fill(nonce);
            BinaryPrimitives.WriteInt32LittleEndian(aad.AsSpan(aadPrefix.Length), i);
            gcm.Encrypt(nonce, block, output.AsSpan(pos + NonceLength, block.Length), output.AsSpan(pos + NonceLength + block.Length, TagLength), aad);
            pos += NonceLength + block.Length + TagLength;
        }

        return output;
    }

    /// <param name="expectedLength">The ciphertext length from a trusted source (e.g. the manifest); detects truncation.</param>
    public static byte[] Decrypt(ReadOnlySpan<byte> ciphertext, byte[] key, ReadOnlySpan<byte> aadPrefix, long? expectedLength = null)
    {
        if (ciphertext.Length < 8 || !ciphertext[..4].SequenceEqual(Magic))
        {
            throw new IcebergException("Not an AES GCM Stream (AGS1) file");
        }

        if (expectedLength is { } len && len != ciphertext.Length)
        {
            throw new IcebergException($"Encrypted file length {ciphertext.Length} does not match the trusted length {len}");
        }

        var blockLength = BinaryPrimitives.ReadInt32LittleEndian(ciphertext[4..]);
        var cipherBlock = NonceLength + blockLength + TagLength;
        var body = ciphertext.Length - 8;
        var blocks = (body + cipherBlock - 1) / cipherBlock;
        var plaintext = new byte[body - (blocks * (NonceLength + TagLength))];
        using var gcm = new AesGcm(key, TagLength);
        var aad = new byte[aadPrefix.Length + 4];
        aadPrefix.CopyTo(aad);
        var pos = 8;
        for (var i = 0; i < blocks; i++)
        {
            var length = Math.Min(cipherBlock, ciphertext.Length - pos) - NonceLength - TagLength;
            if (length <= 0)
            {
                throw new IcebergException("Corrupt AGS1 stream: empty cipher block");
            }

            BinaryPrimitives.WriteInt32LittleEndian(aad.AsSpan(aadPrefix.Length), i);
            gcm.Decrypt(ciphertext.Slice(pos, NonceLength), ciphertext.Slice(pos + NonceLength, length),
                ciphertext.Slice(pos + NonceLength + length, TagLength), plaintext.AsSpan(i * blockLength, length), aad);
            pos += NonceLength + length + TagLength;
        }

        return plaintext;
    }
}

/// <summary>
/// Per-file key metadata, serialized like the reference implementation's <c>StandardKeyMetadata</c>:
/// a version byte (1) followed by the Avro binary encoding of
/// <c>{0: encryption_key binary, 1: aad_prefix optional binary, 2: file_length optional long}</c>.
/// </summary>
public sealed record StandardKeyMetadata(byte[] EncryptionKey, byte[]? AadPrefix, long? FileLength = null)
{
    private const string SchemaJson = """
        {"type":"record","name":"key_metadata","fields":[
          {"name":"encryption_key","type":"bytes","field-id":0},
          {"name":"aad_prefix","type":["null","bytes"],"default":null,"field-id":1},
          {"name":"file_length","type":["null","long"],"default":null,"field-id":2}]}
        """;

    private static readonly AvroRecordSchema Schema = (AvroRecordSchema)AvroSchema.Parse(SchemaJson);

    public byte[] Serialize()
    {
        using var output = new MemoryStream();
        output.WriteByte(1);
        new AvroEncoder(output).Write(Schema, new AvroRecord(Schema, [EncryptionKey, AadPrefix, FileLength]));
        return output.ToArray();
    }

    public static StandardKeyMetadata Parse(byte[] bytes)
    {
        if (bytes.Length == 0 || bytes[0] != 1)
        {
            throw new IcebergException("Unsupported key metadata version");
        }

        var record = (AvroRecord)new AvroDecoder(bytes, 1, bytes.Length - 1).Read(Schema)!;
        return new StandardKeyMetadata((byte[])record[0]!, record[1] as byte[], record[2] as long?);
    }

    public bool Equals(StandardKeyMetadata? other) =>
        other is not null && EncryptionKey.AsSpan().SequenceEqual(other.EncryptionKey)
        && (AadPrefix ?? []).AsSpan().SequenceEqual(other.AadPrefix ?? []) && FileLength == other.FileLength;

    public override int GetHashCode() => HashCode.Combine(EncryptionKey.Length, FileLength);
}

/// <summary>A key management service that wraps (encrypts) data keys with master keys it holds.</summary>
public interface IKeyManagementClient
{
    byte[] WrapKey(byte[] key, string wrappingKeyId);

    byte[] UnwrapKey(byte[] wrappedKey, string wrappingKeyId);
}

/// <summary>An in-process KMS for tests and local use: master keys live in memory; wrapping uses AES-GCM.</summary>
public sealed class InMemoryKms : IKeyManagementClient
{
    private readonly ConcurrentDictionary<string, byte[]> _masterKeys = new(StringComparer.Ordinal);

    public void AddMasterKey(string keyId, byte[]? key = null) => _masterKeys[keyId] = key ?? RandomNumberGenerator.GetBytes(32);

    private byte[] Master(string id) => _masterKeys.TryGetValue(id, out var k) ? k : throw new IcebergException($"Unknown master key {id}");

    public byte[] WrapKey(byte[] key, string wrappingKeyId) => AesGcmStream.Encrypt(key, Master(wrappingKeyId), "wrap"u8, Math.Max(1, key.Length));

    public byte[] UnwrapKey(byte[] wrappedKey, string wrappingKeyId) => AesGcmStream.Decrypt(wrappedKey, Master(wrappingKeyId), "wrap"u8);
}

/// <summary>
/// Table encryption (v3): when the table property <c>encryption.key-id</c> names a KMS master key, every new
/// data file, delete file, manifest, and manifest list is written as an AGS1 stream under its own data key.
/// File keys are stored as <c>key_metadata</c> in the (encrypted) parent metadata file; each manifest list's key
/// is wrapped by the master key and tracked in table metadata <c>encryption-keys</c>, referenced by the
/// snapshot's <c>key-id</c>.
/// </summary>
public sealed class TableEncryption
{
    public const string KeyIdProperty = "encryption.key-id";
    public const string DataKeyLengthProperty = "encryption.data-key-length";

    private readonly int _keyLength;

    private TableEncryption(string masterKeyId, IKeyManagementClient kms, int keyLength)
    {
        MasterKeyId = masterKeyId;
        Kms = kms;
        _keyLength = keyLength;
    }

    /// <summary>The process-wide KMS client used for encrypted tables.</summary>
    public static IKeyManagementClient? KeyManagementClient { get; set; }

    public string MasterKeyId { get; }
    public IKeyManagementClient Kms { get; }

    /// <summary>The table's encryption, or null if the table is not encrypted.</summary>
    public static TableEncryption? For(TableMetadata metadata)
    {
        if (!metadata.Properties.TryGetValue(KeyIdProperty, out var keyId))
        {
            return null;
        }

        ValidationException.Check(metadata.FormatVersion >= 3, "Table encryption requires format version 3");
        var kms = KeyManagementClient ?? throw new IcebergException("Table is encrypted but no KMS client is configured (TableEncryption.KeyManagementClient)");
        var length = metadata.Properties.TryGetValue(DataKeyLengthProperty, out var l) ? int.Parse(l, System.Globalization.CultureInfo.InvariantCulture) : 16;
        ValidationException.Check(length is 16 or 24 or 32, $"Invalid data key length {length}");
        return new TableEncryption(keyId, kms, length);
    }

    /// <summary>A fresh data key and AAD prefix for one file.</summary>
    public StandardKeyMetadata NewFileKey() => new(RandomNumberGenerator.GetBytes(_keyLength), RandomNumberGenerator.GetBytes(16));

    /// <summary>Encrypts a file's bytes under a fresh data key; returns the ciphertext and its key metadata.</summary>
    public (byte[] Ciphertext, StandardKeyMetadata Key) Encrypt(ReadOnlySpan<byte> plaintext)
    {
        var key = new StandardKeyMetadata(RandomNumberGenerator.GetBytes(_keyLength), RandomNumberGenerator.GetBytes(16));
        var ciphertext = AesGcmStream.Encrypt(plaintext, key.EncryptionKey, key.AadPrefix);
        return (ciphertext, key with { FileLength = ciphertext.Length });
    }

    /// <summary>Wraps a manifest list's key with the master key, as a table-metadata encryption key entry.</summary>
    public EncryptedKey Wrap(StandardKeyMetadata key) =>
        new(Guid.NewGuid().ToString(), Kms.WrapKey(key.Serialize(), MasterKeyId)) { EncryptedById = MasterKeyId };

    public static StandardKeyMetadata Unwrap(EncryptedKey key)
    {
        var kms = KeyManagementClient ?? throw new IcebergException("No KMS client is configured (TableEncryption.KeyManagementClient)");
        return StandardKeyMetadata.Parse(kms.UnwrapKey(key.EncryptedKeyMetadata, key.EncryptedById ?? throw new IcebergException($"Key {key.KeyId} has no encrypted-by-id")));
    }

    public static byte[] Decrypt(byte[] ciphertext, StandardKeyMetadata key) =>
        AesGcmStream.Decrypt(ciphertext, key.EncryptionKey, key.AadPrefix ?? [], key.FileLength);
}

/// <summary>Opens files that may be encrypted, given their key metadata.</summary>
public static class EncryptedFiles
{
    public static Stream OpenRead(IFileIO io, string location, byte[]? keyMetadata) => OpenRead(io, location, keyMetadata, out _);

    /// <summary>
    /// Opens a possibly encrypted file. AGS1-wrapped files are decrypted here; natively encrypted files (Parquet,
    /// ORC) are returned as-is with the key in <paramref name="nativeKey"/> for the format reader.
    /// </summary>
    public static Stream OpenRead(IFileIO io, string location, byte[]? keyMetadata, out Data.FileEncryptionKey? nativeKey)
    {
        nativeKey = null;
        if (keyMetadata is null || keyMetadata.Length == 0)
        {
            return io.OpenRead(location);
        }

        var key = StandardKeyMetadata.Parse(keyMetadata);
        var stream = io.OpenRead(location);
        Span<byte> magic = stackalloc byte[4];
        var isAgs = stream.Length >= 4 && stream.Read(magic) == 4 && magic.SequenceEqual(AesGcmStream.Magic);
        stream.Position = 0;
        if (!isAgs)
        {
            nativeKey = new Data.FileEncryptionKey(key.EncryptionKey, key.AadPrefix ?? []);
            return stream;
        }

        using (stream)
        {
            using var buffer = new MemoryStream();
            stream.CopyTo(buffer);
            return new MemoryStream(TableEncryption.Decrypt(buffer.ToArray(), key), writable: false);
        }
    }

    /// <summary>Writes <paramref name="plaintext"/>, encrypted when <paramref name="encryption"/> is set; returns (length, key metadata).</summary>
    public static (long Length, byte[]? KeyMetadata) Write(IFileIO io, string location, byte[] plaintext, TableEncryption? encryption)
    {
        using var output = io.Create(location);
        if (encryption is null)
        {
            output.Write(plaintext);
            return (plaintext.Length, null);
        }

        var (ciphertext, key) = encryption.Encrypt(plaintext);
        output.Write(ciphertext);
        return (ciphertext.Length, key.Serialize());
    }
}
