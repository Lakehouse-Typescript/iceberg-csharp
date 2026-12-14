using System.Security.Cryptography;
using Iceberg.Data;

namespace Iceberg.Parquet;

/// <summary>The Parquet modular encryption algorithms.</summary>
public enum ParquetCipher
{
    /// <summary>AES-GCM for every module.</summary>
    AesGcmV1,

    /// <summary>AES-GCM for metadata and page headers, AES-CTR (no authentication) for page data.</summary>
    AesGcmCtrV1,
}

/// <summary>A column encryption key and the key metadata stored with it (e.g. a key id).</summary>
public sealed record ParquetColumnKey(byte[] Key, byte[]? KeyMetadata = null);

/// <summary>
/// How to encrypt a Parquet file (Parquet modular encryption). Iceberg tables use
/// <see cref="Uniform(FileEncryptionKey)"/>: every column and the footer encrypted with one key, AES_GCM_V1,
/// encrypted footer, and the AAD prefix supplied by the reader rather than stored in the file.
/// </summary>
public sealed class ParquetEncryptionProperties
{
    public required byte[] FooterKey { get; init; }

    /// <summary>Stored in the file so readers can retrieve the footer key (e.g. a key id or wrapped key).</summary>
    public byte[]? FooterKeyMetadata { get; init; }

    public byte[]? AadPrefix { get; init; }

    /// <summary>Store <see cref="AadPrefix"/> in the file; when false, readers must supply it.</summary>
    public bool StoreAadPrefix { get; init; }

    public ParquetCipher Cipher { get; init; } = ParquetCipher.AesGcmV1;

    /// <summary>Leave the footer readable (signed with the footer key) so legacy readers see the schema.</summary>
    public bool PlaintextFooter { get; init; }

    /// <summary>
    /// Columns (dotted Parquet paths, e.g. <c>a.b</c> or <c>l.list.element</c>) encrypted with their own keys.
    /// When null, every column is encrypted with the footer key; otherwise unlisted columns stay plaintext.
    /// </summary>
    public IReadOnlyDictionary<string, ParquetColumnKey>? ColumnKeys { get; init; }

    /// <summary>Source of nonces and file-unique AAD bytes (tests make it deterministic).</summary>
    internal Func<int, byte[]> RandomBytes { get; init; } = RandomNumberGenerator.GetBytes;

    public static ParquetEncryptionProperties Uniform(FileEncryptionKey key) => new()
    {
        FooterKey = key.Key,
        AadPrefix = key.AadPrefix is { Length: > 0 } p ? p : null,
    };
}

/// <summary>
/// Returns the key for a footer (<paramref name="columnPath"/> null) or column, given the key metadata stored
/// in the file; null when unknown.
/// </summary>
public delegate byte[]? ParquetKeyRetriever(byte[]? keyMetadata, string? columnPath);

/// <summary>Keys for reading encrypted Parquet files.</summary>
public sealed class ParquetDecryptionProperties
{
    /// <summary>The footer key; when null, <see cref="KeyRetriever"/> is asked with the footer key metadata.</summary>
    public byte[]? FooterKey { get; init; }

    /// <summary>The AAD prefix, required for files that do not store it (and checked against a stored one).</summary>
    public byte[]? AadPrefix { get; init; }

    /// <summary>Explicit column keys by dotted Parquet path.</summary>
    public IReadOnlyDictionary<string, byte[]>? ColumnKeys { get; init; }

    /// <summary>Resolves keys from key metadata (footer and columns) when they are not given explicitly.</summary>
    public ParquetKeyRetriever? KeyRetriever { get; init; }

    /// <summary>Verify the signature of plaintext footers when the footer key is available.</summary>
    public bool VerifyPlaintextFooter { get; init; } = true;

    public static ParquetDecryptionProperties FromKey(FileEncryptionKey key) => new()
    {
        FooterKey = key.Key,
        AadPrefix = key.AadPrefix is { Length: > 0 } p ? p : null,
    };
}
