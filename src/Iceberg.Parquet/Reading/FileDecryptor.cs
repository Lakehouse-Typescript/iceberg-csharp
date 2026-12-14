using Iceberg.Parquet.Format;

namespace Iceberg.Parquet.Reading;

/// <summary>Resolves the AAD and keys of an encrypted file being read.</summary>
internal sealed class FileDecryptor
{
    private readonly ParquetDecryptionProperties? _props;
    private readonly byte[]? _footerKeyMetadata;
    private readonly string? _aadError;
    private readonly Dictionary<string, byte[]?> _columnKeys = new(StringComparer.Ordinal);
    private byte[]? _footerKey;
    private bool _footerKeyResolved;

    public FileDecryptor(EncryptionAlgorithm algorithm, ParquetDecryptionProperties? props, byte[]? footerKeyMetadata)
    {
        _props = props;
        _footerKeyMetadata = footerKeyMetadata;
        var supplied = props?.AadPrefix;
        byte[] prefix;
        if (algorithm.AadPrefix is { } stored)
        {
            if (supplied is not null && !supplied.AsSpan().SequenceEqual(stored))
            {
                throw new ParquetException("The supplied AAD prefix does not match the AAD prefix stored in the file");
            }

            prefix = stored;
        }
        else if (supplied is not null)
        {
            prefix = supplied;
        }
        else
        {
            if (algorithm.SupplyAadPrefix)
            {
                _aadError = "The file was encrypted with an AAD prefix that is not stored in it; supply the AAD prefix to read it";
            }

            prefix = [];
        }

        Crypto = new FileCrypto(algorithm.IsCtr, [.. prefix, .. algorithm.AadFileUnique ?? []]);
    }

    public FileCrypto Crypto { get; }

    public void CheckAad()
    {
        if (_aadError is not null)
        {
            throw new ParquetException(_aadError);
        }
    }

    public byte[]? FooterKey
    {
        get
        {
            if (!_footerKeyResolved)
            {
                _footerKey = _props?.FooterKey ?? _props?.KeyRetriever?.Invoke(_footerKeyMetadata, null);
                if (_footerKey is not null)
                {
                    ModuleCipher.CheckKey(_footerKey);
                }

                _footerKeyResolved = true;
            }

            return _footerKey;
        }
    }

    /// <summary>The key of an encrypted column, or null when it cannot be resolved.</summary>
    public byte[]? ColumnKey(ColumnCryptoMetaData crypto, string path)
    {
        if (crypto.WithFooterKey)
        {
            return FooterKey;
        }

        if (!_columnKeys.TryGetValue(path, out var key))
        {
            key = (_props?.ColumnKeys is { } keys && keys.TryGetValue(path, out var explicitKey) ? explicitKey : null)
                ?? _props?.KeyRetriever?.Invoke(crypto.KeyMetadata, path);
            if (key is not null)
            {
                ModuleCipher.CheckKey(key);
            }

            _columnKeys[path] = key;
        }

        return key;
    }
}
