using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Nodes;

namespace Iceberg.Parquet.Tests;

/// <summary>
/// Key resolution for the encryption tests: the parquet-testing key ids, the XOR test KMS of
/// tools/parquet/gen_feature_fixtures.py (PKMT1 key material, single or double wrapping, as written by
/// pyarrow's CryptoFactory), and parquet-mr's InMemoryKMS (AES-GCM wrapping, external key material).
/// </summary>
internal static class TestKms
{
    public static readonly Dictionary<string, string> MasterKeys = new()
    {
        ["footer_key"] = "0123456789012345",
        ["col_key_1"] = "1234567890123450",
        ["col_key_2"] = "1234567890123451",
        // parquet-testing key ids.
        ["kf"] = "0123456789012345",
        ["kc1"] = "1234567890123450",
        ["kc2"] = "1234567890123451",
    };

    public static byte[] Key(string id) => Encoding.ASCII.GetBytes(MasterKeys[id]);

    /// <summary>Key ids stored verbatim as key metadata (parquet-testing files).</summary>
    public static readonly ParquetKeyRetriever KeyIds = (metadata, _) =>
        metadata is null ? null : MasterKeys.TryGetValue(Encoding.UTF8.GetString(metadata), out var k) ? Encoding.ASCII.GetBytes(k) : null;

    /// <summary>The 256-bit keys of parquet-testing's aes256 files.</summary>
    public static readonly ParquetKeyRetriever Aes256KeyIds = (metadata, _) =>
    {
        var id = metadata is null ? null : Encoding.UTF8.GetString(metadata);
        var key = id switch
        {
            "kf" => "01234567890123456789012345678901",
            "kc1" => "12345678901234567890123456789012",
            "kc2" => "12345678901234567890123456789013",
            "kc3" => "12345678901234567890123456789014",
            "kc4" => "12345678901234567890123456789015",
            "kc5" => "12345678901234567890123456789016",
            "kc6" => "12345678901234567890123456789017",
            "kc7" => "12345678901234567890123456789018",
            "kc8" => "12345678901234567890123456789019",
            _ => null,
        };
        return key is null ? null : Encoding.ASCII.GetBytes(key);
    };

    private static byte[] Xor(byte[] data, string masterId)
    {
        var master = Key(masterId);
        return data.Select((b, i) => (byte)(b ^ master[i % master.Length])).ToArray();
    }

    public static string Wrap(byte[] key, string masterId) => Convert.ToBase64String(Xor(key, masterId));

    private static byte[] UnwrapLocally(string wrapped, byte[] key, byte[] aad)
    {
        var raw = Convert.FromBase64String(wrapped);
        var plain = new byte[raw.Length - 28];
        using var gcm = new AesGcm(key, 16);
        gcm.Decrypt(raw.AsSpan(0, 12), raw.AsSpan(12, plain.Length), raw.AsSpan(12 + plain.Length), plain, aad);
        return plain;
    }

    /// <summary>Unwraps PKMT1 key material written with the XOR KMS.</summary>
    public static byte[] UnwrapXorMaterial(JsonNode material)
    {
        var masterId = material["masterKeyID"]!.GetValue<string>();
        if (material["doubleWrapping"]?.GetValue<bool>() == true)
        {
            var kek = Xor(Convert.FromBase64String(material["wrappedKEK"]!.GetValue<string>()), masterId);
            var kekId = Convert.FromBase64String(material["keyEncryptionKeyID"]!.GetValue<string>());
            return UnwrapLocally(material["wrappedDEK"]!.GetValue<string>(), kek, kekId);
        }

        return Xor(Convert.FromBase64String(material["wrappedDEK"]!.GetValue<string>()), masterId);
    }

    /// <summary>Resolves pyarrow CryptoFactory key metadata (internal key material) with the XOR KMS.</summary>
    public static readonly ParquetKeyRetriever XorKms = (metadata, _) =>
        metadata is null ? null : UnwrapXorMaterial(JsonNode.Parse(metadata)!);

    /// <summary>parquet-mr external key material with InMemoryKMS double wrapping (AES-GCM, AAD = master key id).</summary>
    public static ParquetKeyRetriever ExternalMaterial(string materialFile)
    {
        var material = JsonNode.Parse(File.ReadAllText(materialFile))!.AsObject();
        return (metadata, _) =>
        {
            var reference = JsonNode.Parse(metadata!)!["keyReference"]!.GetValue<string>();
            var km = JsonNode.Parse(material[reference]!.GetValue<string>())!;
            var masterId = km["masterKeyID"]!.GetValue<string>();
            var kek = UnwrapLocally(km["wrappedKEK"]!.GetValue<string>(), Key(masterId), Encoding.UTF8.GetBytes(masterId));
            return UnwrapLocally(km["wrappedDEK"]!.GetValue<string>(), kek, Convert.FromBase64String(km["keyEncryptionKeyID"]!.GetValue<string>()));
        };
    }

    /// <summary>PKMT1 internal key material that pyarrow's CryptoFactory can unwrap with the XOR KMS.</summary>
    public static byte[] KeyMaterial(byte[] dataKey, string masterId, bool footer)
    {
        var json = new JsonObject
        {
            ["keyMaterialType"] = "PKMT1",
            ["internalStorage"] = true,
            ["isFooterKey"] = footer,
        };
        if (footer)
        {
            json["kmsInstanceID"] = "DEFAULT";
            json["kmsInstanceURL"] = "DEFAULT";
        }

        json["masterKeyID"] = masterId;
        json["wrappedDEK"] = Wrap(dataKey, masterId);
        json["doubleWrapping"] = false;
        return Encoding.UTF8.GetBytes(json.ToJsonString());
    }

    /// <summary>A deterministic nonce source, so written test files are reproducible.</summary>
    public static Func<int, byte[]> SeededRandom(int seed)
    {
        var rng = new Random(seed);
        return n =>
        {
            var b = new byte[n];
            rng.NextBytes(b);
            return b;
        };
    }
}
