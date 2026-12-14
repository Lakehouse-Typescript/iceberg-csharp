using System.Text;

namespace Iceberg;

/// <summary>
/// A UTF-8 encoded Iceberg <c>string</c> value. String values are normally <see cref="string"/>; readers return a
/// <see cref="Utf8String"/> only for values longer than .NET's maximum string length (about 2^30 characters), which
/// a byte array can still hold. Comparison, hashing, transforms, metrics, filters and writers accept both forms.
/// </summary>
public sealed class Utf8String : IEquatable<Utf8String>, IComparable<Utf8String>
{
    /// <summary>The longest UTF-16 string .NET can allocate.</summary>
    public const int MaxDotNetStringLength = 0x3FFFFFDF;

    public Utf8String(byte[] utf8)
    {
        Bytes = utf8 ?? throw new ArgumentNullException(nameof(utf8));
    }

    public byte[] Bytes { get; }

    public int ByteLength => Bytes.Length;

    /// <summary>Returns a <see cref="string"/> when the value fits in one, otherwise a <see cref="Utf8String"/>.</summary>
    public static object FromUtf8(byte[] utf8) =>
        utf8.Length <= MaxDotNetStringLength ? Encoding.UTF8.GetString(utf8) : new Utf8String(utf8);

    /// <summary>UTF-8 bytes of a string value in either representation.</summary>
    public static byte[] GetBytes(object value) => value switch
    {
        string s => Encoding.UTF8.GetBytes(s),
        Utf8String u => u.Bytes,
        _ => throw new ArgumentException($"Not a string value: {value.GetType().Name}", nameof(value)),
    };

    /// <summary>The first <paramref name="codePoints"/> code points, decoded (never splits a UTF-8 sequence).</summary>
    public string Prefix(int codePoints)
    {
        var end = 0;
        for (var n = 0; n < codePoints && end < Bytes.Length; n++)
        {
            var b = Bytes[end];
            end += b < 0x80 ? 1 : b < 0xE0 ? 2 : b < 0xF0 ? 3 : 4;
        }

        return Encoding.UTF8.GetString(Bytes, 0, Math.Min(end, Bytes.Length));
    }

    public bool StartsWith(string prefix) => Bytes.AsSpan().StartsWith(Encoding.UTF8.GetBytes(prefix));

    /// <summary>UTF-8 byte order equals Unicode code point order.</summary>
    public int CompareTo(Utf8String? other) => other is null ? 1 : Bytes.AsSpan().SequenceCompareTo(other.Bytes);

    public bool Equals(Utf8String? other) => other is not null && Bytes.AsSpan().SequenceEqual(other.Bytes);

    public override bool Equals(object? obj) => obj is Utf8String u && Equals(u);

    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.AddBytes(Bytes.AsSpan(0, Math.Min(Bytes.Length, 4096)));
        hash.Add(Bytes.Length);
        return hash.ToHashCode();
    }

    /// <summary>A short preview (the full value cannot be a .NET string).</summary>
    public override string ToString() => $"{Prefix(64)}… ({Bytes.Length} UTF-8 bytes)";
}
