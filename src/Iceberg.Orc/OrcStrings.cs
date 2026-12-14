using System.Text;

namespace Iceberg.Orc;

/// <summary>
/// Iceberg string values: a <see cref="string"/>, or a <see cref="Utf8String"/> when the UTF-8 value is longer
/// than a .NET string can be.
/// </summary>
internal static class OrcStrings
{
    private static readonly AsyncLocal<int?> MaxLengthOverride = new();

    /// <summary>Byte length above which decoded values stay UTF-8 (overridable per async flow for tests).</summary>
    public static int MaxStringLength => MaxLengthOverride.Value ?? Utf8String.MaxDotNetStringLength;

    /// <summary>Lowers the string length limit for the current async flow (tests exercise the Utf8String paths with it).</summary>
    internal static IDisposable OverrideMaxStringLength(int length)
    {
        var previous = MaxLengthOverride.Value;
        MaxLengthOverride.Value = length;
        return new Restore(() => MaxLengthOverride.Value = previous);
    }

    public static object Decode(ReadOnlySpan<byte> utf8) =>
        utf8.Length <= MaxStringLength ? Encoding.UTF8.GetString(utf8) : new Utf8String(utf8.ToArray());

    public static object Decode(byte[] utf8) =>
        utf8.Length <= MaxStringLength ? Encoding.UTF8.GetString(utf8) : new Utf8String(utf8);

    /// <summary>UTF-8 bytes of a string value in either representation (no copy for <see cref="Utf8String"/>).</summary>
    public static byte[] Bytes(object value) => Utf8String.GetBytes(value);

    /// <summary>Code point order of two string values (UTF-8 byte order when either is a <see cref="Utf8String"/>).</summary>
    public static int Compare(object a, object b) => a is string x && b is string y
        ? Values.CompareStrings(x, y)
        : Bytes(a).AsSpan().SequenceCompareTo(Bytes(b));

    public static int ByteCount(object value) => value is Utf8String u ? u.ByteLength : Encoding.UTF8.GetByteCount((string)value);

    private sealed class Restore(Action restore) : IDisposable
    {
        public void Dispose() => restore();
    }
}
