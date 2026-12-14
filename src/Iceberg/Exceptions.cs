using System.ComponentModel;
using System.Runtime.CompilerServices;

namespace Iceberg;

/// <summary>Base class for errors raised by the Iceberg library.</summary>
public class IcebergException : Exception
{
    public IcebergException() { }
    public IcebergException(string message) : base(message) { }
    public IcebergException(string message, Exception inner) : base(message, inner) { }
}

/// <summary>Raised when table metadata, schemas, or manifests violate the Iceberg spec.</summary>
public class ValidationException : IcebergException
{
    public ValidationException() { }
    public ValidationException(string message) : base(message) { }
    public ValidationException(string message, Exception inner) : base(message, inner) { }

    public static void Check(bool condition, string message)
    {
        if (!condition)
        {
            throw new ValidationException(message);
        }
    }

    /// <summary>
    /// Checks a condition whose failure message is an interpolated string. The message is only formatted when
    /// the check fails, so passing checks cost nothing on hot paths.
    /// </summary>
    public static void Check(bool condition, [InterpolatedStringHandlerArgument(nameof(condition))] ref CheckMessageHandler message)
    {
        if (!condition)
        {
            throw new ValidationException(message.ToStringAndClear());
        }
    }
}

/// <summary>Builds the message of a failed <see cref="ValidationException.Check(bool, ref CheckMessageHandler)"/>.</summary>
[InterpolatedStringHandler]
[EditorBrowsable(EditorBrowsableState.Never)]
public ref struct CheckMessageHandler
{
    private DefaultInterpolatedStringHandler _message;

    public CheckMessageHandler(int literalLength, int formattedCount, bool condition, out bool shouldAppend)
    {
        shouldAppend = !condition;
        _message = shouldAppend ? new DefaultInterpolatedStringHandler(literalLength, formattedCount) : default;
    }

    public void AppendLiteral(string value) => _message.AppendLiteral(value);

    public void AppendFormatted<T>(T value) => _message.AppendFormatted(value);

    public void AppendFormatted<T>(T value, string? format) => _message.AppendFormatted(value, format);

    public void AppendFormatted<T>(T value, int alignment) => _message.AppendFormatted(value, alignment);

    public void AppendFormatted<T>(T value, int alignment, string? format) => _message.AppendFormatted(value, alignment, format);

    public void AppendFormatted(string? value) => _message.AppendFormatted(value);

    public void AppendFormatted(ReadOnlySpan<char> value) => _message.AppendFormatted(value);

    internal string ToStringAndClear() => _message.ToStringAndClear();
}
