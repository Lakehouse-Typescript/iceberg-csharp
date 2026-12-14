namespace Iceberg.Parquet;

/// <summary>Raised for malformed or unsupported Parquet files.</summary>
public sealed class ParquetException : IcebergException
{
    public ParquetException(string message) : base(message) { }
    public ParquetException(string message, Exception inner) : base(message, inner) { }
}
