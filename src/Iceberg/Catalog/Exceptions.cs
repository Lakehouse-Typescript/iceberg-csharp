namespace Iceberg.Catalog;

/// <summary>A commit lost an optimistic-concurrency race; it can be retried against refreshed metadata.</summary>
public class CommitFailedException : IcebergException
{
    public CommitFailedException() { }
    public CommitFailedException(string message) : base(message) { }
    public CommitFailedException(string message, Exception inner) : base(message, inner) { }
}

/// <summary>The catalog or filesystem may have published the commit before the operation failed.</summary>
public sealed class CommitStateUnknownException(string message, Exception inner) : IcebergException(message, inner);

/// <summary>The table does not exist.</summary>
public class NoSuchTableException : IcebergException
{
    public NoSuchTableException() { }
    public NoSuchTableException(string message) : base(message) { }
    public NoSuchTableException(string message, Exception inner) : base(message, inner) { }
}
