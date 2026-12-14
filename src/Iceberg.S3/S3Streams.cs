namespace Iceberg.IO;

internal sealed class S3ReadStream(S3FileIO io, S3Address address, long length, string? etag, int bufferSize) : Stream
{
    private byte[]? _cached;
    private long _cacheStart;
    private long _position;
    private bool _disposed;

    public override bool CanRead => !_disposed;
    public override bool CanSeek => !_disposed;
    public override bool CanWrite => false;

    public override long Length
    {
        get
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            return length;
        }
    }

    public override long Position
    {
        get
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            return _position;
        }
        set
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            ArgumentOutOfRangeException.ThrowIfNegative(value);
            _position = value;
        }
    }

    public override int Read(byte[] buffer, int offset, int count)
    {
        ValidateBufferArguments(buffer, offset, count);
        return Read(buffer.AsSpan(offset, count));
    }

    public override int Read(Span<byte> buffer)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        var count = (int)Math.Min(buffer.Length, Math.Max(0, length - _position));
        if (count == 0)
        {
            return 0;
        }

        if (_cached is not null && _position >= _cacheStart && _position - _cacheStart < _cached.Length)
        {
            var offset = (int)(_position - _cacheStart);
            count = Math.Min(count, _cached.Length - offset);
            _cached.AsSpan(offset, count).CopyTo(buffer);
        }
        else if (count >= bufferSize)
        {
            io.ReadRange(address, _position, buffer[..count], etag);
        }
        else
        {
            var start = _position / bufferSize * bufferSize;
            var bytes = new byte[(int)Math.Min(bufferSize, length - start)];
            io.ReadRange(address, start, bytes, etag);
            _cached = bytes;
            _cacheStart = start;
            var offset = (int)(_position - start);
            count = Math.Min(count, bytes.Length - offset);
            bytes.AsSpan(offset, count).CopyTo(buffer);
        }

        _position += count;
        return count;
    }

    public override long Seek(long offset, SeekOrigin origin)
    {
        var destination = origin switch
        {
            SeekOrigin.Begin => offset,
            SeekOrigin.Current => checked(Position + offset),
            SeekOrigin.End => checked(Length + offset),
            _ => throw new ArgumentOutOfRangeException(nameof(origin)),
        };
        if (destination < 0)
        {
            throw new IOException("Cannot seek before the start of the S3 object");
        }

        Position = destination;
        return destination;
    }

    public override void Flush() { }
    public override void SetLength(long value) => throw new NotSupportedException();
    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    protected override void Dispose(bool disposing)
    {
        _disposed = true;
        _cached = null;
        base.Dispose(disposing);
    }
}

internal sealed class S3WriteStream(Action<FileStream> upload) : Stream
{
    private readonly FileStream _file = OpenSpool();
    private bool _disposed;

    public override bool CanRead => _file.CanRead;
    public override bool CanSeek => _file.CanSeek;
    public override bool CanWrite => _file.CanWrite;
    public override long Length => _file.Length;
    public override long Position { get => _file.Position; set => _file.Position = value; }

    public override void Flush() => _file.Flush();
    public override long Seek(long offset, SeekOrigin origin) => _file.Seek(offset, origin);
    public override void SetLength(long value) => _file.SetLength(value);
    public override int Read(byte[] buffer, int offset, int count) => _file.Read(buffer, offset, count);
    public override int Read(Span<byte> buffer) => _file.Read(buffer);
    public override void Write(byte[] buffer, int offset, int count) => _file.Write(buffer, offset, count);
    public override void Write(ReadOnlySpan<byte> buffer) => _file.Write(buffer);

    protected override void Dispose(bool disposing)
    {
        if (disposing && !_disposed)
        {
            _disposed = true;
            using (_file)
            {
                _file.Flush();
                upload(_file);
            }
        }

        base.Dispose(disposing);
    }

    private static FileStream OpenSpool()
    {
        var path = Path.Combine(Path.GetTempPath(), "iceberg-s3-" + Guid.NewGuid().ToString("N"));
        var options = new FileStreamOptions
        {
            Mode = FileMode.CreateNew,
            Access = FileAccess.ReadWrite,
            Share = FileShare.None,
            Options = FileOptions.DeleteOnClose | FileOptions.SequentialScan,
        };
        if (!OperatingSystem.IsWindows())
        {
            options.UnixCreateMode = UnixFileMode.UserRead | UnixFileMode.UserWrite;
        }

        return new FileStream(path, options);
    }
}
