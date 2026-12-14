using Amazon.S3;
using Iceberg.IO;

namespace Iceberg.Integration.Tests;

public class S3FileIOIntegrationTests
{
    [Fact]
    public void Multipart_objects_support_length_ranges_and_listings()
    {
        using var storage = S3TestStorage.FromEnvironment();
        if (storage is null)
        {
            return;
        }

        var prefix = storage.NewPrefix();
        var location = prefix + "/p=a%2Fb+one";
        var nestedLocation = prefix + "/nested/object";
        var data = new byte[9 * 1024 * 1024 + 19];
        new Random(1729).NextBytes(data);
        var io = storage.IO;
        try
        {
            using (var write = io.Create(location))
            {
                write.Write(data);
            }

            using (io.Create(nestedLocation)) { }
            Assert.True(io.Exists(location));
            Assert.Equal(data.Length, io.GetLength(location));
            Assert.Equal([location], io.List(prefix));
            using var read = io.OpenRead(location);
            Assert.True(read.CanSeek);
            Assert.Equal(data.Length, read.Length);
            AssertRange(read, data, (8 * 1024 * 1024) - 7, 211);
            AssertRange(read, data, 431, 13);
            AssertRange(read, data, 512 * 1024 - 3, 19);
            AssertRange(read, data, 1_234_567, 700_001);
            read.Seek(-3, SeekOrigin.End);
            var last = new byte[3];
            read.ReadExactly(last);
            Assert.Equal(data[^3..], last);
            Assert.Equal(-1, read.ReadByte());
        }
        finally
        {
            io.Delete(location);
            io.Delete(nestedLocation);
        }

        Assert.False(io.Exists(location));
        Assert.Throws<FileNotFoundException>(() => io.OpenRead(location));
    }

    [Theory]
    [InlineData(16)]
    [InlineData(9 * 1024 * 1024)]
    public void Conditional_uploads_keep_the_existing_object(int duplicateSize)
    {
        using var storage = S3TestStorage.FromEnvironment();
        if (storage is null)
        {
            return;
        }

        var io = storage.IO;
        var location = storage.NewPrefix() + "/unique";
        try
        {
            using (var first = io.Create(location))
            {
                first.WriteByte(3);
            }

            using var duplicate = io.Create(location);
            duplicate.SetLength(duplicateSize);
            Assert.Throws<IOException>(duplicate.Dispose);

            using var read = io.OpenRead(location);
            Assert.Equal(3, read.ReadByte());
            Assert.Equal(-1, read.ReadByte());
        }
        finally
        {
            io.Delete(location);
        }
    }

    [Fact]
    public void An_open_reader_checks_the_object_etag()
    {
        using var storage = S3TestStorage.FromEnvironment();
        if (storage is null)
        {
            return;
        }

        var io = storage.IO;
        var location = storage.NewPrefix() + "/overwritten";
        try
        {
            using (var first = io.Create(location))
            {
                first.WriteByte(17);
            }

            using var read = io.OpenRead(location);
            using (var second = io.Create(location, overwrite: true))
            {
                second.WriteByte(23);
            }

            Assert.Throws<IOException>(() => read.ReadByte());
        }
        finally
        {
            io.Delete(location);
        }
    }

    private static void AssertRange(Stream reader, byte[] data, int offset, int length)
    {
        reader.Position = offset;
        var actual = new byte[length];
        reader.ReadExactly(actual);
        Assert.True(data.AsSpan(offset, length).SequenceEqual(actual));
    }
}

internal sealed class S3TestStorage(AmazonS3Client client, string bucket) : IDisposable
{
    public S3FileIO IO { get; } = new(client);
    public string Root { get; } = "s3://" + bucket + "/";

    public static S3TestStorage? FromEnvironment()
    {
        var endpoint = Environment.GetEnvironmentVariable("ICEBERG_S3_TEST_ENDPOINT");
        var bucket = Environment.GetEnvironmentVariable("ICEBERG_S3_TEST_BUCKET");
        if (string.IsNullOrEmpty(endpoint) || string.IsNullOrEmpty(bucket))
        {
            return null;
        }

        var client = new AmazonS3Client("iceberg-test-key", "iceberg-test-secret", new AmazonS3Config
        {
            ServiceURL = endpoint,
            ForcePathStyle = true,
            AuthenticationRegion = "us-east-1",
        });
        return new S3TestStorage(client, bucket);
    }

    public string NewPrefix() => Root + "dotnet-" + Guid.NewGuid().ToString("N");

    public void Dispose() => client.Dispose();
}
