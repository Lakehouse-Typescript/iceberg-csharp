using System.Diagnostics;
using System.Net;
using Amazon.Runtime;
using Amazon.S3;
using Amazon.S3.Model;

namespace Iceberg.IO;

/// <summary>Iceberg file storage for S3 and S3-compatible services.</summary>
/// <remarks>The caller owns the S3 client and provides its endpoint, credentials, and retry configuration.</remarks>
public sealed class S3FileIO(IAmazonS3 client) : IFileIO
{
    private const int ReadBufferSize = 512 * 1024;
    private const int DefaultPartSize = 8 * 1024 * 1024;
    private const int MaxParts = 10_000;

    public Stream OpenRead(string location)
    {
        var address = S3Address.Parse(location);
        var metadata = Head(address);
        return new S3ReadStream(this, address, metadata.ContentLength, metadata.ETag, ReadBufferSize);
    }

    public Stream Create(string location, bool overwrite = false)
    {
        var address = S3Address.Parse(location);
        return new S3WriteStream(file => Upload(address, file, overwrite));
    }

    public bool Exists(string location) => Exists(S3Address.Parse(location));

    private bool Exists(S3Address address)
    {
        try
        {
            Head(address);
            return true;
        }
        catch (FileNotFoundException)
        {
            return false;
        }
    }

    public long GetLength(string location) => Head(S3Address.Parse(location)).ContentLength;

    public void Delete(string location)
    {
        var address = S3Address.Parse(location);
        Execute(address, () => client.DeleteObjectAsync(address.Bucket, address.Key));
    }

    public bool RenameIfAbsent(string source, string target) =>
        throw new NotSupportedException("S3 does not provide atomic rename for filesystem table commits");

    public IEnumerable<string> List(string directoryLocation)
    {
        var directory = S3Address.Parse(directoryLocation, allowEmptyKey: true);
        var request = new ListObjectsV2Request
        {
            BucketName = directory.Bucket,
            Prefix = directory.Key.Length == 0 ? "" : directory.Key.TrimEnd('/') + "/",
            Delimiter = "/",
        };
        do
        {
            var response = Execute(directory, () => client.ListObjectsV2Async(request));
            foreach (var item in response.S3Objects ?? [])
            {
                if (item.Key != request.Prefix)
                {
                    yield return (directory with { Key = item.Key }).ToString();
                }
            }

            request.ContinuationToken = response.IsTruncated == true
                ? response.NextContinuationToken ?? throw new IOException($"S3 omitted a continuation token for {directory}")
                : null;
        }
        while (request.ContinuationToken is not null);
    }

    private GetObjectMetadataResponse Head(S3Address address) => Execute(address,
        () => client.GetObjectMetadataAsync(address.Bucket, address.Key));

    internal void ReadRange(S3Address address, long offset, Span<byte> output, string? etag)
    {
        var end = checked(offset + output.Length - 1);
        using var response = Execute(address, () => client.GetObjectAsync(new GetObjectRequest
        {
            BucketName = address.Bucket,
            Key = address.Key,
            ByteRange = new ByteRange(offset, end),
            EtagToMatch = etag,
        }));
        if (response.HttpStatusCode != HttpStatusCode.PartialContent)
        {
            throw new IOException($"S3 did not return a partial response for the range read of {address}");
        }

        response.ResponseStream.ReadExactly(output);
    }

    private void Upload(S3Address address, FileStream file, bool overwrite)
    {
        if (file.Length <= DefaultPartSize)
        {
            file.Position = 0;
            Execute(address, () => client.PutObjectAsync(new PutObjectRequest
            {
                BucketName = address.Bucket,
                Key = address.Key,
                InputStream = file,
                AutoCloseStream = false,
                IfNoneMatch = overwrite ? null : "*",
            }));
            return;
        }

        Execute(address, () => UploadMultipart(address, file, overwrite));
    }

    private async Task<CompleteMultipartUploadResponse> UploadMultipart(S3Address address, FileStream file, bool overwrite)
    {
        var upload = await client.InitiateMultipartUploadAsync(new InitiateMultipartUploadRequest
        {
            BucketName = address.Bucket,
            Key = address.Key,
        }).ConfigureAwait(false);
        var completed = false;
        try
        {
            var size = file.Length;
            var partSize = Math.Max(DefaultPartSize, (size - 1) / MaxParts + 1);
            var parts = new List<PartETag>();
            for (long offset = 0; offset < size; offset += partSize)
            {
                var length = Math.Min(size - offset, partSize);
                var partNumber = parts.Count + 1;
                file.Position = offset;
                var part = await client.UploadPartAsync(new UploadPartRequest
                {
                    BucketName = address.Bucket,
                    Key = address.Key,
                    UploadId = upload.UploadId,
                    PartNumber = partNumber,
                    PartSize = length,
                    InputStream = file,
                    IsLastPart = offset + length == size,
                }).ConfigureAwait(false);
                parts.Add(new PartETag(partNumber, part.ETag));
            }

            var response = await client.CompleteMultipartUploadAsync(new CompleteMultipartUploadRequest
            {
                BucketName = address.Bucket,
                Key = address.Key,
                UploadId = upload.UploadId,
                PartETags = parts,
                IfNoneMatch = overwrite ? null : "*",
            }).ConfigureAwait(false);
            completed = true;
            return response;
        }
        finally
        {
            if (!completed)
            {
                try
                {
                    await client.AbortMultipartUploadAsync(new AbortMultipartUploadRequest
                    {
                        BucketName = address.Bucket,
                        Key = address.Key,
                        UploadId = upload.UploadId,
                    }).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is AmazonServiceException or IOException or HttpRequestException or OperationCanceledException)
                {
                    Trace.TraceWarning("Could not abort the multipart upload for {0}: {1}", address, ex.Message);
                }
            }
        }
    }

    private static T Execute<T>(S3Address address, Func<Task<T>> request)
    {
        try
        {
            return request().GetAwaiter().GetResult();
        }
        catch (AmazonS3Exception ex) when (ex.StatusCode == HttpStatusCode.NotFound)
        {
            throw new FileNotFoundException($"S3 object or bucket not found: {address}", address.ToString(), ex);
        }
        catch (Exception ex) when (ex is AmazonServiceException or AmazonClientException or HttpRequestException or OperationCanceledException)
        {
            throw new IOException($"S3 request failed for {address}: {ex.Message}", ex);
        }
    }
}

internal readonly record struct S3Address(string Scheme, string Bucket, string Key)
{
    internal static S3Address Parse(string location, bool allowEmptyKey = false)
    {
        ArgumentNullException.ThrowIfNull(location);
        var schemeEnd = location.IndexOf("://", StringComparison.Ordinal);
        if (schemeEnd < 0 || location[..schemeEnd].ToLowerInvariant() is not ("s3" or "s3a" or "s3n"))
        {
            throw new ArgumentException("Expected an s3, s3a, or s3n URI", nameof(location));
        }

        var path = location[(schemeEnd + 3)..];
        var suffix = path.AsSpan().IndexOfAny('?', '#');
        if (suffix >= 0)
        {
            path = path[..suffix];
        }

        var start = path.IndexOf('/');
        var bucket = start < 0 ? path : path[..start];
        var key = start < 0 ? "" : path[(start + 1)..];
        if (bucket.Length == 0 || (!allowEmptyKey && key.Length == 0))
        {
            throw new ArgumentException("An S3 bucket and object key are required", nameof(location));
        }

        // Iceberg URIs preserve the raw key, including percent escapes in partition paths.
        return new S3Address(location[..schemeEnd], bucket, key);
    }

    public override string ToString() => $"{Scheme}://{Bucket}/{Key}";
}
