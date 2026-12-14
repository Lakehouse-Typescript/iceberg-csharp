using System.Text;
using Iceberg.Catalog;
using Iceberg.IO;
using Iceberg.Types;
using Iceberg.Updates;

namespace Iceberg.Tests;

public class CommitRecoveryTests
{
    private const string Location = "mem://warehouse/table";
    private const string Hint = Location + "/metadata/version-hint.text";

    [Fact]
    public void Failed_version_hint_updates_do_not_abort_published_snapshots()
    {
        var io = new FaultingFileIO();
        var table = Table.Create(Location, W.Schema, W.ByCategory, properties: CleanupProperties(), io: io);

        io.RejectCreate = Hint;
        W.Append(table, [1L, "a", W.Ts(1), 1.0]);
        W.Append(table, [2L, "b", W.Ts(1), 2.0]);

        Assert.Equal(Location + "/metadata/v2.metadata.json", table.MetadataLocation);
        Assert.False(io.Exists(Location + "/metadata/v0.metadata.json"));
        Assert.Equal([1L, 2L], W.Ids(Table.FromLocation(Location, io)));
    }

    [Theory]
    [InlineData("invalid")]
    [InlineData("999")]
    public void Invalid_or_missing_hint_targets_fall_back_to_committed_metadata(string hint)
    {
        var io = new FaultingFileIO();
        var table = Table.Create(Location, W.Schema, W.ByCategory, properties: CleanupProperties(), io: io);
        W.Append(table, [1L, "a", W.Ts(1), 1.0]);
        W.Append(table, [2L, "b", W.Ts(1), 2.0]);
        using (var stream = io.Create(Hint, overwrite: true))
        {
            stream.Write(Encoding.UTF8.GetBytes(hint));
        }

        Assert.Equal([1L, 2L], W.Ids(Table.FromLocation(Location, io)));
    }

    [Fact]
    public void Unreadable_version_hints_fall_back_to_committed_metadata()
    {
        var io = new FaultingFileIO();
        var table = Table.Create(Location, W.Schema, W.ByCategory, io: io);
        W.Append(table, [1L, "a", W.Ts(1), 1.0]);
        io.RejectRead = Hint;

        Assert.Equal([1L], W.Ids(Table.FromLocation(Location, io)));
    }

    [Fact]
    public void Stale_hints_do_not_hide_commits_after_a_gap_in_metadata_versions()
    {
        var io = new FaultingFileIO();
        var table = Table.Create(Location, W.Schema, W.ByCategory, properties: CleanupProperties(), io: io);
        io.RejectCreate = Hint;
        io.RejectDelete = table.MetadataLocation;
        W.Append(table, [1L, "a", W.Ts(1), 1.0]);
        W.Append(table, [2L, "b", W.Ts(1), 2.0]);
        W.Append(table, [3L, "c", W.Ts(1), 3.0]);

        Assert.True(io.Exists(Location + "/metadata/v0.metadata.json"));
        Assert.False(io.Exists(Location + "/metadata/v1.metadata.json"));
        Assert.Equal([1L, 2L, 3L], W.Ids(Table.FromLocation(Location, io)));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Failed_metadata_deletion_does_not_abort_published_snapshots(bool metastore)
    {
        var io = new FaultingFileIO();
        var catalog = new InMemoryCatalog("test", io, "mem://warehouse");
        var id = TableIdentifier.Of("db", "table");
        catalog.CreateNamespace(["db"]);
        var table = metastore
            ? catalog.CreateTable(id, W.Schema, W.ByCategory, properties: CleanupProperties())
            : Table.Create(Location, W.Schema, W.ByCategory, properties: CleanupProperties(), io: io);
        var originalMetadata = table.MetadataLocation;
        W.Append(table, [1L, "a", W.Ts(1), 1.0]);
        io.RejectDelete = originalMetadata;

        W.Append(table, [2L, "b", W.Ts(1), 2.0]);

        Assert.True(io.Exists(originalMetadata));
        var reopened = metastore ? catalog.LoadTable(id) : Table.FromLocation(Location, io);
        Assert.Equal(reopened.MetadataLocation, table.MetadataLocation);
        Assert.Equal([1L, 2L], W.Ids(reopened));
    }

    [Fact]
    public async Task Concurrent_writers_with_different_compression_changes_retry_at_the_next_version()
    {
        var io = new FaultingFileIO();
        var first = Table.Create(Location, W.Schema, io: io);
        var second = Table.FromLocation(Location, io);
        using var renameBarrier = new Barrier(2);
        var renameCount = 0;
        io.BeforeRename = () =>
        {
            if (Interlocked.Increment(ref renameCount) <= 2)
            {
                Assert.True(renameBarrier.SignalAndWait(TimeSpan.FromSeconds(10)));
            }
        };

        await Task.WhenAll(
            Task.Run(() => first.UpdateProperties().Set("writer.first", "true").Commit()),
            Task.Run(() => second.UpdateProperties().Set("writer.second", "true").Set(MetadataFiles.CompressionProperty, "gzip").Commit()));

        var reopened = Table.FromLocation(Location, io);
        Assert.Equal("true", reopened.Properties["writer.first"]);
        Assert.Equal("true", reopened.Properties["writer.second"]);
        Assert.Equal(3, io.List(Location + "/metadata").Count(path => path.EndsWith(".metadata.json", StringComparison.Ordinal)));
        W.Append(reopened, [1L, "a", W.Ts(1), 1.0]);
        Assert.EndsWith("/v3.gz.metadata.json", reopened.MetadataLocation, StringComparison.Ordinal);
        Assert.Equal([1L], W.Ids(Table.FromLocation(Location, io)));
    }

    [Fact]
    public async Task Concurrent_creates_with_different_compression_settings_publish_one_table()
    {
        var io = new FaultingFileIO();
        using var renameBarrier = new Barrier(2);
        io.BeforeRename = () => Assert.True(renameBarrier.SignalAndWait(TimeSpan.FromSeconds(10)));

        Task<Exception?> Create(string codec) => Task.Run<Exception?>(() => Xunit.Record.Exception(() =>
        {
            Table.Create(Location, W.Schema, properties: new Dictionary<string, string>
            {
                [MetadataFiles.CompressionProperty] = codec,
            }, io: io);
        }));

        var results = await Task.WhenAll(Create("none"), Create("gzip"));

        Assert.Single(results, result => result is null);
        Assert.IsType<CommitFailedException>(Assert.Single(results, result => result is not null));
        Assert.Equal(Location + "/metadata/v0.metadata.json", Table.FromLocation(Location, io).MetadataLocation);
    }

    [Fact]
    public void Older_gzip_files_can_be_loaded_and_committed_on()
    {
        var io = new FaultingFileIO();
        var metadata = TableMetadataBuilder.NewTable(W.Schema, W.ByCategory, null, Location,
            new Dictionary<string, string> { [MetadataFiles.CompressionProperty] = "gzip" });
        var temporary = Location + "/metadata/staged.gz.metadata.json";
        var oldPath = Location + "/metadata/v0.metadata.json.gz";
        MetadataFiles.Write(io, metadata, temporary);
        Assert.True(io.RenameIfAbsent(temporary, oldPath));

        var table = Table.FromLocation(Location, io);
        Assert.Equal(oldPath, table.MetadataLocation);
        W.Append(table, [1L, "a", W.Ts(1), 1.0]);
        Assert.EndsWith("/v1.gz.metadata.json", table.MetadataLocation, StringComparison.Ordinal);
        Assert.Equal([1L], W.Ids(Table.FromLocation(Location, io)));
    }

    [Fact]
    public void Duplicate_current_metadata_versions_are_reported()
    {
        var io = new FaultingFileIO();
        var table = Table.Create(Location, W.Schema, io: io);
        MetadataFiles.Write(io, table.Metadata, Location + "/metadata/v0.gz.metadata.json");

        var error = Assert.Throws<ValidationException>(() => Table.FromLocation(Location, io));

        Assert.Contains("Multiple metadata files exist for version 0", error.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void Lost_publication_replies_leave_the_published_snapshot_readable(bool metastore)
    {
        var io = new FaultingFileIO();
        var ops = new LostReplyMetastore(io);
        Table table;
        if (metastore)
        {
            ops.Commit(null, TableMetadataBuilder.NewTable(W.Schema, W.ByCategory, null, Location));
            table = new Table("table", ops);
            ops.LoseReply = true;
        }
        else
        {
            table = Table.Create(Location, W.Schema, W.ByCategory, io: io);
            io.AfterRename = ThrowLostReply;
        }

        var transaction = table.NewTransaction();
        var append = transaction.NewAppend().AppendFile(Assert.Single(W.Write(table, [1L, "a", W.Ts(1), 1.0])));
        append.Commit();

        var error = Assert.Throws<CommitStateUnknownException>(transaction.CommitTransaction);
        Assert.IsType<IOException>(error.InnerException);
        Assert.Throws<InvalidOperationException>(transaction.CommitTransaction);
        Assert.Equal(append.SnapshotId, table.Refresh().CurrentSnapshot!.SnapshotId);
        Assert.Equal([1L], W.Ids(table));
    }

    [Fact]
    public void Failed_revalidation_removes_staged_manifests_and_manifest_lists()
    {
        var (catalog, table) = W.NewTable(2, props: new() { ["commit.retry.min-wait-ms"] = "0" });
        var io = (InMemoryFileIO)table.IO;
        var other = catalog.LoadTable(TableIdentifier.Of("db", "t"));
        var dataFile = Assert.Single(W.Write(table, [1L, "a", W.Ts(1), 1.0]));
        var transaction = table.NewTransaction();
        var append = transaction.NewAppend().AppendFile(dataFile);
        append.Commit();
        transaction.UpdateSchema().AddColumn("first", IcebergTypes.Int).Commit();
        var stagedManifests = table.Manifests(transaction.Current.CurrentSnapshot!).Select(file => file.ManifestPath).ToArray();
        var stagedLists = $"snap-{append.SnapshotId}-";
        other.UpdateSchema().AddColumn("second", IcebergTypes.Int).Commit();

        Assert.Throws<ValidationException>(transaction.CommitTransaction);

        Assert.All(stagedManifests, path => Assert.False(io.Exists(path)));
        Assert.DoesNotContain(io.Locations, path => path.Contains(stagedLists, StringComparison.Ordinal));
        Assert.True(io.Exists(dataFile.FilePath));
        Assert.Throws<InvalidOperationException>(transaction.CommitTransaction);
        Assert.Empty(W.Ids(table.Refresh()));
    }

    private static void ThrowLostReply() => throw new IOException("Injected lost publication reply");

    private static Dictionary<string, string> CleanupProperties() => new()
    {
        ["write.metadata.previous-versions-max"] = "1",
        ["write.metadata.delete-after-commit.enabled"] = "true",
    };

    private sealed class FaultingFileIO : IFileIO
    {
        private readonly InMemoryFileIO _inner = new();

        public string? RejectCreate { get; set; }
        public string? RejectRead { get; set; }
        public string? RejectDelete { get; set; }
        public Action? BeforeRename { get; set; }
        public Action? AfterRename { get; set; }

        public Stream OpenRead(string location) => location == RejectRead
            ? throw new IOException("Injected read failure")
            : _inner.OpenRead(location);

        public Stream Create(string location, bool overwrite = false) => location == RejectCreate
            ? throw new IOException("Injected write failure")
            : _inner.Create(location, overwrite);

        public bool Exists(string location) => _inner.Exists(location);

        public long GetLength(string location) => _inner.GetLength(location);

        public void Delete(string location)
        {
            if (location == RejectDelete)
            {
                throw new IOException("Injected delete failure");
            }

            _inner.Delete(location);
        }

        public bool RenameIfAbsent(string source, string target)
        {
            BeforeRename?.Invoke();
            var renamed = _inner.RenameIfAbsent(source, target);
            if (renamed)
            {
                AfterRename?.Invoke();
            }

            return renamed;
        }

        public IEnumerable<string> List(string directoryLocation) => _inner.List(directoryLocation);
    }

    private sealed class LostReplyMetastore(IFileIO io) : MetastoreTableOperations(io)
    {
        private string? _pointer;
        public bool LoseReply { get; set; }

        protected override string? LoadPointer() => _pointer;

        protected override bool SwapPointer(string? expected, string newLocation)
        {
            if (expected != _pointer)
            {
                return false;
            }

            _pointer = newLocation;
            if (LoseReply)
            {
                ThrowLostReply();
            }

            return true;
        }
    }
}
