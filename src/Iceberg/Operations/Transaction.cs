using System.Globalization;
using Iceberg.Catalog;
using Iceberg.Transforms;
using Iceberg.Updates;

namespace Iceberg.Operations;

/// <summary>An update staged in a transaction; re-applied to fresh metadata when a commit is retried.</summary>
public abstract class PendingUpdate
{
    private protected PendingUpdate(Transaction transaction)
    {
        Transaction = transaction;
    }

    public Transaction Transaction { get; }

    /// <summary>Applies the change to <paramref name="metadata"/>, validating it can still be applied.</summary>
    internal abstract TableMetadata ApplyTo(TableMetadata metadata);

    /// <summary>Called after the transaction commits, to clean up files written by failed attempts.</summary>
    internal virtual void Committed(TableMetadata committed) { }

    /// <summary>Called when the transaction gives up, to delete files written by this update.</summary>
    internal virtual void Aborted() { }

    /// <summary>Stages this update (and commits it immediately for single-operation transactions).</summary>
    public void Commit() => Transaction.Stage(this);

    /// <summary>A builder over <paramref name="metadata"/>; only the first update after the base records the metadata log entry.</summary>
    private protected TableMetadataBuilder Builder(TableMetadata metadata) =>
        TableMetadataBuilder.From(metadata, ReferenceEquals(metadata, Transaction.Base) ? Transaction.Table.Operations.CurrentMetadataLocation : null);
}

/// <summary>
/// A set of table changes committed atomically. Commits use optimistic concurrency: on conflict the
/// table is refreshed and every staged update is re-applied (re-validating it) before retrying, per
/// <c>commit.retry.*</c> table properties.
/// </summary>
public sealed class Transaction
{
    private readonly bool _autoCommit;
    private readonly List<PendingUpdate> _staged = [];
    private readonly List<MetadataUpdate>? _changes;
    private bool _committed;
    private bool _failed;

    internal Transaction(Table table, bool autoCommit)
    {
        Table = table;
        _autoCommit = autoCommit;
        Base = table.Operations.Current;
        Current = Base ?? throw new NoSuchTableException($"Table {table.Name} does not exist");
        _changes = table.Operations is IUpdateTableOperations ? [] : null;
    }

    public Table Table { get; }

    /// <summary>The metadata the transaction is based on.</summary>
    public TableMetadata? Base { get; private set; }

    /// <summary>The metadata with all staged updates applied.</summary>
    public TableMetadata Current { get; private set; }

    internal void Stage(PendingUpdate update)
    {
        ThrowIfFailed();
        if (_committed)
        {
            throw new InvalidOperationException("Transaction already committed");
        }

        Apply(update);
        _staged.Add(update);
        if (_autoCommit)
        {
            CommitTransaction();
        }
    }

    private void Apply(PendingUpdate update)
    {
        var next = update.ApplyTo(Current);
        if (!ReferenceEquals(Current, next))
        {
            _changes?.AddRange(next.Changes);
            Current = next;
        }
    }

    public void CommitTransaction()
    {
        ThrowIfFailed();
        if (_committed)
        {
            return;
        }

        try
        {
            CommitWithRetry();
        }
        catch (Exception ex)
        {
            _failed = true;
            if (ex is not CommitStateUnknownException)
            {
                foreach (var update in _staged)
                {
                    MetadataFiles.TryFileMaintenance(update.Aborted, $"clean up failed {update.GetType().Name} for {Table.Name}");
                }
            }

            throw;
        }

        _committed = true;
        foreach (var update in _staged)
        {
            MetadataFiles.TryFileMaintenance(() => update.Committed(Current), $"clean up committed {update.GetType().Name} for {Table.Name}");
        }
    }

    private void ThrowIfFailed()
    {
        if (_failed)
        {
            throw new InvalidOperationException("Cannot reuse a transaction after a failed or unconfirmed commit");
        }
    }

    private void CommitWithRetry()
    {
        var props = Current.Properties;
        int Prop(string key, int def) => props.TryGetValue(key, out var v) ? int.Parse(v, CultureInfo.InvariantCulture) : def;
        var retries = Prop("commit.retry.num-retries", 4);
        var minWait = Prop("commit.retry.min-wait-ms", 100);
        var maxWait = Prop("commit.retry.max-wait-ms", 60_000);
        var ops = Table.Operations;

        for (var attempt = 0; ; attempt++)
        {
            try
            {
                if (ops is IUpdateTableOperations updateOps)
                {
                    Current = updateOps.CommitUpdates(Base!, Current, _changes!);
                }
                else
                {
                    ops.Commit(Base, Current);
                }

                return;
            }
            catch (CommitFailedException) when (attempt < retries)
            {
                Thread.Sleep((int)Math.Min(maxWait, (long)minWait * (1 << Math.Min(attempt, 16))));
                var refreshed = ops.Refresh() ?? throw new NoSuchTableException($"Table {Table.Name} was dropped");
                if (Base?.TableUuid is { } expectedUuid && refreshed.TableUuid != expectedUuid)
                {
                    throw new CommitFailedException($"Table {Table.Name} was replaced while the transaction was open");
                }

                Base = refreshed;
                Current = refreshed;
                _changes?.Clear();
                foreach (var update in _staged)
                {
                    Apply(update);
                }
            }
        }
    }

    public UpdateSchema UpdateSchema() => new(this);
    public UpdatePartitionSpec UpdateSpec() => new(this);
    public ReplaceSortOrder ReplaceSortOrder() => new(this);
    public UpdateProperties UpdateProperties() => new(this);
    public UpdateLocation UpdateLocation() => new(this);
    public UpgradeFormatVersion UpgradeFormatVersion(int formatVersion) => new(this, formatVersion);
    public UpdateStatistics UpdateStatistics() => new(this);
    public UpdatePartitionStatistics UpdatePartitionStatistics() => new(this);
    public UpdateEncryptionKeys UpdateEncryptionKeys() => new(this);
    public AppendFiles NewAppend() => new(this, merge: true);
    public AppendFiles NewFastAppend() => new(this, merge: false);
    public OverwriteFiles NewOverwrite() => new(this);
    public DeleteFiles NewDelete() => new(this);
    public RowDelta NewRowDelta() => new(this);
    public RewriteFiles NewRewrite() => new(this);
    public ReplacePartitions NewReplacePartitions() => new(this);
    public CherryPick NewCherryPick() => new(this);
    public ManageSnapshots ManageSnapshots() => new(this);
    public ExpireSnapshots ExpireSnapshots() => new(this);
}

/// <summary>Sets and removes table properties.</summary>
public sealed class UpdateProperties : PendingUpdate
{
    private readonly Dictionary<string, string> _set = new(StringComparer.Ordinal);
    private readonly HashSet<string> _remove = new(StringComparer.Ordinal);

    internal UpdateProperties(Transaction t) : base(t) { }

    public UpdateProperties Set(string key, string value)
    {
        _remove.Remove(key);
        _set[key] = value;
        return this;
    }

    public UpdateProperties Remove(string key)
    {
        _set.Remove(key);
        _remove.Add(key);
        return this;
    }

    /// <summary>Sets the default file format for new data files (<c>write.format.default</c>).</summary>
    public UpdateProperties DefaultFormat(string format) => Set("write.format.default", format.ToLowerInvariant());

    internal override TableMetadata ApplyTo(TableMetadata metadata) =>
        Builder(metadata).SetProperties(_set).RemoveProperties(_remove).Build();
}

/// <summary>Changes the table's base location.</summary>
public sealed class UpdateLocation : PendingUpdate
{
    private string? _location;

    internal UpdateLocation(Transaction t) : base(t) { }

    public UpdateLocation SetLocation(string location)
    {
        _location = location.TrimEnd('/');
        return this;
    }

    internal override TableMetadata ApplyTo(TableMetadata metadata) =>
        Builder(metadata)
            .SetLocation(_location ?? throw new ValidationException("Location not set")).Build();
}

/// <summary>Upgrades the table format version (v1 → v2 → v3); downgrades are rejected.</summary>
public sealed class UpgradeFormatVersion : PendingUpdate
{
    private readonly int _version;

    internal UpgradeFormatVersion(Transaction t, int version) : base(t)
    {
        _version = version;
    }

    internal override TableMetadata ApplyTo(TableMetadata metadata) =>
        Builder(metadata).UpgradeFormatVersion(_version).Build();
}

/// <summary>Registers or removes table statistics files.</summary>
public sealed class UpdateStatistics : PendingUpdate
{
    private readonly List<MetadataUpdate> _updates = [];

    internal UpdateStatistics(Transaction t) : base(t) { }

    public UpdateStatistics SetStatistics(StatisticsFile file)
    {
        _updates.Add(new SetStatistics(file));
        return this;
    }

    public UpdateStatistics RemoveStatistics(long snapshotId)
    {
        _updates.Add(new RemoveStatistics(snapshotId));
        return this;
    }

    internal override TableMetadata ApplyTo(TableMetadata metadata)
    {
        var b = Builder(metadata);
        foreach (var u in _updates)
        {
            if (u is SetStatistics s)
            {
                ValidationException.Check(metadata.SnapshotById(s.Statistics.SnapshotId) is not null, $"Unknown snapshot {s.Statistics.SnapshotId}");
            }

            b.Apply(u);
        }

        return b.Build();
    }
}

/// <summary>Registers or removes partition statistics files.</summary>
public sealed class UpdatePartitionStatistics : PendingUpdate
{
    private readonly List<MetadataUpdate> _updates = [];

    internal UpdatePartitionStatistics(Transaction t) : base(t) { }

    public UpdatePartitionStatistics SetPartitionStatistics(PartitionStatisticsFile file)
    {
        _updates.Add(new SetPartitionStatistics(file));
        return this;
    }

    public UpdatePartitionStatistics RemovePartitionStatistics(long snapshotId)
    {
        _updates.Add(new RemovePartitionStatistics(snapshotId));
        return this;
    }

    internal override TableMetadata ApplyTo(TableMetadata metadata)
    {
        var b = Builder(metadata);
        foreach (var u in _updates)
        {
            b.Apply(u);
        }

        return b.Build();
    }
}

/// <summary>Adds or removes v3 table encryption keys.</summary>
public sealed class UpdateEncryptionKeys : PendingUpdate
{
    private readonly List<MetadataUpdate> _updates = [];

    internal UpdateEncryptionKeys(Transaction t) : base(t) { }

    public UpdateEncryptionKeys AddKey(EncryptedKey key)
    {
        _updates.Add(new AddEncryptionKey(key));
        return this;
    }

    public UpdateEncryptionKeys RemoveKey(string keyId)
    {
        _updates.Add(new RemoveEncryptionKey(keyId));
        return this;
    }

    internal override TableMetadata ApplyTo(TableMetadata metadata)
    {
        var b = Builder(metadata);
        foreach (var u in _updates)
        {
            b.Apply(u);
        }

        return b.Build();
    }
}

/// <summary>Replaces the table's default sort order.</summary>
public sealed class ReplaceSortOrder : PendingUpdate
{
    private readonly List<(string Column, Transform Transform, SortDirection Direction, NullOrder NullOrder)> _fields = [];
    private bool _caseSensitive = true;

    internal ReplaceSortOrder(Transaction t) : base(t) { }

    public ReplaceSortOrder CaseSensitive(bool value)
    {
        _caseSensitive = value;
        return this;
    }

    public ReplaceSortOrder Asc(string column, NullOrder nullOrder = NullOrder.NullsFirst, Transform? transform = null)
    {
        _fields.Add((column, transform ?? Transform.Identity, SortDirection.Asc, nullOrder));
        return this;
    }

    public ReplaceSortOrder Desc(string column, NullOrder nullOrder = NullOrder.NullsLast, Transform? transform = null)
    {
        _fields.Add((column, transform ?? Transform.Identity, SortDirection.Desc, nullOrder));
        return this;
    }

    public SortOrder Apply(TableMetadata metadata) => new(1, _fields.Select(f =>
    {
        var id = metadata.CurrentSchema.FindFieldId(f.Column, _caseSensitive) ?? throw new ValidationException($"Cannot find column {f.Column}");
        return new SortField(id, f.Transform, f.Direction, f.NullOrder);
    }));

    internal override TableMetadata ApplyTo(TableMetadata metadata)
    {
        var order = _fields.Count == 0 ? SortOrder.Unsorted : Apply(metadata);
        return Builder(metadata)
            .AddSortOrder(order).SetDefaultSortOrder(TableMetadataBuilder.LastAddedId).Build();
    }
}
