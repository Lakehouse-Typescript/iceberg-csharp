using Iceberg.Types;

namespace Iceberg.Data;

/// <summary>Reserved metadata columns (spec "Reserved Field IDs").</summary>
public static class MetadataColumns
{
    public static readonly NestedField File = NestedField.Required(int.MaxValue - 1, "_file", IcebergTypes.String, "Path of the file in which a row is stored");
    public static readonly NestedField RowPosition = NestedField.Required(int.MaxValue - 2, "_pos", IcebergTypes.Long, "Ordinal position of a row in the source data file");
    public static readonly NestedField IsDeleted = NestedField.Required(int.MaxValue - 3, "_deleted", IcebergTypes.Boolean, "Whether the row has been deleted");
    public static readonly NestedField SpecId = NestedField.Required(int.MaxValue - 4, "_spec_id", IcebergTypes.Int, "Spec ID used to track the file containing a row");
    public const int PartitionId = int.MaxValue - 5;
    public static readonly NestedField DeleteFilePath = NestedField.Required(int.MaxValue - 101, "file_path", IcebergTypes.String, "Path of a file in which a deleted row is stored");
    public static readonly NestedField DeleteFilePos = NestedField.Required(int.MaxValue - 102, "pos", IcebergTypes.Long, "Ordinal position of a deleted row in the data file");
    public const int DeleteFileRowId = int.MaxValue - 103;
    public const string DeleteFileRowName = "row";
    public static readonly NestedField ChangeType = NestedField.Required(int.MaxValue - 104, "_change_type", IcebergTypes.String, "Record type in changelog");
    public static readonly NestedField ChangeOrdinal = NestedField.Optional(int.MaxValue - 105, "_change_ordinal", IcebergTypes.Int, "Change ordinal in changelog");
    public static readonly NestedField CommitSnapshotId = NestedField.Optional(int.MaxValue - 106, "_commit_snapshot_id", IcebergTypes.Long, "Commit snapshot ID");
    public static readonly NestedField RowId = NestedField.Optional(int.MaxValue - 107, "_row_id", IcebergTypes.Long, "Implicit row ID that is automatically assigned");
    public static readonly NestedField LastUpdatedSequenceNumber = NestedField.Optional(int.MaxValue - 108, "_last_updated_sequence_number", IcebergTypes.Long, "Sequence number when the row was last updated");

    /// <summary>The <c>_partition</c> column for a table: the union of all specs' partition fields, sorted by id.</summary>
    public static NestedField Partition(TableMetadata metadata) =>
        NestedField.Optional(PartitionId, "_partition", UnifiedPartitionType(metadata), "Partition to which a row belongs");

    /// <summary>Struct of every partition field ever used by the table, ordered by field id (spec "Partition Statistics").</summary>
    public static StructType UnifiedPartitionType(TableMetadata metadata) =>
        new(metadata.PartitionSpecs
            .SelectMany(s => Manifests.ManifestSchemas.PartitionType(s, metadata.Schemas).Fields)
            .GroupBy(f => f.Id).Select(g => g.First())
            .OrderBy(f => f.Id));

    public static bool IsMetadataColumn(int fieldId) => fieldId > Updates.TableMetadataBuilder.MaxFieldId;

    /// <summary>Schema of position delete files; <paramref name="rowType"/> adds the optional deleted-row struct.</summary>
    public static Schema PositionDeleteSchema(StructType? rowType = null) => rowType is null
        ? new Schema(0, [DeleteFilePath, DeleteFilePos])
        : new Schema(0, [DeleteFilePath, DeleteFilePos, NestedField.Optional(DeleteFileRowId, DeleteFileRowName, rowType)]);
}
