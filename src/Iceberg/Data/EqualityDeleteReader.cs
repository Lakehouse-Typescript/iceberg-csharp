using Iceberg.Encryption;
using Iceberg.IO;
using Iceberg.Manifests;
using Iceberg.Mapping;
using Iceberg.Operations;
using Iceberg.Types;

namespace Iceberg.Data;

internal sealed class EqualityDeleteReader
{
    private sealed record KeyFile(DataFile File, IReadOnlyList<int> Ids, List<NestedField[]> Paths);
    private sealed record DeleteSet(Func<Record, object?>[] Accessors, HashSet<Key> Keys);

    private readonly List<DeleteSet> _sets = [];

    internal EqualityDeleteReader(IFileIO io, TableMetadata metadata, Schema schema, IEnumerable<DataFile> files,
        NameMapping? mapping, Func<Schema> readDataFileSchema, List<NestedField> dataProjection, CancellationToken cancellationToken)
    {
        var candidates = metadata.Schemas.OrderByDescending(s => s.SchemaId).Prepend(schema).ToArray();
        var layouts = new List<KeyFile>();
        var paths = new Dictionary<int, NestedField[]?>();
        var types = new Dictionary<int, IcebergType>();
        Schema? dataFileSchema = null;

        foreach (var file in files)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var ids = file.EqualityIds;
            if (ids is null || ids.Count == 0 || ids.Distinct().Count() != ids.Count)
            {
                throw new ValidationException($"Invalid equality_ids in delete file {file.FilePath}");
            }

            foreach (var id in ids)
            {
                if (paths.ContainsKey(id))
                {
                    continue;
                }

                var source = candidates.FirstOrDefault(s => s.FindField(id) is not null);
                var path = source is null ? null : DeleteProjection.FindPath(source, id);
                paths.Add(id, path);
                if (path is not null)
                {
                    types.Add(id, path[^1].Type);
                }
            }

            // Old C# files put nested leaves at the root. Inspect IDs to distinguish those from nested leaves.
            var physical = ids.Any(id => paths[id] is null or { Length: > 1 }) ? Inspect(io, file, mapping) : null;
            var filePaths = new List<NestedField[]>();
            foreach (var id in ids)
            {
                var path = physical is null ? paths[id] : DeleteProjection.FindPath(physical, id);
                if (path is null)
                {
                    throw new ValidationException($"Equality field {id} is missing from delete file {file.FilePath}");
                }

                if (paths[id] is null)
                {
                    if (!types.TryGetValue(id, out var type) || UpdateSchema.IsPromotionAllowed(type, path[^1].Type, metadata.FormatVersion))
                    {
                        types[id] = path[^1].Type;
                    }
                    else
                    {
                        ValidationException.Check(UpdateSchema.IsPromotionAllowed(path[^1].Type, type, metadata.FormatVersion),
                            $"Incompatible file types for equality field {id}");
                    }
                }

                filePaths.Add(path);
            }

            layouts.Add(new KeyFile(file, ids, filePaths));
        }

        foreach (var (id, storedPath) in paths)
        {
            var path = storedPath;
            if (path is null)
            {
                dataFileSchema ??= readDataFileSchema();
                path = DeleteProjection.FindPath(dataFileSchema, id);
                if (path is null)
                {
                    continue;
                }

                if (UpdateSchema.IsPromotionAllowed(types[id], path[^1].Type, metadata.FormatVersion))
                {
                    types[id] = path[^1].Type;
                }
                else
                {
                    ValidationException.Check(UpdateSchema.IsPromotionAllowed(path[^1].Type, types[id], metadata.FormatVersion),
                        $"Incompatible data and delete file types for equality field {id}");
                }
            }

            DeleteProjection.Include(dataProjection, path, types[id]);
        }

        var dataAccessors = PartitionKeys.Accessors(new StructType(dataProjection));
        foreach (var layout in layouts)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var fields = new List<NestedField>();
            for (var i = 0; i < layout.Ids.Count; i++)
            {
                var id = layout.Ids[i];
                DeleteProjection.Include(fields, layout.Paths[i], types[id]);
            }

            var keySchema = new Schema(0, fields);
            var keyAccessors = PartitionKeys.Accessors(keySchema.AsStruct);
            var deleteAccessors = layout.Ids.Select(id => keyAccessors[id]).ToArray();
            var keys = new HashSet<Key>();
            var file = layout.File;
            using var stream = EncryptedFiles.OpenRead(io, file.FilePath, file.KeyMetadata, out var nativeKey);
            foreach (var (_, row) in FileFormats.Get(file.FileFormat).Read(stream, keySchema, Options(io, file, mapping, nativeKey)))
            {
                cancellationToken.ThrowIfCancellationRequested();
                keys.Add(Key.From(row, deleteAccessors));
            }

            _sets.Add(new DeleteSet(layout.Ids.Select(id => dataAccessors.GetValueOrDefault(id) ?? MissingValue).ToArray(), keys));
        }
    }

    private static object? MissingValue(Record _) => null;

    internal bool Matches(Record row)
    {
        foreach (var set in _sets)
        {
            if (set.Keys.Contains(Key.From(row, set.Accessors)))
            {
                return true;
            }
        }

        return false;
    }

    private static Schema? Inspect(IFileIO io, DataFile file, NameMapping? mapping)
    {
        using var stream = EncryptedFiles.OpenRead(io, file.FilePath, file.KeyMetadata, out var nativeKey);
        return FileFormats.Get(file.FileFormat).ReadFileSchema(stream, Options(io, file, mapping, nativeKey));
    }

    private static ReadOptions Options(IFileIO io, DataFile file, NameMapping? mapping, FileEncryptionKey? key)
    {
        var directory = file.FilePath[..(file.FilePath.LastIndexOf('/') + 1)];
        return new ReadOptions
        {
            NameMapping = mapping,
            Encryption = key,
            OpenRelatedFile = path => io.OpenRead(path.Contains("://", StringComparison.Ordinal) || path.StartsWith('/') ? path : directory + path),
        };
    }

    private sealed class Key(object?[] values) : IEquatable<Key>
    {
        private readonly object?[] _values = values;

        internal static Key From(Record row, Func<Record, object?>[] accessors)
        {
            var values = new object?[accessors.Length];
            for (var i = 0; i < values.Length; i++)
            {
                values[i] = accessors[i](row);
            }

            return new Key(values);
        }

        public bool Equals(Key? other)
        {
            if (other is null || _values.Length != other._values.Length)
            {
                return false;
            }

            for (var i = 0; i < _values.Length; i++)
            {
                if (!DataValues.DeepEquals(_values[i], other._values[i]))
                {
                    return false;
                }
            }

            return true;
        }

        public override bool Equals(object? obj) => Equals(obj as Key);

        public override int GetHashCode()
        {
            var hash = new HashCode();
            foreach (var value in _values)
            {
                hash.Add(DataValues.DeepHash(value));
            }

            return hash.ToHashCode();
        }
    }
}
