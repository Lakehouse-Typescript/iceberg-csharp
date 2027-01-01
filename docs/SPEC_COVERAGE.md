# Iceberg spec coverage (format v1, v2, v3)

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

This matrix tracks the [Iceberg table spec](https://iceberg.apache.org/spec/) for versions 1–3,
including the Puffin and AES-GCM stream specifications used by v3.
Views and UDFs have their own specifications. Draft v4 covers relative paths,
constraints, stats-only fields, the `file` type, and expression defaults.

Legend: ✅ implemented and tested

## Schemas and data types
| Feature | Ver | Status | Where |
|---|---|---|---|
| Primitive types, decimal, fixed, uuid, time, timestamp/tz | v1 | ✅ | `Types/`, `Values.cs` |
| Nested types (struct, list, map) | v1 | ✅ | `Types/`, `Data/Record.cs` |
| `timestamp_ns`, `timestamptz_ns` (transforms, hashing, bounds, JSON) | v3 | ✅ | `V3TypeTests` |
| `unknown` (always null, stats omitted, promotable to any type) | v3 | ✅ | `V3TypeTests` |
| `variant` binary encoding, JSON, bounds encoding | v3 | ✅ | `Variants/` (parquet-testing corpus) |
| `variant` shredding: read (all 137 Java cases) and write (`write.parquet.shred-variants`, Java's inference rules) | v3 | ✅ | `Iceberg.Parquet` |
| `geometry` / `geography` (WKB/WKT, CRS, edge algorithms, bbox bounds; geography bounds only when edge-free) | v3 | ✅ | `Geo/`, `Metrics` |
| Default values (`initial-default` fills old rows, `write-default` for writers, evolution rules) | v3 | ✅ | `V3TypeTests`, `UpdateSchema` |
| Schema evolution: add/delete/rename/reorder/promote, nested, union-by-name | v1 | ✅ | `Operations/UpdateSchema.cs` |
| v3 promotions (`unknown`→any, `date`→`timestamp[_ns]` with partition checks) | v3 | ✅ | `UpdateSchema` |
| Column projection by field id (missing → default/null, promotion) | v1 | ✅ | `Data/FileFormat.cs` contract |
| Identifier field ids (rules enforced) | v2 | ✅ | `UpdateSchema` |
| Reserved field ids / metadata columns (`_file`, `_pos`, `_deleted`, `_spec_id`, `_partition`, …) | v1 | ✅ | `Data/MetadataColumns.cs`, `TableReader` |
| Row lineage: `next-row-id`, snapshot `first-row-id`/`added-rows`, manifest/file `first_row_id` assignment and inheritance, `_row_id`/`_last_updated_sequence_number` on read, preserved by compaction, upgrade from v2 | v3 | ✅ | `WriteTests`, `CompactionTests` |

## Partitioning and sorting
| Feature | Ver | Status | Where |
|---|---|---|---|
| Transforms (identity, bucket, truncate, year/month/day/hour, void) | v1 | ✅ | `Transforms/` |
| Unknown transforms tolerated (ignored when filtering) | v3 | ✅ | `Projection` |
| Multi-argument transforms (`source-ids` on partition and sort fields) | v3 | ✅ | `PartitionSpec`, `SortOrder` |
| Partition evolution (v1 void replacement, v2 removal, field id reuse) | v1 | ✅ | `Operations/UpdatePartitionSpec.cs` |
| Sort orders + evolution | v1 | ✅ | `ReplaceSortOrder` |

## Manifests, snapshots, scan planning
| Feature | Ver | Status | Where |
|---|---|---|---|
| Manifest read/write (v1/v2/v3 schemas, key/value metadata) | v1 | ✅ | `Manifests/` |
| Manifest list read/write (sequence number + `first_row_id` assignment) | v1 | ✅ | `ManifestListWriter` |
| Field metrics: counts, NaN counts, bounds, truncation, metrics modes, -0.0 ordering | v1 | ✅ | `Data/Metrics.cs` |
| Geo and variant bounds (variant: per normalized JSON path, type-consistent); promoted-type bound decoding | v3 | ✅ | `Geo/`, `Data/VariantBounds.cs` |
| Sequence number / snapshot id / first row id inheritance | v2 | ✅ | `ManifestReader` |
| Snapshots: ids, summaries (all Appendix F metrics), operations append/replace/overwrite/delete | v1 | ✅ | `Operations/SnapshotProducer.cs` |
| Fast append and manifest merging | v1 | ✅ | `AppendFiles` |
| Scan planning (inclusive projection, manifest/partition/metrics pruning, delete matching) | v2 | ✅ | `TableScan` |
| Strict evaluation for whole-file deletes | v1 | ✅ | `Expressions/Strict.cs` |
| Branches and tags, retention settings, rollback, fast-forward, cherry-pick, WAP | v2 | ✅ | `ManageSnapshots`, `CherryPick` |
| Snapshot retention / expiration and reachable-file cleanup | v1 | ✅ | `ExpireSnapshots` |

## Table metadata and commits
| Feature | Ver | Status | Where |
|---|---|---|---|
| Metadata JSON read/write (v1/v2/v3 rules, v3 omits `current-snapshot-id`) | v1 | ✅ | `TableMetadataParser` |
| gzip metadata (`.gz.metadata.json`) | v1 | ✅ | `MetadataFiles` |
| All metadata updates (REST-style update actions) | v1 | ✅ | `Updates/TableMetadataBuilder.cs` |
| Metadata log / snapshot log maintenance, previous-versions-max, delete-after-commit | v1 | ✅ | builder, `MetadataFiles` |
| Format version upgrade (v1→v2→v3) | v2 | ✅ | `UpgradeFormatVersion` |
| Table statistics (Puffin theta sketches) | v1 | ✅ | `Iceberg.Puffin/TableStatisticsWriter` |
| Partition statistics files | v2 | ✅ | `Data/PartitionStatistics.cs` |
| Encryption keys, snapshot `key-id`, AGS1 streams for manifests/lists/Avro; native Parquet modular encryption and ORC column encryption for data and delete files | v3 | ✅ | `Encryption/`, format modules |
| Optimistic concurrency with validation and retry | v1 | ✅ | `Transaction` |
| File system tables (numbered metadata, atomic rename, best-effort hint) | v1 | ✅ | `FileSystemTableOperations` |
| Metastore tables (atomic pointer swap) | v1 | ✅ | `MetastoreTableOperations`, `InMemoryCatalog` |
| REST catalog table and namespace lifecycle, optimistic table commits | v1–3 | ✅ | `RestCatalog`, Apache REST fixture |
| S3 file I/O (seekable range reads, conditional and multipart writes, listing, deletion) | v1–3 | ✅ | `Iceberg.S3`, S3 emulator |

## Row-level deletes
| Feature | Ver | Status | Where |
|---|---|---|---|
| Position delete files: write (incl. row data), read, apply | v2 | ✅ | `PositionDeleteWriter`, `TableReader` |
| Equality delete files: nested and historical keys, null matching, apply by sequence number | v2–3 | ✅ | `EqualityDeleteWriter`, `EqualityDeleteReader`, Java interoperability |
| Deletion vectors (Puffin `deletion-vector-v1`, Roaring 64-bit) | v3 | ✅ | `Iceberg.Puffin` |
| One DV per data file; merge DVs and v2 position deletes on write; DVs supersede position deletes on read | v3 | ✅ | `DeletionVectorDeletes`, `RowDelta` |
| v3 forbids new position delete files; v2 forbids DVs | v3 | ✅ | `SnapshotProducer` |
| Delete file stats (full metrics) | v2 | ✅ | `MetricsConfig.ForDeletes` |

## File formats (Appendix A)
| Feature | Ver | Status | Where |
|---|---|---|---|
| Avro data files + type mapping | v1 | ✅ | `Avro/AvroFormat.cs` |
| Parquet data files + type mapping, field ids (parquet-testing corpus vs pyarrow, PyIceberg round trips) | v1 | ✅ | `Iceberg.Parquet` |
| ORC data files + type mapping, field ids (89-file multi-writer corpus, ORC Java cross-check) | v1 | ✅ | `Iceberg.Orc` |
| Name mapping for files that omit field IDs | v1 | ✅ | `Mapping/`, format readers |
| Puffin files, `apache-datasketches-theta-v1` blobs | v1 | ✅ | `Iceberg.Puffin` |

## Serialization appendices
| Feature | Ver | Status | Where |
|---|---|---|---|
| Appendix B: 32-bit hashing | v1 | ✅ | `Murmur3` |
| Appendix C: schema/spec/order/metadata/name-mapping JSON | v1 | ✅ | |
| Appendix D: binary single-value + bound serialization | v1 | ✅ | `Conversions`, `BoundingBox`, `Variant` |
| Appendix D: JSON single-value | v3 | ✅ | `SingleValueJson.cs` |
| Appendix F: path construction, object storage layout, snapshot ids, summaries | v1 | ✅ | `LocationProvider` |

## File format features (Appendix A formats)
| Format | Features | Verified against |
|---|---|---|
| Parquet | All physical/logical types, every encoding (incl. DELTA_*, BYTE_STREAM_SPLIT, ALP), data pages v1/v2, codecs UNCOMPRESSED/SNAPPY/GZIP/ZSTD/LZ4/LZ4_RAW/BROTLI/LZO, nested data, page indexes (write + page skipping), bloom filters (write + row-group skipping), modular encryption (GCM/CTR, encrypted & plaintext footers, key retrieval), external column chunks, >2 GiB files, variant shredding read/write, geometry/geography | apache/parquet-testing (every `data/` and `bad_data/` file), pyarrow both ways, arrow-go (ALP), parquet-mr files, liblzo2 |
| ORC | All types and encodings (RLE v1/v2, dictionary on read and write), codecs NONE/ZLIB/SNAPPY/ZSTD/LZ4/LZO/BROTLI, row indexes and bloom filters (write + row-group skipping), column encryption with nullify/redact/sha256 masks | 89 files from Java/C++/Go writers, pyarrow, ORC Java 2.3.1 (orc-tools, applied masks, encryption both ways) |
| Avro | Container files (null/deflate/snappy/zstandard), Iceberg type mapping, AGS1 encryption | PyIceberg-written manifests and manifest lists |
| Puffin | Footer (plain/LZ4/zstd), deletion vectors (Java-identical Roaring layout), theta sketches (QuickSelect and Alpha, compressed v4, sampling, confidence bounds), full LZ4 frame format | Java fixtures (iceberg-core, datasketches-java), pyroaring, python datasketches, liblz4 |
| LZO1X | Raw blocks (compress and decompress) shared by Parquet and ORC | liblzo2, both directions |

For interoperable files, use the bloom filter layout in the released Parquet specification.
The pre-release Murmur3 layout predates that specification. Values longer than the .NET
string maximum are returned as binary.

## Verification

- `dotnet test` exercises the core and file formats, plus full table lifecycles and commit failure recovery.
- Reading other implementations' output: PyIceberg tables (66 snapshot × filter cases: identical planned files and
  identical row counts), iceberg-go/Java metadata fixtures, apache/parquet-testing, 89 ORC files from Java/C++/Go
  writers, Java-written Puffin and deletion-vector files, the Parquet variant corpus and Java shredded-variant cases.
- Other implementations reading this library's output: PyIceberg loads C#-written v1/v2/v3 tables (schema evolution,
  deletes, v2 position delete files, v3 deletion vectors) and returns identical snapshots, planned files, and rows for
  Parquet and ORC data (`tools/interop/verify_csharp_tables.py`); ORC Java and pyarrow read the written files.
