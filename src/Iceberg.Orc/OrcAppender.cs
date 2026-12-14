using System.Globalization;
using System.Text;
using Iceberg.Data;
using Iceberg.Orc.Proto;
using Iceberg.Types;

namespace Iceberg.Orc;

/// <summary>
/// Writes Iceberg rows to an ORC file: Iceberg type attributes on every column, PRESENT streams for nulls,
/// RLE v2 integers, DIRECT_V2 or DICTIONARY_V2 strings, UTC timestamps, row indexes with per-row-group
/// statistics, optional bloom filters, stripe and file statistics, the schema JSON in <c>iceberg.schema</c>,
/// and optional ORC column encryption of every column under the file key.
/// </summary>
internal sealed class OrcAppender : IFileAppender
{
    public const string CompressionProperty = "write.orc.compression-codec";
    public const string StripeSizeProperty = "write.orc.stripe-size-bytes";
    public const string BlockSizeProperty = "write.orc.compression-block-size";
    public const string RowIndexStrideProperty = "write.orc.row-index-stride";
    public const string BloomFilterColumnsProperty = "write.orc.bloom.filter.columns";
    public const string BloomFilterFppProperty = "write.orc.bloom.filter.fpp";
    public const string DictionaryThresholdProperty = "write.orc.dictionary-key-size-threshold";
    public const string OrcDictionaryThresholdProperty = "orc.dictionary.key.threshold";
    public const string OrcRowIndexStrideProperty = "orc.row.index.stride";

    /// <summary>
    /// The mask readers without the key see, in ORC's mask syntax: <c>nullify</c> (default, as in ORC Java),
    /// <c>sha256</c>, or <c>redact</c> with optional parameters, e.g. <c>redact,`Xx9`,`2000 1 1`,`0:1`</c>.
    /// </summary>
    public const string EncryptionMaskProperty = "write.orc.encryption.mask";
    public const long DefaultStripeSize = 64L * 1024 * 1024;
    public const int DefaultRowIndexStride = 10_000;

    /// <summary>Name and version of the master key recorded for natively encrypted files.</summary>
    public const string EncryptionKeyName = "iceberg-file-key";

    /// <summary>Writer id recorded in the footer; ids 0–5 belong to the Java, C++, Presto, Go, Trino, and cuDF writers.</summary>
    private const uint WriterId = 7;

    /// <summary>ORC_14: all known writer fixes are present.</summary>
    private const uint WriterVersion = 9;

    private static readonly byte[] Magic = "ORC"u8.ToArray();

    private readonly Stream _output;
    private readonly Schema _schema;
    private readonly MetricsCollector _metrics;
    private readonly WriterConfig _config;
    private readonly long _stripeSize;
    private readonly List<OrcTypeProto> _types = [];
    private readonly Dictionary<int, int> _fieldIdOfColumn = [];
    private readonly SizeTracker _buffered = new();
    private readonly ColumnSpec _rootSpec;
    private readonly ColumnWriter _root;
    private readonly List<ColumnWriter> _writers = [];
    private readonly List<(int Position, ColumnWriter Writer)> _masked = [];
    private readonly List<VariantWriterState> _variants = [];
    private readonly byte[]? _masterKey;
    private readonly MaskDescription _mask = new("nullify", []);
    private readonly ValueMask _valueMask = new NullifyMask();
    private readonly List<ColumnSpec> _maskedSpecs = [];
    private readonly List<StripeInformation> _stripes = [];
    private readonly List<IReadOnlyList<ColumnStatistics>> _stripeStatistics = [];
    private readonly ColumnStatistics[] _fileStatistics;
    private readonly Dictionary<int, long> _columnSizes = [];
    private long _written;
    private long _stripeRows;
    private long _groupRows;
    private long _totalRows;
    private bool _closed;
    private Metrics? _result;

    /// <param name="masked">Accept a mask's raw output (tests write masked values to plain files with it).</param>
    public OrcAppender(Stream output, Schema schema, WriteOptions options, bool masked = false)
    {
        _output = output;
        _schema = schema;
        _metrics = new MetricsCollector(schema, options.Metrics);
        var props = options.Properties;
        _stripeSize = props.TryGetValue(StripeSizeProperty, out var stripe) ? long.Parse(stripe, CultureInfo.InvariantCulture) : DefaultStripeSize;
        var blockSize = props.TryGetValue(BlockSizeProperty, out var block) ? int.Parse(block, CultureInfo.InvariantCulture) : OrcCompression.DefaultBlockSize;
        var stride = props.TryGetValue(RowIndexStrideProperty, out var s1) || props.TryGetValue(OrcRowIndexStrideProperty, out s1)
            ? int.Parse(s1, CultureInfo.InvariantCulture)
            : DefaultRowIndexStride;
        var fpp = props.TryGetValue(BloomFilterFppProperty, out var f) ? double.Parse(f, CultureInfo.InvariantCulture) : OrcBloomFilter.DefaultFpp;
        var threshold = props.TryGetValue(DictionaryThresholdProperty, out var t) || props.TryGetValue(OrcDictionaryThresholdProperty, out t)
            ? double.Parse(t, CultureInfo.InvariantCulture)
            : 0.8;
        if (_stripeSize <= 0 || blockSize is <= 0 or >= (1 << 23) || stride < 0 || fpp is <= 0 or >= 1)
        {
            throw new ValidationException($"Invalid ORC writer settings: stripe size {_stripeSize}, compression block size {blockSize}, row index stride {stride}, bloom filter fpp {fpp}");
        }

        _rootSpec = BuildTypes(schema);
        _config = new WriterConfig
        {
            Codec = props.TryGetValue(CompressionProperty, out var codec) ? OrcCompression.ParseProperty(codec) : OrcCompressionKind.Zlib,
            BlockSize = blockSize,
            RowIndexStride = stride,
            BloomFilterFpp = fpp,
            BloomFilterColumns = BloomColumns(props, schema),
            DictionaryKeySizeThreshold = threshold,
        };

        _root = CreateWriter(_rootSpec, masked: false);
        if (masked)
        {
            _writers.ForEach(w => w.Masked = true);
        }

        _fileStatistics = new ColumnStatistics[_types.Count];
        if (options.Encryption is { } encryption)
        {
            // Every top-level column becomes an encryption variant under the file key; the unencrypted streams
            // hold its "nullify" mask (all nulls), as ORC Java does by default.
            _masterKey = encryption.Key;
            OrcCrypto.AlgorithmForKey(_masterKey);
            if (props.TryGetValue(EncryptionMaskProperty, out var mask))
            {
                _mask = MaskDescription.Parse(mask.Trim());
                _valueMask = ValueMask.Create(_mask);
            }

            foreach (var (position, spec) in _rootSpec.Children)
            {
                var (encrypted, local) = OrcCrypto.NewLocalKey(_masterKey);
                _variants.Add(new VariantWriterState(spec.Id, spec.LastId, encrypted, local));
                _masked.Add((position, CreateWriter(spec, masked: true)));
                _maskedSpecs.Add(spec);
            }
        }

        _output.Write(Magic);
        _written = Magic.Length;
        BeginRowGroup();
    }

    public long Length => _written + (_closed ? 0 : _buffered.Bytes);

    public IReadOnlyList<long>? SplitOffsets => _stripes.Select(s => (long)s.Offset).ToList();

    public Metrics Metrics => _result ?? throw new InvalidOperationException("Metrics are available after Close()");

    /// <summary>The ORC type tree written to the footer (for tests and diagnostics).</summary>
    internal IReadOnlyList<OrcTypeProto> Types => _types;

    public void Add(Record row)
    {
        if (_closed)
        {
            throw new InvalidOperationException("Cannot add rows to a closed ORC appender");
        }

        if (row.Count != _schema.Columns.Count)
        {
            throw new ValidationException($"Row has {row.Count} values but the schema has {_schema.Columns.Count} columns");
        }

        _root.Write(row);
        for (var i = 0; i < _masked.Count; i++)
        {
            var (position, masked) = _masked[i];
            masked.Write(_valueMask.Apply(_maskedSpecs[i].Type!, row[position]));
        }

        _metrics.Add(row);
        _stripeRows++;
        _totalRows++;
        _groupRows++;
        if (_buffered.Bytes >= _stripeSize)
        {
            FlushStripe();
        }
        else if (_config.RowIndexStride > 0 && _groupRows == _config.RowIndexStride)
        {
            EndRowGroup();
            BeginRowGroup();
        }
    }

    private IEnumerable<ColumnWriter> AllWriters() => _writers.Concat(_masked.SelectMany(m => Flatten(m.Writer)));

    private static IEnumerable<ColumnWriter> Flatten(ColumnWriter writer) => new[] { writer }.Concat(writer.Children.SelectMany(Flatten));

    private void BeginRowGroup()
    {
        foreach (var w in AllWriters())
        {
            w.BeginRowGroup();
        }

        _groupRows = 0;
    }

    private void EndRowGroup()
    {
        foreach (var w in AllWriters())
        {
            w.EndRowGroup();
        }
    }

    public void Close()
    {
        if (_closed)
        {
            return;
        }

        FlushStripe();
        _closed = true;

        // Encrypted per-column stripe statistics sit between the stripes and the metadata section.
        var contentLength = _written;
        foreach (var variant in _variants)
        {
            for (var column = variant.Root; column <= variant.Last; column++)
            {
                var plain = OrcCompression.Compress(_config.Codec, _config.BlockSize, StatisticsList.ToBytes(variant.StripeStatistics[column]));
                var iv = OrcCrypto.StreamIv(column, (int)OrcStreamKind.StripeStatistics, _stripes.Count + 1);
                var bytes = OrcCrypto.Ctr(variant.LocalKey, iv, plain);
                Write(bytes);
                variant.StatisticsStreams.Add(new StreamInfo { Column = column, Kind = OrcStreamKind.StripeStatistics, Length = (ulong)bytes.Length });
            }
        }

        var stripeStatisticsLength = _written - contentLength;
        var metadata = OrcCompression.Compress(_config.Codec, _config.BlockSize, OrcMetadataSection.ToBytes(_stripeStatistics));
        Write(metadata);

        var footer = new Footer
        {
            HeaderLength = (ulong)Magic.Length,
            ContentLength = (ulong)contentLength,
            NumberOfRows = (ulong)_totalRows,
            RowIndexStride = (uint)_config.RowIndexStride,
            Writer = WriterId,
            Calendar = 2, // PROLEPTIC_GREGORIAN
            SoftwareVersion = "iceberg-csharp",
        };
        footer.Stripes.AddRange(_stripes);
        footer.Types.AddRange(_types);
        footer.Metadata.Add(new(OrcAttributes.SchemaMetadataKey, Encoding.UTF8.GetBytes(_schema.ToJson())));
        foreach (var (column, writer) in UnencryptedWriters())
        {
            var stats = writer.FileStatistics();
            if (column == 0)
            {
                stats.NumberOfValues = (ulong)_totalRows;
            }

            footer.Statistics.Add(stats);
        }

        if (_masterKey is not null)
        {
            footer.Encryption = EncryptionFooter();
        }

        var footerBytes = OrcCompression.Compress(_config.Codec, _config.BlockSize, footer.ToBytes());
        Write(footerBytes);

        var postScript = new PostScript
        {
            FooterLength = (ulong)footerBytes.Length,
            Compression = _config.Codec,
            CompressionBlockSize = (ulong)_config.BlockSize,
            MetadataLength = (ulong)metadata.Length,
            WriterVersion = WriterVersion,
            StripeStatisticsLength = _masterKey is null ? null : (ulong)stripeStatisticsLength,
            Magic = "ORC",
        };
        postScript.Version.AddRange([0, 12]);
        var ps = postScript.ToBytes();
        Write(ps);
        Write([(byte)ps.Length]);
        _output.Flush();

        var sizes = _columnSizes.Where(kv => kv.Value > 0).ToDictionary(kv => kv.Key, kv => kv.Value);
        _result = _metrics.Build(sizes);
    }

    public void Dispose() => Close();

    private void Write(ReadOnlySpan<byte> bytes)
    {
        _output.Write(bytes);
        _written += bytes.Length;
    }

    /// <summary>The writer of every column as seen without keys: the masked copy for encrypted columns.</summary>
    private IEnumerable<(int Column, ColumnWriter Writer)> UnencryptedWriters()
    {
        var masked = _masked.SelectMany(m => Flatten(m.Writer)).ToDictionary(w => w.ColumnId);
        return _writers.Select(w => (w.ColumnId, masked.GetValueOrDefault(w.ColumnId) ?? w));
    }

    private FileEncryption EncryptionFooter()
    {
        var algorithm = OrcCrypto.AlgorithmForKey(_masterKey!);
        var encryption = new FileEncryption { KeyProvider = OrcKeyProviderKind.Hadoop };
        encryption.Keys.Add(new EncryptionKeyProto { KeyName = EncryptionKeyName, KeyVersion = 0, Algorithm = algorithm });
        var mask = new DataMaskProto { Name = _mask.Name };
        mask.Parameters.AddRange(_mask.Parameters);
        mask.Columns.AddRange(_variants.Select(v => v.Root));
        encryption.Masks.Add(mask);
        foreach (var variant in _variants)
        {
            var proto = new EncryptionVariantProto { Root = variant.Root, Key = 0, EncryptedKey = variant.EncryptedKey };
            proto.StripeStatistics.AddRange(variant.StatisticsStreams);
            var stats = Enumerable.Range(variant.Root, variant.Last - variant.Root + 1).Select(c => _writers[c].FileStatistics());
            var plain = OrcCompression.Compress(_config.Codec, _config.BlockSize, StatisticsList.ToBytes(stats));
            var iv = OrcCrypto.StreamIv(variant.Root, (int)OrcStreamKind.FileStatistics, _stripes.Count + 1);
            proto.FileStatistics = OrcCrypto.Ctr(variant.LocalKey, iv, plain);
            encryption.Variants.Add(proto);
        }

        return encryption;
    }

    private void FlushStripe()
    {
        if (_stripeRows == 0)
        {
            return;
        }

        if (_groupRows > 0)
        {
            EndRowGroup();
        }

        var stripeId = _stripes.Count + 1;
        var unencrypted = new StripeSection(_config, null, stripeId);
        var sections = _variants.Select(v => new StripeSection(_config, v.LocalKey, stripeId)).ToList();
        var maskedIds = _masked.SelectMany(m => Flatten(m.Writer)).ToDictionary(w => w.ColumnId);

        // Real data: unencrypted unless it belongs to a variant.
        var flushed = new Dictionary<ColumnWriter, (ColumnStripe Stripe, StripeSection Section)>();
        foreach (var writer in _writers)
        {
            var variant = _variants.FindIndex(v => writer.ColumnId >= v.Root && writer.ColumnId <= v.Last);
            var section = variant < 0 ? unencrypted : sections[variant];
            flushed[writer] = (writer.Flush(), section);
        }

        foreach (var writer in maskedIds.Values)
        {
            flushed[writer] = (writer.Flush(), unencrypted);
        }

        foreach (var (writer, (columnStripe, section)) in flushed.OrderBy(kv => kv.Key.ColumnId))
        {
            var bytes = section.Add(columnStripe);
            if (_fieldIdOfColumn.TryGetValue(writer.ColumnId, out var fieldId))
            {
                _columnSizes[fieldId] = _columnSizes.GetValueOrDefault(fieldId) + bytes;
            }
        }

        // Statistics: unencrypted view for the metadata section, real data for the variants.
        var stripeStats = new ColumnStatistics[_types.Count];
        foreach (var (column, writer) in UnencryptedWriters())
        {
            stripeStats[column] = writer.StripeStatistics(unencrypted.DataBytes(column));
            if (column == 0)
            {
                stripeStats[column].NumberOfValues = (ulong)_stripeRows;
            }
        }

        for (var v = 0; v < _variants.Count; v++)
        {
            for (var column = _variants[v].Root; column <= _variants[v].Last; column++)
            {
                _variants[v].StripeStatistics[column].Add(_writers[column].StripeStatistics(sections[v].DataBytes(column)));
            }
        }

        foreach (var (writer, (_, section)) in flushed)
        {
            writer.CompleteStripe(section.DataBytes(writer.ColumnId));
        }

        _stripeStatistics.Add(stripeStats);

        // Layout: unencrypted index, encrypted index, unencrypted data, encrypted data.
        var offset = _written;
        var footer = new StripeFooter { WriterTimezone = "UTC" };
        long indexLength = 0, dataLength = 0;
        foreach (var (info, bytes) in unencrypted.Index.Concat(sections.SelectMany(s => s.Index)))
        {
            Write(bytes);
            indexLength += bytes.Length;
        }

        foreach (var (info, bytes) in unencrypted.Data.Concat(sections.SelectMany(s => s.Data)))
        {
            Write(bytes);
            dataLength += bytes.Length;
        }

        footer.Streams.AddRange(unencrypted.Index.Select(s => s.Info));
        var encryptedIndex = sections.Sum(s => s.Index.Sum(i => (long)i.Info.Length));
        if (encryptedIndex > 0)
        {
            footer.Streams.Add(new StreamInfo { Kind = OrcStreamKind.EncryptedIndex, Length = (ulong)encryptedIndex });
        }

        footer.Streams.AddRange(unencrypted.Data.Select(s => s.Info));
        var encryptedData = sections.Sum(s => s.Data.Sum(i => (long)i.Info.Length));
        if (encryptedData > 0)
        {
            footer.Streams.Add(new StreamInfo { Kind = OrcStreamKind.EncryptedData, Length = (ulong)encryptedData });
        }

        foreach (var (column, _) in UnencryptedWriters())
        {
            footer.Columns.Add(unencrypted.Encodings[column]);
        }

        for (var v = 0; v < _variants.Count; v++)
        {
            var variantFooter = new StripeEncryptionVariant();
            variantFooter.Streams.AddRange(sections[v].Index.Concat(sections[v].Data).Select(s => s.Info));
            for (var column = _variants[v].Root; column <= _variants[v].Last; column++)
            {
                variantFooter.Encodings.Add(sections[v].Encodings[column]);
            }

            footer.Encryption.Add(variantFooter);
        }

        var footerBytes = OrcCompression.Compress(_config.Codec, _config.BlockSize, footer.ToBytes());
        Write(footerBytes);

        var information = new StripeInformation
        {
            Offset = (ulong)offset,
            IndexLength = (ulong)indexLength,
            DataLength = (ulong)dataLength,
            FooterLength = (ulong)footerBytes.Length,
            NumberOfRows = (ulong)_stripeRows,
        };
        if (_variants.Count > 0 && _stripes.Count == 0)
        {
            // Local keys are recorded once; later stripes inherit them and count their ids up from 1.
            information.EncryptStripeId = 1;
            information.EncryptedLocalKeys.AddRange(_variants.Select(v => v.EncryptedKey));
        }

        _stripes.Add(information);
        _stripeRows = 0;
        _buffered.Bytes = 0;
        BeginRowGroup();
    }

    // ---- schema → ORC type tree (pre-order column ids) and column writers ----

    private sealed class ColumnSpec
    {
        public int Id { get; init; }
        public int LastId { get; set; }
        public IcebergType? Type { get; init; }
        public string Path { get; init; } = "";
        public bool Required { get; init; }
        public bool VariantPart { get; init; }
        public List<(int Position, ColumnSpec Spec)> Children { get; } = [];
    }

    private sealed class VariantWriterState(int root, int last, byte[] encryptedKey, byte[] localKey)
    {
        public int Root { get; } = root;
        public int Last { get; } = last;
        public byte[] EncryptedKey { get; } = encryptedKey;
        public byte[] LocalKey { get; } = localKey;
        public Dictionary<int, List<ColumnStatistics>> StripeStatistics { get; } =
            Enumerable.Range(root, last - root + 1).ToDictionary(c => c, _ => new List<ColumnStatistics>());

        public List<StreamInfo> StatisticsStreams { get; } = [];
    }

    private ColumnSpec BuildTypes(Schema schema)
    {
        var proto = new OrcTypeProto { Kind = OrcTypeKind.Struct };
        var root = new ColumnSpec { Id = AddType(proto), Path = "<root>", Required = true };
        for (var i = 0; i < schema.Columns.Count; i++)
        {
            var field = schema.Columns[i];
            if (field.Type.TypeId == TypeId.Unknown)
            {
                continue; // unknown columns are omitted from data files
            }

            proto.FieldNames.Add(field.Name);
            var child = BuildField(field, field.Name);
            proto.Subtypes.Add(child.Id);
            root.Children.Add((i, child));
        }

        root.LastId = _types.Count - 1;
        return root;
    }

    private int AddType(OrcTypeProto proto)
    {
        _types.Add(proto);
        return _types.Count - 1;
    }

    private ColumnSpec BuildField(NestedField field, string path)
    {
        var proto = new OrcTypeProto();
        var spec = new ColumnSpec { Id = AddType(proto), Type = field.Type, Path = path, Required = field.IsRequired };
        _fieldIdOfColumn[spec.Id] = field.Id;
        BuildType(spec, proto, field.Id);
        proto.Attributes.Add(new(OrcAttributes.Id, field.Id.ToString(CultureInfo.InvariantCulture)));
        proto.Attributes.Add(new(OrcAttributes.Required, field.IsRequired ? "true" : "false"));
        spec.LastId = _types.Count - 1;
        return spec;
    }

    private void BuildType(ColumnSpec spec, OrcTypeProto proto, int fieldId)
    {
        var type = spec.Type!;
        void Attr(string key, string value) => proto.Attributes.Add(new(key, value));

        switch (type)
        {
            case StructType s:
                proto.Kind = OrcTypeKind.Struct;
                for (var i = 0; i < s.Fields.Count; i++)
                {
                    var f = s.Fields[i];
                    if (f.Type.TypeId == TypeId.Unknown)
                    {
                        continue;
                    }

                    proto.FieldNames.Add(f.Name);
                    var child = BuildField(f, $"{spec.Path}.{f.Name}");
                    proto.Subtypes.Add(child.Id);
                    spec.Children.Add((i, child));
                }

                return;
            case ListType l:
            {
                proto.Kind = OrcTypeKind.List;
                EnsureKnown(l.ElementType, spec.Path);
                var child = BuildField(l.ElementField, $"{spec.Path}.element");
                proto.Subtypes.Add(child.Id);
                spec.Children.Add((0, child));
                return;
            }

            case MapType m:
            {
                proto.Kind = OrcTypeKind.Map;
                EnsureKnown(m.KeyType, spec.Path);
                EnsureKnown(m.ValueType, spec.Path);
                var key = BuildField(m.KeyField, $"{spec.Path}.key");
                var value = BuildField(m.ValueField, $"{spec.Path}.value");
                proto.Subtypes.Add(key.Id);
                proto.Subtypes.Add(value.Id);
                spec.Children.Add((0, key));
                spec.Children.Add((1, value));
                return;
            }
        }

        switch (type.TypeId)
        {
            case TypeId.Boolean:
                proto.Kind = OrcTypeKind.Boolean;
                return;
            case TypeId.Int:
                proto.Kind = OrcTypeKind.Int;
                return;
            case TypeId.Long:
                proto.Kind = OrcTypeKind.Long;
                Attr(OrcAttributes.LongType, "LONG");
                return;
            case TypeId.Time:
                proto.Kind = OrcTypeKind.Long;
                Attr(OrcAttributes.LongType, "TIME");
                return;
            case TypeId.Date:
                proto.Kind = OrcTypeKind.Date;
                return;
            case TypeId.Float:
                proto.Kind = OrcTypeKind.Float;
                return;
            case TypeId.Double:
                proto.Kind = OrcTypeKind.Double;
                return;
            case TypeId.Timestamp or TypeId.TimestampNs:
                proto.Kind = OrcTypeKind.Timestamp;
                Attr(OrcAttributes.TimestampUnit, type.TypeId == TypeId.Timestamp ? "MICROS" : "NANOS");
                return;
            case TypeId.TimestampTz or TypeId.TimestampTzNs:
                proto.Kind = OrcTypeKind.TimestampInstant;
                Attr(OrcAttributes.TimestampUnit, type.TypeId == TypeId.TimestampTz ? "MICROS" : "NANOS");
                return;
            case TypeId.String:
                proto.Kind = OrcTypeKind.String;
                return;
            case TypeId.Uuid:
                proto.Kind = OrcTypeKind.Binary;
                Attr(OrcAttributes.BinaryType, "UUID");
                return;
            case TypeId.Fixed:
                proto.Kind = OrcTypeKind.Binary;
                Attr(OrcAttributes.BinaryType, "FIXED");
                Attr(OrcAttributes.Length, ((FixedType)type).Length.ToString(CultureInfo.InvariantCulture));
                return;
            case TypeId.Binary:
                proto.Kind = OrcTypeKind.Binary;
                Attr(OrcAttributes.BinaryType, "BINARY");
                return;
            case TypeId.Geometry or TypeId.Geography:
                proto.Kind = OrcTypeKind.Binary;
                Attr(OrcAttributes.BinaryType, type.TypeId == TypeId.Geometry ? "GEOMETRY" : "GEOGRAPHY");
                return;
            case TypeId.Decimal:
            {
                var d = (DecimalType)type;
                proto.Kind = OrcTypeKind.Decimal;
                proto.Precision = (uint)d.Precision;
                proto.Scale = (uint)d.Scale;
                return;
            }

            case TypeId.Variant:
                proto.Kind = OrcTypeKind.Struct;
                Attr(OrcAttributes.StructType, "VARIANT");
                foreach (var name in new[] { "metadata", "value" })
                {
                    // The variant's binary sub-columns carry no field ids; their sizes count toward the variant field.
                    var part = new ColumnSpec { Id = AddType(new OrcTypeProto { Kind = OrcTypeKind.Binary }), Type = IcebergTypes.Binary, Path = $"{spec.Path}.{name}", Required = true, VariantPart = true };
                    _fieldIdOfColumn[part.Id] = fieldId;
                    proto.FieldNames.Add(name);
                    proto.Subtypes.Add(part.Id);
                    spec.Children.Add((spec.Children.Count, part));
                }

                return;
            default:
                throw new NotSupportedException($"Cannot write Iceberg type {type} to ORC (field {spec.Path})");
        }
    }

    private ColumnWriter CreateWriter(ColumnSpec spec, bool masked)
    {
        var required = spec.Required && !masked;
        ColumnWriter Child(int index) => CreateWriter(spec.Children[index].Spec, masked);
        ColumnWriter writer = spec.Type switch
        {
            null or StructType => new StructWriter(spec.Id, spec.Path, required, _buffered, _config,
                spec.Children.Select(c => (c.Position, CreateWriter(c.Spec, masked))).ToList()),
            ListType => new ListWriter(spec.Id, spec.Path, required, _buffered, _config, Child(0)),
            MapType => new MapWriter(spec.Id, spec.Path, required, _buffered, _config, Child(0), Child(1)),
            _ => spec.Type.TypeId switch
            {
                TypeId.Variant => new VariantWriter(spec.Id, spec.Path, required, _buffered, _config, Child(0), Child(1)),
                TypeId.Boolean => new BooleanWriter(spec.Id, spec.Path, required, _buffered, _config),
                TypeId.Int or TypeId.Long or TypeId.Time or TypeId.Date => new IntegerWriter(spec.Id, spec.Path, required, _buffered, _config, spec.Type),
                TypeId.Float => new FloatingWriter(spec.Id, spec.Path, required, _buffered, _config, isFloat: true),
                TypeId.Double => new FloatingWriter(spec.Id, spec.Path, required, _buffered, _config, isFloat: false),
                TypeId.Timestamp or TypeId.TimestampTz or TypeId.TimestampNs or TypeId.TimestampTzNs =>
                    new TimestampWriter(spec.Id, spec.Path, required, _buffered, _config, spec.Type),
                TypeId.Decimal => new DecimalWriter(spec.Id, spec.Path, required, _buffered, _config, (DecimalType)spec.Type),
                _ => new BytesWriter(spec.Id, spec.Path, required, _buffered, _config, spec.Type),
            },
        };

        writer.Masked = masked;
        if (!masked)
        {
            // Real writers are kept in column order; their children were created (and added) first.
            _writers.Add(writer);
            _writers.Sort((a, b) => a.ColumnId.CompareTo(b.ColumnId));
        }

        return writer;
    }

    /// <summary>ORC column ids of the primitive columns named (comma-separated, dotted for nested) in the bloom filter property.</summary>
    private HashSet<int> BloomColumns(IReadOnlyDictionary<string, string> props, Schema schema)
    {
        var columns = new HashSet<int>();
        if (!props.TryGetValue(BloomFilterColumnsProperty, out var names) || string.IsNullOrWhiteSpace(names))
        {
            return columns;
        }

        foreach (var name in names.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var field = schema.FindField(name) ?? throw new ValidationException($"Bloom filter column {name} is not in the schema");
            foreach (var (column, fieldId) in _fieldIdOfColumn)
            {
                if (fieldId == field.Id && field.Type.IsPrimitive && field.Type.TypeId is not (TypeId.Variant or TypeId.Boolean))
                {
                    columns.Add(column);
                }
            }
        }

        return columns;
    }

    private static void EnsureKnown(IcebergType type, string path)
    {
        if (type.TypeId == TypeId.Unknown)
        {
            throw new NotSupportedException($"Cannot write list or map elements of type unknown to ORC (field {path})");
        }
    }
}

/// <summary>The streams of one stripe that share an encryption domain (the unencrypted streams, or one variant's).</summary>
internal sealed class StripeSection(WriterConfig config, byte[]? key, long stripeId)
{
    private readonly Dictionary<int, long> _dataBytes = [];

    public List<(StreamInfo Info, byte[] Bytes)> Index { get; } = [];
    public List<(StreamInfo Info, byte[] Bytes)> Data { get; } = [];
    public Dictionary<int, ColumnEncoding> Encodings { get; } = [];

    public long DataBytes(int column) => _dataBytes.GetValueOrDefault(column);

    /// <summary>Compresses (and encrypts) a column's streams, builds its row index and bloom filters; returns its total bytes.</summary>
    public long Add(ColumnStripe column)
    {
        long total = 0;
        var positions = column.GroupStatistics.Select(_ => new List<ulong>()).ToList();
        var data = new List<(StreamInfo, byte[])>();
        foreach (var stream in column.Streams)
        {
            var compressed = OrcCompression.Compress(config.Codec, config.BlockSize, stream.Raw, out var chunkStarts);
            if (stream.GroupOffsets is { } offsets)
            {
                for (var g = 0; g < positions.Count && g < offsets.Length; g++)
                {
                    OrcCompression.AddPositions(positions[g], config.Codec, config.BlockSize, chunkStarts, offsets[g]);
                    positions[g].AddRange(stream.GroupExtras![g].Select(e => (ulong)e));
                }
            }

            data.Add((new StreamInfo { Column = column.Column, Kind = stream.Kind, Length = (ulong)compressed.Length }, Encrypt(column.Column, stream.Kind, compressed)));
            total += compressed.Length;
        }

        _dataBytes[column.Column] = total;
        if (config.RowIndexStride > 0)
        {
            var entries = column.GroupStatistics.Select((stats, g) =>
            {
                var entry = new RowIndexEntry { Statistics = stats };
                entry.Positions.AddRange(positions[g]);
                return entry;
            });
            AddIndex(column.Column, OrcStreamKind.RowIndex, RowIndexMessage.ToBytes(entries), ref total);
            if (column.Blooms is { } blooms)
            {
                AddIndex(column.Column, OrcStreamKind.BloomFilterUtf8, BloomFilterProto.IndexToBytes(blooms), ref total);
            }
        }

        Data.AddRange(data);
        Encodings[column.Column] = column.Encoding;
        return total;
    }

    private void AddIndex(int column, OrcStreamKind kind, byte[] raw, ref long total)
    {
        var compressed = OrcCompression.Compress(config.Codec, config.BlockSize, raw);
        Index.Add((new StreamInfo { Column = column, Kind = kind, Length = (ulong)compressed.Length }, Encrypt(column, kind, compressed)));
        total += compressed.Length;
    }

    private byte[] Encrypt(int column, OrcStreamKind kind, byte[] bytes) =>
        key is null ? bytes : OrcCrypto.Ctr(key, OrcCrypto.StreamIv(column, (int)kind, stripeId), bytes);
}
