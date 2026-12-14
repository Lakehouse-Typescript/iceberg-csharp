using Iceberg.Parquet.Format;

namespace Iceberg.Parquet.Schemas;

/// <summary>A node of the Parquet schema tree, with its Dremel definition/repetition levels.</summary>
internal sealed class SchemaNode
{
    public SchemaNode(SchemaElement element, SchemaNode? parent, bool isLeaf)
    {
        Element = element;
        Parent = parent;
        IsLeaf = isLeaf;
        Repetition = parent is null ? Repetition.Required : element.RepetitionType ?? Repetition.Required;
        var def = parent?.MaxDef ?? 0;
        var rep = parent?.MaxRep ?? 0;
        MaxDef = def + (Repetition == Repetition.Required ? 0 : 1);
        MaxRep = rep + (Repetition == Repetition.Repeated ? 1 : 0);
        Path = parent is null ? [] : [.. parent.Path, element.Name];
    }

    public SchemaElement Element { get; }
    public SchemaNode? Parent { get; }
    public bool IsLeaf { get; }
    public string Name => Element.Name;
    public Repetition Repetition { get; }
    public int MaxDef { get; }
    public int MaxRep { get; }
    public IReadOnlyList<string> Path { get; }
    public List<SchemaNode> Children { get; } = [];

    /// <summary>Index of the leaf column in the file (leaves only).</summary>
    public int ColumnIndex { get; set; } = -1;

    /// <summary>The Iceberg field id this node maps to (from the file or a name mapping).</summary>
    public int? AssignedId { get; set; }

    public PhysicalType PhysicalType => Element.Type ?? throw new ParquetException($"Column {DottedPath} has no physical type");
    public int TypeLength => Element.TypeLength ?? 0;
    public LogicalType? Logical => Element.LogicalType is { Kind: not LogicalKind.Unrecognized } l ? l : null;
    public ConvertedType? Converted => Element.ConvertedType;
    public string DottedPath => string.Join('.', Path);

    public bool IsListAnnotated => Logical?.Kind == LogicalKind.List || Converted == ConvertedType.List;

    public bool IsMapAnnotated => Logical?.Kind == LogicalKind.Map || Converted is ConvertedType.Map or ConvertedType.MapKeyValue;

    public bool IsVariantAnnotated => Logical?.Kind == LogicalKind.Variant;

    public SchemaNode? Child(string name) => Children.FirstOrDefault(c => c.Name == name);

    public IEnumerable<SchemaNode> Leaves() => IsLeaf ? [this] : Children.SelectMany(c => c.Leaves());

    public SchemaNode FirstLeaf => IsLeaf ? this : Children.Count > 0 ? Children[0].FirstLeaf : throw new ParquetException($"Group {DottedPath} has no columns");

    /// <summary>Decimal (precision, scale) from the logical or converted type, if annotated.</summary>
    public (int Precision, int Scale)? Decimal =>
        Logical is { Kind: LogicalKind.Decimal } d ? (d.Precision, d.Scale)
        : Converted == ConvertedType.Decimal ? (Element.Precision ?? 0, Element.Scale ?? 0)
        : null;

    public string Describe()
    {
        var parts = new List<string> { Repetition.ToString().ToLowerInvariant() };
        if (IsLeaf)
        {
            parts.Add(Element.Type?.ToString() ?? "?");
            if (Element.Type == PhysicalType.FixedLenByteArray)
            {
                parts[^1] += $"({TypeLength})";
            }
        }
        else
        {
            parts.Add("group");
        }

        if (Logical is not null)
        {
            parts.Add(Logical.ToString());
        }
        else if (Converted is { } c)
        {
            parts.Add(c.ToString().ToUpperInvariant());
        }

        return $"{DottedPath} ({string.Join(' ', parts)})";
    }

    /// <summary>
    /// Resolves a LIST-annotated group to its repeated node and element node, following the
    /// backward-compatibility rules of the Parquet LogicalTypes spec (2-level and 3-level lists).
    /// </summary>
    public bool TryGetList(out SchemaNode repeated, out SchemaNode element)
    {
        repeated = element = this;
        if (IsLeaf || !IsListAnnotated || Children.Count != 1 || Children[0].Repetition != Repetition.Repeated)
        {
            return false;
        }

        repeated = Children[0];
        if (repeated.IsLeaf || repeated.Children.Count != 1 || repeated.Name == "array" || repeated.Name == Name + "_tuple")
        {
            element = repeated;
        }
        else
        {
            element = repeated.Children[0];
        }

        return true;
    }

    /// <summary>Resolves a MAP / MAP_KEY_VALUE group to its repeated key/value node, key and optional value.</summary>
    public bool TryGetMap(out SchemaNode repeated, out SchemaNode key, out SchemaNode? value)
    {
        repeated = key = this;
        value = null;
        if (IsLeaf)
        {
            return false;
        }

        if (Repetition == Repetition.Repeated && Converted == ConvertedType.MapKeyValue)
        {
            repeated = this;
        }
        else if (IsMapAnnotated && Children.Count == 1 && Children[0].Repetition == Repetition.Repeated && !Children[0].IsLeaf)
        {
            repeated = Children[0];
        }
        else
        {
            return false;
        }

        if (repeated.Children.Count is < 1 or > 2)
        {
            return false;
        }

        key = repeated.Child("key") ?? repeated.Children[0];
        var k = key;
        value = repeated.Child("value") ?? repeated.Children.FirstOrDefault(c => !ReferenceEquals(c, k));
        return true;
    }
}

/// <summary>The schema tree of a Parquet file.</summary>
internal sealed class ParquetSchema
{
    private ParquetSchema(SchemaNode root, List<SchemaNode> leaves)
    {
        Root = root;
        Leaves = leaves;
    }

    public SchemaNode Root { get; }
    public IReadOnlyList<SchemaNode> Leaves { get; }

    public bool HasFieldIds => AllNodes(Root).Any(n => n.Parent is not null && n.Element.FieldId is not null);

    public static IEnumerable<SchemaNode> AllNodes(SchemaNode node) => [node, .. node.Children.SelectMany(AllNodes)];

    public static ParquetSchema FromElements(IReadOnlyList<SchemaElement> elements)
    {
        if (elements.Count == 0)
        {
            throw new ParquetException("Parquet file has an empty schema");
        }

        var leaves = new List<SchemaNode>();
        var index = 0;
        var root = Build(elements, ref index, null, leaves);
        if (index != elements.Count)
        {
            throw new ParquetException($"Parquet schema has {elements.Count - index} unreachable elements");
        }

        return new ParquetSchema(root, leaves);
    }

    private static SchemaNode Build(IReadOnlyList<SchemaElement> elements, ref int index, SchemaNode? parent, List<SchemaNode> leaves)
    {
        if (index >= elements.Count)
        {
            throw new ParquetException("Parquet schema is truncated");
        }

        var element = elements[index++];
        var isLeaf = parent is not null && element.Type is not null && (element.NumChildren ?? 0) == 0;
        var node = new SchemaNode(element, parent, isLeaf);
        if (isLeaf)
        {
            node.ColumnIndex = leaves.Count;
            leaves.Add(node);
            return node;
        }

        var count = element.NumChildren ?? 0;
        for (var i = 0; i < count; i++)
        {
            node.Children.Add(Build(elements, ref index, node, leaves));
        }

        return node;
    }

    public static List<SchemaElement> Flatten(SchemaNode root)
    {
        var result = new List<SchemaElement>();
        Visit(root);
        return result;

        void Visit(SchemaNode n)
        {
            result.Add(n.Element);
            foreach (var c in n.Children)
            {
                Visit(c);
            }
        }
    }
}
