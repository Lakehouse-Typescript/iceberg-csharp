using System.Buffers.Binary;
using System.Globalization;
using System.Text;

namespace Iceberg.Geo;

/// <summary>OGC geometry kinds as encoded in WKB.</summary>
public enum GeometryKind
{
    Point = 1,
    LineString = 2,
    Polygon = 3,
    MultiPoint = 4,
    MultiLineString = 5,
    MultiPolygon = 6,
    GeometryCollection = 7,
}

/// <summary>A coordinate; Z and M are NaN when absent.</summary>
public readonly record struct Coordinate(double X, double Y, double Z = double.NaN, double M = double.NaN);

/// <summary>A decoded geometry (enough structure to round-trip WKB ⇄ WKT and compute bounds).</summary>
public sealed record Geometry(GeometryKind Kind, bool HasZ, bool HasM, IReadOnlyList<Coordinate> Coordinates, IReadOnlyList<Geometry> Parts)
{
    /// <summary>Points/linestrings hold coordinates; polygons hold rings (as linestring parts); collections hold parts.</summary>
    public bool IsEmpty => Coordinates.Count == 0 && Parts.Count == 0;

    public IEnumerable<Coordinate> AllCoordinates() => Coordinates.Concat(Parts.SelectMany(p => p.AllCoordinates()));
}

/// <summary>Well-known binary (ISO WKB, plus EWKB Z/M/SRID flags on read).</summary>
public static class Wkb
{
    public static Geometry Parse(ReadOnlySpan<byte> wkb)
    {
        var pos = 0;
        var g = Read(wkb, ref pos);
        if (pos != wkb.Length)
        {
            throw new IcebergException($"Trailing bytes after WKB geometry ({wkb.Length - pos})");
        }

        return g;
    }

    private static Geometry Read(ReadOnlySpan<byte> wkb, ref int pos)
    {
        var little = wkb[pos++] == 1;
        var rawType = ReadUInt32(wkb, ref pos, little);
        var hasZ = (rawType & 0x80000000) != 0;
        var hasM = (rawType & 0x40000000) != 0;
        if ((rawType & 0x20000000) != 0)
        {
            ReadUInt32(wkb, ref pos, little); // EWKB SRID
        }

        var type = rawType & 0x0FFFFFFF;
        switch (type / 1000)
        {
            case 1: hasZ = true; break;
            case 2: hasM = true; break;
            case 3: hasZ = hasM = true; break;
        }

        var kind = (GeometryKind)(type % 1000);
        switch (kind)
        {
            case GeometryKind.Point:
            {
                var c = ReadCoordinate(wkb, ref pos, little, hasZ, hasM);
                var empty = double.IsNaN(c.X) && double.IsNaN(c.Y);
                return new Geometry(kind, hasZ, hasM, empty ? [] : [c], []);
            }

            case GeometryKind.LineString:
                return new Geometry(kind, hasZ, hasM, ReadPoints(wkb, ref pos, little, hasZ, hasM), []);
            case GeometryKind.Polygon:
            {
                var rings = (int)ReadUInt32(wkb, ref pos, little);
                var parts = new List<Geometry>(rings);
                for (var i = 0; i < rings; i++)
                {
                    parts.Add(new Geometry(GeometryKind.LineString, hasZ, hasM, ReadPoints(wkb, ref pos, little, hasZ, hasM), []));
                }

                return new Geometry(kind, hasZ, hasM, [], parts);
            }

            case GeometryKind.MultiPoint or GeometryKind.MultiLineString or GeometryKind.MultiPolygon or GeometryKind.GeometryCollection:
            {
                var count = (int)ReadUInt32(wkb, ref pos, little);
                var parts = new List<Geometry>(count);
                for (var i = 0; i < count; i++)
                {
                    parts.Add(Read(wkb, ref pos));
                }

                return new Geometry(kind, hasZ, hasM, [], parts);
            }

            default:
                throw new IcebergException($"Unsupported WKB geometry type {rawType}");
        }
    }

    private static List<Coordinate> ReadPoints(ReadOnlySpan<byte> wkb, ref int pos, bool little, bool hasZ, bool hasM)
    {
        var n = (int)ReadUInt32(wkb, ref pos, little);
        var points = new List<Coordinate>(n);
        for (var i = 0; i < n; i++)
        {
            points.Add(ReadCoordinate(wkb, ref pos, little, hasZ, hasM));
        }

        return points;
    }

    private static Coordinate ReadCoordinate(ReadOnlySpan<byte> wkb, ref int pos, bool little, bool hasZ, bool hasM)
    {
        var x = ReadDouble(wkb, ref pos, little);
        var y = ReadDouble(wkb, ref pos, little);
        var z = hasZ ? ReadDouble(wkb, ref pos, little) : double.NaN;
        var m = hasM ? ReadDouble(wkb, ref pos, little) : double.NaN;
        return new Coordinate(x, y, z, m);
    }

    private static uint ReadUInt32(ReadOnlySpan<byte> b, ref int pos, bool little)
    {
        var v = little ? BinaryPrimitives.ReadUInt32LittleEndian(b[pos..]) : BinaryPrimitives.ReadUInt32BigEndian(b[pos..]);
        pos += 4;
        return v;
    }

    private static double ReadDouble(ReadOnlySpan<byte> b, ref int pos, bool little)
    {
        var v = little ? BinaryPrimitives.ReadDoubleLittleEndian(b[pos..]) : BinaryPrimitives.ReadDoubleBigEndian(b[pos..]);
        pos += 8;
        return v;
    }

    /// <summary>Writes little-endian ISO WKB.</summary>
    public static byte[] Write(Geometry g)
    {
        var output = new MemoryStream();
        Write(output, g);
        return output.ToArray();
    }

    private static void Write(Stream s, Geometry g)
    {
        s.WriteByte(1);
        var type = (uint)g.Kind + (g.HasZ && g.HasM ? 3000u : g.HasZ ? 1000u : g.HasM ? 2000u : 0u);
        WriteUInt32(s, type);
        switch (g.Kind)
        {
            case GeometryKind.Point:
                WriteCoordinate(s, g.Coordinates.Count == 0 ? new Coordinate(double.NaN, double.NaN) : g.Coordinates[0], g.HasZ, g.HasM);
                break;
            case GeometryKind.LineString:
                WriteUInt32(s, (uint)g.Coordinates.Count);
                foreach (var c in g.Coordinates)
                {
                    WriteCoordinate(s, c, g.HasZ, g.HasM);
                }

                break;
            case GeometryKind.Polygon:
                WriteUInt32(s, (uint)g.Parts.Count);
                foreach (var ring in g.Parts)
                {
                    WriteUInt32(s, (uint)ring.Coordinates.Count);
                    foreach (var c in ring.Coordinates)
                    {
                        WriteCoordinate(s, c, g.HasZ, g.HasM);
                    }
                }

                break;
            default:
                WriteUInt32(s, (uint)g.Parts.Count);
                foreach (var p in g.Parts)
                {
                    Write(s, p);
                }

                break;
        }
    }

    private static void WriteUInt32(Stream s, uint v)
    {
        Span<byte> buf = stackalloc byte[4];
        BinaryPrimitives.WriteUInt32LittleEndian(buf, v);
        s.Write(buf);
    }

    private static void WriteCoordinate(Stream s, Coordinate c, bool hasZ, bool hasM)
    {
        var buf = new byte[8];
        void W(double d)
        {
            BinaryPrimitives.WriteDoubleLittleEndian(buf, d);
            s.Write(buf);
        }

        W(c.X);
        W(c.Y);
        if (hasZ)
        {
            W(c.Z);
        }

        if (hasM)
        {
            W(c.M);
        }
    }
}

/// <summary>Well-known text, used for geometry/geography JSON single values.</summary>
public static class Wkt
{
    public static string FromWkb(ReadOnlySpan<byte> wkb) => Format(Wkb.Parse(wkb));

    public static byte[] ToWkb(string wkt) => Wkb.Write(Parse(wkt));

    public static string Format(Geometry g)
    {
        var sb = new StringBuilder(g.Kind switch
        {
            GeometryKind.Point => "POINT",
            GeometryKind.LineString => "LINESTRING",
            GeometryKind.Polygon => "POLYGON",
            GeometryKind.MultiPoint => "MULTIPOINT",
            GeometryKind.MultiLineString => "MULTILINESTRING",
            GeometryKind.MultiPolygon => "MULTIPOLYGON",
            _ => "GEOMETRYCOLLECTION",
        });
        if (g.HasZ || g.HasM)
        {
            sb.Append(' ').Append(g.HasZ ? "Z" : "").Append(g.HasM ? "M" : "");
        }

        if (g.IsEmpty)
        {
            return sb.Append(" EMPTY").ToString();
        }

        sb.Append(' ');
        AppendBody(sb, g);
        return sb.ToString();
    }

    private static void AppendBody(StringBuilder sb, Geometry g)
    {
        switch (g.Kind)
        {
            case GeometryKind.Point or GeometryKind.LineString:
                sb.Append('(').Append(string.Join(", ", g.Coordinates.Select(c => FormatCoordinate(c, g.HasZ, g.HasM)))).Append(')');
                break;
            case GeometryKind.GeometryCollection:
                sb.Append('(').Append(string.Join(", ", g.Parts.Select(Format))).Append(')');
                break;
            default:
                sb.Append('(');
                for (var i = 0; i < g.Parts.Count; i++)
                {
                    if (i > 0)
                    {
                        sb.Append(", ");
                    }

                    if (g.Parts[i].IsEmpty)
                    {
                        sb.Append("EMPTY");
                    }
                    else
                    {
                        AppendBody(sb, g.Parts[i]);
                    }
                }

                sb.Append(')');
                break;
        }
    }

    private static string FormatCoordinate(Coordinate c, bool hasZ, bool hasM)
    {
        static string F(double d) => d.ToString("R", CultureInfo.InvariantCulture);
        var parts = new List<string> { F(c.X), F(c.Y) };
        if (hasZ)
        {
            parts.Add(F(c.Z));
        }

        if (hasM)
        {
            parts.Add(F(c.M));
        }

        return string.Join(' ', parts);
    }

    public static Geometry Parse(string wkt)
    {
        var p = new Parser(wkt);
        var g = p.ParseGeometry();
        p.ExpectEnd();
        return g;
    }

    private sealed class Parser(string text)
    {
        private int _pos;

        public void ExpectEnd()
        {
            SkipWs();
            if (_pos != text.Length)
            {
                throw new FormatException($"Unexpected WKT content at {_pos}: {text[_pos..]}");
            }
        }

        public Geometry ParseGeometry()
        {
            var word = Word().ToUpperInvariant();
            var kind = word switch
            {
                "POINT" => GeometryKind.Point,
                "LINESTRING" => GeometryKind.LineString,
                "POLYGON" => GeometryKind.Polygon,
                "MULTIPOINT" => GeometryKind.MultiPoint,
                "MULTILINESTRING" => GeometryKind.MultiLineString,
                "MULTIPOLYGON" => GeometryKind.MultiPolygon,
                "GEOMETRYCOLLECTION" => GeometryKind.GeometryCollection,
                _ => throw new FormatException($"Unknown WKT geometry type {word}"),
            };
            bool hasZ = false, hasM = false;
            SkipWs();
            var save = _pos;
            var dims = Word().ToUpperInvariant();
            switch (dims)
            {
                case "Z": hasZ = true; break;
                case "M": hasM = true; break;
                case "ZM": hasZ = hasM = true; break;
                default: _pos = save; break;
            }

            return ParseBody(kind, hasZ, hasM);
        }

        private Geometry ParseBody(GeometryKind kind, bool hasZ, bool hasM)
        {
            SkipWs();
            if (TryWord("EMPTY"))
            {
                return new Geometry(kind, hasZ, hasM, [], []);
            }

            Expect('(');
            Geometry result;
            switch (kind)
            {
                case GeometryKind.Point:
                {
                    var c = Coord(ref hasZ, ref hasM);
                    result = new Geometry(kind, hasZ, hasM, [c], []);
                    break;
                }

                case GeometryKind.LineString:
                {
                    var coords = CoordList(ref hasZ, ref hasM);
                    result = new Geometry(kind, hasZ, hasM, coords, []);
                    break;
                }

                case GeometryKind.Polygon:
                {
                    var rings = new List<Geometry>();
                    do
                    {
                        SkipWs();
                        Expect('(');
                        rings.Add(new Geometry(GeometryKind.LineString, hasZ, hasM, CoordList(ref hasZ, ref hasM), []));
                        Expect(')');
                    }
                    while (TryChar(','));

                    result = new Geometry(kind, hasZ, hasM, [], rings);
                    break;
                }

                case GeometryKind.MultiPoint:
                {
                    var points = new List<Geometry>();
                    do
                    {
                        SkipWs();
                        if (TryWord("EMPTY"))
                        {
                            points.Add(new Geometry(GeometryKind.Point, hasZ, hasM, [], []));
                            continue;
                        }

                        var wrapped = TryChar('(');
                        points.Add(new Geometry(GeometryKind.Point, hasZ, hasM, [Coord(ref hasZ, ref hasM)], []));
                        if (wrapped)
                        {
                            Expect(')');
                        }
                    }
                    while (TryChar(','));

                    result = new Geometry(kind, hasZ, hasM, [], points);
                    break;
                }

                case GeometryKind.MultiLineString or GeometryKind.MultiPolygon:
                {
                    var partKind = kind == GeometryKind.MultiLineString ? GeometryKind.LineString : GeometryKind.Polygon;
                    var parts = new List<Geometry>();
                    do
                    {
                        parts.Add(ParseBody(partKind, hasZ, hasM));
                    }
                    while (TryChar(','));

                    result = new Geometry(kind, hasZ, hasM, [], parts);
                    break;
                }

                default:
                {
                    var parts = new List<Geometry>();
                    do
                    {
                        SkipWs();
                        parts.Add(ParseGeometry());
                    }
                    while (TryChar(','));

                    result = new Geometry(kind, hasZ, hasM, [], parts);
                    break;
                }
            }

            Expect(')');
            return result;
        }

        private List<Coordinate> CoordList(ref bool hasZ, ref bool hasM)
        {
            var coords = new List<Coordinate>();
            do
            {
                coords.Add(Coord(ref hasZ, ref hasM));
            }
            while (TryChar(','));

            return coords;
        }

        private Coordinate Coord(ref bool hasZ, ref bool hasM)
        {
            var values = new List<double>();
            while (true)
            {
                SkipWs();
                var start = _pos;
                while (_pos < text.Length && (char.IsDigit(text[_pos]) || text[_pos] is '-' or '+' or '.' or 'e' or 'E' or 'N' or 'a'))
                {
                    _pos++;
                }

                if (start == _pos)
                {
                    break;
                }

                values.Add(double.Parse(text.AsSpan(start, _pos - start), NumberStyles.Float, CultureInfo.InvariantCulture));
            }

            if (values.Count == 3 && !hasZ && !hasM)
            {
                hasZ = true;
            }
            else if (values.Count == 4)
            {
                hasZ = hasM = true;
            }

            return values.Count switch
            {
                2 => new Coordinate(values[0], values[1]),
                3 when hasM && !hasZ => new Coordinate(values[0], values[1], double.NaN, values[2]),
                3 => new Coordinate(values[0], values[1], values[2]),
                4 => new Coordinate(values[0], values[1], values[2], values[3]),
                _ => throw new FormatException($"Invalid WKT coordinate near {_pos}"),
            };
        }

        private void SkipWs()
        {
            while (_pos < text.Length && char.IsWhiteSpace(text[_pos]))
            {
                _pos++;
            }
        }

        private string Word()
        {
            SkipWs();
            var start = _pos;
            while (_pos < text.Length && char.IsLetter(text[_pos]))
            {
                _pos++;
            }

            return text[start.._pos];
        }

        private bool TryWord(string word)
        {
            SkipWs();
            if (string.Compare(text, _pos, word, 0, word.Length, StringComparison.OrdinalIgnoreCase) == 0)
            {
                _pos += word.Length;
                return true;
            }

            return false;
        }

        private bool TryChar(char c)
        {
            SkipWs();
            if (_pos < text.Length && text[_pos] == c)
            {
                _pos++;
                return true;
            }

            return false;
        }

        private void Expect(char c)
        {
            if (!TryChar(c))
            {
                throw new FormatException($"Expected '{c}' at {_pos} in WKT");
            }
        }
    }
}

/// <summary>A bounding box over X/Y and optionally Z/M; produced as v3 lower/upper bound points.</summary>
public sealed class BoundingBox
{
    public double XMin { get; private set; } = double.PositiveInfinity;
    public double XMax { get; private set; } = double.NegativeInfinity;
    public double YMin { get; private set; } = double.PositiveInfinity;
    public double YMax { get; private set; } = double.NegativeInfinity;
    public double ZMin { get; private set; } = double.PositiveInfinity;
    public double ZMax { get; private set; } = double.NegativeInfinity;
    public double MMin { get; private set; } = double.PositiveInfinity;
    public double MMax { get; private set; } = double.NegativeInfinity;

    public bool HasXY => XMin <= XMax && YMin <= YMax;
    public bool HasZ => ZMin <= ZMax;
    public bool HasM => MMin <= MMax;

    public void Add(Geometry g)
    {
        foreach (var c in g.AllCoordinates())
        {
            // NaN coordinates in a dimension are skipped for that dimension only.
            if (!double.IsNaN(c.X)) { XMin = Math.Min(XMin, c.X); XMax = Math.Max(XMax, c.X); }
            if (!double.IsNaN(c.Y)) { YMin = Math.Min(YMin, c.Y); YMax = Math.Max(YMax, c.Y); }
            if (!double.IsNaN(c.Z)) { ZMin = Math.Min(ZMin, c.Z); ZMax = Math.Max(ZMax, c.Z); }
            if (!double.IsNaN(c.M)) { MMin = Math.Min(MMin, c.M); MMax = Math.Max(MMax, c.M); }
        }
    }

    public void AddWkb(ReadOnlySpan<byte> wkb) => Add(Wkb.Parse(wkb));

    /// <summary>Lower bound point per Appendix D (x:y, x:y:z, x:y:NaN:m, or x:y:z:m); null when X or Y is missing.</summary>
    public byte[]? LowerBound() => HasXY ? EncodePoint(XMin, YMin, HasZ ? ZMin : double.NaN, HasM ? MMin : double.NaN) : null;

    public byte[]? UpperBound() => HasXY ? EncodePoint(XMax, YMax, HasZ ? ZMax : double.NaN, HasM ? MMax : double.NaN) : null;

    public static byte[] EncodePoint(double x, double y, double z, double m)
    {
        var count = !double.IsNaN(m) ? 4 : !double.IsNaN(z) ? 3 : 2;
        var bytes = new byte[count * 8];
        BinaryPrimitives.WriteDoubleLittleEndian(bytes, x);
        BinaryPrimitives.WriteDoubleLittleEndian(bytes.AsSpan(8), y);
        if (count >= 3)
        {
            BinaryPrimitives.WriteDoubleLittleEndian(bytes.AsSpan(16), z);
        }

        if (count == 4)
        {
            BinaryPrimitives.WriteDoubleLittleEndian(bytes.AsSpan(24), m);
        }

        return bytes;
    }

    public static Coordinate DecodePoint(ReadOnlySpan<byte> bytes) => new(
        BinaryPrimitives.ReadDoubleLittleEndian(bytes),
        BinaryPrimitives.ReadDoubleLittleEndian(bytes[8..]),
        bytes.Length >= 24 ? BinaryPrimitives.ReadDoubleLittleEndian(bytes[16..]) : double.NaN,
        bytes.Length >= 32 ? BinaryPrimitives.ReadDoubleLittleEndian(bytes[24..]) : double.NaN);
}
