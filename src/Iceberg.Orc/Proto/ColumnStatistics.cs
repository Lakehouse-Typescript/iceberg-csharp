namespace Iceberg.Orc.Proto;

internal sealed class IntegerStatistics
{
    public long? Minimum { get; set; }
    public long? Maximum { get; set; }
    public long? Sum { get; set; }
}

internal sealed class DoubleStatistics
{
    public double? Minimum { get; set; }
    public double? Maximum { get; set; }
    public double? Sum { get; set; }
}

internal sealed class StringStatistics
{
    public string? Minimum { get; set; }
    public string? Maximum { get; set; }
    public long? Sum { get; set; }
    public string? LowerBound { get; set; }
    public string? UpperBound { get; set; }
}

internal sealed class DecimalStatistics
{
    public string? Minimum { get; set; }
    public string? Maximum { get; set; }
    public string? Sum { get; set; }
}

internal sealed class DateStatistics
{
    public int? Minimum { get; set; }
    public int? Maximum { get; set; }
}

internal sealed class TimestampStatistics
{
    public long? Minimum { get; set; }
    public long? Maximum { get; set; }
    public long? MinimumUtc { get; set; }
    public long? MaximumUtc { get; set; }

    /// <summary>Nanoseconds within the millisecond, plus one (absent: 0 for the minimum, 999,999 for the maximum).</summary>
    public int? MinimumNanos { get; set; }

    public int? MaximumNanos { get; set; }
}

/// <summary>ORC <c>ColumnStatistics</c> (the subset this library reads and writes).</summary>
internal sealed class ColumnStatistics
{
    public ulong? NumberOfValues { get; set; }
    public bool? HasNull { get; set; }
    public ulong? BytesOnDisk { get; set; }
    public IntegerStatistics? Int { get; set; }
    public DoubleStatistics? Double { get; set; }
    public StringStatistics? String { get; set; }
    public List<ulong>? BucketCounts { get; set; }
    public DecimalStatistics? Decimal { get; set; }
    public DateStatistics? Date { get; set; }
    public long? BinarySum { get; set; }
    public TimestampStatistics? Timestamp { get; set; }

    public static ColumnStatistics Parse(ReadOnlySpan<byte> bytes)
    {
        var s = new ColumnStatistics();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: s.NumberOfValues = r.ReadVarint(); break;
                case 2: s.Int = ParseInt(r.ReadBytes()); break;
                case 3: s.Double = ParseDouble(r.ReadBytes()); break;
                case 4: s.String = ParseString(r.ReadBytes()); break;
                case 5: s.BucketCounts = ParseBucket(r.ReadBytes()); break;
                case 6: s.Decimal = ParseDecimal(r.ReadBytes()); break;
                case 7: s.Date = ParseDate(r.ReadBytes()); break;
                case 8: s.BinarySum = ParseBinary(r.ReadBytes()); break;
                case 9: s.Timestamp = ParseTimestamp(r.ReadBytes()); break;
                case 10: s.HasNull = r.ReadBool(); break;
                case 11: s.BytesOnDisk = r.ReadVarint(); break;
                default: r.Skip(wire); break;
            }
        }

        return s;
    }

    private static IntegerStatistics ParseInt(ReadOnlySpan<byte> bytes)
    {
        var s = new IntegerStatistics();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: s.Minimum = r.ReadSInt64(); break;
                case 2: s.Maximum = r.ReadSInt64(); break;
                case 3: s.Sum = r.ReadSInt64(); break;
                default: r.Skip(wire); break;
            }
        }

        return s;
    }

    private static DoubleStatistics ParseDouble(ReadOnlySpan<byte> bytes)
    {
        var s = new DoubleStatistics();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1 when wire == ProtoReader.Fixed64: s.Minimum = r.ReadDouble(); break;
                case 2 when wire == ProtoReader.Fixed64: s.Maximum = r.ReadDouble(); break;
                case 3 when wire == ProtoReader.Fixed64: s.Sum = r.ReadDouble(); break;
                default: r.Skip(wire); break;
            }
        }

        return s;
    }

    private static StringStatistics ParseString(ReadOnlySpan<byte> bytes)
    {
        var s = new StringStatistics();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: s.Minimum = r.ReadString(); break;
                case 2: s.Maximum = r.ReadString(); break;
                case 3: s.Sum = r.ReadSInt64(); break;
                case 4: s.LowerBound = r.ReadString(); break;
                case 5: s.UpperBound = r.ReadString(); break;
                default: r.Skip(wire); break;
            }
        }

        return s;
    }

    private static List<ulong> ParseBucket(ReadOnlySpan<byte> bytes)
    {
        var counts = new List<ulong>();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            if (field == 1)
            {
                r.ReadRepeatedVarint(wire, counts);
            }
            else
            {
                r.Skip(wire);
            }
        }

        return counts;
    }

    private static DecimalStatistics ParseDecimal(ReadOnlySpan<byte> bytes)
    {
        var s = new DecimalStatistics();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: s.Minimum = r.ReadString(); break;
                case 2: s.Maximum = r.ReadString(); break;
                case 3: s.Sum = r.ReadString(); break;
                default: r.Skip(wire); break;
            }
        }

        return s;
    }

    private static DateStatistics ParseDate(ReadOnlySpan<byte> bytes)
    {
        var s = new DateStatistics();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: s.Minimum = r.ReadSInt32(); break;
                case 2: s.Maximum = r.ReadSInt32(); break;
                default: r.Skip(wire); break;
            }
        }

        return s;
    }

    private static TimestampStatistics ParseTimestamp(ReadOnlySpan<byte> bytes)
    {
        var s = new TimestampStatistics();
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            switch (field)
            {
                case 1: s.Minimum = r.ReadSInt64(); break;
                case 2: s.Maximum = r.ReadSInt64(); break;
                case 3: s.MinimumUtc = r.ReadSInt64(); break;
                case 4: s.MaximumUtc = r.ReadSInt64(); break;
                case 5: s.MinimumNanos = r.ReadInt32(); break;
                case 6: s.MaximumNanos = r.ReadInt32(); break;
                default: r.Skip(wire); break;
            }
        }

        return s;
    }

    private static long? ParseBinary(ReadOnlySpan<byte> bytes)
    {
        long? sum = null;
        var r = new ProtoReader(bytes);
        while (r.Next(out var field, out var wire))
        {
            if (field == 1)
            {
                sum = r.ReadSInt64();
            }
            else
            {
                r.Skip(wire);
            }
        }

        return sum;
    }

    public void Write(ProtoWriter w)
    {
        if (NumberOfValues is { } n)
        {
            w.UInt64(1, n);
        }

        if (Int is { } i)
        {
            w.Message(2, m =>
            {
                if (i.Minimum is { } min)
                {
                    m.SInt64(1, min);
                }

                if (i.Maximum is { } max)
                {
                    m.SInt64(2, max);
                }

                if (i.Sum is { } sum)
                {
                    m.SInt64(3, sum);
                }
            });
        }

        if (Double is { } d)
        {
            w.Message(3, m =>
            {
                if (d.Minimum is { } min)
                {
                    m.Double(1, min);
                }

                if (d.Maximum is { } max)
                {
                    m.Double(2, max);
                }

                if (d.Sum is { } sum)
                {
                    m.Double(3, sum);
                }
            });
        }

        if (String is { } s)
        {
            w.Message(4, m =>
            {
                if (s.Minimum is not null)
                {
                    m.String(1, s.Minimum);
                }

                if (s.Maximum is not null)
                {
                    m.String(2, s.Maximum);
                }

                if (s.Sum is { } sum)
                {
                    m.SInt64(3, sum);
                }
            });
        }

        if (BucketCounts is { } b)
        {
            w.Message(5, m => m.PackedVarints(1, b));
        }

        if (Decimal is { } dec)
        {
            w.Message(6, m =>
            {
                if (dec.Minimum is not null)
                {
                    m.String(1, dec.Minimum);
                }

                if (dec.Maximum is not null)
                {
                    m.String(2, dec.Maximum);
                }

                if (dec.Sum is not null)
                {
                    m.String(3, dec.Sum);
                }
            });
        }

        if (Date is { } date)
        {
            w.Message(7, m =>
            {
                if (date.Minimum is { } min)
                {
                    m.SInt64(1, min);
                }

                if (date.Maximum is { } max)
                {
                    m.SInt64(2, max);
                }
            });
        }

        if (BinarySum is { } bsum)
        {
            w.Message(8, m => m.SInt64(1, bsum));
        }

        if (Timestamp is { } ts)
        {
            w.Message(9, m =>
            {
                if (ts.Minimum is { } min)
                {
                    m.SInt64(1, min);
                }

                if (ts.Maximum is { } max)
                {
                    m.SInt64(2, max);
                }

                if (ts.MinimumUtc is { } minUtc)
                {
                    m.SInt64(3, minUtc);
                }

                if (ts.MaximumUtc is { } maxUtc)
                {
                    m.SInt64(4, maxUtc);
                }

                if (ts.MinimumNanos is { } minNanos)
                {
                    m.UInt64(5, (ulong)minNanos);
                }

                if (ts.MaximumNanos is { } maxNanos)
                {
                    m.UInt64(6, (ulong)maxNanos);
                }
            });
        }

        if (HasNull is { } hn)
        {
            w.Bool(10, hn);
        }

        if (BytesOnDisk is { } bod)
        {
            w.UInt64(11, bod);
        }
    }
}
