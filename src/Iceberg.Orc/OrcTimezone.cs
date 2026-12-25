using System.Collections.Concurrent;
using NodaTime;
using NodaTime.TimeZones;

namespace Iceberg.Orc;

/// <summary>
/// The writer time zone of a stripe. ORC <c>timestamp</c> (wall-clock) values are stored as seconds since
/// 2015-01-01 00:00:00 in the writer's zone; reading them as UTC wall-clock values adds the zone's offset.
/// </summary>
internal sealed class OrcTimezone
{
    /// <summary>2015-01-01 00:00:00 UTC in seconds since the Unix epoch.</summary>
    public const long OrcEpochSeconds = 1_420_070_400L;

    private static readonly ConcurrentDictionary<string, OrcTimezone> Cache = new(StringComparer.Ordinal);
    private static readonly long MinSeconds = DateTimeOffset.MinValue.ToUnixTimeSeconds();
    private static readonly long MaxSeconds = DateTimeOffset.MaxValue.ToUnixTimeSeconds();

    private readonly DateTimeZone? _zone;

    private OrcTimezone(DateTimeZone? zone)
    {
        _zone = zone;
        if (zone is null)
        {
            EpochSeconds = OrcEpochSeconds;
        }
        else
        {
            var local = new LocalDateTime(2015, 1, 1, 0, 0);
            EpochSeconds = zone.AtLeniently(local).ToInstant().ToUnixTimeSeconds();
        }
    }

    public static OrcTimezone Utc { get; } = new(null);

    public bool IsUtc => _zone is null;

    /// <summary>2015-01-01 00:00:00 local time in the writer zone, as Unix seconds.</summary>
    public long EpochSeconds { get; }

    public static OrcTimezone ForName(string? name)
    {
        if (string.IsNullOrEmpty(name) || IsUtcName(name))
        {
            return Utc;
        }

        return Cache.GetOrAdd(name, n =>
        {
            try
            {
                var zone = Find(n);
                return zone.MinOffset == Offset.Zero && zone.MaxOffset == Offset.Zero
                    ? Utc
                    : new OrcTimezone(zone);
            }
            catch (Exception e) when (e is TimeZoneNotFoundException or InvalidTimeZoneException)
            {
                throw new InvalidDataException($"ORC stripe uses unknown writer time zone '{n}'", e);
            }
        });
    }

    private static DateTimeZone Find(string name)
    {
        // Windows registry rules extrapolate modern DST into historical ORC timestamps.
        var zones = DateTimeZoneProviders.Tzdb;
        var zone = zones.GetZoneOrNull(name);
        if (zone is null && TimezoneAliases.Links.TryGetValue(name, out var target))
        {
            zone = zones.GetZoneOrNull(target);
        }

        return zone ?? BclDateTimeZone.FromTimeZoneInfo(TimeZoneInfo.FindSystemTimeZoneById(name));
    }

    private static bool IsUtcName(string name) =>
        name is "UTC" or "GMT" or "Z" or "Etc/UTC" or "Etc/GMT" or "Etc/Universal" or "Etc/Zulu" or "Universal" or "Zulu" or "UCT" or "Etc/UCT" or "GMT0" or "Etc/GMT0" or "Etc/GMT+0" or "Etc/GMT-0";

    /// <summary>Converts the instant <paramref name="seconds"/> to the wall-clock time in this zone, as UTC-based seconds.</summary>
    public long ToWallClock(long seconds)
    {
        if (_zone is null)
        {
            return seconds;
        }

        var clamped = Math.Clamp(seconds, MinSeconds, MaxSeconds);
        return seconds + _zone.GetUtcOffset(Instant.FromUnixTimeSeconds(clamped)).Seconds;
    }
}
