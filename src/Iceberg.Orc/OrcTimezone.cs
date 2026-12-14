using System.Collections.Concurrent;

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

    private readonly TimeZoneInfo? _zone;

    private OrcTimezone(TimeZoneInfo? zone)
    {
        _zone = zone;
        if (zone is null)
        {
            EpochSeconds = OrcEpochSeconds;
        }
        else
        {
            var local = new DateTime(2015, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);
            EpochSeconds = OrcEpochSeconds - (long)zone.GetUtcOffset(local).TotalSeconds;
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
                return zone.BaseUtcOffset == TimeSpan.Zero && !zone.SupportsDaylightSavingTime && zone.GetAdjustmentRules().Length == 0
                    ? Utc
                    : new OrcTimezone(zone);
            }
            catch (Exception e) when (e is TimeZoneNotFoundException or InvalidTimeZoneException)
            {
                throw new InvalidDataException($"ORC stripe uses unknown writer time zone '{n}'", e);
            }
        });
    }

    private static TimeZoneInfo Find(string name)
    {
        if (TimeZoneInfo.TryFindSystemTimeZoneById(name, out var zone))
        {
            return zone;
        }

        // Legacy link names (US/Pacific, Asia/Calcutta, ...) may not be installed; resolve them to the zone they alias.
        if (TimezoneAliases.Links.TryGetValue(name, out var target))
        {
            return IsUtcName(target) ? TimeZoneInfo.Utc : TimeZoneInfo.FindSystemTimeZoneById(target);
        }

        return TimeZoneInfo.FindSystemTimeZoneById(name);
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
        return seconds + (long)_zone.GetUtcOffset(DateTimeOffset.FromUnixTimeSeconds(clamped)).TotalSeconds;
    }
}
