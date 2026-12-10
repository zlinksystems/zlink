using StackExchange.Redis;
using static Zlink.Framework.Internal.ZLinkLocationStoreLimits;

namespace Zlink.Framework.Locations.Redis;

internal static class RedisStoreClock
{
    internal const string InvalidRetention = "invalid-retention";

    internal const string ReadNow = """
        local time = redis.call('TIME')
        local nowMs = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)

        """;

    internal static readonly string RetentionExpiry = $$"""
        local function retentionExpiry(nowMs, retentionMs)
            if retentionMs > {{MaximumUnixTimeMilliseconds}} - nowMs then return nil end
            return nowMs + retentionMs
        end

        """;

    internal static string ValidateOutcome(RedisResult outcome)
    {
        var token = (string)outcome!;
        if (token == InvalidRetention)
            throw new ArgumentException("Store expiry exceeds its range.", "retention");
        return token;
    }
}
