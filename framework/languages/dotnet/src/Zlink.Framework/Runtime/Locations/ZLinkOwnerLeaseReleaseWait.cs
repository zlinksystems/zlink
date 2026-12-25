using System.Collections.Concurrent;

namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// Measures the release wait (Location runtime §6.1). The local monotonic clock and the Store time
/// of the response must both advance by the wait.
/// </summary>
internal sealed class ZLinkOwnerLeaseReleaseWait(TimeProvider timeProvider, TimeSpan duration)
{
    // An invalid token never becomes valid again, so its first observation is never replaced.
    private readonly ConcurrentDictionary<ZLinkLocationOwnerToken, Observation> _invalidSince =
        new();

    internal int Count => _invalidSince.Count;

    /// <summary>The caller read at <paramref name="storeNow"/> that the token is invalid.</summary>
    internal bool HasElapsed(ZLinkLocationOwnerToken owner, DateTimeOffset storeNow) =>
        HasElapsed(Observe(owner, storeNow), TimeSpan.Zero, storeNow);

    internal Observation Observe(ZLinkLocationOwnerToken owner, DateTimeOffset storeNow) =>
        _invalidSince.GetOrAdd(
            owner,
            static (_, arg) => arg.Wait.Start(arg.StoreNow),
            (Wait: this, StoreNow: storeNow)
        );

    internal Observation Start(DateTimeOffset storeNow) =>
        new(timeProvider.GetTimestamp(), storeNow);

    /// <summary>Whether both clocks advanced by <paramref name="before"/> and then the wait.</summary>
    internal bool HasElapsed(Observation since, TimeSpan before, DateTimeOffset storeNow)
    {
        var wait = before + duration;
        return storeNow - since.StoreNow >= wait
            && timeProvider.GetElapsedTime(since.Timestamp) >= wait;
    }

    /// <summary>Observations of one Store say nothing about the leases of another.</summary>
    internal void ForgetStore() => _invalidSince.Clear();

    internal readonly record struct Observation(long Timestamp, DateTimeOffset StoreNow);
}
