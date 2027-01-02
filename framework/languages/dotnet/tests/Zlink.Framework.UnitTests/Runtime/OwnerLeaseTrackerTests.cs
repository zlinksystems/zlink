using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed class OwnerLeaseTrackerTests
{
    [Fact]
    public async Task Lease_Liveness_Uses_Confirmed_Store_Time_Never_Local_Clock()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationRepository(time);
        var owner = await store.ClaimLiveOwnerAsync("owner-a", TimeSpan.FromSeconds(15));
        var confirmedStoreTime = time.GetUtcNow();

        var options = new ZLinkLocationOptions { PollingInterval = TimeSpan.FromMinutes(10) };
        var tracker = new ZLinkOwnerLeaseTracker(store, options, time);
        tracker.BindStoreTimeObserver(expiry => confirmedStoreTime >= expiry);

        Assert.True(await tracker.IsOwnerLiveAsync("owner-a"));
        Assert.True(tracker.IsObservedTokenUnexpired(owner));

        // Neither wall-clock nor monotonic jumps expire a remembered token (Location runtime §4.1).
        time.AdvanceWallClockOnly(TimeSpan.FromHours(1));
        time.AdvanceMonotonicOnly(TimeSpan.FromSeconds(30));
        Assert.True(await tracker.IsOwnerLiveAsync("owner-a"));
        Assert.True(tracker.IsObservedTokenUnexpired(owner));

        // Only confirmed Store time reaching ExpiresAt expires it.
        confirmedStoreTime += TimeSpan.FromSeconds(15);
        Assert.False(tracker.IsObservedTokenUnexpired(owner));
        Assert.False(await tracker.IsOwnerTokenLiveAsync(owner));
    }

    [Fact]
    public async Task Snapshot_Staleness_Is_Bounded_By_The_Polling_Interval()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationRepository(time);
        var owner = await store.ClaimLiveOwnerAsync("owner-a", TimeSpan.FromMinutes(5));
        var options = new ZLinkLocationOptions { PollingInterval = TimeSpan.FromSeconds(1) };
        var tracker = new ZLinkOwnerLeaseTracker(store, options, time);
        Assert.True(await tracker.IsOwnerLiveAsync("owner-a"));

        // PollingInterval only controls when to re-read.
        Assert.Equal(
            ZLinkOwnerLeaseReleaseResult.Released,
            await store.ReleaseOwnerLeaseAsync(owner)
        );
        Assert.True(await tracker.IsOwnerLiveAsync("owner-a"));

        time.Advance(TimeSpan.FromSeconds(1));
        Assert.False(await tracker.IsOwnerLiveAsync("owner-a"));
    }

    [Fact]
    public async Task ForgetStore_Drops_Remembered_Token_Expiries()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationRepository(time);
        var owner = await store.ClaimLiveOwnerAsync("owner-a", TimeSpan.FromSeconds(15));
        var tracker = new ZLinkOwnerLeaseTracker(store, new ZLinkLocationOptions(), time);

        Assert.True(await tracker.IsOwnerTokenLiveAsync(owner));
        Assert.True(tracker.IsObservedTokenUnexpired(owner));

        tracker.ForgetStore();
        Assert.False(tracker.IsObservedTokenUnexpired(owner));
    }
}
