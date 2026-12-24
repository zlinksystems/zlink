using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

internal static class OwnerLeaseTestSupport
{
    /// <summary>
    /// Stores a live owner lease and returns the condition that a batch of its host carries.
    /// </summary>
    internal static async ValueTask<ZLinkStoreCondition.Value> HoldOwnerLeaseAsync(
        this IZLinkLocationStore store
    )
    {
        var key = ZLinkProviderLocationRepository.OwnerKey("writer");
        var lease = ZLinkProviderLocationRepository.EncodeOwnerLeaseRecordForGoldenTest(
            "writer",
            1
        );
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new([], [new ZLinkStoreMutation.Put(key, lease, TimeSpan.FromMinutes(5))])
            )
        );
        return new(key, lease);
    }

    internal static async ValueTask<ZLinkLocationOwnerToken> ClaimLiveOwnerAsync(
        this IZLinkLocationRepository store,
        string ownerId,
        TimeSpan leaseTtl
    )
    {
        var claimed = Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
            await store.ClaimOwnerLeaseAsync(ownerId, leaseTtl)
        );
        var read = Assert.IsType<ZLinkOwnerLeaseReadResult.Found>(
            await store.ReadOwnerLeaseAsync(ownerId)
        );
        Assert.Equal(claimed.Token, read.Token);
        return read.Token;
    }

    internal static async ValueTask<ZLinkLocationOwnerToken> RenewLiveOwnerAsync(
        this IZLinkLocationRepository store,
        string ownerId,
        TimeSpan leaseTtl
    )
    {
        var before = Assert.IsType<ZLinkOwnerLeaseReadResult.Found>(
            await store.ReadOwnerLeaseAsync(ownerId)
        );
        Assert.IsType<ZLinkOwnerLeaseRenewResult.Renewed>(
            await store.RenewOwnerLeaseAsync(before.Token, leaseTtl)
        );
        var after = Assert.IsType<ZLinkOwnerLeaseReadResult.Found>(
            await store.ReadOwnerLeaseAsync(ownerId)
        );
        Assert.Equal(before.Token, after.Token);
        return after.Token;
    }
}
