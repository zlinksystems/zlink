using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    /// <summary>
    /// Location runtime §5.1: a Spot that cannot open after its Ready commit is discarded like any
    /// other one, with its tracking record, its native Spot and its authority.
    /// </summary>
    [Fact]
    public async Task A_user_spot_that_fails_to_open_leaves_nothing_behind()
    {
        const string spotId = "failed-publication";
        var attachFailure = new InvalidOperationException("The native dispatch is gone.");
        var native = new CapturingSpot { DispatchAttached = () => throw attachFailure };
        var node = new CapturingSpotNode { CreatedSpotFactory = () => native };
        IZLinkLocationRepository store = null!;
        ZLinkLocationRuntime locations = null!;
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(BlockingCreateSpot),
            blockingCreateProbe: new BlockingSpotCreateProbe
            {
                Create = static _ => ValueTask.FromResult(ZLinkSpotCreateResponse.Accept()),
            },
            locationStoreCapture: repository => store = repository,
            locationRuntimeCapture: captured => locations = captured
        );
        try
        {
            var descriptor = Assert.Single(
                (await store.ListMeshNodesAsync("entry", default)).Items
            );
            var stableType = typeof(BlockingCreateSpot).FullName!;
            var committed = Assert.IsType<ZLinkAuthoritySnapshot>(
                await AuthorityLocationTestFixture.PublishSpotAsync(
                    store,
                    InMemoryLocationStoreTests.Spot(descriptor.OwnerId, spotId) with
                    {
                        MeshName = "entry",
                        SpotType = stableType,
                        OwnerNodeRid = node.RoutingId,
                        OwnerNodeGeneration = descriptor.LifecycleGeneration,
                    }
                )
            );
            var catalog = runtime.GetSpotNodeRuntime("entry").Catalog;
            var prepared = await catalog.PrepareReservedAsync(
                typeof(BlockingCreateSpot),
                spotId,
                committed.ObjectGeneration,
                committed.AuthorityOwnerGeneration,
                ZLinkMessage.Empty,
                CancellationToken.None
            );

            var failure = await Record.ExceptionAsync(async () =>
                await catalog.PublishReservedAsync(prepared, stableType, committed)
            );
            Assert.NotNull(failure);
            await locations.RenewOwnerLeaseOnceAsync();

            Assert.Empty(catalog.Spots);
            Assert.Equal(1, native.DisposeCount);
            Assert.Null(
                await runtime.LocationLifecycle!.SpotLocations.GetTrackedGenerationAsync(
                    ZLinkSpotId.FromBoundary(spotId, nameof(spotId))
                )
            );
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                await store.ReadAuthorityAsync(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
                )
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }
}
