using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class RelocationBehaviorConformanceTests
{
    [Fact]
    public async Task Prepared_spot_restores_next_attempt_at_the_same_target()
    {
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseTargetLifecycle.TrySetResult();
        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: true,
            relocateSpots: true
        );
        var created = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("attempt-spot", RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Timeout(TimeSpan.FromSeconds(5))
            .Async();
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: true,
            relocateSpots: true
        );
        var authorityStore = source.Runtime.Registration.Locations.ResolveStore()!;
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(created.Spot.SpotId);
        var snapshot = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await authorityStore.ReadAuthorityAsync(key))
            .Snapshot;
        var targetNode = target.Runtime.GetSpotNodeRuntime(RelocationBehaviorHost.MeshName);
        var targetStatus = targetNode.Node.MeshStatus();
        var targetOwner = target.Runtime.LocationLifecycle!.OwnerToken;
        var participant = new ZLinkAggregateParticipant(
            key,
            snapshot.StoreVersion,
            ZLinkAuthorityGenerationTransition.NewOwner,
            snapshot.Payload,
            ReadOnlyMemory<byte>.Empty
        );
        var state = new ZLinkRelocationParticipantEnvelope(
            key,
            ZLinkPlacementObjectKind.UserSpot,
            snapshot.ObjectGeneration,
            snapshot.AuthorityOwnerGeneration,
            ReadOnlyMemory<byte>.Empty,
            [],
            []
        );
        var digest = new byte[32];
        var fence = ZLinkAggregateInventory.RelocationFence(Guid.NewGuid());
        var envelope = new ZLinkRelocationEnvelope(
            fence.AggregateId,
            fence.AggregateGeneration,
            digest,
            [state]
        );
        var sourceFence = new ZLinkAuthorityRelocation.CoordinatorFence(
            source.LocalNodeRid.ToHex(),
            snapshot.Allocation.DescriptorLifecycleGeneration,
            snapshot.OwnerId,
            (ulong)snapshot.OwnerLeaseGeneration,
            snapshot.StoreVersion
        );
        var prepared = new ZLinkAuthorityRelocation(
            fence.AggregateId,
            Pb.RelocationPhase.Prepared,
            sourceFence.Identity,
            new(
                target.LocalNodeRid.ToHex(),
                targetStatus.LifecycleGeneration,
                targetOwner.OwnerId,
                (ulong)targetOwner.LeaseGeneration,
                1
            ),
            sourceFence,
            Convert.ToHexString(digest).ToLowerInvariant(),
            1
        );
        var targetDescriptor = new ZLinkMeshNodeDescriptorKey(
            RelocationBehaviorHost.MeshName,
            target.LocalNodeRid
        );
        Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await authorityStore.PrepareAggregateAsync(
                new(
                    fence.AggregateId,
                    fence.AggregateGeneration,
                    [participant],
                    digest,
                    targetDescriptor,
                    targetStatus.LifecycleGeneration,
                    snapshot.Allocation.Capacity,
                    targetOwner
                )
                {
                    Relocation = prepared,
                }
            )
        );
        var request = new ZLinkCanonicalSpotStageContext(
            fence.AggregateId,
            fence.AggregateGeneration,
            1,
            RelocationBehaviorHost.MeshName,
            sourceFence.NodeRid,
            sourceFence.NodeGeneration,
            sourceFence.OwnerId,
            sourceFence.OwnerLeaseGeneration,
            prepared.Target!.NodeRid,
            prepared.Target.NodeGeneration,
            prepared.Target.OwnerId,
            prepared.Target.OwnerLeaseGeneration,
            created.Spot.SpotId,
            RelocationBehaviorHost.SpotType,
            false,
            "unused-root",
            0,
            [],
            sourceFence.ExpectedStoreVersion
        );
        var coordinator = target.Services.GetRequiredService<ZLinkSpotRetireTargetRuntime>();
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        try
        {
            Assert.True(
                await coordinator.StageInboundAsync(
                    request,
                    envelope,
                    source.LocalNodeRid,
                    deadline.Token
                )
            );
            var next = request with { TargetAttemptGeneration = 2 };
            Assert.True(
                await coordinator.StageInboundAsync(
                    next,
                    envelope,
                    source.LocalNodeRid,
                    deadline.Token
                )
            );
            Assert.True(
                await coordinator.StageInboundAsync(
                    next,
                    envelope,
                    source.LocalNodeRid,
                    deadline.Token
                )
            );
            Assert.False(
                await coordinator.StageInboundAsync(
                    request,
                    envelope,
                    source.LocalNodeRid,
                    deadline.Token
                )
            );
            var replaced = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await authorityStore.ReadAuthorityAsync(key, deadline.Token)
                )
                .Snapshot;
            Assert.Equal(2UL, replaced.Relocation?.Target?.AttemptGeneration);
            Assert.Equal(snapshot.OwnerId, replaced.OwnerId);
            Assert.Equal(2, trace.Events.Count(item => item == "targetRestoreStarted"));
            Assert.Equal(1, coordinator.ActiveStageCount);
        }
        finally
        {
            await target.Runtime.ForceStopAsync(CancellationToken.None);
            _ = await authorityStore.AbortAggregateAsync(fence);
        }
    }
}
