using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class RelocationBehaviorConformanceTests
{
    [Fact]
    public async Task PerActor_User_Spot_follows_host_relocation_order()
    {
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var targetMemberState = -1;
        trace.OnTargetWork = (actor, request) =>
        {
            Assert.Equal("saved", request.Marker);
            targetMemberState = actor.State;
        };
        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        const string spotId = "per-actor-host-relocation";
        var actorId = $"member-{Guid.NewGuid():N}";
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: true,
            relocateSpots: true,
            userSpotExecutionMode: ZLinkUserSpotExecutionMode.PerActor
        );
        await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(spotId))
            .Async<BehaviorAck>();
        await trace.WaitAsync("publicJoinCompleted");
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
            Assert.Single(trace.JoinCompletions).Completion
        );

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: true,
            relocateSpots: true,
            userSpotExecutionMode: ZLinkUserSpotExecutionMode.PerActor
        );
        await WaitUntilAsync(() =>
            source
                .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                .Node.Status()
                .ActivePeerCount == 1
            && target
                .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                .Node.Status()
                .ActivePeerCount == 1
        );

        var result = await source
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .RelocateAsync(
                new ZLinkFrameworkRelocationOptions
                {
                    Mode = ZLinkFrameworkRelocationMode.PlannedMaintenance,
                    Deadline = TimeSpan.FromSeconds(30),
                }
            );

        Assert.Equal(ZLinkFrameworkRelocationOutcome.Relocated, result.Outcome);
        var memberResponse = await target
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BehaviorWork("saved"))
            .Async<BehaviorAck>();
        Assert.Equal("saved", memberResponse.Marker);
        Assert.Equal(7, targetMemberState);
        Assert.Equal(["saved"], trace.DeliveredMarkers);
        var authority = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await new ZLinkProviderLocationRepository(store).ReadAuthorityAsync(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
            )
        );
        Assert.True(
            ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                authority.Snapshot.Payload.Span,
                out var membership
            )
        );
        Assert.Equal(spotId, membership.CurrentSpotId);
        Assert.Equal(ZLinkSpotKind.User, membership.CurrentSpotKind);
        Assert.Equal(target.LocalNodeRid, membership.NodeRid);
    }

    [Fact]
    public async Task CanonicalTargetStagingRejectsAnOmittedSpotMember()
    {
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseJoinHandler.TrySetResult();
        trace.ReleaseTargetLifecycle.TrySetResult();
        trace.ReleaseSourceLeave.TrySetResult();
        var store = new ZLinkInMemoryProviderLocationStore();
        var roots = new SynchronizedRelocationStore();
        var spotId = $"spot-{Guid.NewGuid():N}";
        var actorId = $"member-{Guid.NewGuid():N}";
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: true,
            relocateSpots: true
        );
        await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(spotId))
            .Async<BehaviorAck>();
        await trace.WaitAsync("publicJoinCompleted");

        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: true,
            relocateSpots: true
        );
        await WaitUntilAsync(() =>
            source
                .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                .Node.Status()
                .ActivePeerCount == 1
            && target
                .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
                .Node.Status()
                .ActivePeerCount == 1
        );

        var repository = new ZLinkProviderLocationRepository(store);
        var spotSnapshot = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
                )
            )
            .Snapshot;
        var actorSnapshot = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
                )
            )
            .Snapshot;
        var root = new ZLinkRelocationParticipantEnvelope(
            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId),
            ZLinkPlacementObjectKind.UserSpot,
            spotSnapshot.ObjectGeneration,
            spotSnapshot.AuthorityOwnerGeneration,
            BitConverter.GetBytes(0),
            [],
            []
        );
        var member = new ZLinkRelocationParticipantEnvelope(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId),
            ZLinkPlacementObjectKind.Actor,
            actorSnapshot.ObjectGeneration,
            actorSnapshot.AuthorityOwnerGeneration,
            BitConverter.GetBytes(1),
            [],
            []
        );
        var aggregateId = Guid.NewGuid();
        var rootPublication = new ZLinkAggregateRelocationParticipant(
            root,
            spotSnapshot.StoreVersion,
            ZLinkAuthorityGenerationTransition.NewOwner,
            spotSnapshot.Payload,
            ReadOnlyMemory<byte>.Empty
        );
        var memberPublication = new ZLinkAggregateRelocationParticipant(
            member,
            actorSnapshot.StoreVersion,
            ZLinkAuthorityGenerationTransition.NewOwner,
            actorSnapshot.Payload,
            ReadOnlyMemory<byte>.Empty
        );
        var rootInventory = new ZLinkRelocationEnvelope(
            aggregateId,
            1,
            ZLinkAggregateInventoryDigest.Compute([rootPublication]),
            [root]
        );
        var completeInventory = new ZLinkRelocationEnvelope(
            aggregateId,
            1,
            ZLinkAggregateInventoryDigest.Compute([rootPublication, memberPublication]),
            [root, member]
        );
        var rootEnvelope = ZLinkCanonicalSpotRelocationWriter.CreateInitial(
            rootInventory,
            spotId,
            RelocationBehaviorHost.SpotType,
            target.LocalNodeRid,
            1
        );
        var completeEnvelope = ZLinkCanonicalSpotRelocationWriter.CreateInitial(
            completeInventory,
            spotId,
            RelocationBehaviorHost.SpotType,
            target.LocalNodeRid,
            1
        );
        var sourceOwner = source.Runtime.LocationLifecycle!.OwnerToken;
        var targetOwner = target.Runtime.LocationLifecycle!.OwnerToken;
        var sourceGeneration = source
            .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
            .Node.MeshStatus()
            .LifecycleGeneration;
        var targetGeneration = target
            .Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName)
            .Node.MeshStatus()
            .LifecycleGeneration;
        var prepare = new ZLinkServiceWireCodec.RelocationPrepareRecord(
            new(7, 9),
            ZLinkAuthorityRelocation.FirstAttempt,
            new(
                sourceOwner.OwnerId,
                checked((ulong)sourceOwner.LeaseGeneration),
                source.LocalNodeRid,
                sourceGeneration,
                spotSnapshot.StoreVersion
            ),
            new(
                target.LocalNodeRid,
                targetGeneration,
                targetOwner.OwnerId,
                checked((ulong)targetOwner.LeaseGeneration)
            ),
            (byte)ServiceWireCodec.RelocationRole.Source,
            new(
                (byte)ZLinkPlacementObjectKind.UserSpot,
                string.Empty,
                spotId,
                spotSnapshot.ObjectGeneration,
                spotSnapshot.AuthorityOwnerGeneration
            ),
            source.LocalNodeRid,
            sourceGeneration,
            0,
            0,
            0,
            1,
            checked((ulong)DateTimeOffset.UtcNow.AddMinutes(1).ToUnixTimeMilliseconds())
        );
        var targetRuntime = target.Services.GetRequiredService<ZLinkSpotRetireTargetRuntime>();

        await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(() =>
            targetRuntime
                .StageCanonicalInboundAsync(
                    prepare,
                    rootEnvelope,
                    source.LocalNodeRid,
                    CancellationToken.None
                )
                .AsTask()
        );
        await targetRuntime.StageCanonicalInboundAsync(
            prepare,
            completeEnvelope,
            source.LocalNodeRid,
            CancellationToken.None
        );
    }
}
