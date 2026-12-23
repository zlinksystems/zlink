using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Internal;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed partial class ProviderLocationRepositoryAuthorityTests
{
    [Fact]
    public async Task Canonical_authority_accepts_full_width_node_generation()
    {
        const string actorId = "full-width-node-generation";
        var repository = new ZLinkProviderLocationRepository(
            new ZLinkInMemoryProviderLocationStore()
        );
        var owner = await ClaimAsync(repository, "full-width-owner");
        var descriptor = Descriptor("full-width-node", owner) with
        {
            LifecycleGeneration = 1UL << 63,
        };
        await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation(actorId, descriptor, owner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(request)
        );
        var payload = ActorPayload(actorId, descriptor, owner, ZLinkActorAuthorityState.Ready);
        Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(reserved.Reservation, payload)
        );

        var read = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await repository.ReadAuthorityAsync(request.Key)
        );
        Assert.Equal(payload, read.Snapshot.Payload.ToArray());
        Assert.Equal(
            descriptor.LifecycleGeneration,
            read.Snapshot.Allocation.DescriptorLifecycleGeneration
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PreparedAggregateCommitAllowsTargetLivenessToEnd(bool provider)
    {
        IZLinkLocationRepository repository = provider
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore())
            : new ZLinkInMemoryLocationStore();
        var sourceOwner = await ClaimAsync(repository, "liveness-source");
        var targetOwner = await ClaimAsync(repository, "liveness-target");
        var source = Descriptor("source", sourceOwner);
        var target = Descriptor("target", targetOwner);
        _ = await repository.UpdateMeshNodeAsync(source, ZLinkLocationWriteIntent.NewClaim);
        _ = await repository.UpdateMeshNodeAsync(target, ZLinkLocationWriteIntent.NewClaim);
        var create = Reservation("liveness-actor", source, sourceOwner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(create)
        );
        var created = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(
                reserved.Reservation,
                ActorPayload("liveness-actor", source, sourceOwner, ZLinkActorAuthorityState.Ready)
            )
        );
        var participant = new ZLinkAggregateParticipant(
            create.Key,
            created.Snapshot.StoreVersion,
            ZLinkAuthorityGenerationTransition.NewOwner,
            created.Snapshot.Payload.ToArray(),
            new byte[] { 3 }
        );
        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(
                AggregateRequest([participant], target, targetOwner)
            )
        );

        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(
                    target with
                    {
                        DescriptorRevision = target.DescriptorRevision + 1,
                        State = ZLinkFrameworkRuntimeState.Stopped,
                    },
                    ZLinkLocationWriteIntent.Renew
                )
            ).Status
        );
        Assert.Equal(
            ZLinkAggregateCommitResult.Committed,
            await repository.CommitAggregateAsync(prepared.Fence)
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PreparedAggregateCommitAllowsDescriptorLifecycleChange(bool provider)
    {
        IZLinkLocationRepository repository = provider
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore())
            : new ZLinkInMemoryLocationStore();
        var sourceOwner = await ClaimAsync(repository, "generation-source");
        var targetOwner = await ClaimAsync(repository, "generation-target");
        var source = Descriptor("source", sourceOwner);
        var target = Descriptor("target", targetOwner);
        _ = await repository.UpdateMeshNodeAsync(source, ZLinkLocationWriteIntent.NewClaim);
        _ = await repository.UpdateMeshNodeAsync(target, ZLinkLocationWriteIntent.NewClaim);
        var create = Reservation("generation-actor", source, sourceOwner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(create)
        );
        var created = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(
                reserved.Reservation,
                ActorPayload(
                    "generation-actor",
                    source,
                    sourceOwner,
                    ZLinkActorAuthorityState.Ready
                )
            )
        );
        var participant = new ZLinkAggregateParticipant(
            create.Key,
            created.Snapshot.StoreVersion,
            ZLinkAuthorityGenerationTransition.NewOwner,
            created.Snapshot.Payload.ToArray(),
            new byte[] { 3 }
        );
        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(
                AggregateRequest([participant], target, targetOwner)
            )
        );
        var targetKey = new ZLinkMeshNodeDescriptorKey(target.MeshName, target.Rid);
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            await repository.RemoveMeshNodeAsync(targetKey, targetOwner)
        );
        var replacement = target with { LifecycleGeneration = target.LifecycleGeneration + 1 };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(replacement, ZLinkLocationWriteIntent.NewClaim)
            ).Status
        );

        Assert.Equal(
            ZLinkAggregateCommitResult.Committed,
            await repository.CommitAggregateAsync(prepared.Fence)
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NewOwnerAuthorityCommitAllowsDescriptorLifecycleChange(bool provider)
    {
        IZLinkLocationRepository repository = provider
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore())
            : new ZLinkInMemoryLocationStore();
        var sourceOwner = await ClaimAsync(repository, "direct-generation-source");
        var targetOwner = await ClaimAsync(repository, "direct-generation-target");
        var source = Descriptor("source", sourceOwner);
        var target = Descriptor("target", targetOwner);
        _ = await repository.UpdateMeshNodeAsync(source, ZLinkLocationWriteIntent.NewClaim);
        _ = await repository.UpdateMeshNodeAsync(target, ZLinkLocationWriteIntent.NewClaim);
        var create = Reservation("direct-generation-actor", source, sourceOwner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(create)
        );
        var created = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(reserved.Reservation, new byte[] { 1 })
        );
        var targetKey = new ZLinkMeshNodeDescriptorKey(target.MeshName, target.Rid);
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            await repository.RemoveMeshNodeAsync(targetKey, targetOwner)
        );
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(
                    target with
                    {
                        LifecycleGeneration = target.LifecycleGeneration + 1,
                    },
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );

        var result = await repository.CompareExchangeAuthorityAsync(
            create.Key,
            created.Snapshot.StoreVersion,
            new ZLinkAuthorityMutation.Put(
                new byte[] { 2 },
                ZLinkAuthorityGenerationTransition.NewOwner,
                targetOwner,
                created.Snapshot.Allocation with
                {
                    Descriptor = targetKey,
                    DescriptorLifecycleGeneration = target.LifecycleGeneration,
                }
            )
        );

        var moved = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(result);
        Assert.Equal(targetOwner.OwnerId, moved.Snapshot.OwnerId);
        Assert.Equal(targetKey, moved.Snapshot.Allocation.Descriptor);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NewOwnerCommitConflictsWhenTargetActorCapacityIsFull(bool provider)
    {
        IZLinkLocationRepository repository = provider
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore())
            : new ZLinkInMemoryLocationStore();
        var sourceOwner = await ClaimAsync(repository, "capacity-source");
        var targetOwner = await ClaimAsync(repository, "capacity-target");
        var source = Descriptor("source", sourceOwner, actorLimit: 1);
        var target = Descriptor("target", targetOwner, actorLimit: 1);
        _ = await repository.UpdateMeshNodeAsync(source, ZLinkLocationWriteIntent.NewClaim);
        _ = await repository.UpdateMeshNodeAsync(target, ZLinkLocationWriteIntent.NewClaim);
        var occupant = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(Reservation("capacity-occupant", target, targetOwner))
        );
        _ = await repository.CommitAsync(occupant.Reservation, new byte[] { 1 });
        var actorRequest = Reservation("capacity-moving", source, sourceOwner);
        var reservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(actorRequest)
        );
        var created = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reservation.Reservation, new byte[] { 2 })
            )
            .Snapshot;

        var result = await repository.CompareExchangeAuthorityAsync(
            actorRequest.Key,
            created.StoreVersion,
            new ZLinkAuthorityMutation.Put(
                new byte[] { 3 },
                ZLinkAuthorityGenerationTransition.NewOwner,
                targetOwner,
                created.Allocation with
                {
                    Descriptor = new ZLinkMeshNodeDescriptorKey(target.MeshName, target.Rid),
                    DescriptorLifecycleGeneration = target.LifecycleGeneration,
                },
                created.AuthorityOwnerGeneration + 1
            )
        );

        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Conflict>(result);
        var unchanged = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(actorRequest.Key)
            )
            .Snapshot;
        Assert.Equal(created.StoreVersion, unchanged.StoreVersion);
        Assert.Equal(sourceOwner.OwnerId, unchanged.OwnerId);
        Assert.Equal(source.Rid, unchanged.Allocation.Descriptor.Rid);
        Assert.Equal(created.Allocation, unchanged.Allocation);
        Assert.IsType<ZLinkObjectReserveResult.PlacementCapacityExhausted>(
            await repository.ReserveAsync(
                Reservation("source-capacity-still-full", source, sourceOwner)
            )
        );
        Assert.IsType<ZLinkObjectReserveResult.PlacementCapacityExhausted>(
            await repository.ReserveAsync(Reservation("capacity-still-full", target, targetOwner))
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NewOwnerSameDescriptorCommitPreservesActorCapacity(bool provider)
    {
        IZLinkLocationRepository repository = provider
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore())
            : new ZLinkInMemoryLocationStore();
        var owner = await ClaimAsync(repository, "same-descriptor-owner");
        var descriptor = Descriptor("same", owner, actorLimit: 2);
        _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation("same-descriptor-actor", descriptor, owner);
        var reservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(request)
        );
        var created = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reservation.Reservation, new byte[] { 1 })
            )
            .Snapshot;

        var sameDescriptor = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await repository.CompareExchangeAuthorityAsync(
                request.Key,
                created.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    new byte[] { 2 },
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    owner,
                    created.Allocation,
                    created.AuthorityOwnerGeneration + 1
                )
            )
        );

        Assert.Equal(descriptor.Rid, sameDescriptor.Snapshot.Allocation.Descriptor.Rid);
        _ = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(
                Reservation("same-descriptor-capacity-remaining", descriptor, owner)
            )
        );
        Assert.IsType<ZLinkObjectReserveResult.PlacementCapacityExhausted>(
            await repository.ReserveAsync(
                Reservation("same-descriptor-capacity-exhausted", descriptor, owner)
            )
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RecoveryPreserveReplacesOnlySameOwnerLease(bool provider)
    {
        var time = new ControllableTimeProvider();
        IZLinkLocationRepository repository = provider
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(time))
            : new ZLinkInMemoryLocationStore(time);
        var owner = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await repository.ClaimOwnerLeaseAsync("recovery-owner", TimeSpan.FromSeconds(15))
            )
            .Token;
        var descriptor = Descriptor("source", owner);
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim)
            ).Status
        );
        var reservation = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(Reservation("recovery-actor", descriptor, owner))
            )
            .Reservation;
        var original = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reservation, new byte[] { 1 })
            )
            .Snapshot;
        time.Advance(TimeSpan.FromSeconds(15));
        var replacement = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await repository.ClaimOwnerLeaseAsync(owner.OwnerId, TimeSpan.FromSeconds(15))
            )
            .Token;
        var other = Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await repository.ClaimOwnerLeaseAsync("other-owner", TimeSpan.FromSeconds(15))
            )
            .Token;
        foreach (
            var rejected in new[]
            {
                other,
                owner,
                replacement with
                {
                    LeaseGeneration = replacement.LeaseGeneration + 1,
                },
            }
        )
        {
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Conflict>(
                await repository.CompareExchangeAuthorityAsync(
                    reservation.Key,
                    original.StoreVersion,
                    new ZLinkAuthorityMutation.Put(
                        new byte[] { 2 },
                        ZLinkAuthorityGenerationTransition.Preserve,
                        rejected,
                        null
                    )
                )
            );
            Assert.Equal(
                original.StoreVersion,
                Assert
                    .IsType<ZLinkAuthorityReadResult.Found>(
                        await repository.ReadAuthorityAsync(reservation.Key)
                    )
                    .Snapshot.StoreVersion
            );
        }
        var nextDescriptor = descriptor with
        {
            LeaseGeneration = replacement.LeaseGeneration,
            DescriptorRevision = descriptor.DescriptorRevision + 1,
        };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(nextDescriptor, ZLinkLocationWriteIntent.Renew)
            ).Status
        );
        var stored = Assert
            .IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                await repository.CompareExchangeAuthorityAsync(
                    reservation.Key,
                    original.StoreVersion,
                    new ZLinkAuthorityMutation.Put(
                        new byte[] { 2 },
                        ZLinkAuthorityGenerationTransition.Preserve,
                        replacement,
                        null
                    )
                )
            )
            .Snapshot;
        Assert.Equal(original.OwnerId, stored.OwnerId);
        Assert.Equal(replacement.LeaseGeneration, stored.OwnerLeaseGeneration);
        Assert.Equal(original.ObjectGeneration, stored.ObjectGeneration);
        Assert.Equal(original.AuthorityOwnerGeneration, stored.AuthorityOwnerGeneration);
        Assert.Equal(original.Allocation, stored.Allocation);
        Assert.NotEqual(original.StoreVersion, stored.StoreVersion);
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Conflict>(
            await repository.CompareExchangeAuthorityAsync(
                reservation.Key,
                original.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    new byte[] { 3 },
                    ZLinkAuthorityGenerationTransition.Preserve,
                    replacement,
                    null
                )
            )
        );
        Assert.Equal(
            1,
            Assert
                .Single((await repository.ListMeshNodesAsync("play", default)).Items)
                .Capacity.Actors.Active
        );
    }

    [Theory]
    [InlineData(false, 0)]
    [InlineData(true, 0)]
    [InlineData(false, 1)]
    [InlineData(true, 1)]
    [InlineData(false, 2)]
    [InlineData(true, 2)]
    [InlineData(false, 3)]
    [InlineData(true, 3)]
    [InlineData(false, 4)]
    [InlineData(true, 4)]
    [InlineData(false, 5)]
    [InlineData(true, 5)]
    [InlineData(false, 6)]
    [InlineData(true, 6)]
    [InlineData(false, 7)]
    [InlineData(true, 7)]
    [InlineData(false, 8)]
    [InlineData(true, 8)]
    [InlineData(false, 9)]
    [InlineData(true, 9)]
    [InlineData(false, 10)]
    [InlineData(true, 10)]
    [InlineData(false, 11)]
    [InlineData(true, 11)]
    [InlineData(false, 12)]
    [InlineData(true, 12)]
    [InlineData(false, 13)]
    [InlineData(true, 13)]
    [InlineData(false, 14)]
    [InlineData(true, 14)]
    [InlineData(false, 15)]
    [InlineData(true, 15)]
    [InlineData(false, 16)]
    [InlineData(true, 16)]
    [InlineData(false, 17)]
    [InlineData(true, 17)]
    [InlineData(false, 18)]
    [InlineData(true, 18)]
    [InlineData(false, 19)]
    [InlineData(true, 19)]
    [InlineData(false, 20)]
    [InlineData(true, 20)]
    [InlineData(false, 21)]
    [InlineData(true, 21)]
    public async Task OwnerRecoveryUsesExactAuthorityAndPublicationBarrier(
        bool provider,
        int scenario
    )
    {
        var time = new ControllableTimeProvider();
        var options = new ZLinkLocationOptions { StoreOutageRetention = true };
        var racing = new RecoveryDescriptorRaceStore(new ZLinkInMemoryProviderLocationStore(time));
        IZLinkLocationRepository store = provider
            ? new ZLinkProviderLocationRepository(racing)
            : new ZLinkInMemoryLocationStore(time);
        var observed = new LocationRuntimeTests.OutageLeaseStore(store);
        await using var runtime = new ZLinkLocationRuntime(options, observed, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var owner = runtime.OwnerToken;
        observed.OriginalLease = owner.LeaseGeneration;
        var descriptor = Descriptor("source", owner);
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await runtime.WriteDescriptorAsync(descriptor, ZLinkLocationWriteIntent.NewClaim)
            ).Status
        );
        var reservation = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(
                await store.ReserveAsync(Reservation("recovery", descriptor, owner))
            )
            .Reservation;
        var payload = new ZLinkActorAuthorityPayload(
            ZLinkActorAuthorityState.Ready,
            "player",
            "recovery",
            descriptor.EntrySpotId,
            1,
            ZLinkSpotKind.Entry,
            owner.OwnerId,
            checked((ulong)owner.LeaseGeneration),
            "play",
            descriptor.Rid,
            descriptor.LifecycleGeneration
        );
        var binding = new ZLinkRemoteActorBoundSessionRoute(
            descriptor.Rid,
            RoutingId.From("session"),
            "binding",
            7,
            reservation.ObjectGeneration,
            reservation.AuthorityOwnerGeneration,
            "play",
            descriptor.LifecycleGeneration,
            checked((ulong)owner.LeaseGeneration),
            1,
            99,
            "session-owner",
            23
        );
        ReadOnlyMemory<byte> readyPayload = ZLinkActorAuthorityPayloadCodec.Encode(payload);
        if (scenario == 11)
            readyPayload = ZLinkActorRelocationAuthorityPayloadCodec.Encode(
                new ZLinkActorRelocationAuthorityPayload(
                    Guid.NewGuid(),
                    ZLinkActorRelocationAuthorityPhase.Steady,
                    binding,
                    readyPayload
                )
            );
        var snapshot = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await store.CommitAsync(reservation, readyPayload)
            )
            .Snapshot;
        var resolver = new ZLinkStoreLocationResolvers(
            observed,
            new ZLinkOwnerLeaseTracker(observed, options, time)
        );
        await using var lifecycle = new ZLinkLocationLifecycle(runtime, resolver);
        var actor = new ZLinkActorRuntimeState("recovery");
        actor.BindActorInstance(new Runtime.EntrySpotActorDispatchTests.ProbeActor("recovery"));
        actor.BindNativeActorRef(
            new ZLinkBackendActorRef(descriptor.Rid, "recovery", snapshot.ObjectGeneration)
        );
        var actorInstance = actor.Actor;
        await lifecycle.ActorOwnership.AdoptCommittedActorAuthorityAsync(
            "recovery",
            "player",
            new ActorRef("recovery", snapshot.ObjectGeneration, "play", descriptor.Rid),
            snapshot,
            null
        );
        var executions = new HashSet<object> { actor };
        ZLinkActorRuntimeState? secondActor = null;
        for (
            var index = 0;
            index
                < (
                    scenario == 18 ? 2
                    : scenario == 15 ? 1
                    : 0
                );
            index++
        )
        {
            var secondId = scenario == 15 ? "second" : $"second-{index}";
            var secondReservation = Assert
                .IsType<ZLinkObjectReserveResult.Reserved>(
                    await store.ReserveAsync(Reservation(secondId, descriptor, owner))
                )
                .Reservation;
            var secondSnapshot = Assert
                .IsType<ZLinkObjectCommitResult.Committed>(
                    await store.CommitAsync(
                        secondReservation,
                        ZLinkActorAuthorityPayloadCodec.Encode(payload with { ActorId = secondId })
                    )
                )
                .Snapshot;
            secondActor = new ZLinkActorRuntimeState(secondId);
            secondActor.BindActorInstance(
                new Runtime.EntrySpotActorDispatchTests.ProbeActor(secondId)
            );
            secondActor.BindNativeActorRef(
                new ZLinkBackendActorRef(descriptor.Rid, secondId, secondSnapshot.ObjectGeneration)
            );
            await lifecycle.ActorOwnership.AdoptCommittedActorAuthorityAsync(
                secondId,
                "player",
                new ActorRef(secondId, secondSnapshot.ObjectGeneration, "play", descriptor.Rid),
                secondSnapshot,
                null
            );
            executions.Add(secondActor);
            if (scenario == 15)
                observed.HeldRecoveryAuthority = secondReservation.Key;
        }
        runtime.CaptureExecutions = () => executions;
        runtime.ExecutionsDiscarded += executions =>
        {
            foreach (var execution in executions.OfType<ZLinkActorRuntimeState>())
                execution.FenceRuntimeGeneration();
        };
        var reconciler = new ZLinkAutoConnectReconciler(
            new ZLinkAutoConnectLocal(
                ZLinkLocationAutoConnectType.SpotMesh,
                Zlink.Framework.Runtime.Identifiers.ZLinkMeshName.FromBoundary("play", "mesh"),
                ZLinkLocationRole.Spot,
                descriptor.Rid,
                descriptor.Endpoint
            ),
            descriptor,
            runtime,
            resolver,
            new RecordingAutoConnectExecutor(),
            options,
            time,
            initiallyPublished: true,
            initialStoreGeneration: 1
        );
        runtime.SubmitRecoveryDescriptorsAsync = async token =>
        {
            var publication = await reconciler.SubmitOwnerRecoveryPublicationAsync(token);
            return new Dictionary<ZLinkMeshNodeDescriptorKey, Task<bool>>
            {
                [publication.Key!.Value] = publication.Confirmation,
            };
        };
        time.Advance(TimeSpan.FromSeconds(1));
        observed.Fail = true;
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        var episode = runtime.GetHealthSnapshot().StoreOutage!;
        Assert.Contains(actor, episode.Executions);
        if (scenario is 6 or 7 or 8)
        {
            ZLinkAuthorityMutation mutation = scenario switch
            {
                6 => new ZLinkAuthorityMutation.Delete(),
                7 => new ZLinkAuthorityMutation.Put(
                    snapshot.Payload,
                    ZLinkAuthorityGenerationTransition.Reincarnate,
                    null,
                    null
                ),
                _ => new ZLinkAuthorityMutation.Restore(snapshot.Payload, owner),
            };
            await store.CompareExchangeAuthorityAsync(
                reservation.Key,
                snapshot.StoreVersion,
                mutation
            );
        }
        if (scenario is 10 or 13)
        {
            await store.ReleaseOwnerLeaseAsync(owner);
            if (scenario == 10)
                await store.ClaimOwnerLeaseAsync(owner.OwnerId, options.OwnerLeaseTtl);
        }
        if (scenario == 14)
        {
            await store.RemoveMeshNodeAsync(new(descriptor.MeshName, descriptor.Rid), owner);
            await store.UpdateMeshNodeAsync(
                descriptor with
                {
                    LifecycleGeneration = descriptor.LifecycleGeneration + 1,
                },
                ZLinkLocationWriteIntent.NewClaim
            );
        }
        var recoveryAt =
            scenario == 0 || scenario is 6 or 7 or 8 or 10 or 13 or 14 or 18
                ? TimeSpan.FromSeconds(2)
            : scenario == 2
                ? episode.Lifetime - options.OwnerLeaseRenewTimeout + TimeSpan.FromTicks(1)
            : scenario is 3 or 4 ? episode.Lifetime - options.OwnerLeaseRenewTimeout
            : options.OwnerLeaseTtl + options.OwnerLeaseFencingMargin;
        time.Advance(recoveryAt - TimeSpan.FromSeconds(1));
        observed.Fail = false;
        observed.HoldRecoveryDescriptor = scenario is 1 or 4 or 5 or 19 or 20 or 21;
        observed.HoldDescriptorBeforeApply = scenario is 5 or 19 or 20 or 21;
        observed.HoldRecoveryCas = scenario is 3 or 15;
        observed.RejectRecoveryDescriptor = scenario == 9;
        observed.LoseRecoveryCasReply = scenario == 11;
        observed.LoseRecoveryDescriptorReply = scenario == 12;
        observed.FailRecoveryCasBeforeApplyOnce = scenario is 16 or 17;
        var raced = false;
        if (scenario is 19 or 20 or 21)
        {
            async ValueTask ChangeDescriptorAsync()
            {
                raced = true;
                var republished = observed.RecoveryDescriptor!;
                if (scenario is 20 or 21)
                {
                    Assert.Equal(
                        ZLinkLocationWriteStatus.Stored,
                        await store.RemoveMeshNodeAsync(
                            new(descriptor.MeshName, descriptor.Rid),
                            owner
                        )
                    );
                    if (scenario == 20)
                        republished = republished with
                        {
                            LifecycleGeneration = republished.LifecycleGeneration + 1,
                        };
                    else
                    {
                        var other = Assert
                            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                                await store.ClaimOwnerLeaseAsync(
                                    "descriptor-other",
                                    options.OwnerLeaseTtl
                                )
                            )
                            .Token;
                        republished = republished with
                        {
                            OwnerId = other.OwnerId,
                            LeaseGeneration = other.LeaseGeneration,
                        };
                    }
                }
                Assert.Equal(
                    ZLinkLocationWriteStatus.Stored,
                    (
                        await store.UpdateMeshNodeAsync(
                            republished,
                            scenario == 19
                                ? ZLinkLocationWriteIntent.Renew
                                : ZLinkLocationWriteIntent.NewClaim
                        )
                    ).Status
                );
                observed.ReleaseRecoveryDescriptor.TrySetResult();
            }
            if (provider)
                racing.BeforeAuthorityCommit = ChangeDescriptorAsync;
            else
                observed.BeforeRecoveryCas = ChangeDescriptorAsync;
        }
        observed.MeshListReads = 0;
        var recovery = runtime.RenewOwnerLeaseOnceAsync().AsTask();
        if (scenario is 1 or 4 or 5)
        {
            await observed.RecoveryDescriptorStarted.Task;
            await observed.RecoveryCasStarted.Task;
            Assert.False(runtime.IsExecutionAllowed(actor));
            Assert.Equal(new[] { "descriptor", "cas" }, observed.RecoveryOrder.ToArray());
            if (scenario == 4)
                time.Advance(episode.Lifetime - recoveryAt);
            observed.ReleaseRecoveryDescriptor.TrySetResult();
        }
        if (scenario == 3)
        {
            await observed.RecoveryCasStarted.Task;
            time.Advance(episode.Lifetime - recoveryAt);
            observed.ReleaseRecoveryCas.TrySetResult();
        }
        if (scenario == 15)
        {
            await observed.RecoveryCasHeld.Task;
            for (var step = 0; step < 1000 && !runtime.IsExecutionAllowed(actor); step++)
                await Task.Yield();
            Assert.True(runtime.IsExecutionAllowed(actor));
            Assert.DoesNotContain(actor, episode.Executions);
            Assert.Contains(secondActor!, episode.Executions);
            time.Advance(episode.Lifetime - recoveryAt);
            Assert.False(actor.ContextInvalidated);
            Assert.True(secondActor!.ContextInvalidated);
            observed.ReleaseRecoveryCas.TrySetResult();
        }
        var recoveryResult = await recovery;
        if (scenario == 13)
        {
            Assert.False(recoveryResult);
            Assert.Equal(owner, runtime.OwnerToken);
            Assert.Equal(1, observed.Claims);
            Assert.Equal(0, observed.ReplacementWrites);
            Assert.Same(episode, runtime.GetHealthSnapshot().StoreOutage);
            Assert.Equal(
                episode.LeaseOperationStartedAt,
                runtime.GetHealthSnapshot().StoreOutage!.LeaseOperationStartedAt
            );
            Assert.Equal(episode.Lifetime, runtime.GetHealthSnapshot().StoreOutage!.Lifetime);
            Assert.True(time.GetElapsedTime(episode.LeaseOperationStartedAt) < episode.Lifetime);
            Assert.Same(actorInstance, actor.Actor);
            Assert.False(actor.ContextInvalidated);
            Assert.True(runtime.IsExecutionAllowed(actor));
        }
        if (scenario is 16 or 17)
        {
            Assert.False(actor.ContextInvalidated);
            Assert.False(runtime.IsExecutionAllowed(actor));
            Assert.Equal(1, observed.ReplacementWrites);
            time.Advance(
                scenario == 16
                    ? episode.Lifetime - recoveryAt - options.OwnerLeaseRenewTimeout
                    : episode.Lifetime - recoveryAt
            );
            await runtime.RenewOwnerLeaseOnceAsync();
        }
        if (scenario == 18)
        {
            Assert.Equal(3, executions.Count);
            Assert.Equal(1, observed.MeshListReads);
            Assert.All(executions, item => Assert.True(runtime.IsExecutionAllowed(item)));
        }
        if (scenario is 19 or 20 or 21)
        {
            Assert.True(raced);
            if (provider)
                Assert.Equal(1, racing.InjectedConflicts);
        }
        var expectedRecovery = scenario is 0 or 1 or 5 or 11 or 12 or 15 or 16 or 18 or 19;
        if (scenario != 13)
            Assert.Equal(
                expectedRecovery,
                runtime.IsExecutionAllowed(actor) && !actor.ContextInvalidated
            );
        Assert.Equal(
            scenario is 15 or 16 ? 2
                : scenario is 1 or 3 or 4 or 5 or 11 or 12 or 17 or 19 or 20 or 21 ? 1
                : 0,
            observed.ReplacementWrites
        );
        if (expectedRecovery)
        {
            if (scenario != 15)
                Assert.Null(runtime.GetHealthSnapshot().StoreOutage);
            Assert.NotNull(actor.Actor);
            Assert.Equal(snapshot.ObjectGeneration, actor.NativeActorRef!.Value.Generation);
        }
        if (scenario == 11)
        {
            var current = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await store.ReadAuthorityAsync(reservation.Key)
                )
                .Snapshot;
            Assert.True(
                ZLinkActorRelocationAuthorityPayloadCodec.TryDecode(
                    current.Payload.Span,
                    out var phase
                )
            );
            Assert.Equal(binding, phase.BoundSessionRoute);
            Assert.True(
                ZLinkActorAuthorityPayloadCodec.TryDecode(
                    phase.ApplicationPayload.Span,
                    out var recoveredActor
                )
            );
            Assert.Equal(
                checked((ulong)runtime.OwnerToken.LeaseGeneration),
                recoveredActor.OwnerLeaseGeneration
            );
        }
        if (scenario is 3 or 4)
            Assert.True(actor.ContextInvalidated);
        await actor.InvalidateRuntimeGenerationAfterDispatchesAsync();
        foreach (
            var additional in executions
                .OfType<ZLinkActorRuntimeState>()
                .Where(item => item != actor)
        )
            await additional.InvalidateRuntimeGenerationAfterDispatchesAsync();
    }

    private sealed class RecoveryDescriptorRaceStore(IZLinkLocationStore inner)
        : IZLinkLocationStore
    {
        internal Func<ValueTask>? BeforeAuthorityCommit;
        internal int InjectedConflicts;

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var inject =
                BeforeAuthorityCommit is not null
                && request
                    .Conditions.OfType<ZLinkStoreCondition.Version>()
                    .Any(condition =>
                        condition.Key.Value.StartsWith("mesh-node\0", StringComparison.Ordinal)
                    )
                && request
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .Any(put => put.Key.Value.StartsWith("authority\0", StringComparison.Ordinal));
            if (inject)
            {
                var callback = BeforeAuthorityCommit!;
                BeforeAuthorityCommit = null;
                await callback();
            }
            var result = await inner.WriteAsync(request, cancellationToken);
            if (inject && result is ZLinkStoreWriteResult.Conflict)
                InjectedConflicts++;
            return result;
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    [Fact]
    public async Task OwnerSweepAndAuthorityScanContinuePastAnUnreadableRow()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "scan-owner");
        var descriptor = Descriptor("scan-node", owner);
        await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var unreadable = Reservation("aa-corrupt", descriptor, owner);
        var healthy = Reservation("zz-healthy", descriptor, owner);
        Assert.IsType<ZLinkObjectReserveResult.Reserved>(await repository.ReserveAsync(unreadable));
        Assert.IsType<ZLinkObjectReserveResult.Reserved>(await repository.ReserveAsync(healthy));

        var key = ZLinkProviderLocationRepository.AuthorityMetaKey(unreadable.Key);
        var original = Assert.IsType<ZLinkStoreReadResult.Found>(await provider.ReadAsync(key));
        var corrupt = "{"u8.ToArray();
        var written = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await provider.WriteAsync(
                new(
                    [new ZLinkStoreCondition.Version(key, original.Value.Version)],
                    [new ZLinkStoreMutation.Put(key, corrupt, null)]
                )
            )
        );

        var unreadableFailure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            repository.ReadTypedAuthorityAsync(unreadable.Key).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, unreadableFailure.Kind);
        var page = Assert.IsType<ZLinkAuthorityScanResult.Page>(
            await repository.ListAuthoritiesAsync("", null, 1)
        );
        Assert.Equal(healthy.Key, Assert.Single(page.Value.Items).Key);
        Assert.Equal(1, await repository.RemoveAllByOwnerAsync(owner));
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await repository.ReadAuthorityAsync(healthy.Key)
        );
        var retained = Assert.IsType<ZLinkStoreReadResult.Found>(await provider.ReadAsync(key));
        Assert.Equal(written.PutVersions[key], retained.Value.Version);
        Assert.Equal(corrupt, retained.Value.Bytes.ToArray());
    }

    [Fact]
    public async Task OwnerSweepReleasesEndedLifecycleReservation()
    {
        var repository = new ZLinkProviderLocationRepository(
            new ZLinkInMemoryProviderLocationStore()
        );
        var owner = await ClaimAsync(repository, "sweep-owner");
        var descriptor = Descriptor("sweep-node", owner);
        await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation("sweep-actor", descriptor, owner);
        Assert.IsType<ZLinkObjectReserveResult.Reserved>(await repository.ReserveAsync(request));
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            await repository.RemoveMeshNodeAsync(new(descriptor.MeshName, descriptor.Rid), owner)
        );
        descriptor = descriptor with { LifecycleGeneration = descriptor.LifecycleGeneration + 1 };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim)
            ).Status
        );
        Assert.Equal(
            1,
            Assert
                .Single((await repository.ListMeshNodesAsync("play", default)).Items)
                .Capacity.Actors.Reserved
        );
        Assert.Equal(1, await repository.RemoveAllByOwnerAsync(owner));
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await repository.ReadAuthorityAsync(request.Key)
        );
        var after = Assert.Single((await repository.ListMeshNodesAsync("play", default)).Items);
        Assert.Equal(descriptor.LifecycleGeneration, after.LifecycleGeneration);
        Assert.Equal(0, after.Capacity.Actors.Reserved);
        Assert.Equal(0, await repository.RemoveAllByOwnerAsync(owner));
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task ForceStop2646_Sweep_Deletes_Exact_Authority_And_Preserves_Descriptors(
        bool inMemory,
        bool active
    )
    {
        var time = new ManualTimeProvider();
        IZLinkLocationRepository repository = inMemory
            ? new ZLinkInMemoryLocationStore(time)
            : new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(time));
        var owner = await ClaimAsync(repository, "cleanup-owner");
        var other = await ClaimAsync(repository, "other-owner");
        foreach (var token in new[] { owner, other })
        {
            var descriptor = Descriptor(token == owner ? "source" : "target", token);
            Assert.Equal(
                ZLinkLocationWriteStatus.Stored,
                (
                    await repository.UpdateMeshNodeAsync(
                        descriptor,
                        ZLinkLocationWriteIntent.NewClaim
                    )
                ).Status
            );
            var reserved = Assert
                .IsType<ZLinkObjectReserveResult.Reserved>(
                    await repository.ReserveAsync(Reservation(token.OwnerId, descriptor, token))
                )
                .Reservation;
            if (active)
                Assert.IsType<ZLinkObjectCommitResult.Committed>(
                    await repository.CommitAsync(reserved, new byte[] { 1 })
                );
        }
        Assert.Equal(
            0,
            await repository.RemoveAllByOwnerAsync(owner with { LeaseGeneration = 999 })
        );
        Assert.Equal(1, await repository.RemoveAllByOwnerAsync(owner));
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await repository.ReadAuthorityAsync(ZLinkAuthorityKeyCodec.EncodeActor(owner.OwnerId))
        );
        Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await repository.ReadAuthorityAsync(ZLinkAuthorityKeyCodec.EncodeActor(other.OwnerId))
        );
        Assert.Equal(2, (await repository.ListMeshNodesAsync("play", default)).Items.Count);
        Assert.IsType<ZLinkOwnerLeaseReadResult.Found>(
            await repository.ReadOwnerLeaseAsync(owner.OwnerId)
        );
        Assert.Equal(
            ZLinkOwnerLeaseReleaseResult.Released,
            await repository.ReleaseOwnerLeaseAsync(other)
        );
        var replacement = await ClaimAsync(repository, other.OwnerId);
        Assert.NotEqual(other.LeaseGeneration, replacement.LeaseGeneration);
        Assert.Equal(0, await repository.RemoveAllByOwnerAsync(other));
        Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await repository.ReadAuthorityAsync(ZLinkAuthorityKeyCodec.EncodeActor(other.OwnerId))
        );
        Assert.Equal(
            ZLinkOwnerLeaseReleaseResult.Stale,
            await repository.ReleaseOwnerLeaseAsync(other)
        );
        Assert.Equal(
            replacement,
            Assert
                .IsType<ZLinkOwnerLeaseReadResult.Found>(
                    await repository.ReadOwnerLeaseAsync(other.OwnerId)
                )
                .Token
        );
    }

    internal static async Task<ZLinkObjectReservation> SeedExpiredPlayerAsync(
        IZLinkLocationRepository repository,
        ManualTimeProvider time,
        string actorId
    )
    {
        var oldOwner = await repository.ClaimLiveOwnerAsync("ended-play", TimeSpan.FromSeconds(1));
        var oldPlay = Descriptor("source", oldOwner) with { MeshName = "entry" };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(oldPlay, ZLinkLocationWriteIntent.NewClaim)
            ).Status
        );
        var request = Reservation(actorId, oldPlay, oldOwner);
        var prior = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(await repository.ReserveAsync(request))
            .Reservation;
        Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(
                prior,
                ActorPayload(actorId, oldPlay, oldOwner, ZLinkActorAuthorityState.Ready)
            )
        );
        time.Advance(TimeSpan.FromSeconds(2));

        return prior;
    }

    [Fact]
    public async Task EndedActorReleaseIgnoresAChangedPolicyOfTheTarget()
    {
        var time = new ManualTimeProvider();
        var inner = new ZLinkInMemoryProviderLocationStore(time);
        var provider = new InspectAuthorityBatchLocationStore(inner);
        var repository = new ZLinkProviderLocationRepository(provider, time);
        var oldOwner = await ClaimAsync(repository, "target-fence-old");
        var oldDescriptor = Descriptor("source", oldOwner);
        await repository.UpdateMeshNodeAsync(oldDescriptor, ZLinkLocationWriteIntent.NewClaim);
        var original = Reservation("target-fence-player", oldDescriptor, oldOwner);
        var prior = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(await repository.ReserveAsync(original))
            .Reservation;
        var committed = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(
                    prior,
                    ActorPayload(
                        "target-fence-player",
                        oldDescriptor,
                        oldOwner,
                        ZLinkActorAuthorityState.Ready
                    )
                )
            )
            .Snapshot;
        await repository.ReleaseOwnerLeaseAsync(oldOwner);

        var newOwner = await ClaimAsync(repository, "target-fence-new");
        var target = Descriptor("target", newOwner);
        await repository.UpdateMeshNodeAsync(target, ZLinkLocationWriteIntent.NewClaim);
        var next = Reservation("target-fence-player", target, newOwner);
        await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.ReserveAsync(next)
        );
        time.Advance(TimeSpan.FromSeconds(15));

        var changed = false;
        provider.Inspect = async write =>
        {
            if (!write.Mutations.OfType<ZLinkStoreMutation.Delete>().Any())
                return;
            provider.Inspect = null;
            var key = ZLinkProviderLocationRepository.MeshKey(target.MeshName, target.Rid);
            var read = Assert.IsType<ZLinkStoreReadResult.Found>(await inner.ReadAsync(key));
            var row = JsonNode.Parse(read.Value.Bytes.Span)!;
            row["descriptor"]!["objectCapabilities"]![0]!["policy"] = "recreate";
            Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await inner.WriteAsync(
                    new ZLinkStoreWriteRequest(
                        [new ZLinkStoreCondition.Version(key, read.Value.Version)],
                        [
                            new ZLinkStoreMutation.Put(
                                key,
                                Encoding.UTF8.GetBytes(row.ToJsonString()),
                                null
                            ),
                        ]
                    )
                )
            );
            changed = true;
        };

        var recreated = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(await repository.ReserveAsync(next))
            .Reservation;
        Assert.True(changed);
        Assert.True(recreated.ObjectGeneration > committed.ObjectGeneration);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Creation_authority_release_reuses_ended_owner_rules_and_requalifies_conflict(
        bool inMemory
    )
    {
        var time = new ManualTimeProvider();
        var provider = new InspectAuthorityBatchLocationStore(
            new ZLinkInMemoryProviderLocationStore(time)
        );
        IZLinkLocationRepository repository = inMemory
            ? new ZLinkInMemoryLocationStore(time)
            : new ZLinkProviderLocationRepository(provider, time);
        var owner = await ClaimAsync(repository, "creation-release-owner");
        var descriptor = SpotReclaimDescriptor("source", owner, ZLinkPlacementObjectKind.UserSpot);
        await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation(
            "creation-release-room",
            descriptor,
            owner,
            ZLinkPlacementObjectKind.UserSpot
        );
        var reservation = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(await repository.ReserveAsync(request))
            .Reservation;
        var payload = ZLinkUserSpotAuthorityPayloadCodec.Encode(
            new ZLinkUserSpotAuthorityPayload(
                ZLinkUserSpotAuthorityState.Ready,
                "player",
                "creation-release-room",
                owner.OwnerId,
                checked((ulong)owner.LeaseGeneration),
                "play",
                descriptor.Rid,
                descriptor.LifecycleGeneration
            )
        );
        var committed = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reservation, payload)
            )
            .Snapshot;
        time.Advance(TimeSpan.FromMinutes(3));
        Assert.False(
            await repository.ReleaseEndedReservationAsync(request.Key, committed.StoreVersion)
        );
        Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await repository.ReadAuthorityAsync(request.Key)
        );
        var waiting = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.ReleaseEndedReservationAsync(
                request.Key,
                committed.StoreVersion,
                forCreation: true
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, waiting.Kind);
        time.Advance(TimeSpan.FromSeconds(15));
        var conflicts = 0;
        if (!inMemory)
            provider.Inspect = async write =>
            {
                if (!write.Mutations.OfType<ZLinkStoreMutation.Delete>().Any())
                    return;
                provider.Inspect = null;
                conflicts++;
                var key = ZLinkProviderLocationRepository.MeshKey(
                    descriptor.MeshName,
                    descriptor.Rid
                );
                var current = Assert.IsType<ZLinkStoreReadResult.Found>(
                    await provider.ReadAsync(key)
                );
                Assert.IsType<ZLinkStoreWriteResult.Applied>(
                    await provider.WriteAsync(
                        new ZLinkStoreWriteRequest(
                            [new ZLinkStoreCondition.Version(key, current.Value.Version)],
                            [new ZLinkStoreMutation.Put(key, current.Value.Bytes, null)]
                        )
                    )
                );
            };
        Assert.True(
            await repository.ReleaseEndedReservationAsync(
                request.Key,
                committed.StoreVersion,
                forCreation: true
            )
        );
        Assert.Equal(inMemory ? 0 : 1, conflicts);
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await repository.ReadAuthorityAsync(request.Key)
        );
        Assert.Equal(
            0,
            Assert
                .Single((await repository.ListMeshNodesAsync("play", default)).Items)
                .Capacity.Spots.Active
        );
    }

    [Fact]
    public async Task Descriptor_list_projects_actual_capacity_across_repositories_and_lifecycle()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var writer = new ZLinkProviderLocationRepository(provider);
        var reader = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(writer, "descriptor-projection");
        var descriptor = Descriptor("source", owner);
        await writer.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        await writer.UpdateMeshNodeAsync(
            Descriptor("target", owner),
            ZLinkLocationWriteIntent.NewClaim
        );
        await Check(0, 0, 0, 0);
        var actorRequest = Reservation("projection-actor", descriptor, owner);
        var spotRequest = Reservation(
            "projection-spot",
            descriptor,
            owner,
            ZLinkPlacementObjectKind.UserSpot
        );
        var actor = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(await writer.ReserveAsync(actorRequest))
            .Reservation;
        var spot = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(await writer.ReserveAsync(spotRequest))
            .Reservation;
        await Check(0, 1, 0, 1);
        var actorReady = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await writer.CommitAsync(actor, new byte[] { 0x94 })
            )
            .Snapshot;
        var spotReady = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await writer.CommitAsync(spot, new byte[] { 0x95 })
            )
            .Snapshot;
        await Check(1, 0, 1, 0);
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
            await writer.CompareExchangeAuthorityAsync(
                actorRequest.Key,
                actorReady.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            )
        );
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
            await writer.CompareExchangeAuthorityAsync(
                spotRequest.Key,
                spotReady.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            )
        );
        await Check(0, 0, 0, 0);

        async Task Check(
            long actorsActive,
            long actorsReserved,
            long spotsActive,
            long spotsReserved
        )
        {
            var first = await reader.ListMeshNodesAsync("play", new ZLinkPageRequest(1));
            var observed = Assert.Single(first.Items);
            Assert.Equal(descriptor.Rid, observed.Rid);
            Assert.Equal(descriptor.OwnerId, observed.OwnerId);
            Assert.Equal(descriptor.DescriptorRevision, observed.DescriptorRevision);
            Assert.Equal(descriptor.LifecycleGeneration, observed.LifecycleGeneration);
            Assert.Equal(descriptor.Capacity.Actors.Limit, observed.Capacity.Actors.Limit);
            Assert.Equal(descriptor.Capacity.Spots.Limit, observed.Capacity.Spots.Limit);
            Assert.Equal(actorsActive, observed.Capacity.Actors.Active);
            Assert.Equal(actorsReserved, observed.Capacity.Actors.Reserved);
            Assert.Equal(spotsActive, observed.Capacity.Spots.Active);
            Assert.Equal(spotsReserved, observed.Capacity.Spots.Reserved);
            var type = Assert.Single(observed.Capacity.SpotTypes);
            Assert.Equal(spotsActive, type.Active);
            Assert.Equal(spotsReserved, type.Reserved);
            Assert.Equal(100, type.Limit);
            Assert.NotNull(first.ContinuationToken);
            var last = await reader.ListMeshNodesAsync(
                "play",
                new ZLinkPageRequest(1, first.ContinuationToken)
            );
            Assert.Equal(RoutingId.From("target"), Assert.Single(last.Items).Rid);
            Assert.Null(last.ContinuationToken);
        }
    }

    [Fact]
    public async Task Capacity_Uses_Last_Confirmed_Record_And_Poll_Refreshes_External_Reservations()
    {
        var provider = new InspectAuthorityBatchLocationStore(
            new ZLinkInMemoryProviderLocationStore()
        );
        var repository = new ZLinkProviderLocationRepository(provider);
        var other = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "capacity-local");
        var descriptor = Descriptor("source", owner);
        var key = new ZLinkMeshNodeDescriptorKey(descriptor.MeshName, descriptor.Rid);
        await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        Assert.Null(repository.ConfirmedCapacity(key, descriptor.Capacity));
        var reads = 0;
        provider.ScanOverride = scan =>
        {
            if (scan.Prefix.StartsWith("zlink:v12:capacity\0", StringComparison.Ordinal))
                reads++;
            return provider.InnerScanAsync(scan).AsTask();
        };
        Assert.Null(repository.ConfirmedCapacity(key, descriptor.Capacity));
        Assert.Equal(0, reads);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(
                Reservation("capacity-one", descriptor, owner, ZLinkPlacementObjectKind.UserSpot)
            )
        );
        await repository.RefreshCapacityAsync(key);
        var capacity = repository.ConfirmedCapacity(key, descriptor.Capacity)!;
        Assert.Equal(1, capacity.Spots.Reserved);
        Assert.Equal(1, Assert.Single(capacity.SpotTypes).Reserved);
        Assert.Equal(2048, capacity.Spots.Limit);
        Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(reserved.Reservation, new byte[] { 0x94 })
        );
        await repository.RefreshCapacityAsync(key);
        capacity = repository.ConfirmedCapacity(key, descriptor.Capacity)!;
        Assert.Equal(1, capacity.Spots.Active);
        Assert.Equal(0, capacity.Spots.Reserved);
        Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await other.ReserveAsync(
                Reservation("capacity-two", descriptor, owner, ZLinkPlacementObjectKind.UserSpot)
            )
        );
        Assert.Equal(0, repository.ConfirmedCapacity(key, descriptor.Capacity)!.Spots.Reserved);
        var options = new ZLinkLocationOptions();
        var location = new ZLinkLocationRuntime(options, repository);
        var local = new ZLinkAutoConnectLocal(
            ZLinkLocationAutoConnectType.SpotMesh,
            Zlink.Framework.Runtime.Identifiers.ZLinkMeshName.FromBoundary(
                descriptor.MeshName,
                "mesh"
            ),
            ZLinkLocationRole.Spot,
            descriptor.Rid,
            descriptor.Endpoint
        );
        var resolver = new ZLinkStoreLocationResolvers(
            repository,
            new ZLinkOwnerLeaseTracker(repository, options)
        );
        var reconciler = new ZLinkAutoConnectReconciler(
            local,
            null,
            location,
            resolver,
            new RecordingAutoConnectExecutor(),
            options
        );
        await using var loop = new ZLinkAutoConnectLoop(
            new ZLinkRuntimeErrorSink(),
            reconciler,
            local,
            options,
            repository
        );
        reads = 0;
        await loop.TickAsync();
        Assert.Equal(1, reads);
        capacity = repository.ConfirmedCapacity(key, descriptor.Capacity)!;
        Assert.Equal(1, capacity.Spots.Active);
        Assert.Equal(1, capacity.Spots.Reserved);
        Assert.Equal(1, Assert.Single(capacity.SpotTypes).Active);
        provider.ScanOverride = _ => throw new IOException("capacity read failure");
        await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            repository.RefreshCapacityAsync(key).AsTask()
        );
        var observed = repository.ConfirmedCapacity(key, descriptor.Capacity)!;
        Assert.Equal(capacity.Spots, observed.Spots);
        Assert.Equal(capacity.SpotTypes, observed.SpotTypes);
        provider.ScanOverride = null;
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            await repository.RemoveMeshNodeAsync(key, owner)
        );
        Assert.Null(repository.ConfirmedCapacity(key, descriptor.Capacity));
    }

    [Theory]
    [InlineData("claimed")]
    [InlineData("lost")]
    [InlineData("failed")]
    public async Task Expired_Instance_Takeover_Metric_Records_Reservation_Terminal(string outcome)
    {
        var samples = new List<string>();
        using var listener = new System.Diagnostics.Metrics.MeterListener
        {
            InstrumentPublished = (instrument, owner) =>
            {
                if (instrument.Name == "zlink.instance_spot.takeovers")
                    owner.EnableMeasurementEvents(instrument);
            },
        };
        listener.SetMeasurementEventCallback<long>(
            (_, _, tags, _) =>
            {
                foreach (var tag in tags)
                    if (tag.Key == "outcome")
                        samples.Add((string)tag.Value!);
            }
        );
        listener.Start();
        var time = new ManualTimeProvider();
        var provider = new InspectAuthorityBatchLocationStore(
            new ZLinkInMemoryProviderLocationStore(time)
        );
        var store = new ZLinkProviderLocationRepository(provider);
        var oldOwner = await ClaimAsync(store, "takeover-old");
        var oldDescriptor = SpotReclaimDescriptor(
            "source",
            oldOwner,
            ZLinkPlacementObjectKind.InstanceSpot
        );
        await store.UpdateMeshNodeAsync(oldDescriptor, ZLinkLocationWriteIntent.NewClaim);
        _ = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.ReserveAsync(
                Reservation(
                    "takeover-pending",
                    oldDescriptor,
                    oldOwner,
                    ZLinkPlacementObjectKind.InstanceSpot
                )
            )
        );
        time.Advance(TimeSpan.FromMinutes(11));
        var nextOwner = await ClaimAsync(store, "takeover-new");
        var descriptor = SpotReclaimDescriptor(
            "target",
            nextOwner,
            ZLinkPlacementObjectKind.InstanceSpot
        );
        await store.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation(
            "takeover-pending",
            descriptor,
            nextOwner,
            ZLinkPlacementObjectKind.InstanceSpot
        );
        if (outcome != "claimed")
            provider.Inspect = async write =>
            {
                if (!write.Mutations.OfType<ZLinkStoreMutation.Delete>().Any())
                    return;
                provider.Inspect = null;
                if (outcome == "failed")
                    throw new IOException("takeover failed");
                Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                    await new ZLinkProviderLocationRepository(provider).ReserveAsync(request)
                );
            };
        if (outcome == "failed")
            await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                store.ReserveAsync(request).AsTask()
            );
        else if (outcome == "claimed")
            Assert.IsType<ZLinkObjectReserveResult.Reserved>(await store.ReserveAsync(request));
        else
            Assert.IsType<ZLinkObjectReserveResult.Conflict>(await store.ReserveAsync(request));
        // The competing repository records its own successful claim before this caller loses.
        Assert.Equal(outcome, samples.Last());
        Assert.Equal(outcome == "lost" ? 2 : 1, samples.Count);
    }

    [Theory]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "expired", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "expired", true)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "live", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "live", true)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "recreate", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "recreate", true)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "unregistered", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "unregistered", true)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "closing", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "closing", true)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "race", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "race", true)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "member", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "member", true)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "expired", false)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "expired", true)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "live", false)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "live", true)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "recreate", false)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "recreate", true)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "unregistered", false)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "unregistered", true)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "closing", false)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "closing", true)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "recovery", false)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "recovery", true)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "race", false)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "race", true)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "firstPageMember", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "snapshotExpired", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "storeFailure", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "aggregate", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "aggregate", true)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "relocation", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "relocation", true)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "typeMismatch", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "typeMismatch", true)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "targetUnspecified", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "targetUnspecified", true)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "aggregate", false)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "aggregate", true)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "relocation", false)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "relocation", true)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "typeMismatch", false)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "typeMismatch", true)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "targetUnspecified", false)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "targetUnspecified", true)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "preserve", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "preserve", true)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "relocationRecreate", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "relocationRecreate", true)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "relocationPreserve", false)]
    [InlineData((int)ZLinkPlacementObjectKind.UserSpot, "relocationPreserve", true)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "preserve", false)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "preserve", true)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "relocationRecreate", false)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "relocationRecreate", true)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "relocationPreserve", false)]
    [InlineData((int)ZLinkPlacementObjectKind.InstanceSpot, "relocationPreserve", true)]
    public async Task EndedSpotRecreation(int objectKind, string scenario, bool inMemory)
    {
        var kind = (ZLinkPlacementObjectKind)objectKind;
        var time = new ManualTimeProvider();
        var provider = new InspectAuthorityBatchLocationStore(
            new ZLinkInMemoryProviderLocationStore(time)
        );
        IZLinkLocationRepository repository = inMemory
            ? new ZLinkInMemoryLocationStore(time)
            : new ZLinkProviderLocationRepository(provider, time);
        var oldOwner = await ClaimAsync(repository, "ended-spot-old");
        var oldDescriptor = SpotReclaimDescriptor("source", oldOwner, kind);
        _ = await repository.UpdateMeshNodeAsync(oldDescriptor, ZLinkLocationWriteIntent.NewClaim);
        const string spotId = "ended-spot";
        var first = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(Reservation(spotId, oldDescriptor, oldOwner, kind))
        );
        var ready =
            kind == ZLinkPlacementObjectKind.UserSpot
                ? ZLinkUserSpotAuthorityPayloadCodec.Encode(
                    new ZLinkUserSpotAuthorityPayload(
                        scenario == "closing"
                            ? ZLinkUserSpotAuthorityState.Closing
                            : ZLinkUserSpotAuthorityState.Ready,
                        "player",
                        spotId,
                        oldOwner.OwnerId,
                        checked((ulong)oldOwner.LeaseGeneration),
                        "play",
                        oldDescriptor.Rid,
                        1
                    )
                )
                : ZLinkInstanceSpotAuthorityPayloadCodec.Encode(
                    new ZLinkInstanceSpotAuthorityPayload(
                        scenario == "closing"
                            ? ZLinkInstanceSpotAuthorityState.Closing
                            : ZLinkInstanceSpotAuthorityState.Ready,
                        spotId,
                        "player",
                        "play",
                        oldDescriptor.Rid,
                        1,
                        oldOwner.OwnerId,
                        checked((ulong)oldOwner.LeaseGeneration),
                        scenario == "recovery"
                            ? new ZLinkInstanceSpotActivationRecoveryPointer(
                                "recovery",
                                new byte[32],
                                1,
                                1,
                                0
                            )
                            : null
                    )
                );
        if (scenario.StartsWith("relocation", StringComparison.Ordinal))
            ready = ZLinkRelocationAuthorityPayloadCodec.Encode(
                new ZLinkRelocationAuthorityPayload(
                    "relocation",
                    0,
                    Guid.NewGuid(),
                    1,
                    new byte[32],
                    oldOwner.OwnerId,
                    oldOwner.LeaseGeneration,
                    ready
                )
            );
        Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(first.Reservation, ready)
        );
        if (scenario is "member" or "firstPageMember" or "snapshotExpired")
        {
            var actor = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(
                    Reservation("remaining-member", oldDescriptor, oldOwner)
                )
            );
            var payload = ZLinkActorAuthorityPayloadCodec.Encode(
                new ZLinkActorAuthorityPayload(
                    ZLinkActorAuthorityState.Ready,
                    "player",
                    "remaining-member",
                    spotId,
                    first.Reservation.ObjectGeneration,
                    ZLinkSpotKind.User,
                    oldOwner.OwnerId,
                    checked((ulong)oldOwner.LeaseGeneration),
                    "play",
                    oldDescriptor.Rid,
                    1
                )
            );
            Assert.IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(actor.Reservation, payload)
            );
        }
        if (scenario is "firstPageMember" or "snapshotExpired")
        {
            var unrelated = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(
                    Reservation("aaaaaaaaaaaaaaaa", oldDescriptor, oldOwner)
                )
            );
            Assert.IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(unrelated.Reservation, new byte[] { 9 })
            );
        }
        if (scenario == "aggregate")
        {
            var active = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(first.Reservation.Key)
            );
            var prepare = await repository.PrepareAggregateAsync(
                AggregateRequest(
                    [
                        AggregateParticipant(
                            first.Reservation.Key,
                            active.Snapshot.StoreVersion,
                            ready,
                            0
                        ),
                    ],
                    oldDescriptor,
                    oldOwner
                ) with
                {
                    Capacity = new ZLinkCapacityVector(
                        0,
                        1,
                        new ZLinkSpotTypeCapacityDelta(kind, "player", 1)
                    ),
                }
            );
            Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(prepare);
        }
        var before = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(first.Reservation.Key)
            )
            .Snapshot;
        if (scenario != "live")
            await repository.ReleaseOwnerLeaseAsync(oldOwner);
        var newOwner = await ClaimAsync(repository, "ended-spot-new");
        var target = SpotReclaimDescriptor("target", newOwner, kind);
        // This node cannot take the type, so nothing can be placed after the release.
        if (scenario == "unregistered")
            target = target with
            {
                ObjectCapabilities = target
                    .ObjectCapabilities.Where(capability => capability.ObjectKind != kind)
                    .ToArray(),
                Capacity = target.Capacity with { SpotTypes = [] },
            };
        target = WithPolicy(target, kind, scenario);
        _ = await repository.UpdateMeshNodeAsync(target, ZLinkLocationWriteIntent.NewClaim);
        var next = Reservation(spotId, target, newOwner, kind);
        if (
            scenario
            is "expired"
                or "recreate"
                or "preserve"
                or "targetUnspecified"
                or "unregistered"
                or "recovery"
                or "race"
                or "member"
                or "firstPageMember"
                or "snapshotExpired"
        )
        {
            var waiting = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await repository.ReserveAsync(next)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, waiting.Kind);
            time.Advance(TimeSpan.FromSeconds(15));
        }
        var expired = false;
        if (scenario is "firstPageMember" or "snapshotExpired" or "storeFailure")
            provider.ScanOverride = async scan =>
            {
                if (scenario == "storeFailure")
                    throw new IOException("membership scan failed");
                if (scenario == "snapshotExpired" && scan.Cursor is not null && !expired)
                {
                    expired = true;
                    return new ZLinkStoreScanResult.Expired();
                }
                return await provider.InnerScanAsync(scan with { Limit = 1 });
            };
        if (scenario == "typeMismatch")
            next = next with
            {
                StableType = "different",
                Capacity = next.Capacity with
                {
                    SpotType = next.Capacity.SpotType! with { StableType = "different" },
                },
            };
        // Read/Find must retain the old authority without invoking Reserve.
        Assert.Equal(
            before.StoreVersion,
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(next.Key)
                )
                .Snapshot.StoreVersion
        );
        if (
            scenario
            is "expired"
                or "recreate"
                or "preserve"
                or "targetUnspecified"
                or "unregistered"
                or "recovery"
                or "race"
                or "member"
                or "firstPageMember"
                or "snapshotExpired"
        )
        {
            var results =
                scenario == "race"
                    ? await Task.WhenAll(
                        repository.ReserveAsync(next).AsTask(),
                        repository.ReserveAsync(next).AsTask()
                    )
                    : [await repository.ReserveAsync(next)];
            // The space of the ended object is free, whether another one was placed or not.
            Assert.All(
                (await repository.ListMeshNodesAsync("play", default)).Items,
                node => Assert.Equal(0, node.Capacity.Spots.Active)
            );
            if (scenario == "unregistered")
            {
                Assert.Empty(results.OfType<ZLinkObjectReserveResult.Reserved>());
                Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                    await repository.ReadAuthorityAsync(next.Key)
                );
                return;
            }
            var winner = Assert.Single(results.OfType<ZLinkObjectReserveResult.Reserved>());
            Assert.True(winner.Reservation.ObjectGeneration > before.ObjectGeneration);
            Assert.NotEqual(before.StoreVersion, winner.Reservation.StoreVersion);
            // An ended-owner member (also one found after the first scan page
            // or after a snapshot expiry) is released with the Spot.
            if (scenario is "member" or "firstPageMember" or "snapshotExpired")
                Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                    await repository.ReadAuthorityAsync(
                        ZLinkAuthorityKeyCodec.EncodeActor("remaining-member")
                    )
                );
        }
        else if (
            scenario
            is "aggregate"
                or "relocation"
                or "relocationRecreate"
                or "relocationPreserve"
                or "typeMismatch"
        )
        {
            var retained = await repository.ReserveAsync(next);
            if (scenario == "typeMismatch")
                Assert.IsType<ZLinkObjectReserveResult.TypeMismatch>(retained);
            else
                Assert.IsType<ZLinkObjectReserveResult.AlreadyExists>(retained);
            Assert.Equal(
                before.StoreVersion,
                Assert
                    .IsType<ZLinkAuthorityReadResult.Found>(
                        await repository.ReadAuthorityAsync(next.Key)
                    )
                    .Snapshot.StoreVersion
            );
        }
        else if (scenario == "storeFailure")
        {
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await repository.ReserveAsync(next)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
            Assert.IsType<IOException>(error.InnerException);
            Assert.Equal(
                before.StoreVersion,
                Assert
                    .IsType<ZLinkAuthorityReadResult.Found>(
                        await repository.ReadAuthorityAsync(next.Key)
                    )
                    .Snapshot.StoreVersion
            );
        }
        else if (scenario == "live")
            Assert.IsType<ZLinkObjectReserveResult.AlreadyExists>(
                await repository.ReserveAsync(next)
            );
        else
        {
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await repository.ReserveAsync(next)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
            var after = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(next.Key)
                )
                .Snapshot;
            Assert.Equal(before.StoreVersion, after.StoreVersion);
            Assert.Equal(before.Payload.ToArray(), after.Payload.ToArray());
        }
    }

    [Theory]
    [InlineData("missing", false)]
    [InlineData("missing", true)]
    [InlineData("differentSpotGeneration", false)]
    [InlineData("differentSpotGeneration", true)]
    [InlineData("creating", false)]
    [InlineData("creating", true)]
    [InlineData("closing", false)]
    [InlineData("closing", true)]
    [InlineData("prepared", false)]
    [InlineData("prepared", true)]
    [InlineData("live", false)]
    [InlineData("live", true)]
    [InlineData("expired", false)]
    [InlineData("expired", true)]
    [InlineData("race", false)]
    [InlineData("differentLeaseGeneration", false)]
    [InlineData("differentLeaseGeneration", true)]
    [InlineData("versionRace", false)]
    [InlineData("revisionRace", false)]
    [InlineData("notReadyRace", false)]
    public async Task UserSpotMembershipCommitOwnerLeaseFence(string scenario, bool inMemory)
    {
        var provider = new InspectAuthorityBatchLocationStore(
            new ZLinkInMemoryProviderLocationStore()
        );
        IZLinkLocationRepository repository = inMemory
            ? new ZLinkInMemoryLocationStore()
            : new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "spot-owner");
        var descriptor = Descriptor("source", owner);
        _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var spot = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(
                Reservation("join-spot", descriptor, owner, ZLinkPlacementObjectKind.UserSpot)
            )
        );
        var spotPayload = ZLinkUserSpotAuthorityPayloadCodec.Encode(
            new ZLinkUserSpotAuthorityPayload(
                ZLinkUserSpotAuthorityState.Ready,
                "player",
                "join-spot",
                owner.OwnerId,
                checked((ulong)owner.LeaseGeneration),
                "play",
                descriptor.Rid,
                1
            )
        );
        var spotReady = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(spot.Reservation, spotPayload)
        );
        var actorOwner = await ClaimAsync(repository, "actor-owner");
        var actorDescriptor = Descriptor("target", actorOwner);
        _ = await repository.UpdateMeshNodeAsync(
            actorDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        var actor = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(Reservation("late-join", actorDescriptor, actorOwner))
        );
        var previous = new ZLinkActorAuthorityPayload(
            ZLinkActorAuthorityState.Ready,
            "player",
            "late-join",
            actorDescriptor.EntrySpotId!,
            1,
            ZLinkSpotKind.Entry,
            actorOwner.OwnerId,
            checked((ulong)actorOwner.LeaseGeneration),
            "play",
            actorDescriptor.Rid,
            1
        );
        var actorReady = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(
                actor.Reservation,
                ZLinkActorAuthorityPayloadCodec.Encode(previous)
            )
        );
        Assert.Equal(
            !inMemory,
            spotReady.Snapshot.ObjectGeneration == actorReady.Snapshot.ObjectGeneration
        );
        if (scenario is "creating" or "closing")
        {
            Assert.True(ZLinkUserSpotAuthorityPayloadCodec.TryDecode(spotPayload, out var decoded));
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                await repository.CompareExchangeAuthorityAsync(
                    spot.Reservation.Key,
                    spotReady.Snapshot.StoreVersion,
                    new ZLinkAuthorityMutation.Put(
                        ZLinkUserSpotAuthorityPayloadCodec.Encode(
                            decoded with
                            {
                                State =
                                    scenario == "creating"
                                        ? ZLinkUserSpotAuthorityState.Creating
                                        : ZLinkUserSpotAuthorityState.Closing,
                            }
                        ),
                        ZLinkAuthorityGenerationTransition.Preserve,
                        null,
                        null
                    )
                )
            );
        }
        if (scenario == "prepared")
        {
            var request = AggregateRequest(
                [
                    new ZLinkAggregateParticipant(
                        spot.Reservation.Key,
                        spotReady.Snapshot.StoreVersion,
                        ZLinkAuthorityGenerationTransition.NewOwner,
                        spotPayload,
                        ReadOnlyMemory<byte>.Empty
                    ),
                ],
                descriptor,
                owner
            ) with
            {
                Capacity = spotReady.Snapshot.Allocation.Capacity,
            };
            Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
                await repository.PrepareAggregateAsync(request)
            );
        }
        if (scenario == "missing")
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
                await repository.CompareExchangeAuthorityAsync(
                    spot.Reservation.Key,
                    spotReady.Snapshot.StoreVersion,
                    new ZLinkAuthorityMutation.Delete()
                )
            );
        if (scenario is "expired" or "differentLeaseGeneration")
            await repository.ReleaseOwnerLeaseAsync(owner);
        if (scenario == "differentLeaseGeneration")
            _ = await ClaimAsync(repository, owner.OwnerId);
        var revisionConflicts = 0;
        ZLinkStoreWriteRequest? membershipCommit = null;
        provider.Inspect = async batch =>
        {
            var actorKey = ZLinkProviderLocationRepository.AuthorityMetaKey(actor.Reservation.Key);
            if (
                batch.Mutations.Any(mutation =>
                    ZLinkStoreBatchKeys.ForMutation(mutation) == actorKey
                )
                && batch.Conditions.Any(condition =>
                    condition is ZLinkStoreCondition.Version version && version.Key == actorKey
                )
            )
                membershipCommit = batch;
            if (scenario is not ("race" or "versionRace" or "revisionRace" or "notReadyRace"))
                return;
            if (
                !batch
                    .Conditions.OfType<ZLinkStoreCondition.Version>()
                    .Any(c =>
                        c.Key
                        == ZLinkProviderLocationRepository.AuthorityMetaKey(actor.Reservation.Key)
                    )
            )
                return;
            if (scenario is "revisionRace" or "notReadyRace")
            {
                revisionConflicts++;
                if (revisionConflicts == 6 || scenario == "notReadyRace")
                    provider.Inspect = null;
                var current = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(spot.Reservation.Key)
                );
                Assert.True(
                    ZLinkUserSpotAuthorityPayloadCodec.TryDecode(
                        current.Snapshot.Payload.Span,
                        out var ready
                    )
                );
                Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                    await repository.CompareExchangeAuthorityAsync(
                        spot.Reservation.Key,
                        current.Snapshot.StoreVersion,
                        new ZLinkAuthorityMutation.Put(
                            ZLinkUserSpotAuthorityPayloadCodec.Encode(
                                ready with
                                {
                                    NodeGeneration = ready.NodeGeneration + 1,
                                    State =
                                        scenario == "notReadyRace"
                                            ? ZLinkUserSpotAuthorityState.Closing
                                            : ready.State,
                                }
                            ),
                            ZLinkAuthorityGenerationTransition.Preserve,
                            null,
                            null
                        )
                    )
                );
                return;
            }
            provider.Inspect = null;
            if (scenario == "race")
                await repository.ReleaseOwnerLeaseAsync(owner);
            else
                Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
                    await repository.CompareExchangeAuthorityAsync(
                        spot.Reservation.Key,
                        spotReady.Snapshot.StoreVersion,
                        new ZLinkAuthorityMutation.Delete()
                    )
                );
        };
        var result = await repository.CompareExchangeAuthorityAsync(
            actor.Reservation.Key,
            actorReady.Snapshot.StoreVersion,
            new ZLinkAuthorityMutation.Put(
                ZLinkActorAuthorityPayloadCodec.Encode(
                    previous with
                    {
                        CurrentSpotId = "join-spot",
                        CurrentSpotGeneration =
                            spot.Reservation.ObjectGeneration
                            + (scenario == "differentSpotGeneration" ? 1UL : 0UL),
                        CurrentSpotKind = ZLinkSpotKind.User,
                    }
                ),
                ZLinkAuthorityGenerationTransition.Preserve,
                null,
                null
            )
        );
        if (scenario is "live" or "revisionRace")
        {
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(result);
            if (scenario == "live" && !inMemory)
            {
                Assert.NotNull(membershipCommit);
                Assert.Contains(
                    new ZLinkStoreCondition.Missing(
                        new ZLinkStoreKey("authority-isolation\0spot\0join-spot")
                    ),
                    membershipCommit!.Conditions
                );
            }
            if (scenario == "revisionRace")
                Assert.Equal(6, revisionConflicts);
        }
        else
        {
            var conflict = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Conflict>(result);
            if (scenario == "missing")
                Assert.Equal(ZLinkFrameworkErrorKind.NotFound, conflict.MembershipFailure);
            if (
                scenario
                is "expired"
                    or "differentLeaseGeneration"
                    or "differentSpotGeneration"
                    or "creating"
                    or "closing"
                    or "prepared"
                    or "notReadyRace"
            )
                Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, conflict.MembershipFailure);
            var after = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(actor.Reservation.Key)
            );
            Assert.Equal(actorReady.Snapshot.StoreVersion, after.Snapshot.StoreVersion);
            Assert.Equal(actorReady.Snapshot.Payload.ToArray(), after.Snapshot.Payload.ToArray());
        }
    }

    [Theory]
    [InlineData("dead", false)]
    [InlineData("dead", true)]
    [InlineData("deadRecreate", false)]
    [InlineData("deadRecreate", true)]
    [InlineData("live", false)]
    [InlineData("live", true)]
    [InlineData("liveRecreate", false)]
    [InlineData("liveRecreate", true)]
    [InlineData("liveLaterPage", false)]
    [InlineData("moving", false)]
    [InlineData("moving", true)]
    [InlineData("aggregate", false)]
    [InlineData("aggregate", true)]
    [InlineData("unactivated", false)]
    [InlineData("unactivated", true)]
    [InlineData("batchBound", false)]
    [InlineData("batchBound", true)]
    [InlineData("batchFits", false)]
    [InlineData("batchFits", true)]
    [InlineData("batchFitsOneOwner", false)]
    [InlineData("batchBoundOneOwner", false)]
    [InlineData("memberReclaimed", false)]
    [InlineData("memberCapacityCorrupt", false)]
    public async Task EndedSpotMemberRelease(string scenario, bool inMemory)
    {
        var time = new ManualTimeProvider();
        var provider = new InspectAuthorityBatchLocationStore(
            new ZLinkInMemoryProviderLocationStore(time)
        );
        IZLinkLocationRepository repository = inMemory
            ? new ZLinkInMemoryLocationStore(time)
            : new ZLinkProviderLocationRepository(provider, time);
        const ZLinkPlacementObjectKind kind = ZLinkPlacementObjectKind.UserSpot;
        var spotOwner = await ClaimAsync(repository, "member-spot-owner");
        var spotDescriptor = SpotReclaimDescriptor("source", spotOwner, kind);
        await PublishAsync(repository, spotDescriptor, ZLinkLocationWriteIntent.NewClaim);
        // A second node that owns one member; one Actor capacity proves that
        // the released member returns its capacity.
        var memberOwner = await ClaimAsync(repository, "member-node-owner");
        var memberDescriptor = MemberNodeDescriptor(memberOwner);
        await PublishAsync(repository, memberDescriptor, ZLinkLocationWriteIntent.NewClaim);
        const string spotId = "member-spot";
        var spot = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(Reservation(spotId, spotDescriptor, spotOwner, kind))
        );
        var spotGeneration = spot.Reservation.ObjectGeneration;
        Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(
                spot.Reservation,
                ZLinkUserSpotAuthorityPayloadCodec.Encode(
                    new ZLinkUserSpotAuthorityPayload(
                        ZLinkUserSpotAuthorityState.Ready,
                        "player",
                        spotId,
                        spotOwner.OwnerId,
                        checked((ulong)spotOwner.LeaseGeneration),
                        "play",
                        spotDescriptor.Rid,
                        1
                    )
                )
            )
        );
        async Task<ZLinkObjectReservation> AddMemberAsync(
            string actorId,
            ZLinkMeshNodeDescriptor descriptor,
            ZLinkLocationOwnerToken owner,
            Func<byte[], byte[]>? wrap = null,
            bool commit = true
        )
        {
            var payload = MemberPayload(actorId, spotId, spotGeneration, owner, descriptor.Rid);
            var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(
                    Reservation(actorId, descriptor, owner) with
                    {
                        CreatingPayload = commit
                            ? new byte[] { 0x11 }
                            : MemberPayload(
                                actorId,
                                spotId,
                                spotGeneration,
                                owner,
                                descriptor.Rid,
                                ZLinkActorAuthorityState.Creating
                            ),
                    }
                )
            );
            if (commit)
                Assert.IsType<ZLinkObjectCommitResult.Committed>(
                    await repository.CommitAsync(
                        reserved.Reservation,
                        wrap?.Invoke(payload) ?? payload
                    )
                );
            return reserved.Reservation;
        }
        var oneOwner = scenario is "batchFitsOneOwner" or "batchBoundOneOwner";
        var memberIds = new List<string>
        {
            (await AddMemberAsync("member-a", spotDescriptor, spotOwner)).Key.Value,
            (
                await AddMemberAsync(
                    "member-b",
                    oneOwner ? spotDescriptor : memberDescriptor,
                    oneOwner ? spotOwner : memberOwner
                )
            )
                .Key
                .Value,
        };
        var liveOwner = await ClaimAsync(repository, "member-live-owner");
        // A PerActor User Spot is always registered with Recreate.
        var liveDescriptor = WithPolicy(Descriptor("target", liveOwner), kind, scenario);
        await PublishAsync(repository, liveDescriptor, ZLinkLocationWriteIntent.NewClaim);
        switch (scenario)
        {
            case "live":
            case "liveRecreate":
            case "liveLaterPage":
                memberIds.Add(
                    (await AddMemberAsync("member-live", liveDescriptor, liveOwner)).Key.Value
                );
                break;
            case "moving":
                memberIds.Add(
                    (
                        await AddMemberAsync(
                            "member-moving",
                            spotDescriptor,
                            spotOwner,
                            payload =>
                                ZLinkRelocationAuthorityPayloadCodec.Encode(
                                    new ZLinkRelocationAuthorityPayload(
                                        "relocation",
                                        0,
                                        Guid.NewGuid(),
                                        1,
                                        new byte[32],
                                        spotOwner.OwnerId,
                                        spotOwner.LeaseGeneration,
                                        payload
                                    )
                                )
                        )
                    )
                        .Key
                        .Value
                );
                break;
            case "aggregate":
                var member = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(new ZLinkAuthorityKey(memberIds[0]))
                );
                Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
                    await repository.PrepareAggregateAsync(
                        AggregateRequest(
                            [
                                AggregateParticipant(
                                    new ZLinkAuthorityKey(memberIds[0]),
                                    member.Snapshot.StoreVersion,
                                    member.Snapshot.Payload,
                                    0
                                ),
                            ],
                            liveDescriptor,
                            liveOwner
                        )
                    )
                );
                break;
            case "unactivated":
                memberIds.Add(
                    (
                        await AddMemberAsync(
                            "member-unactivated",
                            spotDescriptor,
                            spotOwner,
                            commit: false
                        )
                    )
                        .Key
                        .Value
                );
                break;
            case "batchBound":
            case "batchFits":
            case "batchBoundOneOwner":
            case "batchFitsOneOwner":
                // Both backends count the Spot authority, two owner leases, and the
                // source descriptor. The provider adds four active capacity counters
                // and the domain isolation revision for all participants. The
                // in-memory repository counts one capacity record per node.
                // A single owner saves the second lease and Actor capacity counter.
                var fixedKeys =
                    inMemory ? 6
                    : oneOwner ? 7
                    : 9;
                var maximumMembers = ZLinkLocationStoreLimits.MaximumUniqueKeys - fixedKeys;
                var memberCount = scenario is "batchFits" or "batchFitsOneOwner"
                    ? maximumMembers
                    : maximumMembers + 1;
                for (var index = 0; memberIds.Count < memberCount; index++)
                    memberIds.Add(
                        (await AddMemberAsync($"member-bulk-{index:D4}", spotDescriptor, spotOwner))
                            .Key
                            .Value
                    );
                break;
        }
        var spotBefore = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(spot.Reservation.Key)
            )
            .Snapshot;
        var membersBefore = new Dictionary<string, string>();
        var memberGenerationsBefore = new Dictionary<string, ulong>();
        foreach (var id in memberIds)
        {
            var member = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(new ZLinkAuthorityKey(id))
                )
                .Snapshot;
            membersBefore[id] = member.StoreVersion;
            memberGenerationsBefore[id] = member.ObjectGeneration;
        }

        await repository.ReleaseOwnerLeaseAsync(spotOwner);
        await repository.ReleaseOwnerLeaseAsync(memberOwner);
        if (scenario == "liveLaterPage")
            provider.ScanOverride = scan =>
                provider.InnerScanAsync(scan with { Limit = 1 }).AsTask();
        var writes = 0;
        provider.Inspect = _ =>
        {
            writes++;
            return Task.CompletedTask;
        };
        var next = Reservation(spotId, liveDescriptor, liveOwner, kind);
        var releaseWait = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.ReserveAsync(next)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, releaseWait.Kind);
        time.Advance(TimeSpan.FromSeconds(15));
        if (scenario == "memberCapacityCorrupt")
        {
            var capacityKey = CapacityKey(memberDescriptor);
            var capacity = Assert.IsType<ZLinkStoreReadResult.Found>(
                await provider.ReadAsync(capacityKey)
            );
            Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await provider.WriteAsync(
                    new ZLinkStoreWriteRequest(
                        [new ZLinkStoreCondition.Version(capacityKey, capacity.Value.Version)],
                        [new ZLinkStoreMutation.Put(capacityKey, "0"u8.ToArray(), null)]
                    )
                )
            );
            writes = 0;
            var corrupt = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await repository.ReserveAsync(next)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DataLost, corrupt.Kind);
            Assert.Equal(1, writes);
            foreach (var (id, version) in membersBefore)
                Assert.Equal(
                    version,
                    Assert
                        .IsType<ZLinkAuthorityReadResult.Found>(
                            await repository.ReadAuthorityAsync(new ZLinkAuthorityKey(id))
                        )
                        .Snapshot.StoreVersion
                );
            Assert.Equal(
                spotBefore.StoreVersion,
                Assert
                    .IsType<ZLinkAuthorityReadResult.Found>(
                        await repository.ReadAuthorityAsync(spot.Reservation.Key)
                    )
                    .Snapshot.StoreVersion
            );
            return;
        }
        if (scenario == "memberReclaimed")
        {
            ZLinkObjectReservation? competingMember = null;
            provider.Inspect = async batch =>
            {
                if (
                    !batch
                        .Mutations.OfType<ZLinkStoreMutation.Add>()
                        .Any(add => add.Key == CapacityKey(memberDescriptor) && add.Delta < 0)
                )
                    return;
                provider.Inspect = null;
                competingMember = Assert
                    .IsType<ZLinkObjectReserveResult.Reserved>(
                        await repository.ReserveAsync(
                            Reservation("member-b", liveDescriptor, liveOwner)
                        )
                    )
                    .Reservation;
                Assert.Equal(
                    spotBefore.StoreVersion,
                    Assert
                        .IsType<ZLinkAuthorityReadResult.Found>(
                            await repository.ReadAuthorityAsync(spot.Reservation.Key)
                        )
                        .Snapshot.StoreVersion
                );
            };
            var recreated = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(next)
            );
            Assert.True(recreated.Reservation.ObjectGeneration > spotGeneration);
            Assert.NotNull(competingMember);
            var retained = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(competingMember.Key)
                )
                .Snapshot;
            Assert.Equal(competingMember.ObjectGeneration, retained.ObjectGeneration);
            Assert.Equal(competingMember.StoreVersion, retained.StoreVersion);
            Assert.Equal(ZLinkPlacementAllocationState.Reserved, retained.Allocation.State);
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                await repository.ReadAuthorityAsync(new ZLinkAuthorityKey(memberIds[0]))
            );
            var capacity = Assert.IsType<ZLinkStoreReadResult.Found>(
                await provider.ReadAsync(CapacityKey(memberDescriptor))
            );
            Assert.Equal(
                0,
                int.Parse(
                    Encoding.UTF8.GetString(capacity.Value.Bytes.Span),
                    CultureInfo.InvariantCulture
                )
            );
            return;
        }
        if (scenario is "dead" or "deadRecreate" or "batchFits" or "batchFitsOneOwner")
        {
            var recreated = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(next)
            );
            Assert.True(recreated.Reservation.ObjectGeneration > spotGeneration);
            foreach (var id in memberIds)
                Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                    await repository.ReadAuthorityAsync(new ZLinkAuthorityKey(id))
                );
            // The released member is Missing: its next creation is a new
            // incarnation, and the capacity it held on its node is returned.
            // Reuse the same lifecycle counter to verify that the member's
            // Actor slot was returned before accepting the next reservation.
            var memberOwnerAgain = await ClaimAsync(repository, "member-node-owner-next");
            var memberNodeAgain = MemberNodeDescriptor(memberOwnerAgain);
            Assert.Equal(
                ZLinkLocationWriteStatus.ReleaseWaitPending,
                (
                    await repository.UpdateMeshNodeAsync(
                        memberNodeAgain,
                        ZLinkLocationWriteIntent.NewClaim
                    )
                ).Status
            );
            time.Advance(TimeSpan.FromSeconds(15));
            await PublishAsync(repository, memberNodeAgain, ZLinkLocationWriteIntent.NewClaim);
            var again = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(
                    Reservation("member-b", memberNodeAgain, memberOwnerAgain)
                )
            );
            Assert.True(
                again.Reservation.ObjectGeneration
                    > memberGenerationsBefore[again.Reservation.Key.Value]
            );
            return;
        }

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.ReserveAsync(next)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        if (scenario is "batchBound" or "batchBoundOneOwner")
            Assert.Contains(
                "User Spot member release exceeds one Location Store batch.",
                error.Message
            );
        Assert.Equal(0, writes);
        Assert.Equal(
            spotBefore.StoreVersion,
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(spot.Reservation.Key)
                )
                .Snapshot.StoreVersion
        );
        foreach (var (id, version) in membersBefore)
            Assert.Equal(
                version,
                Assert
                    .IsType<ZLinkAuthorityReadResult.Found>(
                        await repository.ReadAuthorityAsync(new ZLinkAuthorityKey(id))
                    )
                    .Snapshot.StoreVersion
            );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EndedClosingActorReleasesOnFirstEligibleAttempt(bool inMemory)
    {
        var time = new ManualTimeProvider();
        var provider = new ZLinkInMemoryProviderLocationStore(time);
        IZLinkLocationRepository repository = inMemory
            ? new ZLinkInMemoryLocationStore(time)
            : new ZLinkProviderLocationRepository(provider, time);
        const string actorId = "closing-actor";
        var owner = await ClaimAsync(repository, "closing-actor-owner", TimeSpan.FromSeconds(10));
        var descriptor = Descriptor("closing-actor-node", owner);
        await PublishAsync(repository, descriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation(actorId, descriptor, owner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(request)
        );
        Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(
                reserved.Reservation,
                ActorPayload(actorId, descriptor, owner, ZLinkActorAuthorityState.Ready)
            )
        );
        var ready = await ReadAuthorityAsync();
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await repository.CompareExchangeAuthorityAsync(
                request.Key,
                ready.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    ActorPayload(actorId, descriptor, owner, ZLinkActorAuthorityState.Closing),
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                )
            )
        );
        var closing = await ReadAuthorityAsync();
        Assert.Equal(ready.ObjectGeneration, closing.ObjectGeneration);
        Assert.True(ZLinkActorAuthorityPayloadCodec.IsClosing(closing));
        Assert.Equal(1, await ReadActiveCapacityAsync());

        Assert.False(
            await repository.ReleaseEndedReservationAsync(request.Key, closing.StoreVersion)
        );
        Assert.Equal(closing.StoreVersion, (await ReadAuthorityAsync()).StoreVersion);
        Assert.Equal(1, await ReadActiveCapacityAsync());

        time.Advance(TimeSpan.FromSeconds(11));
        var lease = await repository.ReadOwnerLeaseAsync(owner.OwnerId);
        Assert.False(
            lease is ZLinkOwnerLeaseReadResult.Found live && live.LeaseExpiresAt > live.StoreNow
        );
        Assert.False(
            await repository.ReleaseEndedReservationAsync(request.Key, ready.StoreVersion)
        );
        Assert.Equal(closing.StoreVersion, (await ReadAuthorityAsync()).StoreVersion);
        Assert.Equal(1, await ReadActiveCapacityAsync());

        Assert.True(
            await repository.ReleaseEndedReservationAsync(request.Key, closing.StoreVersion)
        );
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await repository.ReadAuthorityAsync(request.Key)
        );
        Assert.Equal(0, await ReadActiveCapacityAsync());
        Assert.False(
            await repository.ReleaseEndedReservationAsync(request.Key, closing.StoreVersion)
        );
        Assert.Equal(0, await ReadActiveCapacityAsync());
        Assert.Equal(0, ObservationCount(repository));

        async Task<ZLinkAuthoritySnapshot> ReadAuthorityAsync() =>
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(request.Key)
                )
                .Snapshot;

        async Task<int> ReadActiveCapacityAsync() =>
            Assert
                .Single((await repository.ListMeshNodesAsync(descriptor.MeshName, default)).Items)
                .Capacity.Actors.Active;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EndedReadyActorReleaseWaitsForThreeMargins(bool inMemory)
    {
        var time = new ManualTimeProvider();
        var provider = new ZLinkInMemoryProviderLocationStore(time);
        IZLinkLocationRepository repository = inMemory
            ? new ZLinkInMemoryLocationStore(time)
            : new ZLinkProviderLocationRepository(provider, time);
        var oldOwner = await ClaimAsync(repository, "ready-actor-old-owner");
        var oldDescriptor = Descriptor("ready-actor-old", oldOwner);
        await PublishAsync(repository, oldDescriptor, ZLinkLocationWriteIntent.NewClaim);
        var original = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(Reservation("ready-actor-delay", oldDescriptor, oldOwner))
        );
        _ = await repository.CompleteCreationAsync(
            original.Reservation,
            new ZLinkObjectCreationCompletion.Created(
                ActorPayload(
                    "ready-actor-delay",
                    oldDescriptor,
                    oldOwner,
                    ZLinkActorAuthorityState.Ready
                ),
                new ZLinkCreationTerminalPublication(
                    new ZLinkCreationOperationId(RoutingId.From("ready-actor-old"), 1, 1, 1),
                    new byte[] { 1 },
                    time.GetUtcNow().AddMinutes(5)
                )
            )
        );
        var committedVersion = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(original.Reservation.Key)
            )
            .Snapshot.StoreVersion;
        Assert.Equal(
            ZLinkOwnerLeaseReleaseResult.Released,
            await repository.ReleaseOwnerLeaseAsync(oldOwner)
        );
        var newOwner = await ClaimAsync(repository, "ready-actor-new-owner");
        var newDescriptor = Descriptor("ready-actor-new", newOwner);
        await PublishAsync(repository, newDescriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation("ready-actor-delay", newDescriptor, newOwner);

        var waiting = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.ReserveAsync(request)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, waiting.Kind);
        Assert.Equal(1, ObservationCount(repository));
        Assert.Equal(
            committedVersion,
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(request.Key)
                )
                .Snapshot.StoreVersion
        );

        time.Advance(TimeSpan.FromSeconds(15) - TimeSpan.FromTicks(1));
        waiting = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.ReserveAsync(request)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, waiting.Kind);

        time.Advance(TimeSpan.FromTicks(1));
        Assert.IsType<ZLinkObjectReserveResult.Reserved>(await repository.ReserveAsync(request));
        Assert.Equal(1, ObservationCount(repository));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NonSteadyActorDoesNotCreateReleaseWaitObservation(bool inMemory)
    {
        var time = new ManualTimeProvider();
        var provider = new ZLinkInMemoryProviderLocationStore(time);
        IZLinkLocationRepository repository = inMemory
            ? new ZLinkInMemoryLocationStore(time)
            : new ZLinkProviderLocationRepository(provider, time);
        var oldOwner = await ClaimAsync(repository, "nonsteady-actor-old-owner");
        var oldDescriptor = Descriptor("nonsteady-actor-old", oldOwner);
        await PublishAsync(repository, oldDescriptor, ZLinkLocationWriteIntent.NewClaim);
        var actorReservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(Reservation("nonsteady-actor", oldDescriptor, oldOwner))
        );
        var ready = ActorPayload(
            "nonsteady-actor",
            oldDescriptor,
            oldOwner,
            ZLinkActorAuthorityState.Ready
        );
        _ = await repository.CommitAsync(actorReservation.Reservation, ready);
        var authority = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await repository.ReadAuthorityAsync(actorReservation.Reservation.Key)
        );
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await repository.CompareExchangeAuthorityAsync(
                actorReservation.Reservation.Key,
                authority.Snapshot.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    ActorPayload(
                        "nonsteady-actor",
                        oldDescriptor,
                        oldOwner,
                        ZLinkActorAuthorityState.Creating
                    ),
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                )
            )
        );
        Assert.Equal(
            ZLinkOwnerLeaseReleaseResult.Released,
            await repository.ReleaseOwnerLeaseAsync(oldOwner)
        );
        var newOwner = await ClaimAsync(repository, "nonsteady-actor-new-owner");
        var newDescriptor = Descriptor("nonsteady-actor-new", newOwner);
        await PublishAsync(repository, newDescriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation("nonsteady-actor", newDescriptor, newOwner);

        var unavailable = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.ReserveAsync(request)
        );

        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, unavailable.Kind);
        Assert.Equal(0, ObservationCount(repository));
    }

    [Fact]
    public async Task EndedReadyActorReleaseRestartsItsObservation()
    {
        var time = new ManualTimeProvider();
        var provider = new ZLinkInMemoryProviderLocationStore(time);
        IZLinkLocationRepository repository = new ZLinkProviderLocationRepository(provider, time);
        var oldOwner = await ClaimAsync(repository, "restarted-actor-old-owner");
        var oldDescriptor = Descriptor("restarted-actor-old", oldOwner);
        await PublishAsync(repository, oldDescriptor, ZLinkLocationWriteIntent.NewClaim);
        var original = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(Reservation("restarted-actor", oldDescriptor, oldOwner))
        );
        _ = await repository.CompleteCreationAsync(
            original.Reservation,
            new ZLinkObjectCreationCompletion.Created(
                ActorPayload(
                    "restarted-actor",
                    oldDescriptor,
                    oldOwner,
                    ZLinkActorAuthorityState.Ready
                ),
                new ZLinkCreationTerminalPublication(
                    new ZLinkCreationOperationId(RoutingId.From("restarted-actor-old"), 1, 1, 1),
                    new byte[] { 1 },
                    time.GetUtcNow().AddMinutes(5)
                )
            )
        );
        var committedVersion = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(original.Reservation.Key)
            )
            .Snapshot.StoreVersion;
        _ = await repository.ReleaseOwnerLeaseAsync(oldOwner);
        var newOwner = await ClaimAsync(repository, "restarted-actor-new-owner");
        var newDescriptor = Descriptor("restarted-actor-new", newOwner);
        await PublishAsync(repository, newDescriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation("restarted-actor", newDescriptor, newOwner);

        _ = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.ReserveAsync(request)
        );
        Assert.Equal(
            committedVersion,
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(request.Key)
                )
                .Snapshot.StoreVersion
        );
        time.Advance(TimeSpan.FromSeconds(15));
        repository = new ZLinkProviderLocationRepository(provider, time);
        var restartedWait = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.ReserveAsync(request)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, restartedWait.Kind);

        time.Advance(TimeSpan.FromSeconds(15));
        Assert.IsType<ZLinkObjectReserveResult.Reserved>(await repository.ReserveAsync(request));
    }

    [Fact]
    public async Task CreatingAuthorityWithMissingRecordDoesNotWait()
    {
        var time = new ManualTimeProvider();
        var repository = new ZLinkInMemoryLocationStore(time);
        var owner = await ClaimAsync(repository, "missing-authority-owner");
        var descriptor = Descriptor("missing-authority", owner);
        await PublishAsync(repository, descriptor, ZLinkLocationWriteIntent.NewClaim);

        Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(Reservation("missing-authority", descriptor, owner))
        );
    }

    [Fact]
    public async Task UserSpotReleaseMeasuresWaitFromTheFirstInvalidOwnerRead()
    {
        var time = new ManualTimeProvider();
        var provider = new InspectAuthorityBatchLocationStore(
            new ZLinkInMemoryProviderLocationStore(time)
        );
        var repository = new ZLinkProviderLocationRepository(provider, time);
        var oldOwner = await ClaimAsync(repository, "scan-wait-spot-owner");
        var oldDescriptor = SpotReclaimDescriptor(
            "scan-wait-spot-source",
            oldOwner,
            ZLinkPlacementObjectKind.UserSpot
        );
        await PublishAsync(repository, oldDescriptor, ZLinkLocationWriteIntent.NewClaim);
        const string spotId = "scan-wait-spot";
        var original = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(
                Reservation(spotId, oldDescriptor, oldOwner, ZLinkPlacementObjectKind.UserSpot)
            )
        );
        _ = await repository.CommitAsync(
            original.Reservation,
            ZLinkUserSpotAuthorityPayloadCodec.Encode(
                new ZLinkUserSpotAuthorityPayload(
                    ZLinkUserSpotAuthorityState.Ready,
                    "player",
                    spotId,
                    oldOwner.OwnerId,
                    checked((ulong)oldOwner.LeaseGeneration),
                    "play",
                    oldDescriptor.Rid,
                    1
                )
            )
        );
        _ = await repository.ReleaseOwnerLeaseAsync(oldOwner);
        var newOwner = await ClaimAsync(repository, "scan-wait-new-owner");
        var newDescriptor = SpotReclaimDescriptor(
            "scan-wait-spot-target",
            newOwner,
            ZLinkPlacementObjectKind.UserSpot
        );
        await PublishAsync(repository, newDescriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation(
            spotId,
            newDescriptor,
            newOwner,
            ZLinkPlacementObjectKind.UserSpot
        );
        var scanStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseScan = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        IReadOnlyList<string> scannedKeys = [];
        provider.ScanOverride = async scan =>
        {
            var result = await provider.InnerScanAsync(scan);
            scannedKeys = result is ZLinkStoreScanResult.Page page
                ? page.Value.Items.Select(static item => item.Key.Value).ToArray()
                : [];
            scanStarted.TrySetResult();
            await releaseScan.Task;
            return result;
        };

        var pending = repository.ReserveAsync(request).AsTask();
        await scanStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Empty(scannedKeys);
        time.Advance(TimeSpan.FromSeconds(15));
        releaseScan.TrySetResult();

        Assert.IsType<ZLinkObjectReserveResult.Reserved>(await pending);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public async Task EndedUserSpotMemberReleaseWaitsForEachOwnerToken(
        bool inMemory,
        bool corruptRow
    )
    {
        var time = new ManualTimeProvider();
        var provider = new ZLinkInMemoryProviderLocationStore(time);
        IZLinkLocationRepository repository = inMemory
            ? new ZLinkInMemoryLocationStore(time)
            : new ZLinkProviderLocationRepository(provider, time);
        var spotOwner = await ClaimAsync(repository, "delayed-member-spot-owner");
        var spotDescriptor = SpotReclaimDescriptor(
            "delayed-member-spot",
            spotOwner,
            ZLinkPlacementObjectKind.UserSpot
        );
        await PublishAsync(repository, spotDescriptor, ZLinkLocationWriteIntent.NewClaim);
        var memberOwner = await ClaimAsync(repository, "delayed-member-owner");
        var memberDescriptor = MemberNodeDescriptor(memberOwner);
        await PublishAsync(repository, memberDescriptor, ZLinkLocationWriteIntent.NewClaim);
        const string spotId = "delayed-member-spot";
        var spot = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(
                Reservation(spotId, spotDescriptor, spotOwner, ZLinkPlacementObjectKind.UserSpot)
            )
        );
        _ = await repository.CommitAsync(
            spot.Reservation,
            ZLinkUserSpotAuthorityPayloadCodec.Encode(
                new ZLinkUserSpotAuthorityPayload(
                    ZLinkUserSpotAuthorityState.Ready,
                    "player",
                    spotId,
                    spotOwner.OwnerId,
                    checked((ulong)spotOwner.LeaseGeneration),
                    "play",
                    spotDescriptor.Rid,
                    1
                )
            )
        );
        var member = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(
                Reservation("delayed-member-actor", memberDescriptor, memberOwner)
            )
        );
        _ = await repository.CommitAsync(
            member.Reservation,
            MemberPayload(
                "delayed-member-actor",
                spotId,
                spot.Reservation.ObjectGeneration,
                memberOwner,
                memberDescriptor.Rid
            )
        );

        var corruptKey = AuthorityMetaKey("aa-corrupt-member");
        ZLinkStoreVersion corruptVersion = default;
        if (corruptRow)
        {
            var write = Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await provider.WriteAsync(
                    new(
                        [new ZLinkStoreCondition.Missing(corruptKey)],
                        [new ZLinkStoreMutation.Put(corruptKey, "{"u8.ToArray(), null)]
                    )
                )
            );
            corruptVersion = write.PutVersions[corruptKey];
        }

        _ = await repository.ReleaseOwnerLeaseAsync(spotOwner);
        var newOwner = await ClaimAsync(repository, "delayed-member-new-owner");
        var newDescriptor = Descriptor("delayed-member-target", newOwner);
        await PublishAsync(repository, newDescriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation(
            spotId,
            newDescriptor,
            newOwner,
            ZLinkPlacementObjectKind.UserSpot
        );
        var before = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await repository.ReadAuthorityAsync(spot.Reservation.Key)
        );

        var waitingForSpot = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.ReserveAsync(request)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, waitingForSpot.Kind);
        time.Advance(TimeSpan.FromSeconds(5));
        _ = await repository.ReleaseOwnerLeaseAsync(memberOwner);
        _ = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.ReserveAsync(request)
        );
        time.Advance(TimeSpan.FromSeconds(10));
        _ = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.ReserveAsync(request)
        );
        Assert.Equal(
            before.Snapshot.StoreVersion,
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(spot.Reservation.Key)
                )
                .Snapshot.StoreVersion
        );

        time.Advance(TimeSpan.FromSeconds(5));
        Assert.IsType<ZLinkObjectReserveResult.Reserved>(await repository.ReserveAsync(request));
        if (corruptRow)
        {
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                await repository.ReadAuthorityAsync(member.Reservation.Key)
            );
            var retained = Assert.IsType<ZLinkStoreReadResult.Found>(
                await provider.ReadAsync(corruptKey)
            );
            Assert.Equal(corruptVersion, retained.Value.Version);
            Assert.Equal("{"u8.ToArray(), retained.Value.Bytes.ToArray());
        }
    }

    private static async Task PublishAsync(
        IZLinkLocationRepository repository,
        ZLinkMeshNodeDescriptor descriptor,
        ZLinkLocationWriteIntent intent
    ) =>
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (await repository.UpdateMeshNodeAsync(descriptor, intent)).Status
        );

    private static ZLinkMeshNodeDescriptor MemberNodeDescriptor(ZLinkLocationOwnerToken owner) =>
        Descriptor("member-node", owner, actorLimit: 1) with
        {
            Endpoint = "tcp://127.0.0.1:7103",
            EntrySpotId = "play-entry-00000000-0000-4000-8000-000000000003",
        };

    private static byte[] MemberPayload(
        string actorId,
        string spotId,
        ulong spotGeneration,
        ZLinkLocationOwnerToken owner,
        RoutingId rid,
        ZLinkActorAuthorityState state = ZLinkActorAuthorityState.Ready
    ) =>
        ZLinkActorAuthorityPayloadCodec.Encode(
            new ZLinkActorAuthorityPayload(
                state,
                "player",
                actorId,
                spotId,
                spotGeneration,
                ZLinkSpotKind.User,
                owner.OwnerId,
                checked((ulong)owner.LeaseGeneration),
                "play",
                rid,
                1
            )
        );

    private static byte[] ActorPayload(
        string actorId,
        ZLinkMeshNodeDescriptor descriptor,
        ZLinkLocationOwnerToken owner,
        ZLinkActorAuthorityState state
    ) =>
        ZLinkActorAuthorityPayloadCodec.Encode(
            new ZLinkActorAuthorityPayload(
                state,
                "player",
                actorId,
                descriptor.EntrySpotId!,
                1,
                ZLinkSpotKind.Entry,
                owner.OwnerId,
                checked((ulong)owner.LeaseGeneration),
                descriptor.MeshName,
                descriptor.Rid,
                descriptor.LifecycleGeneration
            )
        );

    private static ZLinkOwnerLeaseReleaseWait ReleaseWait(IZLinkLocationRepository repository) =>
        repository switch
        {
            ZLinkProviderLocationRepository provider => provider.OwnerLeaseReleaseWaitTestAccess,
            ZLinkInMemoryLocationStore inMemory => inMemory.OwnerLeaseReleaseWaitTestAccess,
            _ => throw new ArgumentOutOfRangeException(nameof(repository)),
        };

    private static int ObservationCount(IZLinkLocationRepository repository) =>
        ReleaseWait(repository).Count;

    private static async Task WaitForFixedRidObservationsAsync(
        IZLinkLocationRepository repository,
        FixedRidTrackingLocationStore firstMeshStore,
        FixedRidTrackingLocationStore secondMeshStore
    )
    {
        const int maximumYields = 100_000;
        for (var attempt = 0; attempt < maximumYields; attempt++)
        {
            if (ObservationCount(repository) == 2)
                break;
            await Task.Yield();
        }

        Assert.Equal(2, ObservationCount(repository));
        Assert.Equal(0, firstMeshStore.DescriptorWriteCount);
        Assert.Equal(0, secondMeshStore.DescriptorWriteCount);
    }

    private static ServiceProvider CreateFixedRidHostServices(
        ManualTimeProvider time,
        IZLinkLocationStore store,
        string meshName,
        RoutingId fixedRid,
        TimeSpan fencingMargin
    )
    {
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
        {
            options.UseTestTimeProvider(time);
            options.AddLocationStore(store);
            options.ConfigureLocations().PollingInterval = TimeSpan.FromDays(1);
            options.ConfigureLocations().OwnerLeaseFencingMargin = fencingMargin;
            options
                .AddRouteMesh(meshName)
                .Listen("tcp://127.0.0.1:0")
                .SetRoutingId(fixedRid)
                .Objects()
                .Client();
        });
        return services.BuildServiceProvider();
    }

    private static IHostedService FrameworkHostedService(IServiceProvider services) =>
        services
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService);

    // The policy that a scenario name ends with; any other name keeps the descriptor.
    private static ZLinkMeshNodeDescriptor WithPolicy(
        ZLinkMeshNodeDescriptor descriptor,
        ZLinkPlacementObjectKind kind,
        string scenario
    )
    {
        ZLinkObjectMaintenancePolicyKind? policy =
            scenario.EndsWith("recreate", StringComparison.OrdinalIgnoreCase)
                ? ZLinkObjectMaintenancePolicyKind.Recreate
            : scenario.EndsWith("preserve", StringComparison.OrdinalIgnoreCase)
                ? ZLinkObjectMaintenancePolicyKind.Snapshot
            : scenario == "targetUnspecified" ? ZLinkObjectMaintenancePolicyKind.Unspecified
            : null;
        return policy is not { } selected
            ? descriptor
            : descriptor with
            {
                ObjectCapabilities =
                [
                    .. descriptor.ObjectCapabilities.Select(capability =>
                        capability.ObjectKind == kind
                            ? capability with
                            {
                                Policy = selected,
                                HasSnapshotAdapter =
                                    selected == ZLinkObjectMaintenancePolicyKind.Snapshot,
                            }
                            : capability
                    ),
                ],
            };
    }

    private static ZLinkMeshNodeDescriptor SpotReclaimDescriptor(
        string node,
        ZLinkLocationOwnerToken owner,
        ZLinkPlacementObjectKind kind
    )
    {
        var descriptor = Descriptor(node, owner);
        return descriptor with
        {
            ObjectCapabilities =
            [
                .. descriptor.ObjectCapabilities.Where(c =>
                    c.ObjectKind == ZLinkPlacementObjectKind.Actor
                ),
                new ZLinkObjectCapability(
                    kind,
                    "player",
                    ZLinkObjectMaintenancePolicyKind.Disabled,
                    false,
                    100
                ),
            ],
            Capacity = descriptor.Capacity with
            {
                SpotTypes = [new ZLinkSpotTypeCapacity(kind, "player", 0, 0, 100)],
            },
        };
    }

    [Theory]
    [InlineData("expired", false)]
    [InlineData("expired", true)]
    [InlineData("live", false)]
    [InlineData("live", true)]
    [InlineData("liveDescriptorGone", false)]
    [InlineData("liveDescriptorGone", true)]
    [InlineData("recreate", false)]
    [InlineData("recreate", true)]
    [InlineData("typeMismatch", false)]
    [InlineData("typeMismatch", true)]
    [InlineData("race", false)]
    [InlineData("race", true)]
    [InlineData("differentLeaseGeneration", false)]
    [InlineData("differentLeaseGeneration", true)]
    [InlineData("capacityRace", false)]
    [InlineData("relocation", false)]
    [InlineData("relocation", true)]
    [InlineData("relocationRecreate", false)]
    [InlineData("relocationRecreate", true)]
    [InlineData("preserve", false)]
    [InlineData("preserve", true)]
    [InlineData("relocationPreserve", false)]
    [InlineData("relocationPreserve", true)]
    public async Task EndedActiveActorRecreation(string scenario, bool inMemory)
    {
        var time = new ManualTimeProvider();
        var provider = new InspectAuthorityBatchLocationStore(
            new ZLinkInMemoryProviderLocationStore(time)
        );
        IZLinkLocationRepository repository = inMemory
            ? new ZLinkInMemoryLocationStore(time)
            : new ZLinkProviderLocationRepository(provider, time);
        var oldOwner = await ClaimAsync(repository, "reclaim-old");
        var oldDescriptor = Descriptor("source", oldOwner, 1);
        _ = await repository.UpdateMeshNodeAsync(oldDescriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation("reclaim-actor", oldDescriptor, oldOwner);
        var first = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(request)
        );
        var relocating = scenario.StartsWith("relocation", StringComparison.Ordinal);
        var readyPayload = relocating
            ? ZLinkRelocationAuthorityPayloadCodec.Encode(
                new ZLinkRelocationAuthorityPayload(
                    "reclaim-relocation",
                    0,
                    Guid.NewGuid(),
                    1,
                    new byte[32],
                    "reclaim-target",
                    1,
                    new byte[] { 9 }
                )
            )
            : ActorPayload(
                "reclaim-actor",
                oldDescriptor,
                oldOwner,
                ZLinkActorAuthorityState.Ready
            );
        _ = Assert.IsType<ZLinkObjectCreationCompleteResult.Created>(
            await repository.CompleteCreationAsync(
                first.Reservation,
                new ZLinkObjectCreationCompletion.Created(
                    readyPayload,
                    new ZLinkCreationTerminalPublication(
                        new ZLinkCreationOperationId(RoutingId.From("source"), 1, 1, 1),
                        new byte[] { 1 },
                        DateTimeOffset.UtcNow.AddMinutes(5)
                    )
                )
            )
        );
        if (scenario == "liveDescriptorGone")
            _ = await repository.RemoveMeshNodeAsync(request.TargetDescriptor, oldOwner);
        if (scenario == "expired")
            time.Advance(TimeSpan.FromMinutes(3));
        else if (scenario is not "live" and not "liveDescriptorGone")
            await repository.ReleaseOwnerLeaseAsync(oldOwner);
        if (scenario == "differentLeaseGeneration")
            _ = await ClaimAsync(repository, oldOwner.OwnerId);
        var newOwner = await ClaimAsync(repository, "reclaim-new");
        var newDescriptor = Descriptor("target", newOwner, 1);
        newDescriptor = WithPolicy(newDescriptor, ZLinkPlacementObjectKind.Actor, scenario);
        _ = await repository.UpdateMeshNodeAsync(newDescriptor, ZLinkLocationWriteIntent.NewClaim);
        var next = Reservation("reclaim-actor", newDescriptor, newOwner) with
        {
            StableType = scenario == "typeMismatch" ? "different" : "player",
        };
        if (
            scenario
            is "expired"
                or "recreate"
                or "preserve"
                or "race"
                or "differentLeaseGeneration"
                or "capacityRace"
        )
        {
            var releaseWait = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await repository.ReserveAsync(next)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, releaseWait.Kind);
            time.Advance(TimeSpan.FromSeconds(15));
        }
        if (relocating)
        {
            Assert.IsType<ZLinkObjectReserveResult.AlreadyExists>(
                await repository.ReserveAsync(next)
            );
            var retained = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(request.Key)
            );
            Assert.Equal(first.Reservation.ObjectGeneration, retained.Snapshot.ObjectGeneration);
            Assert.Equal(readyPayload, retained.Snapshot.Payload.ToArray());
        }
        else if (scenario == "capacityRace")
        {
            ZLinkObjectReserveResult? winner = null;
            provider.Inspect = async batch =>
            {
                if (
                    !batch
                        .Mutations.OfType<ZLinkStoreMutation.Delete>()
                        .Any(delete =>
                            delete.Key == ZLinkProviderLocationRepository.AuthorityMetaKey(next.Key)
                        )
                )
                    return;
                provider.Inspect = null;
                winner = await repository.ReserveAsync(next);
            };
            var loser = await repository.ReserveAsync(next);
            Assert.IsType<ZLinkObjectReserveResult.Reserved>(winner);
            Assert.IsType<ZLinkObjectReserveResult.Conflict>(loser);
        }
        else if (scenario == "race")
        {
            var results = await Task.WhenAll(
                repository.ReserveAsync(next).AsTask(),
                repository.ReserveAsync(next).AsTask()
            );
            Assert.Single(results.OfType<ZLinkObjectReserveResult.Reserved>());
        }
        else
        {
            var result = await repository.ReserveAsync(next);
            if (scenario is "live" or "liveDescriptorGone")
                Assert.IsType<ZLinkObjectReserveResult.AlreadyExists>(result);
            else if (scenario == "typeMismatch")
                Assert.IsType<ZLinkObjectReserveResult.TypeMismatch>(result);
            else
            {
                var created = Assert.IsType<ZLinkObjectReserveResult.Reserved>(result);
                Assert.True(
                    created.Reservation.ObjectGeneration > first.Reservation.ObjectGeneration
                );
                var current = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(next.Key)
                );
                Assert.Equal(next.CreatingPayload.ToArray(), current.Snapshot.Payload.ToArray());
            }
        }
    }

    // Location runtime §10: a MeshNode NewClaim whose result was lost is
    // repeated with a new write time; reading the key confirms the first claim.
    [Fact]
    public async Task RepeatedMeshNodeNewClaimAfterLostResponseIsConfirmed()
    {
        var repository = new ZLinkProviderLocationRepository(
            new ZLinkInMemoryProviderLocationStore()
        );
        var owner = await ClaimAsync(repository, "claim-retry-owner");
        var other = await ClaimAsync(repository, "claim-retry-other");
        var descriptor = Descriptor("target", owner) with
        {
            UpdatedAt = DateTimeOffset.FromUnixTimeMilliseconds(1_000),
        };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim)
            ).Status
        );

        var retry = await repository.UpdateMeshNodeAsync(
            descriptor with
            {
                UpdatedAt = DateTimeOffset.FromUnixTimeMilliseconds(2_000),
            },
            ZLinkLocationWriteIntent.NewClaim
        );
        Assert.Equal(ZLinkLocationWriteStatus.Stored, retry.Status);
        Assert.NotEqual(0UL, retry.Generation);

        var foreign = await repository.UpdateMeshNodeAsync(
            descriptor with
            {
                OwnerId = other.OwnerId,
                LeaseGeneration = other.LeaseGeneration,
            },
            ZLinkLocationWriteIntent.NewClaim
        );
        Assert.Equal(ZLinkLocationWriteStatus.RejectedConflict, foreign.Status);
        var changed = await repository.UpdateMeshNodeAsync(
            descriptor with
            {
                Endpoint = "tcp://127.0.0.1:7999",
            },
            ZLinkLocationWriteIntent.NewClaim
        );
        Assert.Equal(ZLinkLocationWriteStatus.RejectedConflict, changed.Status);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RepeatedMeshNodeNewClaimWithDifferentWriteTimeIsStored(bool inMemory)
    {
        var time = new ManualTimeProvider();
        IZLinkLocationRepository repository = inMemory
            ? new ZLinkInMemoryLocationStore(time)
            : new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(time));
        var owner = await ClaimAsync(repository, "new-claim-retry-owner");
        var other = await ClaimAsync(repository, "new-claim-retry-other");
        var descriptor = Descriptor("new-claim-retry-target", owner);

        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim)
            ).Status
        );

        time.Advance(TimeSpan.FromSeconds(1));
        var retry = await repository.UpdateMeshNodeAsync(
            descriptor with
            {
                UpdatedAt = time.GetUtcNow(),
            },
            ZLinkLocationWriteIntent.NewClaim
        );
        Assert.Equal(ZLinkLocationWriteStatus.Stored, retry.Status);

        var takeover = await repository.UpdateMeshNodeAsync(
            descriptor with
            {
                UpdatedAt = time.GetUtcNow(),
            },
            ZLinkLocationWriteIntent.Takeover
        );
        Assert.Equal(ZLinkLocationWriteStatus.IgnoredStale, takeover.Status);

        var changed = await repository.UpdateMeshNodeAsync(
            descriptor with
            {
                Endpoint = "tcp://127.0.0.1:7999",
            },
            ZLinkLocationWriteIntent.NewClaim
        );
        Assert.Equal(ZLinkLocationWriteStatus.RejectedConflict, changed.Status);

        var foreign = await repository.UpdateMeshNodeAsync(
            descriptor with
            {
                OwnerId = other.OwnerId,
                LeaseGeneration = other.LeaseGeneration,
            },
            ZLinkLocationWriteIntent.NewClaim
        );
        Assert.Equal(ZLinkLocationWriteStatus.RejectedConflict, foreign.Status);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RepeatedMeshNodeSameRevisionRenewWithDifferentWriteTimeIsStored(bool inMemory)
    {
        var time = new ManualTimeProvider();
        IZLinkLocationRepository repository = inMemory
            ? new ZLinkInMemoryLocationStore(time)
            : new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(time));
        var owner = await ClaimAsync(repository, "renew-retry-owner");
        var other = await ClaimAsync(repository, "renew-retry-other");
        var descriptor = Descriptor("renew-retry-target", owner);

        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim)
            ).Status
        );

        time.Advance(TimeSpan.FromSeconds(1));
        var retry = await repository.UpdateMeshNodeAsync(
            descriptor with
            {
                UpdatedAt = time.GetUtcNow(),
            },
            ZLinkLocationWriteIntent.Renew
        );
        Assert.Equal(ZLinkLocationWriteStatus.Stored, retry.Status);

        var changed = await repository.UpdateMeshNodeAsync(
            descriptor with
            {
                Endpoint = "tcp://127.0.0.1:7999",
            },
            ZLinkLocationWriteIntent.Renew
        );
        Assert.Equal(ZLinkLocationWriteStatus.IgnoredStale, changed.Status);

        var foreign = await repository.UpdateMeshNodeAsync(
            descriptor with
            {
                OwnerId = other.OwnerId,
                LeaseGeneration = other.LeaseGeneration,
            },
            ZLinkLocationWriteIntent.Renew
        );
        Assert.Equal(ZLinkLocationWriteStatus.IgnoredStale, foreign.Status);
    }

    [Fact]
    public async Task ReplacedDescriptorLifecycleReleasesReservedCapacity()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "restarted-owner");
        var descriptor = Descriptor("target", owner, actorLimit: 1);
        _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation("restarted-reservation", descriptor, owner);
        var first = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(request)
        );
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            await repository.RemoveMeshNodeAsync(request.TargetDescriptor, owner)
        );
        var replacement = descriptor with { LifecycleGeneration = 2 };
        _ = await repository.UpdateMeshNodeAsync(replacement, ZLinkLocationWriteIntent.NewClaim);
        var next = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(Reservation("restarted-reservation", replacement, owner))
        );
        Assert.NotEqual(first.Reservation.StoreVersion, next.Reservation.StoreVersion);
        Assert.IsType<ZLinkObjectCommitResult.Stale>(
            await repository.CommitAsync(first.Reservation, new byte[] { 1 })
        );
    }

    [Fact]
    public async Task LateCommitWinsAgainstReservationReleaseBatch()
    {
        var provider = new InspectAuthorityBatchLocationStore(
            new ZLinkInMemoryProviderLocationStore()
        );
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "late-commit-owner");
        var descriptor = Descriptor("target", owner);
        _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation("late-commit", descriptor, owner);
        var reservation = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(await repository.ReserveAsync(request))
            .Reservation;
        await repository.RemoveMeshNodeAsync(request.TargetDescriptor, owner);
        var committed = false;
        provider.Inspect = async batch =>
        {
            Assert.Contains(batch.Mutations, mutation => mutation is ZLinkStoreMutation.Delete);
            provider.Inspect = null;
            _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
            Assert.IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reservation, new byte[] { 1 })
            );
            committed = true;
        };
        Assert.False(
            await repository.ReleaseEndedReservationAsync(request.Key, reservation.StoreVersion)
        );
        Assert.True(committed);
    }

    [Theory]
    [InlineData("live")]
    [InlineData("expired")]
    [InlineData("missingCapacity")]
    [InlineData("underflow")]
    public async Task EndedReservationReleaseFencesAuthorityAndCapacity(string scenario)
    {
        var time = new ManualTimeProvider();
        var provider = new ZLinkInMemoryProviderLocationStore(time);
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "release-owner");
        var descriptor = Descriptor("target", owner);
        _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation("release-reservation", descriptor, owner);
        var reservation = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(await repository.ReserveAsync(request))
            .Reservation;
        if (scenario == "expired")
            time.Advance(TimeSpan.FromMinutes(3));
        else if (scenario != "live")
            await repository.ReleaseOwnerLeaseAsync(owner);
        var capacityKey = CapacityKey(descriptor, pending: true);
        if (scenario == "missingCapacity" || scenario == "underflow")
        {
            var capacity = Assert.IsType<ZLinkStoreReadResult.Found>(
                await provider.ReadAsync(capacityKey)
            );
            ZLinkStoreMutation mutation =
                scenario == "missingCapacity"
                    ? new ZLinkStoreMutation.Delete(capacityKey)
                    : new ZLinkStoreMutation.Put(capacityKey, "0"u8.ToArray(), null);
            await provider.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Version(capacityKey, capacity.Value.Version)],
                    [mutation]
                )
            );
        }
        if (scenario == "underflow")
        {
            var capacityBefore = Assert.IsType<ZLinkStoreReadResult.Found>(
                await provider.ReadAsync(capacityKey)
            );
            var corrupt = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await repository.ReleaseEndedReservationAsync(request.Key, reservation.StoreVersion)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DataLost, corrupt.Kind);
            var capacityAfter = Assert.IsType<ZLinkStoreReadResult.Found>(
                await provider.ReadAsync(capacityKey)
            );
            Assert.Equal(capacityBefore.Value.Version, capacityAfter.Value.Version);
            Assert.Equal(capacityBefore.Value.Bytes.ToArray(), capacityAfter.Value.Bytes.ToArray());
            Assert.Equal(
                reservation.StoreVersion,
                Assert
                    .IsType<ZLinkAuthorityReadResult.Found>(
                        await repository.ReadAuthorityAsync(request.Key)
                    )
                    .Snapshot.StoreVersion
            );
        }
        else if (scenario == "missingCapacity")
        {
            var corrupt = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await repository.ReleaseEndedReservationAsync(request.Key, reservation.StoreVersion)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DataLost, corrupt.Kind);
            Assert.IsType<ZLinkStoreReadResult.Missing>(await provider.ReadAsync(capacityKey));
            Assert.Equal(
                reservation.StoreVersion,
                Assert
                    .IsType<ZLinkAuthorityReadResult.Found>(
                        await repository.ReadAuthorityAsync(request.Key)
                    )
                    .Snapshot.StoreVersion
            );
        }
        else
        {
            Assert.Equal(
                scenario != "live",
                await repository.ReleaseEndedReservationAsync(request.Key, reservation.StoreVersion)
            );
            if (scenario == "live")
                Assert.IsType<ZLinkObjectCommitResult.Committed>(
                    await repository.CommitAsync(reservation, new byte[] { 1 })
                );
            else
                Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                    await repository.ReadAuthorityAsync(request.Key)
                );
        }
    }

    [Fact]
    public async Task CommitWinsBeforeEndedReservationRelease()
    {
        var repository = new ZLinkProviderLocationRepository(
            new ZLinkInMemoryProviderLocationStore()
        );
        var owner = await ClaimAsync(repository, "commit-owner");
        var descriptor = Descriptor("target", owner);
        _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation("commit-wins", descriptor, owner);
        var reservation = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(await repository.ReserveAsync(request))
            .Reservation;
        Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(reservation, new byte[] { 1 })
        );
        await repository.ReleaseOwnerLeaseAsync(owner);
        Assert.False(
            await repository.ReleaseEndedReservationAsync(request.Key, reservation.StoreVersion)
        );
        Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await repository.ReadAuthorityAsync(request.Key)
        );
    }

    [Theory]
    [InlineData("Reserve", false, false)]
    [InlineData("Commit", false, false)]
    [InlineData("Abort", false, false)]
    [InlineData("Reserve", true, false)]
    [InlineData("Commit", true, false)]
    [InlineData("Abort", true, false)]
    [InlineData("Reserve", false, true)]
    [InlineData("Commit", false, true)]
    [InlineData("Abort", false, true)]
    [InlineData("Reserve", true, true)]
    [InlineData("Commit", true, true)]
    [InlineData("Abort", true, true)]
    public async Task CreationTransitionsFenceOwnerLeaseAndDescriptorVersion(
        string transition,
        bool republish,
        bool userSpot
    )
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new InspectAuthorityBatchLocationStore(inner);
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "creation-owner");
        var descriptor = Descriptor("creation-node", owner);
        await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation(
            "creation-actor",
            descriptor,
            owner,
            userSpot ? ZLinkPlacementObjectKind.UserSpot : ZLinkPlacementObjectKind.Actor
        );
        var reservation = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(await repository.ReserveAsync(request))
            .Reservation;
        if (transition == "Reserve")
            await repository.AbortAsync(reservation);
        var descriptorKey = ZLinkProviderLocationRepository.MeshKey(
            descriptor.MeshName,
            descriptor.Rid
        );
        var read = Assert.IsType<ZLinkStoreReadResult.Found>(await inner.ReadAsync(descriptorKey));
        var writes = new List<ZLinkStoreWriteRequest>();
        provider.Inspect = async write =>
        {
            if (write.Mutations.Count == 0)
            {
                Assert.All(
                    write.Conditions,
                    condition => Assert.IsType<ZLinkStoreCondition.SumAtMost>(condition)
                );
                return;
            }
            writes.Add(write);
            if (republish && writes.Count == 1)
                Assert.IsType<ZLinkStoreWriteResult.Applied>(
                    await inner.WriteAsync(
                        new ZLinkStoreWriteRequest(
                            [],
                            [new ZLinkStoreMutation.Put(descriptorKey, read.Value.Bytes, null)]
                        )
                    )
                );
        };
        switch (transition)
        {
            case "Reserve":
                reservation = Assert
                    .IsType<ZLinkObjectReserveResult.Reserved>(
                        await repository.ReserveAsync(request)
                    )
                    .Reservation;
                break;
            case "Commit":
                Assert.IsType<ZLinkObjectCommitResult.Committed>(
                    await repository.CommitAsync(reservation, new byte[] { 9 })
                );
                break;
            case "Abort":
                Assert.IsType<ZLinkObjectAbortResult.Aborted>(
                    await repository.AbortAsync(reservation)
                );
                break;
        }
        Assert.Equal(republish ? 2 : 1, writes.Count);
        var isolation = new ZLinkStoreCondition.Missing(
            new ZLinkStoreKey(
                $"authority-isolation\0{(userSpot ? "spot" : "actor")}\0creation-actor"
            )
        );
        var requestKey = ZLinkProviderLocationRepository.CreationRequestKey(
            reservation.ReservationVersion
        );
        foreach (var write in writes)
        {
            Assert.Contains(isolation, write.Conditions);
            Assert.Equal(
                transition == "Reserve" ? (userSpot ? 8 : 7) : 3,
                write.Conditions.Count(condition => condition != isolation)
            );
            if (transition == "Reserve")
            {
                Assert.Contains(new ZLinkStoreCondition.Missing(requestKey), write.Conditions);
                var put = Assert.Single(
                    write.Mutations.OfType<ZLinkStoreMutation.Put>(),
                    p => p.Key == requestKey
                );
                Assert.Equal(request.CreationRequest.ToArray(), put.Bytes.ToArray());
                Assert.Null(put.Retention);
            }
            else
            {
                Assert.Contains(new ZLinkStoreMutation.Delete(requestKey), write.Mutations);
            }
        }
        if (transition != "Reserve")
            Assert.IsType<ZLinkStoreReadResult.Missing>(await inner.ReadAsync(requestKey));
        Assert.Equal(
            transition == "Reserve" ? (userSpot ? 2 : 1) : 0,
            writes[0].Conditions.OfType<ZLinkStoreCondition.SumAtMost>().Count()
        );
        Assert.Contains(
            writes[0].Conditions,
            c =>
                c is ZLinkStoreCondition.Value v
                && v.Key == ZLinkProviderLocationRepository.OwnerKey(owner.OwnerId)
        );
        Assert.Contains(
            writes[0].Conditions,
            c =>
                c is ZLinkStoreCondition.Version v
                && v.Key == descriptorKey
                && v.Expected == read.Value.Version
        );
        if (republish)
        {
            var refreshed = Assert.IsType<ZLinkStoreReadResult.Found>(
                await inner.ReadAsync(descriptorKey)
            );
            Assert.Contains(
                writes[1].Conditions,
                c =>
                    c is ZLinkStoreCondition.Version v
                    && v.Key == descriptorKey
                    && v.Expected == refreshed.Value.Version
            );
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PreviousLifecycleCommitIsRejectedOrAcceptedCreationCompletesWhileTargetDraining(
        bool changeLifecycle
    )
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new InspectAuthorityBatchLocationStore(inner);
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "creation-owner");
        var descriptor = Descriptor("creation-node", owner);
        await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var reservation = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(Reservation("creation-actor", descriptor, owner))
            )
            .Reservation;
        var descriptorKey = ZLinkProviderLocationRepository.MeshKey(
            descriptor.MeshName,
            descriptor.Rid
        );
        async Task Republish()
        {
            var read = Assert.IsType<ZLinkStoreReadResult.Found>(
                await inner.ReadAsync(descriptorKey)
            );
            var record = JsonNode.Parse(read.Value.Bytes.Span)!.AsObject();
            if (changeLifecycle)
                record["descriptor"]!["lifecycleGeneration"] = "2";
            else
                record["descriptor"]!["state"] = "draining";
            await inner.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [],
                    [
                        new ZLinkStoreMutation.Put(
                            descriptorKey,
                            Encoding.UTF8.GetBytes(record.ToJsonString()),
                            null
                        ),
                    ]
                )
            );
        }
        var attempts = 0;
        provider.Inspect = async _ =>
        {
            if (++attempts == 1 && changeLifecycle)
                await Republish();
        };
        if (changeLifecycle)
        {
            Assert.IsType<ZLinkObjectCommitResult.Stale>(
                await repository.CommitAsync(reservation, new byte[] { 9 })
            );
            Assert.Equal(1, attempts);
        }
        else
        {
            await Republish();
            Assert.IsType<ZLinkObjectCreationCompleteResult.Created>(
                await repository.CompleteCreationAsync(
                    reservation,
                    new ZLinkObjectCreationCompletion.Created(
                        new byte[] { 9 },
                        new ZLinkCreationTerminalPublication(
                            new ZLinkCreationOperationId(RoutingId.From("source"), 1, 1, 1),
                            new byte[] { 1 },
                            DateTimeOffset.UtcNow.AddMinutes(5)
                        )
                    )
                )
            );
        }
    }

    [Theory]
    [InlineData(1)]
    [InlineData(10)]
    public async Task DeleteRetriesAnAuthorityBatchConflict(int conflicts)
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new DeleteCapacityContentionStore(inner) { RemainingConflicts = conflicts };
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "delete-capacity-conflict");
        var descriptor = Descriptor("source", owner);
        _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation("actor:delete-capacity-conflict", descriptor, owner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(request)
        );
        var created = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reserved.Reservation, new byte[] { 0x33 })
            )
            .Snapshot;

        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
            await repository.CompareExchangeAuthorityAsync(
                request.Key,
                created.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            )
        );
        Assert.Equal(conflicts + 1, provider.DeleteAttempts);
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await repository.ReadAuthorityAsync(request.Key)
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReincarnateIssuesBothGenerationsAndPreservesOwnerCapacity(bool opaqueProvider)
    {
        var time = new ManualTimeProvider();
        var provider = new ZLinkInMemoryProviderLocationStore(time);
        IZLinkLocationRepository repository = opaqueProvider
            ? new ZLinkProviderLocationRepository(provider)
            : new ZLinkInMemoryLocationStore(time);
        var owner = await ClaimAsync(repository, "reincarnate-owner");
        var descriptor = Descriptor("source", owner, actorLimit: 1);
        _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation("actor:reincarnate", descriptor, owner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(request)
        );
        var before = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reserved.Reservation, new byte[] { 2 })
            )
            .Snapshot;
        var capacityBefore = await provider.ReadAsync(CapacityKey(descriptor));

        var competitors = await Task.WhenAll(
            Enumerable
                .Range(0, 2)
                .Select(_ =>
                    repository
                        .CompareExchangeAuthorityAsync(
                            request.Key,
                            before.StoreVersion,
                            new ZLinkAuthorityMutation.Put(
                                new byte[] { 3 },
                                ZLinkAuthorityGenerationTransition.Reincarnate,
                                null,
                                null
                            )
                        )
                        .AsTask()
                )
        );
        var after = Assert
            .Single(competitors.OfType<ZLinkAuthorityCompareExchangeResult.Stored>())
            .Snapshot;
        Assert.Single(competitors.OfType<ZLinkAuthorityCompareExchangeResult.Conflict>());

        Assert.True(after.ObjectGeneration > before.ObjectGeneration);
        Assert.True(after.AuthorityOwnerGeneration > before.AuthorityOwnerGeneration);
        Assert.NotEqual(before.StoreVersion, after.StoreVersion);
        Assert.Equal(before.OwnerId, after.OwnerId);
        Assert.Equal(before.OwnerLeaseGeneration, after.OwnerLeaseGeneration);
        Assert.Equal(before.Allocation, after.Allocation);
        Assert.Null(after.ReservedCreation);
        Assert.Equal(new byte[] { 3 }, after.Payload.ToArray());
        AssertAuthorityUnchanged(
            after,
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(request.Key)
                )
                .Snapshot
        );
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Conflict>(
            await repository.CompareExchangeAuthorityAsync(
                request.Key,
                before.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            )
        );
        Assert.IsType<ZLinkObjectReserveResult.PlacementCapacityExhausted>(
            await repository.ReserveAsync(Reservation("actor:capacity", descriptor, owner))
        );
        if (opaqueProvider)
        {
            var capacityAfter = Assert.IsType<ZLinkStoreReadResult.Found>(
                await provider.ReadAsync(CapacityKey(descriptor))
            );
            var originalCapacity = Assert.IsType<ZLinkStoreReadResult.Found>(capacityBefore);
            Assert.Equal(originalCapacity.Value.Version, capacityAfter.Value.Version);
            Assert.Equal(
                originalCapacity.Value.Bytes.ToArray(),
                capacityAfter.Value.Bytes.ToArray()
            );
            Assert.Equal("3", await ReadCounterAsync(provider, ObjectCounterKey(request.Key)));
            Assert.Equal(
                "3",
                await ReadCounterAsync(provider, AuthorityOwnerCounterKey(request.Key))
            );
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task ReincarnateRejectsReservedAndExpiredOwnerWithoutChangingAuthority(
        bool opaqueProvider,
        bool expiredOwner
    )
    {
        var time = new ManualTimeProvider();
        var provider = new ZLinkInMemoryProviderLocationStore(time);
        IZLinkLocationRepository repository = opaqueProvider
            ? new ZLinkProviderLocationRepository(provider)
            : new ZLinkInMemoryLocationStore(time);
        var owner = await ClaimAsync(repository, "reincarnate-reject-owner");
        var descriptor = Descriptor("source", owner);
        _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation("actor:reincarnate-reject", descriptor, owner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(request)
        );
        if (expiredOwner)
        {
            Assert.IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reserved.Reservation, new byte[] { 2 })
            );
            time.Advance(TimeSpan.FromMinutes(2));
        }
        var before = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(request.Key)
            )
            .Snapshot;
        var capacityBefore = await provider.ReadAsync(
            CapacityKey(descriptor, pending: !expiredOwner)
        );

        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Conflict>(
            await repository.CompareExchangeAuthorityAsync(
                request.Key,
                before.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    new byte[] { 3 },
                    ZLinkAuthorityGenerationTransition.Reincarnate,
                    null,
                    null
                )
            )
        );
        AssertAuthorityUnchanged(
            before,
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(request.Key)
                )
                .Snapshot
        );
        if (opaqueProvider)
        {
            var capacityAfter = Assert.IsType<ZLinkStoreReadResult.Found>(
                await provider.ReadAsync(CapacityKey(descriptor, pending: !expiredOwner))
            );
            var originalCapacity = Assert.IsType<ZLinkStoreReadResult.Found>(capacityBefore);
            Assert.Equal(originalCapacity.Value.Version, capacityAfter.Value.Version);
            Assert.Equal(
                originalCapacity.Value.Bytes.ToArray(),
                capacityAfter.Value.Bytes.ToArray()
            );
            Assert.Equal("2", await ReadCounterAsync(provider, ObjectCounterKey(request.Key)));
            Assert.Equal(
                "2",
                await ReadCounterAsync(provider, AuthorityOwnerCounterKey(request.Key))
            );
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReincarnateCounterExhaustionLeavesBothCountersAndAuthorityUnchanged(
        bool ownerCounterExhausted
    )
    {
        var provider = new ZLinkInMemoryProviderLocationStore(new ManualTimeProvider());
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "reincarnate-exhaust-owner");
        var descriptor = Descriptor("source", owner);
        _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation("actor:reincarnate-exhaust", descriptor, owner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(request)
        );
        var before = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reserved.Reservation, new byte[] { 2 })
            )
            .Snapshot;
        var exhaustedKey = ownerCounterExhausted
            ? AuthorityOwnerCounterKey(request.Key)
            : ObjectCounterKey(request.Key);
        var unchangedKey = ownerCounterExhausted
            ? ObjectCounterKey(request.Key)
            : AuthorityOwnerCounterKey(request.Key);
        await SeedCounterAsync(provider, exhaustedKey, long.MaxValue.ToString());

        Assert.IsType<ZLinkAuthorityCompareExchangeResult.GenerationExhausted>(
            await repository.CompareExchangeAuthorityAsync(
                request.Key,
                before.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    new byte[] { 3 },
                    ZLinkAuthorityGenerationTransition.Reincarnate,
                    null,
                    null
                )
            )
        );
        AssertAuthorityUnchanged(
            before,
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(request.Key)
                )
                .Snapshot
        );
        Assert.Equal(long.MaxValue.ToString(), await ReadCounterAsync(provider, exhaustedKey));
        Assert.Equal("2", await ReadCounterAsync(provider, unchangedKey));
    }

    [Fact]
    public async Task ReincarnateCounterConditionsRejectPartialBatchChanges()
    {
        var inner = new ZLinkInMemoryProviderLocationStore(new ManualTimeProvider());
        var provider = new InspectAuthorityBatchLocationStore(inner);
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "reincarnate-batch-owner");
        var descriptor = Descriptor("source", owner);
        _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation("actor:reincarnate-batch", descriptor, owner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(request)
        );
        var before = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reserved.Reservation, new byte[] { 2 })
            )
            .Snapshot;
        var observed = 0;
        provider.Inspect = async batch =>
        {
            observed++;
            foreach (
                var counterKey in new[]
                {
                    ObjectCounterKey(request.Key),
                    AuthorityOwnerCounterKey(request.Key),
                }
            )
            {
                var counterCondition = Assert.Single(
                    batch.Conditions.OfType<ZLinkStoreCondition.Version>(),
                    condition => condition.Key == counterKey
                );
                var invalid = new ZLinkStoreWriteRequest(
                    batch
                        .Conditions.Select(condition =>
                            condition == counterCondition
                                ? new ZLinkStoreCondition.Value(counterKey, new byte[] { 0 })
                                : condition
                        )
                        .ToArray(),
                    batch.Mutations
                );
                Assert.IsType<ZLinkStoreWriteResult.Conflict>(await inner.WriteAsync(invalid));
                Assert.Equal("2", await ReadCounterAsync(inner, ObjectCounterKey(request.Key)));
                Assert.Equal(
                    "2",
                    await ReadCounterAsync(inner, AuthorityOwnerCounterKey(request.Key))
                );
                AssertAuthorityUnchanged(
                    before,
                    Assert
                        .IsType<ZLinkAuthorityReadResult.Found>(
                            await repository.ReadAuthorityAsync(request.Key)
                        )
                        .Snapshot
                );
            }
        };
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await repository.CompareExchangeAuthorityAsync(
                request.Key,
                before.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    new byte[] { 3 },
                    ZLinkAuthorityGenerationTransition.Reincarnate,
                    null,
                    null
                )
            )
        );
        Assert.Equal(1, observed);
        Assert.Equal("3", await ReadCounterAsync(inner, ObjectCounterKey(request.Key)));
        Assert.Equal("3", await ReadCounterAsync(inner, AuthorityOwnerCounterKey(request.Key)));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReincarnateRejectsPreparedAggregateFence(bool opaqueProvider)
    {
        var time = new ManualTimeProvider();
        var provider = new ZLinkInMemoryProviderLocationStore(time);
        IZLinkLocationRepository repository = opaqueProvider
            ? new ZLinkProviderLocationRepository(provider)
            : new ZLinkInMemoryLocationStore(time);
        var owner = await ClaimAsync(repository, "reincarnate-fence-owner");
        var targetOwner = await ClaimAsync(repository, "reincarnate-fence-target");
        var descriptor = Descriptor("source", owner);
        var target = Descriptor("target", targetOwner);
        _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        _ = await repository.UpdateMeshNodeAsync(target, ZLinkLocationWriteIntent.NewClaim);
        const string actorId = "actor:reincarnate-fence";
        var request = Reservation(actorId, descriptor, owner);
        var payload = ActorPayload(actorId, descriptor, owner, ZLinkActorAuthorityState.Ready);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(request)
        );
        var created = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reserved.Reservation, payload)
            )
            .Snapshot;
        var aggregate = AggregateRequest(
            [AggregateParticipant(request.Key, created.StoreVersion, payload, 0)],
            target,
            targetOwner
        );
        Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(aggregate)
        );
        var before = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(request.Key)
            )
            .Snapshot;
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Conflict>(
            await repository.CompareExchangeAuthorityAsync(
                request.Key,
                before.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    new byte[] { 3 },
                    ZLinkAuthorityGenerationTransition.Reincarnate,
                    null,
                    null
                )
            )
        );
        AssertAuthorityUnchanged(
            before,
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(request.Key)
                )
                .Snapshot
        );
    }

    private static void AssertAuthorityUnchanged(
        ZLinkAuthoritySnapshot expected,
        ZLinkAuthoritySnapshot actual
    )
    {
        Assert.Equal(expected.StoreVersion, actual.StoreVersion);
        Assert.Equal(expected.Payload.ToArray(), actual.Payload.ToArray());
        Assert.Equal(expected.ObjectGeneration, actual.ObjectGeneration);
        Assert.Equal(expected.AuthorityOwnerGeneration, actual.AuthorityOwnerGeneration);
        Assert.Equal(expected.OwnerId, actual.OwnerId);
        Assert.Equal(expected.OwnerLeaseGeneration, actual.OwnerLeaseGeneration);
        Assert.Equal(expected.Allocation, actual.Allocation);
        if (expected.ReservedCreation is { } expectedCreation)
        {
            var actualCreation = Assert.IsType<ZLinkReservedObjectCreation>(
                actual.ReservedCreation
            );
            Assert.Equal(expectedCreation.ReservationId, actualCreation.ReservationId);
            Assert.Equal(
                expectedCreation.RequestContentReference,
                actualCreation.RequestContentReference
            );
            Assert.Equal(expectedCreation.RequestEncodedSize, actualCreation.RequestEncodedSize);
            Assert.Equal(
                expectedCreation.RequestSha256.ToArray(),
                actualCreation.RequestSha256.ToArray()
            );
        }
        else
        {
            Assert.Null(actual.ReservedCreation);
        }
    }

    [Fact]
    public async Task OwnerLeaseRenewalPreservesSpiBytesAndChangesProviderVersion()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "renew-bytes-owner");
        var key = ZLinkProviderLocationRepository.OwnerKey(owner.OwnerId);
        var before = Assert.IsType<ZLinkStoreReadResult.Found>(await provider.ReadAsync(key));

        Assert.IsType<ZLinkOwnerLeaseRenewResult.Renewed>(
            await repository.RenewOwnerLeaseAsync(owner, TimeSpan.FromMinutes(1))
        );

        var after = Assert.IsType<ZLinkStoreReadResult.Found>(await provider.ReadAsync(key));
        Assert.Equal(before.Value.Bytes.ToArray(), after.Value.Bytes.ToArray());
        Assert.NotEqual(before.Value.Version, after.Value.Version);
    }

    [Fact]
    public async Task InMemoryValueConditionChecksBytesAndExpiryAtCommit()
    {
        var time = new ManualTimeProvider();
        var provider = new ZLinkInMemoryProviderLocationStore(time);
        var lease = new ZLinkStoreKey("value:lease");
        var mutation = new ZLinkStoreKey("value:mutation");
        var expected = new byte[] { 0, 1, 255 };

        async Task PutAsync(byte[] bytes, TimeSpan? retention = null)
        {
            Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await provider.WriteAsync(
                    new ZLinkStoreWriteRequest(
                        [],
                        [new ZLinkStoreMutation.Put(lease, bytes, retention)]
                    )
                )
            );
        }

        async Task CheckAsync(bool shouldApply)
        {
            var result = await provider.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Value(lease, expected)],
                    [new ZLinkStoreMutation.Put(mutation, new byte[] { 9 }, null)]
                )
            );
            if (shouldApply)
                Assert.IsType<ZLinkStoreWriteResult.Applied>(result);
            else
            {
                Assert.IsType<ZLinkStoreWriteResult.Conflict>(result);
                Assert.IsType<ZLinkStoreReadResult.Missing>(await provider.ReadAsync(mutation));
            }
            if (shouldApply)
                Assert.IsType<ZLinkStoreWriteResult.Applied>(
                    await provider.WriteAsync(
                        new ZLinkStoreWriteRequest([], [new ZLinkStoreMutation.Delete(mutation)])
                    )
                );
        }

        await PutAsync(expected);
        var first = Assert.IsType<ZLinkStoreReadResult.Found>(await provider.ReadAsync(lease));
        await PutAsync(expected, TimeSpan.FromMinutes(1));
        var renewed = Assert.IsType<ZLinkStoreReadResult.Found>(await provider.ReadAsync(lease));
        Assert.NotEqual(first.Value.Version, renewed.Value.Version);
        await CheckAsync(true);
        await PutAsync(new byte[] { 0, 1, 254 });
        await CheckAsync(false);
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await provider.WriteAsync(
                new ZLinkStoreWriteRequest([], [new ZLinkStoreMutation.Delete(lease)])
            )
        );
        await CheckAsync(false);
        await PutAsync(expected, TimeSpan.FromMilliseconds(1));
        time.Advance(TimeSpan.FromMilliseconds(1));
        await CheckAsync(false);
    }

    [Fact]
    public async Task InMemoryProviderRoundsFractionalMillisecondRetentionUp()
    {
        var provider = new ZLinkInMemoryProviderLocationStore(new ManualTimeProvider());
        var key = new ZLinkStoreKey("retention:fractional");
        var applied = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await provider.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [],
                    [new ZLinkStoreMutation.Put(key, new byte[] { 1 }, TimeSpan.FromTicks(15_000))]
                )
            )
        );
        var found = Assert.IsType<ZLinkStoreReadResult.Found>(await provider.ReadAsync(key));
        Assert.Equal(TimeSpan.FromMilliseconds(2), found.Value.ExpiresAt - applied.StoreNow);
    }

    private static readonly ZLinkStoreKey OwnerCounterKey = new("zlink:v11:owner-counter");

    private static ZLinkStoreKey ObjectCounterKey(ZLinkAuthorityKey authority) =>
        CounterKey("object-counter", authority);

    private static ZLinkStoreKey AuthorityOwnerCounterKey(ZLinkAuthorityKey authority) =>
        CounterKey("authority-owner-counter", authority);

    private static ZLinkStoreKey CounterKey(string counter, ZLinkAuthorityKey authority)
    {
        if (ZLinkAuthorityKeyCodec.TryDecodeActor(authority, out var actorId))
            return new($"zlink:v12:{counter}\0actor\0{actorId}");
        return new($"zlink:v12:{counter}\0spot\0{ZLinkAuthorityKeyCodec.DecodeSpot(authority)}");
    }

    [Fact]
    public async Task CapacityCountersUseCanonicalKeysAndBareDecimals()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "owner-canonical-capacity");
        var descriptor = new ZLinkMeshNodeDescriptor(
            "mesh /한",
            RoutingId.From("node /#?"),
            1,
            1,
            "tcp://127.0.0.1:7100",
            new Dictionary<string, int>(StringComparer.Ordinal),
            string.Empty,
            owner.OwnerId,
            owner.LeaseGeneration,
            default
        )
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            ObjectCapabilities =
            [
                new ZLinkObjectCapability(
                    ZLinkPlacementObjectKind.UserSpot,
                    "방&<>",
                    ZLinkObjectMaintenancePolicyKind.Disabled,
                    false,
                    0
                ),
            ],
            Capacity = new ZLinkPlacementCapacity(
                new ZLinkPopulationCapacity(0, 0, 0),
                new ZLinkPopulationCapacity(0, 0, 0),
                [new ZLinkSpotTypeCapacity(ZLinkPlacementObjectKind.UserSpot, "방&<>", 0, 0, 0)]
            ),
            EntrySpotId = null,
            State = ZLinkFrameworkRuntimeState.Serving,
        };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim)
            ).Status
        );

        var reservationIntent = Encoding.UTF8.GetBytes("create:spot-canonical");
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(
                new ZLinkObjectReservationRequest(
                    ZLinkPlacementObjectKind.UserSpot,
                    ZLinkAuthorityKeyCodec.EncodeSpot("spot-canonical"),
                    "방&<>",
                    reservationIntent,
                    new ZLinkMeshNodeDescriptorKey(descriptor.MeshName, descriptor.Rid),
                    descriptor.LifecycleGeneration,
                    owner,
                    new byte[] { 1 },
                    new ZLinkCapacityVector(
                        0,
                        1,
                        new ZLinkSpotTypeCapacityDelta(
                            ZLinkPlacementObjectKind.UserSpot,
                            "방&<>",
                            1
                        )
                    )
                )
            )
        );

        const string scope = "zlink:v12:capacity\0mesh /한\06e6f6465202f233f\0";
        await AssertCapacityCounterAsync(provider, scope + "spots\0pending", "1");
        await AssertCapacityCounterAsync(
            provider,
            scope + "spot-type\0userSpot\0방&<>\0pending",
            "1"
        );

        Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(reserved.Reservation, new byte[] { 2 })
        );
        await AssertCapacityCounterAsync(provider, scope + "spots\0active", "1");
        await AssertCapacityCounterAsync(provider, scope + "spots\0pending", "0");
        await AssertCapacityCounterAsync(
            provider,
            scope + "spot-type\0userSpot\0방&<>\0active",
            "1"
        );
        await AssertCapacityCounterAsync(
            provider,
            scope + "spot-type\0userSpot\0방&<>\0pending",
            "0"
        );
    }

    private static async ValueTask AssertCapacityCounterAsync(
        IZLinkLocationStore provider,
        string key,
        string expected
    )
    {
        var found = Assert.IsType<ZLinkStoreReadResult.Found>(
            await provider.ReadAsync(new ZLinkStoreKey(key))
        );
        Assert.Equal(expected, Encoding.UTF8.GetString(found.Value.Bytes.Span));
    }

    [Fact]
    public async Task OwnerClaimResponseLossReconcilesTheAppliedLease()
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new ApplyThenThrowLocationStore(inner) { ThrowAfterNextWrite = true };
        var repository = new ZLinkProviderLocationRepository(provider);

        var claimed = Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
            await repository.ClaimOwnerLeaseAsync("ambiguous-owner", TimeSpan.FromMinutes(2))
        );
        var read = Assert.IsType<ZLinkOwnerLeaseReadResult.Found>(
            await repository.ReadOwnerLeaseAsync("ambiguous-owner")
        );

        Assert.Equal(claimed.Token, read.Token);
        Assert.Equal(claimed.LeaseExpiresAt, read.LeaseExpiresAt);
    }

    [Theory]
    [InlineData("01")]
    [InlineData("0")]
    [InlineData("+1")]
    [InlineData(" 1")]
    public async Task OwnerClaimRejectsNonCanonicalGenerationCounter(string encodedGeneration)
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        await SeedCounterAsync(provider, OwnerCounterKey, encodedGeneration);

        var failure = await Assert.ThrowsAsync<InvalidDataException>(async () =>
            await repository.ClaimOwnerLeaseAsync("noncanonical-owner", TimeSpan.FromMinutes(2))
        );

        Assert.Equal(
            "The Location Store owner generation counter is not canonical decimal.",
            failure.Message
        );
    }

    [Fact]
    public async Task AuthorityReadFailsClosedOnAnUnrecognizedRecordVersion()
    {
        //  Spec 21 §420-425: every opaque record reader MUST fail on an
        //  unrecognized recordVersion instead of guessing how to read it.
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var key = ZLinkAuthorityKeyCodec.EncodeActor("record-version-actor");
        var metaKey = ZLinkProviderLocationRepository.AuthorityMetaKey(key);
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await provider.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [],
                    [
                        new ZLinkStoreMutation.Put(
                            metaKey,
                            Encoding.UTF8.GetBytes(
                                """
                                {"recordVersion":2,"payload":"","objectGeneration":"1",
                                "authorityOwnerGeneration":"1","ownerId":"owner",
                                "ownerLeaseGeneration":"1"}
                                """.ReplaceLineEndings(string.Empty)
                            ),
                            null
                        ),
                    ]
                )
            )
        );

        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.ReadAuthorityAsync(key)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, error.Kind);
        Assert.IsType<InvalidDataException>(error.InnerException);
    }

    [Fact]
    public async Task OwnerLeaseReadFailsClosedOnAnUnrecognizedRecordVersion()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
            await repository.ClaimOwnerLeaseAsync("record-version-owner", TimeSpan.FromMinutes(2))
        );

        var ownerKey = ZLinkProviderLocationRepository.OwnerKey("record-version-owner");
        var found = Assert.IsType<ZLinkStoreReadResult.Found>(await provider.ReadAsync(ownerKey));
        var row = JsonNode.Parse(Encoding.UTF8.GetString(found.Value.Bytes.Span))!;
        //  The canonical envelope writer always emits recordVersion, so
        //  validating the deserialized value is a complete check.
        Assert.Equal(1, (int)row["recordVersion"]!);
        row["recordVersion"] = 9;
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await provider.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Version(ownerKey, found.Value.Version)],
                    [
                        new ZLinkStoreMutation.Put(
                            ownerKey,
                            Encoding.UTF8.GetBytes(row.ToJsonString()),
                            TimeSpan.FromMinutes(2)
                        ),
                    ]
                )
            )
        );

        await Assert.ThrowsAsync<InvalidDataException>(async () =>
            await repository.ReadOwnerLeaseAsync("record-version-owner")
        );
    }

    [Fact]
    public async Task DescriptorPagingUsesTheBoundedProviderSnapshotCursor()
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new ExpireFirstSnapshotLocationStore(inner);
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "snapshot-owner");
        _ = await repository.UpdateMeshNodeAsync(
            Descriptor("source", owner),
            ZLinkLocationWriteIntent.NewClaim
        );
        _ = await repository.UpdateMeshNodeAsync(
            Descriptor("target", owner),
            ZLinkLocationWriteIntent.NewClaim
        );

        var page = await repository.ListMeshNodesAsync("play", new ZLinkPageRequest(100));

        Assert.Single(page.Items);
        Assert.NotNull(page.ContinuationToken);
        Assert.Equal(1, provider.ScanCalls);

        await Assert.ThrowsAsync<ZLinkLocationSnapshotExpiredException>(() =>
            repository
                .ListMeshNodesAsync("play", new ZLinkPageRequest(100, page.ContinuationToken))
                .AsTask()
        );
        Assert.Equal(2, provider.ScanCalls);

        await Assert.ThrowsAsync<ArgumentException>(() =>
            repository
                .ListMeshNodesAsync(
                    "another-mesh",
                    new ZLinkPageRequest(100, page.ContinuationToken)
                )
                .AsTask()
        );
        Assert.Equal(2, provider.ScanCalls);

        await Assert.ThrowsAsync<ArgumentException>(() =>
            repository
                .ListMeshNodesAsync("play", new ZLinkPageRequest(100, new string('x', 5601)))
                .AsTask()
        );
        Assert.Equal(2, provider.ScanCalls);
    }

    [Fact]
    public async Task InternalCompleteListDiscardsAnExpiredProviderSnapshot()
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new ExpireFirstSnapshotLocationStore(inner);
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "complete-list-owner");
        _ = await repository.UpdateMeshNodeAsync(
            Descriptor("source", owner),
            ZLinkLocationWriteIntent.NewClaim
        );
        _ = await repository.UpdateMeshNodeAsync(
            Descriptor("target", owner),
            ZLinkLocationWriteIntent.NewClaim
        );

        var rows = await repository.ListAllMeshNodesAsync("play");

        Assert.Equal(2, rows.Count);
        Assert.True(provider.ScanCalls >= 4);
    }

    [Theory]
    [InlineData("mesh")]
    [InlineData("client-server")]
    [InlineData("fanout")]
    public async Task DescriptorResponseLossReconcilesTheExactAppliedRow(string descriptorKind)
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new ApplyThenThrowLocationStore(inner);
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "descriptor-owner");
        provider.ThrowAfterNextWrite = true;

        ZLinkLocationWriteResult result;
        switch (descriptorKind)
        {
            case "mesh":
                result = await repository.UpdateMeshNodeAsync(
                    Descriptor("source", owner),
                    ZLinkLocationWriteIntent.NewClaim
                );
                Assert.Single((await repository.ListMeshNodesAsync("play", default)).Items);
                break;
            case "client-server":
                result = await repository.UpdateClientServerAsync(
                    new ZLinkClientServerServerDescriptor(
                        "orders",
                        RoutingId.From("orders-server"),
                        1,
                        1,
                        "tcp://127.0.0.1:7201",
                        100,
                        ZLinkFrameworkRuntimeState.Serving,
                        string.Empty,
                        owner.OwnerId,
                        owner.LeaseGeneration,
                        default
                    ),
                    ZLinkLocationWriteIntent.NewClaim
                );
                Assert.Single((await repository.ListClientServersAsync("orders", default)).Items);
                break;
            case "fanout":
                result = await repository.UpdateFanoutPublisherAsync(
                    new ZLinkFanoutPublisherDescriptor(
                        "events",
                        RoutingId.From("events-publisher"),
                        1,
                        1,
                        "tcp://127.0.0.1:7202",
                        ZLinkFrameworkRuntimeState.Serving,
                        string.Empty,
                        owner.OwnerId,
                        owner.LeaseGeneration,
                        default
                    ),
                    ZLinkLocationWriteIntent.NewClaim
                );
                Assert.Single(
                    (await repository.ListFanoutPublishersAsync("events", default)).Items
                );
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(descriptorKind));
        }

        Assert.Equal(ZLinkLocationWriteStatus.Stored, result.Status);
        // Generation is no longer a predicted advance-by-one counter kept
        // inside the record body (21-location-runtime.md#2.4 / checklist
        // C-4f): it's derived from the provider's own opaque version, so
        // this reconciliation path (ambiguous write -> re-read -> matching
        // bytes) only guarantees a nonzero "the write was actually applied"
        // marker, not a specific number -- the in-memory provider's
        // version is a store-wide counter that has already advanced past 1
        // by the time this descriptor write happens (the owner claim above
        // wrote two keys of its own).
        Assert.True(result.Generation > 0);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MeshNewClaimWaitsWhenPreviousDescriptorWasRemoved(bool inMemory)
    {
        var time = new ManualTimeProvider();
        var provider = new ZLinkInMemoryProviderLocationStore(time);
        IZLinkLocationRepository repository = inMemory
            ? new ZLinkInMemoryLocationStore(time)
            : new ZLinkProviderLocationRepository(provider, time);
        var previousOwner = await ClaimAsync(repository, "removed-descriptor-previous-owner");
        var descriptor = Descriptor("removed-descriptor", previousOwner);
        await PublishAsync(repository, descriptor, ZLinkLocationWriteIntent.NewClaim);
        Assert.Equal(
            ZLinkOwnerLeaseReleaseResult.Released,
            await repository.ReleaseOwnerLeaseAsync(previousOwner)
        );
        var successor = await ClaimAsync(repository, "removed-descriptor-successor");
        Assert.Equal(
            ZLinkLocationWriteStatus.ReleaseWaitPending,
            (
                await repository.UpdateMeshNodeAsync(
                    Descriptor("removed-descriptor", successor),
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        Assert.Equal(1, ObservationCount(repository));
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            await repository.RemoveMeshNodeAsync(
                new ZLinkMeshNodeDescriptorKey(descriptor.MeshName, descriptor.Rid),
                previousOwner
            )
        );
        Assert.Equal(0, ObservationCount(repository));

        var waiting = await repository.UpdateMeshNodeAsync(
            Descriptor("removed-descriptor", successor),
            ZLinkLocationWriteIntent.FixedRidNewClaim
        );

        Assert.Equal(ZLinkLocationWriteStatus.ReleaseWaitPending, waiting.Status);
        Assert.Equal(1, ObservationCount(repository));
        Assert.Empty((await repository.ListMeshNodesAsync("play", default)).Items);
        time.Advance(TimeSpan.FromSeconds(15));
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(
                    Descriptor("removed-descriptor", successor),
                    ZLinkLocationWriteIntent.FixedRidNewClaim
                )
            ).Status
        );
        Assert.Equal(0, ObservationCount(repository));
    }

    [Fact]
    public void DescriptorReleaseWaitRestartsAfterValidityAndPreservesAnotherTokenObservation()
    {
        var time = new ManualTimeProvider();
        var wait = new ZLinkOwnerLeaseReleaseWait(time);
        var first = new ZLinkLocationOwnerToken("wait-owner", 1);
        var replacement = new ZLinkLocationOwnerToken("wait-owner", 2);

        Assert.False(wait.HasElapsed("record", first, TimeSpan.FromSeconds(5)));
        time.Advance(TimeSpan.FromSeconds(10));
        wait.ForgetIfTokenMatches("record", first);
        Assert.Equal(0, wait.Count);
        Assert.False(wait.HasElapsed("record", first, TimeSpan.FromSeconds(5)));
        Assert.False(wait.HasElapsed("record", first, TimeSpan.FromSeconds(5)));

        Assert.False(wait.HasElapsed("record", replacement, TimeSpan.FromSeconds(5)));
        wait.ForgetIfTokenMatches("record", first);
        Assert.Equal(1, wait.Count);
        Assert.False(wait.HasElapsed("record", replacement, TimeSpan.FromSeconds(5)));
        wait.ForgetIfTokenMatches("record", replacement);
        Assert.Equal(0, wait.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SuccessfulAuthorityDeletesRetainTheirTokenObservation(bool inMemory)
    {
        var time = new ManualTimeProvider();
        var provider = new ZLinkInMemoryProviderLocationStore(time);
        IZLinkLocationRepository repository = inMemory
            ? new ZLinkInMemoryLocationStore(time)
            : new ZLinkProviderLocationRepository(provider, time);
        var owner = await ClaimAsync(repository, "release-wait-delete-owner");
        var descriptor = Descriptor("release-wait-delete", owner);
        await PublishAsync(repository, descriptor, ZLinkLocationWriteIntent.NewClaim);
        var releaseWait = ReleaseWait(repository);

        async Task<ZLinkObjectReservation> CreateActiveActorAsync(string actorId)
        {
            var reservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(Reservation(actorId, descriptor, owner))
            );
            _ = await repository.CommitAsync(
                reservation.Reservation,
                ActorPayload(actorId, descriptor, owner, ZLinkActorAuthorityState.Ready)
            );
            return reservation.Reservation;
        }

        var deletedReservation = await CreateActiveActorAsync("release-wait-deleted-actor");
        var deletedAuthority = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await repository.ReadAuthorityAsync(deletedReservation.Key)
        );
        releaseWait.Observe(owner);
        Assert.Equal(1, releaseWait.Count);
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
            await repository.CompareExchangeAuthorityAsync(
                deletedReservation.Key,
                deletedAuthority.Snapshot.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            )
        );
        Assert.Equal(1, releaseWait.Count);
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await repository.ReadAuthorityAsync(deletedReservation.Key)
        );

        var abortedReservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(
                Reservation("release-wait-aborted-actor", descriptor, owner)
            )
        );
        releaseWait.Observe(owner);
        Assert.IsType<ZLinkObjectAbortResult.Aborted>(
            await repository.AbortAsync(abortedReservation.Reservation)
        );
        Assert.Equal(1, releaseWait.Count);

        var ownerRemovalReservation = await CreateActiveActorAsync("release-wait-owner-actor");
        releaseWait.Observe(owner);
        Assert.Equal(1, await repository.RemoveAllByOwnerAsync(owner));
        Assert.Equal(1, releaseWait.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MeshNewClaimWaitsAfterDescriptorOwnerLeaseExpires(bool inMemory)
    {
        var time = new ManualTimeProvider();
        var provider = new ZLinkInMemoryProviderLocationStore(time);
        IZLinkLocationRepository repository = inMemory
            ? new ZLinkInMemoryLocationStore(time)
            : new ZLinkProviderLocationRepository(provider, time);
        var expiredOwner = await ClaimAsync(
            repository,
            "expired-descriptor-owner",
            TimeSpan.FromMinutes(1)
        );
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(
                    Descriptor("source", expiredOwner),
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );

        time.Advance(TimeSpan.FromMinutes(1));
        Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
            await repository.ReadOwnerLeaseAsync(expiredOwner.OwnerId)
        );
        var successor = await ClaimAsync(
            repository,
            "successor-descriptor-owner",
            TimeSpan.FromMinutes(1)
        );

        Assert.True(successor.LeaseGeneration > expiredOwner.LeaseGeneration);
        var waiting = await repository.UpdateMeshNodeAsync(
            Descriptor("source", successor),
            ZLinkLocationWriteIntent.NewClaim
        );
        Assert.Equal(ZLinkLocationWriteStatus.ReleaseWaitPending, waiting.Status);
        var stillOwnedByPreviousLifecycle = Assert.Single(
            (await repository.ListMeshNodesAsync("play", default)).Items
        );
        Assert.Equal(expiredOwner.OwnerId, stillOwnedByPreviousLifecycle.OwnerId);

        time.Advance(TimeSpan.FromSeconds(15));
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(
                    Descriptor("source", successor),
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
    }

    [Fact]
    public async Task MeshNewClaimRestartReobservesTheOwnerLeaseWait()
    {
        var time = new ManualTimeProvider();
        var provider = new ZLinkInMemoryProviderLocationStore(time);
        var repository = new ZLinkProviderLocationRepository(provider, time);
        var expiredOwner = await ClaimAsync(
            repository,
            "restarted-descriptor-owner",
            TimeSpan.FromSeconds(1)
        );
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(
                    Descriptor("restarted", expiredOwner),
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        time.Advance(TimeSpan.FromSeconds(1));
        var successor = await ClaimAsync(
            repository,
            "restarted-descriptor-successor",
            TimeSpan.FromMinutes(1)
        );

        Assert.Equal(
            ZLinkLocationWriteStatus.ReleaseWaitPending,
            (
                await repository.UpdateMeshNodeAsync(
                    Descriptor("restarted", successor),
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        time.Advance(TimeSpan.FromSeconds(15));
        var restartedRepository = new ZLinkProviderLocationRepository(provider, time);
        Assert.Equal(
            ZLinkLocationWriteStatus.ReleaseWaitPending,
            (
                await restartedRepository.UpdateMeshNodeAsync(
                    Descriptor("restarted", successor),
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );

        time.Advance(TimeSpan.FromSeconds(15));
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await restartedRepository.UpdateMeshNodeAsync(
                    Descriptor("restarted", successor),
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
    }

    [Fact]
    public async Task FixedRidHostStaysPreparingUntilTheReleaseWaitExpires()
    {
        const string meshName = "play";
        var fixedRid = RoutingId.From("fixed-rid-restart");
        var time = new ManualTimeProvider();
        var backingStore = new ZLinkInMemoryProviderLocationStore(time);
        var seedingRepository = new ZLinkProviderLocationRepository(backingStore, time);
        var previousOwner = await ClaimAsync(
            seedingRepository,
            "fixed-rid-previous-owner",
            TimeSpan.FromSeconds(1)
        );
        var previousDescriptor = new ZLinkMeshNodeDescriptor(
            meshName,
            fixedRid,
            1,
            1,
            "tcp://127.0.0.1:7102",
            new Dictionary<string, int>(StringComparer.Ordinal),
            string.Empty,
            previousOwner.OwnerId,
            previousOwner.LeaseGeneration,
            time.GetUtcNow()
        )
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Client,
            State = ZLinkFrameworkRuntimeState.Serving,
        };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await seedingRepository.UpdateMeshNodeAsync(
                    previousDescriptor,
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        time.Advance(TimeSpan.FromSeconds(1));

        var locationStore = new FixedRidTrackingLocationStore(
            backingStore,
            ZLinkProviderLocationRepository.MeshKey(meshName, fixedRid)
        );
        var fencingMargin = TimeSpan.FromMilliseconds(10);
        var serviceProvider = CreateFixedRidHostServices(
            time,
            locationStore,
            meshName,
            fixedRid,
            fencingMargin
        );
        var hosted = serviceProvider
            .GetServices<IHostedService>()
            .Single(static service => service is ZLinkFrameworkHostedService);
        try
        {
            await hosted.StartAsync(CancellationToken.None);
            var framework = serviceProvider.GetRequiredService<ZLinkFrameworkRuntime>();
            var locationRuntime = serviceProvider.GetRequiredService<ZLinkLocationRuntime>();
            var node = framework.GetMeshNodeRuntime(meshName);
            var startup = Assert.IsType<ZLinkMeshNodeStartupState>(node.StartupState);
            Assert.Equal(ZLinkFrameworkRuntimeState.Preparing, startup.Descriptor.State);
            Assert.Equal(0UL, startup.StoreGeneration);
            Assert.Null(node.LocalSessionOwner);
            Assert.Equal(0, locationStore.DescriptorWriteCount);
            Assert.Equal(
                previousOwner.OwnerId,
                Assert
                    .Single((await seedingRepository.ListMeshNodesAsync(meshName, default)).Items)
                    .OwnerId
            );

            time.Advance(TimeSpan.FromMilliseconds(30) - TimeSpan.FromTicks(1));
            Assert.Equal(
                ZLinkLocationWriteStatus.ReleaseWaitPending,
                (
                    await locationRuntime.WriteDescriptorAsync(
                        startup.Descriptor,
                        ZLinkLocationWriteIntent.FixedRidNewClaim
                    )
                ).Status
            );
            Assert.Equal(0UL, node.StartupState!.StoreGeneration);
            Assert.Equal(0, locationStore.DescriptorWriteCount);

            time.Advance(TimeSpan.FromTicks(1));
            Assert.True(await locationRuntime.RenewOwnerLeaseOnceAsync());
            await locationStore.DescriptorWritten.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(node.StartupState!.StoreGeneration > 0);
            Assert.Equal(
                locationRuntime.OwnerToken.OwnerId,
                Assert
                    .Single((await seedingRepository.ListMeshNodesAsync(meshName, default)).Items)
                    .OwnerId
            );

            await hosted.StopAsync(CancellationToken.None);
            Assert.Empty((await seedingRepository.ListMeshNodesAsync(meshName, default)).Items);

            var restartedStore = new FixedRidTrackingLocationStore(
                backingStore,
                ZLinkProviderLocationRepository.MeshKey(meshName, fixedRid)
            );
            await using var restartedServices = CreateFixedRidHostServices(
                time,
                restartedStore,
                meshName,
                fixedRid,
                fencingMargin
            );
            var restartedHosted = restartedServices
                .GetServices<IHostedService>()
                .Single(static service => service is ZLinkFrameworkHostedService);
            await restartedHosted.StartAsync(CancellationToken.None);
            var restartedFramework = restartedServices.GetRequiredService<ZLinkFrameworkRuntime>();
            var restartedRuntime = restartedServices.GetRequiredService<ZLinkLocationRuntime>();
            var restartedNode = restartedFramework.GetMeshNodeRuntime(meshName);
            var restartedStartup = Assert.IsType<ZLinkMeshNodeStartupState>(
                restartedNode.StartupState
            );
            Assert.Equal(ZLinkFrameworkRuntimeState.Preparing, restartedStartup.Descriptor.State);
            Assert.Equal(0UL, restartedStartup.StoreGeneration);
            Assert.Equal(0, restartedStore.DescriptorWriteCount);
            Assert.Empty((await seedingRepository.ListMeshNodesAsync(meshName, default)).Items);

            time.Advance(TimeSpan.FromMilliseconds(30) - TimeSpan.FromTicks(1));
            Assert.True(await restartedRuntime.RenewOwnerLeaseOnceAsync());
            Assert.Equal(0, restartedStore.DescriptorWriteCount);
            Assert.Equal(
                ZLinkFrameworkRuntimeState.Preparing,
                restartedNode.StartupState!.Descriptor.State
            );

            time.Advance(TimeSpan.FromTicks(1));
            Assert.True(await restartedRuntime.RenewOwnerLeaseOnceAsync());
            await restartedStore.SecondDescriptorWritten.WaitAsync(TimeSpan.FromSeconds(5));
            var servingDescriptor = Assert.Single(
                (await seedingRepository.ListMeshNodesAsync(meshName, default)).Items
            );
            Assert.Equal(ZLinkFrameworkRuntimeState.Serving, servingDescriptor.State);
            Assert.True(restartedNode.StartupState!.StoreGeneration > 0);
            await restartedHosted.StopAsync(CancellationToken.None);
        }
        finally
        {
            await hosted.StopAsync(CancellationToken.None);
            await serviceProvider.DisposeAsync();
        }
    }

    [Fact]
    public async Task LeaseDeferredStartupObservesEveryFixedRidMeshBeforeReleaseWait()
    {
        const string firstMeshName = "play-a";
        const string secondMeshName = "play-b";
        var firstRid = RoutingId.From("fixed-rid-mesh-a");
        var secondRid = RoutingId.From("fixed-rid-mesh-b");
        var time = new ManualTimeProvider();
        var backingStore = new ZLinkInMemoryProviderLocationStore(time);
        var seedRepository = new ZLinkProviderLocationRepository(backingStore, time);
        var previousOwner = await ClaimAsync(
            seedRepository,
            "fixed-rid-multi-previous-owner",
            TimeSpan.FromSeconds(1)
        );
        await PublishAsync(
            seedRepository,
            Descriptor("fixed-rid-mesh-a", previousOwner) with
            {
                MeshName = firstMeshName,
                Rid = firstRid,
                ObjectRole = ZLinkMeshNodeObjectRole.Client,
                State = ZLinkFrameworkRuntimeState.Serving,
            },
            ZLinkLocationWriteIntent.NewClaim
        );
        await PublishAsync(
            seedRepository,
            Descriptor("fixed-rid-mesh-b", previousOwner) with
            {
                MeshName = secondMeshName,
                Rid = secondRid,
                ObjectRole = ZLinkMeshNodeObjectRole.Client,
                State = ZLinkFrameworkRuntimeState.Serving,
            },
            ZLinkLocationWriteIntent.NewClaim
        );
        var fencingMargin = TimeSpan.FromMilliseconds(10);
        var startupStore = new ApplyThenThrowLocationStore(backingStore) { BlockWrites = true };
        var firstMeshStore = new FixedRidTrackingLocationStore(
            startupStore,
            ZLinkProviderLocationRepository.MeshKey(firstMeshName, firstRid)
        );
        var secondMeshStore = new FixedRidTrackingLocationStore(
            firstMeshStore,
            ZLinkProviderLocationRepository.MeshKey(secondMeshName, secondRid)
        );
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
        {
            options.UseTestTimeProvider(time);
            options.AddLocationStore(secondMeshStore);
            options.ConfigureLocations().PollingInterval = TimeSpan.FromDays(1);
            options.ConfigureLocations().OwnerLeaseFencingMargin = fencingMargin;
            options
                .AddRouteMesh(firstMeshName)
                .Listen("tcp://127.0.0.1:0")
                .SetRoutingId(firstRid)
                .Objects()
                .Client();
            options
                .AddRouteMesh(secondMeshName)
                .Listen("tcp://127.0.0.1:0")
                .SetRoutingId(secondRid)
                .Objects()
                .Client();
        });
        await using var serviceProvider = services.BuildServiceProvider();
        var hosted = FrameworkHostedService(serviceProvider);
        try
        {
            await hosted.StartAsync(CancellationToken.None);
            var locationRuntime = serviceProvider.GetRequiredService<ZLinkLocationRuntime>();
            var host = serviceProvider.GetRequiredService<IZLinkFrameworkRuntime>();
            Assert.False(locationRuntime.IsOwnerAdmissionOpen);
            Assert.Equal(ZLinkFrameworkRuntimeState.Preparing, host.Status.State);
            Assert.Equal(0, ObservationCount(locationRuntime.Store));

            startupStore.BlockWrites = false;
            time.Advance(TimeSpan.FromSeconds(1));
            Assert.True(await locationRuntime.RenewOwnerLeaseOnceAsync());
            await WaitForFixedRidObservationsAsync(
                locationRuntime.Store,
                firstMeshStore,
                secondMeshStore
            );
            Assert.Equal(ZLinkFrameworkRuntimeState.Preparing, host.Status.State);

            time.Advance(TimeSpan.FromTicks(fencingMargin.Ticks * 3));
            Assert.True(await locationRuntime.RenewOwnerLeaseOnceAsync());
            await Task.WhenAll(
                    firstMeshStore.SecondDescriptorWritten,
                    secondMeshStore.SecondDescriptorWritten
                )
                .WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Equal(2, firstMeshStore.DescriptorWriteCount);
            Assert.Equal(2, secondMeshStore.DescriptorWriteCount);
            var firstDescriptor = Assert.Single(
                (await seedRepository.ListMeshNodesAsync(firstMeshName, default)).Items
            );
            var secondDescriptor = Assert.Single(
                (await seedRepository.ListMeshNodesAsync(secondMeshName, default)).Items
            );
            Assert.Equal(ZLinkFrameworkRuntimeState.Serving, firstDescriptor.State);
            Assert.Equal(ZLinkFrameworkRuntimeState.Serving, secondDescriptor.State);
            Assert.Equal(locationRuntime.OwnerToken.OwnerId, firstDescriptor.OwnerId);
            Assert.Equal(locationRuntime.OwnerToken.OwnerId, secondDescriptor.OwnerId);
            Assert.Equal(ZLinkFrameworkRuntimeState.Serving, host.Status.State);
            await hosted.StopAsync(CancellationToken.None);
        }
        finally
        {
            await hosted.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task FixedRidClaimRaceMakesRejectedHostTerminal()
    {
        const string meshName = "play";
        var fixedRid = RoutingId.From("fixed-rid-race");
        var time = new ManualTimeProvider();
        var backingStore = new ZLinkInMemoryProviderLocationStore(time);
        var seedRepository = new ZLinkProviderLocationRepository(backingStore, time);
        var previousOwner = await ClaimAsync(
            seedRepository,
            "fixed-rid-race-previous-owner",
            TimeSpan.FromSeconds(1)
        );
        var previousDescriptor = new ZLinkMeshNodeDescriptor(
            meshName,
            fixedRid,
            1,
            1,
            "tcp://127.0.0.1:7102",
            new Dictionary<string, int>(StringComparer.Ordinal),
            string.Empty,
            previousOwner.OwnerId,
            previousOwner.LeaseGeneration,
            time.GetUtcNow()
        )
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Client,
            State = ZLinkFrameworkRuntimeState.Serving,
        };
        await PublishAsync(seedRepository, previousDescriptor, ZLinkLocationWriteIntent.NewClaim);
        time.Advance(TimeSpan.FromSeconds(1));

        var fencingMargin = TimeSpan.FromMilliseconds(10);
        var winnerStore = new FixedRidTrackingLocationStore(
            backingStore,
            ZLinkProviderLocationRepository.MeshKey(meshName, fixedRid)
        );
        var loserStore = new FixedRidTrackingLocationStore(
            backingStore,
            ZLinkProviderLocationRepository.MeshKey(meshName, fixedRid)
        );
        await using var winnerServices = CreateFixedRidHostServices(
            time,
            winnerStore,
            meshName,
            fixedRid,
            fencingMargin
        );
        await using var loserServices = CreateFixedRidHostServices(
            time,
            loserStore,
            meshName,
            fixedRid,
            fencingMargin
        );
        var winnerHosted = FrameworkHostedService(winnerServices);
        var loserHosted = FrameworkHostedService(loserServices);
        var winnerRuntime = winnerServices.GetRequiredService<ZLinkFrameworkRuntime>();
        var loserRuntime = loserServices.GetRequiredService<ZLinkFrameworkRuntime>();
        var loserHost = loserServices.GetRequiredService<IZLinkFrameworkRuntime>();
        try
        {
            await winnerHosted.StartAsync(CancellationToken.None);
            await loserHosted.StartAsync(CancellationToken.None);
            Assert.Equal(
                ZLinkFrameworkRuntimeState.Preparing,
                winnerRuntime.GetMeshNodeRuntime(meshName).StartupState!.Descriptor.State
            );
            Assert.Equal(
                ZLinkFrameworkRuntimeState.Preparing,
                loserRuntime.GetMeshNodeRuntime(meshName).StartupState!.Descriptor.State
            );
            Assert.Equal(0, winnerStore.DescriptorWriteCount);
            Assert.Equal(0, loserStore.DescriptorWriteCount);

            var loserFailure = new TaskCompletionSource<Exception>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var loserFailureCount = 0;
            loserRuntime.ErrorSink.UnhandledCallbackException += exception =>
            {
                Interlocked.Increment(ref loserFailureCount);
                loserFailure.TrySetResult(exception);
            };

            time.Advance(TimeSpan.FromMilliseconds(30));
            var winnerLocationRuntime = winnerServices.GetRequiredService<ZLinkLocationRuntime>();
            Assert.True(await winnerLocationRuntime.RenewOwnerLeaseOnceAsync());
            await winnerStore.SecondDescriptorWritten.WaitAsync(TimeSpan.FromSeconds(5));
            var winnerDescriptor = Assert.Single(
                (await seedRepository.ListMeshNodesAsync(meshName, default)).Items
            );
            Assert.Equal(ZLinkFrameworkRuntimeState.Serving, winnerDescriptor.State);

            var loserLocationRuntime = loserServices.GetRequiredService<ZLinkLocationRuntime>();
            Assert.True(await loserLocationRuntime.RenewOwnerLeaseOnceAsync());
            var failure = await loserFailure.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.IsType<Zlink.Framework.Contracts.Errors.ZLinkConfigurationException>(failure);
            Assert.Equal(0, loserStore.DescriptorWriteCount);

            Assert.Equal(ZLinkFrameworkRuntimeState.Error, loserHost.Status.State);
            time.Advance(TimeSpan.FromMilliseconds(30));
            _ = await loserLocationRuntime.RenewOwnerLeaseOnceAsync();
            Assert.Equal(ZLinkFrameworkRuntimeState.Error, loserHost.Status.State);
            Assert.Equal(0, loserStore.DescriptorWriteCount);

            await loserHosted.StopAsync(CancellationToken.None);
            Assert.Equal(1, Volatile.Read(ref loserFailureCount));
            Assert.Equal(
                winnerLocationRuntime.OwnerToken.OwnerId,
                Assert
                    .Single((await seedRepository.ListMeshNodesAsync(meshName, default)).Items)
                    .OwnerId
            );
        }
        finally
        {
            await winnerHosted.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task MeshNewClaimUsesLatestPredecessorLeaseVersionAfterCasConflict()
    {
        var time = new ManualTimeProvider();
        var backingStore = new ZLinkInMemoryProviderLocationStore(time);
        var seedRepository = new ZLinkProviderLocationRepository(backingStore, time);
        var previousOwner = await ClaimAsync(
            seedRepository,
            "descriptor-predecessor-renew-owner",
            TimeSpan.FromSeconds(30)
        );
        var previousDescriptor = Descriptor("source", previousOwner);
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await seedRepository.UpdateMeshNodeAsync(
                    previousDescriptor,
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );

        var predecessorLeaseKey = ZLinkProviderLocationRepository.OwnerKey(previousOwner.OwnerId);
        var initialLease = Assert.IsType<ZLinkStoreReadResult.Found>(
            await backingStore.ReadAsync(predecessorLeaseKey)
        );
        var retention = initialLease.Value.ExpiresAt!.Value - initialLease.Value.StoreNow;
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await backingStore.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [
                        new ZLinkStoreCondition.Version(
                            predecessorLeaseKey,
                            initialLease.Value.Version
                        ),
                    ],
                    [
                        new ZLinkStoreMutation.Put(
                            predecessorLeaseKey,
                            ZLinkProviderLocationRepository.EncodeOwnerLeaseRecordForGoldenTest(
                                previousOwner.OwnerId,
                                previousOwner.LeaseGeneration + 1
                            ),
                            retention
                        ),
                    ]
                )
            )
        );

        var contender = await ClaimAsync(seedRepository, "descriptor-cas-contender");
        var fencingMargin = TimeSpan.FromMilliseconds(10);
        var conflictStore = new DescriptorCasConflictLocationStore(
            backingStore,
            DescriptorConflictMutation.RenewPredecessorLease,
            renewedPredecessorOwnerId: previousOwner.OwnerId,
            renewedPredecessorGeneration: previousOwner.LeaseGeneration + 2
        );
        var repository = new ZLinkProviderLocationRepository(conflictStore, time, fencingMargin);
        var descriptor = Descriptor("source", contender);

        Assert.Equal(
            ZLinkLocationWriteStatus.ReleaseWaitPending,
            (
                await repository.UpdateMeshNodeAsync(
                    descriptor,
                    ZLinkLocationWriteIntent.FixedRidNewClaim
                )
            ).Status
        );
        conflictStore.Arm();
        time.Advance(TimeSpan.FromTicks(fencingMargin.Ticks * 3));

        var result = await repository.UpdateMeshNodeAsync(
            descriptor,
            ZLinkLocationWriteIntent.FixedRidNewClaim
        );

        Assert.Equal(ZLinkLocationWriteStatus.Stored, result.Status);
        Assert.Equal(2, conflictStore.DescriptorWriteAttempts);
        var stored = Assert.Single((await repository.ListMeshNodesAsync("play", default)).Items);
        Assert.Equal(contender.OwnerId, stored.OwnerId);
        Assert.Equal(previousDescriptor.Endpoint, stored.Endpoint);
    }

    [Fact]
    public async Task FixedRidHostDefersAfterNonWaitIgnoredStale()
    {
        const string meshName = "play";
        var fixedRid = RoutingId.From("fixed-rid-cas-stale");
        var time = new ManualTimeProvider();
        var backingStore = new ZLinkInMemoryProviderLocationStore(time);
        var seedRepository = new ZLinkProviderLocationRepository(backingStore, time);
        var previousOwner = await ClaimAsync(
            seedRepository,
            "fixed-rid-cas-stale-previous-owner",
            TimeSpan.FromSeconds(1)
        );
        var previousDescriptor = new ZLinkMeshNodeDescriptor(
            meshName,
            fixedRid,
            1,
            1,
            "tcp://127.0.0.1:7102",
            new Dictionary<string, int>(StringComparer.Ordinal),
            string.Empty,
            previousOwner.OwnerId,
            previousOwner.LeaseGeneration,
            time.GetUtcNow()
        )
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Client,
            State = ZLinkFrameworkRuntimeState.Serving,
        };
        await PublishAsync(seedRepository, previousDescriptor, ZLinkLocationWriteIntent.NewClaim);
        time.Advance(TimeSpan.FromSeconds(1));

        var conflictStore = new DescriptorCasConflictLocationStore(
            backingStore,
            DescriptorConflictMutation.ReplaceRow,
            repeatMutation: true
        );
        var locationStore = new FixedRidTrackingLocationStore(
            conflictStore,
            ZLinkProviderLocationRepository.MeshKey(meshName, fixedRid)
        );
        var fencingMargin = TimeSpan.FromMilliseconds(10);
        await using var services = CreateFixedRidHostServices(
            time,
            locationStore,
            meshName,
            fixedRid,
            fencingMargin
        );
        var hosted = FrameworkHostedService(services);
        var framework = services.GetRequiredService<ZLinkFrameworkRuntime>();
        var host = services.GetRequiredService<IZLinkFrameworkRuntime>();
        var locationRuntime = services.GetRequiredService<ZLinkLocationRuntime>();
        try
        {
            await hosted.StartAsync(CancellationToken.None);
            var failureCount = 0;
            framework.ErrorSink.UnhandledCallbackException += _ =>
                Interlocked.Increment(ref failureCount);
            conflictStore.Arm();
            var firstWrite = conflictStore.WaitForNextDescriptorWriteAttemptAsync();
            time.Advance(TimeSpan.FromMilliseconds(30));
            Assert.True(await locationRuntime.RenewOwnerLeaseOnceAsync());

            await firstWrite;
            Assert.Equal(0, locationStore.DescriptorWriteCount);
            Assert.Equal(0, Volatile.Read(ref failureCount));
            Assert.Equal(ZLinkFrameworkRuntimeState.Preparing, host.Status.State);
            Assert.Equal(
                ZLinkFrameworkRuntimeState.Preparing,
                framework.GetMeshNodeRuntime(meshName).StartupState!.Descriptor.State
            );

            time.Advance(TimeSpan.FromSeconds(1));
            conflictStore.ArmNextDescriptorWriteAttempt();
            var nextWrite = conflictStore.WaitForNextDescriptorWriteAttemptAsync();
            Assert.True(await locationRuntime.RenewOwnerLeaseOnceAsync());
            await nextWrite;
            Assert.Equal(0, Volatile.Read(ref failureCount));
            Assert.Equal(ZLinkFrameworkRuntimeState.Preparing, host.Status.State);
            await hosted.StopAsync(CancellationToken.None);
            Assert.Equal(0, locationStore.DescriptorWriteCount);
        }
        finally
        {
            await hosted.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task MissingAuthorityReadRetainsObservationAfterOtherRepositoryDeletesIt()
    {
        var time = new ManualTimeProvider();
        var provider = new ZLinkInMemoryProviderLocationStore(time);
        var repositoryA = new ZLinkProviderLocationRepository(provider, time);
        var repositoryB = new ZLinkProviderLocationRepository(provider, time);
        var owner = await ClaimAsync(repositoryB, "shared-authority-delete-owner");
        var descriptor = Descriptor("shared-authority-delete", owner);
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repositoryB.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim)
            ).Status
        );
        var reservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repositoryB.ReserveAsync(
                Reservation("shared-authority-delete-actor", descriptor, owner)
            )
        );
        _ = await repositoryB.CommitAsync(
            reservation.Reservation,
            ActorPayload(
                "shared-authority-delete-actor",
                descriptor,
                owner,
                ZLinkActorAuthorityState.Ready
            )
        );
        var authority = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await repositoryB.ReadAuthorityAsync(reservation.Reservation.Key)
        );

        var observation = repositoryA.OwnerLeaseReleaseWaitTestAccess;
        observation.Observe(owner);
        Assert.Equal(1, observation.Count);
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
            await repositoryB.CompareExchangeAuthorityAsync(
                reservation.Reservation.Key,
                authority.Snapshot.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            )
        );

        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await repositoryA.ReadAuthorityAsync(reservation.Reservation.Key)
        );
        Assert.Equal(1, observation.Count);
    }

    [Fact]
    public async Task DelayedMissingAuthorityReadPreservesNewTokenObservation()
    {
        var time = new ManualTimeProvider();
        var key = ZLinkAuthorityKeyCodec.EncodeActor("delayed-missing-authority");
        var provider = new ZLinkInMemoryProviderLocationStore(time);
        var delayedStore = new DelayedAuthorityReadLocationStore(
            provider,
            ZLinkProviderLocationRepository.AuthorityMetaKey(key)
        );
        var repository = new ZLinkProviderLocationRepository(delayedStore, time);
        var wait = repository.OwnerLeaseReleaseWaitTestAccess;
        var first = new ZLinkLocationOwnerToken("delayed-authority-owner", 1);
        var replacement = new ZLinkLocationOwnerToken("delayed-authority-owner", 2);
        wait.Observe(first);

        var read = repository.ReadAuthorityAsync(key).AsTask();
        await delayedStore.ReadEntered.WaitAsync(TimeSpan.FromSeconds(5));
        wait.Observe(replacement);
        delayedStore.ReleaseRead();

        Assert.IsType<ZLinkAuthorityReadResult.Missing>(await read);
        Assert.Equal(2, wait.Count);
        Assert.False(wait.HasElapsed(replacement, TimeSpan.FromSeconds(5)));
    }

    [Fact]
    public async Task InMemoryMissingAuthorityReadRetainsObservedToken()
    {
        var time = new ManualTimeProvider();
        var repository = new ZLinkInMemoryLocationStore(time);
        var key = ZLinkAuthorityKeyCodec.EncodeActor("missing-authority-observation");
        repository.OwnerLeaseReleaseWaitTestAccess.Observe(
            new ZLinkLocationOwnerToken("missing-authority-owner", 1)
        );

        Assert.IsType<ZLinkAuthorityReadResult.Missing>(await repository.ReadAuthorityAsync(key));
        Assert.Equal(1, repository.OwnerLeaseReleaseWaitTestAccess.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MeshNewClaimRejectsDescriptorWhoseOwnerLeaseIsLive(bool inMemory)
    {
        var time = new ManualTimeProvider();
        var provider = new ZLinkInMemoryProviderLocationStore(time);
        IZLinkLocationRepository repository = inMemory
            ? new ZLinkInMemoryLocationStore(time)
            : new ZLinkProviderLocationRepository(provider, time);
        var liveOwner = await ClaimAsync(repository, "live-descriptor-owner");
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(
                    Descriptor("source", liveOwner),
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        var contender = await ClaimAsync(repository, "contending-descriptor-owner");

        Assert.Equal(
            ZLinkLocationWriteStatus.RejectedConflict,
            (
                await repository.UpdateMeshNodeAsync(
                    Descriptor("source", contender),
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
    }

    [Fact]
    public async Task DescriptorRenewCommitsThroughSameOwnerLeaseHeartbeat()
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new DescriptorCasConflictLocationStore(
            inner,
            DescriptorConflictMutation.Heartbeat
        );
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "descriptor-heartbeat-owner");
        var preparing = Descriptor("source", owner) with
        {
            State = ZLinkFrameworkRuntimeState.Preparing,
        };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(preparing, ZLinkLocationWriteIntent.NewClaim)
            ).Status
        );
        provider.Arm();

        var result = await repository.UpdateMeshNodeAsync(
            preparing with
            {
                DescriptorRevision = preparing.DescriptorRevision + 1,
                State = ZLinkFrameworkRuntimeState.Serving,
            },
            ZLinkLocationWriteIntent.Renew
        );

        Assert.Equal(ZLinkLocationWriteStatus.Stored, result.Status);
        Assert.Equal(1, provider.DescriptorWriteAttempts);
        Assert.Equal(
            ZLinkFrameworkRuntimeState.Serving,
            Assert.Single((await repository.ListMeshNodesAsync("play", default)).Items).State
        );
    }

    [Theory]
    [InlineData("ReplaceOwner")]
    [InlineData("ReplaceRow")]
    [InlineData("DeleteRow")]
    [InlineData("RegressRevision")]
    public async Task DescriptorRenewConflictRejectsChangedOwnerOrPredecessor(string mutationName)
    {
        var mutation = Enum.Parse<DescriptorConflictMutation>(mutationName);
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new DescriptorCasConflictLocationStore(inner, mutation);
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, $"descriptor-stale-{mutation}");
        var preparing = Descriptor("source", owner) with
        {
            DescriptorRevision = 2,
            State = ZLinkFrameworkRuntimeState.Preparing,
        };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(preparing, ZLinkLocationWriteIntent.NewClaim)
            ).Status
        );
        provider.Arm();

        var result = await repository.UpdateMeshNodeAsync(
            preparing with
            {
                DescriptorRevision = 3,
                State = ZLinkFrameworkRuntimeState.Serving,
            },
            ZLinkLocationWriteIntent.Renew
        );

        Assert.Equal(ZLinkLocationWriteStatus.IgnoredStale, result.Status);
        Assert.Equal(1, provider.DescriptorWriteAttempts);
    }

    [Fact]
    public async Task DescriptorRenewCommitsThroughRepeatedOwnerLeaseHeartbeat()
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new DescriptorCasConflictLocationStore(
            inner,
            DescriptorConflictMutation.Heartbeat,
            repeatMutation: true
        );
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "descriptor-retry-owner");
        var preparing = Descriptor("source", owner) with
        {
            State = ZLinkFrameworkRuntimeState.Preparing,
        };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(preparing, ZLinkLocationWriteIntent.NewClaim)
            ).Status
        );
        provider.Arm();

        var result = await repository.UpdateMeshNodeAsync(
            preparing with
            {
                DescriptorRevision = preparing.DescriptorRevision + 1,
                State = ZLinkFrameworkRuntimeState.Serving,
            },
            ZLinkLocationWriteIntent.Renew
        );

        Assert.Equal(ZLinkLocationWriteStatus.Stored, result.Status);
        Assert.Equal(1, provider.DescriptorWriteAttempts);
    }

    [Fact]
    public async Task SharedOpaqueProvider_CreatesAndReadsAuthorityAcrossRepositories()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var source = new ZLinkProviderLocationRepository(provider);
        var target = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(target, "target-owner");
        var descriptor = Descriptor("target", owner);
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (await target.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim)).Status
        );

        var request = Reservation("actor:shared", descriptor, owner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await source.ReserveAsync(request)
        );
        Assert.Empty(await ScanKeysAsync(provider, "zlink:v11:creation-reservation:"));
        var committed = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await target.CommitAsync(reserved.Reservation, new byte[] { 0x22 })
        );
        var observed = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await target.ReadAuthorityAsync(request.Key)
        );

        Assert.Equal(committed.Snapshot.StoreVersion, observed.Snapshot.StoreVersion);
        Assert.Equal((byte)0x22, observed.Snapshot.Payload.Span[0]);
        Assert.Equal(owner.OwnerId, observed.Snapshot.OwnerId);
    }

    [Fact]
    public async Task ReservedCreationCompletesAfterPlacementWeightBecomesZero()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "target-owner");
        var descriptor = Descriptor("target", owner, actorLimit: 1);
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim)
            ).Status
        );
        var request = Reservation("actor:weight-change", descriptor, owner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(request)
        );

        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(
                    descriptor with
                    {
                        DescriptorRevision = descriptor.DescriptorRevision + 1,
                        PlacementWeight = 0,
                    },
                    ZLinkLocationWriteIntent.Renew
                )
            ).Status
        );

        Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(reserved.Reservation, new byte[] { 0x23 })
        );
        var current = Assert.Single((await repository.ListMeshNodesAsync("play", default)).Items);
        Assert.Equal(0, current.PlacementWeight);
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(
                    current with
                    {
                        DescriptorRevision = current.DescriptorRevision + 1,
                        PlacementWeight = 100,
                    },
                    ZLinkLocationWriteIntent.Renew
                )
            ).Status
        );
        Assert.IsType<ZLinkObjectReserveResult.PlacementCapacityExhausted>(
            await repository.ReserveAsync(Reservation("actor:capacity-proof", descriptor, owner))
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RecreatingDeletedAuthorityAdvancesObjectGeneration(bool userSpot)
    {
        var objectKind = userSpot
            ? ZLinkPlacementObjectKind.UserSpot
            : ZLinkPlacementObjectKind.Actor;
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "target-owner");
        var descriptor = Descriptor("target", owner);
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim)
            ).Status
        );
        var key = $"recreate:{objectKind}";
        var request = Reservation(key, descriptor, owner, objectKind);
        var first = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(request)
        );
        var committed = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(first.Reservation, new byte[] { 0x24 })
            )
            .Snapshot;
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
            await repository.CompareExchangeAuthorityAsync(
                request.Key,
                committed.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            )
        );

        var second = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(request)
        );

        Assert.True(second.Reservation.ObjectGeneration > first.Reservation.ObjectGeneration);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ExpiredOwnerActiveAuthorityWithUnreadablePayloadIsPreserved(bool userSpot)
    {
        var objectKind = userSpot
            ? ZLinkPlacementObjectKind.UserSpot
            : ZLinkPlacementObjectKind.Actor;
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(repository, "source-owner");
        var targetOwner = await ClaimAsync(repository, "target-owner");
        var sourceDescriptor = Descriptor("source", sourceOwner);
        var targetDescriptor = Descriptor("target", targetOwner);
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(
                    sourceDescriptor,
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await repository.UpdateMeshNodeAsync(
                    targetDescriptor,
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        var key = $"expired-owner:{objectKind}";
        var firstRequest = Reservation(key, sourceDescriptor, sourceOwner, objectKind);
        var first = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(firstRequest)
        );
        var committed = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(first.Reservation, new byte[] { 0x25 })
            )
            .Snapshot;
        Assert.Equal(
            ZLinkOwnerLeaseReleaseResult.Released,
            await repository.ReleaseOwnerLeaseAsync(sourceOwner)
        );

        var replacementRequest = Reservation(key, targetDescriptor, targetOwner, objectKind);
        // Location runtime §6.1 releases only a steady Ready record, and nobody can read this one.
        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.ReserveAsync(replacementRequest)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        var observed = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(firstRequest.Key)
            )
            .Snapshot;

        Assert.Equal(committed.StoreVersion, observed.StoreVersion);
        Assert.Equal(committed.ObjectGeneration, observed.ObjectGeneration);
        Assert.Equal(sourceOwner.OwnerId, observed.OwnerId);
        Assert.Equal(sourceDescriptor.Rid, observed.Allocation.Descriptor.Rid);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ExpiredOwnerLeaseRecordWithMatchingGenerationReclaimsReservedAuthority(
        bool userSpot
    )
    {
        var objectKind = userSpot
            ? ZLinkPlacementObjectKind.UserSpot
            : ZLinkPlacementObjectKind.Actor;
        var inner = new ZLinkInMemoryProviderLocationStore();
        var source = new ZLinkProviderLocationRepository(inner);
        var sourceOwner = await ClaimAsync(source, "expired-record-source");
        var targetOwner = await ClaimAsync(source, "expired-record-target");
        var sourceDescriptor = Descriptor("source", sourceOwner);
        var targetDescriptor = Descriptor("target", targetOwner);
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await source.UpdateMeshNodeAsync(
                    sourceDescriptor,
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await source.UpdateMeshNodeAsync(
                    targetDescriptor,
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );

        var key = $"expired-record:{objectKind}";
        var first = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await source.ReserveAsync(Reservation(key, sourceDescriptor, sourceOwner, objectKind))
        );
        var repository = new ZLinkProviderLocationRepository(
            new ExpiredOwnerLeaseReadLocationStore(
                inner,
                ZLinkProviderLocationRepository.OwnerKey(sourceOwner.OwnerId)
            )
        );

        var replacement = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(
                Reservation(key, targetDescriptor, targetOwner, objectKind)
            )
        );

        Assert.True(replacement.Reservation.ObjectGeneration > first.Reservation.ObjectGeneration);
        Assert.Equal(targetOwner, replacement.Reservation.TargetOwner);
    }

    [Fact]
    public async Task ConcurrentExpiredOwnerReservationsPreserveActiveAuthority()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var firstRepository = new ZLinkProviderLocationRepository(provider);
        var secondRepository = new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(firstRepository, "source-owner");
        var targetOwner = await ClaimAsync(firstRepository, "target-owner");
        var sourceDescriptor = Descriptor("source", sourceOwner);
        var targetDescriptor = Descriptor("target", targetOwner, actorLimit: 1);
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await firstRepository.UpdateMeshNodeAsync(
                    sourceDescriptor,
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await firstRepository.UpdateMeshNodeAsync(
                    targetDescriptor,
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        var key = "actor:concurrent-expired-owner";
        var firstRequest = Reservation(key, sourceDescriptor, sourceOwner);
        var first = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await firstRepository.ReserveAsync(firstRequest)
        );
        var committed = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await firstRepository.CommitAsync(first.Reservation, new byte[] { 0x26 })
            )
            .Snapshot;
        Assert.Equal(
            ZLinkOwnerLeaseReleaseResult.Released,
            await firstRepository.ReleaseOwnerLeaseAsync(sourceOwner)
        );
        var replacementRequest = Reservation(key, targetDescriptor, targetOwner);

        var failures = await Task.WhenAll(
            Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await firstRepository.ReserveAsync(replacementRequest)
            ),
            Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await secondRepository.ReserveAsync(replacementRequest)
            )
        );
        Assert.All(
            failures,
            failure => Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind)
        );
        var observed = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await firstRepository.ReadAuthorityAsync(firstRequest.Key)
            )
            .Snapshot;
        Assert.Equal(committed.StoreVersion, observed.StoreVersion);
        Assert.Equal(committed.ObjectGeneration, observed.ObjectGeneration);
        Assert.Equal(sourceOwner.OwnerId, observed.OwnerId);
        Assert.Equal(sourceDescriptor.Rid, observed.Allocation.Descriptor.Rid);
    }

    [Fact]
    public async Task SharedOpaqueProvider_RelocationOwnerAndAllocationCommitAreAtomic()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var source = new ZLinkProviderLocationRepository(provider);
        var target = new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(source, "source-owner");
        var targetOwner = await ClaimAsync(target, "target-owner");
        var sourceDescriptor = Descriptor("source", sourceOwner, actorLimit: 2);
        var targetDescriptor = Descriptor("target", targetOwner, actorLimit: 2);
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await source.UpdateMeshNodeAsync(
                    sourceDescriptor,
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await target.UpdateMeshNodeAsync(
                    targetDescriptor,
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );

        var sourceOccupant = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await source.ReserveAsync(
                Reservation("actor:source-occupant", sourceDescriptor, sourceOwner)
            )
        );
        _ = await source.CommitAsync(sourceOccupant.Reservation, new byte[] { 0x30 });
        var request = Reservation("actor:relocation", sourceDescriptor, sourceOwner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await source.ReserveAsync(request)
        );
        var created = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await source.CommitAsync(reserved.Reservation, new byte[] { 0x31 })
            )
            .Snapshot;
        var targetAllocation = created.Allocation with
        {
            Descriptor = new ZLinkMeshNodeDescriptorKey("play", targetDescriptor.Rid),
            DescriptorLifecycleGeneration = targetDescriptor.LifecycleGeneration,
        };
        var targetGeneration = created.AuthorityOwnerGeneration + 1;

        var moved = Assert
            .IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                await source.CompareExchangeAuthorityAsync(
                    request.Key,
                    created.StoreVersion,
                    new ZLinkAuthorityMutation.Put(
                        new byte[] { 0x32 },
                        ZLinkAuthorityGenerationTransition.NewOwner,
                        targetOwner,
                        targetAllocation,
                        targetGeneration
                    )
                )
            )
            .Snapshot;
        var observed = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await target.ReadAuthorityAsync(request.Key))
            .Snapshot;

        Assert.Equal(targetOwner.OwnerId, moved.OwnerId);
        Assert.Equal(
            targetOwner,
            new ZLinkLocationOwnerToken(observed.OwnerId, observed.OwnerLeaseGeneration)
        );
        Assert.Equal(created.ObjectGeneration, observed.ObjectGeneration);
        Assert.Equal(targetGeneration, observed.AuthorityOwnerGeneration);
        Assert.True(targetGeneration > created.AuthorityOwnerGeneration);
        Assert.Equal(targetDescriptor.Rid, observed.Allocation.Descriptor.Rid);
        _ = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await target.ReserveAsync(
                Reservation("actor:target-full", targetDescriptor, targetOwner)
            )
        );
        Assert.IsType<ZLinkObjectReserveResult.PlacementCapacityExhausted>(
            await target.ReserveAsync(
                Reservation("actor:target-full-next", targetDescriptor, targetOwner)
            )
        );
        _ = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await source.ReserveAsync(
                Reservation("actor:source-freed", sourceDescriptor, sourceOwner)
            )
        );
        Assert.IsType<ZLinkObjectReserveResult.PlacementCapacityExhausted>(
            await source.ReserveAsync(
                Reservation("actor:source-full", sourceDescriptor, sourceOwner)
            )
        );
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Conflict>(
            await target.CompareExchangeAuthorityAsync(
                request.Key,
                created.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    new byte[] { 0x32 },
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    targetOwner,
                    targetAllocation,
                    targetGeneration
                )
            )
        );
    }

    [Fact]
    public async Task SharedOpaqueProvider_RelocationOwnerCommitRetriesUnchangedAuthorityAfterAllocationConflict()
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new AuthorityAllocationConflictOnceLocationStore(inner);
        var source = new ZLinkProviderLocationRepository(provider);
        var target = new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(source, "source-owner");
        var targetOwner = await ClaimAsync(target, "target-owner");
        var sourceDescriptor = Descriptor("source", sourceOwner);
        var targetDescriptor = Descriptor("target", targetOwner);
        _ = await source.UpdateMeshNodeAsync(sourceDescriptor, ZLinkLocationWriteIntent.NewClaim);
        _ = await target.UpdateMeshNodeAsync(targetDescriptor, ZLinkLocationWriteIntent.NewClaim);

        var request = Reservation(
            "actor:relocation-allocation-retry",
            sourceDescriptor,
            sourceOwner
        );
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await source.ReserveAsync(request)
        );
        var created = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await source.CommitAsync(reserved.Reservation, new byte[] { 0x33 })
            )
            .Snapshot;
        provider.ResetAuthorityMoveAttempts();
        provider.ConflictNextAuthorityMove = true;
        var targetGeneration = created.AuthorityOwnerGeneration + 1;

        var moved = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await source.CompareExchangeAuthorityAsync(
                request.Key,
                created.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    new byte[] { 0x34 },
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    targetOwner,
                    created.Allocation with
                    {
                        Descriptor = new ZLinkMeshNodeDescriptorKey("play", targetDescriptor.Rid),
                        DescriptorLifecycleGeneration = targetDescriptor.LifecycleGeneration,
                    },
                    targetGeneration
                )
            )
        );

        Assert.Equal(2, provider.AuthorityMoveAttempts);
        Assert.Equal(targetOwner.OwnerId, moved.Snapshot.OwnerId);
        Assert.Equal(targetGeneration, moved.Snapshot.AuthorityOwnerGeneration);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Stale_Authority_Delete_Submits_The_Expected_Version_Fence(bool stopAfterRead)
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new ApplyThenThrowLocationStore(inner);
        var source = new ZLinkProviderLocationRepository(provider);
        var target = new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(source, "source-owner");
        var targetOwner = await ClaimAsync(target, "target-owner");
        var sourceDescriptor = Descriptor("source", sourceOwner);
        var targetDescriptor = Descriptor("target", targetOwner);
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await source.UpdateMeshNodeAsync(
                    sourceDescriptor,
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await target.UpdateMeshNodeAsync(
                    targetDescriptor,
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );

        var createRequest = Reservation("actor:stale-delete", sourceDescriptor, sourceOwner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await source.ReserveAsync(createRequest)
        );
        var created = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await source.CommitAsync(reserved.Reservation, new byte[] { 0x31 })
            )
            .Snapshot;
        _ = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await source.CompareExchangeAuthorityAsync(
                createRequest.Key,
                created.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    new byte[] { 0x32 },
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    targetOwner,
                    created.Allocation with
                    {
                        Descriptor = new ZLinkMeshNodeDescriptorKey("play", targetDescriptor.Rid),
                        DescriptorLifecycleGeneration = targetDescriptor.LifecycleGeneration,
                    },
                    created.AuthorityOwnerGeneration + 1
                )
            )
        );

        var deleteBatchesBefore = provider.DeleteBatchCalls;
        using var stopDeadline = new CancellationTokenSource();
        if (stopAfterRead)
        {
            provider.AfterRead = stopDeadline.Cancel;
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                source
                    .CompareExchangeAuthorityAsync(
                        createRequest.Key,
                        created.StoreVersion,
                        new ZLinkAuthorityMutation.Delete(),
                        stopDeadline.Token
                    )
                    .AsTask()
            );
            Assert.Equal(deleteBatchesBefore, provider.DeleteBatchCalls);
        }
        else
        {
            var stale = await source.CompareExchangeAuthorityAsync(
                createRequest.Key,
                created.StoreVersion,
                new ZLinkAuthorityMutation.Delete()
            );
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Conflict>(stale);
            Assert.Equal(deleteBatchesBefore + 1, provider.DeleteBatchCalls);
        }
        var current = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await target.ReadAuthorityAsync(createRequest.Key)
        );
        Assert.Equal(targetOwner.OwnerId, current.Snapshot.OwnerId);
        Assert.Equal(created.ObjectGeneration, current.Snapshot.ObjectGeneration);
    }

    [Theory]
    [InlineData("small-3", true)]
    [InlineData("small-3", false)]
    [InlineData("empty-0", false)]
    public async Task AggregateStorageGolden_provider_writes_and_reclaims_inventory(
        string name,
        bool commit
    )
    {
        var path = Common.FrameworkTestEnvironment.GetWirePath("golden/aggregate-storage-v1.json");
        using var golden = System.Text.Json.JsonDocument.Parse(System.IO.File.ReadAllText(path));
        var vector = golden
            .RootElement.GetProperty("cases")
            .EnumerateArray()
            .Single(item => item.GetProperty("name").GetString() == name);
        var aggregate = vector.GetProperty("aggregate");
        var fields = aggregate.GetProperty("decoded");
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "golden-owner");
        var descriptor = Descriptor("target", owner);
        await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var participants = new List<ZLinkAggregateParticipant>();
        foreach (var page in vector.GetProperty("pages").EnumerateArray())
        {
            foreach (
                var entry in page.GetProperty("decoded").GetProperty("entries").EnumerateArray()
            )
            {
                var authorityKey = new ZLinkAuthorityKey(
                    entry.GetProperty("authorityKey").GetString()!
                );
                Assert.True(ZLinkAuthorityKeyCodec.TryDecodeActor(authorityKey, out var actorId));
                var reserve = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                    await repository.ReserveAsync(Reservation(actorId, descriptor, owner))
                );
                var payload = ActorPayload(
                    actorId,
                    descriptor,
                    owner,
                    ZLinkActorAuthorityState.Ready
                );
                var created = Assert
                    .IsType<ZLinkObjectCommitResult.Committed>(
                        await repository.CommitAsync(reserve.Reservation, payload)
                    )
                    .Snapshot;
                var input = vector.GetProperty("participantHashInputs");
                participants.Add(
                    new(
                        authorityKey,
                        created.StoreVersion,
                        ZLinkAuthorityGenerationTransition.Preserve,
                        commit
                            ? payload
                            : Convert.FromHexString(
                                input.GetProperty("authorityPayloadHex").GetString()!
                            ),
                        Convert.FromHexString(
                            input.GetProperty("membershipMutationHex").GetString()!
                        )
                    )
                );
            }
        }

        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(
                new(
                    fields.GetProperty("aggregateId").GetGuid(),
                    ulong.Parse(fields.GetProperty("aggregateGeneration").GetString()!),
                    participants,
                    new byte[32],
                    new ZLinkMeshNodeDescriptorKey("play", descriptor.Rid),
                    descriptor.LifecycleGeneration,
                    new ZLinkCapacityVector(0, 0, null),
                    owner
                )
            )
        );
        var storageKeys = golden.RootElement.GetProperty("storageKeys");
        var prefix = storageKeys.GetProperty("input").GetProperty("prefix").GetString()!;
        ZLinkStoreKey Key(System.Text.Json.JsonElement record) =>
            new(prefix + record.GetProperty("key").GetString()!["golden:".Length..]);
        var root = vector.GetProperty("root");
        var expectedRoot = JsonNode.Parse(
            Convert.FromHexString(root.GetProperty("jcsHex").GetString()!)
        )!;
        var expectedAggregate = JsonNode.Parse(
            Convert.FromHexString(aggregate.GetProperty("jcsHex").GetString()!)
        )!;
        expectedAggregate["targetDescriptor"]!["meshName"] = "play";
        expectedAggregate["targetDescriptor"]!["routingIdHex"] = descriptor.Rid.ToHex();
        expectedAggregate["targetDescriptorLifecycleGeneration"] =
            descriptor.LifecycleGeneration.ToString(CultureInfo.InvariantCulture);
        expectedAggregate["targetOwner"]!["ownerLeaseGeneration"] = owner.LeaseGeneration.ToString(
            CultureInfo.InvariantCulture
        );
        expectedAggregate["capacity"]!["actors"] = 0;
        foreach (var page in vector.GetProperty("pages").EnumerateArray())
        {
            var expectedPage = JsonNode.Parse(
                Convert.FromHexString(page.GetProperty("jcsHex").GetString()!)
            )!;
            var entries = expectedPage["entries"]!.AsArray();
            for (var index = 0; index < entries.Count; index++)
            {
                entries[index]!["expectedStoreVersion"] = participants[index].ExpectedStoreVersion;
                entries[index]!["ownerTransition"] = "preserve";
                if (commit)
                    entries[index]!["authorityPayloadSha256"] = Convert
                        .ToHexString(SHA256.HashData(participants[index].AuthorityPayload.Span))
                        .ToLowerInvariant();
            }
            var pageBytes = Encoding.UTF8.GetBytes(expectedPage.ToJsonString());
            var storedPage = Assert.IsType<ZLinkStoreReadResult.Found>(
                await provider.ReadAsync(Key(page))
            );
            Assert.Equal(pageBytes, storedPage.Value.Bytes.ToArray());

            expectedRoot["topPages"]![0]!["sha256"] = Convert
                .ToHexString(SHA256.HashData(pageBytes))
                .ToLowerInvariant();
            var digestInput = expectedRoot.DeepClone().AsObject();
            digestInput.Remove("digestSha256");
            var digest = SHA256.HashData(Encoding.UTF8.GetBytes(digestInput.ToJsonString()));
            expectedRoot["digestSha256"] = Convert.ToHexString(digest).ToLowerInvariant();
            expectedAggregate["inventoryDigestSha256"] = expectedRoot[
                "digestSha256"
            ]!.GetValue<string>();
        }

        var row = Assert.IsType<ZLinkStoreReadResult.Found>(
            await provider.ReadAsync(Key(aggregate))
        );
        Assert.Equal(
            Encoding.UTF8.GetBytes(expectedAggregate.ToJsonString()),
            row.Value.Bytes.ToArray()
        );
        var rootRow = Assert.IsType<ZLinkStoreReadResult.Found>(
            await provider.ReadAsync(Key(root))
        );
        Assert.Equal(
            Encoding.UTF8.GetBytes(expectedRoot.ToJsonString()),
            rootRow.Value.Bytes.ToArray()
        );

        var childKeys = new List<ZLinkStoreKey>();
        for (var index = 0; index < participants.Count; index++)
        {
            var participant = participants[index];
            var partPrefix = root.GetProperty("key")
                .GetString()!
                .Replace("golden:", prefix, StringComparison.Ordinal)[..^"root".Length];
            var payloadKey = new ZLinkStoreKey($"{partPrefix}participant:{index}:authorityPayload");
            var membershipKey = new ZLinkStoreKey(
                $"{partPrefix}participant:{index}:membershipMutation"
            );
            childKeys.Add(payloadKey);
            childKeys.Add(membershipKey);
            var storedPayload = Assert.IsType<ZLinkStoreReadResult.Found>(
                await provider.ReadAsync(payloadKey)
            );
            Assert.Equal(
                participant.AuthorityPayload.ToArray(),
                storedPayload.Value.Bytes.ToArray()
            );
            var storedMutation = Assert.IsType<ZLinkStoreReadResult.Found>(
                await provider.ReadAsync(membershipKey)
            );
            Assert.Equal(
                participant.MembershipMutation.ToArray(),
                storedMutation.Value.Bytes.ToArray()
            );
            var pending = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(participant.Key)
            );
            Assert.Equal(participant.ExpectedStoreVersion, pending.Snapshot.StoreVersion);
            var physical = Assert.IsType<ZLinkStoreReadResult.Found>(
                await provider.ReadAsync(
                    ZLinkProviderLocationRepository.AuthorityMetaKey(participant.Key)
                )
            );
            Assert.NotEqual(physical.Value.Version.Value, pending.Snapshot.StoreVersion);
        }

        if (commit)
            Assert.Equal(
                ZLinkAggregateCommitResult.Committed,
                await repository.CommitAggregateAsync(prepared.Fence)
            );
        else
            Assert.Equal(
                ZLinkAggregateAbortResult.Aborted,
                await repository.AbortAggregateAsync(prepared.Fence)
            );
        var terminal = Assert.IsType<ZLinkStoreReadResult.Found>(
            await provider.ReadAsync(Key(aggregate))
        );
        expectedAggregate["state"] = commit ? "committed" : "aborted";
        Assert.Equal(
            Encoding.UTF8.GetBytes(expectedAggregate.ToJsonString()),
            terminal.Value.Bytes.ToArray()
        );
        foreach (
            var key in childKeys
                .Append(Key(root))
                .Concat(vector.GetProperty("pages").EnumerateArray().Select(Key))
        )
            Assert.IsType<ZLinkStoreReadResult.Missing>(await provider.ReadAsync(key));

        var recovering = new ZLinkProviderLocationRepository(provider);
        Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await recovering.PrepareAggregateAsync(
                new(
                    Guid.NewGuid(),
                    1,
                    [],
                    new byte[32],
                    new("play", descriptor.Rid),
                    descriptor.LifecycleGeneration,
                    new(0, 0, null),
                    owner
                )
            )
        );
        Assert.IsType<ZLinkStoreReadResult.Missing>(await provider.ReadAsync(Key(aggregate)));
    }

    [Fact]
    public async Task SharedOpaqueProvider_ReconcilesAppliedAggregateAfterReplyLoss()
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new ApplyThenThrowLocationStore(inner);
        var repository = new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(repository, "source-owner");
        var targetOwner = await ClaimAsync(repository, "target-owner");
        var sourceDescriptor = Descriptor("source", sourceOwner);
        var targetDescriptor = Descriptor("target", targetOwner);
        _ = await repository.UpdateMeshNodeAsync(
            sourceDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        _ = await repository.UpdateMeshNodeAsync(
            targetDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        var actorId = "actor:ambiguous-aggregate";
        var createRequest = Reservation(actorId, sourceDescriptor, sourceOwner);
        var sourcePayload = ActorPayload(
            actorId,
            sourceDescriptor,
            sourceOwner,
            ZLinkActorAuthorityState.Ready
        );
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(createRequest)
        );
        var created = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reserved.Reservation, sourcePayload)
            )
            .Snapshot;
        var request = new ZLinkAggregatePrepareRequest(
            Guid.NewGuid(),
            1,
            [
                new ZLinkAggregateParticipant(
                    createRequest.Key,
                    created.StoreVersion,
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    sourcePayload,
                    new byte[] { 0x63 }
                ),
            ],
            Enumerable.Repeat((byte)0x64, 32).ToArray(),
            new ZLinkMeshNodeDescriptorKey("play", targetDescriptor.Rid),
            targetDescriptor.LifecycleGeneration,
            new ZLinkCapacityVector(1, 0, null),
            targetOwner
        );

        provider.ThrowAfterNextWrite = true;
        // The participant batch, page, inventory root, claim and authority marker
        // precede the final Prepared write.
        provider.SkipWritesBeforeThrow = 5;
        var reconciled = Assert.IsType<ZLinkAggregatePrepareResult.AlreadyPrepared>(
            await repository.PrepareAggregateAsync(request)
        );

        Assert.Equal(
            created.AuthorityOwnerGeneration + 1,
            reconciled.TargetAuthorityOwnerGenerations[createRequest.Key]
        );
        Assert.Equal(
            ZLinkAggregateCommitResult.Committed,
            await repository.CommitAggregateAsync(reconciled.Fence)
        );
        var afterCommit = Assert.IsType<ZLinkAggregatePrepareResult.AlreadyPrepared>(
            await repository.PrepareAggregateAsync(request)
        );
        Assert.Equal(
            reconciled.TargetAuthorityOwnerGenerations[createRequest.Key],
            afterCommit.TargetAuthorityOwnerGenerations[createRequest.Key]
        );
    }

    [Fact]
    public async Task SharedOpaqueProvider_CommittedAggregateIsVisibleBeforePhysicalNormalization()
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var inspection = new InspectAuthorityBatchLocationStore(inner);
        var provider = new ApplyThenThrowLocationStore(inspection);
        var repository = new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(repository, "source-owner");
        var targetOwner = await ClaimAsync(repository, "target-owner");
        var sourceDescriptor = Descriptor("source", sourceOwner);
        var targetDescriptor = Descriptor("target", targetOwner);
        _ = await repository.UpdateMeshNodeAsync(
            sourceDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        _ = await repository.UpdateMeshNodeAsync(
            targetDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        var actorId = "actor:aggregate-visible";
        var createRequest = Reservation(actorId, sourceDescriptor, sourceOwner);
        var sourcePayload = ActorPayload(
            actorId,
            sourceDescriptor,
            sourceOwner,
            ZLinkActorAuthorityState.Ready
        );
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(createRequest)
        );
        var created = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reserved.Reservation, sourcePayload)
            )
            .Snapshot;
        var relocationId = Guid.NewGuid();
        var sourceFence = new ZLinkAuthorityRelocation.CoordinatorFence(
            sourceDescriptor.Rid.ToHex(),
            sourceDescriptor.LifecycleGeneration,
            sourceOwner.OwnerId,
            (ulong)sourceOwner.LeaseGeneration,
            created.StoreVersion
        );
        var relocation = new ZLinkAuthorityRelocation(
            relocationId,
            Pb.RelocationPhase.Committed,
            sourceFence.Identity,
            new(
                targetDescriptor.Rid.ToHex(),
                targetDescriptor.LifecycleGeneration,
                targetOwner.OwnerId,
                (ulong)targetOwner.LeaseGeneration,
                1
            ),
            sourceFence,
            Convert.ToHexString(Enumerable.Repeat((byte)0x68, 32).ToArray()).ToLowerInvariant(),
            1
        );
        var request = new ZLinkAggregatePrepareRequest(
            relocationId,
            1,
            [
                new ZLinkAggregateParticipant(
                    createRequest.Key,
                    created.StoreVersion,
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    sourcePayload,
                    new byte[] { 0x67 }
                ),
            ],
            Enumerable.Repeat((byte)0x68, 32).ToArray(),
            new ZLinkMeshNodeDescriptorKey("play", targetDescriptor.Rid),
            targetDescriptor.LifecycleGeneration,
            new ZLinkCapacityVector(1, 0, null),
            targetOwner
        )
        {
            Relocation = relocation with { Phase = Pb.RelocationPhase.Prepared },
        };
        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(request)
        );

        provider.ThrowAfterNextWrite = true;
        provider.BlockWritesAfterThrownResponse = true;
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.CommitAggregateAsync(
                prepared.Fence,
                [],
                default,
                new(createRequest.Key, 1)
            )
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.IsType<IOException>(failure.InnerException);

        var visible = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(createRequest.Key)
            )
            .Snapshot;
        AssertCommittedActorPayload(
            request.Participants[0],
            visible,
            targetDescriptor,
            targetOwner
        );
        Assert.Equal(targetOwner.OwnerId, visible.OwnerId);
        Assert.Equal(
            prepared.TargetAuthorityOwnerGenerations[createRequest.Key],
            visible.AuthorityOwnerGeneration
        );
        Assert.Equal(targetDescriptor.Rid, visible.Allocation.Descriptor.Rid);
        Assert.Equal(relocation, visible.Relocation);

        provider.BlockWrites = false;
        Assert.Equal(
            ZLinkAggregateCommitResult.AlreadyCommitted,
            await repository.CommitAggregateAsync(
                prepared.Fence,
                [],
                default,
                new(createRequest.Key, 1)
            )
        );
        var normalized = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(createRequest.Key)
            )
            .Snapshot;
        Assert.Equal(visible.Payload.ToArray(), normalized.Payload.ToArray());
        Assert.Equal(visible.AuthorityOwnerGeneration, normalized.AuthorityOwnerGeneration);
        Assert.Equal(relocation, normalized.Relocation);

        var clear = new ZLinkAuthorityMutation.Put(
            normalized.Payload,
            ZLinkAuthorityGenerationTransition.Preserve,
            TargetOwner: null,
            TargetAllocation: null
        )
        {
            ClearRelocation = true,
            Relocation = relocation,
        };
        var foreign = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Conflict>(
            await repository.CompareExchangeAuthorityAsync(
                createRequest.Key,
                normalized.StoreVersion,
                clear with
                {
                    Relocation = relocation with { RelocationId = Guid.NewGuid() },
                }
            )
        );
        Assert.Equal(
            relocation,
            Assert.IsType<ZLinkAuthorityReadResult.Found>(foreign.Current).Snapshot.Relocation
        );

        var completed = Assert
            .IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                await repository.CompareExchangeAuthorityAsync(
                    createRequest.Key,
                    normalized.StoreVersion,
                    clear with
                    {
                        ClearRelocation = false,
                        Relocation = relocation with { Phase = Pb.RelocationPhase.Completed },
                    }
                )
            )
            .Snapshot;
        var removeCompleted = clear with { Relocation = completed.Relocation };
        var stale = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Conflict>(
            await repository.CompareExchangeAuthorityAsync(
                createRequest.Key,
                normalized.StoreVersion,
                removeCompleted
            )
        );
        Assert.Equal(
            completed.Relocation,
            Assert.IsType<ZLinkAuthorityReadResult.Found>(stale.Current).Snapshot.Relocation
        );
        var authorityKey = ZLinkProviderLocationRepository.AuthorityMetaKey(createRequest.Key);
        var writes = new List<ZLinkStoreWriteRequest>();
        inspection.Inspect = request =>
        {
            writes.Add(request);
            return Task.CompletedTask;
        };
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await repository.CompareExchangeAuthorityAsync(
                createRequest.Key,
                completed.StoreVersion,
                removeCompleted
            )
        );
        var write = Assert.Single(writes);
        var condition = Assert.Single(write.Conditions.OfType<ZLinkStoreCondition.Version>());
        Assert.Equal(authorityKey, condition.Key);
        Assert.Equal(completed.StoreVersion, condition.Expected.Value);
        Assert.Equal(
            authorityKey,
            Assert.IsType<ZLinkStoreMutation.Put>(Assert.Single(write.Mutations)).Key
        );
        var steady = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(createRequest.Key)
            )
            .Snapshot;
        Assert.Null(steady.Relocation);
        Assert.Equal(targetOwner.OwnerId, steady.OwnerId);
        Assert.Equal(normalized.AuthorityOwnerGeneration, steady.AuthorityOwnerGeneration);
        Assert.Equal(normalized.ObjectGeneration, steady.ObjectGeneration);
        Assert.Equal(normalized.OwnerLeaseGeneration, steady.OwnerLeaseGeneration);
        Assert.Equal(normalized.Allocation, steady.Allocation);
        Assert.Equal(normalized.Payload.ToArray(), steady.Payload.ToArray());
    }

    [Fact]
    public async Task SharedOpaqueProvider_ConcurrentDistinctReservationsHideCounterContention()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "target-owner");
        var descriptor = Descriptor("target", owner);
        _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);

        var results = await Task.WhenAll(
            Enumerable
                .Range(0, 64)
                .Select(index =>
                    repository
                        .ReserveAsync(
                            Reservation($"actor:counter-contention:{index}", descriptor, owner)
                        )
                        .AsTask()
                )
        );

        var reservations = results
            .Select(static result => Assert.IsType<ZLinkObjectReserveResult.Reserved>(result))
            .ToArray();
        Assert.All(
            reservations,
            reservation => Assert.Equal(1UL, reservation.Reservation.AuthorityOwnerGeneration)
        );
    }

    [Fact]
    public async Task ReserveUsesGoldenNextToIssueCountersAsBareDecimal()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "counter-golden-owner");
        var descriptor = Descriptor("target", owner);
        _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var authority = ZLinkAuthorityKeyCodec.EncodeActor("actor:counter-golden");
        await SeedCounterAsync(provider, ObjectCounterKey(authority), "7");
        await SeedCounterAsync(provider, AuthorityOwnerCounterKey(authority), "7");

        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(Reservation("actor:counter-golden", descriptor, owner))
        );

        Assert.Equal(7UL, reserved.Reservation.ObjectGeneration);
        Assert.Equal(7UL, reserved.Reservation.AuthorityOwnerGeneration);
        Assert.Equal("8", await ReadCounterAsync(provider, ObjectCounterKey(authority)));
        Assert.Equal("8", await ReadCounterAsync(provider, AuthorityOwnerCounterKey(authority)));
    }

    [Fact]
    public async Task ReserveBootstrapsAbsentGenerationCountersAtOne()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "counter-bootstrap-owner");
        var descriptor = Descriptor("target", owner);
        _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);

        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(Reservation("actor:counter-bootstrap", descriptor, owner))
        );

        Assert.Equal(1UL, reserved.Reservation.ObjectGeneration);
        Assert.Equal(1UL, reserved.Reservation.AuthorityOwnerGeneration);
        Assert.Equal(
            "2",
            await ReadCounterAsync(provider, ObjectCounterKey(reserved.Reservation.Key))
        );
        Assert.Equal(
            "2",
            await ReadCounterAsync(provider, AuthorityOwnerCounterKey(reserved.Reservation.Key))
        );
    }

    [Fact]
    public async Task ReserveReturnsGenerationExhaustedWithoutMutatingCounter()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "counter-exhausted-owner");
        var descriptor = Descriptor("target", owner);
        _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation("actor:counter-exhausted", descriptor, owner);
        await SeedCounterAsync(provider, ObjectCounterKey(request.Key), long.MaxValue.ToString());

        Assert.IsType<ZLinkObjectReserveResult.GenerationExhausted>(
            await repository.ReserveAsync(request)
        );
        Assert.Equal(
            long.MaxValue.ToString(),
            await ReadCounterAsync(provider, ObjectCounterKey(request.Key))
        );
        Assert.IsType<ZLinkStoreReadResult.Missing>(
            await provider.ReadAsync(ZLinkProviderLocationRepository.AuthorityMetaKey(request.Key))
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AggregateNewOwnerIssuesEachParticipantCounterIndependently(bool exhausted)
    {
        var provider = new InspectAuthorityBatchLocationStore(
            new ZLinkInMemoryProviderLocationStore()
        );
        var repository = new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(repository, "counter-block-source");
        var targetOwner = await ClaimAsync(repository, "counter-block-target");
        var source = Descriptor("source", sourceOwner);
        var target = Descriptor("target", targetOwner);
        _ = await repository.UpdateMeshNodeAsync(source, ZLinkLocationWriteIntent.NewClaim);
        _ = await repository.UpdateMeshNodeAsync(target, ZLinkLocationWriteIntent.NewClaim);
        var participants = new List<ZLinkAggregateParticipant>();
        for (var index = 0; index < 2; index++)
        {
            var create = Reservation($"actor:counter-block:{index}", source, sourceOwner);
            var reservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(create)
            );
            var created = Assert
                .IsType<ZLinkObjectCommitResult.Committed>(
                    await repository.CommitAsync(reservation.Reservation, new byte[] { 0xA1 })
                )
                .Snapshot;
            participants.Add(
                new ZLinkAggregateParticipant(
                    create.Key,
                    created.StoreVersion,
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    new byte[] { 0xA2 },
                    new byte[] { 0xA3 }
                )
            );
        }
        await SeedCounterAsync(provider, AuthorityOwnerCounterKey(participants[0].Key), "7");
        var secondNext = exhausted ? long.MaxValue.ToString(CultureInfo.InvariantCulture) : "11";
        await SeedCounterAsync(provider, AuthorityOwnerCounterKey(participants[1].Key), secondNext);

        var writes = 0;
        provider.Inspect = _ =>
        {
            writes++;
            return Task.CompletedTask;
        };
        var result = await repository.PrepareAggregateAsync(
            AggregateRequest(participants, target, targetOwner)
        );
        if (exhausted)
        {
            Assert.IsType<ZLinkAggregatePrepareResult.GenerationExhausted>(result);
            Assert.Equal(0, writes);
            Assert.Equal(
                "7",
                await ReadCounterAsync(provider, AuthorityOwnerCounterKey(participants[0].Key))
            );
            Assert.Equal(
                secondNext,
                await ReadCounterAsync(provider, AuthorityOwnerCounterKey(participants[1].Key))
            );
            return;
        }
        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(result);

        Assert.Equal(7UL, prepared.TargetAuthorityOwnerGenerations[participants[0].Key]);
        Assert.Equal(11UL, prepared.TargetAuthorityOwnerGenerations[participants[1].Key]);
        Assert.Equal(
            "8",
            await ReadCounterAsync(provider, AuthorityOwnerCounterKey(participants[0].Key))
        );
        Assert.Equal(
            "12",
            await ReadCounterAsync(provider, AuthorityOwnerCounterKey(participants[1].Key))
        );
    }

    [Fact]
    public async Task SharedOpaqueProvider_ConcurrentDistinctCreationCompletionsRetryCapacityContention()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "target-owner");
        var descriptor = Descriptor("target", owner);
        _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);

        var reservations = await Task.WhenAll(
            Enumerable
                .Range(0, 64)
                .Select(async index =>
                {
                    var request = Reservation(
                        $"actor:completion-contention:{index}",
                        descriptor,
                        owner
                    );
                    var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                        await repository.ReserveAsync(request)
                    );
                    return (index, request, reserved.Reservation);
                })
        );

        var completions = await Task.WhenAll(
            reservations.Select(async item =>
            {
                var envelope = new byte[] { 0x54, checked((byte)item.index) };
                var operation = new ZLinkCreationOperationId(
                    descriptor.Rid,
                    descriptor.LifecycleGeneration,
                    0,
                    checked((ulong)item.index + 1)
                );
                var completion = new ZLinkObjectCreationCompletion.Created(
                    new byte[] { 0x22 },
                    new ZLinkCreationTerminalPublication(
                        operation,
                        envelope,
                        DateTimeOffset.UtcNow.AddMinutes(5)
                    )
                );
                return (
                    item,
                    operation,
                    Result: await repository.CompleteCreationAsync(item.Reservation, completion)
                );
            })
        );

        foreach (var completion in completions)
        {
            Assert.IsType<ZLinkObjectCreationCompleteResult.Created>(completion.Result);
            Assert.IsType<ZLinkCreationTerminalReadResult.Found>(
                await repository.ReadCreationTerminalAsync(completion.operation)
            );
            Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(completion.item.request.Key)
            );
        }
    }

    [Fact]
    public async Task CreationTerminalUsesCanonicalSingleKeyAndRawValue()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "terminal-key-owner");
        var descriptor = Descriptor("terminal-key-node", owner);
        _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation("actor:terminal-key", descriptor, owner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(request)
        );
        var operation = new ZLinkCreationOperationId(RoutingId.FromHex("00ff10"), 7, 1, 0xabcdef);
        var envelope = Convert.FromHexString(
            "0000001e6372656174696f6e2d6f7065726174696f6e2d7465726d696e616c2d7631"
                + "00000002000000000000000000000000000000000000000000"
        );

        Assert.IsType<ZLinkObjectCreationCompleteResult.Created>(
            await repository.CompleteCreationAsync(
                reserved.Reservation,
                new ZLinkObjectCreationCompletion.Created(
                    new byte[] { 0x22 },
                    new ZLinkCreationTerminalPublication(
                        operation,
                        envelope,
                        DateTimeOffset.UtcNow.AddMinutes(5)
                    )
                )
            )
        );

        const string key =
            "creation-terminal\0" + "00ff10\0" + "7\0" + "00000000000000010000000000abcdef";
        var stored = Assert.IsType<ZLinkStoreReadResult.Found>(
            await provider.ReadAsync(new ZLinkStoreKey(key))
        );
        Assert.Equal(envelope, stored.Value.Bytes.ToArray());
        Assert.Equal([key], await ScanKeysAsync(provider, "creation-terminal\0"));

        var read = Assert.IsType<ZLinkCreationTerminalReadResult.Found>(
            await repository.ReadCreationTerminalAsync(operation)
        );
        Assert.Equal(envelope, read.Record.TerminalEnvelope.ToArray());
    }

    [Fact]
    public async Task CreationTerminalReadsProtobufBytesFromCanonicalKey()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var operation = new ZLinkCreationOperationId(RoutingId.FromHex("00ff10"), 7, 1, 0xabcdef);
        const string nodeKeyHex =
            "6372656174696f6e2d7465726d696e616c003030666631300037003030303030303030"
            + "303030303030303130303030303030303030616263646566";
        var key = Encoding.UTF8.GetString(Convert.FromHexString(nodeKeyHex));
        Assert.Equal(
            "creation-terminal\0" + "00ff10\0" + "7\0" + "00000000000000010000000000abcdef",
            key
        );
        using var golden = System.Text.Json.JsonDocument.Parse(
            File.ReadAllText(
                Common.FrameworkTestEnvironment.GetWirePath(
                    "golden/creation-operation-terminal-v2.json"
                )
            )
        );
        var nodeEnvelope = Convert.FromHexString(
            golden.RootElement.GetProperty("canonical")[0].GetProperty("framesHex")[0].GetString()!
        );

        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await provider.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Missing(new ZLinkStoreKey(key))],
                    [
                        new ZLinkStoreMutation.Put(
                            new ZLinkStoreKey(key),
                            nodeEnvelope,
                            TimeSpan.FromMinutes(5)
                        ),
                    ]
                )
            )
        );

        var read = Assert.IsType<ZLinkCreationTerminalReadResult.Found>(
            await repository.ReadCreationTerminalAsync(operation)
        );
        Assert.Equal(nodeEnvelope, read.Record.TerminalEnvelope.ToArray());

        Assert.True(
            ZLinkActorCreationTerminalCodec.TryDecode(read.Record.TerminalEnvelope, out var decoded)
        );
        Assert.Equal(
            ActorCreateResult.Created,
            ZLinkActorCreationTerminalCodec.ProjectCompletion(decoded.Creation)?.Result
        );
        Assert.Equal(
            "actor-a",
            ZLinkActorCreationTerminalCodec.ProjectCompletion(decoded.Creation)?.ActorId
        );
        Assert.Equal(
            1UL,
            ZLinkActorCreationTerminalCodec.ProjectCompletion(decoded.Creation)?.ObjectGeneration
        );

        var dotnetEnvelope = ZLinkActorCreationTerminalCodec.Encode(
            new ActorCreateOperationTerminal(
                RequestResult.Ok,
                Pb.FrameworkErrorCode.Unspecified,
                new ActorCreateCompletion(
                    ActorCreateResult.Created,
                    new ActorRef("actor-a", 1, "mesh", RoutingId.From("node"))
                )
            )
        );
        Assert.Equal(nodeEnvelope, dotnetEnvelope);

        var boundaryFailure = Convert.FromHexString("0866");
        Assert.True(
            ZLinkActorCreationTerminalCodec.TryDecode(boundaryFailure, out var decodedBoundary)
        );
        Assert.Equal(
            RequestResult.TimedOut,
            ZLinkActorCreationTerminalCodec.Result(decodedBoundary)
        );
        Assert.Equal(
            Pb.FrameworkErrorCode.Unspecified,
            ZLinkActorCreationTerminalCodec.FailureCode(decodedBoundary)
        );
        Assert.Null(decodedBoundary.Creation);
        Assert.Null(decodedBoundary.PayloadDescriptor);
        Assert.False(decodedBoundary.HasPayload);
        Assert.Equal(
            boundaryFailure,
            ZLinkActorCreationTerminalCodec.Encode(
                new ActorCreateOperationTerminal(
                    RequestResult.TimedOut,
                    Pb.FrameworkErrorCode.Unspecified
                )
            )
        );

        Assert.False(
            ZLinkActorCreationTerminalCodec.TryDecode(
                Convert.FromHexString("010000000affffffff000000020000"),
                out _
            )
        );
        Assert.False(
            ZLinkActorCreationTerminalCodec.TryDecode(Convert.FromHexString("086a1005"), out _)
        );
    }

    [Fact]
    public async Task SharedOpaqueProvider_ConcurrentActorDeletesReleaseSharedCapacity()
    {
        var provider = new ConcurrencyTrackingLocationStore(
            new ZLinkInMemoryProviderLocationStore()
        );
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "delete-owner");
        var descriptor = Descriptor("delete-node", owner);
        _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        var actors = new List<(ZLinkAuthorityKey Key, ZLinkAuthoritySnapshot Snapshot)>();
        for (var index = 0; index < 2; index++)
        {
            var request = Reservation($"actor:delete-contention:{index}", descriptor, owner);
            var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(request)
            );
            var created = Assert.IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reserved.Reservation, new byte[] { 0x23 })
            );
            actors.Add((request.Key, created.Snapshot));
        }

        var results = await Task.WhenAll(
            actors.Select(actor =>
                repository
                    .CompareExchangeAuthorityAsync(
                        actor.Key,
                        actor.Snapshot.StoreVersion,
                        new ZLinkAuthorityMutation.Delete()
                    )
                    .AsTask()
            )
        );

        Assert.All(
            results,
            result => Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(result)
        );
        foreach (var actor in actors)
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                await repository.ReadAuthorityAsync(actor.Key)
            );
    }

    [Fact]
    public async Task SharedOpaqueProvider_ConcurrentDistinctCommitsRetryCapacityContention()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "target-owner");
        var descriptor = Descriptor("target", owner);
        _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);

        var reservations = await Task.WhenAll(
            Enumerable
                .Range(0, 64)
                .Select(async index =>
                {
                    var request = Reservation(
                        $"actor:commit-contention:{index}",
                        descriptor,
                        owner
                    );
                    var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                        await repository.ReserveAsync(request)
                    );
                    return (request, reserved.Reservation);
                })
        );

        var commits = await Task.WhenAll(
            reservations.Select(item =>
                repository.CommitAsync(item.Reservation, new byte[] { 0x23 }).AsTask()
            )
        );

        Assert.All(
            commits,
            static result => Assert.IsType<ZLinkObjectCommitResult.Committed>(result)
        );
        foreach (var item in reservations)
            Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(item.request.Key)
            );
    }

    [Theory]
    [InlineData(1, 0)]
    [InlineData(65, 0)]
    [InlineData(1, 5100)]
    public async Task SharedOpaqueProvider_AggregateCommitRetriesCapacityContention(
        int conflicts,
        int providerLatencyMilliseconds
    )
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new AggregateCommitConflictLocationStore(inner);
        var repository = new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(repository, "source-owner");
        var targetOwner = await ClaimAsync(repository, "target-owner");
        var sourceDescriptor = Descriptor("source", sourceOwner);
        var targetDescriptor = Descriptor("target", targetOwner);
        _ = await repository.UpdateMeshNodeAsync(
            sourceDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        _ = await repository.UpdateMeshNodeAsync(
            targetDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        var participants = new List<ZLinkAggregateParticipant>();
        for (var index = 0; index < 2; index++)
        {
            var actorId = $"actor:aggregate-contention:{index}";
            var createRequest = Reservation(actorId, sourceDescriptor, sourceOwner);
            var sourcePayload = ActorPayload(
                actorId,
                sourceDescriptor,
                sourceOwner,
                ZLinkActorAuthorityState.Ready
            );
            var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(createRequest)
            );
            var created = Assert
                .IsType<ZLinkObjectCommitResult.Committed>(
                    await repository.CommitAsync(reserved.Reservation, sourcePayload)
                )
                .Snapshot;
            participants.Add(
                new ZLinkAggregateParticipant(
                    createRequest.Key,
                    created.StoreVersion,
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    sourcePayload,
                    new byte[] { 0x6B }
                )
            );
        }
        var request = AggregateRequest(participants, targetDescriptor, targetOwner);
        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(request)
        );

        provider.RemainingCommitConflicts = conflicts;
        provider.CommitConflictLatency = TimeSpan.FromMilliseconds(providerLatencyMilliseconds);

        Assert.Equal(
            ZLinkAggregateCommitResult.Committed,
            await repository.CommitAggregateAsync(prepared.Fence)
        );
        Assert.Equal(conflicts + 1, provider.AggregateCommitAttempts);
        foreach (var participant in participants)
        {
            var authority = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(participant.Key)
                )
                .Snapshot;
            Assert.Equal(targetOwner.OwnerId, authority.OwnerId);
            AssertCommittedActorPayload(participant, authority, targetDescriptor, targetOwner);
        }
    }

    [Fact]
    public async Task SharedOpaqueProvider_PreparesMaximumAggregateWithinKeyBound()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(repository, "source-owner");
        var targetOwner = await ClaimAsync(repository, "target-owner");
        var sourceDescriptor = Descriptor("source", sourceOwner);
        var targetDescriptor = Descriptor("target", targetOwner);
        _ = await repository.UpdateMeshNodeAsync(
            sourceDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        _ = await repository.UpdateMeshNodeAsync(
            targetDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        var participants = new List<ZLinkAggregateParticipant>(1024);
        for (var index = 0; index < 1024; index++)
        {
            var actorId = $"actor:aggregate-bound:{index}";
            var createRequest = Reservation(actorId, sourceDescriptor, sourceOwner);
            var sourcePayload = ActorPayload(
                actorId,
                sourceDescriptor,
                sourceOwner,
                ZLinkActorAuthorityState.Ready
            );
            var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(createRequest)
            );
            var created = Assert
                .IsType<ZLinkObjectCommitResult.Committed>(
                    await repository.CommitAsync(reserved.Reservation, sourcePayload)
                )
                .Snapshot;
            participants.Add(
                new ZLinkAggregateParticipant(
                    createRequest.Key,
                    created.StoreVersion,
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    SizedLegacyActorPayload(sourcePayload, sourceOwner, 4096),
                    new byte[] { 0x73 }
                )
            );
        }
        var request = new ZLinkAggregatePrepareRequest(
            Guid.NewGuid(),
            1,
            participants,
            Enumerable.Repeat((byte)0x74, 32).ToArray(),
            new ZLinkMeshNodeDescriptorKey("play", targetDescriptor.Rid),
            targetDescriptor.LifecycleGeneration,
            new ZLinkCapacityVector(1024, 0, null),
            targetOwner
        );

        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(request)
        );

        Assert.Equal(1024, prepared.TargetAuthorityOwnerGenerations.Count);
        Assert.All(
            prepared.TargetAuthorityOwnerGenerations.Values,
            generation => Assert.Equal(2UL, generation)
        );
        await AssertStagedAggregatePayloadsAsync(
            provider,
            AggregatePrefix(prepared.Fence),
            participants,
            4096
        );
        Assert.Equal(
            ZLinkAggregateCommitResult.Committed,
            await repository.CommitAggregateAsync(prepared.Fence)
        );
        Assert.DoesNotContain(
            await ScanKeysAsync(provider, AggregatePrefix(prepared.Fence)),
            static key => key.Contains(":participant:", StringComparison.Ordinal)
        );
        foreach (var participant in new[] { participants[0], participants[^1] })
        {
            var authority = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(participant.Key)
                )
                .Snapshot;
            AssertCommittedActorPayload(participant, authority, targetDescriptor, targetOwner);
            Assert.Equal(targetOwner.OwnerId, authority.OwnerId);
            Assert.Equal(targetOwner.LeaseGeneration, authority.OwnerLeaseGeneration);
            Assert.Equal(
                prepared.TargetAuthorityOwnerGenerations[participant.Key],
                authority.AuthorityOwnerGeneration
            );
        }
    }

    [Fact]
    public async Task SharedOpaqueProvider_MaximumParticipantPayloadsDoNotExpandAggregateRecord()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(repository, "source-owner");
        var sourceDescriptor = Descriptor("source", sourceOwner);
        _ = await repository.UpdateMeshNodeAsync(
            sourceDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        var participants = new List<ZLinkAggregateParticipant>();
        for (var index = 0; index < 4; index++)
        {
            var actorId = $"actor:payload-bound:{index}";
            var create = Reservation(actorId, sourceDescriptor, sourceOwner);
            var sourcePayload = ActorPayload(
                actorId,
                sourceDescriptor,
                sourceOwner,
                ZLinkActorAuthorityState.Ready
            );
            var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(create)
            );
            var created = Assert
                .IsType<ZLinkObjectCommitResult.Committed>(
                    await repository.CommitAsync(reserved.Reservation, sourcePayload)
                )
                .Snapshot;
            var payload = new byte[1024 * 1024];
            payload[0] = (byte)(0x80 + index);
            payload[^1] = (byte)(0x90 + index);
            participants.Add(
                new ZLinkAggregateParticipant(
                    create.Key,
                    created.StoreVersion,
                    ZLinkAuthorityGenerationTransition.Preserve,
                    payload,
                    SHA256.HashData(payload)
                )
            );
        }

        var request = AggregateRequest(participants, sourceDescriptor, sourceOwner) with
        {
            Capacity = new ZLinkCapacityVector(0, 0, null),
        };
        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(request)
        );
        var prefix = AggregatePrefix(prepared.Fence);
        var root = Assert.IsType<ZLinkStoreReadResult.Found>(
            await provider.ReadAsync(new ZLinkStoreKey(prefix))
        );
        Assert.InRange(root.Value.Bytes.Length, 1, 1024 * 1024 - 1);
        await AssertStagedAggregatePayloadsAsync(provider, prefix, participants, 1024 * 1024);

        var inventoryPrefix = InventoryPrefix(prefix);
        var inventoryKeys = await ScanKeysAsync(provider, inventoryPrefix);
        Assert.Contains(inventoryPrefix + "root", inventoryKeys);
        Assert.Contains(
            inventoryKeys,
            key => key.StartsWith(inventoryPrefix + "page:", StringComparison.Ordinal)
        );
        await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(() =>
            repository.CommitAggregateAsync(prepared.Fence).AsTask()
        );
        Assert.Equal(
            ZLinkAggregateAbortResult.Aborted,
            await repository.AbortAggregateAsync(prepared.Fence)
        );
        var terminal = Assert.IsType<ZLinkStoreReadResult.Found>(
            await provider.ReadAsync(new ZLinkStoreKey(prefix))
        );
        using var body = JsonDocument.Parse(terminal.Value.Bytes);
        Assert.Equal("aborted", body.RootElement.GetProperty("state").GetString());
        Assert.Empty(await ScanKeysAsync(provider, inventoryPrefix));
    }

    [Fact]
    public async Task SharedOpaqueProvider_PartialNormalizationRetriesEveryParticipant()
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new ApplyThenThrowLocationStore(inner);
        var repository = new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(repository, "source-owner");
        var targetOwner = await ClaimAsync(repository, "target-owner");
        var sourceDescriptor = Descriptor("source", sourceOwner);
        var targetDescriptor = Descriptor("target", targetOwner);
        _ = await repository.UpdateMeshNodeAsync(
            sourceDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        _ = await repository.UpdateMeshNodeAsync(
            targetDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        var participants = new List<ZLinkAggregateParticipant>();
        for (var index = 0; index < 16; index++)
        {
            var actorId = $"actor:partial-normalize:{index}";
            var create = Reservation(actorId, sourceDescriptor, sourceOwner);
            var sourcePayload = ActorPayload(
                actorId,
                sourceDescriptor,
                sourceOwner,
                ZLinkActorAuthorityState.Ready
            );
            var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(create)
            );
            var created = Assert
                .IsType<ZLinkObjectCommitResult.Committed>(
                    await repository.CommitAsync(reserved.Reservation, sourcePayload)
                )
                .Snapshot;
            participants.Add(
                new ZLinkAggregateParticipant(
                    create.Key,
                    created.StoreVersion,
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    sourcePayload,
                    new byte[] { 0xb0, (byte)index }
                )
            );
        }
        var request = AggregateRequest(participants, targetDescriptor, targetOwner);
        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(request)
        );

        provider.ThrowAfterNextWrite = true;
        // Keep the root and inventory page, then fail the remaining staging
        // sequence. The retry must fill any rows that were not written.
        provider.SkipWritesBeforeThrow = 2;
        provider.BlockWritesAfterThrownResponse = true;
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.CommitAggregateAsync(prepared.Fence)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.IsType<IOException>(failure.InnerException);

        foreach (var participant in participants)
        {
            var visible = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(participant.Key)
                )
                .Snapshot;
            AssertCommittedActorPayload(participant, visible, targetDescriptor, targetOwner);
            Assert.Equal(targetOwner.OwnerId, visible.OwnerId);
        }
        Assert.Contains(
            await ScanKeysAsync(inner, AggregatePrefix(prepared.Fence)),
            static key => key.EndsWith(":authorityPayload", StringComparison.Ordinal)
        );

        provider.BlockWrites = false;
        Assert.Equal(
            ZLinkAggregateCommitResult.AlreadyCommitted,
            await repository.CommitAggregateAsync(prepared.Fence)
        );
        foreach (var participant in participants)
        {
            var normalized = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(participant.Key)
                )
                .Snapshot;
            AssertCommittedActorPayload(participant, normalized, targetDescriptor, targetOwner);
            Assert.Equal(targetOwner.OwnerId, normalized.OwnerId);
        }
        Assert.DoesNotContain(
            await ScanKeysAsync(inner, AggregatePrefix(prepared.Fence)),
            static key => key.Contains(":participant:", StringComparison.Ordinal)
        );
    }

    [Fact]
    public async Task SharedOpaqueProvider_AggregatePreparationUsesBoundedConcurrency()
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new ConcurrencyTrackingLocationStore(inner);
        var repository = new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(repository, "source-owner");
        var targetOwner = await ClaimAsync(repository, "target-owner");
        var sourceDescriptor = Descriptor("source", sourceOwner);
        var targetDescriptor = Descriptor("target", targetOwner);
        _ = await repository.UpdateMeshNodeAsync(
            sourceDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        _ = await repository.UpdateMeshNodeAsync(
            targetDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        var participants = new List<ZLinkAggregateParticipant>();
        for (var index = 0; index < 64; index++)
        {
            var create = Reservation($"actor:parallel:{index}", sourceDescriptor, sourceOwner);
            var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(create)
            );
            var created = Assert
                .IsType<ZLinkObjectCommitResult.Committed>(
                    await repository.CommitAsync(reserved.Reservation, new byte[] { (byte)index })
                )
                .Snapshot;
            participants.Add(
                new ZLinkAggregateParticipant(
                    create.Key,
                    created.StoreVersion,
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    new byte[] { 0xc0, (byte)index },
                    new byte[] { 0xd0, (byte)index }
                )
            );
        }

        provider.Reset();
        _ = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(
                AggregateRequest(participants, targetDescriptor, targetOwner)
            )
        );

        Assert.InRange(provider.MaximumConcurrentReads, 2, 64);
        Assert.InRange(provider.MaximumConcurrentWrites, 2, 64);
    }

    [Fact]
    public async Task SharedOpaqueProvider_StagingFailureIsOwnedAndRetryable()
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new ApplyThenThrowLocationStore(inner);
        var repository = new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(repository, "source-owner");
        var targetOwner = await ClaimAsync(repository, "target-owner");
        var sourceDescriptor = Descriptor("source", sourceOwner);
        var targetDescriptor = Descriptor("target", targetOwner);
        _ = await repository.UpdateMeshNodeAsync(
            sourceDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        _ = await repository.UpdateMeshNodeAsync(
            targetDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        var participants = new List<ZLinkAggregateParticipant>();
        for (var index = 0; index < 2; index++)
        {
            var actorId = $"actor:staging-retry:{index}";
            var create = Reservation(actorId, sourceDescriptor, sourceOwner);
            var sourcePayload = ActorPayload(
                actorId,
                sourceDescriptor,
                sourceOwner,
                ZLinkActorAuthorityState.Ready
            );
            var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(create)
            );
            var created = Assert
                .IsType<ZLinkObjectCommitResult.Committed>(
                    await repository.CommitAsync(reserved.Reservation, sourcePayload)
                )
                .Snapshot;
            participants.Add(
                new ZLinkAggregateParticipant(
                    create.Key,
                    created.StoreVersion,
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    sourcePayload,
                    new byte[] { 0xf0, (byte)index }
                )
            );
        }
        var request = AggregateRequest(participants, targetDescriptor, targetOwner);
        var fence = new ZLinkAggregateFence(request.AggregateId, request.AggregateGeneration);

        provider.ThrowAfterNextWrite = true;
        // All five child records succeed before the inventory root reply is lost.
        provider.SkipWritesBeforeThrow = 5;
        provider.BlockWritesAfterThrownResponse = true;
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.PrepareAggregateAsync(request)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.IsType<IOException>(failure.InnerException);
        Assert.Equal(
            ZLinkAggregateCommitResult.Stale,
            await repository.CommitAggregateAsync(fence)
        );
        Assert.Contains(
            await ScanKeysAsync(inner, AggregatePrefix(fence)),
            static key => key.Contains(":page:", StringComparison.Ordinal)
        );

        provider.BlockWrites = false;
        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(request)
        );
        Assert.Equal(
            ZLinkAggregateCommitResult.Committed,
            await repository.CommitAggregateAsync(prepared.Fence)
        );
        Assert.DoesNotContain(
            await ScanKeysAsync(inner, AggregatePrefix(fence)),
            static key => key.Contains(":participant:", StringComparison.Ordinal)
        );
    }

    [Fact]
    public async Task SharedOpaqueProvider_CancellationAfterFenceInstallAbortsAndReleasesAllFences()
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new CancelAfterFirstAggregateFenceStore(inner);
        var repository = new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(repository, "cancel-source");
        var targetOwner = await ClaimAsync(repository, "cancel-target");
        var sourceDescriptor = Descriptor("cancel-source", sourceOwner);
        var targetDescriptor = Descriptor("cancel-target", targetOwner);
        _ = await repository.UpdateMeshNodeAsync(
            sourceDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        _ = await repository.UpdateMeshNodeAsync(
            targetDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        var participants = new List<ZLinkAggregateParticipant>();
        for (var index = 0; index < 2; index++)
        {
            var create = Reservation($"actor:fence-cancel:{index}", sourceDescriptor, sourceOwner);
            var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(create)
            );
            var created = Assert
                .IsType<ZLinkObjectCommitResult.Committed>(
                    await repository.CommitAsync(reserved.Reservation, new byte[] { (byte)index })
                )
                .Snapshot;
            participants.Add(
                new ZLinkAggregateParticipant(
                    create.Key,
                    created.StoreVersion,
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    new byte[] { 0x71, (byte)index },
                    new byte[] { 0x72, (byte)index }
                )
            );
        }
        var request = AggregateRequest(participants, targetDescriptor, targetOwner);
        using var callerCancellation = new CancellationTokenSource();
        provider.FailAggregateId = request.AggregateId;
        provider.CallerCancellation = callerCancellation;

        Assert.IsType<ZLinkAggregatePrepareResult.Conflict>(
            await repository.PrepareAggregateAsync(request, callerCancellation.Token)
        );

        var refreshed = new List<ZLinkAggregateParticipant>();
        foreach (var participant in participants)
        {
            var authority = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(participant.Key)
                )
                .Snapshot;
            refreshed.Add(participant with { ExpectedStoreVersion = authority.StoreVersion });
        }
        var retry = request with { AggregateId = Guid.NewGuid(), Participants = refreshed };
        Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(retry)
        );
    }

    [Fact]
    public async Task SharedOpaqueProvider_CancellationAfterAggregateClaimCleansUnfencedChildren()
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new CancelAfterAggregateClaimStore(inner);
        var repository = new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(repository, "claim-cancel-source");
        var targetOwner = await ClaimAsync(repository, "claim-cancel-target");
        var sourceDescriptor = Descriptor("claim-cancel-source", sourceOwner);
        var targetDescriptor = Descriptor("claim-cancel-target", targetOwner);
        _ = await repository.UpdateMeshNodeAsync(
            sourceDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        _ = await repository.UpdateMeshNodeAsync(
            targetDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        var create = Reservation("actor:claim-cancel", sourceDescriptor, sourceOwner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(create)
        );
        var created = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reserved.Reservation, new byte[] { 0x61 })
            )
            .Snapshot;
        var participant = new ZLinkAggregateParticipant(
            create.Key,
            created.StoreVersion,
            ZLinkAuthorityGenerationTransition.NewOwner,
            new byte[] { 0x62 },
            new byte[] { 0x63 }
        );
        var request = AggregateRequest([participant], targetDescriptor, targetOwner);
        var fence = new ZLinkAggregateFence(request.AggregateId, request.AggregateGeneration);
        using var callerCancellation = new CancellationTokenSource();
        provider.FailAggregateId = request.AggregateId;
        provider.CallerCancellation = callerCancellation;

        Assert.IsType<ZLinkAggregatePrepareResult.Conflict>(
            await repository.PrepareAggregateAsync(request, callerCancellation.Token)
        );
        Assert.Equal(
            ZLinkAggregateCommitResult.Stale,
            await repository.CommitAggregateAsync(fence)
        );
        Assert.DoesNotContain(
            await ScanKeysAsync(inner, AggregatePrefix(fence)),
            static key =>
                key.Contains(":participant:", StringComparison.Ordinal)
                || key.Contains(":page:", StringComparison.Ordinal)
        );

        var authority = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(participant.Key)
            )
            .Snapshot;
        var retry = request with
        {
            AggregateId = Guid.NewGuid(),
            Participants = [participant with { ExpectedStoreVersion = authority.StoreVersion }],
        };
        Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(retry)
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SharedOpaqueProvider_PreserveAggregateCompletesWhileOwnerDrains(
        bool drainBeforePrepare
    )
    {
        var repository = new ZLinkProviderLocationRepository(
            new ZLinkInMemoryProviderLocationStore()
        );
        var owner = await ClaimAsync(repository, "normalizing-owner");
        var descriptor = Descriptor("normalizing-target", owner);
        _ = await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);
        const string actorId = "actor:normalizing";
        var creation = Reservation(actorId, descriptor, owner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(creation)
        );
        var initial = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reserved.Reservation, new byte[] { 0x31 })
            )
            .Snapshot;
        var draining = descriptor with
        {
            DescriptorRevision = descriptor.DescriptorRevision + 1,
            State = ZLinkFrameworkRuntimeState.Draining,
        };
        var payload = ActorPayload(actorId, descriptor, owner, ZLinkActorAuthorityState.Ready);
        var request = AggregateRequest(
            [
                new ZLinkAggregateParticipant(
                    creation.Key,
                    initial.StoreVersion,
                    ZLinkAuthorityGenerationTransition.Preserve,
                    payload,
                    ReadOnlyMemory<byte>.Empty
                ),
            ],
            descriptor,
            owner
        ) with
        {
            Capacity = new ZLinkCapacityVector(0, 0, null),
        };
        if (drainBeforePrepare)
            _ = await repository.UpdateMeshNodeAsync(draining, ZLinkLocationWriteIntent.Renew);
        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(request)
        );
        if (!drainBeforePrepare)
            _ = await repository.UpdateMeshNodeAsync(draining, ZLinkLocationWriteIntent.Renew);

        Assert.Equal(
            ZLinkAggregateCommitResult.Committed,
            await repository.CommitAggregateAsync(prepared.Fence)
        );
        var normalized = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(creation.Key)
            )
            .Snapshot;
        Assert.Equal(payload, normalized.Payload.ToArray());
        Assert.Equal(initial.ObjectGeneration, normalized.ObjectGeneration);
        Assert.Equal(initial.AuthorityOwnerGeneration, normalized.AuthorityOwnerGeneration);
        Assert.Equal(initial.OwnerId, normalized.OwnerId);
        Assert.Equal(initial.Allocation, normalized.Allocation);
        Assert.IsType<ZLinkAggregatePrepareResult.Conflict>(
            await repository.PrepareAggregateAsync(
                request with
                {
                    AggregateId = Guid.NewGuid(),
                    Participants =
                    [
                        request.Participants[0] with
                        {
                            ExpectedStoreVersion = normalized.StoreVersion,
                            OwnerTransition = ZLinkAuthorityGenerationTransition.NewOwner,
                        },
                    ],
                }
            )
        );
    }

    [Fact]
    public async Task SharedOpaqueProvider_StaleParticipantDoesNotClaimStagingOrCapacity()
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(repository, "source-owner");
        var targetOwner = await ClaimAsync(repository, "target-owner");
        var sourceDescriptor = Descriptor("source", sourceOwner);
        var targetDescriptor = Descriptor("target", targetOwner);
        _ = await repository.UpdateMeshNodeAsync(
            sourceDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        _ = await repository.UpdateMeshNodeAsync(
            targetDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        var create = Reservation("actor:stale-aggregate", sourceDescriptor, sourceOwner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(create)
        );
        var created = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reserved.Reservation, new byte[] { 0x94 })
            )
            .Snapshot;
        var request = AggregateRequest(
            [
                new ZLinkAggregateParticipant(
                    create.Key,
                    created.StoreVersion,
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    new byte[] { 0x95 },
                    new byte[] { 0x96 }
                ),
            ],
            targetDescriptor,
            targetOwner
        );
        _ = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await repository.CompareExchangeAuthorityAsync(
                create.Key,
                created.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    new byte[] { 0x97 },
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                )
            )
        );

        Assert.IsType<ZLinkAggregatePrepareResult.Conflict>(
            await repository.PrepareAggregateAsync(request)
        );
        Assert.Empty(
            await ScanKeysAsync(
                provider,
                AggregatePrefix(
                    new ZLinkAggregateFence(request.AggregateId, request.AggregateGeneration)
                )
            )
        );
    }

    [Fact]
    public async Task SharedOpaqueProvider_TenThousandParticipantsUsePagedRowsAndSmallRoot()
    {
        const int participantCount = 10_000;
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(repository, "source-owner", TimeSpan.FromMinutes(15));
        var targetOwner = await ClaimAsync(repository, "target-owner", TimeSpan.FromMinutes(15));
        var sourceDescriptor = Descriptor("source", sourceOwner, participantCount * 2);
        var targetDescriptor = Descriptor("target", targetOwner, participantCount * 2);
        _ = await repository.UpdateMeshNodeAsync(
            sourceDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        _ = await repository.UpdateMeshNodeAsync(
            targetDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        var participants = await SeedAuthoritiesAsync(
            provider,
            repository,
            sourceDescriptor,
            sourceOwner,
            participantCount
        );
        var request = AggregateRequest(participants, targetDescriptor, targetOwner);
        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(request)
        );
        var root = Assert.IsType<ZLinkStoreReadResult.Found>(
            await provider.ReadAsync(new ZLinkStoreKey(AggregatePrefix(prepared.Fence)))
        );

        Assert.True(root.Value.Bytes.Length < 1024 * 1024);
        var preparedKeys = await ScanKeysAsync(provider, AggregatePrefix(prepared.Fence));
        var inventoryLeafKeys = preparedKeys
            .Where(static key => key.Contains(":page:0:", StringComparison.Ordinal))
            .ToArray();
        Assert.Equal(10, inventoryLeafKeys.Length);
        var inventoryPageBytes = new Dictionary<string, byte[]>(StringComparer.Ordinal);
        foreach (var inventoryLeafKey in inventoryLeafKeys)
        {
            var page = Assert.IsType<ZLinkStoreReadResult.Found>(
                await provider.ReadAsync(new ZLinkStoreKey(inventoryLeafKey))
            );
            Assert.InRange(page.Value.Bytes.Length, 1, 1024 * 1024);
            using var body = JsonDocument.Parse(page.Value.Bytes);
            Assert.Equal(0, body.RootElement.GetProperty("level").GetInt32());
            Assert.Empty(body.RootElement.GetProperty("children").EnumerateArray());
            Assert.InRange(body.RootElement.GetProperty("entryCount").GetInt32(), 1, 1024);
            Assert.Equal(
                body.RootElement.GetProperty("entryCount").GetInt32(),
                body.RootElement.GetProperty("entries").GetArrayLength()
            );
            inventoryPageBytes[inventoryLeafKey] = page.Value.Bytes.ToArray();
        }
        Assert.Equal(participantCount, prepared.TargetAuthorityOwnerGenerations.Count);
        Assert.IsType<ZLinkAggregatePrepareResult.AlreadyPrepared>(
            await repository.PrepareAggregateAsync(request)
        );
        foreach (var pair in inventoryPageBytes)
        {
            var repeated = Assert.IsType<ZLinkStoreReadResult.Found>(
                await provider.ReadAsync(new ZLinkStoreKey(pair.Key))
            );
            Assert.True(pair.Value.AsSpan().SequenceEqual(repeated.Value.Bytes.Span));
        }
        Assert.Equal(
            ZLinkAggregateCommitResult.Committed,
            await repository.CommitAggregateAsync(prepared.Fence)
        );
        foreach (
            var participant in new[]
            {
                participants[0],
                participants[participantCount / 2],
                participants[^1],
            }
        )
        {
            var authority = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(participant.Key)
                )
                .Snapshot;
            Assert.Equal(targetOwner.OwnerId, authority.OwnerId);
            AssertCommittedActorPayload(participant, authority, targetDescriptor, targetOwner);
        }
        Assert.DoesNotContain(
            await ScanKeysAsync(provider, AggregatePrefix(prepared.Fence)),
            static key => key.Contains(":participant:", StringComparison.Ordinal)
        );
        Assert.DoesNotContain(
            await ScanKeysAsync(provider, AggregatePrefix(prepared.Fence)),
            static key => key.Contains(":page:", StringComparison.Ordinal)
        );
    }

    [Fact]
    public async Task SharedOpaqueProvider_CommittedReadOverlappingNormalizationKeepsTargetAuthority()
    {
        var fixture = await PrepareInventoryFixtureAsync(1);
        var interruptedProvider = new ApplyThenThrowLocationStore(fixture.Provider)
        {
            ThrowAfterNextWrite = true,
            BlockWritesAfterThrownResponse = true,
        };
        var interruptedRepository = new ZLinkProviderLocationRepository(interruptedProvider);
        await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await interruptedRepository.CommitAggregateAsync(fixture.Prepared.Fence)
        );
        var provider = new InspectAuthorityBatchLocationStore(fixture.Provider);
        var rootKey = new ZLinkStoreKey(AggregatePrefix(fixture.Prepared.Fence));
        provider.BeforeRead = async (key, _) =>
        {
            if (key != rootKey)
                return;
            provider.BeforeRead = null;
            Assert.Equal(
                ZLinkAggregateCommitResult.AlreadyCommitted,
                await fixture.Repository.CommitAggregateAsync(fixture.Prepared.Fence)
            );
        };
        var reader = new ZLinkProviderLocationRepository(provider);
        var participant = fixture.Request.Participants.Single();
        var authority = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(
                await reader.ReadAuthorityAsync(participant.Key)
            )
            .Snapshot;

        Assert.Equal(fixture.Request.TargetOwner.OwnerId, authority.OwnerId);
        Assert.Equal(
            fixture.Prepared.TargetAuthorityOwnerGenerations[participant.Key],
            authority.AuthorityOwnerGeneration
        );
        Assert.Null(provider.BeforeRead);
    }

    [Fact]
    public async Task SharedOpaqueProvider_CommittedProjectionReadsOnlyInventoryPath()
    {
        const int participantCount = 10_000;
        const int projectedCount = 100;
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new ApplyThenThrowLocationStore(inner);
        var repository = new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(
            repository,
            "projection-source",
            TimeSpan.FromMinutes(15)
        );
        var targetOwner = await ClaimAsync(
            repository,
            "projection-target",
            TimeSpan.FromMinutes(15)
        );
        var sourceDescriptor = Descriptor("projection-source", sourceOwner, participantCount * 2);
        var targetDescriptor = Descriptor("projection-target", targetOwner, participantCount * 2);
        _ = await repository.UpdateMeshNodeAsync(
            sourceDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        _ = await repository.UpdateMeshNodeAsync(
            targetDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        var participants = await SeedAuthoritiesAsync(
            inner,
            repository,
            sourceDescriptor,
            sourceOwner,
            participantCount
        );
        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(
                AggregateRequest(participants, targetDescriptor, targetOwner)
            )
        );

        provider.ThrowAfterNextWrite = true;
        provider.BlockWritesAfterThrownResponse = true;
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.CommitAggregateAsync(prepared.Fence)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.IsType<IOException>(failure.InnerException);
        provider.ResetInventoryReadCount();
        for (var index = 0; index < projectedCount; index++)
        {
            var authority = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(participants[index].Key)
                )
                .Snapshot;
            Assert.Equal(targetOwner.OwnerId, authority.OwnerId);
        }

        Assert.InRange(provider.InventoryReadCount, projectedCount, projectedCount * 3);
        provider.BlockWrites = false;
        Assert.Equal(
            ZLinkAggregateCommitResult.AlreadyCommitted,
            await repository.CommitAggregateAsync(prepared.Fence)
        );
    }

    [Fact]
    public async Task SharedOpaqueProvider_MissingOrCorruptInventoryPageIsDataLost()
    {
        foreach (var mutation in new[] { "missing", "corrupt" })
        {
            var fixture = await PrepareInventoryFixtureAsync(2);
            var inventoryKey = (
                await ScanKeysAsync(fixture.Provider, AggregatePrefix(fixture.Prepared.Fence))
            ).Single(static key => key.Contains(":page:0:", StringComparison.Ordinal));
            var key = new ZLinkStoreKey(inventoryKey);
            var page = Assert.IsType<ZLinkStoreReadResult.Found>(
                await fixture.Provider.ReadAsync(key)
            );
            ZLinkStoreMutation pageMutation;
            if (mutation == "missing")
                pageMutation = new ZLinkStoreMutation.Delete(key);
            else
            {
                var corrupted = page.Value.Bytes.ToArray();
                corrupted[^1] ^= 0x5A;
                pageMutation = new ZLinkStoreMutation.Put(key, corrupted, null);
            }
            Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await fixture.Provider.WriteAsync(
                    new ZLinkStoreWriteRequest(
                        [new ZLinkStoreCondition.Version(key, page.Value.Version)],
                        [pageMutation]
                    )
                )
            );

            await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
                await fixture.Repository.CommitAggregateAsync(fixture.Prepared.Fence)
            );
        }
    }

    [Fact]
    public async Task SharedOpaqueProvider_AggregateCleanupContinuesPastAnUnreadableAuthority()
    {
        var fixture = await PrepareInventoryFixtureAsync(2);
        var fence = fixture.Prepared.Fence;
        var rootKey = new ZLinkStoreKey(InventoryPrefix(AggregatePrefix(fence)) + "root");
        var root = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(rootKey)
        );
        Assert.Equal(
            ZLinkAggregateCommitResult.Committed,
            await fixture.Repository.CommitAggregateAsync(fence)
        );

        // Model a cleanup interrupted after deleting the inventory children and before deleting its root.
        var corruptKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(
            "unrelated-corrupt-authority"
        );
        var corruptMeta = ZLinkProviderLocationRepository.AuthorityMetaKey(corruptKey);
        var corruptBytes = "{"u8.ToArray();
        var malformedKey = new ZLinkStoreKey("authority\0actor");
        var written = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await fixture.Provider.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [],
                    [
                        new ZLinkStoreMutation.Put(rootKey, root.Value.Bytes, null),
                        new ZLinkStoreMutation.Put(corruptMeta, corruptBytes, null),
                        new ZLinkStoreMutation.Put(malformedKey, corruptBytes, null),
                    ]
                )
            )
        );

        Assert.Equal(
            ZLinkAggregateCommitResult.AlreadyCommitted,
            await fixture.Repository.CommitAggregateAsync(fence)
        );
        Assert.IsType<ZLinkStoreReadResult.Missing>(await fixture.Provider.ReadAsync(rootKey));
        var retained = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(corruptMeta)
        );
        Assert.Equal(written.PutVersions[corruptMeta], retained.Value.Version);
        Assert.Equal(corruptBytes, retained.Value.Bytes.ToArray());
        var malformed = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(malformedKey)
        );
        Assert.Equal(written.PutVersions[malformedKey], malformed.Value.Version);
        Assert.Equal(corruptBytes, malformed.Value.Bytes.ToArray());
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            fixture.Repository.ReadTypedAuthorityAsync(corruptKey).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);
    }

    [Fact]
    public async Task SharedOpaqueProvider_AbortUsesInventoryWhenParticipantMetaIsMissing()
    {
        var fixture = await PrepareInventoryFixtureAsync(2);
        var keys = await ScanKeysAsync(fixture.Provider, AggregatePrefix(fixture.Prepared.Fence));
        var missingMeta = keys.Single(static key =>
            key.EndsWith(":participant:0:membershipMutation", StringComparison.Ordinal)
        );
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await fixture.Provider.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [],
                    [new ZLinkStoreMutation.Delete(new ZLinkStoreKey(missingMeta))]
                )
            )
        );

        Assert.Equal(
            ZLinkAggregateAbortResult.Aborted,
            await fixture.Repository.AbortAggregateAsync(fixture.Prepared.Fence)
        );
        Assert.DoesNotContain(
            await ScanKeysAsync(fixture.Provider, AggregatePrefix(fixture.Prepared.Fence)),
            static key => key.Contains(":participant:", StringComparison.Ordinal)
        );
    }

    [Theory]
    [InlineData("preparing")]
    [InlineData("prepared")]
    public async Task SharedOpaqueProvider_AggregatePreparingReadUsesVisibleVersionWithoutInventory(
        string state
    )
    {
        var fixture = await PrepareInventoryFixtureAsync(1);
        var key = new ZLinkStoreKey(AggregatePrefix(fixture.Prepared.Fence));
        var root = new ZLinkStoreKey(InventoryPrefix(key.Value) + "root");
        var record = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(key)
        );
        var body = JsonNode.Parse(record.Value.Bytes.Span)!.AsObject();
        body["state"] = state;
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await fixture.Provider.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Version(key, record.Value.Version)],
                    [
                        new ZLinkStoreMutation.Put(
                            key,
                            Encoding.UTF8.GetBytes(body.ToJsonString()),
                            null
                        ),
                        new ZLinkStoreMutation.Delete(root),
                    ]
                )
            )
        );

        var participant = Assert.Single(fixture.Request.Participants);
        var authority = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await fixture.Repository.ReadAuthorityAsync(participant.Key)
        );
        Assert.Equal(participant.ExpectedStoreVersion, authority.Snapshot.StoreVersion);
    }

    [Theory]
    [InlineData("aggregateGeneration")]
    [InlineData("aggregateId")]
    [InlineData("capacity")]
    [InlineData("capacity.actors")]
    [InlineData("capacity.spots")]
    [InlineData("capacity.spotType.count")]
    [InlineData("capacity.spotType.objectKind")]
    [InlineData("capacity.spotType.stableType")]
    [InlineData("inventoryDigestSha256")]
    [InlineData("participantCount")]
    [InlineData("state")]
    [InlineData("targetDescriptor")]
    [InlineData("targetDescriptor.meshName")]
    [InlineData("targetDescriptor.routingIdHex")]
    [InlineData("targetDescriptorLifecycleGeneration")]
    [InlineData("targetOwner")]
    [InlineData("targetOwner.ownerId")]
    [InlineData("targetOwner.ownerLeaseGeneration")]
    public async Task SharedOpaqueProvider_AggregateNullRequiredFieldIsDataLost(string field)
    {
        var fixture = await PrepareInventoryFixtureAsync(1);
        var key = new ZLinkStoreKey(AggregatePrefix(fixture.Prepared.Fence));
        var record = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(key)
        );
        var body = JsonNode.Parse(record.Value.Bytes.Span)!.AsObject();
        if (field.StartsWith("capacity.spotType.", StringComparison.Ordinal))
            Property(body, "capacity").AsObject()["spotType"] = new JsonObject
            {
                ["count"] = 1,
                ["objectKind"] = "userSpot",
                ["stableType"] = "spot",
            };
        var path = field.Split('.');
        var parent = body;
        foreach (var segment in path[..^1])
            parent = Property(parent, segment).AsObject();
        parent[path[^1]] = null;
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await fixture.Provider.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Version(key, record.Value.Version)],
                    [
                        new ZLinkStoreMutation.Put(
                            key,
                            Encoding.UTF8.GetBytes(body.ToJsonString()),
                            null
                        ),
                    ]
                )
            )
        );

        await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
            await fixture.Repository.ReadAuthorityAsync(fixture.Request.Participants[0].Key)
        );
    }

    [Fact]
    public async Task SharedOpaqueProvider_AbortPreservesRowsWhenInventoryIsCorrupt()
    {
        var fixture = await PrepareInventoryFixtureAsync(2);
        var keys = await ScanKeysAsync(fixture.Provider, AggregatePrefix(fixture.Prepared.Fence));
        var inventoryKey = keys.Single(static key =>
            key.Contains(":page:0:", StringComparison.Ordinal)
        );
        var key = new ZLinkStoreKey(inventoryKey);
        var page = Assert.IsType<ZLinkStoreReadResult.Found>(await fixture.Provider.ReadAsync(key));
        var corrupted = page.Value.Bytes.ToArray();
        corrupted[^1] ^= 0x5A;
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await fixture.Provider.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Version(key, page.Value.Version)],
                    [new ZLinkStoreMutation.Put(key, corrupted, null)]
                )
            )
        );

        await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
            await fixture.Repository.AbortAggregateAsync(fixture.Prepared.Fence)
        );
        Assert.Contains(
            await ScanKeysAsync(fixture.Provider, AggregatePrefix(fixture.Prepared.Fence)),
            static storedKey => storedKey.Contains(":participant:", StringComparison.Ordinal)
        );
    }

    [Fact]
    public async Task SharedOpaqueProvider_DiscardUnclaimedInventoryRemovesChildrenThenRoot()
    {
        var fixture = await PrepareInventoryFixtureAsync(2);
        var aggregateKey = new ZLinkStoreKey(AggregatePrefix(fixture.Prepared.Fence));
        var aggregate = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(aggregateKey)
        );
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await fixture.Provider.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Version(aggregateKey, aggregate.Value.Version)],
                    [new ZLinkStoreMutation.Delete(aggregateKey)]
                )
            )
        );

        await fixture.Repository.DiscardUnclaimedAggregateInventoryAsync(
            fixture.Prepared.Fence,
            CancellationToken.None
        );

        Assert.Empty(
            await ScanKeysAsync(fixture.Provider, AggregatePrefix(fixture.Prepared.Fence))
        );
    }

    [Fact]
    public async Task SharedOpaqueProvider_DiscardUnclaimedInventoryUsesBoundedScanPages()
    {
        var fixture = await PrepareInventoryFixtureAsync(130);
        var aggregateKey = new ZLinkStoreKey(AggregatePrefix(fixture.Prepared.Fence));
        var aggregate = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(aggregateKey)
        );
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await fixture.Provider.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Version(aggregateKey, aggregate.Value.Version)],
                    [new ZLinkStoreMutation.Delete(aggregateKey)]
                )
            )
        );

        var observed = new InventoryScanLimitLocationStore(fixture.Provider);
        var repository = new ZLinkProviderLocationRepository(observed);
        await repository.DiscardUnclaimedAggregateInventoryAsync(
            fixture.Prepared.Fence,
            CancellationToken.None
        );

        Assert.NotEmpty(observed.InventoryScanLimits);
        Assert.All(observed.InventoryScanLimits, limit => Assert.InRange(limit, 1, 64));
        Assert.True(observed.InventoryScanLimits.Count > 1);
        Assert.Empty(
            await ScanKeysAsync(fixture.Provider, AggregatePrefix(fixture.Prepared.Fence))
        );
    }

    [Fact]
    public async Task SharedOpaqueProvider_DiscardUnclaimedInventoryLeavesRowsAfterDeleteConflict()
    {
        var fixture = await PrepareInventoryFixtureAsync(2);
        var aggregateKey = new ZLinkStoreKey(AggregatePrefix(fixture.Prepared.Fence));
        var aggregate = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(aggregateKey)
        );
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await fixture.Provider.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Version(aggregateKey, aggregate.Value.Version)],
                    [new ZLinkStoreMutation.Delete(aggregateKey)]
                )
            )
        );
        var store = new InventoryDeleteConflictLocationStore(fixture.Provider);
        var repository = new ZLinkProviderLocationRepository(store);
        var cleanupFailure = await Assert.ThrowsAsync<IOException>(async () =>
            await repository.DiscardUnclaimedAggregateInventoryAsync(
                fixture.Prepared.Fence,
                CancellationToken.None
            )
        );
        Assert.Equal(
            "Aggregate inventory cleanup repeatedly expired or conflicted.",
            cleanupFailure.Message
        );
        Assert.NotEmpty(
            await ScanKeysAsync(fixture.Provider, AggregatePrefix(fixture.Prepared.Fence))
        );
        var sourceAcceptedWork = false;

        await ZLinkSpotRetireScheduler.ExecutePrecommitAbortAsync(
            null,
            static () => ValueTask.CompletedTask,
            static () => ValueTask.CompletedTask,
            () =>
            {
                sourceAcceptedWork = true;
                return ValueTask.CompletedTask;
            },
            static () => ValueTask.CompletedTask,
            () =>
                ZLinkSpotRetireScheduler.ClearAbortedSourceInventoryAsync(
                    repository,
                    fixture.Prepared.Fence,
                    CancellationToken.None
                )
        );

        Assert.True(sourceAcceptedWork);
        Assert.True(store.DeleteAttempts > 0);
        Assert.NotEmpty(
            await ScanKeysAsync(fixture.Provider, AggregatePrefix(fixture.Prepared.Fence))
        );
    }

    [Theory]
    [InlineData("root")]
    [InlineData("participant-meta")]
    [InlineData("participant-payload")]
    public async Task SharedOpaqueProvider_DurableCorruptionIsTypedDataLost(string record)
    {
        var fixture = await PrepareInventoryFixtureAsync(2);
        var aggregatePrefix = AggregatePrefix(fixture.Prepared.Fence);
        var keys = await ScanKeysAsync(fixture.Provider, aggregatePrefix);
        var selected = record switch
        {
            "root" => aggregatePrefix,
            "participant-meta" => keys.Single(static key =>
                key.EndsWith(":participant:0:membershipMutation", StringComparison.Ordinal)
            ),
            _ => keys.Single(static key =>
                key.EndsWith(":participant:0:authorityPayload", StringComparison.Ordinal)
            ),
        };
        var key = new ZLinkStoreKey(selected);
        var current = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(key)
        );
        var corrupted =
            record == "participant-payload"
                ? current.Value.Bytes.ToArray()
                : "{not-valid-json"u8.ToArray();
        if (record == "participant-payload")
            corrupted[^1] ^= 0x5A;
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await fixture.Provider.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Version(key, current.Value.Version)],
                    [new ZLinkStoreMutation.Put(key, corrupted, null)]
                )
            )
        );

        await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
            await fixture.Repository.CommitAggregateAsync(fixture.Prepared.Fence)
        );
    }

    [Fact]
    public async Task SharedOpaqueProvider_StartupRecoverySkipsCorruptAggregateRootWithoutCleanup()
    {
        var fixture = await PrepareInventoryFixtureAsync(2);
        var aggregatePrefix = AggregatePrefix(fixture.Prepared.Fence);
        var rootKey = new ZLinkStoreKey(aggregatePrefix);
        var root = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(rootKey)
        );
        var corrupt = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await fixture.Provider.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Version(rootKey, root.Value.Version)],
                    [new ZLinkStoreMutation.Put(rootKey, "{not-valid-json"u8.ToArray(), null)]
                )
            )
        );
        var keysBefore = await ScanKeysAsync(fixture.Provider, aggregatePrefix);
        var recovering = new ZLinkProviderLocationRepository(fixture.Provider);
        var next = fixture.Request with
        {
            AggregateId = Guid.NewGuid(),
            Participants = [],
            Capacity = new ZLinkCapacityVector(0, 0, null),
        };

        await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
            await recovering.PrepareAggregateAsync(fixture.Request)
        );
        await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
            await recovering.PrepareAggregateAsync(fixture.Request)
        );

        Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await recovering.PrepareAggregateAsync(next)
        );
        Assert.Equal(
            keysBefore.Order(StringComparer.Ordinal),
            (await ScanKeysAsync(fixture.Provider, aggregatePrefix)).Order(StringComparer.Ordinal)
        );
        var retained = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(rootKey)
        );
        Assert.Equal(corrupt.PutVersions[rootKey], retained.Value.Version);
        Assert.Equal("{not-valid-json"u8.ToArray(), retained.Value.Bytes.ToArray());
    }

    [Theory]
    [InlineData("root")]
    [InlineData("page:0:0")]
    public async Task SharedOpaqueProvider_StartupRecoverySkipsCorruptInventory(string record)
    {
        var fixture = await PrepareInventoryFixtureAsync(2);
        _ = await fixture.Repository.ReleaseOwnerLeaseAsync(fixture.Request.TargetOwner);
        var healthyOwner = await ClaimAsync(fixture.Repository, "healthy-aggregate-owner");
        var healthyTarget = Descriptor("healthy-aggregate-target", healthyOwner);
        await PublishAsync(fixture.Repository, healthyTarget, ZLinkLocationWriteIntent.NewClaim);
        var next = AggregateRequest([], healthyTarget, healthyOwner);
        var prefix = AggregatePrefix(fixture.Prepared.Fence);
        var key = new ZLinkStoreKey(InventoryPrefix(prefix) + record);
        var original = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(key)
        );
        var corrupt = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await fixture.Provider.WriteAsync(
                new(
                    [new ZLinkStoreCondition.Version(key, original.Value.Version)],
                    [new ZLinkStoreMutation.Put(key, "{"u8.ToArray(), null)]
                )
            )
        );
        var keysBefore = await ScanKeysAsync(fixture.Provider, prefix);
        var recovering = new ZLinkProviderLocationRepository(fixture.Provider);

        Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await recovering.PrepareAggregateAsync(next)
        );
        await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
            await recovering.PrepareAggregateAsync(fixture.Request)
        );
        Assert.Equal(keysBefore, await ScanKeysAsync(fixture.Provider, prefix));
        var retained = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(key)
        );
        Assert.Equal(corrupt.PutVersions[key], retained.Value.Version);
        Assert.Equal("{"u8.ToArray(), retained.Value.Bytes.ToArray());
    }

    [Fact]
    public async Task SharedOpaqueProvider_StartupRecoveryIsolatesCorruptParticipantAuthority()
    {
        var fixture = await PrepareInventoryFixtureAsync(2);
        var fence = fixture.Prepared.Fence;
        var prefix = InventoryPrefix(AggregatePrefix(fence));
        var inventory = new List<ZLinkStoreMutation>();
        foreach (var name in await ScanKeysAsync(fixture.Provider, prefix))
        {
            var key = new ZLinkStoreKey(name);
            var row = Assert.IsType<ZLinkStoreReadResult.Found>(
                await fixture.Provider.ReadAsync(key)
            );
            inventory.Add(new ZLinkStoreMutation.Put(key, row.Value.Bytes, null));
        }
        Assert.Equal(
            ZLinkAggregateCommitResult.Committed,
            await fixture.Repository.CommitAggregateAsync(fence)
        );
        var participantKey = ZLinkProviderLocationRepository.AuthorityMetaKey(
            fixture.Request.Participants[0].Key
        );
        var original = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(participantKey)
        );
        var corruptBytes = "{"u8.ToArray();
        inventory.Add(new ZLinkStoreMutation.Put(participantKey, corruptBytes, null));
        var corrupt = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await fixture.Provider.WriteAsync(
                new(
                    [new ZLinkStoreCondition.Version(participantKey, original.Value.Version)],
                    inventory
                )
            )
        );
        var recovering = new ZLinkProviderLocationRepository(fixture.Provider);
        var next = fixture.Request with
        {
            AggregateId = Guid.NewGuid(),
            Participants = [],
            Capacity = new ZLinkCapacityVector(0, 0, null),
        };

        Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await recovering.PrepareAggregateAsync(next)
        );
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await recovering.PrepareAggregateAsync(fixture.Request)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);
        var retained = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(participantKey)
        );
        Assert.Equal(corrupt.PutVersions[participantKey], retained.Value.Version);
        Assert.Equal(corruptBytes, retained.Value.Bytes.ToArray());
    }

    [Fact]
    public async Task SharedOpaqueProvider_StartupRecoveryKeepsCorruptionAfterMissingTerminalPage()
    {
        var fixture = await PrepareInventoryFixtureAsync(1025);
        var fence = fixture.Prepared.Fence;
        var prefix = InventoryPrefix(AggregatePrefix(fence));
        var root = new ZLinkStoreKey(prefix + "root");
        var parent = new ZLinkStoreKey(prefix + "page:1:0");
        var first = new ZLinkStoreKey(prefix + "page:0:0");
        var last = new ZLinkStoreKey(prefix + "page:0:1");
        var rootRow = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(root)
        );
        var parentRow = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(parent)
        );
        Assert.IsType<ZLinkStoreReadResult.Found>(await fixture.Provider.ReadAsync(first));
        Assert.IsType<ZLinkStoreReadResult.Found>(await fixture.Provider.ReadAsync(last));
        Assert.Equal(
            ZLinkAggregateCommitResult.Committed,
            await fixture.Repository.CommitAggregateAsync(fence)
        );
        var corruptBytes = "{"u8.ToArray();
        var corrupted = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await fixture.Provider.WriteAsync(
                new(
                    [new ZLinkStoreCondition.Missing(first), new ZLinkStoreCondition.Missing(last)],
                    [
                        new ZLinkStoreMutation.Put(root, rootRow.Value.Bytes, null),
                        new ZLinkStoreMutation.Put(parent, parentRow.Value.Bytes, null),
                        new ZLinkStoreMutation.Put(last, corruptBytes, null),
                    ]
                )
            )
        );
        var recovering = new ZLinkProviderLocationRepository(fixture.Provider);
        var next = fixture.Request with
        {
            AggregateId = Guid.NewGuid(),
            Participants = [],
            Capacity = new ZLinkCapacityVector(0, 0, null),
        };

        Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await recovering.PrepareAggregateAsync(next)
        );
        var retained = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(last)
        );
        Assert.Equal(corrupted.PutVersions[last], retained.Value.Version);
        Assert.Equal(corruptBytes, retained.Value.Bytes.ToArray());
        Assert.Equal(
            corrupted.PutVersions[parent],
            Assert
                .IsType<ZLinkStoreReadResult.Found>(await fixture.Provider.ReadAsync(parent))
                .Value.Version
        );
        await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
            await recovering.CommitAggregateAsync(fence)
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SharedOpaqueProvider_AbortedInventoryWithoutRootPreservesRemainingRows(
        bool recoverOnStartup
    )
    {
        var fixture = await PrepareInventoryFixtureAsync(1025);
        var fence = fixture.Prepared.Fence;
        var aggregate = new ZLinkStoreKey(AggregatePrefix(fence));
        var prefix = InventoryPrefix(aggregate.Value);
        var root = new ZLinkStoreKey(prefix + "root");
        var parent = new ZLinkStoreKey(prefix + "page:1:0");
        var first = new ZLinkStoreKey(prefix + "page:0:0");
        var last = new ZLinkStoreKey(prefix + "page:0:1");
        var parentRow = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(parent)
        );
        Assert.Equal(
            ZLinkAggregateAbortResult.Aborted,
            await fixture.Repository.AbortAggregateAsync(fence)
        );
        Assert.Equal(
            ZLinkAggregateAbortResult.AlreadyAborted,
            await fixture.Repository.AbortAggregateAsync(fence)
        );
        var aborted = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(aggregate)
        );
        var corruptBytes = "{"u8.ToArray();
        var written = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await fixture.Provider.WriteAsync(
                new(
                    [
                        new ZLinkStoreCondition.Missing(root),
                        new ZLinkStoreCondition.Missing(parent),
                        new ZLinkStoreCondition.Missing(first),
                        new ZLinkStoreCondition.Missing(last),
                    ],
                    [
                        new ZLinkStoreMutation.Put(parent, parentRow.Value.Bytes, null),
                        new ZLinkStoreMutation.Put(last, corruptBytes, null),
                    ]
                )
            )
        );

        var recovering = new ZLinkProviderLocationRepository(fixture.Provider);
        if (recoverOnStartup)
        {
            var next = fixture.Request with
            {
                AggregateId = Guid.NewGuid(),
                Participants = [],
                Capacity = new ZLinkCapacityVector(0, 0, null),
            };
            Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
                await recovering.PrepareAggregateAsync(next)
            );
        }
        else
        {
            await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
                await recovering.AbortAggregateAsync(fence)
            );
        }

        Assert.IsType<ZLinkStoreReadResult.Missing>(await fixture.Provider.ReadAsync(root));
        Assert.IsType<ZLinkStoreReadResult.Missing>(await fixture.Provider.ReadAsync(first));
        var retainedParent = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(parent)
        );
        Assert.Equal(written.PutVersions[parent], retainedParent.Value.Version);
        Assert.Equal(parentRow.Value.Bytes.ToArray(), retainedParent.Value.Bytes.ToArray());
        var retainedLeaf = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(last)
        );
        Assert.Equal(written.PutVersions[last], retainedLeaf.Value.Version);
        Assert.Equal(corruptBytes, retainedLeaf.Value.Bytes.ToArray());
        var retainedAggregate = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(aggregate)
        );
        Assert.Equal(aborted.Value.Version, retainedAggregate.Value.Version);
        Assert.Equal(aborted.Value.Bytes.ToArray(), retainedAggregate.Value.Bytes.ToArray());
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SharedOpaqueProvider_CommittedCleanupReadsEachParticipantBodyOnce(bool resume)
    {
        const int participantCount = 2;
        var fixture = await PrepareInventoryFixtureAsync(participantCount);
        var fence = fixture.Prepared.Fence;
        var aggregate = new ZLinkStoreKey(AggregatePrefix(fence));
        var prefix = InventoryPrefix(aggregate.Value);
        if (resume)
        {
            var interrupted = new ApplyThenThrowLocationStore(fixture.Provider)
            {
                ThrowAfterNextWrite = true,
                BlockWritesAfterThrownResponse = true,
            };
            var interruptedRepository = new ZLinkProviderLocationRepository(interrupted);
            await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await interruptedRepository.CommitAggregateAsync(fence)
            );
        }

        var keys = Enumerable
            .Range(0, participantCount)
            .SelectMany(index =>
                new[]
                {
                    new ZLinkStoreKey($"{prefix}participant:{index}:authorityPayload"),
                    new ZLinkStoreKey($"{prefix}participant:{index}:membershipMutation"),
                }
            )
            .ToArray();
        var reads = new int[keys.Length];
        var committed = resume;
        var observed = new InspectAuthorityBatchLocationStore(fixture.Provider)
        {
            Inspect = write =>
            {
                if (
                    write
                        .Mutations.OfType<ZLinkStoreMutation.Put>()
                        .Any(put => put.Key == aggregate)
                )
                    committed = true;
                return Task.CompletedTask;
            },
            BeforeRead = (key, _) =>
            {
                var index = Array.IndexOf(keys, key);
                if (committed && index >= 0)
                    Interlocked.Increment(ref reads[index]);
                return Task.CompletedTask;
            },
        };
        var repository = new ZLinkProviderLocationRepository(observed);

        Assert.Equal(
            resume
                ? ZLinkAggregateCommitResult.AlreadyCommitted
                : ZLinkAggregateCommitResult.Committed,
            await repository.CommitAggregateAsync(fence)
        );

        Assert.Equal(new[] { 1, 1, 1, 1 }, reads);
        Assert.Empty(await ScanKeysAsync(fixture.Provider, prefix));
    }

    [Theory]
    [InlineData(false, "authorityPayload")]
    [InlineData(false, "membershipMutation")]
    [InlineData(true, "authorityPayload")]
    [InlineData(true, "membershipMutation")]
    public async Task SharedOpaqueProvider_AbortedInventoryPreservesCorruptParticipantBytes(
        bool recoverOnStartup,
        string record
    )
    {
        var fixture = await PrepareInventoryFixtureAsync(2);
        var fence = fixture.Prepared.Fence;
        var aggregate = new ZLinkStoreKey(AggregatePrefix(fence));
        var prefix = InventoryPrefix(aggregate.Value);
        var damagedKey = new ZLinkStoreKey(prefix + "participant:1:" + record);
        var inventory = new List<ZLinkStoreMutation.Put>();
        foreach (var name in await ScanKeysAsync(fixture.Provider, prefix))
        {
            var key = new ZLinkStoreKey(name);
            var row = Assert.IsType<ZLinkStoreReadResult.Found>(
                await fixture.Provider.ReadAsync(key)
            );
            var bytes = row.Value.Bytes.ToArray();
            if (key == damagedKey)
                bytes[^1] ^= 1;
            inventory.Add(new(key, bytes, null));
        }
        Assert.Single(inventory, put => put.Key == damagedKey);
        Assert.Equal(
            ZLinkAggregateAbortResult.Aborted,
            await fixture.Repository.AbortAggregateAsync(fence)
        );
        var aborted = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(aggregate)
        );
        var written = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await fixture.Provider.WriteAsync(
                new(
                    inventory
                        .Select(put =>
                            (ZLinkStoreCondition)new ZLinkStoreCondition.Missing(put.Key)
                        )
                        .ToArray(),
                    inventory
                )
            )
        );

        var recovering = new ZLinkProviderLocationRepository(fixture.Provider);
        if (recoverOnStartup)
        {
            var next = fixture.Request with
            {
                AggregateId = Guid.NewGuid(),
                Participants = [],
                Capacity = new ZLinkCapacityVector(0, 0, null),
            };
            Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
                await recovering.PrepareAggregateAsync(next)
            );
        }
        else
        {
            var error = await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
                await recovering.AbortAggregateAsync(fence)
            );
            Assert.Contains(damagedKey.Value, error.Message, StringComparison.Ordinal);
        }

        var retainedAggregate = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(aggregate)
        );
        Assert.Equal(aborted.Value.Version, retainedAggregate.Value.Version);
        Assert.Equal(aborted.Value.Bytes.ToArray(), retainedAggregate.Value.Bytes.ToArray());
        foreach (var put in inventory)
        {
            var retained = Assert.IsType<ZLinkStoreReadResult.Found>(
                await fixture.Provider.ReadAsync(put.Key)
            );
            Assert.Equal(written.PutVersions[put.Key], retained.Value.Version);
            Assert.Equal(put.Bytes.ToArray(), retained.Value.Bytes.ToArray());
        }
    }

    [Fact]
    public async Task SharedOpaqueProvider_StartupRecoveryPreservesMarkedTerminalBeforeCursorExpiry()
    {
        var (provider, repository, request) = await SeedInventoryFixtureAsync(2);
        var damaged = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(
                request with
                {
                    AggregateId = new Guid(1, 0, 0, new byte[8]),
                }
            )
        );
        var authority = Assert.IsType<ZLinkStoreScanResult.Page>(
            await provider.ScanAsync(new("authority\0", null, 1))
        );
        var marker = Assert.Single(authority.Value.Items);
        Assert.NotNull(authority.Value.NextCursor);
        Assert.Equal(
            ZLinkAggregateAbortResult.Aborted,
            await repository.AbortAggregateAsync(damaged.Fence)
        );

        var empty = request with
        {
            AggregateId = new Guid(2, 0, 0, new byte[8]),
            Participants = [],
            Capacity = new ZLinkCapacityVector(0, 0, null),
        };
        var healthy = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(empty)
        );
        var healthyKey = new ZLinkStoreKey(AggregatePrefix(healthy.Fence));
        var rootKey = new ZLinkStoreKey(InventoryPrefix(healthyKey.Value) + "root");
        var root = Assert.IsType<ZLinkStoreReadResult.Found>(await provider.ReadAsync(rootKey));
        Assert.Equal(
            ZLinkAggregateCommitResult.Committed,
            await repository.CommitAggregateAsync(healthy.Fence)
        );

        var damagedKey = new ZLinkStoreKey(AggregatePrefix(damaged.Fence));
        var terminal = Assert.IsType<ZLinkStoreReadResult.Found>(
            await provider.ReadAsync(damagedKey)
        );
        var written = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await provider.WriteAsync(
                new(
                    [new ZLinkStoreCondition.Missing(rootKey)],
                    [
                        new ZLinkStoreMutation.Put(marker.Key, marker.Value.Bytes, null),
                        new ZLinkStoreMutation.Put(rootKey, root.Value.Bytes, null),
                    ]
                )
            )
        );
        var store = new InspectAuthorityBatchLocationStore(provider);
        var authorityScans = 0;
        store.ScanOverride = async scan =>
        {
            if (scan.Prefix != "authority\0")
                return await store.InnerScanAsync(scan);
            authorityScans++;
            return scan.Cursor is null
                ? await store.InnerScanAsync(scan with { Limit = 1 })
                : new ZLinkStoreScanResult.Expired();
        };

        var recovering = new ZLinkProviderLocationRepository(store);
        Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await recovering.PrepareAggregateAsync(empty with { AggregateId = Guid.NewGuid() })
        );

        Assert.Equal(1, authorityScans);
        var retained = Assert.IsType<ZLinkStoreReadResult.Found>(
            await provider.ReadAsync(damagedKey)
        );
        Assert.Equal(terminal.Value.Version, retained.Value.Version);
        Assert.Equal(terminal.Value.Bytes.ToArray(), retained.Value.Bytes.ToArray());
        var retainedMarker = Assert.IsType<ZLinkStoreReadResult.Found>(
            await provider.ReadAsync(marker.Key)
        );
        Assert.Equal(written.PutVersions[marker.Key], retainedMarker.Value.Version);
        Assert.Equal(marker.Value.Bytes.ToArray(), retainedMarker.Value.Bytes.ToArray());
        Assert.IsType<ZLinkStoreReadResult.Missing>(await provider.ReadAsync(healthyKey));
        Assert.IsType<ZLinkStoreReadResult.Missing>(await provider.ReadAsync(rootKey));
    }

    [Fact]
    public async Task SharedOpaqueProvider_StartupRecoveryScansAuthorityOnceForCleanTerminals()
    {
        const int authorityCount = 257;
        var (provider, repository, request) = await SeedInventoryFixtureAsync(authorityCount);
        request = request with
        {
            Participants = [],
            Capacity = new ZLinkCapacityVector(0, 0, null),
        };
        var terminalKeys = new List<ZLinkStoreKey>();
        foreach (var id in new[] { 3, 1, 2 })
        {
            var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
                await repository.PrepareAggregateAsync(
                    request with
                    {
                        AggregateId = new Guid(id, 0, 0, new byte[8]),
                    }
                )
            );
            if (id == 2)
                Assert.Equal(
                    ZLinkAggregateCommitResult.Committed,
                    await repository.CommitAggregateAsync(prepared.Fence)
                );
            else
                Assert.Equal(
                    ZLinkAggregateAbortResult.Aborted,
                    await repository.AbortAggregateAsync(prepared.Fence)
                );
            terminalKeys.Add(new(AggregatePrefix(prepared.Fence)));
        }

        var deleted = new List<ZLinkStoreKey>();
        var observed = new ApplyThenThrowLocationStore(provider)
        {
            BeforeWrite = write =>
            {
                foreach (var deletion in write.Mutations.OfType<ZLinkStoreMutation.Delete>())
                    if (terminalKeys.Contains(deletion.Key))
                        deleted.Add(deletion.Key);
                return Task.CompletedTask;
            },
        };
        var recovering = new ZLinkProviderLocationRepository(observed);
        Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await recovering.PrepareAggregateAsync(request with { AggregateId = Guid.NewGuid() })
        );

        Assert.Equal(terminalKeys.OrderBy(key => key.Value, StringComparer.Ordinal), deleted);
        foreach (var key in terminalKeys)
            Assert.IsType<ZLinkStoreReadResult.Missing>(await provider.ReadAsync(key));
        Assert.Equal(
            (2, authorityCount),
            (observed.AuthorityScanCalls, observed.AuthorityRowsScanned)
        );
    }

    [Theory]
    [InlineData(false, "authorityPayload")]
    [InlineData(false, "membershipMutation")]
    [InlineData(true, "authorityPayload")]
    [InlineData(true, "membershipMutation")]
    public async Task SharedOpaqueProvider_CommittedInventoryPreservesCorruptParticipantBytes(
        bool recoverOnStartup,
        string record
    )
    {
        var fixture = await PrepareInventoryFixtureAsync(2);
        var fence = fixture.Prepared.Fence;
        var aggregate = new ZLinkStoreKey(AggregatePrefix(fence));
        var prefix = InventoryPrefix(aggregate.Value);
        var damagedKey = new ZLinkStoreKey(prefix + "participant:1:" + record);
        var inventory = new List<ZLinkStoreMutation.Put>();
        foreach (var name in await ScanKeysAsync(fixture.Provider, prefix))
        {
            var key = new ZLinkStoreKey(name);
            var row = Assert.IsType<ZLinkStoreReadResult.Found>(
                await fixture.Provider.ReadAsync(key)
            );
            var bytes = row.Value.Bytes.ToArray();
            if (key == damagedKey)
                bytes[^1] ^= 1;
            inventory.Add(new(key, bytes, null));
        }
        Assert.Single(inventory, put => put.Key == damagedKey);
        Assert.Equal(
            ZLinkAggregateCommitResult.Committed,
            await fixture.Repository.CommitAggregateAsync(fence)
        );
        var committed = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(aggregate)
        );
        var written = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await fixture.Provider.WriteAsync(
                new(
                    inventory
                        .Select(put =>
                            (ZLinkStoreCondition)new ZLinkStoreCondition.Missing(put.Key)
                        )
                        .ToArray(),
                    inventory
                )
            )
        );

        var recovering = new ZLinkProviderLocationRepository(fixture.Provider);
        if (recoverOnStartup)
        {
            var next = fixture.Request with
            {
                AggregateId = Guid.NewGuid(),
                Participants = [],
                Capacity = new ZLinkCapacityVector(0, 0, null),
            };
            Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
                await recovering.PrepareAggregateAsync(next)
            );
        }
        else
        {
            var error = await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
                await recovering.CommitAggregateAsync(fence)
            );
            Assert.Contains(damagedKey.Value, error.Message, StringComparison.Ordinal);
        }

        var retainedAggregate = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(aggregate)
        );
        Assert.Equal(committed.Value.Version, retainedAggregate.Value.Version);
        Assert.Equal(committed.Value.Bytes.ToArray(), retainedAggregate.Value.Bytes.ToArray());
        foreach (var put in inventory)
        {
            var retained = Assert.IsType<ZLinkStoreReadResult.Found>(
                await fixture.Provider.ReadAsync(put.Key)
            );
            Assert.Equal(written.PutVersions[put.Key], retained.Value.Version);
            Assert.Equal(put.Bytes.ToArray(), retained.Value.Bytes.ToArray());
        }
    }

    [Theory]
    [InlineData("participant:1:authorityPayload")]
    [InlineData("participant:1:membershipMutation")]
    public async Task SharedOpaqueProvider_DiscardUnclaimedInventoryPreservesCorruptBytes(
        string record
    )
    {
        var fixture = await PrepareInventoryFixtureAsync(2);
        var fence = fixture.Prepared.Fence;
        var aggregate = new ZLinkStoreKey(AggregatePrefix(fence));
        var prefix = InventoryPrefix(aggregate.Value);
        var damagedKey = new ZLinkStoreKey(prefix + record);
        var current = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(damagedKey)
        );
        var bytes = current.Value.Bytes.ToArray();
        bytes[^1] ^= 1;
        var corrupted = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await fixture.Provider.WriteAsync(
                new(
                    [new ZLinkStoreCondition.Version(damagedKey, current.Value.Version)],
                    [
                        new ZLinkStoreMutation.Delete(aggregate),
                        new ZLinkStoreMutation.Put(damagedKey, bytes, null),
                    ]
                )
            )
        );
        var keys = await ScanKeysAsync(fixture.Provider, prefix);

        var error = await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
            await fixture.Repository.DiscardUnclaimedAggregateInventoryAsync(
                fence,
                CancellationToken.None
            )
        );

        Assert.Contains(damagedKey.Value, error.Message, StringComparison.Ordinal);
        Assert.Equal(keys, await ScanKeysAsync(fixture.Provider, prefix));
        var retained = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(damagedKey)
        );
        Assert.Equal(corrupted.PutVersions[damagedKey], retained.Value.Version);
        Assert.Equal(bytes, retained.Value.Bytes.ToArray());
    }

    [Theory]
    [InlineData("root")]
    [InlineData("page:0:0")]
    [InlineData("participant:1:authorityPayload")]
    public async Task SharedOpaqueProvider_TerminalCleanupPreservesInventoryChangedAfterValidation(
        string record
    )
    {
        var fixture = await PrepareInventoryFixtureAsync(2);
        var fence = fixture.Prepared.Fence;
        var aggregate = new ZLinkStoreKey(AggregatePrefix(fence));
        var prefix = InventoryPrefix(aggregate.Value);
        var changedKey = new ZLinkStoreKey(prefix + record);
        var current = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(changedKey)
        );
        var inventoryBefore =
            new Dictionary<ZLinkStoreKey, (byte[] Bytes, ZLinkStoreVersion Version)>();
        foreach (var name in await ScanKeysAsync(fixture.Provider, prefix))
        {
            var key = new ZLinkStoreKey(name);
            var row = Assert.IsType<ZLinkStoreReadResult.Found>(
                await fixture.Provider.ReadAsync(key)
            );
            inventoryBefore.Add(key, (row.Value.Bytes.ToArray(), row.Value.Version));
        }
        var bytes = current.Value.Bytes.ToArray();
        bytes[^1] ^= 1;
        var store = new InspectAuthorityBatchLocationStore(fixture.Provider);
        ZLinkStoreVersion? changedVersion = null;
        var changed = false;
        var readsAfterChange = 0;
        store.BeforeRead = (key, _) =>
        {
            if (changed && key == changedKey)
                readsAfterChange++;
            return Task.CompletedTask;
        };
        store.Inspect = async write =>
        {
            if (!changed && write.Mutations.OfType<ZLinkStoreMutation.Delete>().Any())
            {
                changed = true;
                var replaced = Assert.IsType<ZLinkStoreWriteResult.Applied>(
                    await fixture.Provider.WriteAsync(
                        new(
                            [new ZLinkStoreCondition.Version(changedKey, current.Value.Version)],
                            [new ZLinkStoreMutation.Put(changedKey, bytes, null)]
                        )
                    )
                );
                changedVersion = replaced.PutVersions[changedKey];
            }
        };
        var repository = new ZLinkProviderLocationRepository(store);

        var error = await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
            await repository.CommitAggregateAsync(fence)
        );

        Assert.Contains(changedKey.Value, error.Message, StringComparison.Ordinal);
        Assert.True(readsAfterChange > 0);
        Assert.NotNull(changedVersion);
        var retained = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(changedKey)
        );
        Assert.Equal(changedVersion, retained.Value.Version);
        Assert.Equal(bytes, retained.Value.Bytes.ToArray());
        Assert.IsType<ZLinkStoreReadResult.Found>(await fixture.Provider.ReadAsync(aggregate));
        Assert.Equal(
            inventoryBefore.Keys.OrderBy(key => key.Value, StringComparer.Ordinal),
            (await ScanKeysAsync(fixture.Provider, prefix))
                .Select(name => new ZLinkStoreKey(name))
                .OrderBy(key => key.Value, StringComparer.Ordinal)
        );
        foreach (var (key, original) in inventoryBefore)
        {
            var row = Assert.IsType<ZLinkStoreReadResult.Found>(
                await fixture.Provider.ReadAsync(key)
            );
            if (key == changedKey)
            {
                Assert.Equal(changedVersion, row.Value.Version);
                Assert.Equal(bytes, row.Value.Bytes.ToArray());
            }
            else
            {
                Assert.Equal(original.Version, row.Value.Version);
                Assert.Equal(original.Bytes, row.Value.Bytes.ToArray());
            }
        }
    }

    [Fact]
    public async Task SharedOpaqueProvider_TerminalCleanupRevalidatesSameBytesWithNewVersion()
    {
        var fixture = await PrepareInventoryFixtureAsync(2);
        var fence = fixture.Prepared.Fence;
        var aggregate = new ZLinkStoreKey(AggregatePrefix(fence));
        var prefix = InventoryPrefix(aggregate.Value);
        var changedKey = new ZLinkStoreKey(prefix + "participant:1:authorityPayload");
        var current = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(changedKey)
        );
        ZLinkStoreVersion? versionAfterChange = null;
        var inventoryKeys = await ScanKeysAsync(fixture.Provider, prefix);
        var store = new InspectAuthorityBatchLocationStore(fixture.Provider);
        var changed = false;
        var reads = 0;
        var readsAfterChange = 0;
        store.BeforeRead = (key, _) =>
        {
            if (key == changedKey)
            {
                reads++;
                if (changed)
                    readsAfterChange++;
            }
            return Task.CompletedTask;
        };
        store.Inspect = async write =>
        {
            if (!changed && write.Mutations.OfType<ZLinkStoreMutation.Delete>().Any())
            {
                changed = true;
                var replaced = Assert.IsType<ZLinkStoreWriteResult.Applied>(
                    await fixture.Provider.WriteAsync(
                        new(
                            [new ZLinkStoreCondition.Version(changedKey, current.Value.Version)],
                            [
                                new ZLinkStoreMutation.Put(
                                    changedKey,
                                    current.Value.Bytes.ToArray(),
                                    null
                                ),
                            ]
                        )
                    )
                );
                versionAfterChange = replaced.PutVersions[changedKey];
            }
        };

        var repository = new ZLinkProviderLocationRepository(store);
        Assert.Equal(
            ZLinkAggregateCommitResult.Committed,
            await repository.CommitAggregateAsync(fence)
        );

        Assert.True(changed);
        Assert.True(reads >= 2);
        Assert.True(readsAfterChange > 0);
        Assert.NotNull(versionAfterChange);
        Assert.NotEqual(current.Value.Version, versionAfterChange);
        Assert.Empty(await ScanKeysAsync(fixture.Provider, prefix));
        Assert.Equal(inventoryKeys.Count, inventoryKeys.Distinct(StringComparer.Ordinal).Count());
    }

    [Fact]
    public async Task SharedOpaqueProvider_TerminalCleanupVersionChurnBecomesUnavailable()
    {
        var fixture = await PrepareInventoryFixtureAsync(2);
        var fence = fixture.Prepared.Fence;
        var aggregate = new ZLinkStoreKey(AggregatePrefix(fence));
        var prefix = InventoryPrefix(aggregate.Value);
        var changedKey = new ZLinkStoreKey(prefix + "participant:1:authorityPayload");
        var current = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(changedKey)
        );
        var inventoryBefore =
            new Dictionary<ZLinkStoreKey, (byte[] Bytes, ZLinkStoreVersion Version)>();
        foreach (var name in await ScanKeysAsync(fixture.Provider, prefix))
        {
            var key = new ZLinkStoreKey(name);
            var row = Assert.IsType<ZLinkStoreReadResult.Found>(
                await fixture.Provider.ReadAsync(key)
            );
            inventoryBefore.Add(key, (row.Value.Bytes.ToArray(), row.Value.Version));
        }
        var store = new InspectAuthorityBatchLocationStore(fixture.Provider);
        var reads = 0;
        var readsAfterRewrite = 0;
        var rewrites = 0;
        ZLinkStoreVersion? lastRewrittenVersion = null;
        store.BeforeRead = (key, _) =>
        {
            if (key == changedKey)
            {
                reads++;
                if (rewrites > 0)
                    readsAfterRewrite++;
            }
            return Task.CompletedTask;
        };
        store.Inspect = async write =>
        {
            if (write.Mutations.OfType<ZLinkStoreMutation.Delete>().Any())
            {
                var latest = Assert.IsType<ZLinkStoreReadResult.Found>(
                    await fixture.Provider.ReadAsync(changedKey)
                );
                var rewritten = Assert.IsType<ZLinkStoreWriteResult.Applied>(
                    await fixture.Provider.WriteAsync(
                        new(
                            [new ZLinkStoreCondition.Version(changedKey, latest.Value.Version)],
                            [
                                new ZLinkStoreMutation.Put(
                                    changedKey,
                                    current.Value.Bytes.ToArray(),
                                    null
                                ),
                            ]
                        )
                    )
                );
                lastRewrittenVersion = rewritten.PutVersions[changedKey];
                rewrites++;
            }
        };

        var repository = new ZLinkProviderLocationRepository(store);
        await Assert.ThrowsAsync<IOException>(async () =>
            await repository.CommitAggregateAsync(fence)
        );

        Assert.True(rewrites > 8);
        Assert.True(reads > 8);
        Assert.True(readsAfterRewrite > 0);
        Assert.NotNull(lastRewrittenVersion);
        var retained = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(changedKey)
        );
        Assert.Equal(current.Value.Bytes.ToArray(), retained.Value.Bytes.ToArray());
        Assert.Equal(lastRewrittenVersion, retained.Value.Version);
        Assert.Equal(
            inventoryBefore.Keys.OrderBy(key => key.Value, StringComparer.Ordinal),
            (await ScanKeysAsync(fixture.Provider, prefix))
                .Select(name => new ZLinkStoreKey(name))
                .OrderBy(key => key.Value, StringComparer.Ordinal)
        );
        foreach (var (key, original) in inventoryBefore)
        {
            var row = Assert.IsType<ZLinkStoreReadResult.Found>(
                await fixture.Provider.ReadAsync(key)
            );
            Assert.Equal(original.Bytes, row.Value.Bytes.ToArray());
            if (key == changedKey)
                Assert.Equal(lastRewrittenVersion, row.Value.Version);
            else
                Assert.Equal(original.Version, row.Value.Version);
        }
    }

    [Fact]
    public async Task SharedOpaqueProvider_StartupRecoveryKeepsCorruptTerminalInventory()
    {
        var fixture = await PrepareInventoryFixtureAsync(2);
        var fence = fixture.Prepared.Fence;
        Assert.Equal(
            ZLinkAggregateCommitResult.Committed,
            await fixture.Repository.CommitAggregateAsync(fence)
        );
        var key = new ZLinkStoreKey(InventoryPrefix(AggregatePrefix(fence)) + "root");
        var corrupt = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await fixture.Provider.WriteAsync(
                new(
                    [new ZLinkStoreCondition.Missing(key)],
                    [new ZLinkStoreMutation.Put(key, "{"u8.ToArray(), null)]
                )
            )
        );
        var next = fixture.Request with
        {
            AggregateId = Guid.NewGuid(),
            Participants = [],
            Capacity = new ZLinkCapacityVector(0, 0, null),
        };
        var recovering = new ZLinkProviderLocationRepository(fixture.Provider);

        Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await recovering.PrepareAggregateAsync(next)
        );
        var retained = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(key)
        );
        Assert.Equal(corrupt.PutVersions[key], retained.Value.Version);
        Assert.Equal("{"u8.ToArray(), retained.Value.Bytes.ToArray());
    }

    [Fact]
    public async Task SharedOpaqueProvider_AuthorityScanSkipsMalformedLogicalKey()
    {
        var (provider, repository, request) = await SeedInventoryFixtureAsync(1);
        var actor = request.Participants[0].Key;
        var malformed = new ZLinkStoreKey("authority\0actor");
        var corrupt = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await provider.WriteAsync(
                new([], [new ZLinkStoreMutation.Put(malformed, "{}"u8.ToArray(), null)])
            )
        );

        var page = Assert.IsType<ZLinkAuthorityScanResult.Page>(
            await repository.ListAuthoritiesAsync("", null, 1)
        );
        Assert.Equal(actor, Assert.Single(page.Value.Items).Key);
        var retained = Assert.IsType<ZLinkStoreReadResult.Found>(
            await provider.ReadAsync(malformed)
        );
        Assert.Equal(corrupt.PutVersions[malformed], retained.Value.Version);
        Assert.Equal("{}"u8.ToArray(), retained.Value.Bytes.ToArray());
    }

    [Fact]
    public async Task SharedOpaqueProvider_ReorderedInventoryRootIsDataLost()
    {
        var fixture = await PrepareInventoryFixtureAsync(1025);
        var inventory = new ZLinkStoreKey(
            InventoryPrefix(AggregatePrefix(fixture.Prepared.Fence)) + "page:1:0"
        );
        var parent = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(inventory)
        );
        var parentBody = JsonNode.Parse(parent.Value.Bytes.Span)!.AsObject();
        var topPages = Property(parentBody, "children").AsArray();
        Assert.Equal(2, topPages.Count);
        var first = topPages[0]!.DeepClone();
        topPages[0] = topPages[1]!.DeepClone();
        topPages[1] = first;
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await fixture.Provider.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Version(inventory, parent.Value.Version)],
                    [
                        new ZLinkStoreMutation.Put(
                            inventory,
                            Encoding.UTF8.GetBytes(parentBody.ToJsonString()),
                            null
                        ),
                    ]
                )
            )
        );

        await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
            await fixture.Repository.CommitAggregateAsync(fixture.Prepared.Fence)
        );
    }

    [Fact]
    public async Task SharedOpaqueProvider_ParticipantPermutationUsesSameRequest()
    {
        var fixture = await PrepareInventoryFixtureAsync(3);
        var permuted = fixture.Request with
        {
            Participants = fixture.Request.Participants.Reverse().ToArray(),
        };

        var repeated = Assert.IsType<ZLinkAggregatePrepareResult.AlreadyPrepared>(
            await fixture.Repository.PrepareAggregateAsync(permuted)
        );
        Assert.Equal(fixture.Prepared.Fence, repeated.Fence);
        Assert.Equal(
            fixture.Prepared.TargetAuthorityOwnerGenerations.OrderBy(static pair => pair.Key.Value),
            repeated.TargetAuthorityOwnerGenerations.OrderBy(static pair => pair.Key.Value)
        );
    }

    [Fact]
    public async Task SharedOpaqueProvider_InflatedInventoryTotalIsRejectedBeforeAllocation()
    {
        var fixture = await PrepareInventoryFixtureAsync(2);
        var rootKey = new ZLinkStoreKey(AggregatePrefix(fixture.Prepared.Fence));
        var root = Assert.IsType<ZLinkStoreReadResult.Found>(
            await fixture.Provider.ReadAsync(rootKey)
        );
        var json = JsonNode.Parse(root.Value.Bytes.Span) ?? throw new InvalidDataException();
        SetJsonNumber(json.AsObject(), "participantCount", int.MaxValue);
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await fixture.Provider.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Version(rootKey, root.Value.Version)],
                    [
                        new ZLinkStoreMutation.Put(
                            rootKey,
                            Encoding.UTF8.GetBytes(json.ToJsonString()),
                            null
                        ),
                    ]
                )
            )
        );

        await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
            await fixture.Repository.CommitAggregateAsync(fixture.Prepared.Fence)
        );
    }

    private static async ValueTask<(
        ZLinkInMemoryProviderLocationStore Provider,
        ZLinkProviderLocationRepository Repository,
        ZLinkAggregatePrepareResult.Prepared Prepared,
        ZLinkAggregatePrepareRequest Request
    )> PrepareInventoryFixtureAsync(int participantCount)
    {
        var (provider, repository, request) = await SeedInventoryFixtureAsync(participantCount);
        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(request)
        );
        return (provider, repository, prepared, request);
    }

    private static async ValueTask<(
        ZLinkInMemoryProviderLocationStore Provider,
        ZLinkProviderLocationRepository Repository,
        ZLinkAggregatePrepareRequest Request
    )> SeedInventoryFixtureAsync(int participantCount)
    {
        var provider = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(provider);
        var sourceOwner = await ClaimAsync(
            repository,
            $"source-owner-{participantCount}",
            TimeSpan.FromMinutes(15)
        );
        var targetOwner = await ClaimAsync(
            repository,
            $"target-owner-{participantCount}",
            TimeSpan.FromMinutes(15)
        );
        var sourceDescriptor = Descriptor(
            $"source-{participantCount}",
            sourceOwner,
            participantCount * 2
        );
        var targetDescriptor = Descriptor(
            $"target-{participantCount}",
            targetOwner,
            participantCount * 2
        );
        _ = await repository.UpdateMeshNodeAsync(
            sourceDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        _ = await repository.UpdateMeshNodeAsync(
            targetDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        var participants = await SeedAuthoritiesAsync(
            provider,
            repository,
            sourceDescriptor,
            sourceOwner,
            participantCount
        );
        var request = AggregateRequest(participants, targetDescriptor, targetOwner);
        return (provider, repository, request);
    }

    private static JsonNode Property(JsonObject json, string propertyName) =>
        json.First(pair =>
            string.Equals(pair.Key, propertyName, StringComparison.OrdinalIgnoreCase)
        ).Value
        ?? throw new InvalidDataException($"JSON property '{propertyName}' is null.");

    private static async ValueTask<ZLinkAggregateParticipant[]> SeedAuthoritiesAsync(
        IZLinkLocationStore provider,
        IZLinkLocationRepository repository,
        ZLinkMeshNodeDescriptor sourceDescriptor,
        ZLinkLocationOwnerToken sourceOwner,
        int participantCount
    )
    {
        const int participantsPerBatch = 300;
        const string templateActorId = "actor:ten-thousand:0";
        var templateRequest = Reservation(templateActorId, sourceDescriptor, sourceOwner);
        var templateReservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(templateRequest)
        );
        var template = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(
                    templateReservation.Reservation,
                    ActorPayload(
                        templateActorId,
                        sourceDescriptor,
                        sourceOwner,
                        ZLinkActorAuthorityState.Ready
                    )
                )
            )
            .Snapshot;
        var templateMeta = Assert.IsType<ZLinkStoreReadResult.Found>(
            await provider.ReadAsync(AuthorityMetaKey(templateActorId))
        );
        var participants = new ZLinkAggregateParticipant[participantCount];
        participants[0] = AggregateParticipant(
            templateRequest.Key,
            template.StoreVersion,
            template.Payload,
            index: 0
        );

        for (var offset = 1; offset < participantCount; offset += participantsPerBatch)
        {
            var count = Math.Min(participantsPerBatch, participantCount - offset);
            var mutations = new List<ZLinkStoreMutation>(count * 3);
            var metaKeys = new ZLinkStoreKey[count];
            for (var batchIndex = 0; batchIndex < count; batchIndex++)
            {
                var index = offset + batchIndex;
                var actorId = $"actor:ten-thousand:{index}";
                var metaKey = AuthorityMetaKey(actorId);
                metaKeys[batchIndex] = metaKey;
                var authority = ZLinkAuthorityKeyCodec.EncodeActor(actorId);
                mutations.Add(
                    new ZLinkStoreMutation.Put(ObjectCounterKey(authority), "2"u8.ToArray(), null)
                );
                mutations.Add(
                    new ZLinkStoreMutation.Put(
                        AuthorityOwnerCounterKey(authority),
                        "2"u8.ToArray(),
                        null
                    )
                );
                mutations.Add(new ZLinkStoreMutation.Put(metaKey, templateMeta.Value.Bytes, null));
            }
            var applied = Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await provider.WriteAsync(new ZLinkStoreWriteRequest([], mutations))
            );
            for (var batchIndex = 0; batchIndex < count; batchIndex++)
            {
                var index = offset + batchIndex;
                var actorId = $"actor:ten-thousand:{index}";
                participants[index] = AggregateParticipant(
                    ZLinkAuthorityKeyCodec.EncodeActor(actorId),
                    applied.PutVersions[metaKeys[batchIndex]].Value,
                    ActorPayload(
                        actorId,
                        sourceDescriptor,
                        sourceOwner,
                        ZLinkActorAuthorityState.Ready
                    ),
                    index
                );
            }
        }

        var capacityKey = CapacityKey(sourceDescriptor);
        var capacity = Assert.IsType<ZLinkStoreReadResult.Found>(
            await provider.ReadAsync(capacityKey)
        );
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await provider.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Version(capacityKey, capacity.Value.Version)],
                    [
                        new ZLinkStoreMutation.Put(
                            capacityKey,
                            Encoding.UTF8.GetBytes(
                                participantCount.ToString(CultureInfo.InvariantCulture)
                            ),
                            null
                        ),
                    ]
                )
            )
        );
        return participants;
    }

    private static ZLinkAggregateParticipant AggregateParticipant(
        ZLinkAuthorityKey key,
        string storeVersion,
        ReadOnlyMemory<byte> payload,
        int index
    ) =>
        new(
            key,
            storeVersion,
            ZLinkAuthorityGenerationTransition.NewOwner,
            payload,
            new byte[] { 0x51, (byte)index }
        );

    private static async Task AssertStagedAggregatePayloadsAsync(
        IZLinkLocationStore provider,
        string prefix,
        IReadOnlyList<ZLinkAggregateParticipant> participants,
        int expectedLength
    )
    {
        var ordered = participants
            .OrderBy(participant => participant.Key.Value, StringComparer.Ordinal)
            .ToArray();
        var keys = await ScanKeysAsync(provider, prefix);
        Assert.Equal(
            ordered.Length,
            keys.Count(key => key.EndsWith(":authorityPayload", StringComparison.Ordinal))
        );
        for (var index = 0; index < ordered.Length; index++)
        {
            var staged = Assert.IsType<ZLinkStoreReadResult.Found>(
                await provider.ReadAsync(
                    new ZLinkStoreKey(
                        $"{InventoryPrefix(prefix)}participant:{index}:authorityPayload"
                    )
                )
            );
            Assert.Equal(expectedLength, staged.Value.Bytes.Length);
            Assert.Equal(ordered[index].AuthorityPayload.ToArray(), staged.Value.Bytes.ToArray());
        }
    }

    private static void AssertCommittedActorPayload(
        ZLinkAggregateParticipant participant,
        ZLinkAuthoritySnapshot authority,
        ZLinkMeshNodeDescriptor target,
        ZLinkLocationOwnerToken targetOwner
    )
    {
        Assert.True(
            ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                participant.AuthorityPayload.Span,
                out var source
            )
        );
        var expected = ZLinkActorAuthorityPayloadCodec.Encode(
            source with
            {
                OwnerId = targetOwner.OwnerId,
                OwnerLeaseGeneration = (ulong)targetOwner.LeaseGeneration,
                MeshName = target.MeshName,
                NodeRid = target.Rid,
                NodeGeneration = target.LifecycleGeneration,
            }
        );
        Assert.Equal(expected, authority.Payload.ToArray());
    }

    private static byte[] SizedLegacyActorPayload(
        byte[] payload,
        ZLinkLocationOwnerToken owner,
        int length
    )
    {
        var publication = new ZLinkRelocationAuthorityPayload(
            "r",
            0,
            Guid.NewGuid(),
            1,
            new byte[32],
            owner.OwnerId,
            owner.LeaseGeneration,
            payload
        );
        var referenceLength =
            length - ZLinkRelocationAuthorityPayloadCodec.Encode(publication).Length + 1;
        return ZLinkRelocationAuthorityPayloadCodec.Encode(
            publication with
            {
                Reference = new string('r', referenceLength),
            }
        );
    }

    private static void SetJsonString(JsonObject json, string propertyName, string value)
    {
        var key = json.First(pair =>
            string.Equals(pair.Key, propertyName, StringComparison.OrdinalIgnoreCase)
        ).Key;
        json[key] = value;
    }

    private static void SetJsonNumber(JsonObject json, string propertyName, long value)
    {
        var key = json.First(pair =>
            string.Equals(pair.Key, propertyName, StringComparison.OrdinalIgnoreCase)
        ).Key;
        json[key] = value;
    }

    private static void SetJsonNumber(JsonObject json, string propertyName, ulong value)
    {
        var key = json.First(pair =>
            string.Equals(pair.Key, propertyName, StringComparison.OrdinalIgnoreCase)
        ).Key;
        json[key] = value;
    }

    private static ZLinkStoreKey AuthorityMetaKey(string actorId) =>
        ZLinkProviderLocationRepository.AuthorityMetaKey(
            ZLinkAuthorityKeyCodec.EncodeActor(actorId)
        );

    private static ZLinkStoreKey CapacityKey(
        ZLinkMeshNodeDescriptor descriptor,
        bool pending = false
    ) =>
        new(
            $"zlink:v12:capacity\0{descriptor.MeshName}\0{descriptor.Rid.ToHex()}\0actors\0{(pending ? "pending" : "active")}"
        );

    private static async ValueTask<ZLinkLocationOwnerToken> ClaimAsync(
        IZLinkLocationRepository repository,
        string ownerId,
        TimeSpan? leaseTtl = null
    ) =>
        Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await repository.ClaimOwnerLeaseAsync(ownerId, leaseTtl ?? TimeSpan.FromMinutes(2))
            )
            .Token;

    private static async ValueTask SeedCounterAsync(
        IZLinkLocationStore store,
        ZLinkStoreKey key,
        string value
    )
    {
        var existing = await store.ReadAsync(key);
        ZLinkStoreCondition condition = existing switch
        {
            ZLinkStoreReadResult.Missing => new ZLinkStoreCondition.Missing(key),
            ZLinkStoreReadResult.Found found => new ZLinkStoreCondition.Version(
                key,
                found.Value.Version
            ),
            _ => throw new InvalidOperationException(),
        };
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [condition],
                    [new ZLinkStoreMutation.Put(key, Encoding.UTF8.GetBytes(value), null)]
                )
            )
        );
    }

    private static async ValueTask<string> ReadCounterAsync(
        IZLinkLocationStore store,
        ZLinkStoreKey key
    )
    {
        var found = Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(key));
        return Encoding.UTF8.GetString(found.Value.Bytes.Span);
    }

    private static ZLinkMeshNodeDescriptor Descriptor(
        string node,
        ZLinkLocationOwnerToken owner,
        int actorLimit = 2048
    ) =>
        new(
            "play",
            RoutingId.From(node),
            1,
            1,
            $"tcp://127.0.0.1:{(node == "source" ? 7101 : 7102)}",
            new Dictionary<string, int>(StringComparer.Ordinal) { ["play"] = 100 },
            string.Empty,
            owner.OwnerId,
            owner.LeaseGeneration,
            default
        )
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            ObjectCapabilities =
            [
                new ZLinkObjectCapability(
                    ZLinkPlacementObjectKind.Actor,
                    "player",
                    ZLinkObjectMaintenancePolicyKind.Disabled,
                    false,
                    0
                ),
                new ZLinkObjectCapability(
                    ZLinkPlacementObjectKind.UserSpot,
                    "player",
                    ZLinkObjectMaintenancePolicyKind.Disabled,
                    false,
                    100
                ),
            ],
            Capacity = new ZLinkPlacementCapacity(
                new ZLinkPopulationCapacity(0, 0, actorLimit),
                new ZLinkPopulationCapacity(0, 0, 2048),
                [new ZLinkSpotTypeCapacity(ZLinkPlacementObjectKind.UserSpot, "player", 0, 0, 100)]
            ),
            EntrySpotId =
                $"play-entry-00000000-0000-4000-8000-{(node == "source" ? "000000000001" : "000000000002")}",
            State = ZLinkFrameworkRuntimeState.Serving,
        };

    private static ZLinkObjectReservationRequest Reservation(
        string actorId,
        ZLinkMeshNodeDescriptor descriptor,
        ZLinkLocationOwnerToken owner,
        ZLinkPlacementObjectKind objectKind = ZLinkPlacementObjectKind.Actor
    )
    {
        var intent = Encoding.UTF8.GetBytes($"create:{actorId}");
        return new ZLinkObjectReservationRequest(
            objectKind,
            objectKind == ZLinkPlacementObjectKind.Actor
                ? ZLinkAuthorityKeyCodec.EncodeActor(actorId)
                : ZLinkAuthorityKeyCodec.EncodeSpot(actorId),
            "player",
            objectKind == ZLinkPlacementObjectKind.InstanceSpot
                ? ReadOnlyMemory<byte>.Empty
                : intent,
            new ZLinkMeshNodeDescriptorKey(descriptor.MeshName, descriptor.Rid),
            descriptor.LifecycleGeneration,
            owner,
            new byte[] { 0x11 },
            objectKind == ZLinkPlacementObjectKind.Actor
                ? new ZLinkCapacityVector(1, 0, null)
                : new ZLinkCapacityVector(
                    0,
                    1,
                    new ZLinkSpotTypeCapacityDelta(objectKind, "player", 1)
                )
        )
        {
            ActivationRecovery =
                objectKind == ZLinkPlacementObjectKind.InstanceSpot
                    ? new($"inline:{actorId}", SHA256.HashData(intent), intent.Length)
                    : null,
        };
    }

    private static ZLinkAggregatePrepareRequest AggregateRequest(
        IReadOnlyList<ZLinkAggregateParticipant> participants,
        ZLinkMeshNodeDescriptor targetDescriptor,
        ZLinkLocationOwnerToken targetOwner
    ) =>
        new(
            Guid.NewGuid(),
            1,
            participants,
            SHA256.HashData([0x41, 0x47, 0x47]),
            new ZLinkMeshNodeDescriptorKey(targetDescriptor.MeshName, targetDescriptor.Rid),
            targetDescriptor.LifecycleGeneration,
            new ZLinkCapacityVector(participants.Count, 0, null),
            targetOwner
        );

    private static string AggregatePrefix(ZLinkAggregateFence fence) =>
        $"zlink:v11:aggregate:{fence.AggregateId:D}:" + fence.AggregateGeneration;

    private static string InventoryPrefix(string aggregateKey) =>
        aggregateKey.Replace(
            "zlink:v11:aggregate:",
            "zlink:v11:aggregate-inventory:",
            StringComparison.Ordinal
        ) + ":";

    private static async ValueTask<IReadOnlyList<string>> ScanKeysAsync(
        IZLinkLocationStore store,
        string prefix
    )
    {
        var keys = new List<string>();
        var aggregate =
            prefix.StartsWith(V11AggregatePrefix, StringComparison.Ordinal)
            && Guid.TryParseExact(prefix.Split(':').ElementAtOrDefault(3), "D", out _);
        var scanPrefix = aggregate ? InventoryPrefix(prefix) : prefix;
        ZLinkStoreScanCursor? cursor = null;
        do
        {
            var result = Assert.IsType<ZLinkStoreScanResult.Page>(
                await store.ScanAsync(new ZLinkStoreScanRequest(scanPrefix, cursor, 1000))
            );
            keys.AddRange(result.Value.Items.Select(pair => pair.Key.Value));
            cursor = result.Value.NextCursor;
        } while (cursor is not null);
        if (
            aggregate
            && await store.ReadAsync(new ZLinkStoreKey(prefix)) is ZLinkStoreReadResult.Found
        )
            keys.Add(prefix);
        return keys;
    }

    private sealed class InventoryDeleteConflictLocationStore(IZLinkLocationStore inner)
        : IZLinkLocationStore
    {
        internal int DeleteAttempts { get; private set; }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (
                request
                    .Mutations.OfType<ZLinkStoreMutation.Delete>()
                    .Any(mutation =>
                        mutation.Key.Value.StartsWith(
                            "zlink:v11:aggregate-inventory:",
                            StringComparison.Ordinal
                        )
                    )
            )
            {
                DeleteAttempts++;
                return ValueTask.FromResult<ZLinkStoreWriteResult>(
                    new ZLinkStoreWriteResult.Conflict(DateTimeOffset.UtcNow)
                );
            }
            return inner.WriteAsync(request, cancellationToken);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    private sealed class InventoryScanLimitLocationStore(IZLinkLocationStore inner)
        : IZLinkLocationStore
    {
        internal List<int> InventoryScanLimits { get; } = [];

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        ) => inner.WriteAsync(request, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (
                request.Prefix.StartsWith(
                    "zlink:v11:aggregate-inventory:",
                    StringComparison.Ordinal
                )
            )
                InventoryScanLimits.Add(request.Limit);
            return inner.ScanAsync(request, cancellationToken);
        }
    }

    private sealed class ApplyThenThrowLocationStore(IZLinkLocationStore inner)
        : IZLinkLocationStore
    {
        public bool ThrowAfterNextWrite { get; set; }
        public int SkipWritesBeforeThrow { get; set; }
        public bool BlockWritesAfterThrownResponse { get; set; }
        public bool BlockWrites { get; set; }
        public Func<ZLinkStoreWriteRequest, bool>? WriteToInterrupt { get; set; }
        public Func<ZLinkStoreWriteRequest, Task>? BeforeWrite { get; set; }
        public Action? AfterRead { get; set; }
        public Action? OnWriteInterrupted { get; init; }
        public int DeleteBatchCalls { get; private set; }
        private int _inventoryReadCount;
        public int AuthorityScanCalls { get; private set; }
        public int AuthorityRowsScanned { get; private set; }

        public int InventoryReadCount => Volatile.Read(ref _inventoryReadCount);

        public void ResetInventoryReadCount() => Volatile.Write(ref _inventoryReadCount, 0);

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (key.Value.StartsWith("zlink:v11:aggregate-inventory:", StringComparison.Ordinal))
                Interlocked.Increment(ref _inventoryReadCount);
            var result = await inner.ReadAsync(key, cancellationToken);
            AfterRead?.Invoke();
            return result;
        }

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (BlockWrites)
                throw new IOException("The provider is unavailable.");
            if (request.Mutations.Any(static mutation => mutation is ZLinkStoreMutation.Delete))
                DeleteBatchCalls++;
            if (BeforeWrite is not null)
                await BeforeWrite(request);
            var result = await inner.WriteAsync(request, cancellationToken);
            if (ThrowAfterNextWrite && (WriteToInterrupt?.Invoke(request) ?? true))
            {
                if (SkipWritesBeforeThrow > 0)
                {
                    SkipWritesBeforeThrow--;
                    return result;
                }
                ThrowAfterNextWrite = false;
                BlockWrites = BlockWritesAfterThrownResponse;
                OnWriteInterrupted?.Invoke();
                throw new IOException("The provider response was lost.");
            }
            return result;
        }

        public async ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var result = await inner.ScanAsync(request, cancellationToken);
            if (request.Prefix == "authority\0")
            {
                AuthorityScanCalls++;
                if (result is ZLinkStoreScanResult.Page page)
                    AuthorityRowsScanned += page.Value.Items.Count;
            }
            return result;
        }
    }

    private enum DescriptorConflictMutation
    {
        Heartbeat,
        RenewPredecessorLease,
        ReplaceOwner,
        ReplaceRow,
        DeleteRow,
        RegressRevision,
    }

    private sealed class DescriptorCasConflictLocationStore(
        IZLinkLocationStore inner,
        DescriptorConflictMutation mutation,
        bool repeatMutation = false,
        string? renewedPredecessorOwnerId = null,
        long? renewedPredecessorGeneration = null
    ) : IZLinkLocationStore
    {
        private bool _armed;
        private bool _mutated;
        private TaskCompletionSource _nextDescriptorWriteAttempt = NewCompletion();

        public int DescriptorWriteAttempts { get; private set; }

        public void Arm() => _armed = true;

        public void ArmNextDescriptorWriteAttempt() =>
            Interlocked.Exchange(ref _nextDescriptorWriteAttempt, NewCompletion());

        public Task WaitForNextDescriptorWriteAttemptAsync() =>
            Volatile.Read(ref _nextDescriptorWriteAttempt).Task.WaitAsync(TimeSpan.FromSeconds(5));

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var descriptorPut = request
                .Mutations.OfType<ZLinkStoreMutation.Put>()
                .SingleOrDefault(static put =>
                    put.Key.Value.StartsWith("mesh-node\0", StringComparison.Ordinal)
                );
            if (!_armed || descriptorPut is null)
                return await inner.WriteAsync(request, cancellationToken);

            RecordDescriptorWriteAttempt();
            if (repeatMutation || !_mutated)
            {
                _mutated = true;
                await MutatePredecessorAsync(request, descriptorPut, cancellationToken);
            }
            return await inner.WriteAsync(request, cancellationToken);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);

        private async ValueTask MutatePredecessorAsync(
            ZLinkStoreWriteRequest request,
            ZLinkStoreMutation.Put descriptorPut,
            CancellationToken cancellationToken
        )
        {
            var ownerCondition = request
                .Conditions.OfType<ZLinkStoreCondition.Value>()
                .Single(static condition =>
                    condition.Key.Value.StartsWith("owner-lease\0", StringComparison.Ordinal)
                );
            var owner = Assert.IsType<ZLinkStoreReadResult.Found>(
                await inner.ReadAsync(ownerCondition.Key, cancellationToken)
            );
            var retention = owner.Value.ExpiresAt is { } expiresAt
                ? expiresAt - owner.Value.StoreNow
                : throw new InvalidOperationException();

            switch (mutation)
            {
                case DescriptorConflictMutation.Heartbeat:
                    await ApplyAsync(
                        new ZLinkStoreCondition.Version(ownerCondition.Key, owner.Value.Version),
                        new ZLinkStoreMutation.Put(
                            ownerCondition.Key,
                            owner.Value.Bytes,
                            retention
                        ),
                        cancellationToken
                    );
                    break;
                case DescriptorConflictMutation.RenewPredecessorLease:
                    var predecessorOwnerId =
                        renewedPredecessorOwnerId
                        ?? throw new InvalidOperationException(
                            "A predecessor owner id is required for the lease renewal mutation."
                        );
                    var predecessorGeneration =
                        renewedPredecessorGeneration
                        ?? throw new InvalidOperationException(
                            "A predecessor generation is required for the lease renewal mutation."
                        );
                    var predecessorLeaseKey = ZLinkProviderLocationRepository.OwnerKey(
                        predecessorOwnerId
                    );
                    var predecessorLease = Assert.IsType<ZLinkStoreReadResult.Found>(
                        await inner.ReadAsync(predecessorLeaseKey, cancellationToken)
                    );
                    var predecessorRetention = predecessorLease.Value.ExpiresAt is { } expiry
                        ? expiry - predecessorLease.Value.StoreNow
                        : throw new InvalidOperationException();
                    await ApplyAsync(
                        new ZLinkStoreCondition.Version(
                            predecessorLeaseKey,
                            predecessorLease.Value.Version
                        ),
                        new ZLinkStoreMutation.Put(
                            predecessorLeaseKey,
                            ZLinkProviderLocationRepository.EncodeOwnerLeaseRecordForGoldenTest(
                                predecessorOwnerId,
                                predecessorGeneration
                            ),
                            predecessorRetention
                        ),
                        cancellationToken
                    );
                    break;
                case DescriptorConflictMutation.ReplaceOwner:
                    await ApplyAsync(
                        new ZLinkStoreCondition.Version(ownerCondition.Key, owner.Value.Version),
                        new ZLinkStoreMutation.Put(
                            ownerCondition.Key,
                            ZLinkProviderLocationRepository.EncodeOwnerLeaseRecordForGoldenTest(
                                "replacement-owner",
                                999
                            ),
                            retention
                        ),
                        cancellationToken
                    );
                    break;
                case DescriptorConflictMutation.DeleteRow:
                    var deleted = Assert.IsType<ZLinkStoreReadResult.Found>(
                        await inner.ReadAsync(descriptorPut.Key, cancellationToken)
                    );
                    await ApplyAsync(
                        new ZLinkStoreCondition.Version(descriptorPut.Key, deleted.Value.Version),
                        new ZLinkStoreMutation.Delete(descriptorPut.Key),
                        cancellationToken
                    );
                    break;
                case DescriptorConflictMutation.ReplaceRow:
                    var replaced = Assert.IsType<ZLinkStoreReadResult.Found>(
                        await inner.ReadAsync(descriptorPut.Key, cancellationToken)
                    );
                    var replacement =
                        JsonNode.Parse(replaced.Value.Bytes.Span)
                        ?? throw new InvalidDataException();
                    replacement["descriptor"]!["endpoint"] = "tcp://127.0.0.1:7999";
                    await ApplyAsync(
                        new ZLinkStoreCondition.Version(descriptorPut.Key, replaced.Value.Version),
                        new ZLinkStoreMutation.Put(
                            descriptorPut.Key,
                            Encoding.UTF8.GetBytes(replacement.ToJsonString()),
                            null
                        ),
                        cancellationToken
                    );
                    break;
                case DescriptorConflictMutation.RegressRevision:
                    var current = Assert.IsType<ZLinkStoreReadResult.Found>(
                        await inner.ReadAsync(descriptorPut.Key, cancellationToken)
                    );
                    var row =
                        JsonNode.Parse(current.Value.Bytes.Span)
                        ?? throw new InvalidDataException();
                    row["descriptorRevision"] = "1";
                    row["descriptor"]!["descriptorRevision"] = "1";
                    await ApplyAsync(
                        new ZLinkStoreCondition.Version(descriptorPut.Key, current.Value.Version),
                        new ZLinkStoreMutation.Put(
                            descriptorPut.Key,
                            Encoding.UTF8.GetBytes(row.ToJsonString()),
                            null
                        ),
                        cancellationToken
                    );
                    break;
                default:
                    throw new ArgumentOutOfRangeException(nameof(mutation));
            }
        }

        private async ValueTask ApplyAsync(
            ZLinkStoreCondition condition,
            ZLinkStoreMutation mutation,
            CancellationToken cancellationToken
        )
        {
            Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await inner.WriteAsync(
                    new ZLinkStoreWriteRequest([condition], [mutation]),
                    cancellationToken
                )
            );
        }

        private void RecordDescriptorWriteAttempt()
        {
            DescriptorWriteAttempts++;
            Volatile.Read(ref _nextDescriptorWriteAttempt).TrySetResult();
        }

        private static TaskCompletionSource NewCompletion() =>
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class DelayedAuthorityReadLocationStore(
        IZLinkLocationStore inner,
        ZLinkStoreKey delayedKey
    ) : IZLinkLocationStore
    {
        private readonly TaskCompletionSource _readEntered = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource _releaseRead = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private int _armed = 1;

        internal Task ReadEntered => _readEntered.Task;

        internal void ReleaseRead() => _releaseRead.TrySetResult();

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (key == delayedKey && Interlocked.Exchange(ref _armed, 0) == 1)
            {
                _readEntered.TrySetResult();
                await _releaseRead.Task.WaitAsync(cancellationToken);
            }
            return await inner.ReadAsync(key, cancellationToken);
        }

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        ) => inner.WriteAsync(request, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    private sealed class ExpiredOwnerLeaseReadLocationStore(
        IZLinkLocationStore inner,
        ZLinkStoreKey ownerKey
    ) : IZLinkLocationStore
    {
        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            var read = await inner.ReadAsync(key, cancellationToken).ConfigureAwait(false);
            return key == ownerKey && read is ZLinkStoreReadResult.Found found
                ? new ZLinkStoreReadResult.Found(
                    found.Value with
                    {
                        ExpiresAt = found.Value.StoreNow,
                    }
                )
                : read;
        }

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        ) => inner.WriteAsync(request, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    private sealed class ExpireFirstSnapshotLocationStore(IZLinkLocationStore inner)
        : IZLinkLocationStore
    {
        private bool _firstPageReturned;
        private bool _expired;

        internal int ScanCalls { get; private set; }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        ) => inner.WriteAsync(request, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (!request.Prefix.StartsWith("mesh-node\0", StringComparison.Ordinal))
                return inner.ScanAsync(request, cancellationToken);
            ScanCalls++;
            if (_firstPageReturned && !_expired && request.Cursor is not null)
            {
                _expired = true;
                return ValueTask.FromResult<ZLinkStoreScanResult>(
                    new ZLinkStoreScanResult.Expired()
                );
            }

            if (!_firstPageReturned && request.Cursor is null)
                _firstPageReturned = true;
            return inner.ScanAsync(request with { Limit = 1 }, cancellationToken);
        }
    }

    private sealed class CancelAfterFirstAggregateFenceStore(IZLinkLocationStore inner)
        : IZLinkLocationStore
    {
        private int _failed;

        internal Guid FailAggregateId { get; set; }

        internal CancellationTokenSource? CallerCancellation { get; set; }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var result = await inner.WriteAsync(request, cancellationToken);
            if (
                FailAggregateId != Guid.Empty
                && Volatile.Read(ref _failed) == 0
                && request.Mutations.OfType<ZLinkStoreMutation.Put>().Any(ContainsAggregateFence)
                && Interlocked.Exchange(ref _failed, 1) == 0
            )
            {
                CallerCancellation?.Cancel();
                throw new OperationCanceledException(
                    CallerCancellation?.Token ?? new CancellationToken(canceled: true)
                );
            }
            return result;
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);

        private bool ContainsAggregateFence(ZLinkStoreMutation.Put put)
        {
            return put.Key.Value.StartsWith("authority\0", StringComparison.Ordinal);
        }
    }

    private sealed class CancelAfterAggregateClaimStore(IZLinkLocationStore inner)
        : IZLinkLocationStore
    {
        private int _cancelled;

        internal Guid FailAggregateId { get; set; }

        internal CancellationTokenSource? CallerCancellation { get; set; }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var result = await inner.WriteAsync(request, cancellationToken);
            var aggregateRoot = $"zlink:v11:aggregate:{FailAggregateId:D}:1";
            if (
                FailAggregateId != Guid.Empty
                && Volatile.Read(ref _cancelled) == 0
                && request
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .Any(put =>
                        string.Equals(put.Key.Value, aggregateRoot, StringComparison.Ordinal)
                    )
                && Interlocked.Exchange(ref _cancelled, 1) == 0
            )
                CallerCancellation?.Cancel();
            return result;
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    private sealed class ConcurrencyTrackingLocationStore(IZLinkLocationStore inner)
        : IZLinkLocationStore
    {
        private int _activeReads;
        private int _activeWrites;
        private int _maximumConcurrentReads;
        private int _maximumConcurrentWrites;

        public int MaximumConcurrentReads => Volatile.Read(ref _maximumConcurrentReads);

        public int MaximumConcurrentWrites => Volatile.Read(ref _maximumConcurrentWrites);

        public void Reset()
        {
            Volatile.Write(ref _maximumConcurrentReads, 0);
            Volatile.Write(ref _maximumConcurrentWrites, 0);
        }

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            var active = Interlocked.Increment(ref _activeReads);
            UpdateMaximum(ref _maximumConcurrentReads, active);
            try
            {
                await Task.Delay(2, cancellationToken);
                return await inner.ReadAsync(key, cancellationToken);
            }
            finally
            {
                Interlocked.Decrement(ref _activeReads);
            }
        }

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var active = Interlocked.Increment(ref _activeWrites);
            UpdateMaximum(ref _maximumConcurrentWrites, active);
            try
            {
                await Task.Delay(2, cancellationToken);
                return await inner.WriteAsync(request, cancellationToken);
            }
            finally
            {
                Interlocked.Decrement(ref _activeWrites);
            }
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);

        private static void UpdateMaximum(ref int maximum, int value)
        {
            var observed = Volatile.Read(ref maximum);
            while (observed < value)
            {
                var prior = Interlocked.CompareExchange(ref maximum, value, observed);
                if (prior == observed)
                    return;
                observed = prior;
            }
        }
    }

    private sealed class AggregateCommitConflictLocationStore(IZLinkLocationStore inner)
        : IZLinkLocationStore
    {
        public int RemainingCommitConflicts { get; set; }

        public TimeSpan CommitConflictLatency { get; set; }

        public int AggregateCommitAttempts { get; private set; }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (
                request
                    .Mutations.OfType<ZLinkStoreMutation.Put>()
                    .Any(static put =>
                        put.Key.Value.StartsWith("zlink:v11:aggregate:", StringComparison.Ordinal)
                        && !put.Key.Value.Contains(":participant:", StringComparison.Ordinal)
                        && Encoding
                            .UTF8.GetString(put.Bytes.Span)
                            .Contains("\"state\":\"committed\"", StringComparison.Ordinal)
                    )
                && request.Mutations.Any(static mutation => mutation is ZLinkStoreMutation.Add)
            )
            {
                AggregateCommitAttempts++;
                if (RemainingCommitConflicts > 0)
                {
                    RemainingCommitConflicts--;
                    if (CommitConflictLatency > TimeSpan.Zero)
                        await Task.Delay(CommitConflictLatency, cancellationToken);
                    return new ZLinkStoreWriteResult.Conflict(DateTimeOffset.UtcNow);
                }
            }
            return await inner.WriteAsync(request, cancellationToken);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    private sealed class DeleteCapacityContentionStore(IZLinkLocationStore inner)
        : IZLinkLocationStore
    {
        public int RemainingConflicts { get; set; }
        public int DeleteAttempts { get; private set; }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (
                request
                    .Mutations.OfType<ZLinkStoreMutation.Delete>()
                    .Any(delete =>
                        delete.Key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                    )
            )
            {
                DeleteAttempts++;
                if (RemainingConflicts > 0)
                {
                    RemainingConflicts--;
                    return new ZLinkStoreWriteResult.Conflict(DateTimeOffset.UtcNow);
                }
            }
            return await inner.WriteAsync(request, cancellationToken);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    private sealed class AuthorityAllocationConflictOnceLocationStore(IZLinkLocationStore inner)
        : IZLinkLocationStore
    {
        public bool ConflictNextAuthorityMove { get; set; }

        public int AuthorityMoveAttempts { get; private set; }

        public void ResetAuthorityMoveAttempts() => AuthorityMoveAttempts = 0;

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var hasAuthorityPut = request
                .Mutations.OfType<ZLinkStoreMutation.Put>()
                .Any(static put =>
                    put.Key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                );
            var hasCapacityAdd = request.Mutations.Any(static mutation =>
                mutation is ZLinkStoreMutation.Add
            );
            if (hasAuthorityPut && hasCapacityAdd)
            {
                AuthorityMoveAttempts++;
                if (ConflictNextAuthorityMove)
                {
                    ConflictNextAuthorityMove = false;
                    return ValueTask.FromResult<ZLinkStoreWriteResult>(
                        new ZLinkStoreWriteResult.Conflict(DateTimeOffset.UtcNow)
                    );
                }
            }
            return inner.WriteAsync(request, cancellationToken);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    private sealed class InspectAuthorityBatchLocationStore(IZLinkLocationStore inner)
        : IZLinkLocationStore
    {
        public Func<ZLinkStoreWriteRequest, Task>? Inspect { get; set; }
        public Func<ZLinkStoreKey, CancellationToken, Task>? BeforeRead { get; set; }
        public Func<ZLinkStoreScanRequest, Task<ZLinkStoreScanResult>>? ScanOverride { get; set; }

        public ValueTask<ZLinkStoreScanResult> InnerScanAsync(ZLinkStoreScanRequest request) =>
            inner.ScanAsync(request);

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (BeforeRead is { } beforeRead)
                await beforeRead(key, cancellationToken);
            return await inner.ReadAsync(key, cancellationToken);
        }

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (Inspect is { } inspect)
                await inspect(request);
            return await inner.WriteAsync(request, cancellationToken);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) =>
            ScanOverride is { } scan
                ? new ValueTask<ZLinkStoreScanResult>(scan(request))
                : inner.ScanAsync(request, cancellationToken);
    }

    private sealed class FixedRidTrackingLocationStore(
        IZLinkLocationStore inner,
        ZLinkStoreKey descriptorKey
    ) : IZLinkLocationStore
    {
        private readonly TaskCompletionSource _descriptorWritten = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource _secondDescriptorWritten = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private int _descriptorWriteCount;

        internal Task DescriptorWritten => _descriptorWritten.Task;
        internal Task SecondDescriptorWritten => _secondDescriptorWritten.Task;
        internal int DescriptorWriteCount => Volatile.Read(ref _descriptorWriteCount);

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var writesDescriptor = request
                .Mutations.OfType<ZLinkStoreMutation.Put>()
                .Any(mutation => mutation.Key == descriptorKey);
            var result = await inner.WriteAsync(request, cancellationToken);
            if (writesDescriptor && result is ZLinkStoreWriteResult.Applied)
            {
                var count = Interlocked.Increment(ref _descriptorWriteCount);
                _descriptorWritten.TrySetResult();
                if (count == 2)
                    _secondDescriptorWritten.TrySetResult();
            }
            return result;
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }
}
