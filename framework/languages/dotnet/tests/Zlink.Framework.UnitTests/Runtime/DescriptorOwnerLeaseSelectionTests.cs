using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    //  Long enough that a join which keeps re-running the reservation ends on
    //  the deadline, short enough that such a regression costs seconds.
    private static readonly TimeSpan JoinDecisionRequestTimeout = TimeSpan.FromSeconds(5);

    private static readonly TimeSpan JoinDecisionBudget = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan OwnerLeaseObservationTimeout = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task ColdActivation_ExcludesExpiredDescriptorAndSelectsLiveOwner()
    {
        var time = new ManualTimeProvider();
        var requestTime = new ControllableTimeProvider();
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            includeActorFactory: false,
            includeInstanceSpotRoute: true,
            instanceSpotType: typeof(RecoveryColdSpot),
            relocationStore: new InMemoryRelocationStore(),
            locationTimeProvider: time,
            joinTimeProvider: requestTime
        );
        try
        {
            var store = RequireLocationStore(runtime);
            _ = await PublishCandidateAsync(
                runtime,
                "expired-cold-owner",
                RoutingId.From("expired-cold-node"),
                TimeSpan.FromSeconds(1),
                placementWeight: 10_000
            );
            time.Advance(TimeSpan.FromSeconds(2));
            requestTime.AdjustUtc(TimeSpan.FromSeconds(2));

            await RequestInstanceReadyAsync(runtime, "cold-expired-owner");

            var authority = await ReadAuthorityAsync(
                store,
                ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("cold-expired-owner")
            );
            Assert.Equal(
                runtime.Services.GetRequiredService<ZLinkLocationRuntime>().OwnerToken.OwnerId,
                authority.OwnerId
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public Task ColdActivation_SelectsLiveOwnerDescriptor() =>
        SelectLiveOwnerDescriptorAsync(asynchronousStore: false);

    private async Task SelectLiveOwnerDescriptorAsync(bool asynchronousStore)
    {
        using var flow = CreateOwnerLeaseFlowListener();
        var time = new ManualTimeProvider();
        var requestTime = new ControllableTimeProvider();
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            messageFlowMode: flow is null
                ? null
                : Zlink.Framework.Contracts.Dispatch.ZLinkDiagnosticsLevel.Normal,
            includeActorFactory: false,
            includeInstanceSpotRoute: true,
            instanceSpotType: typeof(RecoveryColdSpot),
            locationStoreWrapper: asynchronousStore
                ? inner => new AsynchronousLocationStore(inner)
                : null,
            relocationStore: new InMemoryRelocationStore(),
            locationTimeProvider: time,
            joinTimeProvider: requestTime
        );
        try
        {
            var store = RequireLocationStore(runtime);

            var deadline = requestTime.WaitForNextTimerAsync(
                runtime.Registration.DefaultRequestTimeout
            );
            await RequestInstanceReadyAsync(runtime, "cold-live-owner");
            await deadline.WaitAsync(TimeSpan.FromSeconds(1));
            Assert.Equal(0, requestTime.ActiveTimerCount);

            var authority = await ReadAuthorityAsync(
                store,
                ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("cold-live-owner")
            );
            Assert.Equal(
                runtime.Services.GetRequiredService<ZLinkLocationRuntime>().OwnerToken.OwnerId,
                authority.OwnerId
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ColdActivation_ConcurrentRuntimesReleaseLiveOwnerAuthority()
    {
        const int iterations = 25;
        const int concurrentRuntimes = 8;
        for (var iteration = 0; iteration < iterations; iteration++)
            await Task.WhenAll(
                Enumerable
                    .Range(0, concurrentRuntimes)
                    .Select(_ => SelectLiveOwnerDescriptorAsync(asynchronousStore: true))
            );
    }

    [Fact]
    public async Task ColdActivation_RetainsRuntimeOperationBeforeReadyPublication()
    {
        const string spotId = "held-ready-owner";
        AsynchronousLocationStore? store = null;
        var (runtime, _) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            includeActorFactory: false,
            includeInstanceSpotRoute: true,
            locationStoreWrapper: inner =>
                store = new AsynchronousLocationStore(
                    inner,
                    ZLinkProviderLocationRepository.AuthorityMetaKey(
                        ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
                    )
                ),
            relocationStore: new InMemoryRelocationStore()
        );
        Task? stop = null;
        try
        {
            await SendInstanceIntentAsync(runtime, spotId);
            await store!.ReadyWriteEntered.Task.WaitAsync(OwnerLeaseObservationTimeout);
            Assert.True(runtime.SnapshotOperationAdmissions().ActiveCount > 0);
            stop = runtime.StopAsync(CancellationToken.None).AsTask();
            Assert.False(stop.IsCompleted);
            Assert.False(store.AuthorityDeleteEntered.Task.IsCompleted);
        }
        finally
        {
            store!.ReleaseReadyWrite.TrySetResult();
            await (stop ?? runtime.StopAsync(CancellationToken.None).AsTask());
        }
    }

    [Fact]
    public async Task ColdActivation_RejectsDescriptorOwnerLeaseWithoutExpiry()
    {
        const string corruptOwnerId = "corrupt-cold-owner";
        var time = new ManualTimeProvider();
        ToggleMissingOwnerLeaseExpiryStore? corruptStore = null;
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            includeActorFactory: false,
            includeInstanceSpotRoute: true,
            locationStoreWrapper: inner =>
                corruptStore = new(inner, ZLinkProviderLocationRepository.OwnerKey(corruptOwnerId)),
            relocationStore: new InMemoryRelocationStore(),
            locationTimeProvider: time
        );
        try
        {
            _ = await PublishCandidateAsync(
                runtime,
                corruptOwnerId,
                RoutingId.From("corrupt-cold-node"),
                TimeSpan.FromMinutes(1),
                placementWeight: 10_000
            );
            corruptStore!.Enabled = true;

            var error = await Assert.ThrowsAsync<InvalidDataException>(() =>
                SendInstanceIntentAsync(runtime, "cold-corrupt-owner")
            );

            Assert.Equal("The Location Store owner lease record is invalid.", error.Message);
        }
        finally
        {
            if (corruptStore is not null)
                corruptStore.Enabled = false;
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task EntrySpotPlacement_ExcludesExpiredDescriptorAndSelectsLiveOwner()
    {
        var time = new ManualTimeProvider();
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            locationTimeProvider: time,
            entrySpotType: typeof(AcceptingProbeEntrySpot)
        );
        try
        {
            _ = await PublishCandidateAsync(
                runtime,
                "expired-entry-owner",
                RoutingId.From("expired-entry-node"),
                TimeSpan.FromSeconds(1),
                placementWeight: 10_000
            );
            time.Advance(TimeSpan.FromSeconds(2));
            var actor = RegisterProbeActor(runtime, actorRef);
            await using var sourceActivation = await AttachActorToUserSpotAsync(runtime, actor);

            var result = await runtime.JoinActorEntrySpotAsync(
                actor,
                ZLinkMessage.Empty,
                operationId: null,
                CancellationToken.None
            );

            Assert.IsType<ZLinkActorJoinResult.Accepted>(result);
            Assert.Equal(default, node.LastActorJoinTargetNodeRid);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task EntrySpotPlacement_RejectsDescriptorOwnerLeaseWithoutExpiry()
    {
        const string corruptOwnerId = "corrupt-entry-owner";
        var time = new ManualTimeProvider();
        ToggleMissingOwnerLeaseExpiryStore? corruptStore = null;
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            locationStoreWrapper: inner =>
                corruptStore = new(inner, ZLinkProviderLocationRepository.OwnerKey(corruptOwnerId)),
            locationTimeProvider: time
        );
        try
        {
            var store = RequireLocationStore(runtime);
            var local = await ReadLocalEntryDescriptorAsync(store, node.RoutingId);
            await RenewEntryDescriptorAsync(store, local with { PlacementWeight = 0 });
            await ObserveEntryDiscoveryAsync(runtime);
            _ = await PublishCandidateAsync(
                runtime,
                corruptOwnerId,
                RoutingId.From("corrupt-entry-node"),
                TimeSpan.FromMinutes(1),
                placementWeight: 10_000
            );
            corruptStore!.Enabled = true;
            var actor = RegisterProbeActor(runtime, actorRef);
            await using var sourceActivation = await AttachActorToUserSpotAsync(runtime, actor);

            var error = await Assert.ThrowsAsync<InvalidDataException>(async () =>
                await runtime.JoinActorEntrySpotAsync(
                    actor,
                    ZLinkMessage.Empty,
                    operationId: null,
                    CancellationToken.None
                )
            );

            Assert.Equal("The Location Store owner lease record is invalid.", error.Message);
        }
        finally
        {
            if (corruptStore is not null)
                corruptStore.Enabled = false;
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(ZLinkObjectRelocationRegistration.DisabledPolicy, false)]
    [InlineData(ZLinkObjectRelocationRegistration.DisabledPolicy, true)]
    [InlineData(ZLinkObjectRelocationRegistration.RecreatePolicy, false)]
    [InlineData(ZLinkObjectRelocationRegistration.RecreatePolicy, true)]
    [InlineData(ZLinkObjectRelocationRegistration.SnapshotPolicy, false)]
    [InlineData(ZLinkObjectRelocationRegistration.SnapshotPolicy, true)]
    public async Task EndedEmptyUserSpotGetOrCreateCreatesNewGeneration(
        byte policyKind,
        bool inMemory
    )
    {
        var ownerId = $"ended-empty-user-{policyKind}-{inMemory}";
        var oldNodeRid = RoutingId.From($"ended-empty-user-node-{policyKind}-{inMemory}");
        await using var fixture = await CreateReadyAuthorityFixtureAsync(
            ownerId,
            oldNodeRid,
            TimeSpan.FromSeconds(1),
            userSpot: true,
            userSpotRelocationPolicy: policyKind,
            inMemoryLocationStore: inMemory,
            userSpotType: typeof(CountingUserSpot),
            removeOldDescriptor: false
        );
        CountingUserSpot.Initializations.TryRemove(fixture.ObjectId, out _);
        fixture.Runtime.Registration.SpotNodes["entry"].SpotRelocations[fixture.StableType] =
            new ZLinkObjectRelocationRegistration(
                typeof(CountingUserSpot),
                new ZLinkObjectPlacementOptions(),
                policyKind,
                policyKind == ZLinkObjectRelocationRegistration.SnapshotPolicy
                    ? typeof(object)
                    : null,
                null
            );
        var before = await ReadAuthorityAsync(fixture.Store, fixture.AuthorityKey);
        fixture.Time.Advance(TimeSpan.FromSeconds(2));
        var waiting = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await fixture.Runtime.GetOrCreate(fixture.ObjectId, fixture.StableType).Async()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, waiting.Kind);
        Assert.Equal(
            before.StoreVersion,
            (await ReadAuthorityAsync(fixture.Store, fixture.AuthorityKey)).StoreVersion
        );
        Assert.Equal(
            1,
            Assert
                .Single(
                    await fixture.Store.ListAllMeshNodesAsync("entry", CancellationToken.None),
                    row => row.Rid == oldNodeRid
                )
                .Capacity.Spots.Active
        );
        Assert.Equal(0, CountingUserSpot.Initializations.GetValueOrDefault(fixture.ObjectId));

        await PassReleaseWaitAsync(fixture.Runtime, fixture.Time);
        var result = await fixture
            .Runtime.GetOrCreate(fixture.ObjectId, fixture.StableType)
            .Async();
        Assert.Equal(ZLinkSpotCreateState.Created, result.State);
        var after = await ReadAuthorityAsync(fixture.Store, fixture.AuthorityKey);
        Assert.True(after.ObjectGeneration > before.ObjectGeneration);
        Assert.NotEqual(before.OwnerId, after.OwnerId);
        Assert.Equal(1, CountingUserSpot.Initializations.GetValueOrDefault(fixture.ObjectId));
        Assert.Equal(
            0,
            Assert
                .Single(
                    await fixture.Store.ListAllMeshNodesAsync("entry", CancellationToken.None),
                    row => row.Rid == oldNodeRid
                )
                .Capacity.Spots.Active
        );
    }

    [Theory]
    [InlineData(ZLinkObjectRelocationRegistration.DisabledPolicy, false)]
    [InlineData(ZLinkObjectRelocationRegistration.DisabledPolicy, true)]
    [InlineData(ZLinkObjectRelocationRegistration.RecreatePolicy, false)]
    [InlineData(ZLinkObjectRelocationRegistration.RecreatePolicy, true)]
    [InlineData(ZLinkObjectRelocationRegistration.SnapshotPolicy, false)]
    [InlineData(ZLinkObjectRelocationRegistration.SnapshotPolicy, true)]
    public async Task EndedUserSpotGetOrCreateWithoutCandidateReleasesAuthorityAndCapacity(
        byte policyKind,
        bool inMemory
    )
    {
        var expectedPolicy = ExpectedMaintenancePolicy(policyKind);
        var ownerId = $"ended-no-candidate-spot-{policyKind}-{inMemory}";
        var oldNodeRid = RoutingId.From($"ended-no-candidate-spot-node-{policyKind}-{inMemory}");
        await using var fixture = await CreateReadyAuthorityFixtureAsync(
            ownerId,
            oldNodeRid,
            TimeSpan.FromSeconds(1),
            userSpot: true,
            userSpotRelocationPolicy: policyKind,
            inMemoryLocationStore: inMemory,
            userSpotType: typeof(CountingUserSpot),
            removeOldDescriptor: false
        );
        await AssertUserSpotCapabilityPolicyAsync(
            fixture.Store,
            oldNodeRid,
            fixture.StableType,
            expectedPolicy
        );
        CountingUserSpot.Initializations.TryRemove(fixture.ObjectId, out _);
        var local = Assert.Single(
            await fixture.Store.ListAllMeshNodesAsync("entry", CancellationToken.None),
            row => row.Rid == RoutingId.From("entry-node")
        );
        var localOwner = fixture
            .Runtime.Services.GetRequiredService<ZLinkLocationRuntime>()
            .OwnerToken;
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            await fixture.Store.RemoveMeshNodeAsync(
                new ZLinkMeshNodeDescriptorKey("entry", local.Rid),
                localOwner
            )
        );
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await fixture.Store.UpdateMeshNodeAsync(
                    local with
                    {
                        OwnerId = localOwner.OwnerId,
                        LeaseGeneration = localOwner.LeaseGeneration,
                        LifecycleGeneration = checked(local.LifecycleGeneration + 1),
                        DescriptorRevision = 1,
                        ObjectCapabilities = local
                            .ObjectCapabilities.Where(capability =>
                                capability.ObjectKind != ZLinkPlacementObjectKind.UserSpot
                            )
                            .ToArray(),
                        Capacity = local.Capacity with { SpotTypes = [] },
                    },
                    ZLinkLocationWriteIntent.NewClaim
                )
            ).Status
        );
        var before = await ReadAuthorityAsync(fixture.Store, fixture.AuthorityKey);
        fixture.Time.Advance(TimeSpan.FromSeconds(2));

        var waiting = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await fixture.Runtime.GetOrCreate(fixture.ObjectId, fixture.StableType).Async()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, waiting.Kind);
        Assert.Equal(
            before.StoreVersion,
            (await ReadAuthorityAsync(fixture.Store, fixture.AuthorityKey)).StoreVersion
        );
        Assert.Equal(
            1,
            Assert
                .Single(
                    await fixture.Store.ListAllMeshNodesAsync("entry", CancellationToken.None),
                    row => row.Rid == oldNodeRid
                )
                .Capacity.Spots.Active
        );
        Assert.Equal(0, CountingUserSpot.Initializations.GetValueOrDefault(fixture.ObjectId));

        await PassReleaseWaitAsync(fixture.Runtime, fixture.Time);

        var unavailable = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await fixture.Runtime.GetOrCreate(fixture.ObjectId, fixture.StableType).Async()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, unavailable.Kind);
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await fixture.Store.ReadAuthorityAsync(fixture.AuthorityKey)
        );
        Assert.Equal(
            0,
            Assert
                .Single(
                    await fixture.Store.ListAllMeshNodesAsync("entry", CancellationToken.None),
                    row => row.Rid == oldNodeRid
                )
                .Capacity.Spots.Active
        );
        Assert.Equal(0, CountingUserSpot.Initializations.GetValueOrDefault(fixture.ObjectId));
    }

    [Theory]
    [InlineData(ZLinkObjectRelocationRegistration.DisabledPolicy, false)]
    [InlineData(ZLinkObjectRelocationRegistration.DisabledPolicy, true)]
    [InlineData(ZLinkObjectRelocationRegistration.RecreatePolicy, false)]
    [InlineData(ZLinkObjectRelocationRegistration.RecreatePolicy, true)]
    [InlineData(ZLinkObjectRelocationRegistration.SnapshotPolicy, false)]
    [InlineData(ZLinkObjectRelocationRegistration.SnapshotPolicy, true)]
    public async Task EndedUserSpotGetOrCreateOccupyingLastSlotReleasesAndRecreates(
        byte policyKind,
        bool inMemory
    )
    {
        var expectedPolicy = ExpectedMaintenancePolicy(policyKind);
        var time = new ManualTimeProvider();
        var node = new CapturingSpotNode();
        var stableType = typeof(CountingUserSpot).FullName!;
        var spotId = $"last-slot-spot-{policyKind}-{inMemory}";
        var blockerSpotId = $"last-slot-blocker-spot-{policyKind}-{inMemory}";
        var oldNodeRid = RoutingId.From($"last-slot-old-spot-node-{policyKind}-{inMemory}");
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        var blockerKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(blockerSpotId);
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            includeActorFactory: false,
            userSpotType: typeof(CountingUserSpot),
            preseedActorOwnership: false,
            locationTimeProvider: time,
            joinTimeProvider: time,
            inMemoryLocationStore: inMemory,
            configureNode: registration =>
            {
                registration.SpotLimit = 1;
                registration.UserSpotFactoryOptions[typeof(CountingUserSpot)] =
                    registration.UserSpotFactoryOptions[typeof(CountingUserSpot)] with
                    {
                        StableTypeLimit = 1,
                    };
                registration.SpotRelocations[stableType] = registration.SpotRelocations[
                    stableType
                ] with
                {
                    PolicyKind = policyKind,
                    AdapterType =
                        policyKind == ZLinkObjectRelocationRegistration.SnapshotPolicy
                            ? typeof(object)
                            : null,
                };
            }
        );
        try
        {
            CountingUserSpot.Initializations.TryRemove(spotId, out _);
            runtime.Registration.SpotNodes["entry"].SpotRelocations[stableType] =
                new ZLinkObjectRelocationRegistration(
                    typeof(CountingUserSpot),
                    new ZLinkObjectPlacementOptions(),
                    policyKind,
                    policyKind == ZLinkObjectRelocationRegistration.SnapshotPolicy
                        ? typeof(object)
                        : null,
                    null
                );
            var store = RequireLocationStore(runtime);
            var oldOwner = await PublishCandidateAsync(
                runtime,
                $"last-slot-spot-old-{policyKind}-{inMemory}",
                oldNodeRid,
                TimeSpan.FromSeconds(1)
            );
            await AssertUserSpotCapabilityPolicyAsync(
                store,
                oldNodeRid,
                stableType,
                expectedPolicy
            );
            await AssertUserSpotCapabilityPolicyAsync(
                store,
                node.RoutingId,
                stableType,
                expectedPolicy
            );
            var oldReady = ZLinkUserSpotAuthorityPayloadCodec.Encode(
                new ZLinkUserSpotAuthorityPayload(
                    ZLinkUserSpotAuthorityState.Ready,
                    stableType,
                    spotId,
                    oldOwner.OwnerId,
                    checked((ulong)oldOwner.LeaseGeneration),
                    "entry",
                    oldNodeRid,
                    1
                )
            );
            await ReserveAndCommitLocalAuthorityAsync(
                store,
                key,
                ZLinkPlacementObjectKind.UserSpot,
                stableType,
                oldNodeRid,
                oldOwner,
                oldReady,
                new ZLinkCapacityVector(
                    0,
                    1,
                    new ZLinkSpotTypeCapacityDelta(ZLinkPlacementObjectKind.UserSpot, stableType, 1)
                )
            );
            var before = await ReadAuthorityAsync(store, key);
            var local = Assert.Single(
                await store.ListAllMeshNodesAsync("entry", CancellationToken.None),
                row => row.Rid == node.RoutingId
            );
            var runtimeOwner = runtime
                .Services.GetRequiredService<ZLinkLocationRuntime>()
                .OwnerToken;
            var blockerReady = ZLinkUserSpotAuthorityPayloadCodec.Encode(
                new ZLinkUserSpotAuthorityPayload(
                    ZLinkUserSpotAuthorityState.Ready,
                    stableType,
                    blockerSpotId,
                    runtimeOwner.OwnerId,
                    checked((ulong)runtimeOwner.LeaseGeneration),
                    "entry",
                    node.RoutingId,
                    local.LifecycleGeneration
                )
            );
            await ReserveAndCommitLocalAuthorityAsync(
                store,
                blockerKey,
                ZLinkPlacementObjectKind.UserSpot,
                stableType,
                node.RoutingId,
                runtimeOwner,
                blockerReady,
                new ZLinkCapacityVector(
                    0,
                    1,
                    new ZLinkSpotTypeCapacityDelta(ZLinkPlacementObjectKind.UserSpot, stableType, 1)
                )
            );
            time.Advance(TimeSpan.FromSeconds(2));

            var waiting = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.GetOrCreate(spotId, stableType).Async()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, waiting.Kind);
            Assert.Equal(before.StoreVersion, (await ReadAuthorityAsync(store, key)).StoreVersion);
            Assert.Equal(
                1,
                Assert
                    .Single(
                        await store.ListAllMeshNodesAsync("entry", CancellationToken.None),
                        row => row.Rid == oldNodeRid
                    )
                    .Capacity.Spots.Active
            );
            Assert.Equal(0, CountingUserSpot.Initializations.GetValueOrDefault(spotId));

            await PassReleaseWaitAsync(runtime, time);

            var full = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.GetOrCreate(spotId, stableType).Async()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, full.Kind);
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(await store.ReadAuthorityAsync(key));
            Assert.Equal(
                0,
                Assert
                    .Single(
                        await store.ListAllMeshNodesAsync("entry", CancellationToken.None),
                        row => row.Rid == oldNodeRid
                    )
                    .Capacity.Spots.Active
            );
            Assert.Equal(0, CountingUserSpot.Initializations.GetValueOrDefault(spotId));

            var blocker = await ReadAuthorityAsync(store, blockerKey);
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
                await store.CompareExchangeAuthorityAsync(
                    blockerKey,
                    blocker.StoreVersion,
                    new ZLinkAuthorityMutation.Delete()
                )
            );
            var created = await runtime.GetOrCreate(spotId, stableType).Async();
            Assert.Equal(ZLinkSpotCreateState.Created, created.State);
            var after = await ReadAuthorityAsync(store, key);
            Assert.True(after.ObjectGeneration > before.ObjectGeneration);
            Assert.NotEqual(before.OwnerId, after.OwnerId);
            Assert.Equal(1, CountingUserSpot.Initializations.GetValueOrDefault(spotId));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(ZLinkObjectRelocationRegistration.DisabledPolicy, false)]
    [InlineData(ZLinkObjectRelocationRegistration.DisabledPolicy, true)]
    [InlineData(ZLinkObjectRelocationRegistration.RecreatePolicy, false)]
    [InlineData(ZLinkObjectRelocationRegistration.RecreatePolicy, true)]
    [InlineData(ZLinkObjectRelocationRegistration.SnapshotPolicy, false)]
    [InlineData(ZLinkObjectRelocationRegistration.SnapshotPolicy, true)]
    public async Task EndedPerActorUserSpotGetOrCreateReleasesMemberAndAllowsActorRecreation(
        byte policyKind,
        bool inMemory
    )
    {
        var time = new ManualTimeProvider();
        var node = new CapturingSpotNode
        {
            ActorLookupResult = new ZLinkBackendActorRef(
                RoutingId.From("actor-node"),
                "actor-a",
                1
            ),
        };
        var stableType = typeof(CountingUserSpot).FullName!;
        var spotId = $"ended-per-actor-spot-{policyKind}-{inMemory}";
        var memberActorId = $"ended-per-actor-member-{policyKind}-{inMemory}";
        var oldNodeRid = RoutingId.From($"ended-per-actor-node-{policyKind}-{inMemory}");
        var spotKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        var memberKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(memberActorId);
        var actorFactoryCalls = 0;
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            entrySpotType: typeof(AcceptingProbeEntrySpot),
            includeActorFactory: true,
            userSpotType: typeof(CountingUserSpot),
            userSpotExecutionMode: ZLinkUserSpotExecutionMode.PerActor,
            preseedActorOwnership: false,
            locationTimeProvider: time,
            joinTimeProvider: time,
            inMemoryLocationStore: inMemory,
            onActorFactory: _ => Interlocked.Increment(ref actorFactoryCalls),
            configureNode: registration =>
            {
                registration.SpotRelocations[stableType] = registration.SpotRelocations[
                    stableType
                ] with
                {
                    PolicyKind = policyKind,
                    AdapterType =
                        policyKind == ZLinkObjectRelocationRegistration.SnapshotPolicy
                            ? typeof(object)
                            : null,
                };
            }
        );
        try
        {
            CountingUserSpot.Initializations.TryRemove(spotId, out _);
            runtime.Registration.SpotNodes["entry"].SpotRelocations[stableType] =
                new ZLinkObjectRelocationRegistration(
                    typeof(CountingUserSpot),
                    new ZLinkObjectPlacementOptions(),
                    policyKind,
                    policyKind == ZLinkObjectRelocationRegistration.SnapshotPolicy
                        ? typeof(object)
                        : null,
                    null
                );
            var store = RequireLocationStore(runtime);
            var oldOwner = await PublishCandidateAsync(
                runtime,
                $"ended-per-actor-owner-{policyKind}-{inMemory}",
                oldNodeRid,
                TimeSpan.FromSeconds(1),
                actorType: "probe"
            );
            var spotPayload = ZLinkUserSpotAuthorityPayloadCodec.Encode(
                new ZLinkUserSpotAuthorityPayload(
                    ZLinkUserSpotAuthorityState.Ready,
                    stableType,
                    spotId,
                    oldOwner.OwnerId,
                    checked((ulong)oldOwner.LeaseGeneration),
                    "entry",
                    oldNodeRid,
                    1
                )
            );
            await ReserveAndCommitLocalAuthorityAsync(
                store,
                spotKey,
                ZLinkPlacementObjectKind.UserSpot,
                stableType,
                oldNodeRid,
                oldOwner,
                spotPayload,
                new ZLinkCapacityVector(
                    0,
                    1,
                    new ZLinkSpotTypeCapacityDelta(ZLinkPlacementObjectKind.UserSpot, stableType, 1)
                )
            );
            var beforeSpot = await ReadAuthorityAsync(store, spotKey);
            var memberPayload = ZLinkActorAuthorityPayloadCodec.Encode(
                new ZLinkActorAuthorityPayload(
                    ZLinkActorAuthorityState.Ready,
                    "probe",
                    memberActorId,
                    spotId,
                    beforeSpot.ObjectGeneration,
                    ZLinkSpotKind.User,
                    oldOwner.OwnerId,
                    checked((ulong)oldOwner.LeaseGeneration),
                    "entry",
                    oldNodeRid,
                    1
                )
            );
            await ReserveAndCommitLocalAuthorityAsync(
                store,
                memberKey,
                ZLinkPlacementObjectKind.Actor,
                "probe",
                oldNodeRid,
                oldOwner,
                memberPayload,
                new ZLinkCapacityVector(1, 0, null)
            );
            var beforeMember = await ReadAuthorityAsync(store, memberKey);
            time.Advance(TimeSpan.FromSeconds(2));

            var waiting = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.GetOrCreate(spotId, stableType).Async()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, waiting.Kind);
            Assert.Equal(
                beforeSpot.StoreVersion,
                (await ReadAuthorityAsync(store, spotKey)).StoreVersion
            );
            Assert.Equal(
                beforeMember.StoreVersion,
                (await ReadAuthorityAsync(store, memberKey)).StoreVersion
            );
            Assert.Equal(0, CountingUserSpot.Initializations.GetValueOrDefault(spotId));
            Assert.Equal(0, actorFactoryCalls);

            await PassReleaseWaitAsync(runtime, time);

            var recreatedSpot = await runtime.GetOrCreate(spotId, stableType).Async();
            Assert.Equal(ZLinkSpotCreateState.Created, recreatedSpot.State);
            var afterSpot = await ReadAuthorityAsync(store, spotKey);
            Assert.True(afterSpot.ObjectGeneration > beforeSpot.ObjectGeneration);
            Assert.NotEqual(beforeSpot.OwnerId, afterSpot.OwnerId);
            Assert.Equal(1, CountingUserSpot.Initializations.GetValueOrDefault(spotId));
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                await store.ReadAuthorityAsync(memberKey)
            );
            var oldNode = Assert.Single(
                await store.ListAllMeshNodesAsync("entry", CancellationToken.None),
                row => row.Rid == oldNodeRid
            );
            Assert.Equal(0, oldNode.Capacity.Spots.Active);
            Assert.Equal(0, oldNode.Capacity.Actors.Active);

            node.ActorLookupResult = null;
            var manager = new ZLinkActorManagerService(runtime);
            var recreatedActor = Assert.IsType<ZLinkActorCreateResult.Created>(
                await manager.GetOrCreate(memberActorId, "probe").InMesh("entry").Async()
            );
            Assert.True(recreatedActor.Actor.ObjectGeneration > beforeMember.ObjectGeneration);
            var afterMember = await ReadAuthorityAsync(store, memberKey);
            Assert.NotEqual(beforeMember.OwnerId, afterMember.OwnerId);
            Assert.Equal(1, actorFactoryCalls);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task ReadyUserSpot_ExpiredOwnerIsUnavailableAndAuthorityRemains()
    {
        var fixture = await CreateReadyAuthorityFixtureAsync(
            "expired-ready-spot-owner",
            RoutingId.From("expired-ready-spot-node"),
            TimeSpan.FromSeconds(1),
            userSpot: true,
            userSpotRelocationPolicy: ZLinkObjectRelocationRegistration.RecreatePolicy
        );
        try
        {
            fixture.Time.Advance(TimeSpan.FromSeconds(2));

            //  The request timeout is long on purpose. A lost owner is a
            //  decision the join makes on the record it just read, so it must
            //  answer well before the deadline; a deadline-shaped Unavailable
            //  would mean the reservation is being re-run against a record
            //  that can never change.
            var started = Stopwatch.GetTimestamp();
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await fixture
                    .Runtime.GetOrCreate(fixture.ObjectId, fixture.StableType)
                    .Timeout(JoinDecisionRequestTimeout)
                    .Async()
            );
            var elapsed = Stopwatch.GetElapsedTime(started);

            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
            Assert.Equal("The Location owner lease release wait has not elapsed.", error.Message);
            Assert.Equal(ZLinkRetryAdvice.RetryAfterStateChange, error.RetryAdvice);
            Assert.True(
                elapsed < JoinDecisionBudget,
                $"The join consumed {elapsed} of the {JoinDecisionRequestTimeout} "
                    + "request timeout instead of deciding on the owner lease."
            );
            Assert.Equal(
                fixture.Owner.OwnerId,
                (await ReadAuthorityAsync(fixture.Store, fixture.AuthorityKey)).OwnerId
            );
        }
        finally
        {
            await fixture.DisposeAsync();
        }
    }

    [Fact]
    public async Task ReadyUserSpot_LiveOwnerReturnsExistingAuthority()
    {
        var fixture = await CreateReadyAuthorityFixtureAsync(
            "live-ready-spot-owner",
            RoutingId.From("live-ready-spot-node"),
            TimeSpan.FromMinutes(1),
            userSpot: true
        );
        try
        {
            var result = await fixture
                .Runtime.GetOrCreate(fixture.ObjectId, fixture.StableType)
                .Async();

            Assert.Equal(ZLinkSpotCreateState.Existing, result.State);
            Assert.Equal(fixture.ObjectId, result.Spot.SpotId);
        }
        finally
        {
            await fixture.DisposeAsync();
        }
    }

    [Fact]
    public async Task ReadyUserSpot_RejectsOwnerLeaseWithoutExpiry()
    {
        var fixture = await CreateReadyAuthorityFixtureAsync(
            "corrupt-ready-spot-owner",
            RoutingId.From("corrupt-ready-spot-node"),
            TimeSpan.FromMinutes(1),
            userSpot: true,
            corruptExpiry: true
        );
        try
        {
            var error = await Assert.ThrowsAsync<InvalidDataException>(async () =>
                await fixture.Runtime.GetOrCreate(fixture.ObjectId, fixture.StableType).Async()
            );

            Assert.Equal("The Location Store owner lease record is invalid.", error.Message);
        }
        finally
        {
            await fixture.DisposeAsync();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReadyActor_ExpiredOwnerWithDisabledPolicyCreatesNewIncarnation(
        bool factoryRegistrationOnly
    )
    {
        var fixture = await CreateReadyAuthorityFixtureAsync(
            "expired-ready-actor-owner",
            RoutingId.From("expired-ready-actor-node"),
            TimeSpan.FromSeconds(1),
            userSpot: false
        );
        try
        {
            if (factoryRegistrationOnly)
                fixture.Runtime.Registration.SpotNodes["entry"].ActorRelocations.Clear();
            var previous = await ReadAuthorityAsync(fixture.Store, fixture.AuthorityKey);
            fixture.Time.Advance(TimeSpan.FromSeconds(2));
            var manager = new ZLinkActorManagerService(fixture.Runtime);
            var waiting = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await manager
                    .GetOrCreate(fixture.ObjectId, fixture.StableType)
                    .InMesh("entry")
                    .Timeout(JoinDecisionRequestTimeout)
                    .Async()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, waiting.Kind);
            await PassReleaseWaitAsync(fixture.Runtime, fixture.Time);
            var wrongType = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await manager
                    .GetOrCreate(fixture.ObjectId, fixture.StableType + "-other")
                    .InMesh("entry")
                    .Timeout(JoinDecisionRequestTimeout)
                    .Async()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.TypeMismatch, wrongType.Kind);
            Assert.Equal(
                previous.StoreVersion,
                (await ReadAuthorityAsync(fixture.Store, fixture.AuthorityKey)).StoreVersion
            );
            // Location runtime §6.1 permits explicit creation after conditional release.
            var result = await manager
                .GetOrCreate(fixture.ObjectId, fixture.StableType)
                .InMesh("entry")
                .Timeout(JoinDecisionRequestTimeout)
                .Async();
            var created = Assert.IsType<ZLinkActorCreateResult.Created>(result);
            var current = await ReadAuthorityAsync(fixture.Store, fixture.AuthorityKey);
            Assert.True(created.Actor.ObjectGeneration > previous.ObjectGeneration);
            Assert.Equal(created.Actor.ObjectGeneration, current.ObjectGeneration);
            Assert.NotEqual(previous.OwnerId, current.OwnerId);
            Assert.NotEqual(previous.StoreVersion, current.StoreVersion);
        }
        finally
        {
            await fixture.DisposeAsync();
        }
    }

    [Fact]
    public async Task ReadyActor_LiveOwnerReturnsExistingAuthority()
    {
        var fixture = await CreateReadyAuthorityFixtureAsync(
            "live-ready-actor-owner",
            RoutingId.From("live-ready-actor-node"),
            TimeSpan.FromMinutes(1),
            userSpot: false
        );
        try
        {
            var manager = new ZLinkActorManagerService(fixture.Runtime);

            var result = await manager
                .GetOrCreate(fixture.ObjectId, fixture.StableType)
                .InMesh("entry")
                .Async();

            var existing = Assert.IsType<ZLinkActorCreateResult.Existing>(result);
            Assert.Equal(fixture.ObjectId, existing.Actor.ActorId);
        }
        finally
        {
            await fixture.DisposeAsync();
        }
    }

    [Fact]
    public async Task ReadyActor_RejectsOwnerLeaseWithoutExpiry()
    {
        var fixture = await CreateReadyAuthorityFixtureAsync(
            "corrupt-ready-actor-owner",
            RoutingId.From("corrupt-ready-actor-node"),
            TimeSpan.FromMinutes(1),
            userSpot: false,
            corruptExpiry: true
        );
        try
        {
            var manager = new ZLinkActorManagerService(fixture.Runtime);

            var error = await Assert.ThrowsAsync<InvalidDataException>(async () =>
                await manager
                    .GetOrCreate(fixture.ObjectId, fixture.StableType)
                    .InMesh("entry")
                    .Async()
            );

            Assert.Equal("The Location Store owner lease record is invalid.", error.Message);
        }
        finally
        {
            await fixture.DisposeAsync();
        }
    }

    [Fact]
    public Task ActorManager_ResponseLoss_ReturnsStoredCreationTerminal() =>
        AssertRemoteCreationTerminalReconciledAsync(responseLost: true);

    [Fact]
    public Task ActorManager_IncompleteResponse_ReturnsStoredCreationTerminal() =>
        AssertRemoteCreationTerminalReconciledAsync(responseLost: false);

    [Fact]
    public async Task ActorManager_LocalCompletionException_ReturnsStoredCreationTerminal()
    {
        ThrowAfterCreationCompleteStore? failingStore = null;
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            entrySpotType: typeof(AcceptingProbeEntrySpot),
            preseedActorOwnership: false,
            locationStoreWrapper: inner => failingStore = new(inner)
        );
        try
        {
            var store = RequireLocationStore(runtime);
            var local = Assert.Single(
                (await store.ListMeshNodesAsync("entry", new ZLinkPageRequest(100))).Items,
                descriptor => descriptor.Rid == node.RoutingId
            );
            Assert.Equal(
                ZLinkLocationWriteStatus.Stored,
                (
                    await store.UpdateMeshNodeAsync(
                        local with
                        {
                            DescriptorRevision = checked(local.DescriptorRevision + 1),
                            ObjectCapabilities =
                            [
                                .. local.ObjectCapabilities,
                                new ZLinkObjectCapability(
                                    ZLinkPlacementObjectKind.Actor,
                                    "probe",
                                    ZLinkObjectMaintenancePolicyKind.Disabled,
                                    false,
                                    0,
                                    EntryAccepted: true
                                ),
                            ],
                        },
                        ZLinkLocationWriteIntent.Renew
                    )
                ).Status
            );
            failingStore!.Enabled = true;
            var manager = new ZLinkActorManagerService(runtime);

            var result = await manager
                .GetOrCreate("local-completion-exception", "probe")
                .InMesh("entry")
                .Async();

            var created = Assert.IsType<ZLinkActorCreateResult.Created>(result);
            Assert.Equal("local-completion-exception", created.Actor.ActorId);
            Assert.True(failingStore.ThrewAfterCreationComplete);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private async Task AssertRemoteCreationTerminalReconciledAsync(bool responseLost)
    {
        const string actorId = "response-loss-actor";
        const string actorType = "response-loss-probe";
        var targetRid = RoutingId.From("response-loss-node");
        var node = new CapturingSpotNode();
        node.AdmittedMeshPeers.Add(
            new MeshNodePeer(
                1,
                MeshPeerSource.Discovery,
                MeshPeerState.Admitted,
                targetRid,
                1,
                1,
                "inproc://response-loss-node",
                1,
                0,
                1
            )
        );
        var (runtime, _) = await CreateStartedRuntimeAsync(node, preseedActorOwnership: false);
        try
        {
            var store = RequireLocationStore(runtime);
            _ = await PublishCandidateAsync(
                runtime,
                "response-loss-owner",
                targetRid,
                TimeSpan.FromMinutes(1),
                actorType: actorType
            );
            ZLinkCreationOperationId? submittedOperation = null;
            ulong submittedObjectGeneration = 0;
            node.ActorCreateRemoteHandler = async (
                _,
                targetGeneration,
                submittedActorId,
                stableType,
                operation,
                _,
                _,
                deadlineUnixMs,
                _,
                _
            ) =>
            {
                submittedOperation = operation;
                var targetDescriptor = Assert.Single(
                    (await store.ListMeshNodesAsync("entry", default)).Items,
                    item => item.Rid == targetRid
                );
                var targetOwner = new ZLinkLocationOwnerToken(
                    targetDescriptor.OwnerId,
                    targetDescriptor.LeaseGeneration
                );
                var reservation = Assert
                    .IsType<ZLinkObjectReserveResult.Reserved>(
                        await store.ReserveAsync(
                            new ZLinkObjectReservationRequest(
                                ZLinkPlacementObjectKind.Actor,
                                ZLinkActorAuthorityPayloadCodec.AuthorityKey(submittedActorId),
                                stableType,
                                ReadOnlyMemory<byte>.Empty,
                                new ZLinkMeshNodeDescriptorKey("entry", targetRid),
                                targetGeneration,
                                targetOwner,
                                ZLinkActorAuthorityPayloadCodec.Encode(
                                    new ZLinkActorAuthorityPayload(
                                        ZLinkActorAuthorityState.Creating,
                                        stableType,
                                        submittedActorId,
                                        "entry:test",
                                        1,
                                        ZLinkSpotKind.Entry,
                                        targetOwner.OwnerId,
                                        checked((ulong)targetOwner.LeaseGeneration),
                                        "entry",
                                        targetRid,
                                        targetGeneration
                                    )
                                ),
                                new ZLinkCapacityVector(1, 0, null)
                            )
                            {
                                OperationId = operation,
                            }
                        )
                    )
                    .Reservation;
                submittedObjectGeneration = reservation.ObjectGeneration;
                var actor = new ActorRef(
                    submittedActorId,
                    reservation.ObjectGeneration,
                    "entry",
                    targetRid
                );
                var envelope = ZLinkActorCreationTerminalCodec.Encode(
                    new ActorCreateOperationTerminal(
                        RequestResult.Ok,
                        Pb.FrameworkErrorCode.Unspecified,
                        new ActorCreateCompletion(ActorCreateResult.Created, actor)
                    )
                );
                var ready = ZLinkActorAuthorityPayloadCodec.Encode(
                    new ZLinkActorAuthorityPayload(
                        ZLinkActorAuthorityState.Ready,
                        stableType,
                        submittedActorId,
                        "entry:test",
                        1,
                        ZLinkSpotKind.Entry,
                        targetOwner.OwnerId,
                        checked((ulong)targetOwner.LeaseGeneration),
                        "entry",
                        targetRid,
                        targetGeneration
                    )
                );
                var completed = await store.CompleteCreationAsync(
                    reservation,
                    new ZLinkObjectCreationCompletion.Created(
                        ready,
                        new ZLinkCreationTerminalPublication(
                            operation,
                            envelope,
                            DateTimeOffset
                                .FromUnixTimeMilliseconds(checked((long)deadlineUnixMs))
                                .AddMinutes(1)
                        )
                    )
                );
                Assert.IsType<ZLinkObjectCreationCompleteResult.Created>(completed);
                if (responseLost)
                    throw new TimeoutException("response lost after terminal storage");
                return (null, Array.Empty<Message>());
            };

            var manager = new ZLinkActorManagerService(runtime);
            var result = await manager.GetOrCreate(actorId, actorType).InMesh("entry").Async();

            var created = Assert.IsType<ZLinkActorCreateResult.Created>(result);
            Assert.Equal(actorId, created.Actor.ActorId);
            Assert.Equal(submittedObjectGeneration, created.Actor.ObjectGeneration);
            Assert.NotNull(submittedOperation);
            Assert.Equal(node.RoutingId, submittedOperation.Value.SourceNodeRid);
            Assert.Equal(
                node.MeshStatus().LifecycleGeneration,
                submittedOperation.Value.SourceNodeGeneration
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public void ActorManager_OperationIdentity_DoesNotProduceAllZero()
    {
        var operation = ZLinkActorManagerService.CreateOperationId(new byte[16]);

        Assert.Equal(0UL, operation.High);
        Assert.Equal(1UL, operation.Low);
    }

    private static Task SendInstanceIntentAsync(ZLinkFrameworkRuntime runtime, string spotId) =>
        new ZLinkInstanceSpotSendCall<ProbeRouteMessage>(
            runtime,
            new InstanceSpotIntentAddress("entry", "Tests.InstanceSpot", spotId),
            new ProbeRouteMessage("activate")
        )
            .Async()
            .AsTask();

    private static async Task RequestInstanceReadyAsync(
        ZLinkFrameworkRuntime runtime,
        string spotId
    )
    {
        // The first handler reply confirms Ready before owner selection is asserted.
        var reply = await new ZLinkInstanceSpotRequestCall<ProbeRouteMessage>(
            runtime,
            new InstanceSpotIntentAddress("entry", "Tests.InstanceSpot", spotId),
            new ProbeRouteMessage("activate")
        ).Async<ProbeReply>();
        Assert.Equal("activate-reply", reply.Value);
    }

    private static async ValueTask<ZLinkUserSpotActivation> AttachActorToUserSpotAsync(
        ZLinkFrameworkRuntime runtime,
        IZLinkActor actor
    )
    {
        var activation = new ZLinkUserSpotActivation(
            runtime,
            runtime.Services.CreateAsyncScope(),
            new CapturingSpot(),
            "source-user-spot",
            RoutingId.From("entry-node"),
            "entry",
            "entry",
            TimeSpan.FromSeconds(1)
        );
        // Restore membership through the existing maintenance entry point without
        // requiring an application join descriptor or invoking join callbacks.
        await activation.PrepareTransferredActorJoinAndReplayAsync(
            actor,
            runtime.GetOrCreateActorState(actor.Context.ActorId),
            CancellationToken.None
        );
        Assert.True(activation.TryGetJoinedActor(actor.Context.ActorId, out var member));
        Assert.Same(actor, member);
        return activation;
    }

    private static IZLinkLocationRepository RequireLocationStore(ZLinkFrameworkRuntime runtime) =>
        runtime.Registration.Locations.ResolveStore()
        ?? throw new InvalidOperationException("A Location Store is required.");

    /// <summary>The repository of another host on the same Store.</summary>
    private static ZLinkProviderLocationRepository PeerLocationStore(
        ZLinkFrameworkRuntime runtime
    ) => new(runtime.Registration.Locations.StoreInstance!);

    private static IZLinkLocationRepository PeerRepository(ZLinkFrameworkRuntime runtime) =>
        runtime.Registration.Locations.ResolveStore() is ZLinkInMemoryLocationStore inMemory
            ? inMemory
            : PeerLocationStore(runtime);

    private sealed class CountingUserSpot : IZLinkSpot
    {
        internal static readonly ConcurrentDictionary<string, int> Initializations = new(
            StringComparer.Ordinal
        );

        public CountingUserSpot(IZLinkSpotContext context)
        {
            Context = context;
            Initializations.AddOrUpdate(context.SpotId, 1, static (_, count) => count + 1);
        }

        public IZLinkSpotContext Context { get; }
    }

    /// <summary>The wait passes while the host of the runtime keeps its owner lease.</summary>
    private static async Task PassReleaseWaitAsync(
        ZLinkFrameworkRuntime runtime,
        ManualTimeProvider time
    )
    {
        var locations = runtime.Services.GetRequiredService<ZLinkLocationRuntime>();
        for (var passed = 0; passed < 35; passed += 5)
        {
            Assert.True(await locations.RenewOwnerLeaseOnceAsync());
            time.Advance(TimeSpan.FromSeconds(5));
        }
    }

    private static async Task<ZLinkLocationOwnerToken> PublishCandidateAsync(
        ZLinkFrameworkRuntime runtime,
        string ownerId,
        RoutingId routingId,
        TimeSpan leaseTtl,
        int placementWeight = 100,
        string? actorType = null
    )
    {
        var store = PeerRepository(runtime);
        var owner = await store.ClaimLiveOwnerAsync(ownerId, leaseTtl);
        var local = Assert.Single(
            (await store.ListMeshNodesAsync("entry", new ZLinkPageRequest(100))).Items,
            descriptor => descriptor.Rid == RoutingId.From("entry-node")
        );
        var descriptor = local with
        {
            Rid = routingId,
            Endpoint = $"inproc://{routingId}",
            OwnerId = owner.OwnerId,
            LeaseGeneration = owner.LeaseGeneration,
            DescriptorRevision = 1,
            PlacementWeight = placementWeight,
            ObjectCapabilities = actorType is null
                ? local.ObjectCapabilities
                :
                [
                    .. local.ObjectCapabilities.Where(capability =>
                        !(
                            capability.ObjectKind == ZLinkPlacementObjectKind.Actor
                            && capability.StableType == actorType
                        )
                    ),
                    new ZLinkObjectCapability(
                        ZLinkPlacementObjectKind.Actor,
                        actorType,
                        ZLinkObjectMaintenancePolicyKind.Disabled,
                        false,
                        0,
                        EntryAccepted: true
                    ),
                ],
        };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (await store.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim)).Status
        );
        return owner;
    }

    private static ZLinkObjectMaintenancePolicyKind ExpectedMaintenancePolicy(byte policyKind) =>
        policyKind switch
        {
            ZLinkObjectRelocationRegistration.DisabledPolicy =>
                ZLinkObjectMaintenancePolicyKind.Disabled,
            ZLinkObjectRelocationRegistration.RecreatePolicy =>
                ZLinkObjectMaintenancePolicyKind.Recreate,
            ZLinkObjectRelocationRegistration.SnapshotPolicy =>
                ZLinkObjectMaintenancePolicyKind.Snapshot,
            _ => throw new ArgumentOutOfRangeException(nameof(policyKind), policyKind, null),
        };

    private static async Task AssertUserSpotCapabilityPolicyAsync(
        IZLinkLocationRepository store,
        RoutingId rid,
        string stableType,
        ZLinkObjectMaintenancePolicyKind expectedPolicy
    )
    {
        var descriptor = Assert.Single(
            await store.ListAllMeshNodesAsync("entry", CancellationToken.None),
            row => row.Rid == rid
        );
        var capability = Assert.Single(
            descriptor.ObjectCapabilities,
            item =>
                item.ObjectKind == ZLinkPlacementObjectKind.UserSpot
                && item.StableType == stableType
        );
        Assert.Equal(expectedPolicy, capability.Policy);
        Assert.Equal(
            expectedPolicy == ZLinkObjectMaintenancePolicyKind.Snapshot,
            capability.HasSnapshotAdapter
        );
    }

    private static async Task<ZLinkAuthoritySnapshot> ReadAuthorityAsync(
        IZLinkLocationRepository store,
        ZLinkAuthorityKey key
    ) =>
        Assert.IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key)).Snapshot;

    private async Task<ReadyAuthorityFixture> CreateReadyAuthorityFixtureAsync(
        string ownerId,
        RoutingId ownerNodeRid,
        TimeSpan leaseTtl,
        bool userSpot,
        bool corruptExpiry = false,
        byte? userSpotRelocationPolicy = null,
        bool inMemoryLocationStore = false,
        Type? userSpotType = null,
        bool removeOldDescriptor = true
    )
    {
        var time = new ManualTimeProvider();
        ToggleMissingOwnerLeaseExpiryStore? corruptStore = null;
        var spotType = userSpot ? userSpotType ?? typeof(EmptyUserSpot) : null;
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            entrySpotType: userSpot ? null : typeof(AcceptingProbeEntrySpot),
            includeActorFactory: !userSpot,
            userSpotType: spotType,
            preseedActorOwnership: false,
            locationStoreWrapper: corruptExpiry
                ? inner =>
                    corruptStore = new(inner, ZLinkProviderLocationRepository.OwnerKey(ownerId))
                : null,
            locationTimeProvider: time,
            joinTimeProvider: time,
            inMemoryLocationStore: inMemoryLocationStore,
            configureNode: registration =>
            {
                if (userSpotRelocationPolicy is { } targetPolicy && spotType is not null)
                {
                    var stableType = spotType.FullName!;
                    registration.SpotRelocations[stableType] = registration.SpotRelocations[
                        stableType
                    ] with
                    {
                        PolicyKind = targetPolicy,
                        AdapterType =
                            targetPolicy == ZLinkObjectRelocationRegistration.SnapshotPolicy
                                ? typeof(object)
                                : null,
                    };
                }
            }
        );
        try
        {
            var store = RequireLocationStore(runtime);
            var owner = await PublishCandidateAsync(
                runtime,
                ownerId,
                ownerNodeRid,
                leaseTtl,
                actorType: userSpot ? null : "probe"
            );
            var objectId = userSpot ? $"ready-spot-{ownerId}" : $"ready-actor-{ownerId}";
            var stableType = userSpot ? spotType!.FullName! : "probe";
            var key = userSpot
                ? ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(objectId)
                : ZLinkActorAuthorityPayloadCodec.AuthorityKey(objectId);
            var payload = userSpot
                ? ZLinkUserSpotAuthorityPayloadCodec.Encode(
                    new ZLinkUserSpotAuthorityPayload(
                        ZLinkUserSpotAuthorityState.Ready,
                        stableType,
                        objectId,
                        owner.OwnerId,
                        checked((ulong)owner.LeaseGeneration),
                        "entry",
                        ownerNodeRid,
                        1
                    )
                )
                : ZLinkActorAuthorityPayloadCodec.Encode(
                    new ZLinkActorAuthorityPayload(
                        ZLinkActorAuthorityState.Ready,
                        stableType,
                        objectId,
                        "entry:test",
                        1,
                        ZLinkSpotKind.Entry,
                        owner.OwnerId,
                        checked((ulong)owner.LeaseGeneration),
                        "entry",
                        ownerNodeRid,
                        1
                    )
                );
            await ReserveAndCommitLocalAuthorityAsync(
                store,
                key,
                userSpot ? ZLinkPlacementObjectKind.UserSpot : ZLinkPlacementObjectKind.Actor,
                stableType,
                ownerNodeRid,
                owner,
                payload,
                userSpot
                    ? new ZLinkCapacityVector(
                        0,
                        1,
                        new ZLinkSpotTypeCapacityDelta(
                            ZLinkPlacementObjectKind.UserSpot,
                            stableType,
                            1
                        )
                    )
                    : new ZLinkCapacityVector(1, 0, null)
            );
            if (removeOldDescriptor)
                Assert.Equal(
                    ZLinkLocationWriteStatus.Stored,
                    await store.RemoveMeshNodeAsync(
                        new ZLinkMeshNodeDescriptorKey("entry", ownerNodeRid),
                        owner
                    )
                );
            if (!userSpot)
            {
                var local = Assert.Single(
                    (await store.ListMeshNodesAsync("entry", new ZLinkPageRequest(100))).Items,
                    descriptor => descriptor.Rid == RoutingId.From("entry-node")
                );
                Assert.Equal(
                    ZLinkLocationWriteStatus.Stored,
                    (
                        await store.UpdateMeshNodeAsync(
                            local with
                            {
                                DescriptorRevision = checked(local.DescriptorRevision + 1),
                                ObjectCapabilities =
                                [
                                    .. local.ObjectCapabilities,
                                    new ZLinkObjectCapability(
                                        ZLinkPlacementObjectKind.Actor,
                                        "probe",
                                        ZLinkObjectMaintenancePolicyKind.Disabled,
                                        false,
                                        0,
                                        EntryAccepted: true
                                    ),
                                ],
                            },
                            ZLinkLocationWriteIntent.Renew
                        )
                    ).Status
                );
            }
            if (corruptStore is not null)
                corruptStore.Enabled = true;
            return new ReadyAuthorityFixture(
                runtime,
                store,
                time,
                owner,
                key,
                objectId,
                stableType,
                corruptStore
            );
        }
        catch
        {
            if (corruptStore is not null)
                corruptStore.Enabled = false;
            await runtime.StopAsync(CancellationToken.None);
            throw;
        }
    }

    private sealed record ReadyAuthorityFixture(
        ZLinkFrameworkRuntime Runtime,
        IZLinkLocationRepository Store,
        ManualTimeProvider Time,
        ZLinkLocationOwnerToken Owner,
        ZLinkAuthorityKey AuthorityKey,
        string ObjectId,
        string StableType,
        ToggleMissingOwnerLeaseExpiryStore? CorruptStore
    ) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            if (CorruptStore is not null)
                CorruptStore.Enabled = false;
            await Runtime.StopAsync(CancellationToken.None);
        }
    }

    private static TestHostMessageFlowListener? CreateOwnerLeaseFlowListener()
    {
        var flowPath = Environment.GetEnvironmentVariable("ZLINK_OWNER_LEASE_TEST_FLOW_PATH");
        return flowPath is null
            ? null
            : new TestHostMessageFlowListener($"{flowPath}.{Guid.NewGuid():N}");
    }

    private sealed class AsynchronousLocationStore(
        IZLinkLocationStore inner,
        ZLinkStoreKey? heldAuthority = null
    ) : IZLinkLocationStore
    {
        private const int ReadyAuthorityWrite = 2;
        private int _authorityWrites;
        public TaskCompletionSource ReadyWriteEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseReadyWrite { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource AuthorityDeleteEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            await Task.Yield();
            return await inner.ReadAsync(key, cancellationToken);
        }

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            await Task.Yield();
            if (
                heldAuthority is { } key
                && request.Mutations.Any(m =>
                    m is ZLinkStoreMutation.Delete delete && delete.Key == key
                )
            )
                AuthorityDeleteEntered.TrySetResult();
            var result = await inner.WriteAsync(request, cancellationToken);
            if (
                heldAuthority is { } authority
                && result is ZLinkStoreWriteResult.Applied
                && request.Mutations.Any(m =>
                    m is ZLinkStoreMutation.Put put && put.Key == authority
                )
                && Interlocked.Increment(ref _authorityWrites) == ReadyAuthorityWrite
            )
            {
                ReadyWriteEntered.TrySetResult();
                await ReleaseReadyWrite.Task;
            }
            return result;
        }

        public async ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        )
        {
            await Task.Yield();
            return await inner.ScanAsync(request, cancellationToken);
        }
    }

    private sealed class ThrowAfterCreationCompleteStore(IZLinkLocationStore inner)
        : IZLinkLocationStore
    {
        private int _thrown;

        public bool Enabled { get; set; }

        public bool ThrewAfterCreationComplete => Volatile.Read(ref _thrown) != 0;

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
                Enabled
                && result is ZLinkStoreWriteResult.Applied
                && request.Mutations.Any(static mutation =>
                    mutation is ZLinkStoreMutation.Put put
                    && put.Key.Value.StartsWith("creation-terminal\0", StringComparison.Ordinal)
                )
                && Interlocked.CompareExchange(ref _thrown, 1, 0) == 0
            )
                throw new InvalidOperationException(
                    "completion failed after the terminal was stored"
                );
            return result;
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    private sealed class ToggleMissingOwnerLeaseExpiryStore(
        IZLinkLocationStore inner,
        ZLinkStoreKey ownerKey
    ) : IZLinkLocationStore
    {
        public bool Enabled { get; set; }

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            var read = await inner.ReadAsync(key, cancellationToken).ConfigureAwait(false);
            return Enabled && key == ownerKey && read is ZLinkStoreReadResult.Found found
                ? new ZLinkStoreReadResult.Found(found.Value with { ExpiresAt = null })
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
}
