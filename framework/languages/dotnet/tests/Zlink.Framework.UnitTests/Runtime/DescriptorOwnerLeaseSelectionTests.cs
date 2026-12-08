using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    //  Long enough that a join which keeps re-running the reservation ends on
    //  the deadline, short enough that such a regression costs seconds.
    private static readonly TimeSpan JoinDecisionRequestTimeout = TimeSpan.FromSeconds(5);

    private static readonly TimeSpan JoinDecisionBudget = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan OwnerLeaseObservationTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan ShutdownSchedulingWindow = TimeSpan.FromMilliseconds(100);

    [Fact]
    public async Task ColdActivation_ExcludesExpiredDescriptorAndSelectsLiveOwner()
    {
        var time = new ManualTimeProvider();
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            includeActorFactory: false,
            includeInstanceSpotRoute: true,
            instanceSpotType: typeof(RecoveryColdSpot),
            relocationStore: new InMemoryRelocationStore(),
            locationTimeProvider: time,
            joinTimeProvider: new ControllableTimeProvider()
        );
        try
        {
            var store = RequireLocationStore(runtime);
            _ = await PublishCandidateAsync(
                store,
                "expired-cold-owner",
                RoutingId.From("expired-cold-node"),
                TimeSpan.FromSeconds(1),
                placementWeight: 10_000
            );
            time.Advance(TimeSpan.FromSeconds(2));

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

    private static async Task SelectLiveOwnerDescriptorAsync(bool asynchronousStore)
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
    public async Task Stop_WaitsForFirstTerminalStoreWriteBeforeAuthorityRelease()
    {
        const string spotId = "held-terminal-owner";
        using var flow = CreateOwnerLeaseFlowListener();
        AsynchronousLocationStore? store = null;
        var (runtime, _) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            messageFlowMode: flow is null
                ? null
                : Zlink.Framework.Contracts.Dispatch.ZLinkDiagnosticsLevel.Normal,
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
            await store!.TerminalWriteEntered.Task.WaitAsync(OwnerLeaseObservationTimeout);
            var activation = Assert.Single(
                runtime.GetSpotNodeRuntime(RoutingId.From("entry-node")).Spots
            );
            var cancelled = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var registration = activation.StopToken.Register(() => cancelled.TrySetResult());
            stop = runtime.StopAsync(CancellationToken.None).AsTask();
            await cancelled.Task.WaitAsync(OwnerLeaseObservationTimeout);
            // Give shutdown a scheduling boundary while the Store completion is held.
            await Task.WhenAny(
                store.AuthorityDeleteEntered.Task,
                Task.Delay(ShutdownSchedulingWindow)
            );
            Assert.False(store.AuthorityDeleteEntered.Task.IsCompleted);
            Assert.False(stop.IsCompleted);
        }
        finally
        {
            store!.ReleaseTerminalWrite.TrySetResult();
            await (stop ?? runtime.StopAsync(CancellationToken.None).AsTask());
        }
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
                    ),
                    heldWriteOrdinal: AsynchronousLocationStore.ReadyAuthorityWriteOrdinal
                ),
            relocationStore: new InMemoryRelocationStore()
        );
        Task? stop = null;
        try
        {
            await SendInstanceIntentAsync(runtime, spotId);
            await store!.TerminalWriteEntered.Task.WaitAsync(OwnerLeaseObservationTimeout);
            Assert.True(runtime.SnapshotOperationAdmissions().ActiveCount > 0);
            stop = runtime.StopAsync(CancellationToken.None).AsTask();
            Assert.False(stop.IsCompleted);
        }
        finally
        {
            store!.ReleaseTerminalWrite.TrySetResult();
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
            var store = RequireLocationStore(runtime);
            _ = await PublishCandidateAsync(
                store,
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
            var store = RequireLocationStore(runtime);
            _ = await PublishCandidateAsync(
                store,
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
    public async Task EntrySpotPlacement_SelectsLiveOwnerDescriptor()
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
                store,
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

    [Fact]
    public async Task EndedEmptyDisabledUserSpotGetOrCreateCreatesNewGeneration()
    {
        await using var fixture = await CreateReadyAuthorityFixtureAsync(
            "ended-empty-user",
            RoutingId.From("ended-empty-user-node"),
            TimeSpan.FromSeconds(1),
            userSpot: true
        );
        var before = await ReadAuthorityAsync(fixture.Store, fixture.AuthorityKey);
        fixture.Runtime.Registration.SpotNodes["entry"].SpotRelocations[fixture.StableType] =
            new ZLinkObjectRelocationRegistration(
                typeof(EmptyUserSpot),
                new ZLinkObjectPlacementOptions(),
                ZLinkObjectRelocationRegistration.DisabledPolicy,
                null,
                null
            );
        fixture.Time.Advance(TimeSpan.FromSeconds(2));
        var waiting = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await fixture.Runtime.GetOrCreate(fixture.ObjectId, fixture.StableType).Async()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, waiting.Kind);
        fixture.Time.Advance(TimeSpan.FromSeconds(15));
        var result = await fixture
            .Runtime.GetOrCreate(fixture.ObjectId, fixture.StableType)
            .Async();
        Assert.Equal(ZLinkSpotCreateState.Created, result.State);
        var after = await ReadAuthorityAsync(fixture.Store, fixture.AuthorityKey);
        Assert.True(after.ObjectGeneration > before.ObjectGeneration);
        Assert.NotEqual(before.OwnerId, after.OwnerId);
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
            Assert.Equal($"User Spot '{fixture.ObjectId}' owner lease is not live.", error.Message);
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
            fixture.Time.Advance(TimeSpan.FromSeconds(15));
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

    private static async Task AssertRemoteCreationTerminalReconciledAsync(bool responseLost)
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
                store,
                "response-loss-owner",
                targetRid,
                TimeSpan.FromMinutes(1),
                actorType: actorType
            );
            ZLinkCreationOperationId? submittedOperation = null;
            ulong submittedObjectGeneration = 0;
            node.ActorCreateRemoteHandler = async (
                _,
                submittedActorId,
                stableType,
                fence,
                operation,
                deadlineUnixMs,
                _,
                _
            ) =>
            {
                submittedOperation = operation;
                submittedObjectGeneration = fence.ObjectGeneration;
                var actor = new ActorRef(
                    submittedActorId,
                    fence.ObjectGeneration,
                    "entry",
                    targetRid
                );
                var envelope = ZLinkActorCreationTerminalCodec.Encode(
                    new ActorCreateOperationTerminal(
                        RequestResult.Ok,
                        ServiceWireConstants.FrameworkErrorCode.None,
                        new ActorCreateCompletion(ActorCreateResult.Created, actor)
                    ),
                    runtime.Registration.Codecs
                );
                var reservation = new ZLinkObjectReservation(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(submittedActorId),
                    fence.ExpectedStoreVersion,
                    fence.ObjectGeneration,
                    fence.AuthorityOwnerGeneration,
                    fence.ReservationId,
                    new ZLinkMeshNodeDescriptorKey("entry", targetRid),
                    fence.TargetNodeGeneration,
                    new ZLinkLocationOwnerToken(
                        fence.TargetOwnerId,
                        fence.TargetOwnerLeaseGeneration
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
                        fence.TargetOwnerId,
                        fence.TargetOwnerLeaseGeneration,
                        "entry",
                        targetRid,
                        fence.TargetNodeGeneration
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

    private static async Task<ZLinkLocationOwnerToken> PublishCandidateAsync(
        IZLinkLocationRepository store,
        string ownerId,
        RoutingId routingId,
        TimeSpan leaseTtl,
        int placementWeight = 100,
        string? actorType = null
    )
    {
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
                    .. local.ObjectCapabilities,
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

    private static async Task<ZLinkAuthoritySnapshot> ReadAuthorityAsync(
        IZLinkLocationRepository store,
        ZLinkAuthorityKey key
    ) =>
        Assert.IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key)).Snapshot;

    private static async Task<ReadyAuthorityFixture> CreateReadyAuthorityFixtureAsync(
        string ownerId,
        RoutingId ownerNodeRid,
        TimeSpan leaseTtl,
        bool userSpot,
        bool corruptExpiry = false,
        byte? userSpotRelocationPolicy = null
    )
    {
        var time = new ManualTimeProvider();
        ToggleMissingOwnerLeaseExpiryStore? corruptStore = null;
        var node = new CapturingSpotNode();
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            entrySpotType: userSpot ? null : typeof(AcceptingProbeEntrySpot),
            includeActorFactory: !userSpot,
            userSpotType: userSpot ? typeof(EmptyUserSpot) : null,
            preseedActorOwnership: false,
            locationStoreWrapper: corruptExpiry
                ? inner =>
                    corruptStore = new(inner, ZLinkProviderLocationRepository.OwnerKey(ownerId))
                : null,
            locationTimeProvider: time,
            joinTimeProvider: time,
            configureNode: registration =>
            {
                if (userSpotRelocationPolicy is { } targetPolicy)
                {
                    var stableType = typeof(EmptyUserSpot).FullName!;
                    registration.SpotRelocations[stableType] = registration.SpotRelocations[
                        stableType
                    ] with
                    {
                        PolicyKind = targetPolicy,
                    };
                }
            }
        );
        try
        {
            var store = RequireLocationStore(runtime);
            var owner = await PublishCandidateAsync(
                store,
                ownerId,
                ownerNodeRid,
                leaseTtl,
                actorType: userSpot ? null : "probe"
            );
            var objectId = userSpot ? $"ready-spot-{ownerId}" : $"ready-actor-{ownerId}";
            var stableType = userSpot ? typeof(EmptyUserSpot).FullName! : "probe";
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
        ZLinkStoreKey? heldAuthority = null,
        int heldWriteOrdinal = AsynchronousLocationStore.TerminalCursorWriteOrdinal
    ) : IZLinkLocationStore
    {
        internal const int ReadyAuthorityWriteOrdinal = 2;
        internal const int TerminalCursorWriteOrdinal = 3;
        private int _authorityWrites;
        public TaskCompletionSource TerminalWriteEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseTerminalWrite { get; } =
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
                && Interlocked.Increment(ref _authorityWrites) == heldWriteOrdinal
            )
            {
                TerminalWriteEntered.TrySetResult();
                await ReleaseTerminalWrite.Task;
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
