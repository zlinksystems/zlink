using System.Collections.Concurrent;
using Google.Protobuf;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Theory]
    [InlineData("spot-wide")]
    [InlineData("per-actor")]
    [InlineData("instance")]
    [InlineData("spot-wide-app-signaled")]
    public async Task Spot_aggregate_publish_sends_command44_after_prefix_merge_and_continues_on_failure(
        string mode
    ) => await PublishRelocationProbeAsync(mode, null);

    [Theory]
    [InlineData("spot-wide-app-signaled", false)]
    [InlineData("instance", false)]
    [InlineData("spot-wide", true)]
    [InlineData("instance", true)]
    public async Task Relocation_opens_admission_after_initialization_exception(
        string mode,
        bool applicationCancellation
    ) =>
        await PublishRelocationProbeAsync(
            mode,
            applicationCancellation
                ? new OperationCanceledException()
                : new InvalidOperationException()
        );

    [Fact]
    public async Task Relocation_drain_waits_for_initialization_until_force_stop() =>
        await PublishRelocationProbeAsync("spot-wide", null, forceStop: true);

    [Fact]
    public async Task Relocation_publication_shares_initialization_across_callers() =>
        await PublishRelocationProbeAsync("spot-wide", null, cancelCaller: true);

    private static async Task PublishRelocationProbeAsync(
        string mode,
        Exception? failure,
        bool forceStop = false,
        bool cancelCaller = false
    )
    {
        var isInstance = string.Equals(mode, "instance", StringComparison.Ordinal);
        var isAppSignaled = mode.EndsWith("-app-signaled", StringComparison.Ordinal);
        var executionMode = mode.StartsWith("per-actor", StringComparison.Ordinal)
            ? ZLinkUserSpotExecutionMode.PerActor
            : ZLinkUserSpotExecutionMode.SpotWide;
        var callbackEvents = new ConcurrentQueue<string>();
        var trace = new RelocationBehaviorTrace();
        var transport = new CanonicalRelocationTransportProbe(trace);
        var locationStore = new ZLinkInMemoryProviderLocationStore();
        var meshName = RelocationBehaviorHost.MeshName;
        var stableType = isInstance ? $"route-order-instance-{mode}" : $"route-order-user-{mode}";
        await using var host = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            locationStore,
            registerTargetSpot: false,
            canonicalTransportProbe: transport,
            configureObjects: (_, objects) =>
            {
                if (isInstance)
                    objects.AddInstanceSpotFactory<RouteOrderProbeInstanceSpot>(
                        stableType,
                        static factory =>
                            factory.PreserveStateWith<
                                ProbeStateAdapter<RouteOrderProbeInstanceSpot>
                            >()
                    );
                else
                    objects.AddSpotFactory<RouteOrderProbeUserSpot>(
                        stableType,
                        factory =>
                        {
                            factory
                                .ExecutionMode(executionMode)
                                .RelocationCoordinationMode(
                                    isAppSignaled
                                        ? ZLinkSpotRelocationCoordinationMode.ApplicationSignaled
                                        : ZLinkSpotRelocationCoordinationMode.FrameworkManaged
                                );
                            if (executionMode == ZLinkUserSpotExecutionMode.PerActor)
                                factory.RecreateOnRelocation();
                            else
                                factory.PreserveStateWith<
                                    ProbeStateAdapter<RouteOrderProbeUserSpot>
                                >();
                        }
                    );
            }
        );
        var runtime = host.Runtime;
        var ct = CancellationToken.None;
        var target = runtime.GetSpotNodeRuntime(meshName);
        var node = target.Node;
        var nodeGeneration = node.MeshStatus().LifecycleGeneration;
        var spotId = $"spot-route-order-{mode}";
        var spotKind = isInstance
            ? ZLinkPlacementObjectKind.InstanceSpot
            : ZLinkPlacementObjectKind.UserSpot;
        var spotAuthorityKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        var owner = runtime.LocationLifecycle!.OwnerToken;
        var ownerLease = checked((ulong)owner.LeaseGeneration);
        var spotStore = runtime.Registration.Locations.ResolveStore()!;
        var spotPayload = isInstance
            ? ZLinkInstanceSpotAuthorityPayloadCodec.Encode(
                new ZLinkInstanceSpotAuthorityPayload(
                    ZLinkInstanceSpotAuthorityState.Ready,
                    spotId,
                    stableType,
                    meshName,
                    node.RoutingId,
                    nodeGeneration,
                    owner.OwnerId,
                    ownerLease
                )
            )
            : ZLinkUserSpotAuthorityPayloadCodec.Encode(
                new ZLinkUserSpotAuthorityPayload(
                    ZLinkUserSpotAuthorityState.Ready,
                    stableType,
                    spotId,
                    owner.OwnerId,
                    ownerLease,
                    meshName,
                    node.RoutingId,
                    nodeGeneration
                )
            );
        var descriptor = (await spotStore.ListMeshNodesAsync(meshName, default)).Items.Single(
            item => item.Rid == node.RoutingId
        );
        var reserve = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await spotStore.ReserveAsync(
                new ZLinkObjectReservationRequest(
                    spotKind,
                    spotAuthorityKey,
                    stableType,
                    ReadOnlyMemory<byte>.Empty,
                    new ZLinkMeshNodeDescriptorKey(meshName, node.RoutingId),
                    descriptor.LifecycleGeneration,
                    owner,
                    spotPayload,
                    new ZLinkCapacityVector(
                        0,
                        1,
                        new ZLinkSpotTypeCapacityDelta(spotKind, stableType, 1)
                    )
                )
            )
        );
        var storedSpotSnapshot = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await spotStore.CommitAsync(reserve.Reservation, spotPayload)
            )
            .Snapshot;
        var spotObjectGeneration = storedSpotSnapshot.ObjectGeneration;
        var spotAuthorityGeneration = storedSpotSnapshot.AuthorityOwnerGeneration;
        var targetSpotAuthorityGeneration = checked(spotAuthorityGeneration + 1);
        var prepared = isInstance
            ? await target.Catalog.PrepareInstanceReservedAsync(
                stableType,
                spotId,
                spotObjectGeneration,
                targetSpotAuthorityGeneration,
                ct,
                relocationTarget: true
            )
            : await target.Catalog.PrepareReservedAsync(
                typeof(RouteOrderProbeUserSpot),
                spotId,
                spotObjectGeneration,
                targetSpotAuthorityGeneration,
                ZLinkMessage.Empty,
                ct,
                invokeCreate: false
            );
        var probe = Assert.IsAssignableFrom<RelocationInitializationProbe>(
            prepared.Activation.Spot
        );
        Assert.Equal(0, probe.Calls);
        ReadOnlyMemory<byte> snapshot =
            executionMode == ZLinkUserSpotExecutionMode.PerActor
                ? ReadOnlyMemory<byte>.Empty
                : new byte[] { 42 };
        await prepared.Activation.RestoreSpotRelocationStateAsync(snapshot, ct);
        probe.Events = callbackEvents;
        if (failure is not null)
            probe.Initialize = () => ValueTask.FromException(failure);
        var seal = Assert.IsType<ZLinkSpotRelocationSeal>(
            await prepared.Activation.TrySealRelocationAsync()
        );
        var relocationId = new Guid("00000000-0000-0002-0000-000000000003");
        var handoffId = relocationId.ToString("N");
        var actorStates = new List<ZLinkActorRuntimeState>();
        var actorGenerations = new Dictionary<ZLinkActorId, ulong>();
        var actorSnapshots =
            new List<(ZLinkAuthorityKey Key, ZLinkAuthoritySnapshot Snapshot, ulong TargetAuth)>();
        var participants = new List<ZLinkRelocationParticipantEnvelope>();

        foreach (var actorId in new[] { "actor-fail", "actor-ok" })
        {
            var actorKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
            var initialActorPayload = ZLinkActorAuthorityPayloadCodec.Encode(
                new ZLinkActorAuthorityPayload(
                    ZLinkActorAuthorityState.Ready,
                    RelocationBehaviorHost.ActorType,
                    actorId,
                    spotId,
                    spotObjectGeneration,
                    isInstance ? ZLinkSpotKind.Entry : ZLinkSpotKind.User,
                    owner.OwnerId,
                    ownerLease,
                    meshName,
                    node.RoutingId,
                    nodeGeneration
                )
            );
            var actorReserve = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await spotStore.ReserveAsync(
                    new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.Actor,
                        actorKey,
                        RelocationBehaviorHost.ActorType,
                        ReadOnlyMemory<byte>.Empty,
                        new ZLinkMeshNodeDescriptorKey(meshName, node.RoutingId),
                        descriptor.LifecycleGeneration,
                        owner,
                        initialActorPayload,
                        new ZLinkCapacityVector(1, 0, null)
                    )
                )
            );
            var storedActorSnapshot = Assert
                .IsType<ZLinkObjectCommitResult.Committed>(
                    await spotStore.CommitAsync(actorReserve.Reservation, initialActorPayload)
                )
                .Snapshot;
            var objectGen = storedActorSnapshot.ObjectGeneration;
            var sourceAuth = storedActorSnapshot.AuthorityOwnerGeneration;
            var targetAuth = checked(sourceAuth + 1);
            actorSnapshots.Add((actorKey, storedActorSnapshot, targetAuth));

            using var createMsg = new Message(0);
            var actorRef = node.CreateReservedActor(actorId, objectGen, targetAuth, createMsg);
            var state = runtime.GetOrCreateActorState(actorId);
            var actorOp = await state.GetOrStartActorCreationAsync(
                RelocationBehaviorHost.ActorType,
                failIfExists: false,
                () =>
                    Task.FromResult<IZLinkActor>(
                        new BehaviorActor(actorId, new TestActorContext(actorId), trace, null!)
                    ),
                ct
            );
            state.BindActorInstance(await actorOp.Task);
            state.BindNativeActorRef(actorRef);
            if (!isInstance)
                state.JoinSpot(prepared.Activation);
            var opHigh = actorId == "actor-fail" ? 90UL : 91UL;
            var prefixFrames = isInstance
                ? Array.Empty<ZLinkActorHandoffFrame>()
                :
                [
                    CreateRouteOrderSendFrame(
                        node.RoutingId,
                        "prefix-work",
                        "prefix-1",
                        arrivalIndex: 1,
                        owner.OwnerId,
                        ownerLease,
                        nodeGeneration,
                        operationIdHigh: opHigh
                    ),
                    CreateRouteOrderSendFrame(
                        node.RoutingId,
                        "prefix-work",
                        "prefix-2",
                        arrivalIndex: 2,
                        owner.OwnerId,
                        ownerLease,
                        nodeGeneration,
                        operationIdHigh: opHigh
                    ),
                ];
            var acceptedJobs = isInstance
                ? Array.Empty<ZLinkRelocationQueuedJob>()
                : prefixFrames
                    .Select(
                        (frame, index) =>
                            new ZLinkRelocationQueuedJob(
                                checked((ulong)(index + 1)),
                                ZLinkCanonicalActorAcceptedJournal.Encode(
                                    new ZLinkActorAcceptedRecord(frame, frame.RequestSource!.Value),
                                    actorRef
                                )
                            )
                            {
                                RequestSource = new ZLinkCanonicalRequestSourceFence(
                                    frame.RequestSource!.Value.OwnerId,
                                    frame.RequestSource!.Value.LeaseGeneration,
                                    frame.RequestSource!.Value.NodeRid.ToHex(),
                                    frame.RequestSource!.Value.NodeGeneration
                                ),
                            }
                    )
                    .ToArray();
            state.Handoff.BeginCanonicalMaintenanceImport(handoffId, prefixFrames);
            state.StageRelocationSessionRoute(
                handoffId,
                new ZLinkRemoteActorBoundSessionRoute(
                    RoutingId.From("session-owner-node"),
                    RoutingId.From($"session-{actorId}"),
                    $"token-{actorId}",
                    BindingGeneration: 4,
                    objectGen,
                    sourceAuth,
                    MeshName: meshName,
                    TargetNodeGeneration: nodeGeneration,
                    OwnerLeaseGeneration: ownerLease,
                    SessionOwnerNodeGeneration: 3,
                    AcceptedHighWater: 0,
                    SessionOwnerId: "session-owner",
                    SessionOwnerLeaseGeneration: 2
                ),
                ZLinkSessionRelocationContext.Create(
                    relocationId,
                    "source-owner",
                    ownerLease,
                    RoutingId.From("source-node"),
                    sourceNodeGeneration: 4,
                    "store-version"
                )
            );
            state.MarkRelocationSessionAuthorityCommitted(
                handoffId,
                actorRef,
                targetAuth,
                ZLinkMeshName.FromBoundary(meshName, "meshName"),
                nodeGeneration,
                ownerLease
            );
            actorStates.Add(state);
            actorGenerations.Add(state.RuntimeActorId, targetAuth);
            participants.Add(
                new ZLinkRelocationParticipantEnvelope(
                    actorKey,
                    ZLinkPlacementObjectKind.Actor,
                    objectGen,
                    sourceAuth,
                    ReadOnlyMemory<byte>.Empty,
                    acceptedJobs,
                    []
                )
            );
        }

        ZLinkServiceWireCodec.FrozenRecord SpotRecord(string marker) =>
            CreateRouteOrderInstanceSpotRecord(
                spotId,
                node.RoutingId,
                nodeGeneration,
                owner.OwnerId,
                ownerLease,
                storedSpotSnapshot.StoreVersion,
                spotObjectGeneration,
                targetSpotAuthorityGeneration,
                marker
            );

        var spotAcceptedJobs = isInstance
            ? new[] { new ZLinkRelocationQueuedJob(1, SpotRecord("saved")) }
            : [];
        participants.Add(
            new ZLinkRelocationParticipantEnvelope(
                spotAuthorityKey,
                spotKind,
                spotObjectGeneration,
                spotAuthorityGeneration,
                snapshot,
                spotAcceptedJobs,
                []
            )
        );
        var digestParticipants = actorSnapshots
            .Select(item => new ZLinkAggregateRelocationParticipant(
                participants.Single(p => p.AuthorityKey == item.Key),
                item.Snapshot.StoreVersion,
                ZLinkAuthorityGenerationTransition.NewOwner,
                item.Snapshot.Payload,
                ReadOnlyMemory<byte>.Empty
            ))
            .Append(
                new ZLinkAggregateRelocationParticipant(
                    participants.Single(p => p.AuthorityKey == spotAuthorityKey),
                    storedSpotSnapshot.StoreVersion,
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    storedSpotSnapshot.Payload,
                    ReadOnlyMemory<byte>.Empty
                )
            )
            .ToArray();
        var inventoryDigest = ZLinkAggregateInventoryDigest.Compute(digestParticipants);
        var inventory = new ZLinkRelocationEnvelope(
            relocationId,
            AggregateGeneration: 1,
            inventoryDigest,
            participants
        );
        var envelope = ZLinkCanonicalSpotRelocationWriter.CreateInitial(
            inventory,
            spotId,
            stableType,
            node.RoutingId,
            applicationVersion: 0
        );
        var inventoryDigestHex = Convert
            .ToHexString(envelope.InventoryDigest.Span)
            .ToLowerInvariant();
        var sourceNodeRid = RoutingId.From("source-node");
        var sourceFence = new ZLinkAuthorityRelocation.Fence(
            sourceNodeRid.ToHex(),
            4,
            "source-owner",
            ownerLease
        );
        var coordinatorFence = new ZLinkAuthorityRelocation.CoordinatorFence(
            sourceNodeRid.ToHex(),
            4,
            "source-owner",
            ownerLease,
            "store-version"
        );
        var targetFence = new ZLinkAuthorityRelocation.TargetFence(
            node.RoutingId.ToHex(),
            nodeGeneration,
            owner.OwnerId,
            ownerLease,
            1
        );
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await spotStore.CompareExchangeAuthorityAsync(
                spotAuthorityKey,
                storedSpotSnapshot.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    storedSpotSnapshot.Payload,
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    TargetOwner: owner,
                    TargetAllocation: storedSpotSnapshot.Allocation
                )
                {
                    Relocation = new ZLinkAuthorityRelocation(
                        relocationId,
                        Pb.RelocationPhase.Committed,
                        sourceFence,
                        targetFence,
                        coordinatorFence,
                        inventoryDigestHex,
                        0
                    ),
                },
                ct
            )
        );
        foreach (var (actorKey, actorSnapshot, _) in actorSnapshots)
        {
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                await spotStore.CompareExchangeAuthorityAsync(
                    actorKey,
                    actorSnapshot.StoreVersion,
                    new ZLinkAuthorityMutation.Put(
                        actorSnapshot.Payload,
                        ZLinkAuthorityGenerationTransition.NewOwner,
                        TargetOwner: owner,
                        TargetAllocation: actorSnapshot.Allocation
                    )
                    {
                        Relocation = new ZLinkAuthorityRelocation(
                            relocationId,
                            Pb.RelocationPhase.Committed,
                            sourceFence,
                            targetFence,
                            coordinatorFence,
                            inventoryDigestHex,
                            0
                        ),
                    },
                    ct
                )
            );
        }

        var stage = new TargetStage(
            target,
            prepared,
            envelope,
            actorStates,
            stableType,
            meshName,
            sourceNodeRid,
            4,
            new ZLinkLocationOwnerToken("source-owner", owner.LeaseGeneration),
            "store-version",
            "relocation-ref",
            0,
            TimeSpan.FromMinutes(1),
            [],
            seal,
            actorGenerations,
            targetSpotAuthorityGeneration,
            targetSpotAuthorityGeneration,
            meshName,
            nodeGeneration,
            owner,
            1
        )
        {
            SavedRecords = isInstance
                ? envelope
                    .Participants.Single(participant =>
                        participant.AuthorityKey == spotAuthorityKey
                    )
                    .AcceptedJobs.Select(job =>
                        ZLinkSpotRelocationReplay.Create(job, meshName, members: [])
                    )
                    .ToArray()
                : [],
        };
        if (isInstance)
        {
            var relay = new ZLinkServiceWireCodec.RelocationDataRecord(
                new(2, 3),
                1,
                new(
                    owner.OwnerId,
                    ownerLease,
                    node.RoutingId,
                    nodeGeneration,
                    storedSpotSnapshot.StoreVersion
                ),
                ZLinkRelocationRole.Source,
                new((byte)spotKind, stableType, spotId, spotObjectGeneration, 0),
                SpotRecord("relay")
            );
            var checksum = ZLinkRelocationBoundaryBatch.EncodeAndComputeChecksum([relay]);
            Assert.True(
                ServiceWireIngressTestDecoders.TryDecodeRelocationData(
                    ZLinkServiceWireCodec.EncodeRelocationData(relay),
                    out var decoded,
                    out _
                )
            );
            await stage.AppendCanonicalInboundDataAsync(decoded);
            stage.ValidateBoundary(
                new(
                    relay.RelocationId,
                    1,
                    relay.Coordinator,
                    ZLinkRelocationRole.Source,
                    relay.Object,
                    1,
                    checksum
                )
            );
            Assert.Equal(2, stage.SnapshotSpotReplays().Length);
        }
        Assert.True(envelope.IsCanonicalStream);

        var retireTarget = host.Services.GetRequiredService<ZLinkSpotRetireTargetRuntime>();
        var fence = new ZLinkAggregateFence(
            stage.Envelope.AggregateId,
            stage.Envelope.AggregateGeneration
        );
        Assert.True(retireTarget.TryTrackStage(fence, stage));

        var injected = new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.InvalidOperation,
            "session relocation owner peer is unavailable",
            ZLinkRetryAdvice.DoNotRetry
        );
        var routedActors = new List<string>();
        var reportedFailures = new ConcurrentQueue<Exception>();
        var observedAtRouteSend =
            new List<(
                string ActorId,
                bool DrainPresent,
                bool PrefixMerged,
                bool DispatchOpen,
                bool HandlersIdleAtSend,
                int AdmittedSpotJobCount,
                int AdmissionOpened,
                int ReadyDelivered,
                int Published,
                bool CallbackStarted
            )>();
        runtime.ErrorSink.UnhandledCallbackException += reportedFailures.Enqueue;
        transport.OnRouteSessionRelocation = (_, _, route, _) =>
        {
            routedActors.Add(route.Actor.ActorId);
            var actorState = actorStates.Single(state => state.ActorId == route.Actor.ActorId);
            observedAtRouteSend.Add(
                (
                    route.Actor.ActorId,
                    actorState.Handoff.GetCanonicalMaintenanceDrain(handoffId) is not null,
                    actorState.Handoff.IsImportedReplayPrepared(handoffId),
                    actorState.Handoff.IsTargetDispatchOpen(handoffId),
                    !callbackEvents.Any(static e =>
                        e.StartsWith("work:", StringComparison.Ordinal)
                    ),
                    Volatile.Read(ref stage.AdmittedSpotJobCount),
                    Volatile.Read(ref stage.AdmissionOpened),
                    Volatile.Read(ref stage.RelocationReadyDelivered),
                    Volatile.Read(ref stage.Published),
                    callbackEvents.Any(static e => e is "ready" or "initialize")
                )
            );
            callbackEvents.Enqueue($"command44:{route.Actor.ActorId}");
            if (route.Actor.ActorId == "actor-fail")
                return ValueTask.FromException(injected);
            return ValueTask.CompletedTask;
        };
        // Route through the real Spot retire target opening path (ZLinkSpotRetireTransport).
        Assert.Equal(0, probe.Calls);
        if (forceStop)
        {
            var state = await runtime.GetStartedStateForRoutingAsync(ct);
            var stopping = runtime.ForceStopToken;
            var entered = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            probe.Initialize = async () =>
            {
                entered.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, stopping).ConfigureAwait(false);
            };
            var publish = retireTarget.PublishInboundAsync(fence, sourceNodeRid, stopping).AsTask();
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            runtime.SealApplicationAdmissionsForDrain(ct);
            var drain = retireTarget.DrainTargetAttemptsAsync(stopping).AsTask();
            Assert.False(drain.IsCompleted);
            Assert.False(stopping.IsCancellationRequested);
            Assert.Equal(0, stage.AdmissionOpened);
            state.ForceStopTokenSource.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => publish);
            await drain.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, stage.Published);
            Assert.Equal(0, stage.AdmissionOpened);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                stage.RelocatedInitialization!.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(1, probe.Calls);
            Assert.DoesNotContain(
                callbackEvents,
                item => item.StartsWith("work:", StringComparison.Ordinal)
            );
            return;
        }
        async Task SendInstanceAsync(string marker) =>
            await new ZLinkSpotClient(runtime)
                .SendToSpot(spotId, new RouteOrderSpotPacket(marker))
                .InstanceSpot(stableType)
                .Async();

        if (cancelCaller || isInstance)
        {
            using var caller = new CancellationTokenSource();
            var entered = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var release = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            probe.Initialize = async () =>
            {
                entered.TrySetResult();
                await release.Task;
                if (failure is not null)
                    throw failure;
            };
            var publish = retireTarget
                .PublishInboundAsync(fence, sourceNodeRid, caller.Token)
                .AsTask();
            try
            {
                await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                if (cancelCaller)
                {
                    caller.Cancel();
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() => publish);
                    Assert.False(runtime.ForceStopToken.IsCancellationRequested);
                    Assert.Equal(0, stage.AdmissionOpened);
                    var initialization = stage.RelocatedInitialization;
                    publish = retireTarget.PublishInboundAsync(fence, sourceNodeRid, ct).AsTask();
                    Assert.Same(initialization, stage.RelocatedInitialization);
                    Assert.False(publish.IsCompleted);
                }
                else
                {
                    var ingress = ((ProbedBackendSpotNode)(object)node).Pump.RegisterSpot(spotId);
                    await SendInstanceAsync("staged");
                    using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                    while (ingress.Routes.Count == 0)
                        await Task.Delay(1, deadline.Token);
                    Assert.Equal(1, ingress.Routes.Count);
                    Assert.Equal(0, stage.AdmissionOpened);
                    Assert.DoesNotContain(
                        callbackEvents,
                        item => item.StartsWith("work:", StringComparison.Ordinal)
                    );
                }
            }
            finally
            {
                release.TrySetResult();
            }
            Assert.True(await publish.WaitAsync(TimeSpan.FromSeconds(5)));
        }
        else
            Assert.True(await retireTarget.PublishInboundAsync(fence, sourceNodeRid, ct));
        Assert.Equal(snapshot.ToArray(), probe.InitializedState);
        Assert.True(stage.RelocatedInitialization!.IsCompletedSuccessfully);
        // A second invocation must not resend any failed or succeeded route.
        await runtime.SendRelocationSessionRoutesBeforeCallbacksAsync(stage, ct);

        Assert.Equal<string>(["actor-fail", "actor-ok"], routedActors);
        Assert.All(
            observedAtRouteSend,
            observation =>
            {
                if (isInstance)
                {
                    Assert.Equal(2, observation.AdmittedSpotJobCount);
                }
                else
                {
                    Assert.True(observation.DrainPresent);
                    Assert.True(observation.PrefixMerged);
                }
                Assert.False(observation.DispatchOpen);
                Assert.True(observation.HandlersIdleAtSend);
                Assert.Equal(0, observation.AdmissionOpened);
                Assert.Equal(0, observation.ReadyDelivered);
                Assert.Equal(0, observation.Published);
                Assert.False(observation.CallbackStarted);
            }
        );
        Assert.Equal(1, Volatile.Read(ref stage.SessionRoutesConverged));
        Assert.Equal(1, Volatile.Read(ref stage.RelocationReadyDelivered));
        Assert.Equal(1, Volatile.Read(ref stage.Published));
        Assert.Equal(1, Volatile.Read(ref stage.AdmissionOpened));
        await stage.Terminal.Task.WaitAsync(TimeSpan.FromSeconds(5));
        using (var completion = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
        {
            while (retireTarget.ActiveStageCount != 0)
                await Task.Delay(1, completion.Token);
        }
        Assert.Equal(1, retireTarget.TerminalTombstoneCount);
        Assert.Contains(injected, reportedFailures);
        Assert.False(actorStates[0].TryGetCommittedRelocationSessionRoute(handoffId, out _));
        Assert.False(actorStates[1].TryGetCommittedRelocationSessionRoute(handoffId, out _));

        await stage.AdmissionDrainTask!.WaitAsync(TimeSpan.FromSeconds(5));
        if (isInstance)
        {
            await SendInstanceAsync("post-open");
            await probe.PostOpen.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }
        Assert.Equal(1, probe.Calls);
        if (failure is not null)
            Assert.Single(reportedFailures, error => ReferenceEquals(error, failure));
        var executed = callbackEvents
            .Where(static e => e.StartsWith("work:", StringComparison.Ordinal))
            .ToArray();
        if (isInstance)
        {
            Assert.All(probe.ObservedState, state => Assert.Equal(snapshot.ToArray(), state));
            Assert.Equal<string>(
                ["work:spot:saved", "work:spot:relay", "work:spot:staged", "work:spot:post-open"],
                executed
            );
        }
        else
        {
            foreach (var actorState in actorStates)
                Assert.True(actorState.Handoff.IsTargetDispatchOpen(handoffId));
            Assert.Equal<string>(
                ["work:actor-fail:prefix-1", "work:actor-fail:prefix-2"],
                executed.Where(static e =>
                    e.StartsWith("work:actor-fail:", StringComparison.Ordinal)
                )
            );
            Assert.Equal<string>(
                ["work:actor-ok:prefix-1", "work:actor-ok:prefix-2"],
                executed.Where(static e => e.StartsWith("work:actor-ok:", StringComparison.Ordinal))
            );
        }

        var normalizedSpot = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await spotStore.ReadAuthorityAsync(spotAuthorityKey, ct)
        );
        Assert.Null(normalizedSpot.Snapshot.Relocation);
        foreach (var (actorKey, _, _) in actorSnapshots)
        {
            var normalizedActor = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await spotStore.ReadAuthorityAsync(actorKey, ct)
            );
            Assert.Null(normalizedActor.Snapshot.Relocation);
        }

        var events = callbackEvents
            .Where(static e => !e.StartsWith("work:", StringComparison.Ordinal))
            .ToArray();
        if (isAppSignaled)
            Assert.Equal<string>(
                ["command44:actor-fail", "command44:actor-ok", "ready", "initialize"],
                events
            );
        else
            Assert.Equal<string>(
                ["command44:actor-fail", "command44:actor-ok", "initialize"],
                events
            );
    }

    [Fact]
    public async Task Direct_remote_join_command44_failure_does_not_resend_on_completion_reentry()
    {
        var node = new RouteBarrierCapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            actorRelocationEnabled: true
        );
        try
        {
            _ = RegisterProbeActor(runtime, actorRef);
            var actorState = runtime.GetOrCreateActorState(actorRef.ActorId);
            var relocationId = Guid.NewGuid();
            var handoffId = relocationId.ToString("N");
            var owner = runtime.LocationLifecycle!.OwnerToken;
            var ownerLease = checked((ulong)owner.LeaseGeneration);
            var entrySpot = runtime.GetSpotNodeRuntime("entry").EntrySpotActivation!;
            var request = new ZLinkRemoteActorJoinRequest(
                actorRef.ActorId,
                "probe",
                handoffId,
                null,
                null,
                ZLinkRemoteActorJoinPackets.RecreateRelocationContentType,
                ZLinkStandaloneActorRelocationPrecommitCoordinator.DirectTransferReference,
                0,
                relocationId,
                1,
                new byte[32],
                "application/json",
                [],
                [],
                "source-spot",
                node.RoutingId.ToBytes().ToArray(),
                actorRef.Generation,
                1,
                TargetNodeRid: node.RoutingId.ToBytes().ToArray(),
                TargetNodeGeneration: node.LifecycleGeneration,
                TargetSpotGeneration: entrySpot.ObjectGeneration,
                TargetAuthorityOwnerGeneration: 2,
                TargetSpotAuthorityOwnerGeneration: 2
            );
            var recovery = new ZLinkActorRelocationRecoveryRecord(
                request,
                entrySpot.SpotId,
                node.RoutingId.ToBytes().ToArray(),
                node.LifecycleGeneration,
                entrySpot.ObjectGeneration,
                2,
                2,
                2,
                null,
                [],
                CompletionRequested: true
            );

            Assert.True(actorState.Handoff.Import(request).OwnsImport);
            actorState.Handoff.MarkAuthorityCommitted(
                handoffId,
                actorRef.Generation,
                actorRef.Generation
            );
            actorState.StageRelocationSessionRoute(
                handoffId,
                new ZLinkRemoteActorBoundSessionRoute(
                    RoutingId.From("session-owner-node"),
                    RoutingId.From("session-once"),
                    "token-once",
                    BindingGeneration: 1,
                    actorRef.Generation,
                    AuthorityOwnerGeneration: 1,
                    MeshName: "entry",
                    TargetNodeGeneration: node.LifecycleGeneration,
                    OwnerLeaseGeneration: ownerLease,
                    SessionOwnerNodeGeneration: 1,
                    AcceptedHighWater: 0,
                    SessionOwnerId: "session-owner",
                    SessionOwnerLeaseGeneration: 1
                ),
                ZLinkSessionRelocationContext.Create(
                    relocationId,
                    owner.OwnerId,
                    ownerLease,
                    RoutingId.From("source-node"),
                    sourceNodeGeneration: 1,
                    "store-v1"
                )
            );
            actorState.MarkRelocationSessionAuthorityCommitted(
                handoffId,
                actorRef,
                targetAuthorityOwnerGeneration: 2,
                ZLinkMeshName.FromBoundary("entry", "meshName"),
                node.LifecycleGeneration,
                ownerLease
            );

            var routeAttempts = 0;
            var injected = new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                "session relocation peer missing",
                ZLinkRetryAdvice.DoNotRetry
            );
            var reportedFailures = new ConcurrentQueue<Exception>();
            runtime.ErrorSink.UnhandledCallbackException += reportedFailures.Enqueue;
            node.OnRouteSessionRelocation = (_, _, _) =>
            {
                Interlocked.Increment(ref routeAttempts);
                return ValueTask.FromException(injected);
            };

            var lifecycleCalls = 0;
            var dispatchOpened = 0;
            var normalized = 0;
            using var firstAttemptCts = new CancellationTokenSource();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                runtime
                    .CompleteDirectCanonicalRoutedActorJoinAsync(
                        entrySpot.SpotId,
                        actorState,
                        request,
                        recovery,
                        "entry",
                        () => Task.CompletedTask,
                        _ => ValueTask.CompletedTask,
                        firstAttemptCts.Token,
                        () => Interlocked.Increment(ref dispatchOpened),
                        () => Interlocked.Increment(ref normalized),
                        () =>
                        {
                            Interlocked.Increment(ref lifecycleCalls);
                            firstAttemptCts.Cancel();
                            return ValueTask.FromException<bool>(
                                new OperationCanceledException(firstAttemptCts.Token)
                            );
                        }
                    )
                    .AsTask()
            );

            Assert.Equal(1, Volatile.Read(ref routeAttempts));
            Assert.Equal(1, Volatile.Read(ref lifecycleCalls));
            Assert.Equal(0, Volatile.Read(ref dispatchOpened));
            Assert.Contains(injected, reportedFailures);
            Assert.False(actorState.Handoff.IsTargetFailed(handoffId));

            await runtime.CompleteDirectCanonicalRoutedActorJoinAsync(
                entrySpot.SpotId,
                actorState,
                request,
                recovery,
                "entry",
                () => Task.CompletedTask,
                _ => ValueTask.CompletedTask,
                CancellationToken.None,
                () => Interlocked.Increment(ref dispatchOpened),
                () => Interlocked.Increment(ref normalized),
                () =>
                {
                    Interlocked.Increment(ref lifecycleCalls);
                    return ValueTask.FromResult(true);
                }
            );

            Assert.Equal(1, Volatile.Read(ref routeAttempts));
            Assert.Equal(2, Volatile.Read(ref lifecycleCalls));
            Assert.Equal(1, Volatile.Read(ref dispatchOpened));
            Assert.True(actorState.Handoff.IsTargetDispatchOpen(handoffId));
            Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
                await Assert.IsType<ProbeActor>(actorState.Actor).JoinCompletion.Task
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Direct_routed_join_completion_orders_command44_after_prefix_merge_and_before_lifecycle()
    {
        var node = new RouteBarrierCapturingSpotNode();
        var events = new ConcurrentQueue<string>();
        RouteOrderProbeEntrySpot.SharedEvents = events;
        RouteOrderProbeEntrySpot.NextJoinedBehavior = null;
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            entrySpotType: typeof(RouteOrderProbeEntrySpot),
            actorRelocationEnabled: true
        );
        try
        {
            var store = runtime.Registration.Locations.ResolveStore()!;
            var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorRef.ActorId);
            var source = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
                .Snapshot;
            Assert.True(
                ZLinkActorAuthorityPayloadCodec.TryDecode(source.Payload.Span, out var sourceActor)
            );
            var ownerToken = runtime.LocationLifecycle!.OwnerToken;
            var ownerLease = checked((ulong)ownerToken.LeaseGeneration);
            var entrySpot = runtime.GetSpotNodeRuntime("entry").EntrySpotActivation!;
            var targetAuthorityOwnerGeneration = source.AuthorityOwnerGeneration + 1;
            var targetSpotAuthorityOwnerGeneration = node.LifecycleGeneration;
            var targetSpotId = entrySpot.SpotId;
            var sessionOwnerRid = RoutingId.From("session-owner-node");
            var sessionRid = RoutingId.From("routed-join-session");
            var admissionRequest = new ActorJoinRequest(
                105,
                new ActorRef(actorRef.ActorId, source.ObjectGeneration, "entry", node.RoutingId),
                ActorNodeGeneration: sourceActor.NodeGeneration,
                ActorAuthorityOwnerGeneration: source.AuthorityOwnerGeneration,
                ActorOwnerLeaseGeneration: sourceActor.OwnerLeaseGeneration,
                Entry: true,
                targetSpotId,
                entrySpot.ObjectGeneration,
                node.RoutingId,
                node.LifecycleGeneration,
                targetSpotAuthorityOwnerGeneration,
                ownerLease
            );
            var admissionReply = await runtime.AdmitCanonicalActorJoinAsync(
                targetSpotId,
                admissionRequest,
                payload: null,
                CancellationToken.None
            );
            Assert.True(admissionReply.Accepted);
            var handoffId = ZLinkRemoteActorJoinPackets.CreateCanonicalHandoffId(
                admissionRequest.Actor.NodeRid,
                admissionRequest.Actor.ActorId,
                admissionRequest.Actor.ObjectGeneration,
                admissionRequest.ActorNodeGeneration,
                admissionRequest.Correlation
            );
            var relocationId = Guid.ParseExact(handoffId, "N");
            var boundRoute = new ZLinkRemoteActorBoundSessionRoute(
                sessionOwnerRid,
                sessionRid,
                ZLinkActorBoundSessionBindingToken.Canonical(
                    sessionOwnerRid,
                    2,
                    ownerToken.OwnerId,
                    ownerLease,
                    sessionRid,
                    3
                ),
                BindingGeneration: 3,
                source.ObjectGeneration,
                source.AuthorityOwnerGeneration,
                MeshName: "entry",
                TargetNodeGeneration: sourceActor.NodeGeneration,
                OwnerLeaseGeneration: sourceActor.OwnerLeaseGeneration,
                SessionOwnerNodeGeneration: 2,
                AcceptedHighWater: 0,
                SessionOwnerId: ownerToken.OwnerId,
                SessionOwnerLeaseGeneration: ownerLease
            );
            var prefixFrames = new[]
            {
                CreateRouteOrderSendFrame(
                    node.RoutingId,
                    "prefix-work",
                    "prefix-1",
                    arrivalIndex: 1,
                    ownerToken.OwnerId,
                    ownerLease,
                    node.LifecycleGeneration
                ),
                CreateRouteOrderSendFrame(
                    node.RoutingId,
                    "prefix-work",
                    "prefix-2",
                    arrivalIndex: 2,
                    ownerToken.OwnerId,
                    ownerLease,
                    node.LifecycleGeneration
                ),
            };
            var acceptedPrefixRecords = prefixFrames
                .Select(frame => new ZLinkActorAcceptedRecord(frame, frame.RequestSource!.Value))
                .ToArray();
            var joinRequest = new ZLinkRemoteActorJoinRequest(
                actorRef.ActorId,
                "probe",
                handoffId,
                boundRoute.NodeRid?.ToBytes().ToArray(),
                boundRoute.SessionRid?.ToBytes().ToArray(),
                ZLinkRemoteActorJoinPackets.RecreateRelocationContentType,
                ZLinkStandaloneActorRelocationPrecommitCoordinator.DirectTransferReference,
                0,
                relocationId,
                1,
                new byte[32],
                "application/json",
                [],
                prefixFrames,
                sourceActor.CurrentSpotId,
                node.RoutingId.ToBytes().ToArray(),
                source.ObjectGeneration,
                source.AuthorityOwnerGeneration,
                BoundSessionBindingToken: boundRoute.BindingToken,
                BoundSessionBindingGeneration: boundRoute.BindingGeneration,
                BoundSessionObjectGeneration: boundRoute.ObjectGeneration,
                BoundSessionAuthorityOwnerGeneration: boundRoute.AuthorityOwnerGeneration,
                BoundSessionMeshName: boundRoute.MeshName,
                BoundSessionTargetNodeGeneration: boundRoute.TargetNodeGeneration,
                BoundSessionOwnerLeaseGeneration: boundRoute.OwnerLeaseGeneration,
                BoundSessionOwnerNodeGeneration: boundRoute.SessionOwnerNodeGeneration,
                BoundSessionAcceptedHighWater: boundRoute.AcceptedHighWater,
                BoundSessionSessionOwnerId: boundRoute.SessionOwnerId,
                BoundSessionSessionOwnerLeaseGeneration: boundRoute.SessionOwnerLeaseGeneration,
                ReservationToken: admissionReply.ReservationToken,
                ReservedPayloadBytes: admissionReply.ReservedPayloadBytes,
                TargetNodeRid: node.RoutingId.ToBytes().ToArray(),
                TargetNodeGeneration: node.LifecycleGeneration,
                TargetSpotGeneration: entrySpot.ObjectGeneration,
                TargetAuthorityOwnerGeneration: targetAuthorityOwnerGeneration,
                TargetSpotAuthorityOwnerGeneration: targetSpotAuthorityOwnerGeneration,
                RelocationCoordinatorOwnerId: ownerToken.OwnerId,
                RelocationCoordinatorLeaseGeneration: ownerLease,
                RelocationCoordinatorNodeRid: node.RoutingId.ToBytes().ToArray(),
                RelocationCoordinatorNodeGeneration: node.LifecycleGeneration,
                RelocationCoordinatorExpectedAuthorityStoreVersion: source.StoreVersion,
                ActorNodeGeneration: sourceActor.NodeGeneration,
                ExpectedOwnerLeaseGeneration: sourceActor.OwnerLeaseGeneration,
                TargetAttemptGeneration: 1
            );
            var recovery = new ZLinkActorRelocationRecoveryRecord(
                joinRequest,
                targetSpotId,
                node.RoutingId.ToBytes().ToArray(),
                node.LifecycleGeneration,
                entrySpot.ObjectGeneration,
                targetAuthorityOwnerGeneration,
                targetSpotAuthorityOwnerGeneration,
                2,
                null,
                [],
                CompletionRequested: true
            );
            var destination = new ZLinkStandaloneActorRelocationDestination(
                targetSpotId,
                entrySpot.ObjectGeneration,
                ZLinkSpotKind.Entry,
                node.RoutingId,
                node.LifecycleGeneration,
                "entry",
                new ZLinkLocationOwnerToken(ownerToken.OwnerId, ownerToken.LeaseGeneration)
            );
            var preparedRoot = ZLinkCanonicalActorRelocationWriter.CreateInitial(
                ZLinkStandaloneActorRelocationRuntime.CreateImmutableRoot(
                    source,
                    sourceActor,
                    destination,
                    relocationId,
                    ReadOnlyMemory<byte>.Empty,
                    acceptedPrefixRecords,
                    boundRoute,
                    recovery
                ),
                applicationVersion: 1
            );
            var idBytes = relocationId.ToByteArray(bigEndian: true);
            var targetAuthority = sourceActor with
            {
                State = ZLinkActorAuthorityState.Ready,
                CurrentSpotId = targetSpotId,
                CurrentSpotGeneration = entrySpot.ObjectGeneration,
                CurrentSpotKind = ZLinkSpotKind.Entry,
                NodeRid = node.RoutingId,
                NodeGeneration = node.LifecycleGeneration,
                OwnerId = ownerToken.OwnerId,
                OwnerLeaseGeneration = ownerLease,
            };
            var targetAppPayload = ZLinkActorAuthorityPayloadCodec.Encode(targetAuthority);
            var committedPayload =
                ZLinkCanonicalRelocationAuthorityStateCodec.ReplaceRelocationState(
                    targetAppPayload,
                    new ZLinkCanonicalRelocationAuthorityState(
                        System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian(idBytes),
                        System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian(
                            idBytes.AsSpan(8)
                        ),
                        1,
                        sourceActor.NodeRid.ToHex(),
                        sourceActor.NodeGeneration,
                        source.OwnerId,
                        checked((ulong)source.OwnerLeaseGeneration),
                        node.RoutingId.ToHex(),
                        node.LifecycleGeneration,
                        ownerToken.OwnerId,
                        ownerLease,
                        ownerToken.OwnerId,
                        ownerLease,
                        sourceActor.NodeRid.ToHex(),
                        sourceActor.NodeGeneration,
                        ZLinkServiceWireCodec.ToPersistedRelocationPhase(
                            Pb.RelocationPhase.Activated
                        ),
                        ZLinkStandaloneActorRelocationPrecommitCoordinator.DirectTransferReference,
                        0,
                        1
                    )
                    {
                        AggregateGeneration = preparedRoot.AggregateGeneration,
                        CoordinatorExpectedAuthorityStoreVersion = source.StoreVersion,
                    },
                    preparedRoot
                );
            var committedSnapshot = Assert
                .IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                    await store.CompareExchangeAuthorityAsync(
                        key,
                        source.StoreVersion,
                        new ZLinkAuthorityMutation.Put(
                            committedPayload,
                            ZLinkAuthorityGenerationTransition.NewOwner,
                            new ZLinkLocationOwnerToken(
                                ownerToken.OwnerId,
                                ownerToken.LeaseGeneration
                            ),
                            source.Allocation
                        )
                    )
                )
                .Snapshot;
            joinRequest = joinRequest with
            {
                RelocationAggregateId = preparedRoot.AggregateId,
                RelocationAggregateGeneration = preparedRoot.AggregateGeneration,
                RelocationInventoryDigest = preparedRoot.InventoryDigest.ToArray(),
            };

            var actorState = runtime.GetOrCreateActorState(actorRef.ActorId);
            await runtime
                ._actorSessionManager.PrepareForTransferredActivationAsync(
                    actorState,
                    CancellationToken.None
                )
                .ConfigureAwait(false);
            var relocationAdapter = ZLinkActorRelocationRegistry.TryResolve(
                runtime.Registration,
                "probe",
                node.RoutingId,
                out var resolvedRelocation
            )
                ? resolvedRelocation
                : throw new InvalidOperationException("probe relocation adapter is missing.");
            _ = await runtime
                ._actorSessionManager.RelocateAndBindActorAsync(
                    actorRef.ActorId,
                    "probe",
                    relocationAdapter,
                    ReadOnlyMemory<byte>.Empty,
                    source.ObjectGeneration,
                    source.AuthorityOwnerGeneration,
                    ZLinkActorClaimMode.StagedRelocation,
                    publishActorRef: false,
                    CancellationToken.None
                )
                .ConfigureAwait(false);
            Assert.True(actorState.Handoff.Import(joinRequest).OwnsImport);
            actorState.Handoff.MarkAuthorityCommitted(
                handoffId,
                source.ObjectGeneration,
                actorState.NativeActorRef!.Value.Generation
            );
            actorState.StageRelocationSessionRoute(
                handoffId,
                boundRoute,
                ZLinkRemoteActorJoinPackets.DecodeSessionRelocationContext(joinRequest)
            );
            actorState.MarkRelocationSessionAuthorityCommitted(
                handoffId,
                actorState.NativeActorRef!.Value,
                committedSnapshot.AuthorityOwnerGeneration,
                ZLinkMeshName.FromBoundary("entry", "meshName"),
                node.LifecycleGeneration,
                ownerLease
            );
            Assert.Empty(events);
            Assert.Empty(node.RoutedActors);
            Assert.False(actorState.Handoff.IsImportedReplayPrepared(handoffId));
            Assert.False(actorState.Handoff.IsTargetDispatchOpen(handoffId));

            Task? drainAtSend = null;
            bool? prefixMergedAtSend = null;
            bool? dispatchOpenAtSend = null;
            bool? joinedBeforeSend = null;
            bool? handlersIdleAtSend = null;
            var dispatchOpened = 0;
            var normalized = 0;
            node.OnRouteSessionRelocation = (_, _, _) =>
            {
                drainAtSend = actorState.Handoff.GetCanonicalMaintenanceDrain(handoffId);
                prefixMergedAtSend = actorState.Handoff.IsImportedReplayPrepared(handoffId);
                dispatchOpenAtSend = actorState.Handoff.IsTargetDispatchOpen(handoffId);
                joinedBeforeSend = events.Contains("joined");
                handlersIdleAtSend = !events.Any(static e =>
                    e.StartsWith("work:", StringComparison.Ordinal)
                );
                events.Enqueue("command44");
                return ValueTask.CompletedTask;
            };

            await runtime.CompleteDirectCanonicalRoutedActorJoinAsync(
                targetSpotId,
                actorState,
                joinRequest,
                recovery,
                targetAuthority.MeshName,
                () =>
                    runtime.QueueCanonicalStandaloneActorFrames(
                        actorState,
                        targetAuthority,
                        preparedRoot,
                        handoffId,
                        committedSnapshot,
                        prefixFrames
                    ),
                _ => ValueTask.CompletedTask,
                CancellationToken.None,
                () => Interlocked.Increment(ref dispatchOpened),
                () => Interlocked.Increment(ref normalized),
                () =>
                    runtime.CompleteCanonicalRoutedActorJoinLifecycleAsync(
                        targetSpotId,
                        actorState,
                        joinRequest,
                        recovery,
                        previousMembership: null,
                        committedSnapshot.AuthorityOwnerGeneration,
                        CancellationToken.None,
                        committedSnapshot,
                        ownsCompletion: true
                    )
            );

            Assert.NotNull(drainAtSend);
            Assert.Equal(true, prefixMergedAtSend);
            Assert.Equal(false, dispatchOpenAtSend);
            Assert.Equal(false, joinedBeforeSend);
            Assert.Equal(true, handlersIdleAtSend);
            Assert.Equal<string>([actorRef.ActorId], node.RoutedActors);
            Assert.Equal(1, Volatile.Read(ref dispatchOpened));
            Assert.True(actorState.Handoff.IsTargetDispatchOpen(handoffId));
            await drainAtSend!.WaitAsync(TimeSpan.FromSeconds(5));
            var ordered = events.ToArray();
            var command44Index = Array.IndexOf(ordered, "command44");
            var joinedIndex = Array.IndexOf(ordered, "joined");
            Assert.True(command44Index >= 0 && joinedIndex > command44Index);
            Assert.Equal<string>(
                ["work:prefix-1", "work:prefix-2"],
                ordered.Where(static e => e.StartsWith("work:", StringComparison.Ordinal))
            );
            Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
                await Assert.IsType<ProbeActor>(actorState.Actor).JoinCompletion.Task
            );
        }
        finally
        {
            RouteOrderProbeEntrySpot.SharedEvents = null;
            RouteOrderProbeEntrySpot.NextJoinedBehavior = null;
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Standalone_actor_relocation_sends_command44_after_prefix_merge_and_before_dispatch_open(
        bool failReplyFrameCreation
    )
    {
        var node = new RouteBarrierCapturingSpotNode();
        var probe = new DispatchProbe();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            dispatchProbe: probe,
            actorRelocationEnabled: true
        );
        try
        {
            var store = runtime.Registration.Locations.ResolveStore()!;
            var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorRef.ActorId);
            var source = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
                .Snapshot;
            Assert.True(
                ZLinkActorAuthorityPayloadCodec.TryDecode(source.Payload.Span, out var sourceActor)
            );
            var ownerToken = runtime.LocationLifecycle!.OwnerToken;
            var ownerLease = checked((ulong)ownerToken.LeaseGeneration);
            var entrySpot = runtime.GetSpotNodeRuntime("entry").EntrySpotActivation!;
            var relocationId = Guid.NewGuid();
            var handoffId = relocationId.ToString("N");
            var prefixFrames = new[]
            {
                CreateRouteOrderSendFrame(
                    node.RoutingId,
                    "first",
                    "first",
                    arrivalIndex: 1,
                    ownerToken.OwnerId,
                    ownerLease,
                    node.LifecycleGeneration
                ),
                CreateRouteOrderSendFrame(
                    node.RoutingId,
                    "second",
                    "second",
                    arrivalIndex: 2,
                    ownerToken.OwnerId,
                    ownerLease,
                    node.LifecycleGeneration
                ),
            }
                .Concat(
                    failReplyFrameCreation
                        ? new[]
                        {
                            CreateRouteOrderReplyFrame(
                                node.RoutingId,
                                actorRef.ActorId,
                                actorRef.Generation,
                                ownerToken.OwnerId,
                                ownerLease,
                                node.LifecycleGeneration
                            ),
                        }
                        : Array.Empty<ZLinkActorHandoffFrame>()
                )
                .ToArray();
            var acceptedPrefixRecords = prefixFrames
                .Select(frame => new ZLinkActorAcceptedRecord(frame, frame.RequestSource!.Value))
                .ToArray();
            var boundRoute = new ZLinkRemoteActorBoundSessionRoute(
                RoutingId.From("session-owner-node"),
                RoutingId.From("standalone-session"),
                "standalone-token",
                BindingGeneration: 2,
                source.ObjectGeneration,
                source.AuthorityOwnerGeneration,
                MeshName: "entry",
                TargetNodeGeneration: node.LifecycleGeneration,
                OwnerLeaseGeneration: ownerLease,
                SessionOwnerNodeGeneration: 1,
                AcceptedHighWater: 0,
                SessionOwnerId: ownerToken.OwnerId,
                SessionOwnerLeaseGeneration: ownerLease
            );
            var targetAuthority = sourceActor with
            {
                State = ZLinkActorAuthorityState.Ready,
                CurrentSpotId = entrySpot.SpotId,
                CurrentSpotGeneration = entrySpot.ObjectGeneration,
                CurrentSpotKind = ZLinkSpotKind.Entry,
                NodeRid = node.RoutingId,
                NodeGeneration = node.LifecycleGeneration,
                OwnerId = ownerToken.OwnerId,
                OwnerLeaseGeneration = ownerLease,
            };
            var destination = new ZLinkStandaloneActorRelocationDestination(
                entrySpot.SpotId,
                entrySpot.ObjectGeneration,
                ZLinkSpotKind.Entry,
                node.RoutingId,
                node.LifecycleGeneration,
                "entry",
                new ZLinkLocationOwnerToken(ownerToken.OwnerId, ownerToken.LeaseGeneration)
            );
            var root = ZLinkCanonicalActorRelocationWriter.CreateInitial(
                ZLinkStandaloneActorRelocationRuntime.CreateImmutableRoot(
                    source,
                    sourceActor,
                    destination,
                    relocationId,
                    ReadOnlyMemory<byte>.Empty,
                    acceptedPrefixRecords,
                    boundRoute,
                    remoteJoinRecovery: null
                ),
                applicationVersion: 1
            );
            var idBytes = relocationId.ToByteArray(bigEndian: true);
            var targetAuthorityOwnerGeneration = source.AuthorityOwnerGeneration + 1;
            var committedPayload =
                ZLinkCanonicalRelocationAuthorityStateCodec.ReplaceRelocationState(
                    ZLinkActorAuthorityPayloadCodec.Encode(targetAuthority),
                    new ZLinkCanonicalRelocationAuthorityState(
                        System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian(idBytes),
                        System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian(
                            idBytes.AsSpan(8)
                        ),
                        1,
                        sourceActor.NodeRid.ToHex(),
                        sourceActor.NodeGeneration,
                        source.OwnerId,
                        checked((ulong)source.OwnerLeaseGeneration),
                        node.RoutingId.ToHex(),
                        node.LifecycleGeneration,
                        ownerToken.OwnerId,
                        ownerLease,
                        ownerToken.OwnerId,
                        ownerLease,
                        sourceActor.NodeRid.ToHex(),
                        sourceActor.NodeGeneration,
                        ZLinkServiceWireCodec.ToPersistedRelocationPhase(
                            Pb.RelocationPhase.Activated
                        ),
                        ZLinkStandaloneActorRelocationPrecommitCoordinator.DirectTransferReference,
                        0,
                        1
                    )
                    {
                        AggregateGeneration = root.AggregateGeneration,
                        CoordinatorExpectedAuthorityStoreVersion = source.StoreVersion,
                    },
                    root
                );
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                await store.CompareExchangeAuthorityAsync(
                    key,
                    source.StoreVersion,
                    new ZLinkAuthorityMutation.Put(
                        committedPayload,
                        ZLinkAuthorityGenerationTransition.NewOwner,
                        new ZLinkLocationOwnerToken(ownerToken.OwnerId, ownerToken.LeaseGeneration),
                        source.Allocation
                    )
                )
            );
            _ = RegisterProbeActor(runtime, actorRef);
            var reservationReleases = 0;
            if (failReplyFrameCreation)
            {
                var route = prefixFrames[^1].RouteContext;
                var request = new Pb.ActorRequest
                {
                    Operation = new()
                    {
                        High = route.OperationId.High,
                        Low = route.OperationId.Low,
                    },
                    BoundSessionTail = new()
                    {
                        SourceBindingGeneration = 2,
                        SourceSessionSequence = 3,
                    },
                };
                runtime
                    .GetSpotNodeRuntime("entry")
                    .Node.RequestOperations.RegisterBoundRequest(
                        request,
                        static (_, _) => ValueTask.CompletedTask,
                        CancellationToken.None,
                        reserveReply: static () => Task.CompletedTask,
                        releaseReplyReservation: () =>
                            Interlocked.Increment(ref reservationReleases)
                    );
            }
            var actorState = runtime.GetOrCreateActorState(actorRef.ActorId);
            actorState.Handoff.BeginCanonicalMaintenanceImport(handoffId, prefixFrames);
            actorState.Handoff.MarkAuthorityCommitted(
                handoffId,
                source.ObjectGeneration,
                actorRef.Generation
            );
            actorState.StageRelocationSessionRoute(
                handoffId,
                boundRoute,
                ZLinkSessionRelocationContext.Create(
                    relocationId,
                    ownerToken.OwnerId,
                    ownerLease,
                    sourceActor.NodeRid,
                    sourceActor.NodeGeneration,
                    source.StoreVersion
                )
            );
            actorState.MarkRelocationSessionAuthorityCommitted(
                handoffId,
                actorRef,
                targetAuthorityOwnerGeneration,
                ZLinkMeshName.FromBoundary("entry", "meshName"),
                node.LifecycleGeneration,
                ownerLease
            );

            Task? drainAtSend = null;
            bool? prefixMergedAtSend = null;
            bool? dispatchOpenAtSend = null;
            bool? handlersIdleAtSend = null;
            var dispatchOpenedCount = 0;
            node.OnRouteSessionRelocation = (_, _, _) =>
            {
                drainAtSend = actorState.Handoff.GetCanonicalMaintenanceDrain(handoffId);
                prefixMergedAtSend = actorState.Handoff.IsImportedReplayPrepared(handoffId);
                dispatchOpenAtSend = actorState.Handoff.IsTargetDispatchOpen(handoffId);
                handlersIdleAtSend = probe.Events.IsEmpty;
                return ValueTask.CompletedTask;
            };

            if (failReplyFrameCreation)
                probe.ReleaseActorAFirst.TrySetResult();

            await runtime.CompleteStandaloneActorRelocationTargetAsync(
                actorState,
                targetAuthority,
                targetAttemptGeneration: 1,
                root,
                handoffId,
                CancellationToken.None,
                acceptedFrames: prefixFrames,
                dispatchOpened: () => Interlocked.Increment(ref dispatchOpenedCount)
            );

            if (failReplyFrameCreation)
            {
                Assert.NotNull(drainAtSend);
                await Assert.ThrowsAsync<Systems.Zlink.Stream.Connector.Contracts.ZlinkStreamException>(
                    () =>
                        drainAtSend!.WaitAsync(TimeSpan.FromSeconds(5))
                );
                Assert.Equal(1, Volatile.Read(ref reservationReleases));
                return;
            }

            Assert.NotNull(drainAtSend);
            Assert.Equal(true, prefixMergedAtSend);
            Assert.Equal(false, dispatchOpenAtSend);
            Assert.Equal(true, handlersIdleAtSend);
            Assert.Equal<string>([actorRef.ActorId], node.RoutedActors);
            Assert.Equal(1, Volatile.Read(ref dispatchOpenedCount));
            Assert.True(actorState.Handoff.IsTargetDispatchOpen(handoffId));
            probe.ReleaseActorAFirst.TrySetResult();
            await drainAtSend!.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal<string>(
                [$"{actorRef.ActorId}:first:start", $"{actorRef.ActorId}:second:start"],
                probe.Events.Where(static e => e.EndsWith(":start", StringComparison.Ordinal))
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Direct_remote_join_lifecycle_infrastructure_failure_delivers_failed_without_accepted_or_dispatch_open()
    {
        var node = new RouteBarrierCapturingSpotNode();
        RouteOrderProbeEntrySpot.SharedEvents = null;
        RouteOrderProbeEntrySpot.NextJoinedBehavior = null;
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            actorRelocationEnabled: true,
            entrySpotType: typeof(RouteOrderProbeEntrySpot)
        );
        var entrySpotStopped = false;
        try
        {
            var store = runtime.Registration.Locations.ResolveStore()!;
            var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorRef.ActorId);
            var existing = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await store.ReadAuthorityAsync(key)
            );
            _ = RegisterProbeActor(runtime, actorRef);
            var actorState = runtime.GetOrCreateActorState(actorRef.ActorId);
            var relocationId = Guid.NewGuid();
            var handoffId = relocationId.ToString("N");
            var entrySpot = runtime.GetSpotNodeRuntime("entry").EntrySpotActivation!;
            var request = new ZLinkRemoteActorJoinRequest(
                actorRef.ActorId,
                "probe",
                handoffId,
                null,
                null,
                ZLinkRemoteActorJoinPackets.RecreateRelocationContentType,
                ZLinkStandaloneActorRelocationPrecommitCoordinator.DirectTransferReference,
                0,
                relocationId,
                1,
                new byte[32],
                "application/json",
                [],
                [],
                "source-spot",
                node.RoutingId.ToBytes().ToArray(),
                actorRef.Generation,
                1,
                TargetNodeRid: node.RoutingId.ToBytes().ToArray(),
                TargetNodeGeneration: node.LifecycleGeneration,
                TargetSpotGeneration: entrySpot.ObjectGeneration,
                TargetAuthorityOwnerGeneration: 2,
                TargetSpotAuthorityOwnerGeneration: 2
            );
            var recovery = new ZLinkActorRelocationRecoveryRecord(
                request,
                entrySpot.SpotId,
                node.RoutingId.ToBytes().ToArray(),
                node.LifecycleGeneration,
                entrySpot.ObjectGeneration,
                2,
                2,
                2,
                null,
                [],
                CompletionRequested: true
            );
            Assert.True(actorState.Handoff.Import(request).OwnsImport);
            actorState.Handoff.MarkAuthorityCommitted(
                handoffId,
                actorRef.Generation,
                actorRef.Generation
            );
            // Stop the target Entry Spot serial queue so lifecycle dispatch fails as an
            // infrastructure failure rather than an OnJoinedActor callback exception
            // (callback exceptions keep the committed Accepted Join per §4).
            entrySpot.RequestStop();
            entrySpotStopped = true;
            var dispatchOpened = 0;
            var normalized = 0;

            await runtime.CompleteDirectCanonicalRoutedActorJoinAsync(
                entrySpot.SpotId,
                actorState,
                request,
                recovery,
                "entry",
                () => Task.CompletedTask,
                _ => ValueTask.CompletedTask,
                CancellationToken.None,
                () => Interlocked.Increment(ref dispatchOpened),
                () => Interlocked.Increment(ref normalized),
                () =>
                    runtime.CompleteCanonicalRoutedActorJoinLifecycleAsync(
                        entrySpot.SpotId,
                        actorState,
                        request,
                        recovery,
                        previousMembership: null,
                        committedAuthorityOwnerGeneration: 2,
                        CancellationToken.None,
                        existing.Snapshot,
                        ownsCompletion: true
                    )
            );

            Assert.Equal(0, Volatile.Read(ref dispatchOpened));
            Assert.True(actorState.Handoff.IsTargetFailed(handoffId));
            Assert.False(actorState.Handoff.IsTargetDispatchOpen(handoffId));
            Assert.IsType<ZLinkActorJoinCompletion.Failed>(
                await Assert.IsType<ProbeActor>(actorState.Actor).JoinCompletion.Task
            );
        }
        finally
        {
            RouteOrderProbeEntrySpot.NextJoinedBehavior = null;
            try
            {
                await runtime.StopAsync(CancellationToken.None);
            }
            catch (ZLinkFrameworkException failure)
                when (entrySpotStopped && failure.Kind == ZLinkFrameworkErrorKind.ShuttingDown)
            {
                // The test intentionally stopped the Entry Spot serial queue to trigger
                // a lifecycle infrastructure failure before runtime shutdown.
            }
        }
    }

    [Fact]
    public async Task Direct_remote_join_releases_completion_ownership_when_canceled_before_route_send()
    {
        var node = new RouteBarrierCapturingSpotNode();
        var events = new ConcurrentQueue<string>();
        RouteOrderProbeEntrySpot.SharedEvents = events;
        RouteOrderProbeEntrySpot.NextJoinedBehavior = null;
        using var firstCompletionCts = new CancellationTokenSource();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            entrySpotType: typeof(RouteOrderProbeEntrySpot),
            actorRelocationEnabled: true
        );
        try
        {
            var store = runtime.Registration.Locations.ResolveStore()!;
            var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorRef.ActorId);
            var source = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
                .Snapshot;
            Assert.True(
                ZLinkActorAuthorityPayloadCodec.TryDecode(source.Payload.Span, out var sourceActor)
            );
            var ownerToken = runtime.LocationLifecycle!.OwnerToken;
            var ownerLease = checked((ulong)ownerToken.LeaseGeneration);
            var entrySpot = runtime.GetSpotNodeRuntime("entry").EntrySpotActivation!;
            var targetAuthorityOwnerGeneration = source.AuthorityOwnerGeneration + 1;
            var targetSpotAuthorityOwnerGeneration = node.LifecycleGeneration;
            var targetSpotId = entrySpot.SpotId;
            var admissionRequest = new ActorJoinRequest(
                106,
                new ActorRef(actorRef.ActorId, source.ObjectGeneration, "entry", node.RoutingId),
                ActorNodeGeneration: sourceActor.NodeGeneration,
                ActorAuthorityOwnerGeneration: source.AuthorityOwnerGeneration,
                ActorOwnerLeaseGeneration: sourceActor.OwnerLeaseGeneration,
                Entry: true,
                targetSpotId,
                entrySpot.ObjectGeneration,
                node.RoutingId,
                node.LifecycleGeneration,
                targetSpotAuthorityOwnerGeneration,
                ownerLease
            );
            var admissionReply = await runtime.AdmitCanonicalActorJoinAsync(
                targetSpotId,
                admissionRequest,
                payload: null,
                CancellationToken.None
            );
            Assert.True(admissionReply.Accepted);
            var handoffId = ZLinkRemoteActorJoinPackets.CreateCanonicalHandoffId(
                admissionRequest.Actor.NodeRid,
                admissionRequest.Actor.ActorId,
                admissionRequest.Actor.ObjectGeneration,
                admissionRequest.ActorNodeGeneration,
                admissionRequest.Correlation
            );
            var relocationId = Guid.ParseExact(handoffId, "N");
            var cancelSessionOwnerRid = RoutingId.From("session-owner-node");
            var cancelSessionRid = RoutingId.From("routed-cancel-session");
            var boundRoute = new ZLinkRemoteActorBoundSessionRoute(
                cancelSessionOwnerRid,
                cancelSessionRid,
                ZLinkActorBoundSessionBindingToken.Canonical(
                    cancelSessionOwnerRid,
                    2,
                    ownerToken.OwnerId,
                    ownerLease,
                    cancelSessionRid,
                    3
                ),
                BindingGeneration: 3,
                source.ObjectGeneration,
                source.AuthorityOwnerGeneration,
                MeshName: "entry",
                TargetNodeGeneration: sourceActor.NodeGeneration,
                OwnerLeaseGeneration: sourceActor.OwnerLeaseGeneration,
                SessionOwnerNodeGeneration: 2,
                AcceptedHighWater: 0,
                SessionOwnerId: ownerToken.OwnerId,
                SessionOwnerLeaseGeneration: ownerLease
            );
            var joinRequest = new ZLinkRemoteActorJoinRequest(
                actorRef.ActorId,
                "probe",
                handoffId,
                boundRoute.NodeRid?.ToBytes().ToArray(),
                boundRoute.SessionRid?.ToBytes().ToArray(),
                ZLinkRemoteActorJoinPackets.RecreateRelocationContentType,
                ZLinkStandaloneActorRelocationPrecommitCoordinator.DirectTransferReference,
                0,
                relocationId,
                1,
                new byte[32],
                "application/json",
                [],
                [],
                sourceActor.CurrentSpotId,
                node.RoutingId.ToBytes().ToArray(),
                source.ObjectGeneration,
                source.AuthorityOwnerGeneration,
                BoundSessionBindingToken: boundRoute.BindingToken,
                BoundSessionBindingGeneration: boundRoute.BindingGeneration,
                BoundSessionObjectGeneration: boundRoute.ObjectGeneration,
                BoundSessionAuthorityOwnerGeneration: boundRoute.AuthorityOwnerGeneration,
                BoundSessionMeshName: boundRoute.MeshName,
                BoundSessionTargetNodeGeneration: boundRoute.TargetNodeGeneration,
                BoundSessionOwnerLeaseGeneration: boundRoute.OwnerLeaseGeneration,
                BoundSessionOwnerNodeGeneration: boundRoute.SessionOwnerNodeGeneration,
                BoundSessionAcceptedHighWater: boundRoute.AcceptedHighWater,
                BoundSessionSessionOwnerId: boundRoute.SessionOwnerId,
                BoundSessionSessionOwnerLeaseGeneration: boundRoute.SessionOwnerLeaseGeneration,
                ReservationToken: admissionReply.ReservationToken,
                ReservedPayloadBytes: admissionReply.ReservedPayloadBytes,
                TargetNodeRid: node.RoutingId.ToBytes().ToArray(),
                TargetNodeGeneration: node.LifecycleGeneration,
                TargetSpotGeneration: entrySpot.ObjectGeneration,
                TargetAuthorityOwnerGeneration: targetAuthorityOwnerGeneration,
                TargetSpotAuthorityOwnerGeneration: targetSpotAuthorityOwnerGeneration,
                RelocationCoordinatorOwnerId: ownerToken.OwnerId,
                RelocationCoordinatorLeaseGeneration: ownerLease,
                RelocationCoordinatorNodeRid: node.RoutingId.ToBytes().ToArray(),
                RelocationCoordinatorNodeGeneration: node.LifecycleGeneration,
                RelocationCoordinatorExpectedAuthorityStoreVersion: source.StoreVersion,
                ActorNodeGeneration: sourceActor.NodeGeneration,
                ExpectedOwnerLeaseGeneration: sourceActor.OwnerLeaseGeneration,
                TargetAttemptGeneration: 1
            );
            var recovery = new ZLinkActorRelocationRecoveryRecord(
                joinRequest,
                targetSpotId,
                node.RoutingId.ToBytes().ToArray(),
                node.LifecycleGeneration,
                entrySpot.ObjectGeneration,
                targetAuthorityOwnerGeneration,
                targetSpotAuthorityOwnerGeneration,
                2,
                null,
                [],
                CompletionRequested: true
            );
            var destination = new ZLinkStandaloneActorRelocationDestination(
                targetSpotId,
                entrySpot.ObjectGeneration,
                ZLinkSpotKind.Entry,
                node.RoutingId,
                node.LifecycleGeneration,
                "entry",
                new ZLinkLocationOwnerToken(ownerToken.OwnerId, ownerToken.LeaseGeneration)
            );
            var preparedRoot = ZLinkCanonicalActorRelocationWriter.CreateInitial(
                ZLinkStandaloneActorRelocationRuntime.CreateImmutableRoot(
                    source,
                    sourceActor,
                    destination,
                    relocationId,
                    ReadOnlyMemory<byte>.Empty,
                    [],
                    boundRoute,
                    recovery
                ),
                applicationVersion: 1
            );
            var idBytes = relocationId.ToByteArray(bigEndian: true);
            var targetAuthority = sourceActor with
            {
                State = ZLinkActorAuthorityState.Ready,
                CurrentSpotId = targetSpotId,
                CurrentSpotGeneration = entrySpot.ObjectGeneration,
                CurrentSpotKind = ZLinkSpotKind.Entry,
                NodeRid = node.RoutingId,
                NodeGeneration = node.LifecycleGeneration,
                OwnerId = ownerToken.OwnerId,
                OwnerLeaseGeneration = ownerLease,
            };
            var targetAppPayload = ZLinkActorAuthorityPayloadCodec.Encode(targetAuthority);
            var committedPayload =
                ZLinkCanonicalRelocationAuthorityStateCodec.ReplaceRelocationState(
                    targetAppPayload,
                    new ZLinkCanonicalRelocationAuthorityState(
                        System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian(idBytes),
                        System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian(
                            idBytes.AsSpan(8)
                        ),
                        1,
                        sourceActor.NodeRid.ToHex(),
                        sourceActor.NodeGeneration,
                        source.OwnerId,
                        checked((ulong)source.OwnerLeaseGeneration),
                        node.RoutingId.ToHex(),
                        node.LifecycleGeneration,
                        ownerToken.OwnerId,
                        ownerLease,
                        ownerToken.OwnerId,
                        ownerLease,
                        sourceActor.NodeRid.ToHex(),
                        sourceActor.NodeGeneration,
                        ZLinkServiceWireCodec.ToPersistedRelocationPhase(
                            Pb.RelocationPhase.Activated
                        ),
                        ZLinkStandaloneActorRelocationPrecommitCoordinator.DirectTransferReference,
                        0,
                        1
                    )
                    {
                        AggregateGeneration = preparedRoot.AggregateGeneration,
                        CoordinatorExpectedAuthorityStoreVersion = source.StoreVersion,
                    },
                    preparedRoot
                );
            var committedSnapshot = Assert
                .IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                    await store.CompareExchangeAuthorityAsync(
                        key,
                        source.StoreVersion,
                        new ZLinkAuthorityMutation.Put(
                            committedPayload,
                            ZLinkAuthorityGenerationTransition.NewOwner,
                            new ZLinkLocationOwnerToken(
                                ownerToken.OwnerId,
                                ownerToken.LeaseGeneration
                            ),
                            source.Allocation
                        )
                    )
                )
                .Snapshot;
            joinRequest = joinRequest with
            {
                RelocationAggregateId = preparedRoot.AggregateId,
                RelocationAggregateGeneration = preparedRoot.AggregateGeneration,
                RelocationInventoryDigest = preparedRoot.InventoryDigest.ToArray(),
            };
            var actorState = runtime.GetOrCreateActorState(actorRef.ActorId);
            await runtime
                ._actorSessionManager.PrepareForTransferredActivationAsync(
                    actorState,
                    CancellationToken.None
                )
                .ConfigureAwait(false);
            var relocationAdapter = ZLinkActorRelocationRegistry.TryResolve(
                runtime.Registration,
                "probe",
                node.RoutingId,
                out var resolvedRelocation
            )
                ? resolvedRelocation
                : throw new InvalidOperationException("probe relocation adapter is missing.");
            _ = await runtime
                ._actorSessionManager.RelocateAndBindActorAsync(
                    actorRef.ActorId,
                    "probe",
                    relocationAdapter,
                    ReadOnlyMemory<byte>.Empty,
                    source.ObjectGeneration,
                    source.AuthorityOwnerGeneration,
                    ZLinkActorClaimMode.StagedRelocation,
                    publishActorRef: false,
                    CancellationToken.None
                )
                .ConfigureAwait(false);
            Assert.True(actorState.Handoff.Import(joinRequest).OwnsImport);
            actorState.Handoff.MarkAuthorityCommitted(
                handoffId,
                source.ObjectGeneration,
                actorState.NativeActorRef!.Value.Generation
            );
            actorState.StageRelocationSessionRoute(
                handoffId,
                boundRoute,
                ZLinkRemoteActorJoinPackets.DecodeSessionRelocationContext(joinRequest)
            );
            actorState.MarkRelocationSessionAuthorityCommitted(
                handoffId,
                actorState.NativeActorRef!.Value,
                committedSnapshot.AuthorityOwnerGeneration,
                ZLinkMeshName.FromBoundary("entry", "meshName"),
                node.LifecycleGeneration,
                ownerLease
            );
            var routeAttempts = 0;
            node.OnRouteSessionRelocation = (_, _, _) =>
            {
                Interlocked.Increment(ref routeAttempts);
                events.Enqueue("command44");
                return ValueTask.CompletedTask;
            };
            var dispatchOpened = 0;
            var normalized = 0;

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                runtime
                    .CompleteDirectCanonicalRoutedActorJoinAsync(
                        targetSpotId,
                        actorState,
                        joinRequest,
                        recovery,
                        targetAuthority.MeshName,
                        () =>
                        {
                            firstCompletionCts.Cancel();
                            return Task.CompletedTask;
                        },
                        _ => ValueTask.CompletedTask,
                        firstCompletionCts.Token,
                        () => Interlocked.Increment(ref dispatchOpened),
                        () => Interlocked.Increment(ref normalized),
                        () =>
                            runtime.CompleteCanonicalRoutedActorJoinLifecycleAsync(
                                targetSpotId,
                                actorState,
                                joinRequest,
                                recovery,
                                previousMembership: null,
                                committedSnapshot.AuthorityOwnerGeneration,
                                firstCompletionCts.Token,
                                committedSnapshot,
                                ownsCompletion: true
                            )
                    )
                    .AsTask()
            );
            Assert.Equal(0, Volatile.Read(ref routeAttempts));
            Assert.Empty(node.RoutedActors);
            Assert.Empty(events);
            Assert.Equal(0, Volatile.Read(ref dispatchOpened));
            Assert.False(actorState.Handoff.IsTargetDispatchOpen(handoffId));

            // Re-entering with the same completion inputs must reacquire ownership and succeed once.
            await runtime.CompleteDirectCanonicalRoutedActorJoinAsync(
                targetSpotId,
                actorState,
                joinRequest,
                recovery,
                targetAuthority.MeshName,
                () => Task.CompletedTask,
                _ => ValueTask.CompletedTask,
                CancellationToken.None,
                () => Interlocked.Increment(ref dispatchOpened),
                () => Interlocked.Increment(ref normalized),
                () =>
                    runtime.CompleteCanonicalRoutedActorJoinLifecycleAsync(
                        targetSpotId,
                        actorState,
                        joinRequest,
                        recovery,
                        previousMembership: null,
                        committedSnapshot.AuthorityOwnerGeneration,
                        CancellationToken.None,
                        committedSnapshot,
                        ownsCompletion: true
                    )
            );

            Assert.Equal(1, Volatile.Read(ref routeAttempts));
            Assert.Equal<string>([actorRef.ActorId], node.RoutedActors);
            Assert.Equal(1, Volatile.Read(ref dispatchOpened));
            Assert.True(actorState.Handoff.IsTargetDispatchOpen(handoffId));
            Assert.Equal<string>(["command44", "joined"], events);
            Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
                await Assert.IsType<ProbeActor>(actorState.Actor).JoinCompletion.Task
            );
        }
        finally
        {
            RouteOrderProbeEntrySpot.SharedEvents = null;
            RouteOrderProbeEntrySpot.NextJoinedBehavior = null;
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private static ZLinkActorHandoffFrame CreateRouteOrderSendFrame(
        RoutingId sourceNode,
        string packetName,
        string payload,
        long arrivalIndex,
        string ownerId,
        ulong ownerLease,
        ulong nodeGeneration,
        ulong operationIdHigh = 90
    )
    {
        var header = ZLinkStreamProtocolDefaults.EncodeHeader(
            new Systems.Zlink.Stream.Connector.Contracts.ZlinkStreamHeader(
                Systems.Zlink.Stream.Connector.Contracts.ZlinkStreamMessageKind.Send,
                Systems.Zlink.Stream.Connector.Contracts.ZlinkStreamCodec.Json,
                Systems.Zlink.Stream.Connector.Contracts.ZlinkStreamHeaderFlags.None,
                null,
                packetName,
                Systems.Zlink.Stream.Connector.Contracts.ZlinkStreamMetadata.Empty
            )
        );
        var sourceFence = new ZLinkServiceWireCodec.RequestSourceFence(
            ownerId,
            ownerLease,
            sourceNode,
            nodeGeneration
        );
        return new ZLinkActorHandoffFrame(
            Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
            [],
            0,
            sourceNode.ToBytes().ToArray(),
            [],
            checked((ulong)(arrivalIndex + 1)),
            0,
            header.ToArray(),
            System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(payload),
            arrivalIndex,
            new ZLinkBackendActorRouteContext(
                new MeshOperationId(operationIdHigh, checked((ulong)(arrivalIndex + 1))),
                0,
                nodeGeneration,
                1,
                ownerLease
            ),
            nodeGeneration,
            sourceFence,
            CanonicalEncodedLength: 1
        );
    }

    private static ZLinkActorHandoffFrame CreateRouteOrderReplyFrame(
        RoutingId sourceNode,
        string actorId,
        ulong actorGeneration,
        string ownerId,
        ulong ownerLease,
        ulong nodeGeneration
    )
    {
        var source = new ZLinkServiceWireCodec.RequestSourceFence(
            ownerId,
            ownerLease,
            sourceNode,
            nodeGeneration
        );
        var operation = new MeshOperationId(91, 92);
        var replyRouteId = operation.Low;
        var validHeader = ZLinkStreamProtocolDefaults
            .EncodeHeader(
                new Systems.Zlink.Stream.Connector.Contracts.ZlinkStreamHeader(
                    Systems.Zlink.Stream.Connector.Contracts.ZlinkStreamMessageKind.Request,
                    Systems.Zlink.Stream.Connector.Contracts.ZlinkStreamCodec.Json,
                    Systems.Zlink.Stream.Connector.Contracts.ZlinkStreamHeaderFlags.HasRequestSeq,
                    new Systems.Zlink.Stream.Connector.Contracts.ZlinkStreamRequestSeq(
                        replyRouteId
                    ),
                    "relocation-reply",
                    Systems.Zlink.Stream.Connector.Contracts.ZlinkStreamMetadata.Empty
                )
            )
            .ToArray();
        var header = new byte[validHeader.Length + 1 + byte.MaxValue];
        validHeader.CopyTo(header, 0);
        header[3] |= (byte)
            Systems.Zlink.Stream.Connector.Contracts.ZlinkStreamHeaderFlags.HasCorrelationId;
        header[validHeader.Length] = byte.MaxValue;
        Array.Fill(header, (byte)0xff, validHeader.Length + 1, byte.MaxValue);
        return new ZLinkActorHandoffFrame(
            Zlink.Framework.Runtime.Dispatch.ZLinkApplicationJobOrigin.Remote,
            [],
            0,
            sourceNode.ToBytes().ToArray(),
            [],
            replyRouteId,
            1,
            header,
            System.Text.Json.JsonSerializer.SerializeToUtf8Bytes("payload"),
            3,
            new ZLinkBackendActorRouteContext(
                operation,
                0,
                nodeGeneration,
                1,
                ownerLease,
                ReplyRequestId: replyRouteId,
                IsBoundSessionRoute: true
            ),
            nodeGeneration,
            source,
            replyRouteId,
            BoundSessionSource: new ZLinkActorBoundSessionHandoffFence(
                actorId,
                actorGeneration,
                RoutingId.From("standalone-session"),
                "standalone-token",
                2,
                3
            ),
            CanonicalEncodedLength: 1
        );
    }

    private sealed class RouteOrderProbeEntrySpot(IZLinkEntrySpotContext context)
        : IZLinkEntrySpot<ProbeActor>
    {
        internal static ConcurrentQueue<string>? SharedEvents { get; set; }
        internal static Func<CancellationToken, ValueTask>? NextJoinedBehavior { get; set; }

        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure() => ConfigureHandlers();

        private void ConfigureHandlers()
        {
            Context.Handlers.AddActorPacket<RouteOrderProbeEntrySendHandler, ProbeActor>(
                "prefix-work"
            );
            Context.Handlers.AddActorPacket<RouteOrderProbeEntryRequestHandler, ProbeActor>(
                "relocation-reply"
            );
        }

        public async ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        )
        {
            _ = actor;
            SharedEvents?.Enqueue("joined");
            if (NextJoinedBehavior is { } behavior)
                await behavior(cancellationToken).ConfigureAwait(false);
        }

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken)
        {
            _ = actor;
            _ = cancellationToken;
            return ValueTask.CompletedTask;
        }
    }

    private sealed class RouteOrderProbeEntrySendHandler
        : IZLinkEntrySpotActorSendHandler<RouteOrderProbeEntrySpot, ProbeActor, string>
    {
        public ValueTask HandleAsync(
            RouteOrderProbeEntrySpot entrySpot,
            ProbeActor actor,
            IZLinkMessageContext context,
            string message,
            CancellationToken cancellationToken
        )
        {
            _ = entrySpot;
            _ = actor;
            _ = context;
            _ = cancellationToken;
            RouteOrderProbeEntrySpot.SharedEvents?.Enqueue($"work:{message}");
            return ValueTask.CompletedTask;
        }
    }

    private sealed class RouteOrderProbeEntryRequestHandler
        : IZLinkEntrySpotActorRequestHandler<RouteOrderProbeEntrySpot, ProbeActor, string, string>
    {
        public ValueTask<string> HandleAsync(
            RouteOrderProbeEntrySpot entrySpot,
            ProbeActor actor,
            IZLinkMessageContext context,
            string request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(request);
    }

    private sealed class ProbeStateAdapter<TSpot> : IZLinkSpotRelocationAdapter<TSpot>
        where TSpot : RelocationInitializationProbe
    {
        public ValueTask<byte[]> CaptureAsync(TSpot spot, CancellationToken cancellationToken) =>
            ValueTask.FromResult(spot.State);

        public ValueTask RestoreAsync(
            TSpot spot,
            ReadOnlyMemory<byte> payload,
            CancellationToken cancellationToken
        )
        {
            spot.State = payload.ToArray();
            return ValueTask.CompletedTask;
        }
    }

    private abstract class RelocationInitializationProbe
    {
        internal ConcurrentQueue<string>? Events { get; set; }
        internal byte[] State { get; set; } = [];
        internal byte[]? InitializedState { get; private set; }
        internal ConcurrentQueue<byte[]> ObservedState { get; } = new();
        internal TaskCompletionSource PostOpen { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal int Calls { get; private set; }
        internal Func<ValueTask>? Initialize { get; set; }

        public ValueTask OnInitializeAsync(CancellationToken cancellationToken)
        {
            Calls++;
            InitializedState = State;
            Events?.Enqueue("initialize");
            return Initialize?.Invoke() ?? ValueTask.CompletedTask;
        }
    }

    private sealed class RouteOrderProbeUserSpot(IZLinkSpotContext context)
        : RelocationInitializationProbe,
            IZLinkSpot<BehaviorActor>
    {
        public IZLinkSpotContext Context { get; } = context;

        public void Configure() =>
            Context.Handlers.AddActorPacket<RouteOrderProbeUserSpotSendHandler, BehaviorActor>(
                "prefix-work"
            );

        public ValueTask OnRelocationReadyCompletedAsync(
            ZLinkSpotRelocationReadyCompletion completion,
            CancellationToken cancellationToken
        )
        {
            _ = completion;
            _ = cancellationToken;
            Events?.Enqueue("ready");
            return ValueTask.CompletedTask;
        }

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        )
        {
            _ = actorId;
            _ = cancellationToken;
            return ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept(request));
        }

        public ValueTask OnJoinedActorAsync(
            BehaviorActor actor,
            CancellationToken cancellationToken
        )
        {
            _ = actor;
            _ = cancellationToken;
            return ValueTask.CompletedTask;
        }

        public ValueTask OnLeaveActorAsync(BehaviorActor actor, CancellationToken cancellationToken)
        {
            _ = actor;
            _ = cancellationToken;
            return ValueTask.CompletedTask;
        }
    }

    private sealed class RouteOrderProbeUserSpotSendHandler
        : IZLinkSpotActorSendHandler<RouteOrderProbeUserSpot, BehaviorActor, string>
    {
        public ValueTask HandleAsync(
            RouteOrderProbeUserSpot spot,
            BehaviorActor actor,
            IZLinkMessageContext context,
            string message,
            CancellationToken cancellationToken
        )
        {
            _ = context;
            _ = cancellationToken;
            spot.Events?.Enqueue($"work:{actor.ActorId}:{message}");
            return ValueTask.CompletedTask;
        }
    }

    private static ZLinkServiceWireCodec.FrozenRecord CreateRouteOrderInstanceSpotRecord(
        string spotId,
        RoutingId targetNodeRid,
        ulong targetNodeGeneration,
        string targetOwnerId,
        ulong targetOwnerLease,
        string storeVersion,
        ulong spotObjectGeneration,
        ulong spotAuthorityOwnerGeneration,
        string value
    )
    {
        var payload = System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(
            new RouteOrderSpotPacket(value),
            Zlink.Framework.Runtime.Messaging.ZLinkJsonSerializerOptions.FrameworkPayload
        );
        var head = new Pb.FrozenRecord
        {
            Source = new()
            {
                Case2 = new()
                {
                    SourceNodeRid = ByteString.CopyFrom(RoutingId.From("source-node").ToBytes()),
                    SourceNodeGeneration = 4,
                    SourceOwnerId = "source-owner",
                    SourceOwnerLeaseGeneration = targetOwnerLease,
                    SourceSpotId = $"source-{spotId}",
                },
            },
            Body = new()
            {
                Case14 = new()
                {
                    Route = new()
                    {
                        Case1 = new()
                        {
                            TargetNodeRid = ByteString.CopyFrom(targetNodeRid.ToBytes()),
                            TargetNodeGeneration = targetNodeGeneration,
                            TargetSpotId = spotId,
                            Authority = new()
                            {
                                ObjectGeneration = spotObjectGeneration,
                                AuthorityOwnerGeneration = spotAuthorityOwnerGeneration,
                                LeaseGeneration = targetOwnerLease,
                                OwnerId = targetOwnerId,
                                StoreVersion = storeVersion,
                            },
                            InstanceIntent = false,
                        },
                    },
                    SourceNodeGeneration = 4,
                    OperationKind = Pb.InstanceOperationKind.Send,
                    PayloadDescriptor = new Pb.PayloadDescriptor
                    {
                        PacketName = "spot-route-order",
                        ContentType = "application/json",
                    },
                },
            },
        };
        return new(head, payload);
    }

    [ZLinkPacket("spot-route-order")]
    private sealed record RouteOrderSpotPacket(string Value);

    private sealed class RouteOrderProbeInstanceSpot(IZLinkInstanceSpotContext context)
        : RelocationInitializationProbe,
            IZLinkInstanceSpot
    {
        public IZLinkInstanceSpotContext Context { get; } = context;

        public void Configure() { }

        public ValueTask OnRelocationReadyCompletedAsync(
            ZLinkSpotRelocationReadyCompletion completion,
            CancellationToken cancellationToken
        )
        {
            _ = completion;
            _ = cancellationToken;
            Events?.Enqueue("ready");
            return ValueTask.CompletedTask;
        }
    }

    private sealed class RouteOrderProbeInstancePacketHandler
        : IZLinkSpotPacketHandler<RouteOrderProbeInstanceSpot, RouteOrderSpotPacket>
    {
        public ValueTask HandleAsync(
            RouteOrderProbeInstanceSpot spot,
            IZLinkMessageContext context,
            RouteOrderSpotPacket message,
            CancellationToken cancellationToken
        )
        {
            _ = context;
            _ = cancellationToken;
            spot.ObservedState.Enqueue(spot.State);
            spot.Events?.Enqueue($"work:spot:{message.Value}");
            if (message.Value == "post-open")
                spot.PostOpen.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class RouteBarrierCapturingSpotNode
        : CapturingSpotNode,
            IZLinkBackendSessionRelocationBarrier
    {
        internal List<string> RoutedActors { get; } = [];
        internal Func<
            RoutingId,
            ZLinkServiceWireCodec.SessionRelocationRouteRecord,
            CancellationToken,
            ValueTask
        >? OnRouteSessionRelocation { get; set; }

        public void SetSessionRelocationBarrierTarget(ISessionRelocationBarrierTarget target) { }

        public void CompleteSessionRelocation(Guid relocationId) { }

        public ValueTask<ZLinkServiceWireCodec.SessionRelocationSealedRecord> SealSessionRelocationAsync(
            RoutingId sessionOwnerNodeRid,
            ZLinkServiceWireCodec.SessionRelocationSealRecord seal,
            TimeSpan timeout,
            CancellationToken cancellationToken
        ) => throw new NotSupportedException();

        public ValueTask RouteSessionRelocationAsync(
            RoutingId sessionOwnerNodeRid,
            ZLinkServiceWireCodec.SessionRelocationRouteRecord route,
            CancellationToken cancellationToken
        )
        {
            RoutedActors.Add(route.Actor.ActorId);
            return OnRouteSessionRelocation is { } handler
                ? handler(sessionOwnerNodeRid, route, cancellationToken)
                : ValueTask.CompletedTask;
        }
    }
}
