using System.Collections.Concurrent;
using System.Reflection;
using System.Runtime.ExceptionServices;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class RelocationBehaviorConformanceTests
{
    [Theory]
    [InlineData(false, true)]
    [InlineData(true, true)]
    [InlineData(false, false)]
    [InlineData(true, false)]
    public async Task Relocation_boundary_transport_loss_defers_to_settlement_but_other_failures_escape(
        bool failData,
        bool transient
    )
    {
        Exception failure = transient
            ? new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected)
            : new InvalidOperationException("Non-transport boundary failure.");
        var transport = new BoundaryFailureTransport(failData, failure);
        var coordinator = new ZLinkServiceWireCodec.RelocationCoordinatorFence(
            "owner",
            1,
            RoutingId.From("source"),
            1,
            "version"
        );
        var actor = new ZLinkServiceWireCodec.RelocationObjectRecord(1, "actor", "actor", 1, 1);
        var data = new ZLinkServiceWireCodec.RelocationDataRecord(
            new(1, 2),
            1,
            coordinator,
            ZLinkRelocationRole.Source,
            actor,
            new(new Zlink.Framework.Runtime.Protocol.ServiceWireV1.FrozenRecord(), null)
        );
        var cutover = new ZLinkServiceWireCodec.RelocationCutoverRecord(
            new(1, 2),
            1,
            coordinator,
            ZLinkRelocationRole.Source,
            actor,
            1,
            0
        );
        var cutoverTerminals = 0;
        async Task Submit() =>
            await ZLinkStandaloneActorRelocationRuntime.SubmitBoundaryAsync(
                transport,
                RoutingId.From("target"),
                [data],
                cutover,
                CancellationToken.None,
                () => cutoverTerminals++
            );
        if (transient)
            await Submit();
        else
            Assert.Same(failure, await Assert.ThrowsAsync<InvalidOperationException>(Submit));
        Assert.Equal(failData ? 1 : 2, transport.Submissions);
        Assert.Equal(failData ? 0 : 1, cutoverTerminals);
    }

    private sealed class BoundaryFailureTransport(bool failData, Exception failure)
        : IZLinkBackendCanonicalRelocation
    {
        internal int Submissions;

        public void SetCanonicalRelocationTarget(ICanonicalRelocationTarget target) =>
            throw new NotSupportedException();

        public ValueTask<ZLinkServiceWireCodec.RelocationReadyRecord> PrepareCanonicalRelocationAsync(
            RoutingId target,
            ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
            ZLinkRelocationTransferPayload payload,
            TimeSpan timeout,
            CancellationToken cancellationToken,
            ZLinkRequestAdmission? requestAdmission = null
        ) => throw new NotSupportedException();

        public ValueTask SendCanonicalActorLeftAsync(
            RoutingId target,
            Pb.ActorLeft command,
            CancellationToken cancellationToken
        ) => throw new NotSupportedException();

        public ValueTask SendCanonicalRelocationDataAsync(
            RoutingId target,
            ZLinkServiceWireCodec.RelocationDataRecord data,
            CancellationToken cancellationToken
        )
        {
            Submissions++;
            return failData ? ValueTask.FromException(failure) : ValueTask.CompletedTask;
        }

        public ValueTask SendCanonicalRelocationCutoverAsync(
            RoutingId target,
            ZLinkServiceWireCodec.RelocationCutoverRecord cutover,
            CancellationToken cancellationToken
        )
        {
            Submissions++;
            return ValueTask.FromException(failure);
        }
    }

    [Fact]
    public void ClassifyPreReadyUnknownFailure_maps_connection_loss_and_keeps_other_causes_deadline()
    {
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            ZLinkActorRemoteJoiner.ClassifyPreReadyUnknownFailure(
                new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, "disconnected")
            )
        );
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            ZLinkActorRemoteJoiner.ClassifyPreReadyUnknownFailure(
                new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected)
            )
        );
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            ZLinkActorRemoteJoiner.ClassifyPreReadyUnknownFailure(
                new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotFound)
            )
        );
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            ZLinkActorRemoteJoiner.ClassifyPreReadyUnknownFailure(
                new ZlinkRequestException(ZlinkRequestException.ErrorCode.NotConnected)
            )
        );
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            ZLinkActorRemoteJoiner.ClassifyPreReadyUnknownFailure(
                new ZlinkRequestException(ZlinkRequestException.ErrorCode.NotFound)
            )
        );
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            ZLinkActorRemoteJoiner.ClassifyPreReadyUnknownFailure(
                new ZLinkRequestTerminalException(RequestResult.NotConnected, 0)
            )
        );
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            ZLinkActorRemoteJoiner.ClassifyPreReadyUnknownFailure(
                new ZLinkRequestTerminalException(RequestResult.NotFound, 0)
            )
        );
        Assert.Equal(
            ZLinkFrameworkErrorKind.DeadlineExceeded,
            ZLinkActorRemoteJoiner.ClassifyPreReadyUnknownFailure(
                new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotAdmitted)
            )
        );
        Assert.Equal(
            ZLinkFrameworkErrorKind.DeadlineExceeded,
            ZLinkActorRemoteJoiner.ClassifyPreReadyUnknownFailure(
                new ZlinkRequestException(ZlinkRequestException.ErrorCode.TimedOut)
            )
        );
        Assert.Equal(
            ZLinkFrameworkErrorKind.DeadlineExceeded,
            ZLinkActorRemoteJoiner.ClassifyPreReadyUnknownFailure(
                new ZLinkFrameworkException(ZLinkFrameworkErrorKind.DeadlineExceeded, "timed out")
            )
        );

        // Real mapper projections: inner typed binding results win over outer Framework error kind.
        var mappedRequestNotFound = ZLinkRequestFailureMapper.CreateCompletionException(
            RequestResult.NotFound,
            "Actor Join prepare"
        );
        Assert.Equal(ZLinkFrameworkErrorKind.NotFound, mappedRequestNotFound.Kind);
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            ZLinkActorRemoteJoiner.ClassifyPreReadyUnknownFailure(mappedRequestNotFound)
        );

        var mappedChunkNotFound = ZLinkRequestFailureMapper.CreateSubmitException(
            new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotFound),
            "Actor Join state chunk",
            completionFailure: false
        );
        Assert.Equal(
            ZLinkFrameworkErrorKind.NotFound,
            Assert.IsType<ZLinkFrameworkException>(mappedChunkNotFound).Kind
        );
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            ZLinkActorRemoteJoiner.ClassifyPreReadyUnknownFailure(mappedChunkNotFound)
        );

        var mappedConflict = ZLinkRequestFailureMapper.CreateCompletionException(
            RequestResult.Conflict,
            "Actor Join prepare"
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, mappedConflict.Kind);
        Assert.Equal(
            ZLinkFrameworkErrorKind.DeadlineExceeded,
            ZLinkActorRemoteJoiner.ClassifyPreReadyUnknownFailure(mappedConflict)
        );

        var mappedBusy = ZLinkRequestFailureMapper.CreateCompletionException(
            RequestResult.Busy,
            "Actor Join prepare"
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, mappedBusy.Kind);
        Assert.Equal(
            ZLinkFrameworkErrorKind.DeadlineExceeded,
            ZLinkActorRemoteJoiner.ClassifyPreReadyUnknownFailure(mappedBusy)
        );

        var mappedBackpressured = ZLinkRequestFailureMapper.CreateSubmitException(
            new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.Backpressured),
            "Actor Join state chunk",
            completionFailure: false
        );
        Assert.Equal(
            ZLinkFrameworkErrorKind.DeadlineExceeded,
            ZLinkActorRemoteJoiner.ClassifyPreReadyUnknownFailure(mappedBackpressured)
        );
    }

    [Fact]
    public Task ActorJoin_Entry_preserves_source_after_replaced_prepare_peer() =>
        VerifyPrepareFailureAsync(userSpot: false, replayable: true);

    [Fact]
    public Task ActorJoin_connection_loss_after_prepare_starts_preserve_before_restore_deadline() =>
        VerifyPrepareFailureAsync(
            userSpot: false,
            replayable: true,
            joinTimeoutOverride: TimeSpan.FromSeconds(15),
            requireImmediatePreserve: true
        );

    [Fact]
    public Task ActorJoin_UserSpot_preserves_source_after_replaced_prepare_peer() =>
        VerifyPrepareFailureAsync(userSpot: true, replayable: true);

    [Fact]
    public Task ActorJoin_Entry_restores_FIFO_before_failure_completion() =>
        VerifyPrepareFailureAsync(userSpot: false, replayable: false);

    [Fact]
    public Task ActorJoin_UserSpot_restores_FIFO_before_failure_completion() =>
        VerifyPrepareFailureAsync(userSpot: true, replayable: false);

    [Fact]
    public Task Canonical_prepare_native_timeout_preserves_typed_deadline_failure() =>
        VerifyPrepareFailureAsync(
            userSpot: false,
            replayable: true,
            PrepareRollbackFault.NativeTimeout
        );

    [Theory]
    [InlineData(PrepareRollbackFault.StoreFailure)]
    [InlineData(PrepareRollbackFault.ForeignAuthority)]
    [InlineData(PrepareRollbackFault.LeaseExpiredBeforeFifo)]
    public Task ActorJoin_keeps_source_closed_when_prepare_rollback_is_unconfirmed(
        PrepareRollbackFault fault
    ) =>
        VerifyPrepareFailureAsync(
            userSpot: fault == PrepareRollbackFault.LeaseExpiredBeforeFifo,
            replayable: true,
            fault
        );

    public enum PrepareRollbackFault
    {
        None,
        StoreFailure,
        ForeignAuthority,
        LeaseExpiredBeforeFifo,
        NativeTimeout,
    }

    private static async Task VerifyPrepareFailureAsync(
        bool userSpot,
        bool replayable,
        PrepareRollbackFault fault = PrepareRollbackFault.None,
        TimeSpan? joinTimeoutOverride = null,
        bool requireImmediatePreserve = false
    )
    {
        var path = Environment.GetEnvironmentVariable(
            RelocationBehaviorHost.FlowPathEnvironmentVariable
        );
        if (path is not null)
            path +=
                $".{(userSpot ? "user" : "entry")}-{(replayable ? "replay" : "restore")}-{fault}";
        using var listener = path is null ? null : new TestHostMessageFlowListener(path);
        var trace = new RelocationBehaviorTrace
        {
            ExpectedJoinAccepted = false,
            ExpectedDeliveryNode = "source",
            ConfigureTarget = context =>
                context.Handlers.AddActorPacket<BeginUserSpotBehaviorJoinHandler, BehaviorActor>(
                    nameof(BeginBehaviorJoin)
                ),
        };
        trace.ReleaseTargetLifecycle.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        var transport = new CanonicalRelocationTransportProbe(
            trace,
            holdTargetReady: fault == PrepareRollbackFault.NativeTimeout
        );
        transport.ReleaseCutoverSend.SetResult();
        var store = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace);
        var sourceTime =
            fault == PrepareRollbackFault.LeaseExpiredBeforeFifo ? new ManualTimeProvider() : null;
        sourceTime?.AdvanceWallClockOnly(DateTimeOffset.UtcNow - sourceTime.GetUtcNow());
        var actorId = $"restore-actor-{Guid.NewGuid():N}";
        var targetSpotId = $"restore-target-{Guid.NewGuid():N}";
        trace.ActorId = actorId;
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            registerTargetSpot: userSpot,
            canonicalTransportProbe: transport,
            timeProvider: sourceTime,
            locationTimeProvider: sourceTime,
            configureServices: services =>
                services.AddTransient<BeginUserSpotBehaviorJoinHandler>(),
            spotType: "restore-source-spot"
        );
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        trace.SourceNodeRid = created.Actor.NodeRid;
        trace.SourceObjectGeneration = created.Actor.ObjectGeneration;
        await store.ObserveActorAuthorityAsync(actorId);
        Assert.True(source.Runtime.TryGetActorState(actorId, out var sourceState));
        if (userSpot)
        {
            var localSpot = await source
                .Services.GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate($"restore-source-{Guid.NewGuid():N}", "restore-source-spot")
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(ZLinkMessage.Empty)
                .Async();
            Assert.IsType<ZLinkActorJoinResult.Accepted>(
                await source.Runtime.JoinActorAsync(
                    localSpot.Spot.SpotId,
                    sourceState.Actor!,
                    ZLinkMessage.Empty,
                    CancellationToken.None
                )
            );
        }
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            registerTargetSpot: true,
            canonicalTransportProbe: transport,
            timeProvider: sourceTime
        );
        trace.TargetNodeRid = target.LocalNodeRid;
        var spot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(targetSpotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Request(ZLinkMessage.Empty)
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);
        var native = (
            (ProbedBackendSpotNode)
                source.Runtime.GetMeshNodeRuntime(RelocationBehaviorHost.MeshName).Node
        ).NativeNode;
        source.Runtime.Registration.DispatchOptions.Diagnostics.SetLevel(
            ZLinkDiagnosticsLevel.Normal
        );
        var prepares = new ConcurrentQueue<ZLinkServiceWireCodec.RelocationPrepareRecord>();
        var socket = native._socket!;
        var nativePrepare = new TaskCompletionSource<RequestSubmission>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var injected = 0;
        native._socket = PrepareRequestRecorder.Create(
            socket,
            prepares,
            fault == PrepareRollbackFault.NativeTimeout ? TimeSpan.FromMilliseconds(250) : null,
            submission =>
            {
                nativePrepare.TrySetResult(submission);
                if (!replayable || Interlocked.Exchange(ref injected, 1) != 0)
                    return;
                if (fault == PrepareRollbackFault.NativeTimeout)
                {
                    var nativeId = prepares.Single().RelocationId;
                    store.HeldSourceAbort = Guid.ParseExact(
                        $"{nativeId.High:x16}{nativeId.Low:x16}",
                        "N"
                    );
                    trace.Record("nativePrepareSubmitted");
                    return;
                }
                // Submit the peer replacement before the caller can send its first chunk.
                var lane = native._lane;
                AwaitStateLane(
                    lane.RunAsync(() =>
                    {
                        var peer = native._peersByRid[target.LocalNodeRid]!;
                        native._peersByRid[target.LocalNodeRid] = new ZLinkMeshPeer(peer.SnapshotId)
                        {
                            RoutingId = peer.RoutingId,
                            PhysicalRoutingId = peer.PhysicalRoutingId,
                            RouteGeneration = peer.RouteGeneration,
                            LifecycleGeneration = peer.LifecycleGeneration,
                            DescriptorRevision = peer.DescriptorRevision,
                            Channels = peer.Channels,
                            Admission = peer.Admission,
                            State = peer.State,
                            Admitted = peer.Admitted,
                            Liveness = peer.Liveness,
                            LastChangedMs = peer.LastChangedMs,
                        };
                    })
                );
                trace.Record("preparePeerReplaced");
                var id = prepares.Single().RelocationId;
                store.HeldSourceAbort = Guid.ParseExact($"{id.High:x16}{id.Low:x16}", "N");
            }
        );
        var completionRelease = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var sourceFifoAdmission = new TaskCompletionSource<int>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        trace.OnPublicJoinCompleted = async _ =>
        {
            Assert.Empty(trace.DeliveredMarkers);
            if (fault is PrepareRollbackFault.None or PrepareRollbackFault.StoreFailure)
            {
                Assert.False(sourceState.Handoff.IsSourceMigrationInProgress);
                var mailbox = sourceState._dispatchMailbox;
                var queue = mailbox._queue;
                sourceFifoAdmission.SetResult(queue.ApplicationPendingCount);
            }
            trace.Record("completionCallbackStarted");
            await completionRelease.Task;
            trace.Record("completionCallbackFinished");
        };
        var client = source.Services.GetRequiredService<IZLinkActorClient>();
        try
        {
            var joinTimeout = joinTimeoutOverride ?? TimeSpan.FromSeconds(2);
            var join = client
                .RequestToActor(actorId, new BeginBehaviorJoin(targetSpotId, joinTimeout))
                .Timeout(TimeSpan.FromSeconds(15))
                .Async<BehaviorAck>()
                .AsTask();
            await trace.WaitAsync("relocationRequested");
            // The handler records its intent before Defer seals the ingress.
            // Establish the capture precondition before submitting saved work.
            await WaitUntilAsync(() => !sourceState.Handoff.DurablePrefixCanRun);
            var saved = client
                .RequestToActor(actorId, new BehaviorWork("saved"))
                .Timeout(TimeSpan.FromSeconds(15))
                .Async<BehaviorAck>()
                .AsTask();
            await WaitForCapturedFrameAsync(sourceState.Handoff, sourceState.Handoff._frames);
            trace.ReleaseJoinHandler.SetResult();
            await join.WaitAsync(TimeSpan.FromSeconds(5));
            await transport.PrepareCallStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var prefix = client
                .RequestToActor(actorId, new BehaviorWork("prefix"))
                .Timeout(TimeSpan.FromSeconds(15))
                .Async<BehaviorAck>()
                .AsTask();
            await WaitForCapturedFrameAsync(
                sourceState.Handoff,
                sourceState.Handoff._sourceHoldFrames
            );
            if (replayable)
                transport.ReleasePrepareCall.SetResult();
            else
                transport.ReleasePrepareCall.SetException(
                    new InvalidOperationException("Injected prepare failure.")
                );
            if (fault == PrepareRollbackFault.NativeTimeout)
            {
                await transport.TargetPreparedBeforeReadySend.Task.WaitAsync(
                    TimeSpan.FromSeconds(5)
                );
                var submission = await nativePrepare.Task.WaitAsync(TimeSpan.FromSeconds(5));
                await submission.Admitted.WaitAsync(TimeSpan.FromSeconds(5));
                var terminal = await Assert.ThrowsAsync<ZlinkRequestException>(async () =>
                    await submission.Reply.WaitAsync(TimeSpan.FromSeconds(5))
                );
                Assert.Equal(ZlinkRequestException.ErrorCode.TimedOut, terminal.Result);
                var mapped = Assert.IsType<ZLinkFrameworkException>(
                    await transport.PrepareFailure.Task.WaitAsync(TimeSpan.FromSeconds(5))
                );
                if (path is not null)
                    File.WriteAllText(
                        path + ".native-terminal",
                        $"Admitted={submission.Admitted.IsCompletedSuccessfully}\nNative={terminal.Result}\nPublic={mapped.Kind}\n{mapped}"
                    );
                Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, mapped.Kind);
                Assert.Same(terminal, mapped.InnerException);
                store.ReleaseSourceAbortWrite.TrySetResult();
                await trace.WaitAsync("completionCallbackStarted");
                completionRelease.TrySetResult();
                await source
                    .Runtime.WaitForAcceptedActorHandoffsAsync(CancellationToken.None)
                    .WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Single(prepares);
                Assert.Equal(
                    ZLinkFrameworkErrorKind.DeadlineExceeded,
                    Assert
                        .IsType<ZLinkActorJoinCompletion.Failed>(
                            trace.JoinCompletions.Single().Completion
                        )
                        .Kind
                );
                return;
            }
            if (replayable)
            {
                if (sourceTime is not null)
                {
                    await transport.PrepareFailure.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    sourceTime.AdvanceMonotonicOnly(joinTimeout);
                }
                if (requireImmediatePreserve)
                    await store.SourceAbortWriteStarted.Task.WaitAsync(TimeSpan.FromSeconds(3));
                var completed = await Task.WhenAny(
                    store.SourceAbortWriteStarted.Task,
                    trace.WaitAsync("completionCallbackStarted")
                );
                Assert.Same(store.SourceAbortWriteStarted.Task, completed);
                Assert.True(sourceState.Handoff.IsSourceMigrationInProgress);
                Assert.Empty(trace.DeliveredMarkers);
                Assert.Empty(trace.JoinCompletions);
                Assert.False(saved.IsCompleted);
                Assert.False(prefix.IsCompleted);
                Assert.Equal(0, trace.TargetAuthorityMutationCount);
                if (fault == PrepareRollbackFault.StoreFailure)
                    store.SourceAbortWriteFailure = new IOException(
                        "Injected source Preserve write failure."
                    );
                if (fault == PrepareRollbackFault.ForeignAuthority)
                {
                    var captured = Assert.IsType<ZLinkAuthoritySnapshot>(store.CapturedSourceAbort);
                    Assert.True(
                        ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(
                            captured,
                            out var projection
                        )
                    );
                    Assert.True(
                        ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                            projection.SteadyAuthorityPayload.Span,
                            out var steady
                        )
                    );
                    Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                        await new ZLinkProviderLocationRepository(
                            store
                        ).CompareExchangeAuthorityAsync(
                            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId),
                            captured.StoreVersion,
                            new ZLinkAuthorityMutation.Put(
                                ZLinkActorAuthorityPayloadCodec.Encode(
                                    steady with
                                    {
                                        NodeRid = RoutingId.From("foreign-source"),
                                    }
                                ),
                                ZLinkAuthorityGenerationTransition.Preserve,
                                null,
                                null
                            )
                            {
                                ClearRelocation = true,
                            }
                        )
                    );
                }
                if (fault == PrepareRollbackFault.LeaseExpiredBeforeFifo)
                {
                    var owner = source.Runtime.LocationLifecycle!.OwnerToken;
                    Assert.True(source.Runtime.LocationLifecycle.IsOwnerLeaseValid(owner));
                    source
                        .Services.GetRequiredService<ZLinkLocationRuntime>()
                        .ExecutionRight.LeaseLost(owner);
                    Assert.False(source.Runtime.LocationLifecycle.IsOwnerLeaseValid(owner));
                }
                store.ReleaseSourceAbortWrite.SetResult();
            }
            if (fault == PrepareRollbackFault.LeaseExpiredBeforeFifo)
            {
                // Location runtime §5.1: lease loss discards the source Actor before
                // OnJoinCompletedAsync starts, so the callback is omitted while the
                // handoff still settles and leaves the source closed.
                Assert.Equal(
                    ZLinkFrameworkErrorKind.Unavailable,
                    (
                        await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                            await saved.WaitAsync(TimeSpan.FromSeconds(5))
                        )
                    ).Kind
                );
                Assert.Equal(
                    ZLinkFrameworkErrorKind.Unavailable,
                    (
                        await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                            await prefix.WaitAsync(TimeSpan.FromSeconds(5))
                        )
                    ).Kind
                );
                await source
                    .Runtime.WaitForAcceptedActorHandoffsAsync(CancellationToken.None)
                    .WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Empty(trace.DeliveredMarkers);
                Assert.Single(prepares);
                Assert.Equal(1, store.SourceAbortWriteCount);
                Assert.Empty(trace.JoinCompletions);
                Assert.False(transport.ReadyReplyReceived.Task.IsCompleted);
                Assert.False(transport.CutoverSendStarted.Task.IsCompleted);
                Assert.Equal(0, trace.TargetAuthorityMutationCount);
                // Lease loss concurrently tears down the discarded source actor:
                // InvalidateRuntimeGenerationCore clears the handoff tombstone before
                // clearing sourceState.Actor, so wait for the terminal state to settle.
                await WaitUntilAsync(() =>
                    sourceState.Handoff.RetainsSourceTombstone || sourceState.Actor is null
                );
                return;
            }
            if (fault == PrepareRollbackFault.StoreFailure)
            {
                // An indeterminate Preserve must be read back and retried before dispatch opens.
                await WaitUntilAsync(() =>
                    ValueTask.FromResult(Volatile.Read(ref store.SourceAbortWriteCount) >= 2)
                );
                Assert.Empty(trace.JoinCompletions);
                Assert.Empty(trace.DeliveredMarkers);
                Assert.False(saved.IsCompleted);
                Assert.False(prefix.IsCompleted);
                Assert.True(sourceState.Handoff.IsSourceMigrationInProgress);
                Assert.Null(store.ConfirmedSourceAbort);
                store.SourceAbortWriteFailure = null;
            }
            if (fault == PrepareRollbackFault.ForeignAuthority)
            {
                Assert.Empty(trace.DeliveredMarkers);
                Assert.Single(prepares);
                Assert.Equal(1, store.SourceAbortWriteCount);
                Assert.False(transport.ReadyReplyReceived.Task.IsCompleted);
                Assert.False(transport.CutoverSendStarted.Task.IsCompleted);
                Assert.Equal(0, trace.TargetAuthorityMutationCount);
                completionRelease.SetResult();
                await source
                    .Runtime.WaitForAcceptedActorHandoffsAsync(CancellationToken.None)
                    .WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Empty(trace.DeliveredMarkers);
                Assert.Empty(trace.JoinCompletions);
                Assert.True(sourceState.Handoff.IsSourceMigrationInProgress);
                Assert.Null(store.ConfirmedSourceAbort);
                Assert.False(saved.IsCompleted);
                Assert.False(prefix.IsCompleted);
                return;
            }
            await trace.WaitAsync("completionCallbackStarted");
            Assert.Equal(2, await sourceFifoAdmission.Task.WaitAsync(TimeSpan.FromSeconds(5)));
            if (replayable)
            {
                var confirmed = Assert.IsType<ZLinkAuthoritySnapshot>(store.ConfirmedSourceAbort);
                var captured = Assert.IsType<ZLinkAuthoritySnapshot>(store.CapturedSourceAbort);
                Assert.NotEqual(captured.StoreVersion, confirmed.StoreVersion);
                Assert.Equal(captured.ObjectGeneration, confirmed.ObjectGeneration);
                Assert.Equal(captured.AuthorityOwnerGeneration, confirmed.AuthorityOwnerGeneration);
                Assert.Equal(captured.OwnerId, confirmed.OwnerId);
                Assert.Equal(captured.OwnerLeaseGeneration, confirmed.OwnerLeaseGeneration);
                Assert.True(
                    ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(
                        captured,
                        out var capturedProjection
                    )
                );
                Assert.Equal(
                    capturedProjection.SteadyAuthorityPayload.ToArray(),
                    confirmed.Payload.ToArray()
                );
                Assert.False(ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(confirmed, out _));
                Assert.True(
                    trace.Events.ToList().IndexOf("sourcePreserveConfirmed")
                        < trace.Events.ToList().IndexOf("completionCallbackStarted")
                );
                Assert.False(transport.ReadyReplyReceived.Task.IsCompleted);
                Assert.False(transport.CutoverSendStarted.Task.IsCompleted);
                Assert.Equal(0, trace.TargetAuthorityMutationCount);
            }
            Assert.False(saved.IsCompleted);
            Assert.False(prefix.IsCompleted);
            completionRelease.SetResult();
            Assert.Equal("saved", (await saved.WaitAsync(TimeSpan.FromSeconds(5))).Marker);
            Assert.Equal("prefix", (await prefix.WaitAsync(TimeSpan.FromSeconds(5))).Marker);
            Assert.Equal(new[] { "saved", "prefix" }, trace.DeliveredMarkers);
            var events = trace.Events.ToList();
            Assert.True(
                events.IndexOf("completionCallbackFinished") < events.IndexOf("savedWorkAdmitted")
            );
            Assert.Single(trace.JoinCompletions);
            await WaitForRecordedActorAuthorityAsync(
                source.Runtime,
                new ZLinkProviderLocationRepository(store),
                actorId
            );
            if (replayable)
            {
                Assert.Equal(1, injected);
                Assert.Single(prepares);
                Assert.Single(prepares.Select(record => record.RelocationId).Distinct());
                Assert.Single(prepares.Select(record => record.DeadlineUnixMs).Distinct());
                Assert.Single(prepares.Select(record => record.TargetAttemptGeneration).Distinct());
                Assert.Equal(
                    ZLinkFrameworkErrorKind.Unavailable,
                    Assert
                        .IsType<ZLinkActorJoinCompletion.Failed>(
                            trace.JoinCompletions.Single().Completion
                        )
                        .Kind
                );
            }
            else
            {
                Assert.Empty(prepares);
                Assert.Equal(
                    ZLinkFrameworkErrorKind.InternalFailure,
                    Assert
                        .IsType<ZLinkActorJoinCompletion.Failed>(
                            trace.JoinCompletions.Single().Completion
                        )
                        .Kind
                );
            }
        }
        catch (Exception error)
        {
            if (path is not null)
                File.WriteAllText(path + ".failure", error.ToString());
            throw;
        }
        finally
        {
            native._socket = socket;
            completionRelease.TrySetResult();
            trace.ReleaseJoinHandler.TrySetResult();
            transport.ReleasePrepareCall.TrySetResult();
            transport.ReleaseTargetReadySend.TrySetResult();
            store.ReleaseSourceAbortWrite.TrySetResult();
        }
    }

    private static Task WaitForCapturedFrameAsync(
        ZLinkActorHandoffState handoff,
        IReadOnlyCollection<ZLinkActorHandoffFrame> frames
    ) =>
        WaitUntilAsync(() =>
            ValueTask.FromResult(AwaitStateLane(handoff._lane.RunAsync(() => frames.Count != 0)))
        );
}

internal sealed class BeginUserSpotBehaviorJoinHandler(RelocationBehaviorTrace trace)
    : IZLinkSpotActorRequestHandler<
        BehaviorTargetSpot,
        BehaviorActor,
        BeginBehaviorJoin,
        BehaviorAck
    >
{
    public async ValueTask<BehaviorAck> HandleAsync(
        BehaviorTargetSpot spot,
        BehaviorActor actor,
        IZLinkMessageContext context,
        BeginBehaviorJoin request,
        CancellationToken cancellationToken
    )
    {
        trace.Record("relocationRequested");
        actor
            .Context.JoinSpot(request.TargetSpotId, request)
            .Timeout(request.JoinTimeout ?? TimeSpan.FromSeconds(15))
            .Defer();
        await trace.ReleaseJoinHandler.Task.WaitAsync(cancellationToken);
        return new BehaviorAck("join");
    }
}

internal class PrepareRequestRecorder : DispatchProxy
{
    private IRouterSocket _socket = null!;
    private ConcurrentQueue<ZLinkServiceWireCodec.RelocationPrepareRecord> _prepares = null!;
    private TimeSpan? _nativePrepareTimeout;
    private Action<RequestSubmission>? _observePrepareSubmission;

    internal static IRouterSocket Create(
        IRouterSocket socket,
        ConcurrentQueue<ZLinkServiceWireCodec.RelocationPrepareRecord> prepares,
        TimeSpan? nativePrepareTimeout = null,
        Action<RequestSubmission>? observePrepareSubmission = null
    )
    {
        var proxy = Create<IRouterSocket, PrepareRequestRecorder>();
        var recorder = (PrepareRequestRecorder)(object)proxy;
        recorder._socket = socket;
        recorder._prepares = prepares;
        recorder._nativePrepareTimeout = nativePrepareTimeout;
        recorder._observePrepareSubmission = observePrepareSubmission;
        return proxy;
    }

    protected override object? Invoke(MethodInfo? method, object?[]? arguments)
    {
        ArgumentNullException.ThrowIfNull(method);
        if (method.Name == nameof(IRouterSocket.Request))
            return new RecordedRequest(
                _socket.Request((RoutingId)arguments![0]!),
                _prepares,
                _nativePrepareTimeout,
                _observePrepareSubmission
            );
        try
        {
            return method.Invoke(_socket, arguments);
        }
        catch (TargetInvocationException error) when (error.InnerException is { } cause)
        {
            ExceptionDispatchInfo.Capture(cause).Throw();
            throw;
        }
    }

    private sealed class RecordedRequest(
        RequestOperation request,
        ConcurrentQueue<ZLinkServiceWireCodec.RelocationPrepareRecord> prepares,
        TimeSpan? nativePrepareTimeout,
        Action<RequestSubmission>? observePrepareSubmission
    ) : RequestOperation, RequestSubmitOperation
    {
        private RequestSubmitOperation _submission = null!;
        private bool _prepare;

        public RequestSubmitOperation Message(Message message)
        {
            if (
                ZLinkRecordCodec.TryRead([message], ZLinkRecordKind.Service, out var record)
                && ServiceWireIngressTestDecoders.TryDecodeRelocationPrepare(
                    record.Head,
                    out var prepare,
                    out _
                )
            )
            {
                _prepare = true;
                prepares.Enqueue(prepare!);
            }
            _submission = _submission is null
                ? request.Message(message)
                : _submission.Message(message);
            return this;
        }

        public RequestSubmitOperation Timeout(TimeSpan timeout)
        {
            _submission = _submission.Timeout(_prepare ? nativePrepareTimeout ?? timeout : timeout);
            return this;
        }

        public IReadOnlyList<Message> Submit() => _submission.Submit();

        public RequestSubmission Async(CancellationToken cancellationToken = default)
        {
            var submission = _submission.Async(cancellationToken);
            if (_prepare)
                observePrepareSubmission?.Invoke(submission);
            return submission;
        }
    }
}
