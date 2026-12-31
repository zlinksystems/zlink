using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Theory]
    [InlineData(
        ZlinkSubmitException.ErrorCode.NotConnected,
        "stale_target",
        ZLinkDiagnosticsLevel.Normal
    )]
    [InlineData(
        ZlinkSubmitException.ErrorCode.Terminated,
        "shutdown",
        ZLinkDiagnosticsLevel.Normal
    )]
    [InlineData(
        ZlinkSubmitException.ErrorCode.Backpressured,
        "backpressure",
        ZLinkDiagnosticsLevel.Normal
    )]
    // Errors is the default level: message-flow tracing is off but drops are still recorded.
    [InlineData(
        ZlinkSubmitException.ErrorCode.NotConnected,
        "stale_target",
        ZLinkDiagnosticsLevel.Errors
    )]
    [InlineData(
        ZlinkSubmitException.ErrorCode.Terminated,
        "shutdown",
        ZLinkDiagnosticsLevel.Errors
    )]
    [InlineData(
        ZlinkSubmitException.ErrorCode.Backpressured,
        "backpressure",
        ZLinkDiagnosticsLevel.Errors
    )]
    public async Task Session_push_preserves_typed_transport_failure(
        ZlinkSubmitException.ErrorCode result,
        string reason,
        ZLinkDiagnosticsLevel level
    )
    {
        using var flow = new CapturingMessageFlowObserver();
        var node = new CapturingSpotNode();
        var (runtime, actor) = await CreateStartedRuntimeAsync(
            node,
            messageFlowObserver: flow,
            messageFlowMode: level
        );
        try
        {
            var transportFailure = new ZlinkSubmitException(result);
            var stream = new FailedSessionStream(transportFailure);
            var context = new ZLinkSessionContext(
                runtime,
                stream,
                new RelaySessionHandlerRegistry(),
                static () => ValueTask.CompletedTask,
                static _ => ValueTask.CompletedTask
            );
            var bound = new ZLinkSessionActor(
                context,
                actor.ActorId,
                stream.RoutingId!.Value,
                "push-binding"
            );
            runtime.BindSessionActor(
                actor.ActorId,
                context,
                bound.BindingToken,
                bound,
                7,
                ZLinkSessionBindingRoute.Create(
                    new ActorRef(actor.ActorId, actor.Generation, "entry", actor.NodeRid),
                    "entry",
                    1,
                    1,
                    1
                ),
                11,
                sessionOwnerNodeRid: node.RoutingId,
                sessionOwnerId: "session-owner",
                sessionOwnerLeaseGeneration: 1
            );
            var record = BoundSessionSendFixture.Record(
                actor.ActorId,
                actor.Generation,
                actor.NodeRid,
                1,
                1,
                1,
                7
            );
            // The whole ingress path: a real mesh connection delivers the record to a
            // real node whose handler is the one the Spot node runtime registered.
            var handler = Assert.IsType<Func<RoutingId, Pb.BoundSessionSend, byte[], ValueTask>>(
                node.BoundSessionSendHandler
            );
            var pushFrame = ZLinkStreamFrameCodec.Encode(
                ZLinkStreamProtocolDefaults.EncodeHeader(CreateHeader("push-terminal")).Span,
                [1]
            );
            await using var native = Systems.Zlink.Zlink.CreateContext();
            await using var sessionOwner = new ZLinkManagedMeshNode(native, "entry");
            await using var actorOwner = new ZLinkManagedMeshNode(native, "entry");
            var suffix = Guid.NewGuid().ToString("N");
            sessionOwner.SetRoutingId(RoutingId.From("push-failure-session-owner"));
            actorOwner.SetRoutingId(RoutingId.From("push-failure-actor-owner"));
            var endpoint = $"inproc://push-failure-session-owner-{suffix}";
            sessionOwner.SetBind(endpoint);
            actorOwner.SetBind($"inproc://push-failure-actor-owner-{suffix}");
            var reported = new List<Exception>();
            runtime.ErrorSink.UnhandledCallbackException += reported.Add;
            sessionOwner.SetLogicalMulticastDispatchErrors(
                new ZLinkDispatchErrorReporter(
                    runtime.Registration.DispatchOptions,
                    runtime: runtime
                ),
                "entry"
            );
            sessionOwner.SetBoundSessionSendHandler(handler);
            sessionOwner.Start();
            actorOwner.Start();
            record.Actor.TargetNodeRid = Google.Protobuf.ByteString.CopyFrom(
                actorOwner.RoutingId.ToBytes()
            );
            record.Actor.TargetNodeGeneration = actorOwner.Status().LifecycleGeneration;
            actorOwner.ConnectPeer(endpoint, sessionOwner.RoutingId);
            await PollAsync(() =>
                sessionOwner.Status().AdmittedPeerCount == 1
                && actorOwner.Status().AdmittedPeerCount == 1
            );
            var drops = () =>
                flow.Events.Count(item =>
                    item.Action == "drop"
                    && item.ActorId == actor.ActorId
                    && item.StreamSessionId == stream.SessionId
                );

            await actorOwner.SendBoundSessionDirectAsync(
                sessionOwner.RoutingId,
                record,
                pushFrame,
                CancellationToken.None,
                default
            );
            await PollAsync(() => drops() == 1);
            Assert.Equal(1, stream.Attempts);
            // The failed push is recorded once with the flow vocabulary: a drop with the
            // classified reason and the session; a record 36 has no packet name, so none is recorded.
            var diagnostic = Assert.Single(
                flow.Events,
                item =>
                    item.Action == "drop"
                    && item.ActorId == actor.ActorId
                    && item.StreamSessionId == stream.SessionId
            );
            Assert.Null(diagnostic.PacketName);
            Assert.Equal(reason, diagnostic.Reason);
            // error_type is the runtime type name of the recorded exception
            // (06-observability/03-message-flow-tracing.en.md:190): the exception the
            // session write raised, with the transport failure wrapped inside it.
            Assert.Equal(nameof(ZLinkFrameworkException), diagnostic.ErrorType);
            Assert.StartsWith("Session write failed", diagnostic.ErrorMessage);

            // Ingress runs in order: once the second push is recorded the first one's
            // operation has completed, including anything the node would report after it.
            await actorOwner.SendBoundSessionDirectAsync(
                sessionOwner.RoutingId,
                record,
                pushFrame,
                CancellationToken.None,
                default
            );
            await PollAsync(() => drops() == 2);
            Assert.Equal(2, stream.Attempts);
            Assert.Equal(2, drops());
            // Not reported a second time as a runtime task exception.
            Assert.Empty(reported);
            Assert.Equal(
                ZLinkDispatchErrorReason.HandlerException,
                ZLinkDispatchErrorReporter.ReasonFrom(
                    new InvalidOperationException("application failure")
                )
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Disconnect_cleanup_callback_survives_shutdown_admission_seal(bool request)
    {
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            entrySpotType: typeof(DisconnectCleanupEntrySpot)
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var entry = Assert.IsType<DisconnectCleanupEntrySpot>(
                runtime.GetSpotNodeRuntime("entry").EntrySpotActivation!.EntrySpot
            );
            BindCleanupSession(runtime, actorRef);
            runtime.SealApplicationAdmissionsForDrain(CancellationToken.None);
            var reply = await DispatchSessionDisconnectedAsync(runtime, actorRef, request);
            Assert.Equal(1, entry.DisconnectCount);
            Assert.Equal(
                request ? ZlinkStreamMessageKind.Response : (ZlinkStreamMessageKind?)null,
                reply?.Kind
            );
            Assert.Empty(reply?.Body ?? []);
            Assert.False(runtime.TryGetActorBoundSession(actor.ActorId, out _));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    // While the host stops, a refused or canceled notification ends with the stop.
    [InlineData(true, "canceled", "shutting_down")]
    [InlineData(true, "refused", "shutting_down")]
    [InlineData(true, "handler", "internal_failure")]
    // Without a stop the refusal belongs to a relocation seal.
    [InlineData(false, "canceled", "internal_failure")]
    [InlineData(false, "refused", "rejected")]
    public async Task Disconnect_ended_by_the_host_stop_replies_shutting_down(
        bool stopping,
        string failure,
        string code
    )
    {
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            entrySpotType: typeof(DisconnectCleanupEntrySpot)
        );
        try
        {
            _ = RegisterProbeActor(runtime, actorRef);
            var entry = Assert.IsType<DisconnectCleanupEntrySpot>(
                runtime.GetSpotNodeRuntime("entry").EntrySpotActivation!.EntrySpot
            );
            entry.DisconnectFailure = failure switch
            {
                "canceled" => new TaskCanceledException(),
                "refused" => new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Rejected,
                    "SPOT application admission is sealed."
                ),
                _ => new InvalidOperationException("application failure"),
            };
            BindCleanupSession(runtime, actorRef);
            if (stopping)
                runtime.SealApplicationAdmissionsForDrain(CancellationToken.None);

            var reply = await DispatchSessionDisconnectedAsync(runtime, actorRef, request: true);

            Assert.Equal(ZlinkStreamMessageKind.Error, reply?.Kind);
            using var error = System.Text.Json.JsonDocument.Parse(reply!.Value.Body);
            Assert.Equal(code, error.RootElement.GetProperty("code").GetString());
            if (failure == "handler")
                Assert.Equal(
                    "The request failed.",
                    error.RootElement.GetProperty("message").GetString()
                );
            Assert.False(runtime.TryGetActorBoundSession(actorRef.ActorId, out _));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private static void BindCleanupSession(
        ZLinkFrameworkRuntime runtime,
        ZLinkBackendActorRef actorRef
    ) =>
        runtime.BindActorSession(
            actorRef.ActorId,
            actorRef.NodeRid,
            RoutingId.From("cleanup-session"),
            "cleanup-binding",
            bindingGeneration: 7,
            objectGeneration: actorRef.Generation,
            authorityOwnerGeneration: 1,
            meshName: "entry",
            targetNodeGeneration: 1,
            ownerLeaseGeneration: 1,
            sessionOwnerNodeGeneration: 11
        );

    private static (ZLinkSessionContext Context, ZLinkSessionActor Bound) BindCleanupSession(
        ZLinkFrameworkRuntime runtime,
        CapturingSpotNode node,
        ZLinkBackendActorRef actor
    )
    {
        var sessionRid = RoutingId.From("cleanup-failed-session");
        var context = new ZLinkSessionContext(
            runtime,
            new ZLinkManagedStream(
                new RelayStreamSocket(),
                sessionRid,
                runtime.Registration.Codecs
            ),
            new RelaySessionHandlerRegistry(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        var bound = new ZLinkSessionActor(
            context,
            actor.ActorId,
            sessionRid,
            "cleanup-failed-binding"
        );
        runtime.BindSessionActor(
            actor.ActorId,
            context,
            bound.BindingToken,
            bound,
            7,
            ZLinkSessionBindingRoute.Create(
                new ActorRef(actor.ActorId, actor.Generation, "entry", actor.NodeRid),
                "entry",
                1,
                1,
                1
            ),
            runtime.GetMeshNodeRuntime("entry").LocalRequestSource.NodeGeneration,
            sessionOwnerNodeRid: node.RoutingId,
            sessionOwnerId: "session-owner",
            sessionOwnerLeaseGeneration: 1
        );
        return (context, bound);
    }

    private static async Task<(
        ZlinkStreamMessageKind? Kind,
        byte[] Body
    )?> DispatchSessionDisconnectedAsync(
        ZLinkFrameworkRuntime runtime,
        ZLinkBackendActorRef actorRef,
        bool request
    )
    {
        (ZlinkStreamMessageKind? Kind, byte[] Body)? reply = null;
        var header = new ZlinkStreamHeader(
            request ? ZlinkStreamMessageKind.Request : ZlinkStreamMessageKind.Send,
            ZlinkStreamCodec.Raw,
            request ? ZlinkStreamHeaderFlags.HasRequestSeq : ZlinkStreamHeaderFlags.None,
            request ? new ZlinkStreamRequestSeq(1) : null,
            ZLinkRemoteActorJoinPackets.SessionDisconnectedPacketName,
            ZlinkStreamMetadata.Empty
        );
        using var frames = new ZLinkSpotActorFrameBatch([
            new ZLinkSpotActorFrame(
                ZLinkApplicationJobOrigin.Remote,
                actorRef,
                actorRef,
                actorRef.NodeRid,
                RoutingId.From("cleanup-session"),
                request ? 1UL : 0UL,
                request ? ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind : 0,
                default,
                header,
                Message.From(
                    ZLinkActorBoundSessionRelay.EncodeSessionDisconnected(actorRef.NodeRid, 11, 7)
                ),
                requestSource: AcceptedRequestSource(actorRef.NodeRid),
                directReply: parts =>
                {
                    Assert.True(
                        ZLinkStreamFrameCodec.TryDecode(
                            Assert.Single(parts).AsReadOnlySpan(),
                            out var replyHeader,
                            out var replyBody
                        )
                    );
                    reply = (
                        ZLinkStreamProtocolDefaults.DecodeHeader(replyHeader.ToArray()).Kind,
                        replyBody.ToArray()
                    );
                    return SubmitResult.Ok;
                }
            ),
        ]);
        await new ZLinkActorInboundPipeline(
            runtime,
            new ZLinkEntrySpotActorInboundEndpoint(runtime),
            "entry"
        ).DispatchAsync(frames, CancellationToken.None);
        return reply;
    }

    [Theory]
    [InlineData(ZLinkDiagnosticsLevel.Normal, false)]
    // Errors is the default level: message-flow tracing is off but drops are still recorded.
    [InlineData(ZLinkDiagnosticsLevel.Errors, false)]
    // A host sealed by relocation is not stopping, so the lost notice is still recorded.
    [InlineData(ZLinkDiagnosticsLevel.Normal, true)]
    public async Task Disconnect_cleanup_uses_common_shutdown_reason_for_transport_terminal(
        ZLinkDiagnosticsLevel level,
        bool relocated
    )
    {
        using var flow = new CapturingMessageFlowObserver();
        var node = new CapturingSpotNode();
        var (runtime, actor) = await CreateStartedRuntimeAsync(
            node,
            messageFlowObserver: flow,
            messageFlowMode: level,
            includeActorFactory: false
        );
        try
        {
            var (context, _) = BindCleanupSession(runtime, node, actor);
            if (relocated)
                runtime.SealApplicationAdmissionsForRelocation(CancellationToken.None);
            node.ActorPacketResults.Enqueue(SubmitResult.Terminated);
            await context.ActorCoordinator.CleanupAsync(context, CancellationToken.None);
            var failure = Assert.Single(
                flow.Events,
                item => item.ActorId == actor.ActorId && item.Action == "drop"
            );
            Assert.Equal("shutdown", failure.Reason);
            Assert.NotNull(failure.ErrorType);
            Assert.NotNull(failure.ErrorMessage);
            Assert.Empty(context.Actors.Bound);
            Assert.Single(node.ActorPacketAttempts);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Disconnect_cleanup_settles_when_runtime_stops_before_remote_reply(
        bool throughSession
    )
    {
        using var flow = new CapturingMessageFlowObserver();
        var node = new CapturingSpotNode();
        var (runtime, actor) = await CreateStartedRuntimeAsync(
            node,
            messageFlowObserver: flow,
            messageFlowMode: ZLinkDiagnosticsLevel.Normal,
            includeActorFactory: false,
            defaultRequestTimeout: TimeSpan.FromSeconds(30)
        );
        try
        {
            var (context, bound) = BindCleanupSession(runtime, node, actor);
            var coordinator = runtime._actorBoundSessionCoordinator;
            var submitted = 0;
            // Admission succeeds, but the remote owner never supplies a callback reply.
            coordinator.RemoteFrameRelayAsync = (_, _, _, _, _, _, _, _, _, _, _, _, _, _) =>
            {
                submitted++;
                return ValueTask.CompletedTask;
            };
            if (throughSession)
            {
                var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
                var cleanup = context
                    .ActorCoordinator.CleanupAsync(context, CancellationToken.None)
                    .AsTask();
                Assert.Equal(1, submitted);
                Assert.False(cleanup.IsCompleted);
                // End the request before teardown retires the binding cleanup error sink.
                runtime.SealApplicationAdmissionsForDrain(CancellationToken.None);
                state.StopTokenSource.Cancel();
                await cleanup.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Empty(context.Actors.Bound);
                Assert.DoesNotContain(
                    flow.Events,
                    item => item.ActorId == actor.ActorId && item.Action == "drop"
                );
            }
            else
            {
                var notification = coordinator
                    .NotifyDisconnectedAsync(
                        coordinator.GetSessionBinding(actor.ActorId, bound.BindingToken)!,
                        node,
                        runtime.GetSpotNodeRuntime("entry").LocalRequestSource,
                        CancellationToken.None
                    )
                    .AsTask();
                Assert.False(notification.IsCompleted);
                await runtime.ForceStopAsync(CancellationToken.None);
                var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    notification.WaitAsync(TimeSpan.FromSeconds(5))
                );
                Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
            }
            Assert.Equal(1, submitted);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    // A stop ends the notice before it cancels the shutdown token.
    [InlineData("stop", "canceled", 0)]
    [InlineData("stop", "refused", 0)]
    // A handler failure during the stop is still a failure.
    [InlineData("stop", "handler", 1)]
    // Without a stop, also when relocation sealed the host, the same end is a failure.
    [InlineData("relocation", "canceled", 1)]
    [InlineData("relocation", "refused", 1)]
    [InlineData("none", "canceled", 1)]
    [InlineData("none", "refused", 1)]
    public async Task Disconnect_cleanup_records_no_drop_for_a_notice_the_host_stop_ended(
        string seal,
        string failure,
        int drops
    )
    {
        using var flow = new CapturingMessageFlowObserver();
        var node = new CapturingSpotNode();
        var (runtime, actor) = await CreateStartedRuntimeAsync(
            node,
            messageFlowObserver: flow,
            messageFlowMode: ZLinkDiagnosticsLevel.Normal,
            entrySpotType: typeof(DisconnectCleanupEntrySpot)
        );
        try
        {
            _ = RegisterProbeActor(runtime, actor);
            var entry = Assert.IsType<DisconnectCleanupEntrySpot>(
                runtime.GetSpotNodeRuntime("entry").EntrySpotActivation!.EntrySpot
            );
            entry.HoldDisconnect = failure == "canceled";
            entry.DisconnectFailure = failure switch
            {
                "refused" => new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Rejected,
                    "SPOT application admission is sealed."
                ),
                "handler" => new InvalidOperationException("application failure"),
                _ => null,
            };
            var (context, _) = BindCleanupSession(runtime, node, actor);
            var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
            if (seal == "stop")
                runtime.SealApplicationAdmissionsForDrain(CancellationToken.None);
            else if (seal == "relocation")
                runtime.SealApplicationAdmissionsForRelocation(CancellationToken.None);

            var cleanup = context
                .ActorCoordinator.CleanupAsync(context, CancellationToken.None)
                .AsTask();
            await entry.DisconnectEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            if (failure == "canceled")
                state.CancelActiveSpotOperations();
            await cleanup.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.False(runtime.ShutdownToken.IsCancellationRequested);
            Assert.Empty(context.Actors.Bound);
            Assert.Equal(
                drops,
                flow.Events.Count(item => item.ActorId == actor.ActorId && item.Action == "drop")
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Disconnect_cleanup_after_the_runtime_state_is_disposed_removes_its_bindings()
    {
        using var flow = new CapturingMessageFlowObserver();
        var node = new CapturingSpotNode();
        var (runtime, actor) = await CreateStartedRuntimeAsync(
            node,
            messageFlowObserver: flow,
            messageFlowMode: ZLinkDiagnosticsLevel.Normal,
            includeActorFactory: false
        );
        var (context, _) = BindCleanupSession(runtime, node, actor);
        var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
        runtime.SealApplicationAdmissionsForDrain(CancellationToken.None);
        await state.DisposeAsync();

        await context.ActorCoordinator.CleanupAsync(context, CancellationToken.None);

        Assert.Empty(context.Actors.Bound);
        Assert.DoesNotContain(
            flow.Events,
            item => item.ActorId == actor.ActorId && item.Action == "drop"
        );
        Assert.True(runtime.ShutdownToken.IsCancellationRequested);
        Assert.True(runtime.BoundSessionShutdownToken.IsCancellationRequested);

        // Not in a finally block: a stop that fails too would hide the first failure.
        await runtime.StopAsync(CancellationToken.None);
    }

    // Upper bound on how long a poll may wait before the test is declared hung.
    private static readonly TimeSpan PollHangLimit = TimeSpan.FromSeconds(10);

    private static async Task PollAsync(Func<bool> condition)
    {
        using var deadline = new CancellationTokenSource(PollHangLimit);
        while (!condition())
            await Task.Delay(10, deadline.Token);
    }

    private sealed class FailedSessionStream(Exception failure) : IZLinkStream
    {
        public int Attempts { get; private set; }
        public string SessionId => RoutingId!.Value.ToHex();
        public RoutingId? RoutingId { get; } = Systems.Zlink.RoutingId.From("failed-session");
        public string? LocalAddr => null;
        public string? RemoteAddr => null;

        public bool Write(ZLinkMessage payload, SendFlags flags = SendFlags.None)
        {
            Attempts++;
            throw failure;
        }

        public ValueTask CloseAsync() => ValueTask.CompletedTask;
    }

    private sealed class DisconnectCleanupEntrySpot(IZLinkEntrySpotContext context)
        : IZLinkEntrySpot<ProbeActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;
        public int DisconnectCount { get; private set; }
        public Exception? DisconnectFailure { get; set; }
        public bool HoldDisconnect { get; set; }
        public TaskCompletionSource DisconnectEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Configure() { }

        public ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnDisconnectActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        )
        {
            DisconnectCount++;
            DisconnectEntered.TrySetResult();
            if (HoldDisconnect)
                return new ValueTask(Task.Delay(Timeout.Infinite, cancellationToken));
            return DisconnectFailure is { } failure
                ? ValueTask.FromException(failure)
                : ValueTask.CompletedTask;
        }
    }
}
