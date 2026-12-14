using System.Net.Sockets;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Framework.Runtime.Protocol;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Backend.DotNet.Adapters;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Theory]
    [InlineData("send")]
    [InlineData("unreliable")]
    [InlineData("disconnect")]
    public async Task Retained_BoundSession_Cannot_Push_To_A_Recreated_Actor(string operation)
    {
        var node = new CapturingBoundSessionCloseNode();
        var (runtime, originalRef) = await CreateStartedRuntimeAsync(node);
        try
        {
            var actorId = originalRef.ActorId;
            var original = RegisterProbeActor(runtime, originalRef);
            BindExactLocalSession(runtime, originalRef);
            var retained = original.Context.BoundSession;
            await runtime._actorSessionManager.DestroyActorAsync(originalRef.NodeRid, original);
            Assert.False(runtime.TryGetActorState(actorId, out _));

            var replacementRef = new ZLinkBackendActorRef(
                originalRef.NodeRid,
                actorId,
                originalRef.Generation + 1
            );
            var replacement = RegisterProbeActor(runtime, replacementRef);
            var ownerRid = RoutingId.From("replacement-session-owner");
            var sessionRid = RoutingId.From("replacement-session");
            runtime.BindActorSession(
                actorId,
                ownerRid,
                sessionRid,
                ZLinkActorBoundSessionBindingToken.Canonical(
                    ownerRid,
                    1,
                    "replacement-owner",
                    1,
                    sessionRid,
                    1
                ),
                objectGeneration: replacementRef.Generation,
                authorityOwnerGeneration: 1,
                meshName: "entry",
                ownerLeaseGeneration: 1,
                sessionOwnerId: "replacement-owner",
                sessionOwnerLeaseGeneration: 1
            );
            var current = replacement.Context.BoundSession;
            var closeCount = node.BoundSessionCloses.Count;

            await AssertBoundPushKindAsync(retained, operation, ZLinkFrameworkErrorKind.NotFound);
            Assert.Empty(node.BoundSessionPushes);
            Assert.Equal(closeCount, node.BoundSessionCloses.Count);

            await current.Send(new ProbeRouteMessage("current")).Async();
            await current.Send(new ProbeRouteMessage("current")).Unreliable(7).Async();
            await current.DisconnectAsync();

            Assert.Collection(
                node.BoundSessionPushes,
                push =>
                {
                    Assert.Equal(ownerRid, push.SessionNodeRid);
                    Assert.Null(push.Record.Channel);
                },
                push =>
                {
                    Assert.Equal(ownerRid, push.SessionNodeRid);
                    Assert.Equal((byte)7, push.Record.Channel?.Value);
                }
            );
            Assert.Equal(closeCount + 1, node.BoundSessionCloses.Count);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class CapturingBoundSessionCloseNode
        : CapturingSpotNode,
            IZLinkBackendBoundSessionClose
    {
        public List<ServiceWireCodec.BoundSessionClose54> BoundSessionCloses { get; } = [];

        public void SetBoundSessionCloseHandler(
            Func<ServiceWireCodec.BoundSessionClose54, CancellationToken, ValueTask> handler
        ) { }

        public ValueTask CloseBoundSessionAsync(
            ServiceWireCodec.BoundSessionClose54 request,
            TimeSpan timeout,
            CancellationToken cancellationToken
        )
        {
            BoundSessionCloses.Add(request);
            return ValueTask.CompletedTask;
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Actor_binding_readiness_records_a_drop_only_when_the_session_owner_rejects(
        bool hasBinding,
        bool unreliable
    )
    {
        var node = new CapturingSpotNode();
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, actor) = await CreateStartedRuntimeAsync(
            node,
            observer,
            ZLinkDiagnosticsLevel.Errors
        );
        try
        {
            var state = runtime.GetOrCreateActorState(actor.ActorId);
            state.BindNativeActorRef(actor);
            if (hasBinding)
            {
                // The Actor binding is published, but its Session owner has no matching entry.
                var session = RoutingId.From("not-ready-session");
                runtime.BindActorSession(
                    actor.ActorId,
                    node.RoutingId,
                    session,
                    ZLinkActorBoundSessionBindingToken.Canonical(
                        node.RoutingId,
                        1,
                        "session-owner",
                        1,
                        session,
                        5
                    ),
                    bindingGeneration: 5,
                    objectGeneration: actor.Generation,
                    authorityOwnerGeneration: 1,
                    meshName: "entry",
                    ownerLeaseGeneration: 1
                );
            }
            Assert.Equal(
                hasBinding,
                runtime.TryGetActorBoundSessionForOutbound(actor.ActorId, out _)
            );
            var call = new ZLinkBoundSessionService(runtime)
                .Create(state)
                .Send(new ProbeRouteMessage("push-before-route"));
            if (unreliable)
                call = call.Unreliable(7);

            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await call.Async()
            );
            Assert.Equal(
                hasBinding
                    ? ZLinkFrameworkErrorKind.Unavailable
                    : ZLinkFrameworkErrorKind.InvalidOperation,
                failure.Kind
            );

            Assert.Empty(node.BoundSessionPushes);
            MessageFlowDeliveryTests.WaitForDelivery();
            var drops = observer.Events.Where(flow => flow.Action == "drop");
            if (hasBinding)
                Assert.Equal("stale_target", Assert.Single(drops).Reason);
            else
                Assert.Empty(drops);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(null, false, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData((byte)7, false, ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData(null, true, ZLinkFrameworkErrorKind.NotFound)]
    [InlineData((byte)7, true, ZLinkFrameworkErrorKind.NotFound)]
    public async Task Bound_push_completion_distinguishes_unbind_from_actor_destroy(
        byte? channel,
        bool destroyActor,
        ZLinkFrameworkErrorKind expectedError
    )
    {
        var node = new CapturingSpotNode();
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, actor) = await CreateStartedRuntimeAsync(
            node,
            observer,
            ZLinkDiagnosticsLevel.Errors
        );
        try
        {
            var owner = RoutingId.From("remote-session-node");
            var session = RoutingId.From("session-rid");
            var token = ZLinkActorBoundSessionBindingToken.Native(session);
            var state = runtime.GetOrCreateActorState(actor.ActorId);
            state.BindNativeActorRef(actor);
            runtime.BindActorSession(
                actor.ActorId,
                owner,
                session,
                token,
                bindingGeneration: 5,
                objectGeneration: actor.Generation,
                authorityOwnerGeneration: 3,
                meshName: "entry",
                targetNodeGeneration: 2,
                ownerLeaseGeneration: 4,
                sessionOwnerNodeGeneration: 1
            );

            var removed = false;
            var message = new RouteLossDuringEncoding(() =>
            {
                if (removed)
                    return;
                Assert.True(runtime.TryGetActorBoundSessionForOutbound(actor.ActorId, out _));
                if (destroyActor)
                    state.ClearAfterDestroy();
                else
                    runtime.RemoveActorSessionBinding(actor.ActorId, token);
                removed = true;
            });
            var call = new ZLinkBoundSessionService(runtime).Create(state).Send(message);
            if (channel is { } unreliableChannel)
                call = call.Unreliable(unreliableChannel);

            var completion = call.Async();
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                completion.AsTask()
            );

            Assert.True(removed);
            Assert.Equal(expectedError, failure.Kind);
            Assert.Empty(node.BoundSessionPushes);
            MessageFlowDeliveryTests.WaitForDelivery();
            Assert.DoesNotContain(observer.Events, flow => flow.Action == "drop");
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Bound_push_completes_unavailable_when_the_session_lane_loses_its_binding(
        bool nativeToken
    )
    {
        var node = new CapturingSpotNode();
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, actor) = await CreateStartedRuntimeAsync(
            node,
            observer,
            ZLinkDiagnosticsLevel.Errors
        );
        try
        {
            var session = RoutingId.From("local-session-rid");
            var token = nativeToken
                ? ZLinkActorBoundSessionBindingToken.Native(session)
                : ZLinkActorBoundSessionBindingToken.Canonical(
                    node.RoutingId,
                    1,
                    "session-owner",
                    1,
                    session,
                    5
                );
            runtime.GetOrCreateActorState(actor.ActorId).BindNativeActorRef(actor);
            runtime.BindActorSession(
                actor.ActorId,
                node.RoutingId,
                session,
                token,
                bindingGeneration: 5,
                objectGeneration: actor.Generation,
                authorityOwnerGeneration: 3,
                meshName: "entry",
                targetNodeGeneration: 2,
                ownerLeaseGeneration: 4
            );
            var stream = new RetainedOutboundCapturingStream(session);
            var context = new ZLinkSessionContext(
                runtime,
                stream,
                new RelaySessionHandlerRegistry(),
                static () => ValueTask.CompletedTask,
                static _ => ValueTask.CompletedTask
            );
            var bound = new ZLinkSessionActor(context, actor.ActorId, session, token);
            runtime.BindSessionActor(
                actor.ActorId,
                context,
                token,
                bound,
                bindingGeneration: 5,
                route: ZLinkSessionBindingRoute.Create(
                    new ActorRef(actor.ActorId, actor.Generation, "entry", node.RoutingId),
                    "entry",
                    targetNodeGeneration: 2,
                    authorityOwnerGeneration: 3,
                    ownerLeaseGeneration: 4
                ),
                sessionOwnerNodeGeneration: 1,
                sessionOwnerNodeRid: node.RoutingId,
                sessionOwnerId: "session-owner",
                sessionOwnerLeaseGeneration: 1
            );

            var removed = false;
            var message = new RouteLossDuringEncoding(() =>
            {
                if (removed)
                    return;
                Assert.True(runtime.TryGetSessionActorBinding(actor.ActorId, token, out _));
                runtime.UnbindSessionActor(actor.ActorId, context, token);
                Assert.False(runtime.TryGetSessionActorBinding(actor.ActorId, token, out _));
                Assert.True(runtime.TryGetActorBoundSessionForOutbound(actor.ActorId, out _));
                removed = true;
            });
            Assert.True(runtime.TryGetActorState(actor.ActorId, out var state));
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await new ZLinkBoundSessionService(runtime)
                    .Create(state)
                    .Send(message)
                    .Unreliable(7)
                    .Async()
            );

            Assert.True(removed);
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
            Assert.Empty(node.BoundSessionPushes);
            Assert.Equal(0, node.BoundSessionSendAttempts);
            MessageFlowDeliveryTests.WaitForDelivery();
            var drop = Assert.Single(observer.Events, flow => flow.Action == "drop");
            Assert.Equal("stale_target", drop.Reason);
            Assert.Equal(actor.ActorId, drop.ActorId);
            Assert.Null(drop.StreamSessionId);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData("unbind", ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData("replace", ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData("replacement grace close", ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData("TCP peer FIN", ZLinkFrameworkErrorKind.Unavailable)]
    [InlineData("runtime stop", ZLinkFrameworkErrorKind.ShuttingDown)]
    [InlineData("STREAM close", ZLinkFrameworkErrorKind.ShuttingDown)]
    public async Task Queued_unreliable_bound_push_completes_when_binding_ends(
        string teardown,
        ZLinkFrameworkErrorKind expected
    )
    {
        var node = new CapturingSpotNode();
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        var capture = new PhysicalCloseSessionContext();
        await using var services = new ServiceCollection()
            .AddSingleton(runtime)
            .AddSingleton(capture)
            .BuildServiceProvider();
        ZLinkStreamSessionRuntime? sessionRuntime = null;
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task blocker = Task.CompletedTask;
        Task stop = Task.CompletedTask;
        Task? push = null;
        ZLinkStreamNodeRuntime? streamNode = null;
        ZLinkBackendStreamSocketWrapper? backend = null;
        using var peer = new TcpClient();
        await using var native =
            teardown == "TCP peer FIN" ? Systems.Zlink.Zlink.CreateContext() : null;
        try
        {
            var socket = new CountingStreamSocket();
            if (native is not null)
            {
                backend = new ZLinkBackendStreamSocketWrapper(
                    native.CreateStreamSocket(),
                    null!,
                    new ZLinkMeshCompletionTable(),
                    ownsNode: false
                );
                backend.Bind("tcp://127.0.0.1:0");
                streamNode = new ZLinkStreamNodeRuntime(
                    "bound-push-fin",
                    services,
                    backend,
                    new ZLinkDotNetMonitoringBackendAdapter().OpenSocketMonitor(backend),
                    typeof(PhysicalCloseSession),
                    new ZLinkRuntimeTaskRunner(
                        runtime.ErrorSink,
                        CancellationToken.None,
                        runtime.ExecutionOwner
                    ),
                    "tcp"
                );
                streamNode.Start();
                var endpoint = new Uri(backend.GetLastEndpoint());
                using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                await peer.ConnectAsync(endpoint.Host, endpoint.Port, deadline.Token);
                await capture.Connected.Task.WaitAsync(deadline.Token);
                sessionRuntime = Assert.IsType<ZLinkStreamSessionRuntime>(
                    capture.Context.SessionRuntime
                );
            }
            else
            {
                sessionRuntime = await ZLinkStreamSessionRuntime.CreateAsync(
                    services,
                    socket,
                    RoutingId.From("queued-session-rid"),
                    typeof(PhysicalCloseSession),
                    static _ => { },
                    "tcp",
                    TimeProvider.System
                );
                sessionRuntime.Stream.UpdateAddresses("tcp://127.0.0.1:5555", null);
            }
            var session = sessionRuntime.Stream.RoutingId!.Value;
            var (context, entry) = BindLocalPushFixture(
                runtime,
                node,
                actor,
                session,
                sessionRuntime.Stream,
                capture.Context
            );
            var token = entry.BindingToken;
            var entered = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            blocker = entry
                .EgressLane.RunAsync(() =>
                {
                    entered.SetResult();
                    return new ValueTask(release.Task);
                })
                .AsTask();
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.True(runtime.TryGetActorState(actor.ActorId, out var state));
            push = new ZLinkBoundSessionService(runtime)
                .Create(state)
                .Send(new ProbeRouteMessage("queued-unreliable-push"))
                .Unreliable(7)
                .Async()
                .AsTask();
            // The preceding work still owns the lane when the push joins the FIFO.
            using var enqueued = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (entry.EgressLane.QueuedWorkCount == 0 && !push.IsCompleted)
                await Task.Delay(10, enqueued.Token);
            Assert.Equal(1, entry.EgressLane.QueuedWorkCount);
            switch (teardown)
            {
                case "unbind":
                    runtime.UnbindSessionActor(actor.ActorId, context, token);
                    break;
                case "replace":
                    var replacement = RoutingId.From("replacement-session-rid");
                    BindLocalPushFixture(
                        runtime,
                        node,
                        actor,
                        replacement,
                        new ZLinkManagedStream(socket, replacement, runtime.Registration.Codecs)
                    );
                    break;
                case "replacement grace close":
                    // The Actor points to the new owner while this Session owner
                    // still holds the retired physical binding named by command 51.
                    var newOwner = RoutingId.From("new-session-owner");
                    var newSession = RoutingId.From("new-session");
                    var newGeneration = entry.BindingGeneration + 1;
                    var newToken = ZLinkActorBoundSessionBindingToken.Canonical(
                        newOwner,
                        1,
                        "new-owner",
                        1,
                        newSession,
                        newGeneration
                    );
                    runtime.BindActorSession(
                        actor.ActorId,
                        newOwner,
                        newSession,
                        newToken,
                        bindingGeneration: newGeneration,
                        objectGeneration: actor.Generation,
                        authorityOwnerGeneration: 3,
                        meshName: "entry",
                        targetNodeGeneration: 2,
                        ownerLeaseGeneration: 4,
                        sessionOwnerId: "new-owner",
                        sessionOwnerLeaseGeneration: 1
                    );
                    Assert.True(
                        runtime.TryGetActorBoundSessionForOutbound(actor.ActorId, out var current)
                    );
                    Assert.Equal(newToken, current.BindingToken);
                    Assert.Equal(1, entry.EgressLane.QueuedWorkCount);
                    Assert.True(
                        sessionRuntime.TryEnqueueActorBindingReplaced(
                            actor.ActorId,
                            entry.SessionOwnerNodeRid,
                            entry.SessionOwnerNodeGeneration,
                            entry.SessionOwnerId,
                            entry.SessionOwnerLeaseGeneration,
                            session,
                            entry.BindingGeneration
                        )
                    );
                    break;
                case "TCP peer FIN":
                    peer.Client.Shutdown(SocketShutdown.Send);
                    break;
                case "runtime stop":
                    stop = runtime.StopAsync(CancellationToken.None).AsTask();
                    break;
                case "STREAM close":
                    await sessionRuntime.CloseAsync();
                    break;
            }

            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                push.WaitAsync(TimeSpan.FromSeconds(3))
            );
            Assert.Equal(expected, failure.Kind);
            Assert.Equal(0, entry.EgressLane.QueuedWorkCount);
            Assert.Empty(node.BoundSessionPushes);
            if (teardown == "runtime stop")
            {
                Assert.True(runtime.BoundSessionShutdownToken.IsCancellationRequested);
                release.SetResult();
                await blocker;
                await stop;
                Assert.Equal(0, socket.UnreliableSendCount);
            }
            if (teardown == "TCP peer FIN")
            {
                var error = await capture.Error.Task.WaitAsync(TimeSpan.FromSeconds(3));
                Assert.Equal(ZLinkStreamSessionError.TransportError, error.Error);
                Assert.Equal("Disconnected", error.Message);
            }
        }
        finally
        {
            release.TrySetResult();
            await blocker;
            if (push is not null)
                await Task.WhenAny(push, Task.Delay(TimeSpan.FromSeconds(5)));
            await stop;
            if (streamNode is not null)
                await streamNode.DisposeAsync();
            else if (sessionRuntime is not null)
                await sessionRuntime.DisposeAsync();
            else if (backend is not null)
                await backend.DisposeAsync();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

#if DEBUG
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task New_bound_push_is_shutting_down_before_the_drain_gate_seals(bool force)
    {
        var node = new CapturingSpotNode();
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        using var releaseStop = new ManualResetEventSlim();
        var beforeSeal = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var timeout = TimeSpan.FromSeconds(5);
        Task? stop = null;
        try
        {
            var bound = CreateNativeBoundSession(runtime, actor);
            Assert.True(runtime.IsStarted);
            Assert.False(runtime.DrainAdmission.IsSealed);
            stop = Task.Run(async () =>
            {
                ZLinkStateLane.WorkObserver.Value = (stage, _) =>
                {
                    if (
                        stage == "lane-entry"
                        && !runtime.IsStarted
                        && !runtime.DrainAdmission.IsSealed
                    )
                    {
                        beforeSeal.TrySetResult();
                        Assert.True(releaseStop.Wait(timeout));
                    }
                };
                try
                {
                    if (force)
                        await runtime.ForceStopAsync(CancellationToken.None);
                    else
                        await runtime.StopAsync(CancellationToken.None);
                }
                finally
                {
                    ZLinkStateLane.WorkObserver.Value = null;
                }
            });
            await beforeSeal.Task.WaitAsync(timeout);
            Assert.False(runtime.IsStarted);
            Assert.False(runtime.DrainAdmission.IsSealed);
            Assert.False(runtime.BoundSessionShutdownToken.IsCancellationRequested);

            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                bound
                    .Send(new ProbeRouteMessage("new-after-stopping"))
                    .Async()
                    .AsTask()
                    .WaitAsync(timeout)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
            Assert.Equal(0, node.BoundSessionSendAttempts);
        }
        finally
        {
            releaseStop.Set();
            if (stop is not null)
                await stop;
            await runtime.StopAsync(CancellationToken.None);
        }
    }
#endif

    [Fact]
    public async Task Pending_native_push_reports_shutting_down_when_its_target_disappears()
    {
        var sending = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var targetLost = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var node = new CapturingSpotNode
        {
            BoundSessionSendBeforeResult = () =>
            {
                sending.SetResult();
                return new ValueTask(targetLost.Task);
            },
            BoundSessionSubmitFailure = ZlinkSubmitException.ErrorCode.NotFound,
        };
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        using var releaseStop = new ManualResetEventSlim();
        var sealing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var timeout = TimeSpan.FromSeconds(5);
        Task? push = null;
        Task? stop = null;
        try
        {
            var bound = CreateNativeBoundSession(runtime, actor);
            Assert.True(runtime.DrainAdmission.TryBeginRelocationFence(static _ => true));
            var rollback = runtime.DrainAdmission.TryAcquireRelocationRollbackLease(static () =>
                true
            );
            using var lease = Assert.IsType<ZLinkRelocationRollbackLease>(rollback.Lease);
            using var delaySeal = lease.CancellationToken.Register(() =>
            {
                sealing.TrySetResult();
                releaseStop.Wait(timeout);
            });

            try
            {
                var shutdown = runtime.BoundSessionShutdownToken;
                push = bound
                    .Send(new ProbeRouteMessage("target-lost-during-stop"))
                    .Async()
                    .AsTask();
                await sending.Task.WaitAsync(timeout);
                Assert.True(runtime.IsStarted);
                stop = Task.Run(() => runtime.StopAsync(CancellationToken.None).AsTask());
                await sealing.Task.WaitAsync(timeout);
                Assert.False(runtime.IsStarted);
                Assert.False(shutdown.IsCancellationRequested);

                targetLost.SetResult();
                var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    push.WaitAsync(timeout)
                );
                Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
                Assert.False(shutdown.IsCancellationRequested);
                Assert.Equal(1, node.BoundSessionSendAttempts);
                Assert.Empty(node.BoundSessionReplies);
            }
            finally
            {
                releaseStop.Set();
            }
        }
        finally
        {
            targetLost.TrySetResult();
            if (push is not null)
                await push.ConfigureAwait(
                    ConfigureAwaitOptions.SuppressThrowing
                        | ConfigureAwaitOptions.ContinueOnCapturedContext
                );
            if (stop is not null)
                await stop;
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Admitted_native_push_observes_stopping_before_bound_session_token_cancels()
    {
        var node = new CapturingSpotNode { BoundSessionSendAccepted = true };
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        using var allowEncoding = new ManualResetEventSlim();
        using var allowStop = new ManualResetEventSlim();
        var encoding = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sealing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var timeout = TimeSpan.FromSeconds(5);
        Task? push = null;
        Task? stop = null;
        try
        {
            var bound = CreateNativeBoundSession(runtime, actor);
            Assert.True(runtime.DrainAdmission.TryBeginRelocationFence(static _ => true));
            var rollback = runtime.DrainAdmission.TryAcquireRelocationRollbackLease(static () =>
                true
            );
            using var lease = Assert.IsType<ZLinkRelocationRollbackLease>(rollback.Lease);
            using var delaySeal = lease.CancellationToken.Register(() =>
            {
                sealing.TrySetResult();
                allowStop.Wait(timeout);
            });
            var message = new RouteLossDuringEncoding(() =>
            {
                encoding.TrySetResult();
                Assert.True(allowEncoding.Wait(timeout));
            });
            push = Task.Run(() => bound.Send(message).Async().AsTask());
            await encoding.Task.WaitAsync(timeout);

            var stopping = runtime.BoundSessionShutdownToken;
            stop = Task.Run(() => runtime.StopAsync(CancellationToken.None).AsTask());
            try
            {
                await sealing.Task.WaitAsync(timeout);
                Assert.False(runtime.IsStarted);
                Assert.False(stopping.IsCancellationRequested);
                allowEncoding.Set();
                var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    push.WaitAsync(timeout)
                );
                Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
                Assert.False(stopping.IsCancellationRequested);
                Assert.Equal(0, node.BoundSessionSendAttempts);
            }
            finally
            {
                allowStop.Set();
            }
        }
        finally
        {
            allowEncoding.Set();
            if (push is not null)
                await push.ConfigureAwait(
                    ConfigureAwaitOptions.SuppressThrowing
                        | ConfigureAwaitOptions.ContinueOnCapturedContext
                );
            if (stop is not null)
                await stop;
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Pending_bound_push_and_reply_stop_before_transport_shutdown()
    {
        var node = new CapturingSpotNode { BoundSessionSendAccepted = false };
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        Task stop = Task.CompletedTask;
        try
        {
            var bound = CreateNativeBoundSession(runtime, actor);
            var shutdown = runtime.ShutdownToken;
            using ((await runtime.AdmitOperationAsync()).Enter())
            {
                var push = bound.Send(new ProbeRouteMessage("pending")).Async().AsTask();
                var header = new ZlinkStreamHeader(
                    ZlinkStreamMessageKind.Request,
                    ZlinkStreamCodec.Json,
                    ZlinkStreamHeaderFlags.HasRequestSeq,
                    new ZlinkStreamRequestSeq(17),
                    "pending",
                    ZlinkStreamMetadata.Empty
                );
                var reply = ZLinkActorBoundSessionRelay
                    .SendReplyAsync(
                        runtime,
                        actor.ActorId,
                        actor,
                        default,
                        default,
                        requestId: 19,
                        flags: 0,
                        replyCapability: null,
                        isNoBind: false,
                        requestHeader: header,
                        reply: ZLinkActorReply.FromError(
                            new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.Unavailable,
                                "probe"
                            )
                        ),
                        cancellationToken: CancellationToken.None
                    )
                    .AsTask();
                Assert.True(
                    SpinWait.SpinUntil(
                        () => node.BoundSessionSendAttempts == 2,
                        TimeSpan.FromSeconds(2)
                    )
                );

                using (ExecutionContext.SuppressFlow())
                    stop = Task.Run(() => runtime.StopAsync(CancellationToken.None).AsTask());

                var pushFailure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    push.WaitAsync(TimeSpan.FromSeconds(3))
                );
                var replyFailure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    reply.WaitAsync(TimeSpan.FromSeconds(3))
                );
                Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, pushFailure.Kind);
                Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, replyFailure.Kind);
                Assert.False(shutdown.IsCancellationRequested);
                Assert.Empty(node.BoundSessionReplies);
                Assert.Equal(2, node.BoundSessionSendAttempts);
            }
            await stop.WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Native_reliable_only_binding_rejects_unreliable_push_without_drop()
    {
        var node = new CapturingSpotNode { BoundSessionSendAccepted = true };
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, actor) = await CreateStartedRuntimeAsync(
            node,
            observer,
            ZLinkDiagnosticsLevel.Errors
        );
        try
        {
            var bound = CreateNativeBoundSession(runtime, actor);
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                bound.Send(new ProbeRouteMessage("unsupported")).Unreliable(7).Async().AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, failure.Kind);
            Assert.Equal(0, node.BoundSessionSendAttempts);
            Assert.Empty(node.BoundSessionPushes);
            MessageFlowDeliveryTests.WaitForDelivery();
            Assert.DoesNotContain(observer.Events, flow => flow.Action == "drop");

            await bound.Send(new ProbeRouteMessage("reliable")).Async();
            Assert.Equal(1, node.BoundSessionSendAttempts);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Ready_binding_without_an_unreliable_route_rejects_only_unreliable_push()
    {
        var node = new CapturingSpotNode();
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, actor) = await CreateStartedRuntimeAsync(
            node,
            observer,
            ZLinkDiagnosticsLevel.Errors
        );
        try
        {
            var session = RoutingId.From("reliable-only-session-rid");
            var stream = new RetainedOutboundCapturingStream(session);
            BindLocalPushFixture(runtime, node, actor, session, stream);
            var writes = stream.Writes.Count;
            Assert.True(runtime.TryGetActorState(actor.ActorId, out var state));
            var bound = new ZLinkBoundSessionService(runtime).Create(state);
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                bound.Send(new ProbeRouteMessage("unsupported")).Unreliable(7).Async().AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, failure.Kind);
            Assert.Equal(writes, stream.Writes.Count);
            Assert.Empty(node.BoundSessionPushes);
            MessageFlowDeliveryTests.WaitForDelivery();
            Assert.DoesNotContain(observer.Events, flow => flow.Action == "drop");

            await bound.Send(new ProbeRouteMessage("reliable")).Async();
            Assert.Equal(writes + 1, stream.Writes.Count);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private static (
        ZLinkSessionContext Context,
        ZLinkSessionBindingEntry Entry
    ) BindLocalPushFixture(
        ZLinkFrameworkRuntime runtime,
        CapturingSpotNode node,
        ZLinkBackendActorRef actor,
        RoutingId session,
        IZLinkStream stream,
        ZLinkSessionContext? context = null
    )
    {
        var token = ZLinkActorBoundSessionBindingToken.Native(session);
        runtime.BindActorSession(
            actor.ActorId,
            node.RoutingId,
            session,
            token,
            bindingGeneration: 5,
            objectGeneration: actor.Generation,
            authorityOwnerGeneration: 3,
            meshName: "entry",
            targetNodeGeneration: 2,
            ownerLeaseGeneration: 4
        );
        context ??= new ZLinkSessionContext(
            runtime,
            stream,
            new RelaySessionHandlerRegistry(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        runtime.BindSessionActor(
            actor.ActorId,
            context,
            token,
            new ZLinkSessionActor(context, actor.ActorId, session, token),
            bindingGeneration: 5,
            route: ZLinkSessionBindingRoute.Create(
                new ActorRef(actor.ActorId, actor.Generation, "entry", node.RoutingId),
                "entry",
                targetNodeGeneration: 2,
                authorityOwnerGeneration: 3,
                ownerLeaseGeneration: 4
            ),
            sessionOwnerNodeGeneration: 1,
            sessionOwnerNodeRid: node.RoutingId,
            sessionOwnerId: "session-owner",
            sessionOwnerLeaseGeneration: 1
        );
        Assert.True(runtime.TryGetSessionActorBinding(actor.ActorId, token, out var entry));
        return (context, entry);
    }

    [Fact]
    public async Task Bound_push_is_unavailable_while_the_retained_native_binding_has_no_actor_ref()
    {
        var node = new CapturingSpotNode();
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        try
        {
            var bound = CreateNativeBoundSession(runtime, actor);
            Assert.True(runtime.TryGetActorState(actor.ActorId, out var state));
            Assert.True(state.TryGetBoundSession(out var binding));
            Assert.Equal(actor, state.NativeActorRef);

            await state.PrepareForTransferredActivationAsync(CancellationToken.None);

            Assert.Null(state.NativeActorRef);
            Assert.True(state.TryGetBoundSession(out var retained));
            Assert.Equal(binding.BindingToken, retained.BindingToken);
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                bound.Send(new ProbeRouteMessage("native-actor-ref-missing")).Async().AsTask()
            );
            Assert.Equal(0, node.BoundSessionSendAttempts);
            Assert.Empty(node.BoundSessionReplies);
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Bound_push_completes_unavailable_when_core_cannot_find_its_target()
    {
        var node = new CapturingSpotNode
        {
            BoundSessionSubmitFailure = ZlinkSubmitException.ErrorCode.NotFound,
        };
        var (runtime, actor) = await CreateStartedRuntimeAsync(node);
        try
        {
            var bound = CreateNativeBoundSession(runtime, actor);
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                bound.Send(new ProbeRouteMessage("target-lost")).Async().AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
            Assert.Equal(1, node.BoundSessionSendAttempts);
            Assert.Empty(node.BoundSessionReplies);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task Shut_down_runtime_rejects_bound_push_before_resolving_the_binding()
    {
        var (runtime, actor) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        await runtime.StopAsync(CancellationToken.None);
        runtime.TryGetActorState(actor.ActorId, out var state);

        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await new ZLinkBoundSessionService(runtime)
                .Create(state)
                .Send(new ProbeRouteMessage("unreliable-push"))
                .Unreliable(7)
                .Async()
        );

        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
    }

    private sealed class RouteLossDuringEncoding(Action removeBinding)
    {
        public string Value
        {
            get
            {
                removeBinding();
                return "bound-session-push";
            }
        }
    }

    /// <summary>
    /// A push from an Actor to a session bound on another node is one
    /// boundSessionSend(36) record to the Session owner: the Actor fence and
    /// expected binding generation from the Actor's binding, flag 0x10 and the
    /// channel only for `.Unreliable(n)` (04-session/02-session-actor-binding §5).
    /// </summary>
    private static (ZlinkStreamMessageKind Kind, string Body) DescribePushFrame(byte[] frame)
    {
        Assert.True(ZLinkStreamFrameCodec.TryDecode(frame, out var header, out var body));
        return (
            ZLinkStreamProtocolDefaults.DecodeHeader(header.ToArray()).Kind,
            System.Text.Encoding.UTF8.GetString(body.ToArray())
        );
    }

    [Theory]
    [InlineData(null)]
    [InlineData((byte)0)]
    [InlineData((byte)200)]
    public async Task Remote_session_push_is_one_bound_session_send_record(byte? channel)
    {
        var (runtime, node, actor, _, _, sessionOwner) = await CreateDuplicateBindFixtureAsync();
        try
        {
            var replies = new List<(RequestResult Result, uint Code, string? Message)>();
            await BindDuplicateSessionAsync(
                runtime,
                actor,
                sessionOwner,
                "session-rid",
                5,
                replies
            );
            Assert.Equal(RequestResult.Ok, Assert.Single(replies).Result);

            Assert.True(runtime.TryGetActorState(actor.ActorId, out var state));
            var call = new ZLinkBoundSessionService(runtime)
                .Create(state)
                .Send(new ProbeRouteMessage("remote-push"));
            if (channel is { } unreliableChannel)
                call = call.Unreliable(unreliableChannel);
            await call.Async();

            var push = Assert.Single(node.BoundSessionPushes);
            Assert.Equal(sessionOwner, push.SessionNodeRid);
            Assert.Equal(
                ServiceWireCodec.EncodeBoundSessionSend36Header(
                    BoundSessionSendFixture.Record(
                        actor.ActorId,
                        actor.Generation,
                        node.RoutingId,
                        1,
                        41,
                        51,
                        5,
                        channel
                    ),
                    ServiceWireCodec.DecodeContext.Empty
                ),
                ServiceWireCodec.EncodeBoundSessionSend36Header(
                    push.Record,
                    ServiceWireCodec.DecodeContext.Empty
                )
            );
            Assert.Equal(channel is null, push.Record.Channel is null);
            // The Actor owner sends the plain Send frame; the Session owner converts it.
            var (kind, body) = DescribePushFrame(push.Frame);
            Assert.Equal(ZlinkStreamMessageKind.Send, kind);
            Assert.Contains("remote-push", body);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }
}
