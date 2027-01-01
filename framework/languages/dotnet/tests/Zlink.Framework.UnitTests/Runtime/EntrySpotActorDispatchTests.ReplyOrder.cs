using System.Collections.Concurrent;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task Remote_EntrySpot_session_actor_reply_submission_order(bool fail, bool cancel)
    {
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        using var caller = new CancellationTokenSource();
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            var events = new ConcurrentQueue<string>();
            var replies = new ConcurrentQueue<byte[]>();
            Task? next = null;
            actor.OnRequest = () =>
            {
                next = state
                    .ExecuteDispatchAsync(
                        _ =>
                        {
                            events.Enqueue("next");
                            return ValueTask.CompletedTask;
                        },
                        CancellationToken.None
                    )
                    .AsTask();
                if (cancel)
                    caller.Cancel();
                if (fail)
                    throw new InvalidOperationException("request");
            };

            var parts = CreateActorRequestParts(
                    actorRef,
                    "request",
                    "first",
                    7,
                    ZLinkActorBoundSessionRelay.ActorRecvInfoNoBind,
                    sourceNodeRid: "remote",
                    sourceSessionRid: null
                )
                .ToArray();
            parts[0] = parts[0] with
            {
                DirectReply = messages =>
                {
                    replies.Enqueue(CopyMessageBytes(messages));
                    events.Enqueue(state.OwnsCurrentDispatch ? "reply" : "outside");
                    return SubmitResult.Ok;
                },
            };

            var timeout = TimeSpan.FromSeconds(5);
            var dispatch = DispatchEntryActorPartsAsync(runtime, parts, caller.Token).AsTask();
            if (cancel)
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                    dispatch.WaitAsync(timeout)
                );
            else
                await dispatch.WaitAsync(timeout);

            Assert.NotNull(next);
            await next.WaitAsync(timeout);
            if (cancel)
            {
                Assert.Empty(replies);
                Assert.Equal<string>(["next"], events);
                return;
            }

            Assert.Equal<string>(["reply", "next"], events);
            Assert.Equal(
                fail ? ZlinkStreamMessageKind.Error : ZlinkStreamMessageKind.Response,
                DecodeReplyKind(Assert.Single(replies))
            );
        }
        finally
        {
            await runtime.StopAsync(default);
        }
    }

    private static byte[] CopyMessageBytes(IReadOnlyList<Message> messages) =>
        messages.Single().AsReadOnlySpan().ToArray();

    private static ZlinkStreamMessageKind DecodeReplyKind(byte[] frame)
    {
        Assert.True(ZLinkStreamFrameCodec.TryDecode(frame, out var header, out _));
        return ZLinkStreamProtocolDefaults.DecodeHeader(header.ToArray()).Kind;
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, false)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, true)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, false)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, true)]
    public async Task UserSpot_session_actor_reply_order(ZLinkUserSpotExecutionMode mode, bool fail)
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            userSpotType: typeof(ReplyOrderSpot),
            userSpotExecutionMode: mode
        );
        var timeout = TimeSpan.FromSeconds(5);
        var transport = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            var created = await runtime.GetOrCreateAsync<ReplyOrderSpot>("reply-order");
            var activation = GetSpotActivation(runtime, created.Spot.SpotId);
            state.JoinSpot(activation);
            var spot = Assert.IsType<ReplyOrderSpot>(activation.Spot);
            spot.Release = release.Task;

            var (session, bound, stream) = BindReplySession(runtime, actorRef);

            ZLinkSpotActorFrameBatch Capture(string value, ZlinkStreamMessageKind kind) =>
                ZLinkActorHandoffIngress.CaptureMovingFrames(
                    ZLinkApplicationJobOrigin.Remote,
                    runtime,
                    "entry",
                    CreateActorRequestParts(actorRef, "ordered", value, 0, 0, kind: kind)
                );

            using var first = Capture(fail ? "error" : "first", ZlinkStreamMessageKind.Request);
            using var request = Capture("request", ZlinkStreamMessageKind.Request);
            using var send = Capture("send", ZlinkStreamMessageKind.Send);
            using var client = Capture("client", ZlinkStreamMessageKind.Request);
            ZLinkSerialTurn? registrationTurn = null;
            ZLinkActorReply? registered = null;
            var registering = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var allowRegistration = new ManualResetEventSlim();
            var pending = session
                .ActorCoordinator.RelayToActorAsync(
                    bound,
                    first[0].Header,
                    first[0].Body,
                    (_, result, _) =>
                    {
                        registrationTurn = ZLinkSerialTurn.Current;
                        registering.TrySetResult();
                        if (!allowRegistration.Wait(timeout))
                            throw new TimeoutException();
                        registered = result;
                        spot.Events.Enqueue("reply");
                        return new ValueTask(transport.Task);
                    },
                    default
                )
                .AsTask();
            await spot.Started.Task.WaitAsync(timeout);
            var nextRequest = activation
                .SubmitActorForReplyAsync(
                    actor,
                    state,
                    request[0].Header,
                    request[0].Body,
                    null,
                    default,
                    request[0].SourceSessionRid
                )
                .AsTask();
            var nextSend = activation
                .SubmitActorAsync(
                    actor,
                    state,
                    send[0].Header,
                    send[0].Body,
                    null,
                    default,
                    send[0].SourceSessionRid
                )
                .AsTask();
            var nextClient = session
                .ActorCoordinator.RelayToActorAsync(
                    bound,
                    client[0].Header,
                    client[0].Body,
                    static (_, _, _) => ValueTask.CompletedTask,
                    default
                )
                .AsTask();
            Assert.Empty(spot.Events);
            release.SetResult();
            await registering.Task.WaitAsync(timeout);
            try
            {
                Assert.NotNull(spot.HandlerTurn);
                Assert.Same(spot.HandlerTurn, registrationTurn);
                Assert.Empty(spot.Events);
                Assert.Empty(stream.Writes);
            }
            finally
            {
                allowRegistration.Set();
            }
            await Task.WhenAll(nextRequest, nextSend, nextClient).WaitAsync(timeout);
            Assert.False(pending.IsCompleted);
            transport.SetResult();
            await pending.WaitAsync(timeout);
            Assert.Equal(
                fail ? ZlinkStreamMessageKind.Error : ZlinkStreamMessageKind.Response,
                registered!.Kind
            );
            Assert.Equal<string>(
                ["reply", "request", "push", "send", "push", "client"],
                spot.Events
            );
            Assert.Equal(2, stream.Writes.Count);
        }
        finally
        {
            release.TrySetResult();
            transport.TrySetResult();
            await runtime.StopAsync(default);
        }
    }

    private static (
        ZLinkSessionContext Session,
        ZLinkSessionActor Bound,
        RetainedOutboundCapturingStream Stream
    ) BindReplySession(ZLinkFrameworkRuntime runtime, ZLinkBackendActorRef actorRef)
    {
        var rid = RoutingId.From("source-session");
        var stream = new RetainedOutboundCapturingStream(rid);
        var session = new ZLinkSessionContext(
            runtime,
            stream,
            new RelaySessionHandlerRegistry(),
            static () => ValueTask.CompletedTask,
            static _ => ValueTask.CompletedTask
        );
        const string token = "reply-order-binding";
        var bound = new ZLinkSessionActor(session, actorRef.ActorId, rid, token);
        runtime.BindSessionActor(
            actorRef.ActorId,
            session,
            token,
            bound,
            bindingGeneration: 1,
            route: ZLinkSessionBindingRoute.Create(
                new ActorRef(actorRef.ActorId, actorRef.Generation, "entry", actorRef.NodeRid),
                "entry",
                targetNodeGeneration: 1,
                authorityOwnerGeneration: 1,
                ownerLeaseGeneration: 1
            ),
            sessionOwnerNodeGeneration: 1,
            sessionOwnerNodeRid: actorRef.NodeRid,
            sessionOwnerId: "session-owner",
            sessionOwnerLeaseGeneration: 1
        );
        runtime.BindActorSession(
            actorRef.ActorId,
            actorRef.NodeRid,
            rid,
            token,
            objectGeneration: actorRef.Generation,
            authorityOwnerGeneration: 1,
            meshName: "entry",
            ownerLeaseGeneration: 1,
            sessionOwnerId: "session-owner",
            sessionOwnerLeaseGeneration: 1
        );
        return (session, bound, stream);
    }

    [Theory]
    [InlineData("request", ZlinkStreamMessageKind.Response)]
    [InlineData("throw", ZlinkStreamMessageKind.Error)]
    public async Task EntrySpot_session_actor_reply_order(
        string packet,
        ZlinkStreamMessageKind expected
    )
    {
        var probe = new DispatchProbe();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            dispatchProbe: probe
        );
        var timeout = TimeSpan.FromSeconds(5);
        var registering = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var allowRegistration = new ManualResetEventSlim();
        var transport = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        try
        {
            RegisterProbeActor(runtime, actorRef);
            using var frames = ZLinkActorHandoffIngress.CaptureMovingFrames(
                ZLinkApplicationJobOrigin.Remote,
                runtime,
                "entry",
                CreateActorRequestParts(actorRef, packet, "entry", 0, 0)
            );
            using var sends = ZLinkActorHandoffIngress.CaptureMovingFrames(
                ZLinkApplicationJobOrigin.Remote,
                runtime,
                "entry",
                CreateActorRequestParts(
                    actorRef,
                    "second",
                    "second",
                    0,
                    0,
                    kind: ZlinkStreamMessageKind.Send
                )
            );
            var frame = frames[0];
            var (session, bound, _) = BindReplySession(runtime, actorRef);
            var mailbox = runtime.GetOrCreateActorState(actorRef.ActorId)._dispatchMailbox;
            ZLinkActorReply? registered = null;
            var first = Task.Run(async () =>
                await session.ActorCoordinator.RelayToActorAsync(
                    bound,
                    frame.Header,
                    frame.Body,
                    (_, reply, _) =>
                    {
                        registering.TrySetResult();
                        if (!allowRegistration.Wait(timeout))
                            throw new TimeoutException();
                        registered = reply;
                        probe.Events.Enqueue("first");
                        return new ValueTask(transport.Task);
                    },
                    default
                )
            );
            await registering.Task.WaitAsync(timeout);
            var pending = mailbox._queue.ApplicationPendingCount;
            var request = runtime
                .SubmitActorForReplyAsync(
                    actorRef.ActorId,
                    frame.Header,
                    frame.Body,
                    default,
                    _ => probe.Events.Enqueue("request")
                )
                .AsTask();
            Assert.True(SpinWait.SpinUntil(() => mailbox.PendingRequestCount == 1, timeout));
            var send = runtime
                .SubmitActorByIdAsync(
                    actorRef.ActorId,
                    sends[0].Header,
                    sends[0].Body,
                    default,
                    null
                )
                .AsTask();
            Assert.True(
                SpinWait.SpinUntil(
                    () => mailbox._queue.ApplicationPendingCount >= pending + 2,
                    timeout
                )
            );
            var client = session
                .ActorCoordinator.RelayToActorAsync(
                    bound,
                    frame.Header,
                    frame.Body,
                    (_, _, _) =>
                    {
                        probe.Events.Enqueue("client");
                        return ValueTask.CompletedTask;
                    },
                    default
                )
                .AsTask();
            Assert.True(SpinWait.SpinUntil(() => mailbox.PendingRequestCount == 2, timeout));
            Assert.Empty(probe.Events);
            allowRegistration.Set();
            await Task.WhenAll(request, send, client).WaitAsync(timeout);
            await probe.ActorASecondStarted.Task.WaitAsync(timeout);
            Assert.Equal(expected, registered!.Kind);
            Assert.Equal(expected, (await request).Kind);
            Assert.False(first.IsCompleted);
            transport.SetResult();
            await first.WaitAsync(timeout);
            Assert.Equal<string>(
                ["first", "request", "actor-a:second:start", "client"],
                probe.Events
            );
        }
        finally
        {
            allowRegistration.Set();
            transport.TrySetResult();
            await runtime.StopAsync(default);
        }
    }

    [Fact]
    public async Task EntrySpot_canceled_handler_return_skips_reply_registration()
    {
        var probe = new DispatchProbe();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            entrySpotType: typeof(BlockedEntrySpot),
            dispatchProbe: probe
        );
        var timeout = TimeSpan.FromSeconds(5);
        try
        {
            RegisterProbeActor(runtime, actorRef);
            using var frames = ZLinkActorHandoffIngress.CaptureMovingFrames(
                ZLinkApplicationJobOrigin.Remote,
                runtime,
                "entry",
                CreateActorRequestParts(actorRef, "blocked-reply", "entry", 0, 0)
            );
            using var caller = new CancellationTokenSource();
            var calls = 0;
            var pending = runtime
                .SubmitActorForReplyAsync(
                    actorRef.ActorId,
                    frames[0].Header,
                    frames[0].Body,
                    caller.Token,
                    _ => Interlocked.Increment(ref calls)
                )
                .AsTask();
            await probe.ActorAFirstStarted.Task.WaitAsync(timeout);
            caller.Cancel();
            probe.ReleaseActorAFirst.SetResult();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                pending.WaitAsync(timeout)
            );
            await probe.ActorASecondStarted.Task.WaitAsync(timeout);
            using var turn = await runtime
                .GetOrCreateActorState(actorRef.ActorId)
                ._dispatchMailbox.EnterAsync(default)
                .AsTask()
                .WaitAsync(timeout);
            Assert.Equal(0, calls);
        }
        finally
        {
            probe.ReleaseActorAFirst.TrySetResult();
            await runtime.StopAsync(default);
        }
    }

    private sealed class BlockedEntrySpot(IZLinkEntrySpotContext context) : IZLinkEntrySpot
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure() =>
            Context.Handlers.AddHandler<BlockedEntryRequestHandler>("blocked-reply");
    }

    private sealed class BlockedEntryRequestHandler(DispatchProbe probe)
        : IZLinkEntrySpotActorRequestHandler<BlockedEntrySpot, ProbeActor, string, ProbeReply>
    {
        public async ValueTask<ProbeReply> HandleAsync(
            BlockedEntrySpot entrySpot,
            ProbeActor actor,
            IZLinkMessageContext context,
            string request,
            CancellationToken cancellationToken
        )
        {
            probe.ActorAFirstStarted.SetResult();
            await probe.ReleaseActorAFirst.Task;
            probe.ActorASecondStarted.SetResult();
            return new ProbeReply(request);
        }
    }

    [Fact]
    public async Task UserSpot_canceled_wait_keeps_payload_until_handler_returns()
    {
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            userSpotType: typeof(ReplyOrderSpot)
        );
        var timeout = TimeSpan.FromSeconds(5);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            var created = await runtime.GetOrCreateAsync<ReplyOrderSpot>("reply-order");
            var activation = GetSpotActivation(runtime, created.Spot.SpotId);
            state.JoinSpot(activation);
            var spot = Assert.IsType<ReplyOrderSpot>(activation.Spot);
            spot.Release = release.Task;
            // Use a shared native buffer so the original can observe the dispatch copy.
            using var frames = ZLinkActorHandoffIngress.CaptureMovingFrames(
                ZLinkApplicationJobOrigin.Remote,
                runtime,
                "entry",
                CreateActorRequestParts(actorRef, "ordered", ReplyOrderSpot.BlockedRequest, 0, 0)
            );
            var frame = frames[0];
            var initial = frame.Body.RefCount;
            var calls = 0;
            using var caller = new CancellationTokenSource();
            var pending = activation
                .SubmitActorForReplyAsync(
                    actor,
                    state,
                    frame.Header,
                    frame.Body,
                    null,
                    caller.Token,
                    frame.SourceSessionRid,
                    _ => calls++
                )
                .AsTask();
            await spot.Started.Task.WaitAsync(timeout);
            caller.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                pending.WaitAsync(timeout)
            );
            Assert.Equal(initial + 1, frame.Body.RefCount);
            release.SetResult();
            await activation
                .SubmitActorForReplyAsync(
                    actor,
                    state,
                    frame.Header,
                    frame.Body,
                    null,
                    default,
                    frame.SourceSessionRid
                )
                .AsTask()
                .WaitAsync(timeout);
            Assert.Equal<string>(["returned", "returned"], spot.Events);
            Assert.Equal(initial, frame.Body.RefCount);
            Assert.Equal(0, calls);
        }
        finally
        {
            release.TrySetResult();
            await runtime.StopAsync(default);
        }
    }

    [Fact]
    public async Task UserSpot_session_actor_reply_registration_lifetime()
    {
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            userSpotType: typeof(OwnedContextSpot)
        );
        try
        {
            RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actorRef.ActorId);
            var created = await runtime.GetOrCreateAsync<OwnedContextSpot>("owned-context-spot");
            state.JoinSpot(GetSpotActivation(runtime, created.Spot.SpotId));
            using var frames = ZLinkActorHandoffIngress.CaptureMovingFrames(
                ZLinkApplicationJobOrigin.Remote,
                runtime,
                "entry",
                CreateActorRequestParts(actorRef, "missing", "context", 0, 0)
            );
            var frame = frames[0];
            var calls = 0;
            using var canceled = new CancellationTokenSource();
            canceled.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                await runtime.SubmitActorForReplyAsync(
                    actorRef.ActorId,
                    frame.Header,
                    frame.Body,
                    canceled.Token,
                    _ => calls++
                )
            );
            Assert.Equal(0, calls);
            var failure = new InvalidOperationException("registration");
            var observed = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await runtime.SubmitActorForReplyAsync(
                    actorRef.ActorId,
                    frame.Header,
                    frame.Body,
                    default,
                    _ =>
                    {
                        calls++;
                        throw failure;
                    }
                )
            );
            Assert.Same(failure, observed);
            Assert.Equal(1, calls);
            var reply = await runtime.SubmitActorForReplyAsync(
                actorRef.ActorId,
                frame.Header,
                frame.Body
            );
            Assert.Equal(ZlinkStreamMessageKind.Error, reply.Kind);
        }
        finally
        {
            await runtime.StopAsync(default);
        }
    }

    private sealed class ReplyOrderSpot(IZLinkSpotContext context) : IZLinkSpot
    {
        public static readonly string BlockedRequest = new('x', 1024);
        public IZLinkSpotContext Context { get; } = context;
        public TaskCompletionSource Started { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public Task Release { get; set; } = Task.CompletedTask;
        public ZLinkSerialTurn? HandlerTurn { get; set; }
        public ConcurrentQueue<string> Events { get; } = new();

        public void Configure()
        {
            Context.Handlers.AddActorPacket<OrderedRequestHandler, ProbeActor>("ordered");
            Context.Handlers.AddActorPacket<OrderedSendHandler, ProbeActor>("ordered");
        }
    }

    private sealed class OrderedRequestHandler
        : IZLinkSpotActorRequestHandler<ReplyOrderSpot, ProbeActor, string, ProbeReply>
    {
        public async ValueTask<ProbeReply> HandleAsync(
            ReplyOrderSpot spot,
            ProbeActor actor,
            IZLinkMessageContext context,
            string request,
            CancellationToken cancellationToken
        )
        {
            if (request == ReplyOrderSpot.BlockedRequest)
            {
                spot.Started.TrySetResult();
                await spot.Release;
                spot.Events.Enqueue("returned");
            }
            else if (request is "first" or "error")
            {
                spot.HandlerTurn = ZLinkSerialTurn.Current;
                spot.Started.SetResult();
                await spot.Release.WaitAsync(cancellationToken);
                if (request == "error")
                    throw new InvalidOperationException(request);
            }
            else
            {
                spot.Events.Enqueue(request);
                if (request == "request")
                {
                    spot.Events.Enqueue("push");
                    await actor.Context.BoundSession.Send(new ProbeRouteMessage(request)).Async();
                }
            }
            return new ProbeReply(request);
        }
    }

    private sealed class OrderedSendHandler
        : IZLinkSpotActorSendHandler<ReplyOrderSpot, ProbeActor, string>
    {
        public async ValueTask HandleAsync(
            ReplyOrderSpot spot,
            ProbeActor actor,
            IZLinkMessageContext context,
            string message,
            CancellationToken cancellationToken
        )
        {
            spot.Events.Enqueue(message);
            spot.Events.Enqueue("push");
            await actor.Context.BoundSession.Send(new ProbeRouteMessage(message)).Async();
        }
    }
}
