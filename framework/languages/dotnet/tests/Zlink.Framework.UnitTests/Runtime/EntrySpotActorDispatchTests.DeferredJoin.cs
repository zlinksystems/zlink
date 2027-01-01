using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Handlers;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Fact]
    public async Task Terminal_BoundSessionDrainFailure_IsNotRetriedByDispose()
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actor.ActorId);
            var terminal = new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ProtocolError,
                "Deferred operation failed."
            );
            var attempts = 0;
            var releases = 0;
            actor.OnRequest = () =>
                Assert.True(
                    ZLinkBoundSessionDispatchScope.TryDefer(
                        actor.ActorId,
                        _ =>
                            ++attempts == 1
                                ? ValueTask.FromException(terminal)
                                : ValueTask.CompletedTask,
                        () => releases++
                    )
                );
            var frames = ZLinkActorHandoffIngress.CaptureMovingFrames(
                ZLinkApplicationJobOrigin.Remote,
                runtime,
                "entry",
                CreateActorRequestParts(
                    actorRef,
                    "request",
                    "request",
                    43,
                    1,
                    sourceSessionRid: null
                )
            );
            var pipeline = new ZLinkActorInboundPipeline(
                runtime,
                new ZLinkEntrySpotActorInboundEndpoint(runtime),
                "entry"
            );

            var actual = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                state
                    .ExecuteDispatchAsync(
                        ct => new ValueTask(pipeline.DispatchOwnedFrameAsync(frames, null, ct)),
                        CancellationToken.None
                    )
                    .AsTask()
            );

            Assert.Same(terminal, actual);
            Assert.Equal(1, attempts);
            Assert.Equal(1, releases);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData("leave")]
    [InlineData("join")]
    [InlineData("drain")]
    [InlineData("retry")]
    public async Task DeferredJoin_MembershipTransition(string first)
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            entrySpotType: typeof(LocalJoinProbeEntrySpot),
            userSpotType: typeof(EntryReturnSourceSpot)
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var created = await runtime.CreateAsync<EntryReturnSourceSpot>();
            var source = Assert.Single(
                runtime.GetSpotNodeRuntime("entry").Catalog.Spots,
                value => value.SpotId == created.Spot.SpotId
            );
            await source.JoinActorAsync(actor, ZLinkMessage.Empty, CancellationToken.None);
            void Join() => actor.Context.JoinSpot("target", ZLinkMessage.Empty).Defer();

            var attempts = 0;
            await using (var session = ZLinkBoundSessionDispatchScope.Enter(actor.ActorId))
            {
                using var handler = ZLinkDeferredActorJoinHandlerScope.Open();
                if (first == "join")
                {
                    Join();
                    var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                        source.LeaveActorFromContextAsync(actor).AsTask()
                    );
                    Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
                }
                else
                {
                    if (first == "retry")
                    {
                        var pending = new InvalidOperationException();
                        node.BeforeActorLookup = () =>
                        {
                            if (++attempts == 1)
                                throw pending;
                        };
                        Assert.Same(
                            pending,
                            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                                source.LeaveActorFromContextAsync(actor).AsTask()
                            )
                        );
                        Assert.Equal(1, attempts);
                        Assert.Equal(1, source.JoinedActorCount);
                    }
                    await source.LeaveActorFromContextAsync(actor);
                    Assert.Equal(0, source.JoinedActorCount);
                    if (first == "drain")
                    {
                        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                            session.DrainAsync(new CancellationToken(true)).AsTask()
                        );
                    }
                    // The commit releases the transition before session drain.
                    Join();
                }
            }

            if (first == "retry")
                Assert.Equal(2, attempts);
            Assert.Equal(first == "join" ? 1 : 0, source.JoinedActorCount);
            using var next = ZLinkDeferredActorJoinHandlerScope.Open();
            Join();
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task DeferredJoin_ActorReplyTurn(bool replay, bool expires)
    {
        var node = new CapturingSpotNode();
        var time = new ControllableTimeProvider();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node, joinTimeProvider: time);
        try
        {
            runtime.Services.GetRequiredService<FlowJoinProbe>().TargetSpotId = "missing-spot";
            var actor = RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actor.ActorId);
            var completions = 0;
            actor.JoinCompletionCallback = () =>
            {
                Interlocked.Increment(ref completions);
                return ValueTask.CompletedTask;
            };
            var replies = 0;
            node.BeforeNoBindReply = _ =>
            {
                Assert.False(actor.JoinCompletion.Task.IsCompleted);
                if (expires)
                    time.Advance(TimeSpan.FromSeconds(6));
                if (Interlocked.Increment(ref replies) == 1)
                    throw replay
                        ? new Systems.Zlink.ZlinkSubmitException(
                            Systems.Zlink.ZlinkSubmitException.ErrorCode.NotConnected
                        )
                        : new InvalidOperationException("reply");
            };
            var frames = ZLinkActorHandoffIngress.CaptureMovingFrames(
                ZLinkApplicationJobOrigin.Remote,
                runtime,
                "entry",
                CreateActorRequestParts(
                    actorRef,
                    "flow-join",
                    "join",
                    43,
                    1,
                    sourceSessionRid: null
                )
            );
            var pipeline = new ZLinkActorInboundPipeline(
                runtime,
                new ZLinkEntrySpotActorInboundEndpoint(runtime),
                "entry"
            );
            if (replay)
                await state.ExecuteDispatchAsync(
                    ct => new ValueTask(pipeline.DispatchOwnedFrameAsync(frames, null, ct)),
                    CancellationToken.None
                );
            else
                await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                    await pipeline.DispatchAsync(frames, CancellationToken.None)
                );
            Assert.Equal(replay ? 2 : 1, Volatile.Read(ref replies));
            var result = await actor.JoinCompletion.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var failed = Assert.IsType<ZLinkActorJoinCompletion.Failed>(result);
            if (expires)
                Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, failed.Kind);
            await state
                .ExecuteDispatchAsync(static _ => ValueTask.CompletedTask, CancellationToken.None)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(1, Volatile.Read(ref completions));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DeferredJoin_ReplayAcknowledgementFailureFinalizesAcceptedJoin(bool stopping)
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(node);
        Task? stop = null;
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actor.ActorId);
            var join = new ZLinkDeferredActorJoin(
                runtime,
                state,
                actor,
                actor.Context.MeshName,
                actorRef.Generation,
                "missing-spot",
                ZLinkMessage.Empty,
                TimeSpan.FromSeconds(5)
            );
            var activations = 0;
            var completionCalls = 0;
            actor.JoinCompletionCallback = () =>
            {
                Interlocked.Increment(ref completionCalls);
                return ValueTask.CompletedTask;
            };
            using var captured = ZLinkActorHandoffIngress.CaptureMovingFrames(
                ZLinkApplicationJobOrigin.Remote,
                runtime,
                "entry",
                CreateActorRequestParts(
                    actorRef,
                    "request",
                    "payload",
                    44,
                    1,
                    sourceSessionRid: null
                )
            );
            var replay = ZLinkActorHandoffFrames.Restore(
                actorRef,
                [ZLinkActorHandoffFrames.Capture(captured[0], 0)]
            );
            var pipeline = new ZLinkActorInboundPipeline(
                runtime,
                new ZLinkEntrySpotActorInboundEndpoint(runtime),
                "entry"
            );
            var acknowledgements = 0;
            Task? currentEnd = null;

            var failure = new InvalidOperationException("acknowledgement failed");
            var shutdown = runtime.ShutdownToken;
            Task ReplayAsync() =>
                pipeline
                    .DispatchReplayAsync(
                        replay,
                        _ =>
                        {
                            Interlocked.Increment(ref acknowledgements);
                            currentEnd = ZLinkBoundSessionDispatchScope.CurrentEnd(actor.ActorId);
                            join.ReserveBarrier();
                            Assert.True(state.Handoff.CapturesSourceIngress);
                            Assert.True(
                                ZLinkBoundSessionDispatchScope.TryDeferJoin(
                                    actor.ActorId,
                                    () =>
                                    {
                                        Interlocked.Increment(ref activations);
                                        join.Activate();
                                    }
                                )
                            );
                            if (stopping)
                            {
                                stop = Task.Run(async () =>
                                    await runtime.ForceStopAsync(CancellationToken.None)
                                );
                                Assert.True(shutdown.WaitHandle.WaitOne(TimeSpan.FromSeconds(5)));
                                Assert.True(runtime.ShutdownToken.IsCancellationRequested);
                            }
                            throw failure;
                        },
                        shutdown
                    )
                    .AsTask();

            Exception? error;
            try
            {
                error = await Record.ExceptionAsync(ReplayAsync);
            }
            finally
            {
                if (Volatile.Read(ref activations) == 0 && join._barrier is not null)
                    join.Discard();
            }
            Assert.Equal(1, Volatile.Read(ref acknowledgements));
            Assert.Same(failure, error);
            Assert.NotNull(currentEnd);
            Assert.True(currentEnd.IsCompletedSuccessfully);
            Assert.Equal(1, Volatile.Read(ref activations));
            if (stop is not null)
            {
                await stop.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Null(join._barrier);
                return;
            }
            Assert.IsType<ZLinkActorJoinCompletion.Failed>(
                await actor.JoinCompletion.Task.WaitAsync(TimeSpan.FromSeconds(5))
            );
            await state
                .ExecuteDispatchAsync(static _ => ValueTask.CompletedTask, CancellationToken.None)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(state.Handoff.CapturesSourceIngress);
            Assert.Equal(1, Volatile.Read(ref completionCalls));
        }
        finally
        {
            await (stop ?? runtime.StopAsync(CancellationToken.None).AsTask());
        }
    }

    [Fact]
    public async Task DeferredJoin_CancelledDrainFinalizesAcceptedJoin()
    {
        const string actorId = "deferred-join-finalization";
        using var shutdown = new CancellationTokenSource();
        var session = ZLinkBoundSessionDispatchScope.Enter(actorId);
        var completions = 0;
        var attempts = 0;
        Assert.True(
            ZLinkBoundSessionDispatchScope.TryDeferJoin(
                actorId,
                () => Interlocked.Increment(ref completions)
            )
        );
        Assert.True(
            ZLinkBoundSessionDispatchScope.TryDefer(
                actorId,
                _ =>
                {
                    if (Interlocked.Increment(ref attempts) == 1)
                    {
                        shutdown.Cancel();
                        throw new InvalidOperationException("deferred operation");
                    }
                    return ValueTask.CompletedTask;
                }
            )
        );
        var disposed = ZLinkBoundSessionDispatchScope.CurrentEnd(actorId);
        Assert.NotNull(disposed);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ZLinkReconciliationRunner
                .RunAsync(session.DrainAsync, static _ => { }, shutdown.Token)
                .AsTask()
        );
        Assert.Equal(1, Volatile.Read(ref completions));

        await session.DisposeAsync(shutdown.Token);
        Assert.Equal(1, Volatile.Read(ref attempts));
        Assert.Equal(1, Volatile.Read(ref completions));
        Assert.True(disposed.IsCompleted);
    }

    [Theory]
    [InlineData("deadline")]
    [InlineData("lookup")]
    [InlineData("submit")]
    [InlineData("cancel")]
    [InlineData("operation")]
    public async Task DeferredJoin_SessionTerminal(string boundary)
    {
        var time = new ControllableTimeProvider();
        var submitted = false;
        var node = new CanonicalJoinSpotNode
        {
            CanonicalActorJoinHandler = (_, _) =>
            {
                submitted = true;
                throw new InvalidOperationException();
            },
        };
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            includeSpotRoute: true,
            actorRelocationEnabled: true,
            joinTimeProvider: time
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var calls = 0;
            actor.JoinCompletionCallback = () =>
            {
                Interlocked.Increment(ref calls);
                return ValueTask.CompletedTask;
            };
            var session = ZLinkBoundSessionDispatchScope.Enter(actor.ActorId);
            var target = boundary == "submit" ? "spot-ready" : "missing-spot";
            async Task DispatchAsync()
            {
                await using (session)
                {
                    if (boundary == "operation")
                        Assert.True(
                            ZLinkBoundSessionDispatchScope.TryDefer(
                                actor.ActorId,
                                static _ => throw new OperationCanceledException()
                            )
                        );
                    using (var handler = ZLinkDeferredActorJoinHandlerScope.Open())
                    {
                        actor.Context.JoinSpot(target, ZLinkMessage.Empty).Defer();
                        handler.Complete();
                    }
                    Assert.False(actor.JoinCompletion.Task.IsCompleted);
                    if (boundary == "deadline")
                        time.Advance(TimeSpan.FromSeconds(6));
                    if (boundary == "cancel")
                        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                            session.DrainAsync(new CancellationToken(true)).AsTask()
                        );
                    else if (boundary != "operation")
                        await session.DrainAsync(CancellationToken.None);
                }
            }
            if (boundary == "operation")
                await Assert.ThrowsAsync<OperationCanceledException>(DispatchAsync);
            else
                await DispatchAsync();
            var result = await actor.JoinCompletion.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var failed = Assert.IsType<ZLinkActorJoinCompletion.Failed>(result);
            Assert.Equal(boundary == "submit", submitted);
            if (boundary == "deadline")
                Assert.Equal(ZLinkFrameworkErrorKind.DeadlineExceeded, failed.Kind);
            await runtime
                .GetOrCreateActorState(actor.ActorId)
                .ExecuteDispatchAsync(static _ => ValueTask.CompletedTask, CancellationToken.None)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(1, Volatile.Read(ref calls));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task DeferredJoin_IndependentActorTurns()
    {
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            var first = RegisterProbeActor(runtime, actorRef);
            var second = RegisterProbeActor(
                runtime,
                actorRef with
                {
                    ActorId = "sibling",
                    Generation = actorRef.Generation + 1,
                }
            );
            first.JoinCompletionCallback = () => new ValueTask(release.Task);
            using (var handler = ZLinkDeferredActorJoinHandlerScope.Open())
            {
                first.Context.JoinSpot("first", ZLinkMessage.Empty).Defer();
                second.Context.JoinSpot("second", ZLinkMessage.Empty).Defer();
                handler.Complete();
            }
            await Task.WhenAll(first.JoinCompletion.Task, second.JoinCompletion.Task)
                .WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            release.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task DeferredJoin_BoundSessionCapacity()
    {
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            await using var session = ZLinkBoundSessionDispatchScope.Enter(actor.ActorId);
            for (var i = 0; i < 4096; i++)
                Assert.True(
                    ZLinkBoundSessionDispatchScope.TryDefer(
                        actor.ActorId,
                        static _ => ValueTask.CompletedTask
                    )
                );
            using (var handler = ZLinkDeferredActorJoinHandlerScope.Open())
            {
                actor.Context.JoinSpot("target", ZLinkMessage.Empty).Defer();
                handler.Complete();
            }
            await session.DrainAsync(CancellationToken.None);
            await actor.JoinCompletion.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false, "ok")]
    [InlineData(true, "ok")]
    [InlineData(true, "reject")]
    [InlineData(true, "throw")]
    public async Task DeferredJoin_SpotReplyBoundary(bool encode, string transport)
    {
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(new CapturingSpotNode());
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var state = runtime.GetOrCreateActorState(actor.ActorId);
            var completionCalls = 0;
            actor.JoinCompletionCallback = () =>
            {
                Interlocked.Increment(ref completionCalls);
                return ValueTask.CompletedTask;
            };
            await using var session = ZLinkBoundSessionDispatchScope.Enter(actor.ActorId);
            using var services = new ServiceCollection()
                .AddSingleton<IZLinkActor>(actor)
                .BuildServiceProvider();
            await using var instances = new ZLinkScopedHandlerInstanceOwner(services);
            var spot = new JoinSpotProbe();
            var packets = new ZLinkSpotPacketRegistry();
            packets.Add(typeof(JoinRequestHandler));
            packets.Bind(spot);
            var codecs = new ZLinkCodecRegistryBuilder();
            var invoker = new ZLinkSpotHandlerInvoker(instances, spot, codecs, null);
            var dispatcher = new ZLinkSpotRouteDispatcher(
                "route",
                "target-spot",
                packets,
                () => invoker,
                codecs,
                new ZLinkDispatchErrorReporter(new ZLinkDispatchOptionsModel())
            );
            var parts = ZLinkEnvelopeCodec.EncodeParts(
                new ZLinkEnvelopeHeader(
                    ZLinkMessageKind.Request,
                    "route",
                    nameof(JoinRequest),
                    ZLinkEnvelopeCodec.DefaultContentType,
                    "correlation",
                    null,
                    null,
                    null,
                    null
                ),
                new JoinRequest(encode),
                typeof(JoinRequest),
                null
            );
            ZLinkEnvelopeHeader? header = null;
            var received = new ZLinkBackendRouteReceived(
                parts,
                sourceNodeRid: RoutingId.From("route-source"),
                spotId: "target-spot",
                requestSeq: 1UL,
                reply: reply =>
                {
                    header = ZLinkEnvelopeCodec.DecodeHeader(reply);
                    return transport switch
                    {
                        "reject" => SubmitResult.NotConnected,
                        "throw" => throw new InvalidOperationException(),
                        _ => SubmitResult.Ok,
                    };
                }
            );
            Task DispatchAsync() =>
                dispatcher.DispatchAsync(received, CancellationToken.None).AsTask();
            if (transport == "throw")
                await Assert.ThrowsAsync<InvalidOperationException>(DispatchAsync);
            else if (transport == "reject")
                await Assert.ThrowsAsync<ZlinkSubmitException>(DispatchAsync);
            else
                await DispatchAsync();
            Assert.Equal(encode ? ZLinkMessageKind.Response : ZLinkMessageKind.Error, header?.Kind);
            Assert.Equal(encode, state.Handoff.CapturesSourceIngress);
            await session.DrainAsync(CancellationToken.None);
            if (encode)
                await actor.JoinCompletion.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await state
                .ExecuteDispatchAsync(static _ => ValueTask.CompletedTask, CancellationToken.None)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(encode, actor.JoinCompletion.Task.IsCompleted);
            Assert.Equal(encode ? 1 : 0, Volatile.Read(ref completionCalls));
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class JoinSpotProbe : IZLinkSpot
    {
        public IZLinkSpotContext Context => throw new NotSupportedException();
    }

    private sealed record JoinRequest(bool Encode);

    private sealed record JoinResponse(bool Encode)
    {
        public int Value => Encode ? 1 : throw new InvalidOperationException();
    }

    private sealed class JoinRequestHandler(IZLinkActor actor)
        : IZLinkSpotRequestHandler<JoinSpotProbe, JoinRequest, JoinResponse>
    {
        public ValueTask<JoinResponse> HandleAsync(
            JoinSpotProbe spot,
            IZLinkMessageContext context,
            JoinRequest request,
            CancellationToken cancellationToken
        )
        {
            actor.Context.JoinSpot("target", ZLinkMessage.Empty).Defer();
            return ValueTask.FromResult(new JoinResponse(request.Encode));
        }
    }
}
