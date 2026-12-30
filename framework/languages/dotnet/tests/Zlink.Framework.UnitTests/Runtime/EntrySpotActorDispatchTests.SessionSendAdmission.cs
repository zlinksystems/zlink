using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public async Task SessionSendPlacement_PhysicalCloseFollowsAcceptedSend(
        ZLinkUserSpotExecutionMode mode
    )
    {
        var traceDirectory = Environment.GetEnvironmentVariable("ZLINK_TEST_FLOW_DIRECTORY");
        using var flow = traceDirectory is null
            ? null
            : new TestHostMessageFlowListener(
                Path.Combine(traceDirectory, $"physical-send-{mode}.flow")
            );
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await using var native = Systems.Zlink.Zlink.CreateContext();
        var socket = native.CreateStreamSocket();
        await using var backend = new ZLinkBackendStreamSocketWrapper(
            socket,
            null!,
            new ZLinkMeshCompletionTable(),
            ownsNode: false
        );
        var connection = await StreamSessionForcedCleanupTests.ConnectPhysicalPeerAsync(
            socket,
            backend,
            timeout.Token
        );
        using var monitor = connection.Monitor;
        using var peer = connection.Peer;
        var sessionRid = connection.RoutingId;
        var probe = new DispatchProbe();
        using var observer = new CapturingMessageFlowObserver();
        var capture = new PhysicalCloseSessionContext();
        ZLinkStreamSessionRuntime? session = null;
        ZLinkFrameworkRuntime sessionOwner = null!;
        await using var sessionServices = new ServiceCollection()
            .AddSingleton(_ => sessionOwner)
            .AddSingleton(capture)
            .BuildServiceProvider();
        var (runtime, bound, state) = await CreateSessionSendFixtureAsync(
            probe,
            observer,
            mode,
            async owner =>
            {
                sessionOwner = owner;
                session = await ZLinkStreamSessionRuntime.CreateAsync(
                    sessionServices,
                    backend,
                    sessionRid,
                    typeof(PhysicalCloseSession),
                    static _ => { },
                    "tcp",
                    TimeProvider.System
                );
                return capture.Context;
            }
        );
        Task? first = null;
        Task? second = null;
        try
        {
            first = RelaySessionSend(bound, "first");
            await probe.ActorAFirstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            second = RelaySessionSend(bound, "second");
            await second.WaitAsync(TimeSpan.FromSeconds(1));
            Assert.True(first.IsCompletedSuccessfully);
            Assert.False(probe.ActorASecondStarted.Task.IsCompleted);

            var queue = state._dispatchMailbox._queue;
            var applicationPending = queue.ApplicationPendingCount;
            var lifecyclePending = queue.LifecyclePendingCount;
            var spotExecutor = state.LiveActivation!._serial;
            var spotPending = spotExecutor.PendingApplicationCount;

            peer.Dispose();
            var disconnected = await StreamSessionForcedCleanupTests.ReceiveStreamMonitorEventAsync(
                monitor,
                MonitorEventType.Disconnected
            );
            Assert.Equal(sessionRid, disconnected.RoutingId);
            session!.EnqueueDisconnected(
                new ZLinkStreamError(
                    ZLinkStreamSessionError.TransportError,
                    disconnected.Event.ToString()
                )
            );
            while (
                queue.ApplicationPendingCount == applicationPending
                && queue.LifecyclePendingCount == lifecyclePending
                && spotExecutor.PendingApplicationCount == spotPending
                && !probe.Events.Contains("disconnect")
            )
                await Task.Delay(5, timeout.Token);

            probe.ReleaseActorAFirst.SetResult();
            await session.DisposeAsync();
            await state.ExecuteDispatchAsync(_ => ValueTask.CompletedTask, CancellationToken.None);
            Assert.Equal(
                ["actor-a:first:start", "actor-a:first:end", "actor-a:second:start", "disconnect"],
                probe.Events
            );
        }
        finally
        {
            probe.ReleaseActorAFirst.TrySetResult();
            try
            {
                await Task.WhenAll(first ?? Task.CompletedTask, second ?? Task.CompletedTask);
            }
            finally
            {
                try
                {
                    if (session is not null)
                        await session.DisposeAsync();
                }
                finally
                {
                    await runtime.StopAsync(CancellationToken.None);
                }
            }
        }
    }

    [Fact]
    public async Task SessionSendAdmission_SecondSendCompletesWhileFirstHandlerHoldsTurn()
    {
        var probe = new DispatchProbe();
        var (runtime, bound, state) = await CreateSessionSendFixtureAsync(probe);
        Task? first = null;
        Task? second = null;
        try
        {
            first = RelaySessionSend(bound, "first");
            await probe.ActorAFirstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            second = RelaySessionSend(bound, "second");
            await second.WaitAsync(TimeSpan.FromSeconds(1));
            Assert.True(first.IsCompletedSuccessfully);
            Assert.False(probe.ActorASecondStarted.Task.IsCompleted);

            probe.ReleaseActorAFirst.SetResult();
            await state.ExecuteDispatchAsync(_ => ValueTask.CompletedTask, CancellationToken.None);
            Assert.Equal(
                ["actor-a:first:start", "actor-a:first:end", "actor-a:second:start"],
                probe.Events
            );
        }
        finally
        {
            probe.ReleaseActorAFirst.TrySetResult();
            try
            {
                await Task.WhenAll(first ?? Task.CompletedTask, second ?? Task.CompletedTask);
            }
            finally
            {
                await runtime.StopAsync(CancellationToken.None);
            }
        }
    }

    [Fact]
    public async Task SessionSendAdmission_TransfersPayloadToPendingDispatch()
    {
        var probe = new DispatchProbe();
        var (runtime, bound, state) = await CreateSessionSendFixtureAsync(probe);
        try
        {
            await RelaySessionSend(bound, "first").WaitAsync(TimeSpan.FromSeconds(1));
            await probe.ActorAFirstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

            using var payload = Message.From("second");
            await bound.Context.ActorCoordinator.RelayToActorAsync(
                bound,
                CreateHeader("second"),
                payload,
                static (_, _, _) => ValueTask.CompletedTask,
                CancellationToken.None
            );

            Assert.True(payload.IsEmpty);
            Assert.False(probe.ActorASecondStarted.Task.IsCompleted);
            probe.ReleaseActorAFirst.SetResult();
            await state.ExecuteDispatchAsync(_ => ValueTask.CompletedTask, CancellationToken.None);
            Assert.Equal(
                ["actor-a:first:start", "actor-a:first:end", "actor-a:second:start"],
                probe.Events
            );
        }
        finally
        {
            probe.ReleaseActorAFirst.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    public async Task SessionSendPlacement_AcceptedSendsRunBeforeDisconnect(
        ZLinkUserSpotExecutionMode mode
    )
    {
        var probe = new DispatchProbe();
        var (runtime, bound, state) = await CreateSessionSendFixtureAsync(
            probe,
            userSpotMode: mode
        );
        Task? disconnect = null;
        try
        {
            var placement = state.LiveActivation;
            Assert.NotNull(placement);

            await RelaySessionSend(bound, "first").WaitAsync(TimeSpan.FromSeconds(1));
            await probe.ActorAFirstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await RelaySessionSend(bound, "second").WaitAsync(TimeSpan.FromSeconds(1));

            disconnect = bound.NotifyDisconnectedAsync().AsTask();
            Assert.False(probe.ActorASecondStarted.Task.IsCompleted);
            probe.ReleaseActorAFirst.SetResult();

            await disconnect.WaitAsync(TimeSpan.FromSeconds(5));
            await state.ExecuteDispatchAsync(_ => ValueTask.CompletedTask, CancellationToken.None);
            Assert.Equal(
                ["actor-a:first:start", "actor-a:first:end", "actor-a:second:start", "disconnect"],
                probe.Events
            );
            Assert.False(
                runtime.TryGetSessionActorBinding(bound.ActorId, bound.BindingToken, out _)
            );
            Assert.Same(placement, state.LiveActivation);
        }
        finally
        {
            probe.ReleaseActorAFirst.TrySetResult();
            if (disconnect is not null)
                await Task.WhenAny(disconnect);
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SessionDisconnectFollowsBindingIdentity(bool failCallback)
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var probe = new DispatchProbe
        {
            OnDisconnect = async () =>
            {
                entered.TrySetResult();
                await release.Task;
                if (failCallback)
                    throw new InvalidOperationException("disconnect callback");
            },
        };
        var (runtime, first, state) = await CreateSessionSendFixtureAsync(
            probe,
            userSpotMode: ZLinkUserSpotExecutionMode.PerActor
        );
        try
        {
            Assert.True(
                runtime.TryGetSessionActorBinding(first.ActorId, first.BindingToken, out var entry)
            );
            void Install(ZLinkSessionActor actor, ulong generation) =>
                runtime.BindActorSession(
                    actor.ActorId,
                    entry.SessionOwnerNodeRid,
                    actor.SessionRid,
                    actor.BindingToken,
                    generation,
                    entry.ObjectGeneration,
                    entry.AuthorityOwnerGeneration,
                    entry.MeshName,
                    entry.TargetNodeGeneration,
                    entry.OwnerLeaseGeneration,
                    entry.SessionOwnerNodeGeneration,
                    0,
                    entry.SessionOwnerId,
                    entry.SessionOwnerLeaseGeneration
                );
            Install(first, entry.BindingGeneration);
            var pending = first.NotifyDisconnectedAsync().AsTask();
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var context = new ZLinkSessionContext(
                runtime,
                new ZLinkManagedStream(
                    new RelayStreamSocket(),
                    RoutingId.From("second-session"),
                    runtime.Registration.Codecs
                ),
                new RelaySessionHandlerRegistry(),
                static () => ValueTask.CompletedTask,
                static _ => ValueTask.CompletedTask
            );
            var second = new ZLinkSessionActor(
                context,
                first.ActorId,
                context.RoutingId!.Value,
                "second-binding"
            );
            Install(second, 2);
            runtime.BindSessionActor(
                first.ActorId,
                context,
                second.BindingToken,
                second,
                2,
                entry.Route,
                entry.SessionOwnerNodeGeneration,
                entry.SessionOwnerNodeRid,
                entry.SessionOwnerId,
                entry.SessionOwnerLeaseGeneration
            );
            release.TrySetResult();
            async Task Observe(Task notification)
            {
                if (failCallback)
                    await Assert.ThrowsAnyAsync<Exception>(() => notification);
                else
                    await notification;
            }
            await Observe(pending);
            Assert.True(state.TryGetBoundSession(out var current));
            Assert.Equal(second.BindingToken, current.BindingToken);
            await Observe(second.NotifyDisconnectedAsync().AsTask());
            Assert.False(state.TryGetBoundSession(out _));
            Assert.False(
                runtime.TryGetSessionActorBinding(second.ActorId, second.BindingToken, out _)
            );
            Assert.Equal(["disconnect", "disconnect"], probe.Events);
        }
        finally
        {
            release.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task SessionSendAdmission_ClosedMailboxRejectsSendWithLiveBinding()
    {
        var probe = new DispatchProbe();
        var (runtime, bound, state) = await CreateSessionSendFixtureAsync(probe);
        try
        {
            var barrier = state._dispatchMailbox.CloseAdmissionAndReserveLifecycleBarrier();
            ZLinkFrameworkException error;
            using (await barrier.ClaimAsync())
            {
                Assert.True(
                    runtime.TryGetSessionActorBinding(bound.ActorId, bound.BindingToken, out _)
                );
                error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    RelaySessionSend(bound, "second")
                );
            }
            await barrier.Completion;
            state._dispatchMailbox.ReopenAdmission();
            Assert.Equal(ZLinkFrameworkErrorKind.Rejected, error.Kind);
            Assert.Empty(probe.Events);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(null)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task SessionSendAdmission_HandlerExceptionRecordsDispatchErrorAfterAcceptance(
        ZLinkUserSpotExecutionMode? userSpotMode
    )
    {
        var probe = new DispatchProbe
        {
            SecondSendFailure = new InvalidOperationException("session-send-handler-failed"),
        };
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, bound, state) = await CreateSessionSendFixtureAsync(
            probe,
            observer,
            userSpotMode
        );
        var failures = new AuditRuntimeFailureReporter();
        runtime.ErrorSink.UnhandledCallbackException += failures.ReportHandlerException;
        try
        {
            await RelaySessionSend(bound, "second");
            await state.ExecuteDispatchAsync(_ => ValueTask.CompletedTask, CancellationToken.None);

            var failure = Assert.Single(
                observer.Events,
                flow =>
                    flow.ActorId == bound.ActorId
                    && flow.PacketName == "second"
                    && flow.Outcome == "failed"
            );
            Assert.Equal("actor", failure.Surface);
            Assert.Equal("send", failure.MessageKind);
            Assert.Equal("drop", failure.Action);
            Assert.Equal("handler_exception", failure.Reason);
            Assert.Equal(probe.SecondSendFailure.Message, failure.ErrorMessage);
            Assert.Equal("actor-a:second:start", Assert.Single(probe.Events));
            Assert.Empty(failures.Failures);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task SessionSendAdmission_HeldSendReportsHandlerFailureAfterRouteReopens()
    {
        var probe = new DispatchProbe
        {
            SecondSendFailure = new InvalidOperationException("held-session-send-handler-failed"),
        };
        using var observer = new CapturingMessageFlowObserver();
        var (runtime, bound, _) = await CreateSessionSendFixtureAsync(probe, observer);
        var failures = new AuditRuntimeFailureReporter();
        runtime.ErrorSink.UnhandledCallbackException += failures.ReportHandlerException;
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        try
        {
            Assert.True(
                runtime.TryGetSessionActorBinding(
                    bound.ActorId,
                    bound.BindingToken,
                    out var binding
                )
            );
            var seal = new ZLinkSessionRouteSeal(
                bound.ActorId,
                bound.BindingToken,
                binding.BindingGeneration,
                binding.ObjectGeneration,
                binding.AuthorityOwnerGeneration,
                binding.MeshName,
                binding.TargetNodeGeneration,
                binding.OwnerLeaseGeneration,
                binding.SessionOwnerNodeGeneration,
                "held-send"
            );
            Assert.True(
                (await runtime.SealSessionActorRouteAsync(seal, timeout.Token)).Acknowledged
            );
            await RelaySessionSend(bound, "second").WaitAsync(timeout.Token);
            Assert.Empty(probe.Events);

            Assert.True(runtime.AbortSessionActorRouteSeal(seal));
            Assert.True(
                await runtime.WaitForSessionActorRouteAvailableAsync(
                    bound.ActorId,
                    bound.BindingToken,
                    timeout.Token
                )
            );

            var failure = Assert.Single(
                observer.Events,
                flow =>
                    flow.ActorId == bound.ActorId
                    && flow.PacketName == "second"
                    && flow.Outcome == "failed"
            );
            Assert.Equal("actor", failure.Surface);
            Assert.Equal("send", failure.MessageKind);
            Assert.Equal("drop", failure.Action);
            Assert.Equal("handler_exception", failure.Reason);
            Assert.Equal(probe.SecondSendFailure.Message, failure.ErrorMessage);
            Assert.Equal("actor-a:second:start", Assert.Single(probe.Events));
            Assert.Empty(failures.Failures);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task SessionActorRelay_WaitingCallerObservesEntryHandlerFailure()
    {
        var (runtime, bound, _) = await CreateSessionSendFixtureAsync(new DispatchProbe());
        try
        {
            // Without a request sequence this relay goes through the dispatch-completion path.
            bound.Context.EnterDispatch(
                CreateHeader("throw") with
                {
                    Kind = ZlinkStreamMessageKind.Request,
                    Codec = ZlinkStreamCodec.Json,
                }
            );
            try
            {
                var failure = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                    bound.RelayAsync(ZLinkMessage.From("second")).AsTask()
                );
                Assert.Equal("boom:second", failure.Message);
            }
            finally
            {
                bound.Context.ExitDispatch();
            }
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task SessionSendAdmission_JoinSealAfterAcceptanceRecordsDispatchError()
    {
        var probe = new DispatchProbe();
        var reported = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var observer = new CapturingMessageFlowObserver(flow =>
        {
            if (IsSecondSendFailure(flow))
                reported.TrySetResult();
        });
        var (runtime, bound, state) = await CreateSessionSendFixtureAsync(
            probe,
            observer,
            ZLinkUserSpotExecutionMode.PerActor
        );
        var failures = new AuditRuntimeFailureReporter();
        runtime.ErrorSink.UnhandledCallbackException += failures.ReportHandlerException;
        try
        {
            await RelaySessionSend(bound, "first").WaitAsync(TimeSpan.FromSeconds(5));
            await probe.ActorAFirstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await RelaySessionSend(bound, "second").WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(probe.ActorASecondStarted.Task.IsCompleted);

            state.SealFailedJoinCompletion(new InvalidOperationException("join-completion-failed"));
            probe.ReleaseActorAFirst.SetResult();
            await Task.WhenAny(reported.Task, Task.Delay(TimeSpan.FromSeconds(5)));

            var failure = Assert.Single(observer.Events.Where(IsSecondSendFailure));
            Assert.Equal("actor", failure.Surface);
            Assert.Equal("send", failure.MessageKind);
            Assert.Equal("drop", failure.Action);
            Assert.Equal("handler_exception", failure.Reason);
            Assert.Contains("sealed after Join completion failed", failure.ErrorMessage);
            Assert.False(probe.ActorASecondStarted.Task.IsCompleted);
            Assert.Empty(failures.Failures);
        }
        finally
        {
            probe.ReleaseActorAFirst.TrySetResult();
            await runtime.StopAsync(CancellationToken.None);
        }

        static bool IsSecondSendFailure(ObservedMessageFlow flow) =>
            flow.ActorId == "actor-a" && flow.PacketName == "second" && flow.Outcome == "failed";
    }

    [Fact]
    public async Task SessionSendAdmission_RemovedBindingRejectsSend()
    {
        var probe = new DispatchProbe();
        var (runtime, bound, state) = await CreateSessionSendFixtureAsync(probe);
        try
        {
            await bound.NotifyDisconnectedAsync();
            Assert.False(
                runtime.TryGetSessionActorBinding(bound.ActorId, bound.BindingToken, out _)
            );
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                RelaySessionSend(bound, "second")
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
            await state.ExecuteDispatchAsync(_ => ValueTask.CompletedTask, CancellationToken.None);
            Assert.Empty(probe.Events);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private async Task<(
        ZLinkFrameworkRuntime Runtime,
        ZLinkSessionActor Bound,
        ZLinkActorRuntimeState State
    )> CreateSessionSendFixtureAsync(
        DispatchProbe probe,
        CapturingMessageFlowObserver? observer = null,
        ZLinkUserSpotExecutionMode? userSpotMode = null,
        Func<ZLinkFrameworkRuntime, ValueTask<ZLinkSessionContext>>? createContext = null
    )
    {
        var node = new CapturingSpotNode();
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            node,
            messageFlowObserver: observer,
            entrySpotType: typeof(ProbeEntrySpot),
            dispatchProbe: probe,
            userSpotType: userSpotMode is null ? null : typeof(SessionSendSpot),
            userSpotExecutionMode: userSpotMode ?? ZLinkUserSpotExecutionMode.SpotWide
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            if (userSpotMode is not null)
            {
                var created = await runtime.CreateAsync<SessionSendSpot>();
                var joined = await GetSpotActivation(runtime, created.Spot.SpotId)
                    .JoinActorAsync(actor, ZLinkMessage.Empty, CancellationToken.None);
                Assert.True(joined.Accepted);
            }
            var context = createContext is not null
                ? await createContext(runtime)
                : new ZLinkSessionContext(
                    runtime,
                    new ZLinkManagedStream(
                        new RelayStreamSocket(),
                        RoutingId.From("session-send-admission"),
                        runtime.Registration.Codecs
                    ),
                    new RelaySessionHandlerRegistry(),
                    static () => ValueTask.CompletedTask,
                    static _ => ValueTask.CompletedTask
                );
            var bound = new ZLinkSessionActor(
                context,
                actorRef.ActorId,
                context.RoutingId!.Value,
                "send-binding"
            );
            _ = runtime.BindSessionActor(
                actorRef.ActorId,
                context,
                bound.BindingToken,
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
                sessionOwnerNodeRid: node.RoutingId,
                sessionOwnerId: "session-owner",
                sessionOwnerLeaseGeneration: 1
            );
            return (runtime, bound, runtime.GetOrCreateActorState(actorRef.ActorId));
        }
        catch
        {
            await runtime.StopAsync(CancellationToken.None);
            throw;
        }
    }

    private sealed class PhysicalCloseSessionContext
    {
        public ZLinkSessionContext Context { get; set; } = null!;
        public TaskCompletionSource Connected { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<ZLinkStreamError> Error { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class PhysicalCloseSession(
        IZLinkSessionContext context,
        PhysicalCloseSessionContext capture
    ) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public void Configure() => capture.Context = (ZLinkSessionContext)Context;

        public ValueTask OnConnectedAsync(CancellationToken cancellationToken)
        {
            capture.Connected.TrySetResult();
            return ValueTask.CompletedTask;
        }

        public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnErrorAsync(ZLinkStreamError error, CancellationToken cancellationToken)
        {
            capture.Error.TrySetResult(error);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class SessionSendSpot(IZLinkSpotContext context, DispatchProbe probe)
        : IZLinkSpot<ProbeActor>
    {
        public IZLinkSpotContext Context { get; } = context;

        public void Configure()
        {
            Context.Handlers.AddHandler<SessionSendSpotHandler>("first");
            Context.Handlers.AddHandler<SessionSendSpotHandler>("second");
        }

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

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
            probe.Events.Enqueue("disconnect");
            return probe.OnDisconnect?.Invoke() ?? ValueTask.CompletedTask;
        }
    }

    private sealed class SessionSendSpotHandler(DispatchProbe probe)
        : IZLinkSpotActorSendHandler<SessionSendSpot, ProbeActor, string>
    {
        public ValueTask HandleAsync(
            SessionSendSpot spot,
            ProbeActor actor,
            IZLinkMessageContext context,
            string message,
            CancellationToken cancellationToken
        ) => probe.HandleSendAsync(actor, message, cancellationToken);
    }

    private static Task RelaySessionSend(ZLinkSessionActor bound, string packet)
    {
        bound.Context.EnterDispatch(CreateHeader(packet) with { Codec = ZlinkStreamCodec.Json });
        try
        {
            return bound.RelayAsync(ZLinkMessage.From(packet)).AsTask();
        }
        finally
        {
            bound.Context.ExitDispatch();
        }
    }
}
