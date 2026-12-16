using System.Collections.Concurrent;
using System.Threading.Channels;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Systems.Zlink;
using Systems.Zlink.Framework.Runtime.Protocol;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    private static ZLinkActorSessionRegistry.SourceMembershipNotice SourceNotice() =>
        new(
            new(new("source-retirement"), new(1)),
            new(new(new("source-spot"), new(1))),
            1,
            RoutingId.From("target-node"),
            2,
            null!,
            null,
            null
        );

    private static ServiceWireCodec.ActorLeft29 SourceCommand(
        ZLinkActorSessionRegistry.SourceMembershipNotice notice,
        ulong currentGeneration = 2
    ) => new(0, notice.ActorRef, notice.PreviousMembership, new(currentGeneration));

    private static ZLinkFrameworkRuntime CreateSourceNoticeRuntime(
        IServiceProvider services,
        TimeProvider? timeProvider = null
    )
    {
        var registration = new ZLinkFrameworkRegistration
        {
            TimeProvider = timeProvider ?? TimeProvider.System,
        };
        return new ZLinkFrameworkRuntime(
            services,
            new CapturingBackendAdapterFactory(new CapturingSpotNode()),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
    }

    [Theory]
    [InlineData(2UL)]
    [InlineData(3UL)]
    public async Task ActorLeftDistinguishesAnUnmatchedCommandFromMissingSpotActivation(
        ulong currentGeneration
    )
    {
        var log = new SourceLeaveLogger();
        await using var services = new ServiceCollection()
            .AddLogging(builder => builder.AddProvider(log))
            .BuildServiceProvider();
        var sessions = CreateSourceNoticeRuntime(services)._actorSessionManager;
        var notice = SourceNotice();
        await sessions.RegisterSourceMembershipNoticeAsync(notice);
        await sessions.ConfirmSourceMembershipCommitAsync(notice);

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        _ = sessions.SubmitSourceMembershipLeaveAsync(
            notice.TargetNodeRid,
            notice.TargetNodeGeneration + 1,
            SourceCommand(notice)
        );
        Assert.StartsWith(
            "source_leave_unmatched ",
            (await log.Messages.Reader.ReadAsync(timeout.Token)).Message
        );

        var command = SourceCommand(notice);
        foreach (
            var mismatch in new ServiceWireCodec.ActorLeft29[]
            {
                command with
                {
                    Actor = new(new("other-actor"), new(1)),
                },
                command with
                {
                    Actor = new(command.Actor.ActorId, new(2)),
                },
                command with
                {
                    PreviousMembership = new(new(new("other-spot"), new(1))),
                },
                command with
                {
                    PreviousMembership = new(new(command.PreviousMembership.Spot.SpotId, new(2))),
                },
                command with
                {
                    CurrentAuthorityOwnerGeneration = new(1),
                },
                command with
                {
                    CurrentAuthorityOwnerGeneration = new(0),
                },
            }
        )
        {
            _ = sessions.SubmitSourceMembershipLeaveAsync(
                notice.TargetNodeRid,
                notice.TargetNodeGeneration,
                mismatch
            );
            Assert.StartsWith(
                "source_leave_unmatched ",
                (await log.Messages.Reader.ReadAsync(timeout.Token)).Message
            );
        }

        _ = sessions.SubmitSourceMembershipLeaveAsync(
            notice.TargetNodeRid,
            notice.TargetNodeGeneration,
            command with
            {
                CurrentAuthorityOwnerGeneration = new(currentGeneration),
            }
        );
        var missingSpot = (await log.Messages.Reader.ReadAsync(timeout.Token)).Message;
        Assert.StartsWith("source_leave_spot_missing ", missingSpot);
    }

    [Fact]
    public async Task SourceMembershipNoticeIsReleasedAfterPeerDisconnectAndRestart()
    {
        var log = new SourceLeaveLogger();
        await using var services = new ServiceCollection()
            .AddLogging(builder => builder.AddProvider(log))
            .BuildServiceProvider();
        var sessions = CreateSourceNoticeRuntime(services)._actorSessionManager;
        await using var context = Systems.Zlink.Zlink.CreateContext();
        await using var source = new ZLinkManagedMeshNode(context, "mesh");
        var suffix = Guid.NewGuid().ToString("N");
        var sourceRid = RoutingId.From("notice-source");
        var targetRid = RoutingId.From("notice-target");
        source.SetRoutingId(sourceRid);
        source.SetBind($"inproc://notice-source-{suffix}");
        source.Start();
        source.SetCanonicalRelocationTarget(
            new ZLinkCanonicalRelocationTargetOwner(
                sourceRid,
                source.Status().LifecycleGeneration,
                new ZLinkDrainAdmissionGate(),
                submitSourceMembershipLeave: sessions.SubmitSourceMembershipLeaveAsync,
                retireSourceMembershipNotices: sessions._actorSessions.RetireSourceMembershipNotices
            )
        );
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        async Task WaitForAdmissionAsync(Func<bool> admitted)
        {
            using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(10));
            while (!admitted())
                await timer.WaitForNextTickAsync(timeout.Token);
        }

        var notice = SourceNotice() with { TargetNodeRid = targetRid };
        await using (var target = new ZLinkManagedMeshNode(context, "mesh"))
        {
            target.SetRoutingId(targetRid);
            var endpoint = $"inproc://notice-target-{suffix}";
            target.SetBind(endpoint);
            target.Start();
            source.ConnectPeer(endpoint, targetRid);
            await WaitForAdmissionAsync(() =>
                source.Status().AdmittedPeerCount == 1 && target.Status().AdmittedPeerCount == 1
            );
            notice = notice with { TargetNodeGeneration = target.Status().LifecycleGeneration };
            await sessions.RegisterSourceMembershipNoticeAsync(notice);
            await sessions.ConfirmSourceMembershipCommitAsync(notice);
            target.DisconnectPeer(sourceRid);
            var error = await Assert.ThrowsAsync<ZlinkSubmitException>(() =>
                target
                    .SendCanonicalActorLeftAsync(
                        sourceRid,
                        SourceCommand(notice),
                        CancellationToken.None
                    )
                    .AsTask()
            );
            Assert.Equal(ZlinkSubmitException.ErrorCode.NotConnected, error.Result);
            await WaitForAdmissionAsync(() => source.Status().AdmittedPeerCount == 0);
        }

        await using var restarted = new ZLinkManagedMeshNode(context, "mesh");
        restarted.SetRoutingId(targetRid);
        var restartedEndpoint = $"inproc://notice-restarted-{suffix}";
        restarted.SetBind(restartedEndpoint);
        restarted.Start();
        Assert.NotEqual(notice.TargetNodeGeneration, restarted.Status().LifecycleGeneration);
        source.ConnectPeer(restartedEndpoint, targetRid);
        await WaitForAdmissionAsync(() => source.Status().AdmittedPeerCount == 1);

        _ = sessions.SubmitSourceMembershipLeaveAsync(
            targetRid,
            notice.TargetNodeGeneration,
            SourceCommand(notice)
        );
        Assert.StartsWith(
            "source_leave_unmatched ",
            (await log.Messages.Reader.ReadAsync(timeout.Token)).Message
        );
    }

    private sealed class SourceLeaveLogger : ILoggerProvider, ILogger
    {
        internal Channel<(LogLevel Level, string Message)> Messages { get; } =
            Channel.CreateUnbounded<(LogLevel, string)>();

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        )
        {
            var message = formatter(state, exception);
            if (message.StartsWith("source_leave_", StringComparison.Ordinal))
                Messages.Writer.TryWrite((logLevel, message));
        }

        public void Dispose() => Messages.Writer.TryComplete();
    }

    [Fact]
    public async Task SourceMembershipNoticeOutlivesMessageFollow()
    {
        var registry = new ZLinkActorSessionRegistry();
        var notice = SourceNotice();
        var release = await registry.RegisterSourceMembershipNoticeAsync(notice);
        var removedFollow = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releasedNotice = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var handoff = new ZLinkActorHandoffState(
            "source-retirement",
            TimeProvider.System,
            message =>
            {
                if (message == "message_follow_route_removed entries=0")
                    removedFollow.TrySetResult();
            }
        );
        handoff.BeginCapture();
        handoff.SealCapture(
            new SourceRetirementReservation(),
            () =>
            {
                release();
                releasedNotice.TrySetResult();
            }
        );
        _ = handoff.FreezeCaptureCommitBoundary();
        Assert.Null(await registry.ConfirmSourceMembershipCommitAsync(notice));
        _ = handoff.CutoverCaptureToMessageFollow(
            0,
            new(RoutingId.From("source-node"), "source-retirement", 1),
            new(notice.TargetNodeRid, "source-retirement", 1),
            "mesh",
            1,
            2,
            1,
            2,
            1,
            2,
            TimeSpan.FromMilliseconds(10)
        );
        handoff.CompleteSourceMigration();

        await removedFollow.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(releasedNotice.Task.IsCompleted);
        Assert.Same(
            notice,
            (
                await registry.ReceiveSourceMembershipNoticeAsync(
                    notice.TargetNodeRid,
                    notice.TargetNodeGeneration,
                    SourceCommand(notice)
                )
            ).Ready
        );
        Assert.Equal(
            (false, null),
            await registry.ReceiveSourceMembershipNoticeAsync(
                notice.TargetNodeRid,
                notice.TargetNodeGeneration,
                SourceCommand(notice)
            )
        );
    }

    [Fact]
    public async Task RegistryResetReturnsWithoutBlockingOnPendingLaneTurn()
    {
        var lane = new ZLinkStateLane();
        var registry = new ZLinkActorSessionRegistry(lane: lane);
        var notice = SourceNotice();
        await registry.RegisterSourceMembershipNoticeAsync(notice);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var called = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var busy = lane.RunAsync(
                (Func<ValueTask>)(
                    async () =>
                    {
                        entered.SetResult();
                        await release.Task;
                    }
                )
            )
            .AsTask();
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var reset = Task.Run(async () =>
        {
            var operation = registry.ResetGenerationAsync();
            called.SetResult();
            await operation;
        });
        try
        {
            await called.Task.WaitAsync(TimeSpan.FromSeconds(1));
            Assert.False(reset.IsCompleted);
        }
        finally
        {
            release.SetResult();
            await busy;
            await reset;
        }
        Assert.Equal(
            (false, null),
            await registry.ReceiveSourceMembershipNoticeAsync(
                notice.TargetNodeRid,
                notice.TargetNodeGeneration,
                SourceCommand(notice)
            )
        );
    }

    [Fact]
    public async Task SameMembershipNoticeCanBeReplacedWithoutStaleReleaseRemovingIt()
    {
        var registry = new ZLinkActorSessionRegistry();
        var first = SourceNotice();
        var second = first with { };
        var releaseFirst = await registry.RegisterSourceMembershipNoticeAsync(first);
        await registry.RegisterSourceMembershipNoticeAsync(second);
        Assert.Null(await registry.ConfirmSourceMembershipCommitAsync(second));

        releaseFirst();
        Assert.Equal(
            (false, null),
            await registry.ReceiveSourceMembershipNoticeAsync(
                second.TargetNodeRid,
                second.TargetNodeGeneration + 1,
                SourceCommand(second)
            )
        );
        Assert.Same(
            second,
            (
                await registry.ReceiveSourceMembershipNoticeAsync(
                    second.TargetNodeRid,
                    second.TargetNodeGeneration,
                    SourceCommand(second)
                )
            ).Ready
        );
    }

    [Fact]
    public async Task CommandBeforeSettlementDoesNotConsumeSourceMembershipNotice()
    {
        var registry = new ZLinkActorSessionRegistry();
        var notice = SourceNotice();
        await registry.RegisterSourceMembershipNoticeAsync(notice);
        var command = SourceCommand(notice);

        Assert.Equal(
            (true, null),
            await registry.ReceiveSourceMembershipNoticeAsync(
                notice.TargetNodeRid,
                notice.TargetNodeGeneration,
                command
            )
        );
        Assert.Equal(
            (false, null),
            await registry.ReceiveSourceMembershipNoticeAsync(
                notice.TargetNodeRid,
                notice.TargetNodeGeneration,
                command
            )
        );
        Assert.Same(notice, await registry.ConfirmSourceMembershipCommitAsync(notice));
        Assert.Equal(
            (false, null),
            await registry.ReceiveSourceMembershipNoticeAsync(
                notice.TargetNodeRid,
                notice.TargetNodeGeneration,
                command
            )
        );
        Assert.Null(await registry.ConfirmSourceMembershipCommitAsync(notice));
    }

    [Fact]
    public async Task PreviousMoveCommandCannotConsumeCurrentAttempt()
    {
        var registry = new ZLinkActorSessionRegistry();
        var previous = SourceNotice();
        var current = previous with { PreviousAuthorityOwnerGeneration = 3 };
        await registry.RegisterSourceMembershipNoticeAsync(previous);
        await registry.RegisterSourceMembershipNoticeAsync(current);

        Assert.Null(await registry.ConfirmSourceMembershipCommitAsync(previous));
        Assert.Null(await registry.ConfirmSourceMembershipCommitAsync(current));
        Assert.Equal(
            (false, null),
            await registry.ReceiveSourceMembershipNoticeAsync(
                current.TargetNodeRid,
                current.TargetNodeGeneration,
                SourceCommand(previous)
            )
        );
        Assert.Equal(
            (true, current),
            await registry.ReceiveSourceMembershipNoticeAsync(
                current.TargetNodeRid,
                current.TargetNodeGeneration,
                SourceCommand(current, currentGeneration: 4)
            )
        );
    }

    [Fact]
    public async Task UncommittedSourceExpiryReleasesNoticeWithoutMessageFollow()
    {
        var registry = new ZLinkActorSessionRegistry();
        var notice = SourceNotice();
        var release = await registry.RegisterSourceMembershipNoticeAsync(notice);
        var handoff = new ZLinkActorHandoffState("source-retirement", TimeProvider.System);
        handoff.BeginCapture();
        handoff.SealCapture(new SourceRetirementReservation(), release);
        handoff.ExpireSourceCapture(new(RoutingId.From("source-node"), "source-retirement", 1));
        Assert.Equal(
            (false, null),
            await registry.ReceiveSourceMembershipNoticeAsync(
                notice.TargetNodeRid,
                notice.TargetNodeGeneration,
                SourceCommand(notice)
            )
        );
    }

    [Fact]
    public async Task ExpiredSourceReleasesNoticeAndRejectsLateCommand()
    {
        var log = new SourceLeaveLogger();
        await using var services = new ServiceCollection()
            .AddLogging(builder => builder.AddProvider(log))
            .BuildServiceProvider();
        var runtime = CreateSourceNoticeRuntime(services);
        var sourceRef = new ZLinkBackendActorRef(
            RoutingId.From("source-node"),
            "source-retirement",
            1
        );
        var actor = RegisterProbeActor(runtime, sourceRef);
        var state = runtime.GetOrCreateActorState(sourceRef.ActorId);
        await using var activation = new ZLinkUserSpotActivation(
            runtime,
            services.CreateAsyncScope(),
            new CapturingSpot(),
            "source-spot",
            sourceRef.NodeRid,
            "source-node",
            "channel",
            TimeSpan.FromSeconds(1),
            ZLinkUserSpotExecutionMode.PerActor
        );
        var spot = new SourceLeaveProbeSpot(activation);
        activation.AttachSpot(spot);
        await activation.BindDescriptorsAsync(CancellationToken.None);
        activation.StageRelocatedPerActorMember(actor, state);
        activation.PublishRelocatedPerActorMember(actor, state);
        var notice = SourceNotice() with { Actor = actor, UserSpot = activation };
        var sessions = runtime._actorSessionManager;
        var release = await sessions.RegisterSourceMembershipNoticeAsync(notice);
        state.Handoff.BeginCapture();
        state.Handoff.SealCapture(new SourceRetirementReservation(), release);
        _ = state.Handoff.FreezeCaptureCommitBoundary();

        var command = SourceCommand(notice);
        await sessions.SubmitSourceMembershipLeaveAsync(
            notice.TargetNodeRid,
            notice.TargetNodeGeneration,
            command
        );
        Assert.False(log.Messages.Reader.TryRead(out _));
        state.Handoff.ExpireSourceCapture(sourceRef);
        state.Handoff.Reset();

        await sessions.ConfirmSourceMembershipCommitAsync(notice);
        await sessions.SubmitSourceMembershipLeaveAsync(
            notice.TargetNodeRid,
            notice.TargetNodeGeneration,
            command
        );
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        Assert.StartsWith(
            "source_leave_unmatched ",
            (await log.Messages.Reader.ReadAsync(timeout.Token)).Message
        );
        var lifecycleDrained = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        Assert.True(
            activation._serial.QueueLifecycle(
                (_, _) =>
                {
                    lifecycleDrained.SetResult();
                    return ValueTask.CompletedTask;
                }
            )
        );
        await lifecycleDrained.Task.WaitAsync(timeout.Token);
        Assert.Equal(0, spot.LeaveCount);
        Assert.Equal(1, activation.JoinedActorCount);
    }

    [Theory]
    [InlineData(false, false, false)]
    [InlineData(true, false, false)]
    [InlineData(false, true, false)]
    [InlineData(true, true, false)]
    [InlineData(false, false, true)]
    [InlineData(true, false, true)]
    public async Task CommittedSource_DisposalFailure_RetiresOnceAndReportsOnce(
        bool deferred,
        bool preparationFails,
        bool standaloneCancelled
    )
    {
        using var services = new ServiceCollection()
            .AddScoped<ProbeActorFactory>()
            .BuildServiceProvider();
        var node = new CapturingSpotNode();
        node.SetRoutingId(RoutingId.From("source-node"));
        var registration = new ZLinkFrameworkRegistration();
        registration.SpotNodes["source-node"] = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "source-node",
            ActorFactories =
            {
                ["probe"] = new ZLinkActorFactoryRegistration(
                    typeof(ProbeActorFactory),
                    new ZLinkObjectRelocationRegistration(
                        typeof(ProbeActor),
                        new ZLinkObjectPlacementOptions(),
                        ZLinkObjectRelocationRegistration.DisabledPolicy,
                        null,
                        null
                    )
                ),
            },
        };
        registration.ActorCatalog.Build(registration.SpotNodes.Values);
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new CapturingBackendAdapterFactory(node),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var sessions = new ZLinkActorSessionManager(
            runtime,
            services,
            () => node,
            null,
            new ZLinkBoundSessionService(runtime)
        );
        var created = await sessions.CreateAndBindActorAsync("source-retirement", "probe");
        Assert.True(sessions.TryGetCreatedActorState("source-retirement", out var state));
        var source = state.NativeActorRef!.Value;
        var target = new ZLinkBackendActorRef(
            RoutingId.From("target-node"),
            source.ActorId,
            source.Generation
        );
        void CommitSource()
        {
            state.Handoff.BeginCapture();
            _ = state.Handoff.CutoverCaptureToMessageFollow(
                0,
                source,
                target,
                "mesh",
                1,
                1,
                1,
                2,
                1,
                2,
                TimeSpan.FromSeconds(1)
            );
        }
        var handler = state.HandlerInstances.Resolve<SourceRetirementFailingHandler>();
        var diagnosed = new TaskCompletionSource<Exception>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var diagnosticCount = 0;
        runtime.ErrorSink.UnhandledCallbackException += exception =>
        {
            Interlocked.Increment(ref diagnosticCount);
            diagnosed.TrySetResult(exception);
        };
        var preparationCount = 0;
        ValueTask PrepareSource()
        {
            preparationCount++;
            return preparationFails
                ? ValueTask.FromException(
                    new InvalidOperationException("source preparation failed")
                )
                : ValueTask.CompletedTask;
        }
        ValueTask FinalizeSource(CancellationToken token) =>
            standaloneCancelled
                ? runtime.CompleteStandaloneActorRelocationSourceAsync(
                    created.Actor,
                    state,
                    source,
                    target,
                    new CancellationToken(true)
                )
                : sessions.FinalizeMigratedSourceAsync(state, source, token, PrepareSource);

        if (deferred)
        {
            await state.ExecuteDispatchAsync(
                token =>
                {
                    CommitSource();
                    return FinalizeSource(token);
                },
                CancellationToken.None
            );
        }
        else
        {
            CommitSource();
            await FinalizeSource(CancellationToken.None);
        }

        var failure = await diagnosed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        if (preparationFails)
            Assert.Equal(2, Assert.IsType<AggregateException>(failure).InnerExceptions.Count);
        else
            Assert.IsType<InvalidOperationException>(failure);
        Assert.Null(state.Actor);
        Assert.Null(state.Context);
        Assert.Null(await sessions.FindActorAsync(source.ActorId));
        Assert.Equal(1, handler.DisposeCount);
        Assert.Equal(1, diagnosticCount);
        await FinalizeSource(CancellationToken.None);
        Assert.Equal(standaloneCancelled ? 0 : 1, preparationCount);
        Assert.Equal(1, handler.DisposeCount);
        Assert.Equal(1, diagnosticCount);
        await state.Handoff.WaitForSourceCompletionAsync(CancellationToken.None);
        var restored = await sessions.EnsureProvisionalActorAsync(
            source.ActorId,
            "probe",
            source.Generation,
            3,
            CancellationToken.None
        );
        Assert.NotSame(created.Actor, restored.Actor);
        Assert.Equal(source.Generation, restored.Actor.Context.ObjectGeneration);
        Assert.Same(restored.Actor, state.Actor);
    }

    [Theory]
    [InlineData(false, false, false, false)]
    [InlineData(true, false, false, false)]
    [InlineData(false, true, false, false)]
    [InlineData(true, false, true, false)]
    [InlineData(false, false, false, true)]
    public async Task ReturningTarget_WaitsForPreviousActivationDisposal(
        bool deferred,
        bool prepareBeforeRetirement,
        bool disposalFails,
        bool cancelPreparation
    )
    {
        await using var services = new ServiceCollection()
            .AddScoped<ProbeActorFactory>()
            .BuildServiceProvider();
        var node = new CapturingSpotNode();
        node.SetRoutingId(RoutingId.From("old-source"));
        var registration = new ZLinkFrameworkRegistration();
        registration.SpotNodes["source-node"] = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "source-node",
            ActorFactories =
            {
                ["probe"] = new ZLinkActorFactoryRegistration(
                    typeof(ProbeActorFactory),
                    new ZLinkObjectRelocationRegistration(
                        typeof(ProbeActor),
                        new ZLinkObjectPlacementOptions(),
                        ZLinkObjectRelocationRegistration.DisabledPolicy,
                        null,
                        null
                    )
                ),
            },
        };
        registration.ActorCatalog.Build(registration.SpotNodes.Values);
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new CapturingBackendAdapterFactory(node),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var sessions = new ZLinkActorSessionManager(
            runtime,
            services,
            () => node,
            null,
            new ZLinkBoundSessionService(runtime)
        );
        var created = await sessions.CreateAndBindActorAsync("returning-target", "probe");
        Assert.True(sessions.TryGetCreatedActorState("returning-target", out var state));
        var source = state.NativeActorRef!.Value;
        var target = new ZLinkBackendActorRef(RoutingId.From("first-target"), state.ActorId, 1);
        state.BindNativeActorRef(source);
        void CommitSource()
        {
            state.Handoff.BeginCapture();
            _ = state.Handoff.CutoverCaptureToMessageFollow(
                0,
                source,
                target,
                "mesh",
                1,
                1,
                1,
                2,
                1,
                2,
                TimeSpan.FromSeconds(1)
            );
        }
        var handler = state.HandlerInstances.Resolve<SourceRetirementBlockingHandler>();
        handler.FailDisposal = disposalFails;
        var diagnosed = new TaskCompletionSource<Exception>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        runtime.ErrorSink.UnhandledCallbackException += error => diagnosed.TrySetResult(error);
        using var preparationCancellation = new CancellationTokenSource();
        Task retirement = Task.CompletedTask;
        Task preparation = Task.CompletedTask;
        try
        {
            if (deferred)
                retirement = state
                    .ExecuteDispatchAsync(
                        token =>
                        {
                            CommitSource();
                            return sessions.FinalizeMigratedSourceAsync(state, source, token);
                        },
                        CancellationToken.None
                    )
                    .AsTask();
            else
            {
                CommitSource();
                if (prepareBeforeRetirement)
                {
                    preparation = sessions
                        .PrepareForTransferredActivationAsync(state, preparationCancellation.Token)
                        .AsTask();
                    Assert.False(preparation.IsCompleted);
                    Assert.Same(created.Actor, state.Actor);
                }
                retirement = sessions.FinalizeMigratedSourceAsync(state, source).AsTask();
            }
            _ = await Task.WhenAny(handler.DisposalStarted.Task, retirement);
            if (retirement.IsFaulted || retirement.IsCanceled)
                await retirement;
            await handler.DisposalStarted.Task;
            await state.Handoff.WaitForSourceCompletionAsync(CancellationToken.None);
            Assert.Null(state.Actor);
            Assert.Throws<InvalidOperationException>(() => state.HandlerInstances);

            if (!prepareBeforeRetirement)
                preparation = sessions
                    .PrepareForTransferredActivationAsync(state, preparationCancellation.Token)
                    .AsTask();
            Assert.False(preparation.IsCompleted, preparation.Exception?.ToString());
            Assert.Equal(0, handler.DisposeCount);
            Assert.Throws<InvalidOperationException>(() => state.HandlerInstances);

            if (cancelPreparation)
            {
                preparationCancellation.Cancel();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => preparation);
                Assert.Equal(0, handler.DisposeCount);
                Assert.Throws<InvalidOperationException>(() => state.HandlerInstances);
            }
            handler.ReleaseDisposal.SetResult();
            await retirement;
            if (cancelPreparation)
            {
                var restored = await sessions.EnsureProvisionalActorAsync(
                    source.ActorId,
                    "probe",
                    source.Generation,
                    3,
                    CancellationToken.None
                );
                Assert.NotSame(created.Actor, restored.Actor);
            }
            else
                await preparation;
            if (disposalFails)
                Assert.Equal("source disposal failed", (await diagnosed.Task).Message);

            Assert.Equal(source, Assert.Single(node.DestroyedActors));
            Assert.Equal(1, handler.DisposeCount);
            var replacement = state.HandlerInstances.Resolve<SourceRetirementBlockingHandler>();
            Assert.NotSame(handler, replacement);
            replacement.ReleaseDisposal.SetResult();
            var dispatched = false;
            await state.ExecuteDispatchAsync(
                _ =>
                {
                    dispatched = true;
                    return ValueTask.CompletedTask;
                },
                CancellationToken.None
            );
            Assert.True(dispatched);
        }
        finally
        {
            handler.ReleaseDisposal.TrySetResult();
            try
            {
                await retirement;
                // Observe a failed preparation as well as joining a suspended one.
                _ = await Record.ExceptionAsync(() => preparation);
            }
            finally
            {
                await state.InvalidateRuntimeGenerationAfterDispatchesAsync();
            }
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RetiredSource_ConcurrentCreatesAreDecidedByStoreReservation(bool getOrCreate)
    {
        const string actorId = "actor-a";
        const string actorType = "probe";
        var authorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId);
        var storeKey = ZLinkProviderLocationRepository.AuthorityMetaKey(authorityKey);
        var reservations = Channel.CreateUnbounded<ReservationWrite>();
        var contenderRechecked = new TaskCompletionSource<ZLinkStoreVersion>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var factoryGenerations = new ConcurrentQueue<ulong>();
        var retirementEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseRetirement = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var token = timeout.Token;
        var time = new ManualTimeProvider();
        var target = new ZLinkBackendActorRef(RoutingId.From("first-target"), actorId, 1);
        var node = new CapturingSpotNode { ActorLookupResult = target };
        var (runtime, _) = await CreateStartedRuntimeAsync(
            node,
            entrySpotType: typeof(AcceptingProbeEntrySpot),
            preseedActorOwnership: false,
            locationTimeProvider: time,
            joinTimeProvider: time,
            configureNode: registration => registration.ActorLimit = 4,
            defaultRequestTimeout: TimeSpan.FromSeconds(10),
            locationStoreWrapper: inner => new CompetingReservationStore(
                inner,
                storeKey,
                reservations.Writer,
                contenderRechecked
            ),
            onActorFactory: context => factoryGenerations.Enqueue(context.ObjectGeneration)
        );
        node.ActorLookupResult = null;
        var source = target with { NodeRid = node.RoutingId };

        async Task<ReservationWrite> ObserveReservationAsync(
            Task<ZLinkActorCreateResult> submission
        )
        {
            var observation = reservations.Reader.ReadAsync(token).AsTask();
            if (await Task.WhenAny(observation, submission) == submission)
                Assert.Fail(
                    $"Create completed before requesting a reservation: {await submission}"
                );
            return await observation;
        }

        Task<ZLinkActorCreateResult>? winner = null;
        Task<ZLinkActorCreateResult>? contender = null;
        try
        {
            var state = runtime.GetOrCreateActorState(actorId);
            state.BindNativeActorRef(source);
            state.Handoff.BeginCapture();
            _ = state.Handoff.CutoverCaptureToMessageFollow(
                0,
                source,
                target,
                "entry",
                1,
                1,
                1,
                2,
                1,
                2,
                TimeSpan.FromSeconds(1)
            );
            state.RetireMigratedActorInstance(source);
            Assert.Equal(source, state.RetiredLocalActorRef);

            // The migrated incarnation's authority has since been removed.
            var store = RequireLocationStore(runtime);
            var previous = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await store.ReadAuthorityAsync(authorityKey, token)
            );
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
                await store.CompareExchangeAuthorityAsync(
                    authorityKey,
                    previous.Snapshot.StoreVersion,
                    new ZLinkAuthorityMutation.Delete(),
                    token
                )
            );
            node.DestroyHandler = async (actor, cancellationToken) =>
            {
                Assert.Equal(source, actor);
                retirementEntered.SetResult();
                await releaseRetirement.Task.WaitAsync(cancellationToken);
            };

            var manager = new ZLinkActorManagerService(runtime);
            winner = manager.Create(actorId, actorType).InMesh("entry").Async(token).AsTask();
            var firstWrite = await ObserveReservationAsync(winner);
            contender = getOrCreate
                ? manager.GetOrCreate(actorId, actorType).InMesh("entry").Async(token).AsTask()
                : manager.Create(actorId, actorType).InMesh("entry").Async(token).AsTask();
            var secondWrite = await ObserveReservationAsync(contender);

            firstWrite.Release.SetResult();
            var applied = Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await firstWrite.Result.Task.WaitAsync(token)
            );
            await retirementEntered.Task.WaitAsync(token);
            Assert.Equal(source, state.RetiredLocalActorRef);
            Assert.Null(state.NativeActorRef);
            Assert.Empty(factoryGenerations);

            secondWrite.Release.SetResult();
            Assert.IsType<ZLinkStoreWriteResult.Conflict>(
                await secondWrite.Result.Task.WaitAsync(token)
            );
            _output.WriteLine(
                "Store reservation CAS: Applied, Conflict while retired source preparation was blocked"
            );
            var waiting =
                await Task.WhenAny(contenderRechecked.Task, contender).WaitAsync(token)
                == contenderRechecked.Task;
            if (waiting)
                Assert.Equal(applied.PutVersions[storeKey], await contenderRechecked.Task);
            Assert.False(winner.IsCompleted);
            Assert.Empty(factoryGenerations);
            releaseRetirement.SetResult();

            var created = Assert.IsType<ZLinkActorCreateResult.Created>(await winner);
            string outcome;
            if (getOrCreate)
            {
                var existing = Assert.IsType<ZLinkActorCreateResult.Existing>(await contender);
                Assert.Equal(created.Actor, existing.Actor);
                outcome = "Existing";
            }
            else
            {
                var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => contender);
                Assert.Equal(ZLinkFrameworkErrorKind.AlreadyExists, failure.Kind);
                outcome = failure.Kind.ToString();
            }

            Assert.Single(node.DestroyedActors, actor => actor == source);
            Assert.Null(state.RetiredLocalActorRef);
            Assert.True(created.Actor.ObjectGeneration > previous.Snapshot.ObjectGeneration);
            Assert.Equal(created.Actor.ObjectGeneration, Assert.Single(factoryGenerations));
            var native = Assert.Single(node.CreatedActors);
            Assert.Equal(created.Actor.ObjectGeneration, native.Generation);
            Assert.Equal(native, state.NativeActorRef);
            Assert.Equal(created.Actor, await manager.FindAsync(actorId, token));
            Assert.False(reservations.Reader.TryRead(out _));
            _output.WriteLine(
                $"Winner Created, contender {outcome}, factory calls 1, generation {native.Generation}, waited for Ready: {waiting}"
            );
            Assert.True(
                waiting,
                $"The contender completed with {outcome} while authority was Creating."
            );
        }
        finally
        {
            releaseRetirement.TrySetResult();
            timeout.Cancel();
            if (winner is not null)
                _ = await Record.ExceptionAsync(() => winner);
            if (contender is not null)
                _ = await Record.ExceptionAsync(() => contender);
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class ReservationWrite
    {
        public TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<ZLinkStoreWriteResult> Result { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class CompetingReservationStore(
        IZLinkLocationStore inner,
        ZLinkStoreKey authorityKey,
        ChannelWriter<ReservationWrite> reservations,
        TaskCompletionSource<ZLinkStoreVersion> contenderRechecked
    ) : IZLinkLocationStore
    {
        private int _conflictReads;
        private bool _conflictObserved;

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            var result = await inner.ReadAsync(key, cancellationToken).ConfigureAwait(false);
            // The winning create remains blocked in retirement. The contender checks
            // the failed condition, rereads the winner's row, then observes Creating.
            if (
                key == authorityKey
                && Volatile.Read(ref _conflictObserved)
                && result is ZLinkStoreReadResult.Found found
                && ++_conflictReads == 3
            )
                contenderRechecked.TrySetResult(found.Value.Version);
            return result;
        }

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            if (!request.Conditions.Contains(new ZLinkStoreCondition.Missing(authorityKey)))
                return await inner.WriteAsync(request, cancellationToken).ConfigureAwait(false);

            var write = new ReservationWrite();
            await reservations.WriteAsync(write, cancellationToken).ConfigureAwait(false);
            await write.Release.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            var result = await inner.WriteAsync(request, cancellationToken).ConfigureAwait(false);
            if (result is ZLinkStoreWriteResult.Conflict)
                Volatile.Write(ref _conflictObserved, true);
            write.Result.SetResult(result);
            return result;
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }

    [Fact]
    public async Task ReturningTarget_BoundSessionPushBeforeNativeRefInstallation_IsUnavailable()
    {
        var node = new CapturingSpotNode();
        var (runtime, source) = await CreateStartedRuntimeAsync(node);
        try
        {
            var state = runtime.GetOrCreateActorState(source.ActorId);
            var sessionRid = RoutingId.From("returning-session");
            state.BindNativeActorRef(source);
            state.BindSession(
                source.NodeRid,
                sessionRid,
                ZLinkActorBoundSessionBindingToken.Native(sessionRid),
                objectGeneration: source.Generation,
                authorityOwnerGeneration: 1,
                meshName: ZLinkMeshName.FromBoundary("entry", "meshName"),
                ownerLeaseGeneration: 1
            );
            var target = source with { NodeRid = RoutingId.From("first-target") };
            state.Handoff.BeginCapture();
            _ = state.Handoff.CutoverCaptureToMessageFollow(
                0,
                source,
                target,
                "entry",
                1,
                1,
                1,
                2,
                1,
                2,
                TimeSpan.FromSeconds(1)
            );
            state.RetireMigratedActorInstance(source);

            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            var creationStarted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            using var releaseCreation = new ManualResetEventSlim();
            node.BeforeCreateReservedActor = () =>
            {
                creationStarted.SetResult();
                releaseCreation.Wait(timeout.Token);
            };
            var activation = runtime
                .PrepareReservedActorAsync(
                    source.ActorId,
                    "probe",
                    ZLinkMessage.Empty,
                    source.Generation,
                    3,
                    timeout.Token
                )
                .AsTask();
            ZLinkFrameworkException failure;
            try
            {
                await creationStarted.Task.WaitAsync(timeout.Token);
                Assert.Equal(source, Assert.Single(node.DestroyedActors));
                Assert.Null(state.NativeActorRef);
                Assert.True(state.TryGetBoundSessionForOutbound(out var route));
                using var frame = Message.From("push");
                failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                    ZLinkOneWaySubmitOutcome.EnsureAccepted(
                        await runtime.SendActorBoundSessionIfCurrentAsync(
                            source.ActorId,
                            route.BindingToken,
                            [frame],
                            CancellationToken.None
                        ),
                        "Bound session send"
                    )
                );
            }
            finally
            {
                releaseCreation.Set();
                await activation;
                runtime.PublishReservedActor(source.ActorId);
            }

            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
            Assert.Equal(source, state.NativeActorRef);
            Assert.Null(state.RetiredLocalActorRef);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task BoundSessionPush_AfterRetiredNativeActorDestroy_IsNotFound()
    {
        var node = new CapturingSpotNode();
        var (runtime, source) = await CreateStartedRuntimeAsync(node, preseedActorOwnership: false);
        try
        {
            var state = runtime.GetOrCreateActorState(source.ActorId);
            var sessionRid = RoutingId.From("retired-session");
            var bindingToken = ZLinkActorBoundSessionBindingToken.Native(sessionRid);
            state.BindNativeActorRef(source);
            state.BindSession(
                source.NodeRid,
                sessionRid,
                bindingToken,
                objectGeneration: source.Generation,
                authorityOwnerGeneration: 1,
                meshName: ZLinkMeshName.FromBoundary("entry", "meshName"),
                ownerLeaseGeneration: 1
            );
            var target = source with { NodeRid = RoutingId.From("first-target") };
            state.Handoff.BeginCapture();
            _ = state.Handoff.CutoverCaptureToMessageFollow(
                0,
                source,
                target,
                "entry",
                1,
                1,
                1,
                2,
                1,
                2,
                TimeSpan.FromSeconds(1)
            );
            state.RetireMigratedActorInstance(source);
            Assert.Equal(source, state.RetiredLocalActorRef);
            state.UnbindSession(bindingToken);

            await runtime._actorSessionManager.PrepareForTransferredActivationAsync(
                state,
                CancellationToken.None
            );
            Assert.Equal(source, Assert.Single(node.DestroyedActors));
            Assert.Null(state.Actor);
            Assert.Null(state.NativeActorRef);
            Assert.False(state.TryGetBoundSessionForOutbound(out _));

            using var frame = Message.From("push");
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                ZLinkOneWaySubmitOutcome.EnsureAccepted(
                    await runtime.SendActorBoundSessionIfCurrentAsync(
                        source.ActorId,
                        bindingToken,
                        [frame],
                        CancellationToken.None
                    ),
                    "Bound session send"
                )
            );

            Assert.Equal(ZLinkFrameworkErrorKind.NotFound, failure.Kind);
            Assert.Null(state.RetiredLocalActorRef);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private sealed class SourceRetirementBlockingHandler : IAsyncDisposable
    {
        internal TaskCompletionSource DisposalStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseDisposal { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal int DisposeCount { get; private set; }
        internal bool FailDisposal { get; set; }

        public async ValueTask DisposeAsync()
        {
            DisposalStarted.TrySetResult();
            await ReleaseDisposal.Task;
            DisposeCount++;
            if (FailDisposal)
                throw new InvalidOperationException("source disposal failed");
        }
    }

    [Fact]
    public async Task CommittedSource_UnfinishedLeave_RetiresWithoutWaiting()
    {
        using var services = new ServiceCollection()
            .AddScoped<ProbeActorFactory>()
            .BuildServiceProvider();
        var node = new CapturingSpotNode();
        node.SetRoutingId(RoutingId.From("source-node"));
        var registration = new ZLinkFrameworkRegistration();
        registration.SpotNodes["source-node"] = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "source-node",
            ActorFactories =
            {
                ["probe"] = new ZLinkActorFactoryRegistration(
                    typeof(ProbeActorFactory),
                    new ZLinkObjectRelocationRegistration(
                        typeof(ProbeActor),
                        new ZLinkObjectPlacementOptions(),
                        ZLinkObjectRelocationRegistration.DisabledPolicy,
                        null,
                        null
                    )
                ),
            },
        };
        registration.ActorCatalog.Build(registration.SpotNodes.Values);
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new CapturingBackendAdapterFactory(node),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var sessions = new ZLinkActorSessionManager(
            runtime,
            services,
            () => node,
            null,
            new ZLinkBoundSessionService(runtime)
        );
        _ = await sessions.CreateAndBindActorAsync("source-unfinished-leave", "probe");
        Assert.True(sessions.TryGetCreatedActorState("source-unfinished-leave", out var state));
        var source = state.NativeActorRef!.Value;
        var target = new ZLinkBackendActorRef(
            RoutingId.From("target-node"),
            source.ActorId,
            source.Generation
        );
        state.Handoff.BeginCapture();
        var notice = SourceNotice();
        var release = await sessions.RegisterSourceMembershipNoticeAsync(notice);
        state.Handoff.SealCapture(new SourceRetirementReservation(), release);
        _ = state.Handoff.FreezeCaptureCommitBoundary();
        Assert.Null(await sessions._actorSessions.ConfirmSourceMembershipCommitAsync(notice));
        _ = state.Handoff.CutoverCaptureToMessageFollow(
            0,
            source,
            target,
            "mesh",
            1,
            1,
            1,
            2,
            1,
            2,
            TimeSpan.FromSeconds(1)
        );
        await sessions
            .FinalizeMigratedSourceAsync(state, source)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));

        // The real notice is still pending in the registry after the Actor retires.
        Assert.Same(
            notice,
            (
                await sessions._actorSessions.ReceiveSourceMembershipNoticeAsync(
                    notice.TargetNodeRid,
                    notice.TargetNodeGeneration,
                    SourceCommand(notice)
                )
            ).Ready
        );
        Assert.Null(state.Actor);
        Assert.Null(await sessions.FindActorAsync(source.ActorId));
    }

    private sealed class SourceRetirementFailingHandler : IAsyncDisposable
    {
        internal int DisposeCount { get; private set; }

        public ValueTask DisposeAsync()
        {
            DisposeCount++;
            return ValueTask.FromException(
                new InvalidOperationException("source handler disposal failed")
            );
        }
    }

    private sealed class SourceRetirementReservation : IDisposable
    {
        public void Dispose() { }
    }
}
