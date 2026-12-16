using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed partial class EntrySpotActorDispatchTests
{
    [Fact]
    public async Task CommittedSourceLeaveRunsOnceAfterUserSpotMemberRetires()
    {
        var services = new ServiceCollection().BuildServiceProvider();
        var registration = new ZLinkFrameworkRegistration();
        var runtime = new ZLinkFrameworkRuntime(
            services,
            new ThrowingBackendAdapterFactory(),
            registration,
            new ZLinkHandlerRegistry([]),
            new ZLinkHandlerDispatcher(
                services.GetRequiredService<IServiceScopeFactory>(),
                registration
            )
        );
        var activation = new ZLinkUserSpotActivation(
            runtime,
            services.CreateAsyncScope(),
            new CapturingSpot(),
            "retired-source-membership",
            RoutingId.From("source-node"),
            "source-node",
            "channel",
            TimeSpan.FromSeconds(1),
            ZLinkUserSpotExecutionMode.PerActor
        );
        var spot = new SourceLeaveProbeSpot(activation);
        activation.AttachSpot(spot);
        await activation.BindDescriptorsAsync(CancellationToken.None);
        var sourceRef = new ZLinkBackendActorRef(
            RoutingId.From("source-node"),
            "retired-source-actor",
            1
        );
        var actor = RegisterProbeActor(runtime, sourceRef);
        var actorState = runtime.GetOrCreateActorState(sourceRef.ActorId);
        activation.StageRelocatedPerActorMember(actor, actorState);
        activation.PublishRelocatedPerActorMember(actor, actorState);

        var notice = SourceNotice() with
        {
            ActorRef = new(new(sourceRef.ActorId), new(sourceRef.Generation)),
            PreviousMembership = new(new(new(activation.SpotId), new(activation.ObjectGeneration))),
            Actor = actor,
            UserSpot = activation,
        };
        var sessions = runtime._actorSessionManager;
        var release = await sessions.RegisterSourceMembershipNoticeAsync(notice);
        Assert.Equal(1, activation.JoinedActorCount);
        Assert.Equal(0, spot.LeaveCount);
        Assert.Same(activation, actorState.LiveActivation);

        var targetRef = new ZLinkBackendActorRef(
            RoutingId.From("target-node"),
            sourceRef.ActorId,
            sourceRef.Generation
        );
        actorState.BindNativeActorRef(targetRef);
        actorState.Handoff.BeginCapture();
        actorState.Handoff.SealCapture(new SourceRetirementReservation(), release);
        _ = actorState.Handoff.FreezeCaptureCommitBoundary();
        _ = actorState.Handoff.CutoverCaptureToMessageFollow(
            0,
            sourceRef,
            targetRef,
            "entry",
            sourceNodeGeneration: 1,
            targetNodeGeneration: 2,
            sourceAuthorityOwnerGeneration: 1,
            targetAuthorityOwnerGeneration: 2,
            sourceOwnerLeaseGeneration: 1,
            targetOwnerLeaseGeneration: 2,
            TimeSpan.FromSeconds(1)
        );

        await sessions.ConfirmSourceMembershipCommitAsync(notice);
        await sessions.FinalizeMigratedSourceAsync(actorState, sourceRef);
        Assert.Equal(0, spot.LeaveCount);

        var command = SourceCommand(notice);
        await sessions.SubmitSourceMembershipLeaveAsync(
            notice.TargetNodeRid,
            notice.TargetNodeGeneration,
            command
        );
        await sessions.SubmitSourceMembershipLeaveAsync(
            notice.TargetNodeRid,
            notice.TargetNodeGeneration,
            command
        );
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        await spot.FirstLeave.Task.WaitAsync(timeout.Token);
        await activation._serial.ExecuteLifecycleAsync(
            (_, _) => ValueTask.CompletedTask,
            timeout.Token
        );
        Assert.Equal(0, await sessions._actorSessions.CountSourceMembershipNoticesAsync());
        Assert.Null(actorState.Actor);
        Assert.Null(actorState.LiveActivation);
        Assert.Equal(0, activation.JoinedActorCount);
        Assert.Equal(1, spot.LeaveCount);
        await activation.DisposeAsync();
    }

    [Theory]
    [InlineData(ZLinkSpotCloseReason.RelocationOut, false, false)]
    [InlineData(ZLinkSpotCloseReason.RelocationOut, false, false, "messageFollow")]
    [InlineData(ZLinkSpotCloseReason.RelocationOut, false, false, "beforeConfirm")]
    [InlineData(ZLinkSpotCloseReason.RelocationOut, false, true, "messageFollow")]
    [InlineData(ZLinkSpotCloseReason.RelocationOut, false, false, "closing")]
    [InlineData(ZLinkSpotCloseReason.RelocationOut, false, false, "beforeDispose")]
    [InlineData(ZLinkSpotCloseReason.RelocationOut, true, false, "closing")]
    [InlineData(ZLinkSpotCloseReason.RelocationOut, true, false)]
    [InlineData(ZLinkSpotCloseReason.RelocationOut, false, true)]
    [InlineData(ZLinkSpotCloseReason.RelocationOut, false, false, "fakeClock")]
    [InlineData(ZLinkSpotCloseReason.HostShutdown, false, false)]
    [InlineData(null, false, false)]
    public async Task CommittedSourceLeave_AfterPerActorShellClosed(
        ZLinkSpotCloseReason? closeReason,
        bool closingFails,
        bool cancelDrain,
        string arrival = "afterDispose"
    )
    {
        var time = new ControllableTimeProvider();
        var useFakeClock = arrival == "fakeClock";
        var log = new SourceLeaveLogger();
        await using var services = new ServiceCollection()
            .AddLogging(builder => builder.AddProvider(log))
            .BuildServiceProvider();
        var runtime = CreateSourceNoticeRuntime(
            services,
            useFakeClock ? time : TimeProvider.System
        );
        await using var activation = new ZLinkUserSpotActivation(
            runtime,
            services.CreateAsyncScope(),
            new CapturingSpot(),
            "source-spot",
            RoutingId.From("source-node"),
            "source-node",
            "channel",
            TimeSpan.FromSeconds(1),
            ZLinkUserSpotExecutionMode.PerActor
        );
        var closingFailure = closingFails ? new InvalidOperationException("closing failed") : null;
        var closingRelease = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var spot = new OneWayLeaveUserSpot(activation)
        {
            ClosingFailure = closingFailure,
            ClosingRelease = arrival == "closing" ? closingRelease.Task : Task.CompletedTask,
        };
        activation.AttachSpot(spot);
        await activation.BindDescriptorsAsync(CancellationToken.None);
        var actorRef = new ZLinkBackendActorRef(RoutingId.From("source-node"), "actor-a", 1);
        var actor = RegisterProbeActor(runtime, actorRef);
        var state = runtime.GetOrCreateActorState(actorRef.ActorId);
        activation.StageRelocatedPerActorMember(actor, state);
        activation.PublishRelocatedPerActorMember(actor, state);

        var notice = SourceNotice() with
        {
            ActorRef = new(new(actorRef.ActorId), new(actorRef.Generation)),
            PreviousMembership = new(new(new(activation.SpotId), new(activation.ObjectGeneration))),
            Actor = actor,
            UserSpot = activation,
        };
        await activation.PublishPerActorShellRelocationPlanAsync(
            new ZLinkPerActorShellRelocationPlan(
                notice.TargetNodeRid,
                notice.TargetNodeGeneration,
                new ZLinkLocationOwnerToken("target-owner", 2),
                3,
                runtime.Registration.TimeProvider.GetUtcNow() + TimeSpan.FromSeconds(5)
            )
        );
        if (closeReason == ZLinkSpotCloseReason.RelocationOut)
        {
            var shellSeal = await activation.TrySealPerActorShellRelocationAsync();
            Assert.NotNull(shellSeal);
            var (committed, held) = await activation.CommitRelocationAsync(
                shellSeal,
                preserveActorExecution: true
            );
            Assert.True(committed);
            Assert.Empty(held);
        }

        var sessions = runtime._actorSessionManager;
        state.Handoff.BeginCapture();
        var releaseNotice = await sessions.RegisterSourceMembershipNoticeAsync(notice);
        state.Handoff.SealCapture(new SourceRetirementReservation(), releaseNotice);
        _ = state.Handoff.FreezeCaptureCommitBoundary();
        var target = new ZLinkBackendActorRef(
            notice.TargetNodeRid,
            actorRef.ActorId,
            actorRef.Generation
        );
        _ = state.Handoff.CutoverCaptureToMessageFollow(
            0,
            actorRef,
            target,
            "mesh",
            1,
            notice.TargetNodeGeneration,
            1,
            2,
            1,
            2,
            TimeSpan.FromSeconds(1)
        );
        if (arrival != "beforeConfirm")
            await sessions.ConfirmSourceMembershipCommitAsync(notice);

        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var drained = activation.WaitForPerActorMembersDrainedAsync(timeout.Token);
        Assert.Equal(1, activation.JoinedActorCount);
        Assert.False(drained.IsCompleted);

        var failures = new AuditRuntimeFailureReporter();
        runtime.ErrorSink.UnhandledCallbackException += failures.ReportHandlerException;

        Task SubmitLeaveAsync() =>
            sessions.SubmitSourceMembershipLeaveAsync(
                notice.TargetNodeRid,
                notice.TargetNodeGeneration,
                SourceCommand(notice)
            );

        Task? delivery = null;
        if (closeReason == ZLinkSpotCloseReason.RelocationOut)
        {
            using var cleanup = CancellationTokenSource.CreateLinkedTokenSource(timeout.Token);
            var messageFollow = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var closing = activation
                .InvokePerActorRelocationClosingAfterDrainAsync(messageFollow.Task, cleanup.Token)
                .AsTask();
            Assert.False(closing.IsCompleted);
            Assert.False(spot.ClosingInvoked.Task.IsCompleted);
            if (arrival is "messageFollow" or "beforeConfirm")
            {
                delivery = SubmitLeaveAsync();
                if (arrival == "beforeConfirm")
                {
                    await delivery.WaitAsync(timeout.Token);
                    await sessions
                        .ConfirmSourceMembershipCommitAsync(notice)
                        .AsTask()
                        .WaitAsync(timeout.Token);
                }
                else
                {
                    Assert.False(delivery.IsCompleted);
                }
                Assert.False(spot.Probe.Started.Task.IsCompleted);
                Assert.Empty(failures.Failures);
            }
            await sessions.FinalizeMigratedSourceAsync(state, actorRef, timeout.Token);
            await drained;
            if (cancelDrain)
                cleanup.Cancel();
            else
                messageFollow.SetResult();
            if (arrival == "closing")
            {
                await spot.ClosingInvoked.Task.WaitAsync(timeout.Token);
                delivery = SubmitLeaveAsync();
                try
                {
                    Assert.False(spot.Probe.Started.Task.IsCompleted);
                    Assert.Empty(failures.Failures);
                }
                finally
                {
                    closingRelease.TrySetResult();
                }
            }
            if (closingFailure is null)
                await closing.WaitAsync(timeout.Token);
            else
                Assert.Same(
                    closingFailure,
                    await Assert.ThrowsAsync<InvalidOperationException>(() =>
                        closing.WaitAsync(timeout.Token)
                    )
                );
        }
        else
        {
            await sessions.FinalizeMigratedSourceAsync(state, actorRef, timeout.Token);
            await drained;
            if (closeReason is { } reason)
                await activation.CloseAsync(
                    reason,
                    ZLinkSpotClosingDeadline.After(TimeSpan.FromSeconds(5), TimeProvider.System),
                    timeout.Token
                );
        }

        if (arrival == "beforeDispose")
            await SubmitLeaveAsync().WaitAsync(timeout.Token);
        if (delivery is not null)
            await delivery.WaitAsync(timeout.Token);
        await activation.DisposeAsync();
        Assert.True(activation.IsDisposed);
        Assert.Null(state.Actor);
        Assert.Equal(0, activation.JoinedActorCount);
        if (closeReason is { } expectedReason)
            Assert.Equal(expectedReason, await spot.ClosingInvoked.Task.WaitAsync(timeout.Token));
        else
            Assert.False(spot.ClosingInvoked.Task.IsCompleted);

        if (delivery is null && arrival != "beforeDispose")
            await SubmitLeaveAsync().WaitAsync(timeout.Token);

        Assert.False(spot.Probe.Started.Task.IsCompleted);
        Assert.Equal(0, spot.Probe.Calls);
        Assert.Equal(0, await sessions._actorSessions.CountSourceMembershipNoticesAsync());
        if (closeReason == ZLinkSpotCloseReason.RelocationOut && !closingFails && !cancelDrain)
        {
            Assert.Empty(failures.Failures);
            var diagnostic = await log.Messages.Reader.ReadAsync(timeout.Token);
            Assert.Equal(LogLevel.Information, diagnostic.Level);
            Assert.StartsWith("source_leave_relocation_closed ", diagnostic.Message);

            await sessions.SubmitSourceMembershipLeaveAsync(
                notice.TargetNodeRid,
                notice.TargetNodeGeneration,
                SourceCommand(notice)
            );
            var unmatched = await log.Messages.Reader.ReadAsync(timeout.Token);
            Assert.Equal(LogLevel.Information, unmatched.Level);
            Assert.StartsWith("source_leave_unmatched ", unmatched.Message);
            Assert.Empty(failures.Failures);
        }
        else
        {
            var failure = Assert.IsType<ZLinkFrameworkException>(Assert.Single(failures.Failures));
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
        }
        const string deliveryBoundary = "source_leave_test_complete";
        runtime.LogActorHandoff(deliveryBoundary);
        var terminal = await log.Messages.Reader.ReadAsync(timeout.Token);
        Assert.Equal(deliveryBoundary, terminal.Message);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task CommittedSourceLeave_ExpiresWhenNoCommandArrives(
        bool missingMembership,
        bool longJoinDeadline
    )
    {
        var log = new SourceLeaveLogger();
        await using var services = new ServiceCollection()
            .AddLogging(builder => builder.AddProvider(log))
            .BuildServiceProvider();
        var clock = new ControllableTimeProvider();
        var runtime = CreateSourceNoticeRuntime(services, clock);
        var registry = runtime._actorSessionManager._actorSessions;
        var retention =
            runtime.Registration.Locations.Options.MessageFollowDuration
            + runtime.Registration.DefaultRequestTimeout;
        var longerDeadline = retention + TimeSpan.FromSeconds(10);
        var notice = SourceNotice() with
        {
            JoinDeadline = longJoinDeadline ? longerDeadline : default,
        };
        await registry.RegisterSourceMembershipNoticeAsync(notice);
        await registry.ConfirmSourceMembershipCommitAsync(notice);
        if (missingMembership)
        {
            var failures = new AuditRuntimeFailureReporter();
            runtime.ErrorSink.UnhandledCallbackException += failures.ReportHandlerException;
            var relocationId = Guid.NewGuid();
            var request = ZLinkRemoteActorJoinPackets.CreateJoinRequest(
                notice.ActorRef.ActorId.Value,
                "probe",
                relocationId.ToString("N"),
                notice.PreviousMembership.Spot.SpotId.Value,
                RoutingId.From("source-node"),
                notice.ActorRef.ObjectGeneration.Value,
                notice.PreviousAuthorityOwnerGeneration,
                null,
                default,
                "application/octet-stream",
                new("test", 0, relocationId, 1, new byte[32]),
                ZLinkMessage.Empty,
                runtime.Registration.Codecs
            );
            await runtime.SubmitCanonicalSourceMembershipLeaveAsync(
                notice.TargetNodeRid,
                request,
                null,
                2,
                CancellationToken.None
            );
            var failure = Assert.IsType<InvalidOperationException>(
                Assert.Single(failures.Failures)
            );
            Assert.Equal("Actor Join source membership transport is unavailable.", failure.Message);
        }
        clock.Advance(retention - TimeSpan.FromTicks(1));
        Assert.Equal(1, await registry.CountSourceMembershipNoticesAsync());
        if (longJoinDeadline)
        {
            clock.Advance(longerDeadline - retention);
            Assert.Equal(1, await registry.CountSourceMembershipNoticesAsync());
            clock.Advance(runtime.Registration.DefaultRequestTimeout);
            Assert.Equal(1, await registry.CountSourceMembershipNoticesAsync());
        }
        clock.Advance(TimeSpan.FromTicks(1));
        Assert.Equal(0, await registry.CountSourceMembershipNoticesAsync());
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var expired = await log.Messages.Reader.ReadAsync(timeout.Token);
        Assert.Equal(LogLevel.Information, expired.Level);
        Assert.StartsWith("source_leave_expired ", expired.Message);
        Assert.Equal(
            (false, null),
            await registry.ReceiveSourceMembershipNoticeAsync(
                notice.TargetNodeRid,
                notice.TargetNodeGeneration,
                SourceCommand(notice)
            )
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task UnconfirmedSourceLeave_ExpiresWithoutSettlement(bool commandArrived)
    {
        var log = new SourceLeaveLogger();
        await using var services = new ServiceCollection()
            .AddLogging(builder => builder.AddProvider(log))
            .BuildServiceProvider();
        var clock = new ControllableTimeProvider();
        var runtime = CreateSourceNoticeRuntime(services, clock);
        var registry = runtime._actorSessionManager._actorSessions;
        var notice = SourceNotice();
        await registry.RegisterSourceMembershipNoticeAsync(notice);
        if (commandArrived)
            Assert.Equal(
                (true, null),
                await registry.ReceiveSourceMembershipNoticeAsync(
                    notice.TargetNodeRid,
                    notice.TargetNodeGeneration,
                    SourceCommand(notice)
                )
            );

        var retention =
            runtime.Registration.Locations.Options.MessageFollowDuration
            + runtime.Registration.DefaultRequestTimeout;
        clock.Advance(retention - TimeSpan.FromTicks(1));
        Assert.Equal(1, await registry.CountSourceMembershipNoticesAsync());
        clock.Advance(TimeSpan.FromTicks(1));
        Assert.Equal(0, await registry.CountSourceMembershipNoticesAsync());
        Assert.Equal(0, clock.ActiveTimerCount);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var diagnostic = await log.Messages.Reader.ReadAsync(timeout.Token);
        Assert.Equal(LogLevel.Information, diagnostic.Level);
        Assert.StartsWith("source_leave_expired ", diagnostic.Message);
        Assert.Null(await registry.ConfirmSourceMembershipCommitAsync(notice));
    }

    [Fact]
    public async Task CommittedSourceLeave_ClosedEntryQueueReportsOnce()
    {
        using var services = new ServiceCollection().BuildServiceProvider();
        var (entry, runtime) = CreateActivationWithRuntime(
            services,
            new CapturingSpot(),
            typeof(OneWayLeaveEntrySpot)
        );
        var actor = RegisterProbeActor(
            runtime,
            new ZLinkBackendActorRef(RoutingId.From("entry-node"), "actor-a", 1)
        );
        var source = Assert.IsType<OneWayLeaveEntrySpot>(entry.EntrySpot);
        entry.Configure();
        Assert.True(entry.TryResolveActorLeft(actor.GetType(), out _));
        await entry.DisposeAsync();
        var reportCount = 0;
        var failure = new TaskCompletionSource<Exception>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        runtime.ErrorSink.UnhandledCallbackException += exception =>
        {
            Interlocked.Increment(ref reportCount);
            failure.TrySetResult(exception);
        };
        entry.SubmitActorLeft(actor);
        Assert.False(source.Probe.Started.Task.IsCompleted);
        var reported = Assert.IsType<ZLinkFrameworkException>(
            await failure.Task.WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, reported.Kind);
        Assert.Equal(1, reportCount);
    }

    [Fact]
    public async Task CommittedSourceLeave_ClosedUserSpotQueueReportsOnce()
    {
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            userSpotType: typeof(OneWayLeaveUserSpot)
        );
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            var source = await runtime.CreateAsync<OneWayLeaveUserSpot>();
            var activation = runtime
                .GetSpotNodeRuntime("entry")
                .Spots.Single(spot => spot.SpotId == source.Spot.SpotId);
            var probe = Assert.IsType<OneWayLeaveUserSpot>(activation.Spot).Probe;
            Assert.IsType<ZLinkActorJoinResult.Accepted>(
                await runtime.JoinActorAsync(source.Spot.SpotId, actor, ZLinkMessage.Empty)
            );
            await activation.DisposeAsync();

            var failures = new AuditRuntimeFailureReporter();
            runtime.ErrorSink.UnhandledCallbackException += failures.ReportHandlerException;
            await activation.SubmitMigratedActorLeftAsync(actor);

            Assert.False(probe.Started.Task.IsCompleted);
            var failure = Assert.IsType<ZLinkFrameworkException>(Assert.Single(failures.Failures));
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, failure.Kind);
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task CommittedSourceLeave_DoesNotBlockJoinAndReportsFailureOnce(
        bool entrySource,
        bool deferred
    )
    {
        var (runtime, actorRef) = await CreateStartedRuntimeAsync(
            new CapturingSpotNode(),
            entrySpotType: entrySource ? typeof(OneWayLeaveEntrySpot) : null,
            userSpotType: typeof(OneWayLeaveUserSpot)
        );
        OneWayLeaveProbe? probe = null;
        Zlink.Framework.Runtime.Spots.ZLinkSpotActivation? sourceActivation = null;
        Task<ZLinkActorJoinResult>? join = null;
        var reportCount = 0;
        try
        {
            var actor = RegisterProbeActor(runtime, actorRef);
            if (entrySource)
                probe = Assert
                    .IsType<OneWayLeaveEntrySpot>(
                        runtime.GetSpotNodeRuntime("entry").EntrySpotActivation!.EntrySpot
                    )
                    .Probe;
            else
            {
                var source = await runtime.CreateAsync<OneWayLeaveUserSpot>();
                Assert.IsType<ZLinkActorJoinResult.Accepted>(
                    await runtime.JoinActorAsync(source.Spot.SpotId, actor, ZLinkMessage.Empty)
                );
                sourceActivation = runtime
                    .GetSpotNodeRuntime("entry")
                    .Spots.Single(activation => activation.SpotId == source.Spot.SpotId);
                probe = Assert.IsType<OneWayLeaveUserSpot>(sourceActivation.Spot).Probe;
            }
            var failure = new TaskCompletionSource<Exception>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            runtime.ErrorSink.UnhandledCallbackException += exception =>
            {
                Interlocked.Increment(ref reportCount);
                failure.TrySetResult(exception);
            };
            var target = await runtime.CreateAsync<OneWayLeaveUserSpot>();
            if (deferred)
            {
                using (var handler = ZLinkDeferredActorJoinHandlerScope.Open())
                {
                    actor.Context.JoinSpot(target.Spot.SpotId, ZLinkMessage.Empty).Defer();
                    handler.Complete();
                }
                Assert.IsType<ZLinkActorJoinCompletion.Accepted>(
                    await actor.JoinCompletion.Task.WaitAsync(TimeSpan.FromSeconds(5))
                );
            }
            else
            {
                join = runtime
                    .JoinActorAsync(target.Spot.SpotId, actor, ZLinkMessage.Empty)
                    .AsTask();
                Assert.IsType<ZLinkActorJoinResult.Accepted>(
                    await join.WaitAsync(TimeSpan.FromSeconds(5))
                );
            }
            if (sourceActivation is not null)
                Assert.Equal(0, sourceActivation.JoinedActorCount);
            Assert.Equal(target.Spot.SpotId, actor.Context.SpotId);
            await probe.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(probe.Release.Task.IsCompleted);
            Assert.IsType<ZLinkActorJoinResult.Accepted>(
                await runtime
                    .JoinActorAsync(target.Spot.SpotId, actor, ZLinkMessage.Empty)
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(5))
            );
            probe.Release.SetResult();
            Assert.Same(probe.Failure, await failure.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        }
        finally
        {
            probe?.Release.TrySetResult();
            if (join is not null)
                await join.WaitAsync(TimeSpan.FromSeconds(5));
            await runtime.StopAsync(CancellationToken.None);
        }
        Assert.Equal(1, probe!.Calls);
        Assert.Equal(1, reportCount);
    }

    private sealed class OneWayLeaveProbe
    {
        public TaskCompletionSource Started { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public Exception Failure { get; } = new InvalidOperationException("Source leave failure.");
        public int Calls { get; private set; }

        public async ValueTask InvokeAsync(CancellationToken cancellationToken)
        {
            Calls++;
            Started.TrySetResult();
            await Release.Task.WaitAsync(cancellationToken);
            throw Failure;
        }
    }

    private sealed class OneWayLeaveUserSpot(IZLinkSpotContext context) : IZLinkSpot<ProbeActor>
    {
        public IZLinkSpotContext Context { get; } = context;
        public OneWayLeaveProbe Probe { get; } = new();
        public Exception? ClosingFailure { get; init; }
        public Task ClosingRelease { get; init; } = Task.CompletedTask;
        public TaskCompletionSource<ZLinkSpotCloseReason> ClosingInvoked { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async ValueTask OnClosingAsync(
            ZLinkSpotClosingContext closing,
            CancellationToken cancellationToken
        )
        {
            ClosingInvoked.SetResult(closing.Reason);
            await ClosingRelease.WaitAsync(cancellationToken);
            if (ClosingFailure is { } failure)
                throw failure;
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
            Probe.InvokeAsync(cancellationToken);
    }

    private sealed class OneWayLeaveEntrySpot(IZLinkEntrySpotContext context)
        : IZLinkEntrySpot<ProbeActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;
        public OneWayLeaveProbe Probe { get; } = new();

        public ValueTask<ZLinkActorCreateResponse> OnCreateActorAsync(
            ProbeActor actor,
            ZLinkMessage request,
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(ZLinkActorCreateResponse.Accept());

        public ValueTask OnJoinedActorAsync(
            ProbeActor actor,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(ProbeActor actor, CancellationToken cancellationToken) =>
            Probe.InvokeAsync(cancellationToken);
    }
}
