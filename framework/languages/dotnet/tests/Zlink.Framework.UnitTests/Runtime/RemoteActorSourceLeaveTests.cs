using Microsoft.Extensions.DependencyInjection;
using Xunit.Abstractions;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class RemoteActorSourceLeaveTests(ITestOutputHelper output)
{
    [Fact]
    public async Task Disconnect_before_source_leave_submission_preserves_accepted_join()
    {
        var trace = new RelocationBehaviorTrace();
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        var store = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace);
        var roots = new SynchronizedRelocationStore();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: false
        );
        var actorId = $"source-leave-{Guid.NewGuid():N}";
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        Assert.Equal(source.LocalNodeRid, created.Actor.NodeRid);

        var probe = new CanonicalRelocationTransportProbe(trace);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: true,
            canonicalTransportProbe: probe
        );
        var spot = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate($"source-leave-spot-{Guid.NewGuid():N}", RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, spot.Spot.NodeRid);

        var failures = new AuditRuntimeFailureReporter();
        target.Runtime.ErrorSink.UnhandledCallbackException += failures.ReportHandlerException;
        var workerPaused = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var releaseWorker = new ManualResetEventSlim();
        Task? pause = null;
        var sourceLeaveReached = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var allowSourceLeave = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        probe.BeforeSourceLeaveSubmission = async node =>
        {
            var physicalSource = node.RequireDirectPeer(source.LocalNodeRid).PhysicalRoutingId;
            pause = Task.Factory.StartNew(
                () =>
                {
                    workerPaused.SetResult();
                    releaseWorker.Wait();
                },
                CancellationToken.None,
                TaskCreationOptions.None,
                node._routedSubmitScheduler.ExclusiveScheduler
            );
            await workerPaused.Task.WaitAsync(TimeSpan.FromSeconds(5));
            sourceLeaveReached.SetResult();
            await allowSourceLeave.Task;
            var socket = node._socket!;
            Assert.Contains(socket.RoutesSnapshot(), route => route.RoutingId == physicalSource);
            socket.DisconnectRid(physicalSource);
            using var disconnected = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (socket.RoutesSnapshot().Any(route => route.RoutingId == physicalSource))
                await Task.Delay(1, disconnected.Token);
        };

        var begin = source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(spot.Spot.SpotId))
            .Async<BehaviorAck>()
            .AsTask();
        try
        {
            await sourceLeaveReached.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Empty(failures.Failures);
            Assert.DoesNotContain("publicJoinCompleted", trace.Events);
            allowSourceLeave.SetResult();
        }
        finally
        {
            allowSourceLeave.TrySetResult();
            releaseWorker.Set();
            if (pause is not null)
                await pause;
        }
        _ = await begin;
        await trace.WaitAsync("publicJoinCompleted");
        var completion = Assert.Single(trace.JoinCompletions);
        Assert.Equal("target", completion.Node);
        Assert.IsType<ZLinkActorJoinCompletion.Accepted>(completion.Completion);

        var failure = Assert.IsType<ZlinkSubmitException>(Assert.Single(failures.Failures));
        Assert.Equal(ZlinkSubmitException.ErrorCode.NotConnected, failure.Result);
        output.WriteLine($"Source-leave acceptance failed once: {failure.Result}.");
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task MissingSourceLeaveDoesNotRetainCommittedJoin(bool lifecycleFails)
    {
        var sourceClock = new SourceLeaveRetentionClock();
        using var canceledSubmission = new CancellationTokenSource();
        canceledSubmission.Cancel();
        var lifecycleFailure = new InvalidOperationException("Target OnJoinedActor failed.");
        var trace = new RelocationBehaviorTrace
        {
            ExpectedJoinAccepted = lifecycleFails ? null : true,
        };
        if (lifecycleFails)
            trace.OnTargetJoined = _ => ValueTask.FromException(lifecycleFailure);
        trace.ReleaseJoinHandler.SetResult();
        trace.ReleaseSourceLeave.SetResult();
        trace.ReleaseTargetLifecycle.SetResult();
        var store = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace);
        var roots = new SynchronizedRelocationStore();
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            store,
            roots,
            registerTargetSpot: false,
            timeProvider: sourceClock
        );
        sourceClock.Retention =
            source.Runtime.Registration.Locations.Options.MessageFollowDuration
            + source.Runtime.Registration.DefaultRequestTimeout;
        var actorId = $"missing-source-leave-{Guid.NewGuid():N}";
        Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        var sourceState = source.Runtime.GetOrCreateActorState(actorId);

        var probe = new CanonicalRelocationTransportProbe(trace, holdTargetReady: true)
        {
            BeforeSourceLeaveSubmission = _ => Task.FromCanceled(canceledSubmission.Token),
        };
        probe.ReleaseTargetReadySend.SetResult();
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            store,
            roots,
            registerTargetSpot: true,
            canonicalTransportProbe: probe
        );
        var failures = new AuditRuntimeFailureReporter();
        target.Runtime.ErrorSink.UnhandledCallbackException += failures.ReportHandlerException;
        var spot = await target
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(
                $"missing-source-leave-spot-{Guid.NewGuid():N}",
                RelocationBehaviorHost.SpotType
            )
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        _ = await source
            .Services.GetRequiredService<IZLinkActorClient>()
            .RequestToActor(actorId, new BeginBehaviorJoin(spot.Spot.SpotId))
            .Async<BehaviorAck>();
        using var testDeadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        Assert.Null(await probe.TargetCutoverFailure.Task.WaitAsync(testDeadline.Token));
        await probe.TargetCutoverCompleted.Task.WaitAsync(testDeadline.Token);
        Assert.Equal(1, trace.TargetLifecycleAttemptCount);
        if (!lifecycleFails)
        {
            await trace.WaitAsync("publicJoinCompleted");
            var completion = Assert.Single(trace.JoinCompletions);
            Assert.Equal("target", completion.Node);
            Assert.IsType<ZLinkActorJoinCompletion.Accepted>(completion.Completion);
            var failure = Assert.IsAssignableFrom<OperationCanceledException>(
                Assert.Single(failures.Failures)
            );
            Assert.Equal(canceledSubmission.Token, failure.CancellationToken);
        }
        Assert.False(probe.SourceLeaveSubmitted.Task.IsCompleted);
        Assert.DoesNotContain("sourceMembershipLeaveStarted", trace.Events);

        var registry = source.Runtime._actorSessionManager._actorSessions;
        using var poll = new PeriodicTimer(TimeSpan.FromMilliseconds(10));
        while (sourceState.Actor is not null)
            await poll.WaitForNextTickAsync(testDeadline.Token);
        Assert.True(sourceClock.ControlledTimers.HasTimerDueIn(sourceClock.Retention));
        Assert.Equal(1, await registry.CountSourceMembershipNoticesAsync());

        sourceClock.ControlledTimers.Advance(sourceClock.Retention);
        Assert.Equal(0, await registry.CountSourceMembershipNoticesAsync());
    }

    private sealed class SourceLeaveRetentionClock : TimeProvider
    {
        internal ControllableTimeProvider ControlledTimers { get; } = new();
        internal TimeSpan Retention { get; set; }

        public override ITimer CreateTimer(
            TimerCallback callback,
            object? state,
            TimeSpan dueTime,
            TimeSpan period
        ) =>
            dueTime == Retention && period == Timeout.InfiniteTimeSpan
                ? ControlledTimers.CreateTimer(callback, state, dueTime, period)
                : TimeProvider.System.CreateTimer(callback, state, dueTime, period);
    }
}
