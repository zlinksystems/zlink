using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests;

public sealed partial class LocationRuntimeTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GenerationShutdown_Waits_For_Discarded_Actor_Destroy(bool force)
    {
        const string actorId = "shutdown-discard";
        var time = new ControllableTimeProvider();
        var store = new OutageLeaseStore(new ZLinkInMemoryLocationStore(time));
        await using var host = await DiscardedAuthorityHost.Start(store, time);
        var runtime = host.Runtime;
        var locations = host.Locations;
        await host
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate(actorId, "outage-actor")
            .InMesh("discarded-authority")
            .Async();
        Assert.True(runtime.TryGetActorState(actorId, out var actor));
        var nativeActor = Assert.IsType<ZLinkBackendActorRef>(actor.NativeActorRef);
        var node = Assert.IsAssignableFrom<IZLinkBackendLocalActorAuthorityReader>(
            runtime.GetSpotNodeRuntime("discarded-authority").Node
        );
        Assert.True(node.TryGetLocalActorAuthority(nativeActor, out _, out _));

        var errors = new ConcurrentQueue<Exception>();
        runtime.ErrorSink.UnhandledCallbackException += errors.Enqueue;
        var shutdownToken = runtime.ShutdownToken;
        var closing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var closingRegistration = shutdownToken.Register(() => closing.TrySetResult());
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var discard = locations.DiscardExecutionsAsync!;
        var actorDestroyedWhileOpen = false;
        locations.DiscardExecutionsAsync = async executions =>
        {
            entered.TrySetResult();
            await release.Task;
            await discard(executions);
            actorDestroyedWhileOpen =
                !shutdownToken.IsCancellationRequested
                && !node.TryGetLocalActorAuthority(nativeActor, out _, out _);
        };

        Task stopping;
        Task discarding;
        bool closedWhileHeld;
        bool stoppedWhileHeld;
        try
        {
            store.Stale = true;
            Assert.False(await locations.RenewOwnerLeaseOnceAsync());
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            discarding = runtime.DiscardLocationExecutionAsync(actor).AsTask();
            stopping = (
                force
                    ? runtime.ForceStopAsync(CancellationToken.None)
                    : runtime.StopAsync(CancellationToken.None)
            ).AsTask();
            // Component shutdown signals its token before starting SpotNode disposal.
            await Task.WhenAny(closing.Task, stopping, Task.Delay(TimeSpan.FromSeconds(1)));
            closedWhileHeld = shutdownToken.IsCancellationRequested;
            stoppedWhileHeld = stopping.IsCompleted;
        }
        finally
        {
            release.TrySetResult();
        }

        var failure = await Record.ExceptionAsync(() =>
            Task.WhenAll(discarding, stopping).WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.False(
            closedWhileHeld,
            "Generation started closing transport while discard was held."
        );
        Assert.False(stoppedWhileHeld, "Generation stopped while discard was held.");
        Assert.Null(failure);
        Assert.True(actorDestroyedWhileOpen, "Discard did not destroy the Actor before shutdown.");
        Assert.Empty(errors);
    }

#if DEBUG
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task GenerationShutdown_Completes_Actor_Discard_After_Drain_Snapshot(bool force)
    {
        const string actorId = "late-shutdown-discard";
        var timeout = TimeSpan.FromSeconds(5);
        using var flow = Environment.GetEnvironmentVariable("ZLINK_RELOCATION_TEST_FLOW_PATH")
            is { } path
            ? new TestHostMessageFlowListener($"{path}.late-discard-{force}.log")
            : null;
        var time = new ControllableTimeProvider();
        var store = new OutageLeaseStore(new ZLinkInMemoryLocationStore(time));
        await using var host = await DiscardedAuthorityHost.Start(
            store,
            time,
            spots: false,
            trace: flow is not null
        );
        var runtime = host.Runtime;
        var locations = host.Locations;
        await host
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate(actorId, "outage-actor")
            .InMesh("discarded-authority")
            .Async();

        ZLinkStateLane? registryLane = null;
        ZLinkStateLane.WorkObserver.Value = (_, lane) => registryLane = lane;
        Assert.True(runtime.TryGetActorState(actorId, out var actor));
        ZLinkStateLane.WorkObserver.Value = null;
        Assert.NotNull(registryLane);
        Assert.NotNull(actor.NativeActorRef);

        var errors = new ConcurrentQueue<Exception>();
        runtime.ErrorSink.UnhandledCallbackException += errors.Enqueue;
        // ForceStop disposes the sink before resetting the registry. Capture its generation
        // reporter so this test can still observe any late discard failure.
        var report = runtime.ErrorSink.CaptureRuntimeTaskReporter();
        var reported = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        locations.DiscardExecutionFailed = error =>
        {
            report("location-discard", error);
            reported.TrySetResult();
        };
        var releaseDiscard = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var resetting = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseReset = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var discard = locations.DiscardExecutionsAsync!;
        locations.DiscardExecutionsAsync = async executions =>
        {
            Assert.Contains(actor, executions);
            await releaseDiscard.Task.WaitAsync(timeout);
            await discard(executions);
        };

        var shutdownToken = runtime.ShutdownToken;
        Task? discarding = null;
        var stopping = Task.Run(async () =>
        {
            ZLinkStateLane.WorkObserver.Value = (stage, lane) =>
            {
                if (stage == "discard-drain-snapshot")
                {
                    store.Stale = true;
                    Assert.False(
                        locations
                            .RenewOwnerLeaseOnceAsync()
                            .AsTask()
                            .WaitAsync(timeout)
                            .GetAwaiter()
                            .GetResult()
                    );
                    Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, actor.ExecutionStatus);
                    discarding = runtime.DiscardLocationExecutionAsync(actor).AsTask();
                }
                else if (discarding is not null && ReferenceEquals(lane, registryLane))
                {
                    resetting.TrySetResult();
                    releaseReset.Task.WaitAsync(timeout).GetAwaiter().GetResult();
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

        Exception? discardFailure;
        bool actorRemained;
        try
        {
            await resetting.Task.WaitAsync(timeout);
            Assert.Equal(force, shutdownToken.IsCancellationRequested);
            releaseDiscard.TrySetResult();
            discardFailure = await Record.ExceptionAsync(() => discarding!.WaitAsync(timeout));
            actorRemained = runtime.TryGetActorState(actorId, out _);
        }
        finally
        {
            releaseDiscard.TrySetResult();
            releaseReset.TrySetResult();
        }

        var shutdownFailure = await Record.ExceptionAsync(() => stopping.WaitAsync(timeout));
        var locationFailure = await Record.ExceptionAsync(() => locations.StopAsync().AsTask());
        if (discardFailure is not null)
            await reported.Task.WaitAsync(timeout);
        Assert.True(
            !actorRemained && errors.IsEmpty,
            $"Actor remained before registry reset: {actorRemained}. Error sink: {string.Join(Environment.NewLine, errors)}"
        );
        Assert.Null(discardFailure);
        Assert.Null(locationFailure);
        Assert.False(runtime.TryGetActorState(actorId, out _));
        Assert.Null(shutdownFailure);
    }
#endif

#if DEBUG
    [Fact]
    public async Task GenerationShutdown_Completes_Spot_Discard_With_Queued_Request_After_Drain_Snapshot()
    {
        var timeout = TimeSpan.FromSeconds(5);
        using var flow = Environment.GetEnvironmentVariable("ZLINK_RELOCATION_TEST_FLOW_PATH")
            is { } path
            ? new TestHostMessageFlowListener($"{path}.late-spot-discard.log")
            : null;
        var time = new ControllableTimeProvider();
        var repository = new ZLinkInMemoryLocationStore(time);
        var store = new OutageLeaseStore(repository);
        await using var host = await DiscardedAuthorityHost.Start(
            store,
            time,
            trace: flow is not null
        );
        await using var peer = await DiscardedAuthorityHost.Start(
            repository,
            time,
            spots: false,
            trace: flow is not null
        );
        var runtime = host.Runtime;
        var nodeRuntime = runtime.GetSpotNodeRuntime("discarded-authority");
        var node = Assert.IsType<ZLinkBackendSpotNodeWrapper>(nodeRuntime.Node);
        var spot = await CreateDiscardRequestSpotAsync(host);
        var queued = await QueueDiscardRequestAsync(spot, node, peer, timeout);

        var submissions = 0;
        node.NativeNode.NativeTerminalReplySubmitOverride = (_, _) =>
        {
            Interlocked.Increment(ref submissions);
            return null;
        };
        var errors = new ConcurrentQueue<Exception>();
        runtime.ErrorSink.UnhandledCallbackException += errors.Enqueue;
        var report = runtime.ErrorSink.CaptureRuntimeTaskReporter();
        host.Locations.DiscardExecutionFailed = error => report("location-discard", error);

        var releaseIngress = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var ingressHeld = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var ingress = spot
            ._serial.RunIngressAsync(async () =>
            {
                ingressHeld.TrySetResult();
                await releaseIngress.Task.WaitAsync(timeout);
            })
            .AsTask();

        ZLinkStateLane? registryLane = null;
        ZLinkStateLane.WorkObserver.Value = (_, lane) => registryLane = lane;
        _ = runtime.TryGetActorState("unused", out _);
        ZLinkStateLane.WorkObserver.Value = null;
        Assert.NotNull(registryLane);

        var resetting = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseReset = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var shutdown = runtime.ShutdownToken;
        var forceStop = runtime.ForceStopToken;
        Task? discarding = null;
        await ingressHeld.Task.WaitAsync(timeout);
        var stopping = Task.Run(async () =>
        {
            ZLinkStateLane.WorkObserver.Value = (stage, lane) =>
            {
                if (stage == "discard-drain-snapshot")
                {
                    Assert.False(shutdown.IsCancellationRequested);
                    store.Stale = true;
                    Assert.False(
                        host.Locations.RenewOwnerLeaseOnceAsync()
                            .AsTask()
                            .WaitAsync(timeout)
                            .GetAwaiter()
                            .GetResult()
                    );
                    Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, spot.ExecutionStatus);
                    discarding = runtime.DiscardLocationExecutionAsync(spot).AsTask();
                    Assert.True(SpinWait.SpinUntil(() => nodeRuntime.Spots.Count == 0, timeout));
                }
                else if (discarding is not null && ReferenceEquals(lane, registryLane))
                {
                    resetting.TrySetResult();
                    releaseReset.Task.WaitAsync(timeout).GetAwaiter().GetResult();
                }
            };
            try
            {
                await runtime.ForceStopAsync(CancellationToken.None);
            }
            finally
            {
                ZLinkStateLane.WorkObserver.Value = null;
            }
        });
        try
        {
            await resetting.Task.WaitAsync(timeout);
            Assert.True(forceStop.IsCancellationRequested);
            Assert.True(shutdown.IsCancellationRequested);
            await node.ForceStopAsync(CancellationToken.None).AsTask().WaitAsync(timeout);
            Assert.False(discarding!.IsCompleted);
            Assert.Same(queued, Assert.Single(node.Pump.RegisterSpot(spot.SpotId).Routes));
            releaseIngress.TrySetResult();
            await ingress.WaitAsync(timeout);
            await discarding.WaitAsync(timeout);
        }
        finally
        {
            releaseIngress.TrySetResult();
            releaseReset.TrySetResult();
            await stopping.WaitAsync(timeout);
        }

        Assert.Empty(nodeRuntime.Spots);
        Assert.Equal(0, spot.PendingLocalResourceReleases);
        AssertDiscardRequestFramesReleased(queued);
        Assert.Equal(0, submissions);
        Assert.Empty(errors);
    }
#endif

    [Fact]
    public async Task Spot_Discard_Reports_Reply_Submission_Failure_During_A_Running_Generation()
    {
        var timeout = TimeSpan.FromSeconds(5);
        using var flow = Environment.GetEnvironmentVariable("ZLINK_RELOCATION_TEST_FLOW_PATH")
            is { } path
            ? new TestHostMessageFlowListener($"{path}.running-spot-discard.log")
            : null;
        var time = new ControllableTimeProvider();
        var repository = new ZLinkInMemoryLocationStore(time);
        var store = new OutageLeaseStore(repository);
        await using var host = await DiscardedAuthorityHost.Start(
            store,
            time,
            trace: flow is not null
        );
        await using var peer = await DiscardedAuthorityHost.Start(
            repository,
            time,
            spots: false,
            trace: flow is not null
        );
        var runtime = host.Runtime;
        var nodeRuntime = runtime.GetSpotNodeRuntime("discarded-authority");
        var node = Assert.IsType<ZLinkBackendSpotNodeWrapper>(nodeRuntime.Node);
        var spot = await CreateDiscardRequestSpotAsync(host);
        var queued = await QueueDiscardRequestAsync(spot, node, peer, timeout);

        var submissions = 0;
        node.NativeNode.NativeTerminalReplySubmitOverride = (_, _) =>
        {
            Interlocked.Increment(ref submissions);
            return SubmitResult.Terminated;
        };
        var reported = new TaskCompletionSource<Exception>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        runtime.ErrorSink.UnhandledCallbackException += error => reported.TrySetResult(error);

        store.Stale = true;
        Assert.False(await host.Locations.RenewOwnerLeaseOnceAsync());
        Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, spot.ExecutionStatus);
        Assert.True(runtime.IsStarted);
        Assert.False(runtime.ShutdownToken.IsCancellationRequested);
        await runtime.DiscardLocationExecutionAsync(spot);
        var error = Assert.IsType<ZlinkSubmitException>(await reported.Task.WaitAsync(timeout));
        Assert.Equal(ZlinkSubmitException.ErrorCode.Terminated, error.Result);
        Assert.Equal(1, submissions);
        Assert.Empty(nodeRuntime.Spots);
        AssertDiscardRequestFramesReleased(queued);
    }

    private static async Task<ZLinkSpotActivation> CreateDiscardRequestSpotAsync(
        DiscardedAuthorityHost host
    )
    {
        await host
            .Provider.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("discard-request-spot", "outage-execution")
            .InMesh("discarded-authority")
            .Async();
        return Assert.Single(host.Runtime.GetSpotNodeRuntime("discarded-authority").Spots);
    }

    private static async Task<ZLinkBackendRouteReceived> QueueDiscardRequestAsync(
        ZLinkSpotActivation spot,
        ZLinkBackendSpotNodeWrapper node,
        DiscardedAuthorityHost peer,
        TimeSpan timeout
    )
    {
        var queued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var dispatch = node.Pump.RegisterSpot(spot.SpotId);
        node.Pump.SetDispatchHandler(
            spot.SpotId,
            _ =>
            {
                if (!dispatch.Routes.IsEmpty)
                    queued.TrySetResult();
                return (ValueTask.CompletedTask, null);
            }
        );
        var request = peer
            .Provider.GetRequiredService<IZLinkSpotClient>()
            .RequestToSpot(spot.SpotId, new DiscardRequest("discard"))
            .Timeout(timeout)
            .Async<DiscardRequest>()
            .AsTask();
        var first = await Task.WhenAny(queued.Task, request).WaitAsync(timeout);
        if (ReferenceEquals(first, request))
            await request;
        _ = request.ContinueWith(
            static task => _ = task.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default
        );
        var route = Assert.Single(dispatch.Routes);
        Assert.True(route.CanReply);
        Assert.Equal(
            peer.Runtime.GetSpotNodeRuntime("discarded-authority").Node.RoutingId,
            route.SourceNodeRid
        );
        return route;
    }

    private sealed record DiscardRequest(string Value);

    private static void AssertDiscardRequestFramesReleased(ZLinkBackendRouteReceived route)
    {
        Assert.NotEmpty(route.Parts);
        foreach (var part in route.Parts)
            Assert.True(MessageTestAssertions.IsDisposed(part));
    }

    [Fact]
    public async Task Actor_Discard_Fails_When_Transport_Is_Closed_During_A_Running_Generation()
    {
        const string actorId = "running-discard";
        var time = new ControllableTimeProvider();
        var store = new OutageLeaseStore(new ZLinkInMemoryLocationStore(time));
        await using var host = await DiscardedAuthorityHost.Start(store, time, spots: false);
        var runtime = host.Runtime;
        await host
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate(actorId, "outage-actor")
            .InMesh("discarded-authority")
            .Async();
        Assert.True(runtime.TryGetActorState(actorId, out var actor));
        Assert.NotNull(actor.NativeActorRef);

        var reported = new TaskCompletionSource<Exception>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        runtime.ErrorSink.UnhandledCallbackException += error => reported.TrySetResult(error);
        await runtime
            .GetSpotNodeRuntime("discarded-authority")
            .Node.ForceStopAsync(CancellationToken.None);
        Assert.True(runtime.IsStarted);
        Assert.False(runtime.ShutdownToken.IsCancellationRequested);
        var discardFailure = await Record.ExceptionAsync(() =>
            runtime.DiscardLocationExecutionAsync(actor).AsTask()
        );
        // The failed step does not keep the steps after it from running.
        Assert.False(runtime.TryGetActorState(actorId, out _));
        var sinkError = await reported.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var shutdownFailure = await Record.ExceptionAsync(() =>
            runtime.ForceStopAsync(CancellationToken.None).AsTask()
        );
        var locationFailure = await Record.ExceptionAsync(() =>
            host.Locations.StopAsync().AsTask()
        );

        var error = Assert.IsType<ZLinkFrameworkException>(discardFailure);
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, error.Kind);
        Assert.Same(
            error,
            Assert.Single(Assert.IsType<AggregateException>(sinkError).InnerExceptions)
        );
        Assert.NotNull(shutdownFailure);
        Assert.NotNull(locationFailure);
    }

    [Theory]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task DiscardedAuthority_Cleans_Before_Another_Host_GetOrCreate(
        bool outage,
        bool expired
    )
    {
        var time = new ControllableTimeProvider();
        var store = new ZLinkProviderLocationRepository(
            new ZLinkInMemoryProviderLocationStore(time),
            time
        );
        var flaky = new OutageLeaseStore(store);
        await using var first = await DiscardedAuthorityHost.Start(flaky, time);
        var locations = first.Locations;
        var renewal = new OwnerLeaseRenewalProbe(locations);
        await first
            .Provider.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("discarded-spot", "outage-execution")
            .InMesh("discarded-authority")
            .Async();
        await first
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate("discarded-actor", "outage-actor")
            .InMesh("discarded-authority")
            .Async();
        var spot = Assert.Single(first.Runtime.GetSpotNodeRuntime("discarded-authority").Spots);
        Assert.True(first.Runtime.TryGetActorState("discarded-actor", out var actor));
        var spotKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("discarded-spot");
        var actorKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey("discarded-actor");
        Assert.True(
            (
                await spot.JoinActorAsync(actor.Actor!, ZLinkMessage.Empty, CancellationToken.None)
            ).Accepted
        );
        Assert.True(spot.ContainsActor("discarded-actor"));
        var oldSpot = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(spotKey))
            .Snapshot;
        var oldActor = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(actorKey))
            .Snapshot;
        time.AdvanceMonotonic(TimeSpan.FromSeconds(1));
        if (outage)
        {
            flaky.Fail = true;
            Assert.False(await locations.RenewOwnerLeaseOnceAsync());
            var episode = locations.GetHealthSnapshot().StoreOutage!;
            var remaining = episode.Lifetime - time.GetElapsedTime(episode.LeaseOperationStartedAt);
            var beforeDiscard = flaky.DiscardedCleanupCalls;
            renewal.Arm();
            if (expired)
                time.Advance(remaining);
            else
                time.AdvanceMonotonic(remaining);
            Assert.Equal(beforeDiscard, flaky.DiscardedCleanupCalls);
            // The heartbeat operation this advance started ends before the test submits renewals.
            await renewal.SettledAsync();
        }
        else
        {
            time.AdvanceMonotonicWithoutTimers(TimeSpan.FromSeconds(40));
            flaky.Stale = true;
            Assert.False(await locations.RenewOwnerLeaseOnceAsync());
            flaky.Stale = false;
            await store.ReleaseOwnerLeaseAsync(locations.OwnerToken);
        }
        Assert.True(spot.IsDisposed);
        Assert.True(actor.ContextInvalidated);
        await first.Runtime.DiscardLocationExecutionAsync(spot);
        await first.Runtime.DiscardLocationExecutionAsync(actor);
        flaky.Fail = false;
        Assert.True(await locations.RenewOwnerLeaseOnceAsync());
        if (expired)
        {
            Assert.IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(actorKey));
            Assert.IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(spotKey));
            time.AdvanceMonotonicWithoutTimers(TimeSpan.FromSeconds(15) - TimeSpan.FromTicks(1));
            Assert.True(await locations.RenewOwnerLeaseOnceAsync());
            Assert.IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(actorKey));
            Assert.IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(spotKey));
            time.AdvanceMonotonicWithoutTimers(TimeSpan.FromTicks(1));
            Assert.True(await locations.RenewOwnerLeaseOnceAsync());
        }
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(await store.ReadAuthorityAsync(actorKey));
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(await store.ReadAuthorityAsync(spotKey));
        var capacity = Assert
            .Single(await store.ListAllMeshNodesAsync("discarded-authority"))
            .Capacity;
        Assert.Equal(0, capacity.Actors.Active);
        Assert.Equal(0, capacity.Spots.Active);
        Assert.False(spot.ContainsActor("discarded-actor"));
        Assert.Null(actor.Actor);
        Assert.Empty(first.Runtime.GetSpotNodeRuntime("discarded-authority").Spots);
        await first.Runtime.ForceStopAsync(CancellationToken.None);
        await first.Locations.StopAsync();
        await using var second = await DiscardedAuthorityHost.Start(store, time);
        await second
            .Provider.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("discarded-spot", "outage-execution")
            .InMesh("discarded-authority")
            .Async();
        await second
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate("discarded-actor", "outage-actor")
            .InMesh("discarded-authority")
            .Async();
        var newSpot = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(spotKey))
            .Snapshot;
        var newActor = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(actorKey))
            .Snapshot;
        Assert.NotEqual(oldSpot.ObjectGeneration, newSpot.ObjectGeneration);
        Assert.NotEqual(oldActor.ObjectGeneration, newActor.ObjectGeneration);
        Assert.Equal(second.Locations.OwnerId, newActor.OwnerId);
        Assert.Equal(1, second.Probe.FactoryCalls);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DiscardedAuthority_Preserves_Another_Incarnation(bool provider)
    {
        var time = new ControllableTimeProvider();
        IZLinkLocationRepository store = provider
            ? new ZLinkProviderLocationRepository(
                new ZLinkInMemoryProviderLocationStore(time),
                time
            )
            : new ZLinkInMemoryLocationStore(time);
        await using var host = await DiscardedAuthorityHost.Start(store, time);
        await host
            .Provider.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("successor", "outage-execution")
            .InMesh("discarded-authority")
            .Async();
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("successor");
        var old = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
            .Snapshot;
        var replacement = Assert
            .IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                await store.CompareExchangeAuthorityAsync(
                    key,
                    old.StoreVersion,
                    new ZLinkAuthorityMutation.Put(
                        old.Payload,
                        ZLinkAuthorityGenerationTransition.Reincarnate,
                        null,
                        null
                    )
                )
            )
            .Snapshot;
        Assert.True(
            await store.CleanupDiscardedAuthorityAsync(key, old, host.Locations.OwnerToken)
        );
        var current = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
            .Snapshot;
        Assert.Equal(replacement.StoreVersion, current.StoreVersion);
        Assert.NotEqual(old.ObjectGeneration, current.ObjectGeneration);
        await host.Runtime.DiscardLocationExecutionAsync(
            Assert.Single(host.Runtime.GetSpotNodeRuntime("discarded-authority").Spots)
        );
        Assert.True(await host.Locations.RenewOwnerLeaseOnceAsync());
        Assert.Equal(
            replacement.StoreVersion,
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
                .Snapshot.StoreVersion
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DiscardedAuthority_Spot_Keeps_Remote_Member(bool provider)
    {
        var time = new ControllableTimeProvider();
        IZLinkLocationRepository store = provider
            ? new ZLinkProviderLocationRepository(
                new ZLinkInMemoryProviderLocationStore(time),
                time
            )
            : new ZLinkInMemoryLocationStore(time);
        await using var remote = await DiscardedAuthorityHost.Start(store, time, spots: false);
        await remote
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate("remote-member", "outage-actor")
            .InMesh("discarded-authority")
            .Async();
        await using var first = await DiscardedAuthorityHost.Start(store, time);
        await first
            .Provider.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("remote-member-spot", "outage-execution")
            .InMesh("discarded-authority")
            .Async();
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("remote-member-spot");
        var spot = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
            .Snapshot;
        Assert.Equal(first.Locations.OwnerId, spot.OwnerId);
        var actorKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey("remote-member");
        var actor = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(actorKey))
            .Snapshot;
        Assert.True(ZLinkActorAuthorityPayloadCodec.TryDecode(actor.Payload.Span, out var payload));
        var memberPayload = ZLinkActorAuthorityPayloadCodec.Encode(
            payload with
            {
                CurrentSpotKind = ZLinkSpotKind.User,
                CurrentSpotId = "remote-member-spot",
                CurrentSpotGeneration = spot.ObjectGeneration,
            }
        );
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await store.CompareExchangeAuthorityAsync(
                actorKey,
                actor.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    memberPayload,
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                )
            )
        );
        Assert.False(
            await store.CleanupDiscardedAuthorityAsync(key, spot, first.Locations.OwnerToken)
        );
        Assert.IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key));
        var member = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(actorKey))
            .Snapshot;
        Assert.Equal(remote.Locations.OwnerId, member.OwnerId);
        Assert.True(
            await store.CleanupDiscardedAuthorityAsync(
                actorKey,
                member,
                remote.Locations.OwnerToken
            )
        );
        Assert.True(
            await store.CleanupDiscardedAuthorityAsync(key, spot, first.Locations.OwnerToken)
        );
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(await store.ReadAuthorityAsync(key));
    }

    [Fact]
    public async Task DiscardedAuthority_Spot_Membership_Snapshot_Reads_Only_Actor_Authorities()
    {
        var time = new ControllableTimeProvider();
        var raw = new DiscardedAuthorityProvider(new ZLinkInMemoryProviderLocationStore(time));
        var store = new ZLinkProviderLocationRepository(raw, time);
        await using var host = await DiscardedAuthorityHost.Start(store, time);
        var spots = host.Provider.GetRequiredService<IZLinkSpotManager>();
        foreach (var id in new[] { "prefix-spot", "unrelated-spot" })
            await spots.GetOrCreate(id, "outage-execution").InMesh("discarded-authority").Async();
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("prefix-spot");
        var spot = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
            .Snapshot;
        raw.ScanPrefixes.Clear();
        Assert.True(
            await store.CleanupDiscardedAuthorityAsync(key, spot, host.Locations.OwnerToken)
        );
        var authorityScans = raw
            .ScanPrefixes.Where(prefix =>
                prefix.StartsWith("authority\0", StringComparison.Ordinal)
            )
            .ToArray();
        Assert.NotEmpty(authorityScans);
        Assert.All(authorityScans, prefix => Assert.Equal("authority\0actor\0", prefix));
    }

    [Fact]
    public async Task DiscardedAuthority_Spot_ScanFailure_And_Expired_Snapshot_Do_Not_Mean_Empty()
    {
        var time = new ControllableTimeProvider();
        var raw = new DiscardedAuthorityProvider(new ZLinkInMemoryProviderLocationStore(time));
        var store = new ZLinkProviderLocationRepository(raw, time);
        await using var host = await DiscardedAuthorityHost.Start(store, time);
        await host
            .Provider.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("scan-spot", "outage-execution")
            .InMesh("discarded-authority")
            .Async();
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("scan-spot");
        var spot = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
            .Snapshot;
        raw.FailScan = true;
        await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            store.CleanupDiscardedAuthorityAsync(key, spot, host.Locations.OwnerToken).AsTask()
        );
        Assert.IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key));
        raw.FailScan = false;
        raw.ExpireScanOnce = true;
        var scans = raw.Scans;
        Assert.True(
            await store.CleanupDiscardedAuthorityAsync(key, spot, host.Locations.OwnerToken)
        );
        Assert.True(raw.Scans >= scans + 2);
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(await store.ReadAuthorityAsync(key));
    }

    [Fact]
    public async Task FailedIsolatedSpotRetryPreservesNonisolatedMemberSnapshot()
    {
        var time = new ControllableTimeProvider();
        var backing = new ZLinkInMemoryProviderLocationStore(time);
        var store = new ZLinkProviderLocationRepository(backing, time);
        await using var host = await DiscardedAuthorityHost.Start(store, time);
        var locations = host.Locations;
        await host
            .Provider.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("retry-parent", "outage-execution")
            .InMesh("discarded-authority")
            .Async();
        await host
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate("retry-member", "outage-actor")
            .InMesh("discarded-authority")
            .Async();
        var spot = Assert.Single(host.Runtime.GetSpotNodeRuntime("discarded-authority").Spots);
        Assert.True(host.Runtime.TryGetActorState("retry-member", out var actor));
        Assert.True(
            (
                await spot.JoinActorAsync(actor.Actor!, ZLinkMessage.Empty, CancellationToken.None)
            ).Accepted
        );

        locations.CaptureExecutions = () => new HashSet<object> { spot, actor };
        var memberSnapshots = 0;
        locations.ReadPreservedAuthorityAsync = execution =>
        {
            if (ReferenceEquals(execution, actor))
                Interlocked.Increment(ref memberSnapshots);
            return ValueTask.FromResult<ZLinkAuthoritySnapshot?>(null);
        };
        var disposeCalls = 0;
        locations.DiscardExecutionsAsync = _ =>
            Interlocked.Increment(ref disposeCalls) == 1
                ? ValueTask.FromException(new IOException("first local disposal fails"))
                : ValueTask.CompletedTask;

        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("retry-parent");
        var rawKey = ZLinkProviderLocationRepository.AuthorityMetaKey(key);
        var originalAuthority = Assert
            .IsType<ZLinkStoreReadResult.Found>(await backing.ReadAsync(rawKey))
            .Value;
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await backing.WriteAsync(
                new([], [new ZLinkStoreMutation.Put(rawKey, "{"u8.ToArray(), null)])
            )
        );
        var isolated = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            store.ReadTypedAuthorityAsync(key).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, isolated.Kind);

        Assert.False(await locations.RenewOwnerLeaseOnceAsync());
        Assert.True(await locations.RenewOwnerLeaseOnceAsync());
        Assert.Equal(2, Volatile.Read(ref disposeCalls));
        await locations.DrainDiscardedLocalExecutionsAsync(CancellationToken.None);
        // Restore the parent so teardown cannot retry the same corrupt authority.
        var corruptAuthority = Assert
            .IsType<ZLinkStoreReadResult.Found>(await backing.ReadAsync(rawKey))
            .Value;
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await backing.WriteAsync(
                new(
                    [new ZLinkStoreCondition.Version(rawKey, corruptAuthority.Version)],
                    [
                        new ZLinkStoreMutation.Put(rawKey, originalAuthority.Bytes, null),
                        new ZLinkStoreMutation.Delete(
                            new("authority-isolation\0spot\0retry-parent")
                        ),
                    ]
                )
            )
        );
        Assert.Equal(1, Volatile.Read(ref memberSnapshots));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DiscardedAuthority_Waits_For_Relocation_Settlement(bool provider)
    {
        var time = new ControllableTimeProvider();
        IZLinkLocationRepository store = provider
            ? new ZLinkProviderLocationRepository(
                new ZLinkInMemoryProviderLocationStore(time),
                time
            )
            : new ZLinkInMemoryLocationStore(time);
        await using var host = await DiscardedAuthorityHost.Start(store, time);
        await host
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate("relocating-actor", "outage-actor")
            .InMesh("discarded-authority")
            .Async();
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey("relocating-actor");
        var old = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
            .Snapshot;
        Assert.True(ZLinkActorAuthorityPayloadCodec.TryDecode(old.Payload.Span, out var payload));
        var preparing = await new ZLinkStandaloneActorRelocationPrecommitCoordinator(
            store
        ).BeginPreparingAsync(old, payload, Guid.NewGuid(), 1, CancellationToken.None);
        var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            store.CleanupDiscardedAuthorityAsync(key, old, host.Locations.OwnerToken).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, error.Kind);
        Assert.Equal(
            preparing.StoreVersion,
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
                .Snapshot.StoreVersion
        );
        Assert.Equal(
            1,
            Assert
                .Single(await store.ListAllMeshNodesAsync("discarded-authority"))
                .Capacity.Actors.Active
        );
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await store.CompareExchangeAuthorityAsync(
                key,
                preparing.StoreVersion,
                new ZLinkAuthorityMutation.Restore(old.Payload, host.Locations.OwnerToken)
                {
                    ClearRelocation = true,
                }
            )
        );
        Assert.True(
            await store.CleanupDiscardedAuthorityAsync(key, old, host.Locations.OwnerToken)
        );
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(await store.ReadAuthorityAsync(key));
    }

    [Fact]
    public async Task DiscardedAuthority_Same_Node_Join_Settles_Before_Spot_Cleanup()
    {
        var time = new ControllableTimeProvider();
        var store = new ZLinkProviderLocationRepository(
            new ZLinkInMemoryProviderLocationStore(time),
            time
        );
        var controlled = new OutageLeaseStore(store);
        await using var host = await DiscardedAuthorityHost.Start(controlled, time);
        await host
            .Provider.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("settling-spot", "outage-execution")
            .InMesh("discarded-authority")
            .Async();
        await host
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate("settling-actor", "outage-actor")
            .InMesh("discarded-authority")
            .Async();
        var spot = Assert.Single(host.Runtime.GetSpotNodeRuntime("discarded-authority").Spots);
        Assert.True(host.Runtime.TryGetActorState("settling-actor", out var actor));
        var committed = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        controlled.AfterMembershipCommit = async () =>
        {
            committed.TrySetResult();
            await release.Task;
        };
        var join = spot.JoinActorAsync(actor.Actor!, ZLinkMessage.Empty, CancellationToken.None)
            .AsTask();
        Task? disposal = null;
        try
        {
            await committed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            disposal = host.Runtime.DiscardLocationExecutionAsync(spot).AsTask();
            Assert.False(disposal.IsCompleted);
            Assert.True(
                await host
                    .Locations.RenewOwnerLeaseOnceAsync()
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(0, controlled.DiscardedCleanupCalls);
            Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await store.ReadAuthorityAsync(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("settling-spot")
                )
            );
        }
        finally
        {
            release.TrySetResult();
        }
        try
        {
            await join.WaitAsync(TimeSpan.FromSeconds(5));
        }
        catch (OperationCanceledException) { }
        catch (ZLinkFrameworkException error) when (error.Kind == ZLinkFrameworkErrorKind.NotFound)
        { }
        await disposal!.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Null(actor.Actor);
        Assert.True(
            await host
                .Locations.RenewOwnerLeaseOnceAsync()
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await store.ReadAuthorityAsync(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey("settling-actor")
            )
        );
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await store.ReadAuthorityAsync(
                ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("settling-spot")
            )
        );
    }

    [Fact]
    public async Task DiscardedAuthority_Same_Node_Join_Lost_Reply_Settles_After_Recovery()
    {
        var time = new ControllableTimeProvider();
        var store = new ZLinkProviderLocationRepository(
            new ZLinkInMemoryProviderLocationStore(time),
            time
        );
        var controlled = new OutageLeaseStore(store);
        await using var host = await DiscardedAuthorityHost.Start(controlled, time);
        await host
            .Provider.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate("settling-spot", "outage-execution")
            .InMesh("discarded-authority")
            .Async();
        await host
            .Provider.GetRequiredService<IZLinkActorManager>()
            .GetOrCreate("settling-actor", "outage-actor")
            .InMesh("discarded-authority")
            .Async();
        var spot = Assert.Single(host.Runtime.GetSpotNodeRuntime("discarded-authority").Spots);
        Assert.True(host.Runtime.TryGetActorState("settling-actor", out var actor));
        var committed = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reconfirmed = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var unavailable = false;
        controlled.BeforeAuthorityRead = () =>
        {
            if (unavailable)
            {
                reconfirmed.TrySetResult();
                throw new TimeoutException("Membership confirmation Store unavailable.");
            }
            return ValueTask.CompletedTask;
        };
        controlled.AfterMembershipCommit = async () =>
        {
            committed.TrySetResult();
            await release.Task;
            unavailable = true;
            throw new TimeoutException("Applied membership reply lost.");
        };
        var join = spot.JoinActorAsync(actor.Actor!, ZLinkMessage.Empty, CancellationToken.None)
            .AsTask();
        Task? disposal = null;
        try
        {
            await committed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            disposal = host.Runtime.DiscardLocationExecutionAsync(spot).AsTask();
            Assert.False(disposal.IsCompleted);
            Assert.True(
                await host
                    .Locations.RenewOwnerLeaseOnceAsync()
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(0, controlled.DiscardedCleanupCalls);
            Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await store.ReadAuthorityAsync(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("settling-spot")
                )
            );
        }
        finally
        {
            release.TrySetResult();
        }
        await reconfirmed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(disposal!.IsCompleted);
        Assert.Equal(0, controlled.DiscardedCleanupCalls);
        Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await store.ReadAuthorityAsync(
                ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("settling-spot")
            )
        );
        unavailable = false;
        Assert.True(await host.Locations.RenewOwnerLeaseOnceAsync());
        try
        {
            await join.WaitAsync(TimeSpan.FromSeconds(5));
        }
        catch (OperationCanceledException) { }
        catch (ZLinkFrameworkException error) when (error.Kind == ZLinkFrameworkErrorKind.NotFound)
        { }
        await disposal!.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Null(actor.Actor);
        Assert.True(
            await host
                .Locations.RenewOwnerLeaseOnceAsync()
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5))
        );
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await store.ReadAuthorityAsync(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey("settling-actor")
            )
        );
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await store.ReadAuthorityAsync(
                ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("settling-spot")
            )
        );
    }

    [Fact]
    public async Task DiscardedAuthority_Remote_Join_Settles_Before_Cutover_Arrives()
    {
        var trace = new RelocationBehaviorTrace { ExpectedJoinAccepted = false };
        var transport = new CanonicalRelocationTransportProbe(trace, holdTargetReady: true);
        var provider = new RecordingLocationStore(new ZLinkInMemoryProviderLocationStore(), trace);
        var roots = new SynchronizedRelocationStore();
        var actorId = $"discarded-joining-{Guid.NewGuid():N}";
        var spotId = $"discarded-target-{Guid.NewGuid():N}";
        trace.ActorId = actorId;
        await using var source = await RelocationBehaviorHost.StartAsync(
            "source",
            trace,
            provider,
            roots,
            registerTargetSpot: false,
            canonicalTransportProbe: transport
        );
        var created = Assert.IsType<ZLinkActorCreateResult.Created>(
            await source
                .Services.GetRequiredService<IZLinkActorManager>()
                .GetOrCreate(actorId, RelocationBehaviorHost.ActorType)
                .InMesh(RelocationBehaviorHost.MeshName)
                .Request(new BehaviorCreate(7))
                .Async()
        );
        trace.SourceObjectGeneration = created.Actor.ObjectGeneration;
        trace.SourceNodeRid = created.Actor.NodeRid;
        await provider.ObserveActorAuthorityAsync(actorId);
        await using var target = await RelocationBehaviorHost.StartAsync(
            "target",
            trace,
            provider,
            roots,
            registerTargetSpot: true,
            canonicalTransportProbe: transport
        );
        var createdSpot = await source
            .Services.GetRequiredService<IZLinkSpotManager>()
            .GetOrCreate(spotId, RelocationBehaviorHost.SpotType)
            .InMesh(RelocationBehaviorHost.MeshName)
            .Async();
        Assert.Equal(target.LocalNodeRid, createdSpot.Spot.NodeRid);
        trace.TargetNodeRid = target.LocalNodeRid;
        try
        {
            var join = source
                .Services.GetRequiredService<IZLinkActorClient>()
                .RequestToActor(actorId, new BeginBehaviorJoin(spotId))
                .Async<BehaviorAck>()
                .AsTask();
            await trace.WaitAsync("relocationRequested");
            trace.ReleaseJoinHandler.TrySetResult();
            await join;
            await trace.WaitAsync("targetAdmissionReplied");
            await transport.PrepareCallStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            transport.ReleasePrepareCall.TrySetResult();
            await transport.TargetPreparedBeforeReadySend.Task.WaitAsync(TimeSpan.FromSeconds(5));
            transport.ReleaseTargetReadySend.TrySetResult();
            await transport.ReadyReplyReceived.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await transport.CutoverSendStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var spot = Assert.Single(
                target.Runtime.GetSpotNodeRuntime(RelocationBehaviorHost.MeshName).Spots
            );
            Assert.Contains(
                target.Runtime.StandaloneActorRelocationRuntime._targetAttempts.Values,
                slot => slot.Stage is not null
            );
            await target
                .Runtime.DiscardLocationExecutionAsync(spot)
                .AsTask()
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.DoesNotContain(
                target.Runtime.StandaloneActorRelocationRuntime._targetAttempts.Values,
                slot => slot.Stage is not null
            );
            Assert.True(spot.IsDisposed);
            Assert.False(transport.ReleaseCutoverSend.Task.IsCompleted);
            Assert.True(
                await target
                    .Services.GetRequiredService<ZLinkLocationRuntime>()
                    .RenewOwnerLeaseOnceAsync()
            );
            var store = target.Runtime.Registration.Locations.ResolveStore()!;
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                await store.ReadAuthorityAsync(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
                )
            );
            var actor = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await store.ReadAuthorityAsync(
                        ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
                    )
                )
                .Snapshot;
            Assert.Equal(
                source.Services.GetRequiredService<ZLinkLocationRuntime>().OwnerId,
                actor.OwnerId
            );
            transport.ReleaseCutoverSend.TrySetResult();
            await transport.CutoverSendSubmitted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                await store.ReadAuthorityAsync(
                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId)
                )
            );
        }
        finally
        {
            transport.ReleasePrepareCall.TrySetResult();
            transport.ReleaseTargetReadySend.TrySetResult();
            transport.ReleaseCutoverSend.TrySetResult();
            trace.ReleaseTargetLifecycle.TrySetResult();
            trace.ReleaseSourceLeave.TrySetResult();
            // The discarded target never commits, so the source would settle until the deadline.
            await source.Runtime.ForceStopAsync(CancellationToken.None);
        }
    }

    private sealed class DiscardedAuthorityProvider(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        internal int Scans;
        internal readonly System.Collections.Concurrent.ConcurrentQueue<string> ScanPrefixes =
            new();
        internal bool FailScan;
        internal bool ExpireScanOnce;

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken ct = default
        )
        {
            return inner.ReadAsync(key, ct);
        }

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken ct = default
        )
        {
            return inner.WriteAsync(request, ct);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken ct = default
        )
        {
            Interlocked.Increment(ref Scans);
            ScanPrefixes.Enqueue(request.Prefix);
            if (FailScan)
                throw new InvalidOperationException("Injected membership snapshot failure.");
            if (ExpireScanOnce)
            {
                ExpireScanOnce = false;
                return ValueTask.FromResult<ZLinkStoreScanResult>(
                    new ZLinkStoreScanResult.Expired()
                );
            }
            return inner.ScanAsync(request, ct);
        }
    }

    private sealed class DiscardedAuthoritySpot(
        IZLinkSpotContext context,
        OutageExecutionProbe probe
    ) : IZLinkSpot<OutageExecutionActor>
    {
        public IZLinkSpotContext Context { get; } = context;
        public int Messages;
        public int Ticks;

        public void Configure()
        {
            Context.Handlers.AddPacket<DiscardedAuthoritySpotRequestHandler>();
            Context.Handlers.AddActorPacket<
                DiscardedAuthorityMemberRequestHandler,
                OutageExecutionActor
            >(nameof(String));
        }

        public async ValueTask OnClosingAsync(ZLinkSpotClosingContext closing, CancellationToken ct)
        {
            if (Context.SpotId == "closing")
            {
                probe.ClosingEntered.TrySetResult();
                await probe.ReleaseClosing.Task.WaitAsync(ct);
            }
        }

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken ct
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        public ValueTask OnJoinedActorAsync(OutageExecutionActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(OutageExecutionActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    private sealed class DiscardedAuthorityTick : IZLinkSpotTimerHandler<DiscardedAuthoritySpot>
    {
        public ValueTask HandleAsync(
            DiscardedAuthoritySpot spot,
            ZLinkTimerTick tick,
            CancellationToken ct
        )
        {
            Interlocked.Increment(ref spot.Ticks);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class DiscardedAuthoritySpotRequestHandler
        : IZLinkSpotRequestHandler<DiscardedAuthoritySpot, string, OutageExecutionReply>
    {
        public ValueTask<OutageExecutionReply> HandleAsync(
            DiscardedAuthoritySpot spot,
            IZLinkMessageContext context,
            string request,
            CancellationToken ct
        ) => ValueTask.FromResult(new OutageExecutionReply(++spot.Messages));
    }

    private sealed class PerActorAuthoritySpot(IZLinkSpotContext context)
        : IZLinkSpot<OutageExecutionActor>
    {
        public IZLinkSpotContext Context { get; } = context;

        public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
            string actorId,
            ZLinkMessage request,
            CancellationToken ct
        ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

        public ValueTask OnJoinedActorAsync(OutageExecutionActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(OutageExecutionActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    private sealed class HeldInstanceSpot(
        IZLinkInstanceSpotContext context,
        OutageExecutionProbe probe
    ) : IZLinkInstanceSpot
    {
        internal OutageExecutionProbe Probe => probe;

        public IZLinkInstanceSpotContext Context { get; } = context;

        public void Configure() => Context.Handlers.AddPacket<HeldInstanceHandler>();
    }

    private sealed class HeldInstanceHandler
        : IZLinkSpotRequestHandler<HeldInstanceSpot, string, string>
    {
        internal const string Yield = "yield";

        public async ValueTask<string> HandleAsync(
            HeldInstanceSpot spot,
            IZLinkMessageContext context,
            string request,
            CancellationToken ct
        )
        {
            var turn = ZLinkSerialTurn.Current!;
            var release = spot.Probe.ReleaseFirstMessage.Task;
            spot.Probe.FirstMessageEntered.TrySetResult();
            if (request == Yield)
                await turn.YieldFrameworkCallAsync(
                    _ => new ValueTask(release),
                    CancellationToken.None
                );
            else
                await release;
            spot.Probe.FirstMessageFinished.TrySetResult();
            return request;
        }
    }

    private sealed class DiscardedAuthorityMemberRequestHandler
        : IZLinkSpotActorRequestHandler<
            DiscardedAuthoritySpot,
            OutageExecutionActor,
            string,
            OutageExecutionReply
        >
    {
        public ValueTask<OutageExecutionReply> HandleAsync(
            DiscardedAuthoritySpot spot,
            OutageExecutionActor actor,
            IZLinkMessageContext context,
            string request,
            CancellationToken ct
        ) => ValueTask.FromResult(new OutageExecutionReply(++actor.Messages));
    }

    private sealed class DiscardedAuthorityHost(ServiceProvider provider) : IAsyncDisposable
    {
        internal ServiceProvider Provider => provider;
        internal ZLinkFrameworkRuntime Runtime =>
            provider.GetRequiredService<ZLinkFrameworkRuntime>();
        internal ZLinkLocationRuntime Locations =>
            provider.GetRequiredService<ZLinkLocationRuntime>();
        internal OutageExecutionProbe Probe => provider.GetRequiredService<OutageExecutionProbe>();

        internal static async Task<DiscardedAuthorityHost> Start(
            IZLinkLocationRepository store,
            ControllableTimeProvider time,
            bool spots = true,
            bool trace = false,
            ILoggerProvider? logs = null,
            bool retention = true,
            bool instanceSpots = false,
            bool relocateActors = false,
            bool perActorSpots = false
        )
        {
            var services = new ServiceCollection().AddSingleton(new OutageExecutionProbe());
            if (logs is not null)
                services.AddLogging(logging => logging.AddProvider(logs));
            ZLinkLocationOptions options = null!;
            services.AddZLinkFramework(builder =>
            {
                builder.DisableImplicitHandlerAutoRegistration();
                builder.UseTestLocationStore();
                builder.AddRelocationStore(new InMemoryRelocationStore());
                builder.UseTestTimeProvider(time);
                if (trace)
                    builder.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
                options = builder.ConfigureLocations();
                options.StoreOutageRetention = retention;
                var server = builder
                    .AddRouteMesh("discarded-authority")
                    .Listen("tcp://127.0.0.1:0")
                    .Objects()
                    .Server();
                if (spots)
                    server.AddSpotFactory<DiscardedAuthoritySpot>(
                        "outage-execution",
                        factory => factory.RecreateOnRelocation()
                    );
                if (instanceSpots)
                {
                    server.AddInstanceSpotFactory<RecoveryInstanceSpot>(
                        "recovery-instance",
                        factory => factory.DisableRelocation()
                    );
                    server.AddInstanceSpotFactory<HeldInstanceSpot>(
                        "held-instance",
                        factory => factory.DisableRelocation()
                    );
                }
                if (perActorSpots)
                    server.AddSpotFactory<PerActorAuthoritySpot>(
                        "per-actor-execution",
                        factory =>
                            factory
                                .ExecutionMode(ZLinkUserSpotExecutionMode.PerActor)
                                .RecreateOnRelocation()
                    );
                server.AddEntrySpot<OutageExecutionEntry>();
                server.AddActorFactory<OutageExecutionActor, OutageExecutionActorFactory>(
                    "outage-actor",
                    factory =>
                        _ = relocateActors
                            ? factory.RecreateOnRelocation()
                            : factory.DisableRelocation()
                );
            });
            services.AddSingleton<IZLinkLocationRepository>(store);
            services.AddSingleton(sp => new ZLinkLocationRuntime(options, store, time));
            var result = new DiscardedAuthorityHost(services.BuildServiceProvider());
            result.Provider.GetRequiredService<ZLinkFrameworkRegistration>().Locations._repository =
                store;
            await result
                .Provider.GetServices<IHostedService>()
                .Single(service => service is ZLinkFrameworkHostedService)
                .StartAsync(CancellationToken.None);
            return result;
        }

        public async ValueTask DisposeAsync()
        {
            Probe.ReleaseCreating.TrySetResult();
            Probe.ReleaseClosing.TrySetResult();
            Probe.ReleaseFirstMessage.TrySetResult();
            await Runtime.ForceStopAsync(CancellationToken.None);
            await Locations.StopAsync();
            await provider.DisposeAsync();
        }
    }
}
