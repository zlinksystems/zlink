using System.Security.Cryptography;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed partial class LocationRuntimeTests
{
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task YieldResumeRejectsLocationCutoffOrOwnerLeaseLoss(bool shared, bool leaseLoss)
    {
        var time = new ControllableTimeProvider();
        var store = new OutageLeaseStore(new ZLinkInMemoryLocationStore(time));
        await using var locations = new ZLinkLocationRuntime(
            new ZLinkLocationOptions { StoreOutageRetention = true },
            store,
            time
        );
        await using var services = new ServiceCollection()
            .AddSingleton(locations)
            .BuildServiceProvider();
        var actor = new ZLinkActorRuntimeState("yield-location-loss", services: services);
        actor.BindActorInstance(new Runtime.EntrySpotActorDispatchTests.ProbeActor(actor.ActorId));
        locations.CaptureExecutions = () => new HashSet<object> { actor };
        Assert.True(await locations.RenewOwnerLeaseOnceAsync());
        using var errors = new ZLinkRuntimeErrorSink();
        await using var queue = new ZLinkSerialExecutionQueue(
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None),
            errors,
            CancellationToken.None,
            ZLinkExecutionLanePolicy.Default,
            applicationStartAllowed: item =>
                item.ExecutionStatus != ZLinkObjectExecutionStatus.Paused,
            sharedGate: shared
        );
        var suspended = new TaskCompletionSource<Task>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var completeIo = new TaskCompletionSource();
        var resumed = false;
        queue.TryPostApplicationWithAdmission(
            async ct =>
            {
                var turn = ZLinkSerialTurn.Current!;
                suspended.TrySetResult(turn.Suspended);
                await turn.YieldFrameworkCallAsync(_ => new ValueTask(completeIo.Task), ct);
                resumed = true;
            },
            false,
            out var item,
            executionState: new OutageExecutionRecord(actor)
        );
        try
        {
            await suspended.Task.Unwrap().WaitAsync(TimeSpan.FromSeconds(5));
            store.Stale = leaseLoss;
            store.Fail = !leaseLoss;
            Assert.False(await locations.RenewOwnerLeaseOnceAsync());
            if (!leaseLoss)
            {
                var episode = locations.GetHealthSnapshot().StoreOutage!;
                time.AdvanceMonotonic(
                    episode.Lifetime - time.GetElapsedTime(episode.LeaseOperationStartedAt)
                );
                Assert.True(locations.GetHealthSnapshot().StoreOutage!.Discarded);
            }
            Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, actor.ExecutionStatus);
            completeIo.TrySetResult();
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                item.Completion.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.NotFound, error.Kind);
            Assert.Contains("no longer owns execution", error.Message);
            Assert.DoesNotContain("queue is closed", error.Message);
            Assert.False(resumed);
            await queue.ApplicationDrained.WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            completeIo.TrySetResult();
            store.Fail = false;
            store.Stale = false;
            await actor.InvalidateRuntimeGenerationAfterDispatchesAsync();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SecondOutage_AfterDiscard_CapturesNewIncarnation(bool providerStore)
    {
        var time = new ControllableTimeProvider();
        IZLinkLocationRepository store = providerStore
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(time))
            : new ZLinkInMemoryLocationStore(time);
        var flaky = new OutageLeaseStore(store);
        await using var locations = new ZLinkLocationRuntime(
            new ZLinkLocationOptions { StoreOutageRetention = true },
            flaky,
            time
        );
        await using var services = new ServiceCollection()
            .AddSingleton(locations)
            .BuildServiceProvider();
        var first = new ZLinkActorRuntimeState("first", services: services);
        first.BindActorInstance(new Runtime.EntrySpotActorDispatchTests.ProbeActor("first"));
        var current = first;
        locations.CaptureExecutions = () => new HashSet<object> { current };
        locations.ExecutionsDiscarded += executions =>
        {
            foreach (var execution in executions)
                ((ZLinkActorRuntimeState)execution).FenceRuntimeGeneration();
        };
        Assert.True(await locations.RenewOwnerLeaseOnceAsync());
        time.AdvanceMonotonic(TimeSpan.FromSeconds(1));
        flaky.Fail = true;
        Assert.False(await locations.RenewOwnerLeaseOnceAsync());
        var firstEpisode = locations.GetHealthSnapshot().StoreOutage!;
        time.Advance(
            firstEpisode.Lifetime - time.GetElapsedTime(firstEpisode.LeaseOperationStartedAt)
        );
        Assert.True(locations.GetHealthSnapshot().StoreOutage!.Discarded);
        Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, first.ExecutionStatus);
        Assert.False(await locations.RenewOwnerLeaseOnceAsync());
        Assert.True(locations.GetHealthSnapshot().StoreOutage!.Discarded);
        Assert.Equal(
            firstEpisode.ObservedAt,
            locations.GetHealthSnapshot().StoreOutage!.ObservedAt
        );
        Assert.ThrowsAny<Exception>(locations.EnsureRelocationAdmissionOpen);
        flaky.Fail = false;
        Assert.True(await locations.RenewOwnerLeaseOnceAsync());
        Assert.NotEqual(firstEpisode.Owner, locations.OwnerToken);
        // The Store answers again, so this host moves objects without another outage in between.
        locations.EnsureRelocationAdmissionOpen();
        current = new ZLinkActorRuntimeState("second", services: services);
        current.BindActorInstance(new Runtime.EntrySpotActorDispatchTests.ProbeActor("second"));
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, current.ExecutionStatus);
        time.AdvanceMonotonic(TimeSpan.FromSeconds(1));
        flaky.Fail = true;
        Assert.False(await locations.RenewOwnerLeaseOnceAsync());
        var second = locations.GetHealthSnapshot().StoreOutage!;
        Assert.NotEqual(firstEpisode.ObservedAt, second.ObservedAt);
        Assert.True(second.LeaseOperationStartedAt > firstEpisode.LeaseOperationStartedAt);
        Assert.False(second.Discarded);
        Assert.Throws<InvalidOperationException>(locations.EnsureRelocationAdmissionOpen);
        Assert.Contains(current, second.Executions);
        Assert.DoesNotContain(first, second.Executions);
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, current.ExecutionStatus);
        Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, first.ExecutionStatus);
        time.AdvanceMonotonic(
            second.Lifetime
                - time.GetElapsedTime(second.LeaseOperationStartedAt)
                - TimeSpan.FromTicks(1)
        );
        Assert.Equal(ZLinkObjectExecutionStatus.Allowed, current.ExecutionStatus);
        time.AdvanceMonotonic(TimeSpan.FromTicks(1));
        Assert.True(locations.GetHealthSnapshot().StoreOutage!.Discarded);
        Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, current.ExecutionStatus);
        Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, first.ExecutionStatus);
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, 3, false)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, 3, true)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, 3, false)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, 3, true)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, 0, false)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, 0, true)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, 1, false)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, 1, true)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, 2, false)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, 2, true)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, 0, false)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, 0, true)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, 1, false)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, 1, true)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, 2, false)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, 2, true)]
    public async Task Recovery_PreservesAcceptedWork_AndPendingTick(
        ZLinkUserSpotExecutionMode mode,
        int target,
        bool discard
    ) => await VerifyRecoveryBoundary(mode, target, discard, 0);

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, 0, false, 1)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, 0, true, 1)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, 3, false, 1)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, 3, true, 1)]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor, 0, false, 2)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide, 3, false, 2)]
    public async Task Recovery_PreservesWorkAtInvokeAndResumeBoundary(
        ZLinkUserSpotExecutionMode mode,
        int target,
        bool discard,
        int boundary
    ) => await VerifyRecoveryBoundary(mode, target, discard, boundary);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Recovery_PartialConfirmation_RejectsNewActorRequest_AndResumesAcceptedWork(
        bool descriptorFirst
    )
    {
        using var flow = Environment.GetEnvironmentVariable("ZLINK_RELOCATION_TEST_FLOW_PATH")
            is { } path
            ? new TestHostMessageFlowListener($"{path}.publication-{descriptorFirst}")
            : null;
        var time = new ControllableTimeProvider();
        var store = new ZLinkInMemoryLocationStore(time);
        var flaky = new OutageLeaseStore(store);
        var probe = new OutageExecutionProbe();
        var services = new ServiceCollection().AddSingleton(probe);
        ZLinkLocationOptions options = null!;
        services.AddZLinkFramework(builder =>
        {
            builder.DisableImplicitHandlerAutoRegistration();
            builder.UseTestLocationStore();
            builder.AddRelocationStore(new InMemoryRelocationStore());
            builder.UseTestTimeProvider(time);
            if (flow is not null)
                builder.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
            options = builder.ConfigureLocations();
            options.StoreOutageRetention = true;
            var server = builder
                .AddRouteMesh("outage-execution")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server();
            server.AddSpotFactory<OutageExecutionSpot>(
                "outage-execution",
                factory =>
                    factory
                        .ExecutionMode(ZLinkUserSpotExecutionMode.PerActor)
                        .RecreateOnRelocation()
            );
            server.AddEntrySpot<OutageExecutionEntry>();
            server.AddActorFactory<OutageExecutionActor, OutageExecutionActorFactory>(
                "outage-actor",
                factory => factory.DisableRelocation()
            );
        });
        services.AddSingleton<IZLinkLocationRepository>(flaky);
        services.AddSingleton(sp => new ZLinkLocationRuntime(options, flaky, time));
        await using var servicesProvider = services.BuildServiceProvider();
        servicesProvider.GetRequiredService<ZLinkFrameworkRegistration>().Locations._repository =
            flaky;
        var runtime = servicesProvider.GetRequiredService<ZLinkFrameworkRuntime>();
        var locations = servicesProvider.GetRequiredService<ZLinkLocationRuntime>();
        var hosted = servicesProvider
            .GetServices<IHostedService>()
            .Single(service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var renewal = new OwnerLeaseRenewalProbe(locations);
        var otherPublication = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var timeline = new FailureTimeline(
            "spotCreated",
            "actorCreated",
            "runningSubmitStarted",
            "runningSubmitted",
            "runningEntered",
            "pendingSubmitStarted",
            "pendingSubmitted",
            "outageClockAdvanced",
            "outageInjected",
            "outageCaptured",
            "partialRecoveryStarted",
            "recoveryCasHeld",
            "recoveryDescriptorStarted",
            "runningCompleted",
            "authorityApplied",
            "descriptorResultsReceived",
            "partialStateObserved",
            "partialRequestStarted",
            "partialRequestRejected",
            "resumeStarted",
            "pendingCompleted",
            "otherPublicationReleased",
            "renewalCompleted",
            "afterSubmitStarted",
            "afterSubmitReturned",
            "afterResponseReceived"
        );
        try
        {
            await servicesProvider
                .GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate("steady", "outage-execution")
                .InMesh("outage-execution")
                .Async();
            timeline.Mark("spotCreated");
            await servicesProvider
                .GetRequiredService<IZLinkActorManager>()
                .Create("steady-actor", "outage-actor")
                .InMesh("outage-execution")
                .Async();
            timeline.Mark("actorCreated");
            Assert.True(runtime.TryGetActorState("steady-actor", out var actor));

            var instance = Assert.IsType<OutageExecutionActor>(actor.Actor);
            var messages = instance.Messages;
            var factoryCalls = probe.FactoryCalls;
            var client = servicesProvider.GetRequiredService<IZLinkActorClient>();
            timeline.Mark("runningSubmitStarted");
            var running = actor
                .ExecuteDispatchAsync(
                    async _ =>
                    {
                        timeline.Mark("runningEntered");
                        entered.TrySetResult();
                        await release.Task;
                    },
                    CancellationToken.None
                )
                .AsTask();
            timeline.Mark("runningSubmitted");
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var calls = 0;
            timeline.Mark("pendingSubmitStarted");
            var pending = actor
                .ExecuteDispatchAsync(
                    _ =>
                    {
                        Interlocked.Increment(ref calls);
                        return ValueTask.CompletedTask;
                    },
                    CancellationToken.None
                )
                .AsTask();
            timeline.Mark("pendingSubmitted");
            flaky.OriginalLease = locations.OwnerToken.LeaseGeneration;
            time.Advance(TimeSpan.FromSeconds(1));
            timeline.Mark("outageClockAdvanced");
            flaky.Fail = true;
            timeline.Mark("outageInjected");
            Assert.False(await locations.RenewOwnerLeaseOnceAsync());
            var episode = locations.GetHealthSnapshot().StoreOutage!;
            timeline.Mark("outageCaptured");
            flaky.HoldRecoveryCas = true;
            flaky.HoldRecoveryDescriptor = true;
            flaky.Fail = false;
            var authorityApplied = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var applyAuthority = locations.ApplyRecoveredAuthorityAsync!;
            locations.ApplyRecoveredAuthorityAsync = async (execution, snapshot, expected) =>
            {
                await applyAuthority(execution, snapshot, expected);
                if (ReferenceEquals(execution, actor))
                {
                    timeline.Mark("authorityApplied");
                    authorityApplied.TrySetResult();
                }
            };
            IReadOnlyDictionary<ZLinkMeshNodeDescriptorKey, Task<bool>> confirmations = null!;
            var submitDescriptors = locations.SubmitRecoveryDescriptorsAsync!;
            locations.SubmitRecoveryDescriptorsAsync = async ct =>
            {
                confirmations = await submitDescriptors(ct);
                var all = new Dictionary<ZLinkMeshNodeDescriptorKey, Task<bool>>(confirmations)
                {
                    [new ZLinkMeshNodeDescriptorKey("other-mesh", confirmations.Keys.First().Rid)] =
                        otherPublication.Task,
                };
                return all;
            };
            renewal.Arm();
            timeline.Mark("partialRecoveryStarted");
            time.Advance(options.OwnerLeaseTtl + options.OwnerLeaseFencingMargin);
            await flaky.RecoveryCasHeld.Task.WaitAsync(TimeSpan.FromSeconds(5));
            timeline.Mark("recoveryCasHeld");
            await flaky.RecoveryDescriptorStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            timeline.Mark("recoveryDescriptorStarted");
            release.TrySetResult();
            await running.WaitAsync(TimeSpan.FromSeconds(5));
            timeline.Mark("runningCompleted");
            if (descriptorFirst)
            {
                flaky.ReleaseRecoveryDescriptor.TrySetResult();
                var results = await Task.WhenAll(confirmations.Values)
                    .WaitAsync(TimeSpan.FromSeconds(5));
                timeline.Mark("descriptorResultsReceived");
                Assert.All(results, Assert.True);
            }
            else
            {
                flaky.ReleaseRecoveryCas.TrySetResult();
                await authorityApplied.Task.WaitAsync(TimeSpan.FromSeconds(5));
            }
            await actor._dispatchMailbox._queue.RunLifecycleAsync(
                _ => ValueTask.CompletedTask,
                CancellationToken.None
            );
            timeline.Mark("partialStateObserved");
            Assert.True(time.GetElapsedTime(episode.LeaseOperationStartedAt) < episode.Lifetime);
            Assert.Equal(ZLinkObjectExecutionStatus.Paused, actor.ExecutionStatus);
            Assert.False(pending.IsCompleted);
            Assert.Equal(0, calls);
            timeline.Mark("partialRequestStarted");
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                client
                    .RequestToActor(actor.ActorId, "partial")
                    .Timeout(TimeSpan.FromSeconds(1))
                    .Async<OutageExecutionReply>()
                    .AsTask()
            );
            Assert.True(error.Kind == ZLinkFrameworkErrorKind.ShuttingDown, error.ToString());
            timeline.Mark("partialRequestRejected");
            Assert.Equal(messages, instance.Messages);
            Assert.False(pending.IsCompleted);
            Assert.Equal(0, calls);
            timeline.Mark("resumeStarted");
            flaky.ReleaseRecoveryCas.TrySetResult();
            flaky.ReleaseRecoveryDescriptor.TrySetResult();
            await pending.WaitAsync(TimeSpan.FromSeconds(5));
            timeline.Mark("pendingCompleted");
            Assert.False(locations.IsOwnerAdmissionOpen);
            otherPublication.TrySetResult(true);
            timeline.Mark("otherPublicationReleased");
            await renewal.RenewedAsync();
            timeline.Mark("renewalCompleted");
            Assert.True(locations.IsOwnerAdmissionOpen);
            Assert.Equal(1, calls);
            Assert.Equal(messages, instance.Messages);
            timeline.Mark("afterSubmitStarted");
            var after = client
                .RequestToActor(actor.ActorId, "after")
                .Timeout(TimeSpan.FromSeconds(1))
                .Async<OutageExecutionReply>();
            timeline.Mark("afterSubmitReturned");
            var reply = await after;
            timeline.Mark("afterResponseReceived");
            Assert.Equal(messages + 1, reply.Count);
            Assert.Same(instance, actor.Actor);
            Assert.Equal(factoryCalls, probe.FactoryCalls);
        }
        catch (Exception error) when (FailureTimeline.IsTimingFailure(error))
        {
            throw timeline.Rethrow(error, $", descriptorFirst={descriptorFirst}");
        }
        finally
        {
            release.TrySetResult();
            flaky.ReleaseRecoveryCas.TrySetResult();
            flaky.ReleaseRecoveryDescriptor.TrySetResult();
            otherPublication.TrySetResult(true);
            flaky.Fail = false;
            await runtime.ForceStopAsync(CancellationToken.None);
            await locations.StopAsync();
        }
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task Recovery_PartialConfirmation_RejectsNewActorDispatch_BeforeQueueAdmission(
        ZLinkUserSpotExecutionMode mode
    )
    {
        var time = new ControllableTimeProvider();
        var store = new ZLinkInMemoryLocationStore(time);
        var flaky = new OutageLeaseStore(store);
        var probe = new OutageExecutionProbe();
        var services = new ServiceCollection().AddSingleton(probe);
        ZLinkLocationOptions options = null!;
        services.AddZLinkFramework(builder =>
        {
            builder.DisableImplicitHandlerAutoRegistration();
            builder.UseTestLocationStore();
            builder.AddRelocationStore(new InMemoryRelocationStore());
            builder.UseTestTimeProvider(time);
            options = builder.ConfigureLocations();
            options.StoreOutageRetention = true;
            var server = builder
                .AddRouteMesh("outage-execution")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server();
            server.AddSpotFactory<OutageExecutionSpot>(
                "outage-execution",
                factory => factory.ExecutionMode(mode).RecreateOnRelocation()
            );
            server.AddEntrySpot<OutageExecutionEntry>();
            server.AddActorFactory<OutageExecutionActor, OutageExecutionActorFactory>(
                "outage-actor",
                factory => factory.DisableRelocation()
            );
        });
        services.AddSingleton<IZLinkLocationRepository>(flaky);
        services.AddSingleton(sp => new ZLinkLocationRuntime(options, flaky, time));
        await using var servicesProvider = services.BuildServiceProvider();
        servicesProvider.GetRequiredService<ZLinkFrameworkRegistration>().Locations._repository =
            flaky;
        var runtime = servicesProvider.GetRequiredService<ZLinkFrameworkRuntime>();
        var locations = servicesProvider.GetRequiredService<ZLinkLocationRuntime>();
        var hosted = servicesProvider
            .GetServices<IHostedService>()
            .Single(service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var renewal = new OwnerLeaseRenewalProbe(locations);
        try
        {
            await servicesProvider
                .GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate("steady", "outage-execution")
                .InMesh("outage-execution")
                .Async();
            var spot = Assert.Single(runtime.GetSpotNodeRuntime("outage-execution").Spots);
            await servicesProvider
                .GetRequiredService<IZLinkActorManager>()
                .Create("steady-actor", "outage-actor")
                .InMesh("outage-execution")
                .Async();
            Assert.True(runtime.TryGetActorState("steady-actor", out var actor));
            var instance = Assert.IsType<OutageExecutionActor>(actor.Actor);
            var factoryCalls = probe.FactoryCalls;
            var client = servicesProvider.GetRequiredService<IZLinkActorClient>();
            Assert.Equal(
                1,
                (
                    await client
                        .RequestToActor(actor.ActorId, "before")
                        .Timeout(TimeSpan.FromSeconds(1))
                        .Async<OutageExecutionReply>()
                ).Count
            );
            var messages = instance.Messages;
            if (mode == ZLinkUserSpotExecutionMode.SpotWide)
                actor.JoinSpot(spot);
            var running = actor
                .ExecuteDispatchAsync(
                    async _ =>
                    {
                        entered.TrySetResult();
                        await release.Task;
                    },
                    CancellationToken.None
                )
                .AsTask();
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var mailbox = actor._dispatchMailbox._queue;
            var runningItem = Assert.IsType<ZLinkSerialWorkItem>(mailbox._active);
            var calls = 0;
            var pending = actor
                .ExecuteDispatchAsync(
                    _ =>
                    {
                        Interlocked.Increment(ref calls);
                        return ValueTask.CompletedTask;
                    },
                    CancellationToken.None
                )
                .AsTask();
            flaky.OriginalLease = locations.OwnerToken.LeaseGeneration;
            time.Advance(TimeSpan.FromSeconds(1));
            flaky.Fail = true;
            Assert.False(await locations.RenewOwnerLeaseOnceAsync());
            var episode = locations.GetHealthSnapshot().StoreOutage!;
            flaky.HoldRecoveryCas = true;
            flaky.HoldRecoveryDescriptor = true;
            flaky.Fail = false;
            var authorityApplied = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var applyAuthority = locations.ApplyRecoveredAuthorityAsync!;
            locations.ApplyRecoveredAuthorityAsync = async (execution, snapshot, expected) =>
            {
                await applyAuthority(execution, snapshot, expected);
                if (ReferenceEquals(execution, actor))
                    authorityApplied.TrySetResult();
            };
            IReadOnlyDictionary<ZLinkMeshNodeDescriptorKey, Task<bool>> confirmations = null!;
            var submitDescriptors = locations.SubmitRecoveryDescriptorsAsync!;
            locations.SubmitRecoveryDescriptorsAsync = async ct =>
                confirmations = await submitDescriptors(ct);
            renewal.Arm();
            time.Advance(options.OwnerLeaseTtl + options.OwnerLeaseFencingMargin);
            await flaky.RecoveryCasHeld.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await flaky.RecoveryDescriptorStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            release.TrySetResult();
            await running.WaitAsync(TimeSpan.FromSeconds(5));
            flaky.ReleaseRecoveryCas.TrySetResult();
            await authorityApplied.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await actor._dispatchMailbox._queue.RunLifecycleAsync(
                _ => ValueTask.CompletedTask,
                CancellationToken.None
            );
            Assert.True(time.GetElapsedTime(episode.LeaseOperationStartedAt) < episode.Lifetime);
            Assert.Equal(ZLinkObjectExecutionStatus.Paused, actor.ExecutionStatus);
            Assert.False(pending.IsCompleted);
            Assert.Equal(0, calls);
            // A SpotWide dispatch can return its turn before the shared gate releases its reservation.
            await runningItem.Completion.WaitAsync(TimeSpan.FromSeconds(5));
            var pendingCount = mailbox.ApplicationPendingCount;
            var rejectedCalls = 0;
            var rejected = actor
                .ExecuteDispatchAsync(
                    _ =>
                    {
                        Interlocked.Increment(ref rejectedCalls);
                        return ValueTask.CompletedTask;
                    },
                    CancellationToken.None
                )
                .AsTask();
            Assert.True(rejected.IsCompleted);
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => rejected);
            Assert.True(error.Kind == ZLinkFrameworkErrorKind.ShuttingDown, error.ToString());
            Assert.Equal(0, rejectedCalls);
            Assert.Equal(pendingCount, mailbox.ApplicationPendingCount);
            Assert.Equal(messages, instance.Messages);
            Assert.False(pending.IsCompleted);
            Assert.Equal(0, calls);
            flaky.ReleaseRecoveryCas.TrySetResult();
            flaky.ReleaseRecoveryDescriptor.TrySetResult();
            await renewal.RenewedAsync();
            await pending.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(1, calls);
            Assert.Equal(0, rejectedCalls);
            Assert.Equal(messages, instance.Messages);
            await actor.ExecuteDispatchAsync(
                _ =>
                {
                    Interlocked.Increment(ref calls);
                    return ValueTask.CompletedTask;
                },
                CancellationToken.None
            );
            Assert.Equal(2, calls);
            Assert.Same(instance, actor.Actor);
            Assert.Equal(factoryCalls, probe.FactoryCalls);
        }
        finally
        {
            release.TrySetResult();
            flaky.ReleaseRecoveryCas.TrySetResult();
            flaky.ReleaseRecoveryDescriptor.TrySetResult();
            flaky.Fail = false;
            await runtime.ForceStopAsync(CancellationToken.None);
            await locations.StopAsync();
        }
    }

    private static async Task VerifyRecoveryBoundary(
        ZLinkUserSpotExecutionMode mode,
        int target,
        bool discard,
        int boundary,
        bool forceRecoveryPublication = false,
        bool verifyMemberRecoveryOrder = false
    )
    {
        using var flow = Environment.GetEnvironmentVariable("ZLINK_RELOCATION_TEST_FLOW_PATH")
            is { } path
            ? new TestHostMessageFlowListener(
                $"{path}.recovery-boundary-{mode}-{target}-{discard}-{boundary}-{forceRecoveryPublication}"
            )
            : null;
        var time = new ControllableTimeProvider();
        var store = new ZLinkInMemoryLocationStore(time);
        var flaky = new OutageLeaseStore(store);
        var probe = new OutageExecutionProbe();
        var services = new ServiceCollection().AddSingleton(probe);
        ZLinkLocationOptions options = null!;
        services.AddZLinkFramework(builder =>
        {
            builder.DisableImplicitHandlerAutoRegistration();
            builder.UseTestLocationStore();
            builder.AddRelocationStore(new InMemoryRelocationStore());
            builder.UseTestTimeProvider(time);
            if (flow is not null)
                builder.ConfigureDispatch().Diagnostics.SetLevel(ZLinkDiagnosticsLevel.Normal);
            options = builder.ConfigureLocations();
            options.StoreOutageRetention = true;
            var server = builder
                .AddRouteMesh("outage-execution")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server();
            server.AddSpotFactory<OutageExecutionSpot>(
                "outage-execution",
                factory => factory.ExecutionMode(mode).RecreateOnRelocation()
            );
            server.AddEntrySpot<OutageExecutionEntry>();
            server.AddActorFactory<OutageExecutionActor, OutageExecutionActorFactory>(
                "outage-actor",
                factory => factory.DisableRelocation()
            );
        });
        services.AddSingleton<IZLinkLocationRepository>(flaky);
        services.AddSingleton(sp => new ZLinkLocationRuntime(options, flaky, time));
        await using var servicesProvider = services.BuildServiceProvider();
        servicesProvider.GetRequiredService<ZLinkFrameworkRegistration>().Locations._repository =
            flaky;
        var runtime = servicesProvider.GetRequiredService<ZLinkFrameworkRuntime>();
        var locations = servicesProvider.GetRequiredService<ZLinkLocationRuntime>();
        var hosted = servicesProvider
            .GetServices<IHostedService>()
            .Single(service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None);
        var release =
            boundary == 2
                ? new TaskCompletionSource()
                : new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var renewal = new OwnerLeaseRenewalProbe(locations);
        RecoveryPublicationOrder? publicationOrder = null;
        MemberRecoveryOrder? memberOrder = null;
        try
        {
            await servicesProvider
                .GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate("pending", "outage-execution")
                .InMesh("outage-execution")
                .Async();
            var spot = Assert.Single(runtime.GetSpotNodeRuntime("outage-execution").Spots);
            await servicesProvider
                .GetRequiredService<IZLinkActorManager>()
                .Create("pending-actor", "outage-actor")
                .InMesh("outage-execution")
                .Async();
            Assert.True(runtime.TryGetActorState("pending-actor", out var actor));
            if (target == 3)
                actor.JoinSpot(spot);
            Task Execute(Func<CancellationToken, ValueTask> callback) =>
                target switch
                {
                    0 or 3 when boundary == 2 => actor
                        ._dispatchMailbox._queue.RunAsync(callback, CancellationToken.None)
                        .AsTask(),
                    0 or 3 => actor.ExecuteDispatchAsync(callback, CancellationToken.None).AsTask(),
                    1 => spot
                        ._serial.ExecuteAsync((_, ct) => callback(ct), CancellationToken.None)
                        .AsTask(),
                    _ => spot
                        ._serial.ExecuteTimerAsync(
                            "pending",
                            (_, _, ct) => callback(ct),
                            0,
                            CancellationToken.None
                        )
                        .AsTask(),
                };
            flaky.OriginalLease = locations.OwnerToken.LeaseGeneration;
            time.Advance(TimeSpan.FromSeconds(1));
            flaky.Fail = true;
            Assert.False(await locations.RenewOwnerLeaseOnceAsync());
            var episode = locations.GetHealthSnapshot().StoreOutage!;
            var calls = 0;
            var mailbox = actor._dispatchMailbox._queue;
            void BeginRecovery()
            {
                flaky.HoldRecoveryCas = true;
                flaky.HoldRecoveryDescriptor = true;
                flaky.Fail = false;
                renewal.Arm();
                time.Advance(options.OwnerLeaseTtl + options.OwnerLeaseFencingMargin);
            }
            if (boundary == 1)
                mailbox.ConsumerSelected = () =>
                {
                    mailbox.ConsumerSelected = null;
                    BeginRecovery();
                    Assert.True(flaky.RecoveryCasHeld.Task.Wait(TimeSpan.FromSeconds(5)));
                    Assert.Equal(ZLinkObjectExecutionStatus.Paused, actor.ExecutionStatus);
                };
            var running =
                boundary == 1
                    ? Task.CompletedTask
                    : Execute(async ct =>
                    {
                        if (boundary == 2)
                        {
                            // The turn must be suspended before the test starts recovery; signalling first lets
                            // release complete before the yield and the handler finishes on the fast path.
                            var yielded = ZLinkSerialTurn.Current!.YieldFrameworkCallAsync(
                                _ => new ValueTask(release.Task),
                                ct
                            );
                            entered.TrySetResult();
                            await yielded;
                            Interlocked.Increment(ref calls);
                        }
                        else
                        {
                            entered.TrySetResult();
                            await release.Task;
                        }
                    });
            if (boundary != 1)
                await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var pending =
                boundary == 2
                    ? running
                    : Execute(_ =>
                    {
                        Interlocked.Increment(ref calls);
                        return ValueTask.CompletedTask;
                    });
            if (verifyMemberRecoveryOrder)
                memberOrder = new MemberRecoveryOrder(locations, time, actor, spot);
            if (forceRecoveryPublication)
                publicationOrder = new RecoveryPublicationOrder(locations, time, actor);
            if (boundary != 1)
                BeginRecovery();
            await flaky.RecoveryCasHeld.Task.WaitAsync(TimeSpan.FromSeconds(5));
            release.TrySetResult();
            if (boundary == 0)
                await running.WaitAsync(TimeSpan.FromSeconds(5));
            // Observe the same consumer after the application turn yields.
            await ObserveConsumer();
            Assert.False(pending.IsCompleted);
            Assert.Equal(0, calls);
            if (boundary == 1)
                Assert.Equal(1, mailbox.ApplicationPendingCount);
            Task ObserveConsumer() =>
                boundary == 0 || target == 3
                    ? spot
                        ._serial.ExecuteLifecycleAsync(
                            (_, _) => ValueTask.CompletedTask,
                            CancellationToken.None
                        )
                        .AsTask()
                    : mailbox
                        .RunLifecycleAsync(_ => ValueTask.CompletedTask, CancellationToken.None)
                        .AsTask();
            if (discard)
            {
                time.AdvanceMonotonic(
                    episode.Lifetime - time.GetElapsedTime(episode.LeaseOperationStartedAt)
                );
                // The operation held at the Store ends in the discard; the renewal that follows is
                // the heartbeat claiming a new lease.
                renewal.Arm();
            }
            flaky.ReleaseRecoveryCas.TrySetResult();
            if (!discard)
            {
                await flaky.RecoveryDescriptorStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
                await ObserveConsumer();
                Assert.False(pending.IsCompleted);
                Assert.Equal(0, calls);
            }
            flaky.ReleaseRecoveryDescriptor.TrySetResult();
            if (memberOrder is not null)
            {
                await memberOrder.ActorConfirmedAsync();
                Assert.False(locations.GetHealthSnapshot().AdmissionOpen);
                Assert.Equal(ZLinkObjectExecutionStatus.Paused, actor.ExecutionStatus);
                await memberOrder.ConfirmOwnerPublicationAsync();
                await ObserveConsumer();
                Assert.Equal(ZLinkObjectExecutionStatus.Paused, actor.ExecutionStatus);
                Assert.False(pending.IsCompleted);
                memberOrder.Release();
            }
            if (publicationOrder is not null)
            {
                await pending.WaitAsync(TimeSpan.FromSeconds(5));
                publicationOrder.Release();
            }
            if (discard)
                OwnerLeaseRenewalProbe.MakeHeartbeatDue(time, options);
            await renewal.RenewedAsync();
            if (discard)
            {
                var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    pending.WaitAsync(TimeSpan.FromSeconds(5))
                );
                Assert.Equal(ZLinkFrameworkErrorKind.NotFound, error.Kind);
                Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, spot.ExecutionStatus);
                Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, actor.ExecutionStatus);
                Assert.Equal(0, calls);
            }
            else
            {
                await pending.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(1, calls);
                var failure = new InvalidOperationException("handler failure");
                Assert.Same(
                    failure,
                    await Record.ExceptionAsync(() => Execute(_ => throw failure))
                );
            }
        }
        finally
        {
            memberOrder?.Release();
            publicationOrder?.Release();
            release.TrySetResult();
            flaky.ReleaseRecoveryCas.TrySetResult();
            flaky.ReleaseRecoveryDescriptor.TrySetResult();
            flaky.Fail = false;
            await runtime.ForceStopAsync(CancellationToken.None);
            await locations.StopAsync();
        }
    }

    [Theory]
    [InlineData(false, -1, ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(false, 0, ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(false, 1, ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(true, -1, ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(true, 0, ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(true, 1, ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(false, -1, ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(false, 0, ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(false, 1, ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(true, -1, ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(true, 0, ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(true, 1, ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task OwnerDeadlineWithoutOutage_BlocksNewHandlerTurns(
        bool timer,
        int boundaryTicks,
        ZLinkUserSpotExecutionMode mode
    )
    {
        var time = new ControllableTimeProvider();
        var services = new ServiceCollection().AddSingleton(new OutageExecutionProbe());
        ZLinkLocationOptions options = null!;
        services.AddZLinkFramework(builder =>
        {
            builder.DisableImplicitHandlerAutoRegistration();
            builder.UseTestLocationStore();
            builder.AddRelocationStore(new InMemoryRelocationStore());
            builder.UseTestTimeProvider(time);
            options = builder.ConfigureLocations();
            options.StoreOutageRetention = true;
            var server = builder
                .AddRouteMesh("deadline-execution")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server();
            server.AddSpotFactory<OutageExecutionSpot>(
                "deadline-execution",
                factory => factory.ExecutionMode(mode).RecreateOnRelocation()
            );
            server.AddEntrySpot<OutageExecutionEntry>();
            server.AddActorFactory<OutageExecutionActor, OutageExecutionActorFactory>(
                "deadline-actor",
                factory => factory.DisableRelocation()
            );
        });
        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var locations = provider.GetRequiredService<ZLinkLocationRuntime>();
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None);
        try
        {
            await provider
                .GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate("steady", "deadline-execution")
                .InMesh("deadline-execution")
                .Async();
            var activation = Assert.Single(runtime.GetSpotNodeRuntime("deadline-execution").Spots);
            var spot = Assert.IsType<OutageExecutionSpot>(activation.Spot);
            await spot.Timer!.CancelAsync();
            await provider
                .GetRequiredService<IZLinkActorManager>()
                .Create("steady-actor", "deadline-actor")
                .InMesh("deadline-execution")
                .Async();
            Assert.True(runtime.TryGetActorState("steady-actor", out var actor));
            var calls = 0;
            var admissionLifetime = options.OwnerLeaseTtl - options.OwnerLeaseFencingMargin;
            // Advance without a heartbeat and wait for the scheduled deadline work to finish.
            if (boundaryTicks < 0)
                time.AdvanceMonotonicWithoutTimers(
                    admissionLifetime + TimeSpan.FromTicks(boundaryTicks)
                );
            else
                await time.AdvanceMonotonicAndFireTimerAsync(
                    admissionLifetime + TimeSpan.FromTicks(boundaryTicks),
                    admissionLifetime
                );
            Assert.Null(locations.GetHealthSnapshot().StoreOutage);
            Assert.Equal(boundaryTicks < 0, locations.IsOwnerAdmissionOpen);
            var error = await Record.ExceptionAsync(async () =>
            {
                if (timer)
                    await activation._serial.ExecuteTimerAsync(
                        "outage",
                        async (_, _, ct) =>
                        {
                            calls++;
                            var tick = new ZLinkTimerTick(
                                "outage",
                                1,
                                1,
                                TimeSpan.FromSeconds(12),
                                time.GetUtcNow(),
                                time.GetUtcNow(),
                                TimeSpan.FromSeconds(12),
                                time.GetElapsedTime(0),
                                TimeSpan.Zero,
                                0
                            );
                            await new OutageExecutionTick().HandleAsync(spot, tick, ct);
                        },
                        0,
                        CancellationToken.None
                    );
                else
                    await actor.ExecuteDispatchAsync(
                        _ =>
                        {
                            calls++;
                            return ValueTask.CompletedTask;
                        },
                        CancellationToken.None
                    );
            });
            Assert.Equal(boundaryTicks < 0 ? 1 : 0, calls);
            Assert.Equal(timer && boundaryTicks < 0 ? 1 : 0, spot.Ticks);
            if (boundaryTicks < 0)
                Assert.Null(error);
            else
                Assert.IsType<ZLinkFrameworkException>(error);
            Assert.Null(locations.GetHealthSnapshot().StoreOutage);
        }
        finally
        {
            await runtime.ForceStopAsync(CancellationToken.None);
            await locations.StopAsync();
        }
    }

    [Fact]
    public async Task OwnerDeadlineLatch_Renewal_ReplacesDeadline_AndReopensAdmission()
    {
        var time = new ControllableTimeProvider();
        var options = new ZLinkLocationOptions();
        await using var runtime = new ZLinkLocationRuntime(
            options,
            new ZLinkInMemoryLocationStore(time),
            time
        );
        var execution = new object();
        var lifetime = options.OwnerLeaseTtl - options.OwnerLeaseFencingMargin;
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.Equal(1, time.ActiveTimerCount);
        time.AdvanceMonotonicWithoutTimers(TimeSpan.FromSeconds(10));
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.Equal(1, time.ActiveTimerCount);
        time.AdvanceMonotonic(lifetime - TimeSpan.FromSeconds(10));
        Assert.True(runtime.IsExecutionAllowed(execution));
        Assert.True(runtime.IsOwnerAdmissionOpen);
        await time.AdvanceMonotonicAndFireTimerAsync(
            TimeSpan.FromSeconds(10),
            TimeSpan.FromSeconds(10)
        );
        Assert.False(runtime.IsExecutionAllowed(execution));
        Assert.False(runtime.IsOwnerAdmissionOpen);
        Assert.Equal(0, time.ActiveTimerCount);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.IsExecutionAllowed(execution));
        Assert.True(runtime.IsOwnerAdmissionOpen);
        Assert.Equal(1, time.ActiveTimerCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OwnerRecoveryReclaimsNormallyExpiredToken(bool provider)
    {
        var time = new ControllableTimeProvider();
        IZLinkLocationRepository store = provider
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(time))
            : new ZLinkInMemoryLocationStore(time);
        var observed = new OutageLeaseStore(store);
        var options = new ZLinkLocationOptions { StoreOutageRetention = true };
        await using var runtime = new ZLinkLocationRuntime(options, observed, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var original = runtime.OwnerToken;
        time.Advance(TimeSpan.FromSeconds(1));
        observed.Fail = true;
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        time.Advance(
            options.OwnerLeaseTtl + options.OwnerLeaseFencingMargin - TimeSpan.FromSeconds(1)
        );
        var closed = Assert.Throws<ZLinkFrameworkException>(() => _ = runtime.AdmissionOwnerToken);
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, closed.Kind);
        Assert.Equal("The owner lease admission deadline has expired.", closed.Message);
        observed.Fail = false;
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.Equal(original.OwnerId, runtime.OwnerToken.OwnerId);
        Assert.True(runtime.OwnerToken.LeaseGeneration > original.LeaseGeneration);
        Assert.True(runtime.IsOwnerAdmissionOpen);
    }

    [Theory]
    [InlineData(false, false, -1)]
    [InlineData(false, false, 0)]
    [InlineData(false, false, 1)]
    [InlineData(false, true, -1)]
    [InlineData(false, true, 0)]
    [InlineData(false, true, 1)]
    [InlineData(true, false, -1)]
    [InlineData(true, false, 0)]
    [InlineData(true, false, 1)]
    [InlineData(true, true, -1)]
    [InlineData(true, true, 0)]
    [InlineData(true, true, 1)]
    public async Task OwnerRecoveryReclaimRequiresLeaseLifetimePlusMargin(
        bool provider,
        bool expiredFound,
        int boundaryTicks
    )
    {
        for (var iteration = 0; iteration < 100; iteration++)
        {
            var time = new ControllableTimeProvider();
            IZLinkLocationRepository store = provider
                ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(time))
                : new ZLinkInMemoryLocationStore(time);
            var observed = new OutageLeaseStore(store);
            var options = new ZLinkLocationOptions { StoreOutageRetention = true };
            await using var runtime = new ZLinkLocationRuntime(options, observed, time);
            Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
            var original = runtime.OwnerToken;
            observed.Fail = true;
            Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
            Assert.NotNull(runtime.GetHealthSnapshot().StoreOutage);
            time.Advance(
                options.OwnerLeaseTtl
                    + options.OwnerLeaseFencingMargin
                    + TimeSpan.FromTicks(boundaryTicks)
            );
            observed.Fail = false;
            // Exact-read timestamps belong to the Store, independently of the host UTC clock.
            var storeNow = time.GetUtcNow().AddYears(1);
            observed.OwnerLeaseRead = expiredFound
                ? new ZLinkOwnerLeaseReadResult.Found(original, storeNow, storeNow)
                : new ZLinkOwnerLeaseReadResult.Missing();

            Assert.Equal(boundaryTicks >= 0, await runtime.RenewOwnerLeaseOnceAsync());
            Assert.Equal(boundaryTicks >= 0 ? 2 : 1, observed.Claims);
            Assert.Equal(original.OwnerId, runtime.OwnerToken.OwnerId);
            if (boundaryTicks >= 0)
            {
                Assert.True(runtime.OwnerToken.LeaseGeneration > original.LeaseGeneration);
                Assert.True(runtime.IsOwnerAdmissionOpen);
            }
            else
            {
                Assert.Equal(original, runtime.OwnerToken);
                Assert.False(runtime.IsOwnerAdmissionOpen);
            }
        }
    }

    [Theory]
    [InlineData(false, -1)]
    [InlineData(false, 0)]
    [InlineData(false, 1)]
    [InlineData(true, -1)]
    [InlineData(true, 0)]
    [InlineData(true, 1)]
    public async Task OwnerRecoveryDifferentTokenLosesOwnershipWithoutClaim(
        bool provider,
        int boundaryTicks
    )
    {
        for (var iteration = 0; iteration < 100; iteration++)
        {
            var time = new ControllableTimeProvider();
            IZLinkLocationRepository store = provider
                ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(time))
                : new ZLinkInMemoryLocationStore(time);
            var observed = new OutageLeaseStore(store);
            var options = new ZLinkLocationOptions { StoreOutageRetention = true };
            await using var runtime = new ZLinkLocationRuntime(options, observed, time);
            Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
            var original = runtime.OwnerToken;
            observed.Fail = true;
            Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
            time.Advance(
                options.OwnerLeaseTtl
                    + options.OwnerLeaseFencingMargin
                    + TimeSpan.FromTicks(boundaryTicks)
            );
            var replacement = await store.ClaimLiveOwnerAsync(
                original.OwnerId,
                options.OwnerLeaseTtl
            );
            Assert.NotEqual(original, replacement);
            observed.Fail = false;

            Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
            Assert.Equal(1, observed.Claims);
            Assert.True(runtime.GetHealthSnapshot().StoreOutage!.Discarded);
            Assert.False(runtime.IsOwnerAdmissionOpen);
            Assert.Equal(
                replacement,
                Assert
                    .IsType<ZLinkOwnerLeaseReadResult.Found>(
                        await store.ReadOwnerLeaseAsync(original.OwnerId)
                    )
                    .Token
            );
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task OwnerRecoveryOutsideEpisodeClaimsExpiredLeaseWithoutMargin(bool provider)
    {
        for (var iteration = 0; iteration < 100; iteration++)
        {
            var time = new ControllableTimeProvider();
            IZLinkLocationRepository store = provider
                ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(time))
                : new ZLinkInMemoryLocationStore(time);
            var observed = new OutageLeaseStore(store);
            var options = new ZLinkLocationOptions();
            await using var runtime = new ZLinkLocationRuntime(options, observed, time);
            var original = await store.ClaimLiveOwnerAsync(runtime.OwnerId, options.OwnerLeaseTtl);
            time.Advance(options.OwnerLeaseTtl);

            Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
            Assert.Equal(1, observed.Claims);
            Assert.Equal(original.OwnerId, runtime.OwnerToken.OwnerId);
            Assert.True(runtime.OwnerToken.LeaseGeneration > original.LeaseGeneration);
            Assert.True(runtime.IsOwnerAdmissionOpen);
            Assert.Null(runtime.GetHealthSnapshot().StoreOutage);
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task StoreOutageRetention_Latches_At_Original_Cutoff_Without_Turns(
        bool provider,
        bool retention
    )
    {
        var time = new ControllableTimeProvider();
        IZLinkLocationRepository store = provider
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(time))
            : new ZLinkInMemoryLocationStore(time);
        var flaky = new OutageLeaseStore(store);
        var options = new ZLinkLocationOptions { StoreOutageRetention = retention };
        var admissionLifetime = options.OwnerLeaseTtl - options.OwnerLeaseFencingMargin;
        var outageLifetime = retention
            ? options.OwnerLeaseTtl
                + options.OwnerLeaseFencingMargin
                + options.OwnerLeaseFencingMargin
            : admissionLifetime;
        await using var runtime = new ZLinkLocationRuntime(options, flaky, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.Throws<InvalidOperationException>(() => options.StoreOutageRetention = !retention);
        time.AdvanceMonotonic(TimeSpan.FromSeconds(1));
        flaky.Fail = true;
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        var episode = Assert.IsType<ZLinkStoreOutageEpisode>(
            runtime.GetHealthSnapshot().StoreOutage
        );
        Assert.Equal(TimeSpan.FromSeconds(1).Ticks, episode.ObservedAt);
        Assert.Equal(0, episode.LeaseOperationStartedAt);
        Assert.Equal(outageLifetime, episode.Lifetime);
        // Admission keeps its existing deadline, including when retention is enabled.
        time.AdvanceMonotonic(episode.Lifetime - TimeSpan.FromSeconds(1) - TimeSpan.FromTicks(1));
        Assert.False(runtime.GetHealthSnapshot().StoreOutage!.Discarded);
        time.AdvanceMonotonic(TimeSpan.FromTicks(1));
        Assert.True(runtime.GetHealthSnapshot().StoreOutage!.Discarded);
        Assert.False(runtime.IsOwnerAdmissionOpen);
        flaky.Fail = false;
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.IsOwnerAdmissionOpen);
        Assert.True(runtime.GetHealthSnapshot().StoreOutage!.Discarded);
        Assert.Equal(episode.Lifetime, runtime.GetHealthSnapshot().StoreOutage!.Lifetime);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NormalExpiry_ReclaimsAfterFencing_AndOpensAdmissionAfterPublication(
        bool providerStore
    )
    {
        const string mesh = "normal-expiry";
        const string actorType = "normal-expiry-actor";
        var time = new ControllableTimeProvider();
        IZLinkLocationRepository store = providerStore
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(time))
            : new ZLinkInMemoryLocationStore(time);
        var observed = new OutageLeaseStore(store);
        var services = new ServiceCollection().AddSingleton(new OutageExecutionProbe());
        ZLinkLocationOptions options = null!;
        services.AddZLinkFramework(builder =>
        {
            builder.DisableImplicitHandlerAutoRegistration();
            builder.UseTestLocationStore();
            builder.AddRelocationStore(new InMemoryRelocationStore());
            builder.UseTestTimeProvider(time);
            options = builder.ConfigureLocations();
            options.StoreOutageRetention = true;
            var server = builder.AddRouteMesh(mesh).Listen("tcp://127.0.0.1:0").Objects().Server();
            server.AddSpotFactory<OutageExecutionSpot>(
                mesh,
                factory => factory.RecreateOnRelocation()
            );
            server.AddEntrySpot<OutageExecutionEntry>();
            server.AddActorFactory<OutageExecutionActor, OutageExecutionActorFactory>(
                actorType,
                factory => factory.DisableRelocation()
            );
        });
        services.AddSingleton<IZLinkLocationRepository>(observed);
        services.AddSingleton(_ => new ZLinkLocationRuntime(options, observed, time));
        await using var provider = services.BuildServiceProvider();
        provider.GetRequiredService<ZLinkFrameworkRegistration>().Locations._repository = observed;
        var locations = provider.GetRequiredService<ZLinkLocationRuntime>();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var hosted = provider
            .GetServices<IHostedService>()
            .OfType<ZLinkFrameworkHostedService>()
            .Single();
        await hosted.StartAsync(CancellationToken.None);

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cleanup = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var discard = locations.DiscardExecutionsAsync!;
        locations.DiscardExecutionsAsync = async executions =>
        {
            await discard(executions);
            cleanup.TrySetResult();
        };
        var timeout = TimeSpan.FromSeconds(5);
        try
        {
            var actors = provider.GetRequiredService<IZLinkActorManager>();
            var spots = provider.GetRequiredService<IZLinkSpotManager>();
            var client = provider.GetRequiredService<IZLinkActorClient>();
            await actors.Create("old-actor", actorType).InMesh(mesh).Async();
            await spots.GetOrCreate("old-spot", mesh).InMesh(mesh).Async();
            Assert.True(runtime.TryGetActorState("old-actor", out var actor));
            var spot = Assert.Single(runtime.GetSpotNodeRuntime(mesh).Spots);
            var old = locations.OwnerToken;
            var descriptor = Assert.Single(await store.ListAllMeshNodesAsync(mesh));
            var stale = ZLinkLocationWriteStatus.Stored;
            var running = actor
                .ExecuteDispatchAsync(
                    async _ =>
                    {
                        entered.TrySetResult();
                        await release.Task;
                        stale = (
                            await store.UpdateMeshNodeAsync(
                                descriptor with
                                {
                                    DescriptorRevision = descriptor.DescriptorRevision + 1,
                                },
                                ZLinkLocationWriteIntent.Renew
                            )
                        ).Status;
                    },
                    CancellationToken.None
                )
                .AsTask();
            await entered.Task.WaitAsync(timeout);

            observed.OriginalLease = old.LeaseGeneration;
            observed.HoldRecoveryDescriptor = true;
            observed.HoldDescriptorBeforeApply = true;
            var renewal = new OwnerLeaseRenewalProbe(locations);
            renewal.Arm();
            time.Advance(options.OwnerLeaseTtl + options.OwnerLeaseFencingMargin);
            await Task.WhenAny(observed.RecoveryDescriptorStarted.Task, renewal.SettledAsync())
                .WaitAsync(timeout);
            Assert.True(observed.RecoveryDescriptorStarted.Task.IsCompleted, locations.LastError);
            var current = locations.OwnerToken;
            Assert.Equal(old.OwnerId, current.OwnerId);
            Assert.NotEqual(old.LeaseGeneration, current.LeaseGeneration);
            Assert.Equal(current.LeaseGeneration, observed.RecoveryDescriptor!.LeaseGeneration);
            Assert.True(
                observed.RecoveryDescriptor.DescriptorRevision > descriptor.DescriptorRevision
            );
            Assert.Null(locations.GetHealthSnapshot().StoreOutage);
            Assert.False(running.IsCompleted);
            Assert.False(locations.IsOwnerAdmissionOpen);
            Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, actor.ExecutionStatus);
            Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, spot.ExecutionStatus);
            Assert.NotNull(
                await Record.ExceptionAsync(async () =>
                    await actors.Create("new-actor", actorType).InMesh(mesh).Async()
                )
            );
            Assert.NotNull(
                await Record.ExceptionAsync(async () =>
                    await spots.GetOrCreate("new-spot", mesh).InMesh(mesh).Async()
                )
            );
            var blocked = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                client
                    .RequestToActor("old-actor", "blocked")
                    .Timeout(TimeSpan.FromSeconds(1))
                    .Async<OutageExecutionReply>()
                    .AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, blocked.Kind);
            Assert.Equal("The owner lease admission is closed.", blocked.Message);

            observed.ReleaseRecoveryDescriptor.TrySetResult();
            await renewal.RenewedAsync();
            Assert.True(locations.IsOwnerAdmissionOpen);
            var published = Assert.Single(await store.ListAllMeshNodesAsync(mesh));
            Assert.Equal(current.LeaseGeneration, published.LeaseGeneration);
            Assert.True(published.DescriptorRevision > descriptor.DescriptorRevision);
            await actors.Create("new-actor", actorType).InMesh(mesh).Async();
            await spots.GetOrCreate("new-spot", mesh).InMesh(mesh).Async();
            Assert.Equal(
                1,
                (
                    await client
                        .RequestToActor("new-actor", "accepted")
                        .Timeout(TimeSpan.FromSeconds(1))
                        .Async<OutageExecutionReply>()
                ).Count
            );
            Assert.False(running.IsCompleted);
            release.TrySetResult();
            await running.WaitAsync(timeout);
            await cleanup.Task.WaitAsync(timeout);
            Assert.False(runtime.TryGetActorState("old-actor", out _));
            Assert.DoesNotContain(spot, runtime.GetSpotNodeRuntime(mesh).Spots);
            Assert.Equal(ZLinkLocationWriteStatus.IgnoredStale, stale);
            Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, actor.ExecutionStatus);
            Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, spot.ExecutionStatus);
            Assert.Equal(0, observed.ReplacementWrites);
        }
        finally
        {
            release.TrySetResult();
            observed.ReleaseRecoveryDescriptor.TrySetResult();
            await runtime.ForceStopAsync(CancellationToken.None);
            await locations.StopAsync();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task StoreOutageRecovery_ExpiredLeaseBeforeReclaim_RetainsAndPreserves(
        bool providerStore
    )
    {
        var time = new ControllableTimeProvider();
        var storeTime = new ControllableTimeProvider();
        IZLinkLocationRepository store = providerStore
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(storeTime))
            : new ZLinkInMemoryLocationStore(storeTime);
        var flaky = new OutageLeaseStore(store);
        var probe = new OutageExecutionProbe();
        var services = new ServiceCollection().AddSingleton(probe);
        ZLinkLocationOptions options = null!;
        services.AddZLinkFramework(builder =>
        {
            builder.DisableImplicitHandlerAutoRegistration();
            builder.UseTestLocationStore();
            builder.AddRelocationStore(new InMemoryRelocationStore());
            builder.UseTestTimeProvider(time);
            options = builder.ConfigureLocations();
            options.StoreOutageRetention = true;
            // A heartbeat due before the recovery instant lets it submit the recovery there.
            options.OwnerLeaseRenewInterval = TimeSpan.FromSeconds(1);
            var server = builder
                .AddRouteMesh("outage-execution")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server();
            server.AddSpotFactory<OutageExecutionSpot>(
                "outage-execution",
                factory =>
                    factory
                        .ExecutionMode(ZLinkUserSpotExecutionMode.PerActor)
                        .RecreateOnRelocation()
            );
            server.AddEntrySpot<OutageExecutionEntry>();
            server.AddActorFactory<OutageExecutionActor, OutageExecutionActorFactory>(
                "outage-actor",
                factory => factory.DisableRelocation()
            );
        });
        services.AddSingleton<IZLinkLocationRepository>(flaky);
        services.AddSingleton(sp => new ZLinkLocationRuntime(options, flaky, time));
        await using var servicesProvider = services.BuildServiceProvider();
        servicesProvider.GetRequiredService<ZLinkFrameworkRegistration>().Locations._repository =
            flaky;
        var runtime = servicesProvider.GetRequiredService<ZLinkFrameworkRuntime>();
        var locations = servicesProvider.GetRequiredService<ZLinkLocationRuntime>();
        var hosted = servicesProvider
            .GetServices<IHostedService>()
            .Single(service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var renewal = new OwnerLeaseRenewalProbe(locations);
        var shutdownCloseStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseShutdownClose = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        try
        {
            await servicesProvider
                .GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate("steady", "outage-execution")
                .InMesh("outage-execution")
                .Async();
            var spot = Assert.Single(runtime.GetSpotNodeRuntime("outage-execution").Spots);
            await servicesProvider
                .GetRequiredService<IZLinkActorManager>()
                .Create("steady-actor", "outage-actor")
                .InMesh("outage-execution")
                .Async();
            Assert.True(runtime.TryGetActorState("steady-actor", out var actor));
            var actorInstance = actor.Actor;
            var spotInstance = spot.Spot;
            var factoryCalls = probe.FactoryCalls;
            var originalOwner = locations.OwnerToken;
            var spotKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("steady");
            var keys = new[]
            {
                ZLinkActorAuthorityPayloadCodec.AuthorityKey("steady-actor"),
                spotKey,
            };
            var authorities = new List<ZLinkAuthoritySnapshot>();
            foreach (var key in keys)
                authorities.Add(
                    Assert
                        .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(key))
                        .Snapshot
                );
            var discarded = 0;
            locations.ExecutionsDiscarded += _ => discarded++;
            var running = actor
                .ExecuteDispatchAsync(
                    async _ =>
                    {
                        entered.TrySetResult();
                        await release.Task;
                    },
                    CancellationToken.None
                )
                .AsTask();
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var calls = 0;
            var pending = actor
                .ExecuteDispatchAsync(
                    _ =>
                    {
                        Interlocked.Increment(ref calls);
                        return ValueTask.CompletedTask;
                    },
                    CancellationToken.None
                )
                .AsTask();
            flaky.OriginalLease = originalOwner.LeaseGeneration;
            flaky.Fail = true;
            renewal.Arm();
            AdvanceClocks(options.OwnerLeaseRenewInterval);
            await renewal.SettledAsync();
            Assert.False(renewal.Renewed);
            var episode = locations.GetHealthSnapshot().StoreOutage!;
            flaky.Fail = false;
            var claims = flaky.Claims;
            renewal.Arm();
            AdvanceClocks(
                TimeSpan.FromSeconds(31) - time.GetElapsedTime(episode.LeaseOperationStartedAt)
            );
            await renewal.SettledAsync();
            Assert.False(renewal.Renewed);
            Assert.False(locations.GetHealthSnapshot().StoreOutage!.Discarded);
            Assert.Equal(0, discarded);
            Assert.False(locations.IsOwnerAdmissionOpen);
            Assert.Equal(claims, flaky.Claims);
            Assert.Equal(originalOwner, locations.OwnerToken);
            Assert.NotEqual(ZLinkObjectExecutionStatus.OwnershipLost, actor.ExecutionStatus);
            Assert.NotEqual(ZLinkObjectExecutionStatus.OwnershipLost, spot.ExecutionStatus);
            Assert.Same(actorInstance, actor.Actor);
            Assert.Same(spotInstance, spot.Spot);
            Assert.Equal(episode.ObservedAt, locations.GetHealthSnapshot().StoreOutage!.ObservedAt);
            Assert.Equal(
                episode.LeaseOperationStartedAt,
                locations.GetHealthSnapshot().StoreOutage!.LeaseOperationStartedAt
            );
            Assert.Equal(episode.Lifetime, locations.GetHealthSnapshot().StoreOutage!.Lifetime);
            flaky.HoldRecoveryCas = true;
            flaky.HoldRecoveryDescriptor = true;
            renewal.Arm();
            AdvanceClocks(
                TimeSpan.FromSeconds(35) - time.GetElapsedTime(episode.LeaseOperationStartedAt)
            );
            await flaky.RecoveryCasHeld.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(ZLinkObjectExecutionStatus.Paused, actor.ExecutionStatus);
            Assert.Equal(ZLinkObjectExecutionStatus.Paused, spot.ExecutionStatus);
            var rejectedCalls = 0;
            var pendingCount = actor._dispatchMailbox._queue.ApplicationPendingCount;
            var rejected = actor
                .ExecuteDispatchAsync(
                    _ =>
                    {
                        Interlocked.Increment(ref rejectedCalls);
                        return ValueTask.CompletedTask;
                    },
                    CancellationToken.None
                )
                .AsTask();
            Assert.True(rejected.IsCompleted);
            var rejection = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => rejected);
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, rejection.Kind);
            Assert.Equal(0, rejectedCalls);
            Assert.Equal(pendingCount, actor._dispatchMailbox._queue.ApplicationPendingCount);
            release.TrySetResult();
            await running.WaitAsync(TimeSpan.FromSeconds(5));
            await actor._dispatchMailbox._queue.RunLifecycleAsync(
                _ => ValueTask.CompletedTask,
                CancellationToken.None
            );
            Assert.False(pending.IsCompleted);
            Assert.Equal(0, calls);
            flaky.ReleaseRecoveryCas.TrySetResult();
            await flaky.RecoveryDescriptorStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(pending.IsCompleted);
            Assert.Equal(ZLinkObjectExecutionStatus.Paused, actor.ExecutionStatus);
            Assert.Equal(ZLinkObjectExecutionStatus.Paused, spot.ExecutionStatus);
            flaky.ReleaseRecoveryDescriptor.TrySetResult();
            await renewal.RenewedAsync();
            await pending.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(1, calls);
            Assert.True(locations.IsOwnerAdmissionOpen);
            Assert.Same(actorInstance, actor.Actor);
            Assert.Same(spotInstance, spot.Spot);
            Assert.Equal(factoryCalls, probe.FactoryCalls);
            Assert.NotEqual(originalOwner.LeaseGeneration, locations.OwnerToken.LeaseGeneration);
            Assert.Equal(2, flaky.ReplacementWrites);
            for (var index = 0; index < keys.Length; index++)
            {
                var current = Assert
                    .IsType<ZLinkAuthorityReadResult.Found>(
                        await store.ReadAuthorityAsync(keys[index])
                    )
                    .Snapshot;
                Assert.Equal(authorities[index].ObjectGeneration, current.ObjectGeneration);
                Assert.Equal(
                    authorities[index].AuthorityOwnerGeneration,
                    current.AuthorityOwnerGeneration
                );
                Assert.NotEqual(
                    authorities[index].OwnerLeaseGeneration,
                    current.OwnerLeaseGeneration
                );
            }
            Assert.Equal(ZLinkObjectExecutionStatus.Allowed, actor.ExecutionStatus);
            Assert.Equal(ZLinkObjectExecutionStatus.Allowed, spot.ExecutionStatus);
            Assert.Null(locations.GetHealthSnapshot().StoreOutage);
            Assert.Equal(0, discarded);

            var recoveredSpot = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(spotKey))
                .Snapshot;
            runtime.GetSpotNodeRuntime("outage-execution").Catalog.BeforeShutdownCloseForTest =
                activation =>
                {
                    if (!ReferenceEquals(activation, spot))
                        return ValueTask.CompletedTask;
                    shutdownCloseStarted.TrySetResult();
                    return new ValueTask(releaseShutdownClose.Task);
                };
            var stop = runtime.ForceStopAsync(CancellationToken.None).AsTask();
            await shutdownCloseStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            // Expire the recovered lease at the Store while the runtime is paused in close.
            storeTime.Advance(options.OwnerLeaseTtl);
            Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
                await store.ReadOwnerLeaseAsync(recoveredSpot.OwnerId)
            );
            releaseShutdownClose.TrySetResult();
            await stop.WaitAsync(TimeSpan.FromSeconds(5));
            var remainingSpot = Assert
                .IsType<ZLinkAuthorityReadResult.Found>(await store.ReadAuthorityAsync(spotKey))
                .Snapshot;
            Assert.Equal(recoveredSpot.StoreVersion, remainingSpot.StoreVersion);
        }
        finally
        {
            release.TrySetResult();
            flaky.ReleaseRecoveryCas.TrySetResult();
            flaky.ReleaseRecoveryDescriptor.TrySetResult();
            releaseShutdownClose.TrySetResult();
            flaky.Fail = false;
            try
            {
                await runtime.ForceStopAsync(CancellationToken.None);
            }
            finally
            {
                await locations.StopAsync();
            }
        }

        void AdvanceClocks(TimeSpan delta)
        {
            storeTime.Advance(delta);
            time.Advance(delta);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task StoreOutageRecovery_NotYet_DiscardsAtOriginalT(bool providerStore)
    {
        var time = new ControllableTimeProvider();
        IZLinkLocationRepository store = providerStore
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(time))
            : new ZLinkInMemoryLocationStore(time);
        var flaky = new OutageLeaseStore(store);
        var probe = new OutageExecutionProbe();
        var services = new ServiceCollection().AddSingleton(probe);
        ZLinkLocationOptions options = null!;
        services.AddZLinkFramework(builder =>
        {
            builder.DisableImplicitHandlerAutoRegistration();
            builder.UseTestLocationStore();
            builder.AddRelocationStore(new InMemoryRelocationStore());
            builder.UseTestTimeProvider(time);
            options = builder.ConfigureLocations();
            options.StoreOutageRetention = true;
            var server = builder
                .AddRouteMesh("outage-execution")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server();
            server.AddSpotFactory<OutageExecutionSpot>(
                "outage-execution",
                factory =>
                    factory
                        .ExecutionMode(ZLinkUserSpotExecutionMode.PerActor)
                        .RecreateOnRelocation()
            );
            server.AddEntrySpot<OutageExecutionEntry>();
            server.AddActorFactory<OutageExecutionActor, OutageExecutionActorFactory>(
                "outage-actor",
                factory => factory.DisableRelocation()
            );
        });
        services.AddSingleton<IZLinkLocationRepository>(flaky);
        services.AddSingleton(sp => new ZLinkLocationRuntime(options, flaky, time));
        await using var servicesProvider = services.BuildServiceProvider();
        servicesProvider.GetRequiredService<ZLinkFrameworkRegistration>().Locations._repository =
            flaky;
        var runtime = servicesProvider.GetRequiredService<ZLinkFrameworkRuntime>();
        var locations = servicesProvider.GetRequiredService<ZLinkLocationRuntime>();
        var hosted = servicesProvider
            .GetServices<IHostedService>()
            .Single(service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task<bool>? recovery = null;
        try
        {
            await servicesProvider
                .GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate("steady", "outage-execution")
                .InMesh("outage-execution")
                .Async();
            var spot = Assert.Single(runtime.GetSpotNodeRuntime("outage-execution").Spots);
            await servicesProvider
                .GetRequiredService<IZLinkActorManager>()
                .Create("steady-actor", "outage-actor")
                .InMesh("outage-execution")
                .Async();
            Assert.True(runtime.TryGetActorState("steady-actor", out var actor));
            var actorInstance = actor.Actor;
            var spotInstance = spot.Spot;
            var factoryCalls = probe.FactoryCalls;
            var originalOwner = locations.OwnerToken;
            var discarded = 0;
            locations.ExecutionsDiscarded += _ => discarded++;
            var renewal = new OwnerLeaseRenewalProbe(locations);
            var running = actor
                .ExecuteDispatchAsync(
                    async _ =>
                    {
                        entered.TrySetResult();
                        await release.Task;
                    },
                    CancellationToken.None
                )
                .AsTask();
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var calls = 0;
            var pending = actor
                .ExecuteDispatchAsync(
                    _ =>
                    {
                        Interlocked.Increment(ref calls);
                        return ValueTask.CompletedTask;
                    },
                    CancellationToken.None
                )
                .AsTask();
            flaky.OriginalLease = originalOwner.LeaseGeneration;
            time.Advance(TimeSpan.FromSeconds(1));
            flaky.Fail = true;
            Assert.False(await locations.RenewOwnerLeaseOnceAsync());
            var episode = locations.GetHealthSnapshot().StoreOutage!;
            flaky.Fail = false;
            time.Advance(
                TimeSpan.FromSeconds(31) - time.GetElapsedTime(episode.LeaseOperationStartedAt)
            );
            var claims = flaky.Claims;
            Assert.False(await locations.RenewOwnerLeaseOnceAsync());
            Assert.False(locations.GetHealthSnapshot().StoreOutage!.Discarded);
            Assert.Equal(0, discarded);
            Assert.False(locations.IsOwnerAdmissionOpen);
            Assert.Equal(claims, flaky.Claims);
            Assert.Equal(originalOwner, locations.OwnerToken);
            Assert.NotEqual(ZLinkObjectExecutionStatus.OwnershipLost, actor.ExecutionStatus);
            Assert.NotEqual(ZLinkObjectExecutionStatus.OwnershipLost, spot.ExecutionStatus);
            Assert.Same(actorInstance, actor.Actor);
            Assert.Same(spotInstance, spot.Spot);
            Assert.Equal(episode.ObservedAt, locations.GetHealthSnapshot().StoreOutage!.ObservedAt);
            Assert.Equal(
                episode.LeaseOperationStartedAt,
                locations.GetHealthSnapshot().StoreOutage!.LeaseOperationStartedAt
            );
            Assert.Equal(episode.Lifetime, locations.GetHealthSnapshot().StoreOutage!.Lifetime);
            time.Advance(
                TimeSpan.FromSeconds(35) - time.GetElapsedTime(episode.LeaseOperationStartedAt)
            );
            flaky.HoldRecoveryCas = true;
            flaky.HoldRecoveryDescriptor = true;
            recovery = locations.RenewOwnerLeaseOnceAsync().AsTask();
            await flaky.RecoveryCasHeld.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await flaky.SecondReplacementWriteStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Equal(ZLinkObjectExecutionStatus.Paused, actor.ExecutionStatus);
            Assert.Equal(ZLinkObjectExecutionStatus.Paused, spot.ExecutionStatus);
            var rejectedCalls = 0;
            var pendingCount = actor._dispatchMailbox._queue.ApplicationPendingCount;
            var rejected = actor
                .ExecuteDispatchAsync(
                    _ =>
                    {
                        Interlocked.Increment(ref rejectedCalls);
                        return ValueTask.CompletedTask;
                    },
                    CancellationToken.None
                )
                .AsTask();
            Assert.True(rejected.IsCompleted);
            var rejection = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => rejected);
            Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, rejection.Kind);
            Assert.Equal(0, rejectedCalls);
            Assert.Equal(pendingCount, actor._dispatchMailbox._queue.ApplicationPendingCount);
            release.TrySetResult();
            await running.WaitAsync(TimeSpan.FromSeconds(5));
            await actor._dispatchMailbox._queue.RunLifecycleAsync(
                _ => ValueTask.CompletedTask,
                CancellationToken.None
            );
            Assert.False(pending.IsCompleted);
            time.Advance(
                episode.Lifetime
                    - time.GetElapsedTime(episode.LeaseOperationStartedAt)
                    - TimeSpan.FromTicks(1)
            );
            Assert.False(locations.GetHealthSnapshot().StoreOutage!.Discarded);
            Assert.Equal(0, discarded);
            Assert.False(pending.IsCompleted);
            time.Advance(TimeSpan.FromTicks(1));
            var outageAtT = locations.GetHealthSnapshot().StoreOutage;
            Assert.NotNull(outageAtT);
            Assert.Equal(episode.ObservedAt, outageAtT.ObservedAt);
            Assert.Equal(episode.LeaseOperationStartedAt, outageAtT.LeaseOperationStartedAt);
            Assert.True(outageAtT.Discarded);
            renewal.Arm();
            Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, actor.ExecutionStatus);
            Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, spot.ExecutionStatus);
            var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                pending.WaitAsync(TimeSpan.FromSeconds(5))
            );
            Assert.Equal(ZLinkFrameworkErrorKind.NotFound, error.Kind);
            flaky.ReleaseRecoveryCas.TrySetResult();
            flaky.ReleaseRecoveryDescriptor.TrySetResult();
            await recovery.WaitAsync(TimeSpan.FromSeconds(5));
            OwnerLeaseRenewalProbe.MakeHeartbeatDue(time, options);
            await renewal.RenewedAsync();
            Assert.Equal(0, calls);
            Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, actor.ExecutionStatus);
            Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, spot.ExecutionStatus);
            Assert.Equal(factoryCalls, probe.FactoryCalls);
        }
        finally
        {
            release.TrySetResult();
            flaky.ReleaseRecoveryCas.TrySetResult();
            flaky.ReleaseRecoveryDescriptor.TrySetResult();
            if (recovery is not null)
                await recovery;
            flaky.Fail = false;
            await runtime.ForceStopAsync(CancellationToken.None);
            await locations.StopAsync();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task StoreOutageRetention_Renewal_Before_T_Closes_Episode(bool provider)
    {
        var time = new ControllableTimeProvider();
        IZLinkLocationRepository store = provider
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(time))
            : new ZLinkInMemoryLocationStore(time);
        var flaky = new OutageLeaseStore(store);
        var options = new ZLinkLocationOptions { StoreOutageRetention = true };
        await using var runtime = new ZLinkLocationRuntime(options, flaky, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        time.AdvanceMonotonic(TimeSpan.FromSeconds(1));
        flaky.Fail = true;
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        time.AdvanceMonotonic(
            options.OwnerLeaseTtl - options.OwnerLeaseFencingMargin - TimeSpan.FromSeconds(2)
        );
        flaky.Fail = false;
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.Null(runtime.GetHealthSnapshot().StoreOutage);
        time.AdvanceMonotonic(TimeSpan.FromSeconds(1));
        Assert.Null(runtime.GetHealthSnapshot().StoreOutage);
        Assert.Equal(1, time.ActiveTimerCount);
        var remaining =
            options.OwnerLeaseTtl - options.OwnerLeaseFencingMargin - TimeSpan.FromSeconds(1);
        await time.AdvanceMonotonicAndFireTimerAsync(remaining, remaining);
        Assert.False(runtime.IsExecutionAllowed(new object()));
        Assert.False(runtime.IsOwnerAdmissionOpen);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task StoreOutageRetention_Default_And_Definitive_Response_Do_Not_Open_Episode()
    {
        Assert.False(new ZLinkLocationOptions().StoreOutageRetention);
        var time = new ControllableTimeProvider();
        var flaky = new OutageLeaseStore(new ZLinkInMemoryLocationStore(time));
        await using var runtime = new ZLinkLocationRuntime(new ZLinkLocationOptions(), flaky, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        flaky.Stale = true;
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.Null(runtime.GetHealthSnapshot().StoreOutage);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task StoreOutageRetention_Read_Failure_Freezes_T_Across_Late_Claim(bool provider)
    {
        var time = new ControllableTimeProvider();
        IZLinkLocationRepository store = provider
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(time))
            : new ZLinkInMemoryLocationStore(time);
        var flaky = new OutageLeaseStore(store) { HoldClaim = true };
        var options = new ZLinkLocationOptions { StoreOutageRetention = true };
        await using var runtime = new ZLinkLocationRuntime(options, flaky, time);
        var lateClaim = runtime.RenewOwnerLeaseOnceAsync().AsTask();
        await flaky.ClaimStarted.Task;
        flaky.HoldClaim = false;
        flaky.ConflictClaim = true;
        flaky.HoldRead = true;
        var confirmation = runtime.RenewOwnerLeaseOnceAsync().AsTask();
        await flaky.ReadStarted.Task;
        flaky.ConflictClaim = false;
        flaky.HoldRead = false;
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        time.AdvanceMonotonic(TimeSpan.FromSeconds(1));
        flaky.FailRead = true;
        flaky.ReleaseRead.TrySetResult();
        await Assert.ThrowsAsync<ZLinkOwnerLeaseClaimRejectedException>(() => confirmation);
        var episode = runtime.GetHealthSnapshot().StoreOutage;
        Assert.NotNull(episode);
        var retentionLifetime =
            options.OwnerLeaseTtl
            + options.OwnerLeaseFencingMargin
            + options.OwnerLeaseFencingMargin;
        Assert.Equal(0, episode.LeaseOperationStartedAt);
        Assert.Equal(retentionLifetime, episode.Lifetime);
        flaky.ReleaseClaim.TrySetResult();
        Assert.True(await lateClaim);
        Assert.Equal(episode, runtime.GetHealthSnapshot().StoreOutage);
        time.AdvanceMonotonic(
            retentionLifetime
                - time.GetElapsedTime(episode.LeaseOperationStartedAt)
                - TimeSpan.FromTicks(1)
        );
        Assert.False(runtime.GetHealthSnapshot().StoreOutage!.Discarded);
        time.AdvanceMonotonic(TimeSpan.FromTicks(1));
        Assert.True(runtime.GetHealthSnapshot().StoreOutage!.Discarded);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task StoreOutageRetention_Late_Renew_Cannot_Undo_Original_T(bool provider)
    {
        var time = new ControllableTimeProvider();
        IZLinkLocationRepository store = provider
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(time))
            : new ZLinkInMemoryLocationStore(time);
        var flaky = new OutageLeaseStore(store);
        var options = new ZLinkLocationOptions();
        var admissionLifetime = options.OwnerLeaseTtl - options.OwnerLeaseFencingMargin;
        await using var runtime = new ZLinkLocationRuntime(options, flaky, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        time.AdvanceMonotonic(admissionLifetime - TimeSpan.FromSeconds(1));
        flaky.HoldRenew = true;
        var lateRenew = runtime.RenewOwnerLeaseOnceAsync().AsTask();
        await flaky.RenewStarted.Task;
        flaky.Fail = true;
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        var episode = runtime.GetHealthSnapshot().StoreOutage;
        time.AdvanceMonotonic(TimeSpan.FromSeconds(1));
        Assert.True(runtime.GetHealthSnapshot().StoreOutage!.Discarded);
        flaky.ReleaseRenew.TrySetResult();
        Assert.True(await lateRenew);
        Assert.True(runtime.IsOwnerAdmissionOpen);
        Assert.Equal(episode! with { Discarded = true }, runtime.GetHealthSnapshot().StoreOutage);
    }

    [Fact]
    public async Task StoreOutageRetention_Missing_Read_And_Conflict_Are_Definitive()
    {
        var time = new ControllableTimeProvider();
        var flaky = new OutageLeaseStore(new ZLinkInMemoryLocationStore(time))
        {
            ConflictClaim = true,
            HoldRead = true,
        };
        await using var runtime = new ZLinkLocationRuntime(new ZLinkLocationOptions(), flaky, time);
        var confirmation = runtime.RenewOwnerLeaseOnceAsync().AsTask();
        await flaky.ReadStarted.Task;
        flaky.ConflictClaim = false;
        flaky.HoldRead = false;
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        flaky.MissingRead = true;
        flaky.ReleaseRead.TrySetResult();
        await Assert.ThrowsAsync<ZLinkOwnerLeaseClaimRejectedException>(() => confirmation);
        Assert.Null(runtime.GetHealthSnapshot().StoreOutage);
        Assert.True(runtime.IsExecutionAllowed(new object()));
        Assert.Equal(1, time.ActiveTimerCount);
    }

    [Fact]
    public async Task StoreOutageRetention_General_Store_Read_Failure_Does_Not_Open_Episode()
    {
        var time = new ControllableTimeProvider();
        var services = new ServiceCollection();
        services.AddZLinkFramework(builder =>
        {
            builder.UseTestTimeProvider(time);
            builder.UseTestLocationStore();
        });
        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkLocationRuntime>();
        var health = provider.GetRequiredService<ZLinkLocationStoreHealth>();
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var activeTimers = time.ActiveTimerCount;
        await Assert.ThrowsAsync<TimeoutException>(() =>
            ZLinkLocationStoreRead
                .ExecuteAsync<ZLinkOwnerLeaseReadResult>(
                    health,
                    "read",
                    default,
                    _ =>
                        ValueTask.FromException<ZLinkOwnerLeaseReadResult>(
                            new TimeoutException("read failed")
                        )
                )
                .AsTask()
        );
        Assert.Null(runtime.GetHealthSnapshot().StoreOutage);
        Assert.Equal(activeTimers, time.ActiveTimerCount);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task StoreOutageRetention_Uses_Request_Start_And_Injected_Timeout(
        bool provider,
        bool retention
    )
    {
        var time = new ControllableTimeProvider();
        IZLinkLocationRepository store = provider
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(time))
            : new ZLinkInMemoryLocationStore(time);
        var flaky = new OutageLeaseStore(store) { HoldClaim = true };
        var options = new ZLinkLocationOptions { StoreOutageRetention = retention };
        await using var runtime = new ZLinkLocationRuntime(options, flaky, time);
        var initialClaim = runtime.RenewOwnerLeaseOnceAsync().AsTask();
        await flaky.ClaimStarted.Task;
        time.AdvanceMonotonic(TimeSpan.FromSeconds(2));
        flaky.ReleaseClaim.TrySetResult();
        Assert.True(await initialClaim);
        flaky.HoldRenew = true;
        var renew = runtime.RenewOwnerLeaseOnceAsync().AsTask();
        await flaky.RenewStarted.Task;
        time.AdvanceMonotonic(TimeSpan.FromSeconds(3));
        Assert.False(await renew);
        var episode = runtime.GetHealthSnapshot().StoreOutage;
        Assert.NotNull(episode);
        Assert.Equal(0, episode.LeaseOperationStartedAt);
        Assert.Equal(TimeSpan.FromSeconds(5).Ticks, episode.ObservedAt);
        var cutoff = retention
            ? options.OwnerLeaseTtl
                + options.OwnerLeaseFencingMargin
                + options.OwnerLeaseFencingMargin
            : options.OwnerLeaseTtl - options.OwnerLeaseFencingMargin;
        Assert.Equal(cutoff, episode.Lifetime);
        time.AdvanceMonotonic(cutoff - TimeSpan.FromSeconds(5) - TimeSpan.FromTicks(1));
        Assert.False(runtime.GetHealthSnapshot().StoreOutage!.Discarded);
        time.AdvanceMonotonic(TimeSpan.FromTicks(1));
        Assert.True(runtime.GetHealthSnapshot().StoreOutage!.Discarded);
        flaky.ReleaseRenew.TrySetResult();
    }

    [Fact]
    public async Task StoreOutageRetention_Builder_Option_Is_Frozen_At_Startup()
    {
        var services = new ServiceCollection();
        ZLinkLocationOptions configured = null!;
        services.AddZLinkFramework(builder =>
        {
            builder.UseTestTimeProvider(new ControllableTimeProvider());
            builder.UseTestLocationStore();
            configured = builder.ConfigureLocations();
            Assert.False(configured.StoreOutageRetention);
            configured.StoreOutageRetention = true;
        });
        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkLocationRuntime>();
        await runtime.StartAsync(RoutingId.From("retention-startup"));
        Assert.True(configured.StoreOutageRetention);
        Assert.Throws<InvalidOperationException>(() => configured.StoreOutageRetention = false);
        await runtime.StopAsync();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task StoreOutageRetention_Deadline_Does_Not_Inherit_Owner_Lane(bool provider)
    {
        var time = new ContextCapturingTimeProvider();
        IZLinkLocationRepository store = provider
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(time))
            : new ZLinkInMemoryLocationStore(time);
        var flaky = new OutageLeaseStore(store);
        var options = new ZLinkLocationOptions();
        var admissionLifetime = options.OwnerLeaseTtl - options.OwnerLeaseFencingMargin;
        await using var runtime = new ZLinkLocationRuntime(options, flaky, time);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        flaky.Fail = true;
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        time.Clock.AdvanceMonotonic(admissionLifetime);
        Assert.True(runtime.GetHealthSnapshot().StoreOutage!.Discarded);
    }

    [Theory]
    [InlineData(false, false, ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(false, false, ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(false, true, ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(false, true, ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(true, false, ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(true, false, ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(true, true, ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(true, true, ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task StoreOutageExecution_T_Discards_Published_Spot_Without_A_Turn(
        bool providerStore,
        bool retention,
        ZLinkUserSpotExecutionMode mode
    )
    {
        var time = new ControllableTimeProvider();
        IZLinkLocationRepository store = providerStore
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(time))
            : new ZLinkInMemoryLocationStore(time);
        var flaky = new OutageLeaseStore(store);
        var probe = new OutageExecutionProbe();
        var services = new ServiceCollection().AddSingleton(probe);
        ZLinkLocationOptions options = null!;
        services.AddZLinkFramework(builder =>
        {
            builder.DisableImplicitHandlerAutoRegistration();
            builder.UseTestLocationStore();
            builder.AddRelocationStore(new InMemoryRelocationStore());
            builder.UseTestTimeProvider(time);
            options = builder.ConfigureLocations();
            options.StoreOutageRetention = retention;
            var server = builder
                .AddRouteMesh("outage-execution")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server();
            server.AddSpotFactory<OutageExecutionSpot>(
                "outage-execution",
                factory => factory.ExecutionMode(mode).RecreateOnRelocation()
            );
            server.AddEntrySpot<OutageExecutionEntry>();
            server.AddActorFactory<OutageExecutionActor, OutageExecutionActorFactory>(
                "outage-actor",
                factory => factory.DisableRelocation()
            );
        });
        services.AddSingleton<IZLinkLocationRepository>(flaky);
        services.AddSingleton(sp => new ZLinkLocationRuntime(options, flaky, time));
        await using var servicesProvider = services.BuildServiceProvider();
        servicesProvider.GetRequiredService<ZLinkFrameworkRegistration>().Locations._repository =
            flaky;
        var runtime = servicesProvider.GetRequiredService<ZLinkFrameworkRuntime>();
        var locations = servicesProvider.GetRequiredService<ZLinkLocationRuntime>();
        var hosted = servicesProvider
            .GetServices<IHostedService>()
            .Single(service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None);
        var renewal = new OwnerLeaseRenewalProbe(locations);
        Task? running = null;
        Task<ZLinkActorCreateResult>? pendingCreation = null;
        Task? closing = null;
        ZLinkActorRuntimeState? moving = null;
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            await servicesProvider
                .GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate("steady", "outage-execution")
                .InMesh("outage-execution")
                .Async();
            var activation = Assert.Single(runtime.GetSpotNodeRuntime("outage-execution").Spots);
            var spot = Assert.IsType<OutageExecutionSpot>(activation.Spot);
            var actors = servicesProvider.GetRequiredService<IZLinkActorManager>();
            await actors.Create("steady-actor", "outage-actor").InMesh("outage-execution").Async();
            Assert.True(runtime.TryGetActorState("steady-actor", out var actor));
            actor.JoinSpot(activation);
            var closingResult = await servicesProvider
                .GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate("closing", "outage-execution")
                .InMesh("outage-execution")
                .Async();
            var closingActivation = runtime
                .GetSpotNodeRuntime("outage-execution")
                .Spots.Single(item => item.SpotId == "closing");
            closing = servicesProvider
                .GetRequiredService<IZLinkSpotManager>()
                .CloseAsync(closingResult.Spot)
                .AsTask();
            await probe.ClosingEntered.Task;
            await actors.Create("lost-actor", "outage-actor").InMesh("outage-execution").Async();
            Assert.True(runtime.TryGetActorState("lost-actor", out var lostActor));
            lostActor.JoinSpot(activation);
            await actors.Create("moving", "outage-actor").InMesh("outage-execution").Async();
            Assert.True(runtime.TryGetActorState("moving", out moving));
            moving.Handoff.BeginCapture();
            await actors.Create("moving-member", "outage-actor").InMesh("outage-execution").Async();
            Assert.True(runtime.TryGetActorState("moving-member", out var movingMember));
            movingMember.JoinSpot(activation);
            movingMember.Handoff.BeginCapture();
            pendingCreation = actors
                .Create("late", "outage-actor")
                .InMesh("outage-execution")
                .Async()
                .AsTask();
            await probe.CreatingEntered.Task;
            Assert.True(runtime.TryGetActorState("late", out var lateActor));
            await actors.Create("direct-actor", "outage-actor").InMesh("outage-execution").Async();
            var rows = servicesProvider.GetRequiredService<ZLinkStoreLocationResolvers>();
            var directRoute = Assert.IsType<ZLinkResolvedActorLocation>(
                await rows.ResolveActorRowAsync(new ZLinkActorLocationKey("direct-actor"))
            );
            var client = new ZLinkActorClient(runtime);
            async ValueTask<OutageExecutionReply> PingActor() =>
                await client
                    .RequestToActorExact(
                        directRoute.MeshName,
                        directRoute.ActorRef,
                        directRoute.OwnerNodeGeneration,
                        directRoute.AuthorityOwnerGeneration,
                        checked((ulong)directRoute.LeaseGeneration),
                        "ping"
                    )
                    .Async<OutageExecutionReply>();
            async ValueTask<OutageExecutionReply> PingSpot() =>
                await new ZLinkInstanceSpotRequestCall<string>(
                    runtime,
                    "steady",
                    "ping"
                ).Async<OutageExecutionReply>();
            Assert.Equal(1, (await PingActor()).Count);
            Assert.Equal(1, (await PingSpot()).Count);
            Assert.NotNull(await rows.ResolveSpotRowAsync(new ZLinkSpotLocationKey("steady")));
            time.AdvanceMonotonic(TimeSpan.FromSeconds(1));
            flaky.Fail = true;
            Assert.False(await locations.RenewOwnerLeaseOnceAsync());
            var episode = locations.GetHealthSnapshot().StoreOutage!;
            Assert.Contains(actor, episode.Executions);
            Assert.Contains(activation, episode.Executions);
            Assert.DoesNotContain(lateActor, episode.Executions);
            Assert.DoesNotContain(moving, episode.Executions);
            Assert.DoesNotContain(movingMember, episode.Executions);
            Assert.DoesNotContain(closingActivation, episode.Executions);
            probe.ReleaseClosing.TrySetResult();
            await closing;
            probe.ReleaseCreating.TrySetResult();
            await pendingCreation;
            Assert.NotNull(lateActor.Actor);
            lateActor.JoinSpot(activation);
            var remaining = episode.Lifetime - time.GetElapsedTime(episode.LeaseOperationStartedAt);
            time.AdvanceMonotonic(remaining - TimeSpan.FromTicks(1));
            Assert.False(locations.GetHealthSnapshot().StoreOutage!.Discarded);
            var messages = 0;
            await actor.ExecuteDispatchAsync(
                _ =>
                {
                    messages++;
                    return ValueTask.CompletedTask;
                },
                CancellationToken.None
            );
            Assert.Equal(1, messages);
            Assert.Equal(2, (await PingActor()).Count);
            // Routing §2: a positive route cache entry is usable only until the owner's
            // admission deadline, and Location runtime §5.1 excludes new route lookups
            // after it. With retention the deadline has passed here, so a public Spot
            // request that resolves its route by ID is refused; without retention the
            // clock is still inside the admission window.
            if (retention)
            {
                var closed = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                    await PingSpot()
                );
                Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, closed.Kind);
            }
            else
                Assert.Equal(2, (await PingSpot()).Count);
            var timer = Assert.IsType<ZLinkTimer>(spot.Timer);
            await spot.FirstTick.Task;
            Assert.Equal(1, spot.Ticks);
            if (retention)
            {
                Assert.False(locations.IsOwnerAdmissionOpen);
                Assert.NotEqual(ZLinkObjectExecutionStatus.Allowed, lateActor.ExecutionStatus);
                await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    lateActor
                        .ExecuteDispatchAsync(
                            _ =>
                                throw new InvalidOperationException(
                                    "An unretained Actor must not enter its handler."
                                ),
                            CancellationToken.None
                        )
                        .AsTask()
                );
                var calls = probe.FactoryCalls;
                var createClosed = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    actors
                        .Create("denied", "outage-actor")
                        .InMesh("outage-execution")
                        .Async()
                        .AsTask()
                );
                Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, createClosed.Kind);
                Assert.Equal(calls, probe.FactoryCalls);
                // Routing §2: the cached route ended at the admission deadline.
                var cachedRouteClosed = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    rows.ResolveSpotRowAsync(new ZLinkSpotLocationKey("steady")).AsTask()
                );
                Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, cachedRouteClosed.Kind);
                var uncachedRouteClosed = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    rows.ResolveSpotRowAsync(new ZLinkSpotLocationKey("uncached")).AsTask()
                );
                Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, uncachedRouteClosed.Kind);
                var relocationClosed = Assert.Throws<ZLinkFrameworkException>(
                    locations.EnsureRelocationAdmissionOpen
                );
                Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, relocationClosed.Kind);
                using var operation = (
                    await runtime.TryAdmitInboundOperationAsync(countAsRequest: false)
                ).Enter();
                var spotCreateClosed = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                    runtime
                        .GetOrCreateAsync<OutageExecutionSpot>("new", ZLinkMessage.Empty)
                        .AsTask()
                );
                Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, spotCreateClosed.Kind);
            }
            // The Store answers again for one write, which finds that the authority is gone.
            flaky.Fail = false;
            var lostKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey("lost-actor");
            var repository = runtime.Registration.Locations.ResolveStore()!;
            Assert.IsType<ZLinkAuthorityCompareExchangeResult.Deleted>(
                await repository.CompareExchangeAuthorityAsync(
                    lostKey,
                    Assert
                        .IsType<ZLinkAuthorityReadResult.Found>(
                            await repository.ReadAuthorityAsync(lostKey)
                        )
                        .Snapshot.StoreVersion,
                    new ZLinkAuthorityMutation.Delete()
                )
            );
            await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await runtime.LocationLifecycle!.ActorOwnership.NotifyActorLeftSpotAsync(
                    "lost-actor"
                )
            );
            flaky.Fail = true;
            Assert.True(lostActor.ContextInvalidated);
            Assert.False(activation.IsDisposed);
            Assert.False(actor.ContextInvalidated);
            await runtime.DiscardLocationExecutionAsync(lostActor);
            var record = new OutageExecutionRecord(lostActor);
            await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                activation
                    ._serial.ExecuteActorAsync(
                        "lost-actor",
                        static (_, item, _) =>
                        {
                            item.HandlerCalls++;
                            return ValueTask.CompletedTask;
                        },
                        record,
                        CancellationToken.None
                    )
                    .AsTask()
            );
            Assert.Equal(0, record.HandlerCalls);
            var entered = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            running = actor
                .ExecuteDispatchAsync(
                    async _ =>
                    {
                        entered.TrySetResult();
                        await release.Task;
                    },
                    CancellationToken.None
                )
                .AsTask();
            await entered.Task;
            var queued = actor
                .ExecuteDispatchAsync(
                    _ =>
                    {
                        messages++;
                        return ValueTask.CompletedTask;
                    },
                    CancellationToken.None
                )
                .AsTask();
            time.AdvanceMonotonic(TimeSpan.FromTicks(1));
            Assert.True(locations.GetHealthSnapshot().StoreOutage!.Discarded);
            Assert.True(activation.IsDisposed);
            Assert.True(actor.ContextInvalidated);
            Assert.True(lateActor.ContextInvalidated);
            Assert.False(moving.ContextInvalidated);
            Assert.True(movingMember.ContextInvalidated);
            release.TrySetResult();
            await running;
            await Assert.ThrowsAsync<ZLinkFrameworkException>(() => queued);
            await runtime.DiscardLocationExecutionAsync(actor);
            await activation.DisposeAsync();
            Assert.Null(actor.Actor);
            Assert.Null(movingMember.Actor);
            Assert.True(timer.IsDisposed);
            Assert.Equal(1, messages);
            Assert.Equal(1, spot.Ticks);
            renewal.Arm();
            flaky.Fail = false;
            OwnerLeaseRenewalProbe.MakeHeartbeatDue(time, options);
            await renewal.RenewedAsync();
            Assert.True(locations.IsOwnerAdmissionOpen);
            Assert.NotEqual(ZLinkObjectExecutionStatus.Allowed, actor.ExecutionStatus);
            Assert.False(activation.IsLocationExecutionAllowed);
            await timer.NotifyDueAsync(2);
            Assert.Equal(1, spot.Ticks);
        }
        finally
        {
            release.TrySetResult();
            probe.ReleaseCreating.TrySetResult();
            probe.ReleaseClosing.TrySetResult();
            if (closing is not null)
                await closing;
            if (pendingCreation is not null)
                await pendingCreation;
            if (running is not null)
                await running;
            if (locations.GetHealthSnapshot().StoreOutage is { Discarded: false } pending)
                time.AdvanceMonotonic(
                    pending.Lifetime - time.GetElapsedTime(pending.LeaseOperationStartedAt)
                );
            if (moving is not null)
                await runtime.DiscardLocationExecutionAsync(moving);
            flaky.Fail = false;
            await runtime.ForceStopAsync(CancellationToken.None);
            await locations.StopAsync();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task StoreOutageExecution_Definitive_Owner_Loss_Discards_Before_T(
        bool providerStore
    )
    {
        var time = new ControllableTimeProvider();
        IZLinkLocationRepository store = providerStore
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(time))
            : new ZLinkInMemoryLocationStore(time);
        var flaky = new OutageLeaseStore(store);
        await using var locations = new ZLinkLocationRuntime(
            new ZLinkLocationOptions { StoreOutageRetention = true },
            flaky,
            time
        );
        await using var services = new ServiceCollection()
            .AddSingleton(locations)
            .BuildServiceProvider();
        var actor = new ZLinkActorRuntimeState("stale-owner", services: services);
        actor.BindActorInstance(new Runtime.EntrySpotActorDispatchTests.ProbeActor("stale-owner"));
        var creating = new ZLinkActorRuntimeState("creating-owner", services: services);
        var moving = new ZLinkActorRuntimeState("moving-owner", services: services);
        moving.BindActorInstance(
            new Runtime.EntrySpotActorDispatchTests.ProbeActor("moving-owner")
        );
        moving.Handoff.BeginCapture();
        locations.CaptureExecutions = () => new HashSet<object> { actor, creating, moving };
        ValueTask cleanup = default;
        locations.ExecutionsDiscarded += executions =>
        {
            Assert.Contains(creating, executions);
            Assert.Contains(moving, executions);
            cleanup = new ValueTask(
                Task.WhenAll(
                    executions
                        .OfType<ZLinkActorRuntimeState>()
                        .Select(state =>
                            state.InvalidateRuntimeGenerationAfterDispatchesAsync().AsTask()
                        )
                )
            );
        };
        Assert.True(await locations.RenewOwnerLeaseOnceAsync());
        var fenced = new ZLinkActorRuntimeState("already-fenced", services: services);
        fenced.BindActorInstance(
            new Runtime.EntrySpotActorDispatchTests.ProbeActor("already-fenced")
        );
        fenced.FenceRuntimeGeneration();
        Assert.NotEqual(ZLinkObjectExecutionStatus.Allowed, fenced.ExecutionStatus);
        await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            fenced
                .ExecuteDispatchAsync(
                    _ =>
                        throw new InvalidOperationException(
                            "A fenced Actor must not start a handler."
                        ),
                    CancellationToken.None
                )
                .AsTask()
        );
        await fenced.InvalidateRuntimeGenerationAfterDispatchesAsync();
        time.AdvanceMonotonic(TimeSpan.FromSeconds(1));
        flaky.Stale = true;
        Assert.False(await locations.RenewOwnerLeaseOnceAsync());
        Assert.Null(locations.GetHealthSnapshot().StoreOutage);
        Assert.False(locations.IsOwnerAdmissionOpen);
        Assert.True(actor.ContextInvalidated);
        Assert.True(creating.ContextInvalidated);
        Assert.True(moving.ContextInvalidated);
        await cleanup;
        Assert.Null(actor.Actor);
        flaky.Stale = false;
        Assert.True(await locations.RenewOwnerLeaseOnceAsync());
        Assert.NotEqual(ZLinkObjectExecutionStatus.Allowed, actor.ExecutionStatus);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task StoreOutageExecution_Late_Completion_Cannot_Resume_After_Recovery(
        bool providerStore,
        bool sharedGate
    )
    {
        var time = new ControllableTimeProvider();
        IZLinkLocationRepository store = providerStore
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(time))
            : new ZLinkInMemoryLocationStore(time);
        var flaky = new OutageLeaseStore(store);
        await using var locations = new ZLinkLocationRuntime(
            new ZLinkLocationOptions { StoreOutageRetention = true },
            flaky,
            time
        );
        await using var services = new ServiceCollection()
            .AddSingleton(locations)
            .BuildServiceProvider();
        var actor = new ZLinkActorRuntimeState("late-completion", services: services);
        actor.BindActorInstance(
            new Runtime.EntrySpotActorDispatchTests.ProbeActor("late-completion")
        );
        locations.CaptureExecutions = () => new HashSet<object> { actor };
        ValueTask cleanup = default;
        locations.ExecutionsDiscarded += _ =>
            cleanup = actor.InvalidateRuntimeGenerationAfterDispatchesAsync();
        Assert.True(await locations.RenewOwnerLeaseOnceAsync());
        var owner = locations.OwnerToken;
        using var errors = new ZLinkRuntimeErrorSink();
        await using var queue = new ZLinkSerialExecutionQueue(
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None, new object()),
            errors,
            CancellationToken.None,
            ZLinkExecutionLanePolicy.Default,
            sharedGate: sharedGate,
            executionAllowed: () => actor.ExecutionStatus
        );
        var entered = new TaskCompletionSource<ZLinkSerialTurn>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var reply = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var continuationRan = false;
        var item = await queue.PostAsync(
            async _ =>
            {
                var turn = Assert.IsType<ZLinkSerialTurn>(ZLinkSerialTurn.Current);
                entered.TrySetResult(turn);
                await turn.YieldFrameworkCallAsync(
                    _ => new ValueTask(reply.Task),
                    CancellationToken.None
                );
                continuationRan = true;
            },
            CancellationToken.None
        );
        try
        {
            await (await entered.Task).Suspended;
            time.AdvanceMonotonic(TimeSpan.FromSeconds(1));
            flaky.Fail = true;
            Assert.False(await locations.RenewOwnerLeaseOnceAsync());
            var episode = locations.GetHealthSnapshot().StoreOutage!;
            time.AdvanceMonotonic(
                episode.Lifetime - time.GetElapsedTime(episode.LeaseOperationStartedAt)
            );
            Assert.True(actor.ContextInvalidated);
            await cleanup;
            flaky.Fail = false;
            await locations.StartAsync(RoutingId.From("rejoined-after-outage"));
            Assert.True(locations.IsOwnerAdmissionOpen);
            Assert.NotEqual(owner, locations.OwnerToken);
            reply.TrySetResult();
            await Assert.ThrowsAsync<ZLinkFrameworkException>(() => item.Completion);
            Assert.False(continuationRan);
            Assert.Null(actor.Actor);
        }
        finally
        {
            reply.TrySetResult();
        }
    }

    [Theory]
    [InlineData(false, 0)]
    [InlineData(true, 0)]
    [InlineData(false, 1)]
    [InlineData(true, 1)]
    [InlineData(false, 2)]
    [InlineData(true, 2)]
    [InlineData(false, 3)]
    [InlineData(true, 3)]
    public async Task StoreOutageReview_Pending_Actor_And_Spot_Report_OwnershipLost(
        bool providerStore,
        int scenario
    )
    {
        var time = new ControllableTimeProvider();
        IZLinkLocationRepository store = providerStore
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore(time))
            : new ZLinkInMemoryLocationStore(time);
        var flaky = new OutageLeaseStore(store);
        var probe = new OutageExecutionProbe();
        var services = new ServiceCollection().AddSingleton(probe);
        ZLinkLocationOptions options = null!;
        services.AddZLinkFramework(builder =>
        {
            builder.DisableImplicitHandlerAutoRegistration();
            builder.UseTestLocationStore();
            builder.AddRelocationStore(new InMemoryRelocationStore());
            builder.UseTestTimeProvider(time);
            options = builder.ConfigureLocations();
            options.StoreOutageRetention = true;
            var server = builder
                .AddRouteMesh("outage-execution")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server();
            server.AddSpotFactory<OutageExecutionSpot>(
                "outage-execution",
                factory =>
                    factory
                        .ExecutionMode(ZLinkUserSpotExecutionMode.SpotWide)
                        .RecreateOnRelocation()
            );
            server.AddEntrySpot<OutageExecutionEntry>();
            server.AddActorFactory<OutageExecutionActor, OutageExecutionActorFactory>(
                "outage-actor",
                factory => factory.DisableRelocation()
            );
        });
        services.AddSingleton<IZLinkLocationRepository>(flaky);
        services.AddSingleton(sp => new ZLinkLocationRuntime(options, flaky, time));
        await using var servicesProvider = services.BuildServiceProvider();
        servicesProvider.GetRequiredService<ZLinkFrameworkRegistration>().Locations._repository =
            flaky;
        var runtime = servicesProvider.GetRequiredService<ZLinkFrameworkRuntime>();
        var locations = servicesProvider.GetRequiredService<ZLinkLocationRuntime>();
        var hosted = servicesProvider
            .GetServices<IHostedService>()
            .Single(service => service is ZLinkFrameworkHostedService);
        var renewal = new OwnerLeaseRenewalProbe(locations);
        await hosted.StartAsync(CancellationToken.None);
        var reply = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var errors = new ZLinkRuntimeErrorSink();
        var queues = new List<ZLinkSerialExecutionQueue>();
        var runningTasks = new List<Task>();
        try
        {
            await servicesProvider
                .GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate("outcome-spot", "outage-execution")
                .InMesh("outage-execution")
                .Async();
            var spot = Assert.Single(runtime.GetSpotNodeRuntime("outage-execution").Spots);
            await servicesProvider
                .GetRequiredService<IZLinkActorManager>()
                .Create("outcome-actor", "outage-actor")
                .InMesh("outage-execution")
                .Async();
            Assert.True(runtime.TryGetActorState("outcome-actor", out var actor));
            var pending = new List<Task>();
            var continued = 0;
            foreach (
                var status in new Func<ZLinkObjectExecutionStatus>[]
                {
                    () => actor.ExecutionStatus,
                    () => spot.ExecutionStatus,
                }
            )
            {
                var queue = new ZLinkSerialExecutionQueue(
                    new ZLinkRuntimeTaskRunner(errors, CancellationToken.None, new object()),
                    errors,
                    CancellationToken.None,
                    ZLinkExecutionLanePolicy.Default,
                    sharedGate: true,
                    executionAllowed: status
                );
                queues.Add(queue);
                var entered = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                var running = await queue.PostAsync(
                    async _ =>
                    {
                        entered.TrySetResult();
                        await reply.Task;
                    },
                    CancellationToken.None
                );
                await entered.Task;
                var item = await queue.PostAsync(
                    _ =>
                    {
                        Interlocked.Increment(ref continued);
                        return ValueTask.CompletedTask;
                    },
                    CancellationToken.None
                );
                pending.Add(item.Completion);
                runningTasks.Add(running.Completion);
            }
            var owner = locations.OwnerToken;
            flaky.OriginalLease = owner.LeaseGeneration;
            time.Advance(TimeSpan.FromSeconds(1));
            flaky.Fail = true;
            Assert.False(await locations.RenewOwnerLeaseOnceAsync());
            var episode = locations.GetHealthSnapshot().StoreOutage!;
            Assert.Contains(actor, episode.Executions);
            Assert.Contains(spot, episode.Executions);
            if (scenario == 0)
                time.AdvanceMonotonic(
                    episode.Lifetime - time.GetElapsedTime(episode.LeaseOperationStartedAt)
                );
            else
            {
                if (scenario == 1)
                {
                    foreach (
                        var key in new[]
                        {
                            ZLinkActorAuthorityPayloadCodec.AuthorityKey("outcome-actor"),
                            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey("outcome-spot"),
                        }
                    )
                    {
                        var current = Assert
                            .IsType<ZLinkAuthorityReadResult.Found>(
                                await store.ReadAuthorityAsync(key)
                            )
                            .Snapshot;
                        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
                            await store.CompareExchangeAuthorityAsync(
                                key,
                                current.StoreVersion,
                                new ZLinkAuthorityMutation.Put(
                                    current.Payload,
                                    ZLinkAuthorityGenerationTransition.Reincarnate,
                                    null,
                                    null
                                )
                            )
                        );
                    }
                }
                if (scenario == 2)
                {
                    flaky.RejectRecoveryDescriptor = true;
                    flaky.Fail = false;
                    renewal.Arm();
                    time.Advance(
                        TimeSpan.FromSeconds(31)
                            - time.GetElapsedTime(episode.LeaseOperationStartedAt)
                    );
                    // The heartbeat operation this advance started ends without a renewal; later
                    // steps do not overlap it.
                    await renewal.SettledAsync();
                    Assert.False(renewal.Renewed);
                    Assert.False(locations.GetHealthSnapshot().StoreOutage!.Discarded);
                    Assert.Equal(0, continued);
                    Assert.All(pending, item => Assert.False(item.IsCompleted));
                    Assert.NotEqual(
                        ZLinkObjectExecutionStatus.OwnershipLost,
                        actor.ExecutionStatus
                    );
                    Assert.NotEqual(ZLinkObjectExecutionStatus.OwnershipLost, spot.ExecutionStatus);
                    time.Advance(
                        TimeSpan.FromSeconds(35)
                            - time.GetElapsedTime(episode.LeaseOperationStartedAt)
                    );
                    await locations.RenewOwnerLeaseOnceAsync();
                    await flaky.RecoveryDescriptorStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.NotNull(flaky.RecoveryDescriptor);
                }
                else if (scenario == 3)
                {
                    time.Advance(options.OwnerLeaseTtl);
                    await store.ReleaseOwnerLeaseAsync(owner);
                    Assert.IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                        await store.ClaimOwnerLeaseAsync(owner.OwnerId, options.OwnerLeaseTtl)
                    );
                }
                if (scenario != 2)
                {
                    flaky.Fail = false;
                    await locations.RenewOwnerLeaseOnceAsync();
                }
            }
            reply.TrySetResult();
            await Task.WhenAll(runningTasks);
            foreach (var completion in pending)
            {
                var error = await Assert.ThrowsAsync<ZLinkFrameworkException>(() => completion);
                Assert.Equal(ZLinkFrameworkErrorKind.NotFound, error.Kind);
            }
            Assert.Equal(0, continued);
            Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, actor.ExecutionStatus);
            Assert.Equal(ZLinkObjectExecutionStatus.OwnershipLost, spot.ExecutionStatus);
        }
        finally
        {
            reply.TrySetResult();
            flaky.Fail = false;
            foreach (var queue in queues)
                await queue.DisposeAsync();
            await runtime.ForceStopAsync(CancellationToken.None);
            await locations.StopAsync();
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task StoreOutageReview_Turn_Checks_Once_Without_Reading_Clock(
        bool sharedGate,
        bool useRecord
    )
    {
        var time = new CountingTimeProvider();
        await using var locations = new ZLinkLocationRuntime(
            new ZLinkLocationOptions(),
            new ZLinkInMemoryLocationStore(time),
            time
        );
        await using var services = new ServiceCollection()
            .AddSingleton(locations)
            .BuildServiceProvider();
        var actor = new ZLinkActorRuntimeState("counted", services: services);
        actor.BindActorInstance(new Runtime.EntrySpotActorDispatchTests.ProbeActor("counted"));
        Assert.True(await locations.RenewOwnerLeaseOnceAsync());
        var delegateCalls = 0;
        var record = new CountedExecutionRecord(actor);
        using var errors = new ZLinkRuntimeErrorSink();
        await using var queue = new ZLinkSerialExecutionQueue(
            new ZLinkRuntimeTaskRunner(errors, CancellationToken.None, new object()),
            errors,
            CancellationToken.None,
            ZLinkExecutionLanePolicy.Default,
            sharedGate: sharedGate,
            executionAllowed: () =>
            {
                Interlocked.Increment(ref delegateCalls);
                return actor.ExecutionStatus;
            }
        );
        time.ResetReads();
        var handlers = 0;
        Assert.Equal(
            ZLinkSerialPostAdmission.Accepted,
            queue.TryPostApplicationWithAdmission(
                _ =>
                {
                    handlers++;
                    return ValueTask.CompletedTask;
                },
                false,
                out var item,
                executionState: useRecord ? record : null
            )
        );
        await item.Completion;
        Assert.Equal(1, handlers);
        // new-operation admission and the start of accepted work each read the same execution-status decider once; recovery can begin between the two, so the start check is required.
        Assert.Equal(useRecord ? 0 : 2, delegateCalls);
        Assert.Equal(useRecord ? 2 : 0, record.Checks);
        Assert.Equal(0, time.Reads);
        // The counter also observes the admission path that must still read time.
        Assert.True(locations.IsOwnerAdmissionOpen);
        Assert.True(time.Reads > 0);
        await actor.InvalidateRuntimeGenerationAfterDispatchesAsync();
    }

    private sealed class CountedExecutionRecord(ZLinkActorRuntimeState actor)
        : IZLinkObjectExecutionRecord
    {
        internal int Checks;
        public ZLinkObjectExecutionStatus ExecutionStatus
        {
            get
            {
                Interlocked.Increment(ref Checks);
                return actor.ExecutionStatus;
            }
        }
    }

    private sealed class CountingTimeProvider : TimeProvider
    {
        private int _reads;
        internal int Reads => Volatile.Read(ref _reads);

        internal void ResetReads() => Interlocked.Exchange(ref _reads, 0);

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp()
        {
            Interlocked.Increment(ref _reads);
            return 0;
        }

        public override DateTimeOffset GetUtcNow()
        {
            Interlocked.Increment(ref _reads);
            return DateTimeOffset.UnixEpoch;
        }

        public override ITimer CreateTimer(
            TimerCallback callback,
            object? state,
            TimeSpan dueTime,
            TimeSpan period
        ) => new ControllableTimeProvider().CreateTimer(callback, state, dueTime, period);
    }

    [Theory]
    [InlineData(false, ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(false, ZLinkUserSpotExecutionMode.SpotWide)]
    [InlineData(true, ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(true, ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task StoreOutageReview_Location_Progresses_While_Spot_State_Lane_Is_Held(
        bool staleOwner,
        ZLinkUserSpotExecutionMode mode
    )
    {
        var time = new ControllableTimeProvider();
        var store = new OutageLeaseStore(new ZLinkInMemoryLocationStore(time));
        var services = new ServiceCollection().AddSingleton(new OutageExecutionProbe());
        ZLinkLocationOptions options = null!;
        services.AddZLinkFramework(builder =>
        {
            builder.DisableImplicitHandlerAutoRegistration();
            builder.UseTestLocationStore();
            builder.AddRelocationStore(new InMemoryRelocationStore());
            builder.UseTestTimeProvider(time);
            options = builder.ConfigureLocations();
            options.StoreOutageRetention = true;
            var server = builder
                .AddRouteMesh("lane-review")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server();
            server.AddSpotFactory<OutageExecutionSpot>(
                "lane-review",
                factory => factory.ExecutionMode(mode).RecreateOnRelocation()
            );
            server.AddEntrySpot<OutageExecutionEntry>();
            server.AddActorFactory<OutageExecutionActor, OutageExecutionActorFactory>(
                "outage-actor",
                factory => factory.DisableRelocation()
            );
        });
        services.AddSingleton<IZLinkLocationRepository>(store);
        services.AddSingleton(sp => new ZLinkLocationRuntime(options, store, time));
        await using var provider = services.BuildServiceProvider();
        provider.GetRequiredService<ZLinkFrameworkRegistration>().Locations._repository = store;
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var locations = provider.GetRequiredService<ZLinkLocationRuntime>();
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None);
        using var release = new ManualResetEventSlim();
        var held = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task? holding = null;
        try
        {
            await provider
                .GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate("review", "lane-review")
                .InMesh("lane-review")
                .Async();
            var node = runtime.GetSpotNodeRuntime("lane-review");
            var spot = Assert.Single(node.Spots);
            await provider
                .GetRequiredService<IZLinkActorManager>()
                .Create("review-member", "outage-actor")
                .InMesh("lane-review")
                .Async();
            Assert.True(runtime.TryGetActorState("review-member", out var member));
            member.JoinSpot(spot);
            store.Fail = !staleOwner;
            store.Stale = staleOwner;
            if (!staleOwner)
            {
                Assert.False(await locations.RenewOwnerLeaseOnceAsync());
                Assert.Contains(spot, locations.GetHealthSnapshot().StoreOutage!.Executions);
            }
            holding = Task.Run(async () =>
                await spot._lane.RunAsync(() =>
                {
                    held.TrySetResult();
                    release.Wait();
                })
            );
            await held.Task;
            if (staleOwner)
                Assert.False(await locations.RenewOwnerLeaseOnceAsync());
            else
            {
                var episode = locations.GetHealthSnapshot().StoreOutage!;
                time.AdvanceMonotonic(
                    episode.Lifetime - time.GetElapsedTime(episode.LeaseOperationStartedAt)
                );
                Assert.True(locations.GetHealthSnapshot().StoreOutage!.Discarded);
            }
            // This lease attempt needs the Location lane while the Spot lane is held.
            store.Fail = true;
            store.Stale = false;
            Assert.False(await locations.RenewOwnerLeaseOnceAsync());
            Assert.False(spot.IsLocationExecutionAllowed);
            Assert.NotEqual(ZLinkObjectExecutionStatus.Allowed, member.ExecutionStatus);
            release.Set();
            await holding;
            // Join the same finalization, including member teardown and the parent gate.
            await runtime.DiscardLocationExecutionAsync(spot);
            Assert.True(spot.IsDisposed);
            Assert.Null(member.Actor);
            Assert.Empty(node.Spots);
        }
        finally
        {
            release.Set();
            if (holding is not null)
                await holding;
            await runtime.ForceStopAsync(CancellationToken.None);
            await locations.StopAsync();
        }
    }

    [Theory]
    [InlineData(ZLinkUserSpotExecutionMode.PerActor)]
    [InlineData(ZLinkUserSpotExecutionMode.SpotWide)]
    public async Task StoreOutageDiscard_After_Spot_Finalization_Releases_Local_Member(
        ZLinkUserSpotExecutionMode mode
    )
    {
        var time = new ControllableTimeProvider();
        var services = new ServiceCollection().AddSingleton(new OutageExecutionProbe());
        services.AddZLinkFramework(builder =>
        {
            builder.DisableImplicitHandlerAutoRegistration();
            builder.UseTestLocationStore();
            builder.AddRelocationStore(new InMemoryRelocationStore());
            builder.UseTestTimeProvider(time);
            var server = builder
                .AddRouteMesh("discard-finalized")
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server();
            server.AddSpotFactory<OutageExecutionSpot>(
                "outage-execution",
                factory => factory.ExecutionMode(mode).RecreateOnRelocation()
            );
            server.AddEntrySpot<OutageExecutionEntry>();
            server.AddActorFactory<OutageExecutionActor, OutageExecutionActorFactory>(
                "outage-actor",
                factory => factory.DisableRelocation()
            );
        });
        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        var hosted = provider
            .GetServices<IHostedService>()
            .Single(service => service is ZLinkFrameworkHostedService);
        await hosted.StartAsync(CancellationToken.None);
        try
        {
            await provider
                .GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate("steady", "outage-execution")
                .InMesh("discard-finalized")
                .Async();
            var spot = Assert.Single(runtime.GetSpotNodeRuntime("discard-finalized").Spots);
            await provider
                .GetRequiredService<IZLinkActorManager>()
                .Create("moving-member", "outage-actor")
                .InMesh("discard-finalized")
                .Async();
            Assert.True(runtime.TryGetActorState("moving-member", out var member));
            member.JoinSpot(spot);
            member.Handoff.BeginCapture();
            // Reproduce the order in which ordinary disposal wins finalization
            // before Location discard has submitted this member's cleanup.
            Assert.NotNull(member.Actor);
            var disposal = spot.DisposeAsync().AsTask();
            await runtime.DiscardLocationExecutionAsync(spot);
            await disposal;
            Assert.Null(member.Actor);
            Assert.True(member.ContextInvalidated);
        }
        finally
        {
            await runtime.ForceStopAsync(CancellationToken.None);
            await provider.GetRequiredService<ZLinkLocationRuntime>().StopAsync();
        }
    }

    private sealed class OutageExecutionSpot(IZLinkSpotContext context, OutageExecutionProbe probe)
        : IZLinkSpot
    {
        public IZLinkSpotContext Context { get; } = context;
        public IZLinkTimer? Timer { get; private set; }
        public int Ticks;
        public int Messages;

        public void Configure() => Context.Handlers.AddPacket<OutageExecutionSpotRequestHandler>();

        public TaskCompletionSource FirstTick { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async ValueTask OnClosingAsync(ZLinkSpotClosingContext closing, CancellationToken ct)
        {
            if (Context.SpotId == "closing")
            {
                probe.ClosingEntered.TrySetResult();
                await probe.ReleaseClosing.Task.WaitAsync(ct);
            }
        }

        public async ValueTask OnInitializeAsync(CancellationToken ct)
        {
            Timer = await Context.AddTimer<OutageExecutionTick>(
                "outage",
                TimeSpan.FromSeconds(12),
                cancellationToken: ct
            );
        }
    }

    private sealed class OutageExecutionTick : IZLinkSpotTimerHandler<OutageExecutionSpot>
    {
        public ValueTask HandleAsync(
            OutageExecutionSpot spot,
            ZLinkTimerTick tick,
            CancellationToken ct
        )
        {
            spot.Ticks++;
            spot.FirstTick.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class OutageExecutionActor(IZLinkActorContext context) : IZLinkActor
    {
        public IZLinkActorContext Context { get; } = context;
        public int Messages;
    }

    private sealed record OutageExecutionReply(int Count);

    private sealed class OutageExecutionSpotRequestHandler
        : IZLinkSpotRequestHandler<OutageExecutionSpot, string, OutageExecutionReply>
    {
        public ValueTask<OutageExecutionReply> HandleAsync(
            OutageExecutionSpot spot,
            IZLinkMessageContext context,
            string request,
            CancellationToken ct
        ) => ValueTask.FromResult(new OutageExecutionReply(++spot.Messages));
    }

    private sealed class OutageExecutionActorRequestHandler
        : IZLinkEntrySpotActorRequestHandler<
            OutageExecutionEntry,
            OutageExecutionActor,
            string,
            OutageExecutionReply
        >
    {
        internal const string RelayPrefix = "relay:";

        public async ValueTask<OutageExecutionReply> HandleAsync(
            OutageExecutionEntry spot,
            OutageExecutionActor actor,
            IZLinkMessageContext context,
            string request,
            CancellationToken ct
        ) =>
            request.StartsWith(RelayPrefix, StringComparison.Ordinal)
                ? await spot
                    .Context.Outbound.RequestToSpot(request[RelayPrefix.Length..], "relayed")
                    .Timeout(TimeSpan.FromSeconds(5))
                    .Async<OutageExecutionReply>(ct)
                : new OutageExecutionReply(++actor.Messages);
    }

    private sealed class OutageExecutionEntry(IZLinkEntrySpotContext context)
        : IZLinkEntrySpot<OutageExecutionActor>
    {
        public IZLinkEntrySpotContext Context { get; } = context;

        public void Configure() =>
            Context.Handlers.AddActorPacket<
                OutageExecutionActorRequestHandler,
                OutageExecutionActor
            >(nameof(String));

        public ValueTask OnJoinedActorAsync(OutageExecutionActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;

        public ValueTask OnLeaveActorAsync(OutageExecutionActor actor, CancellationToken ct) =>
            ValueTask.CompletedTask;
    }

    private sealed class OutageExecutionProbe
    {
        public int FactoryCalls;
        public TaskCompletionSource ClosingEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseClosing { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource FirstMessageEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseFirstMessage { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource FirstMessageFinished { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource CreatingEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseCreating { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class OutageExecutionRecord(ZLinkActorRuntimeState actor)
        : IZLinkObjectExecutionRecord
    {
        public int HandlerCalls;
        public ZLinkObjectExecutionStatus ExecutionStatus => actor.ExecutionStatus;
    }

    private sealed class OutageExecutionActorFactory(OutageExecutionProbe probe)
        : IZLinkActorFactory<OutageExecutionActor>
    {
        public async ValueTask<OutageExecutionActor> CreateAsync(
            IZLinkActorContext context,
            CancellationToken ct = default
        )
        {
            probe.FactoryCalls++;
            if (context.ActorId == "late")
            {
                probe.CreatingEntered.TrySetResult();
                await probe.ReleaseCreating.Task.WaitAsync(ct);
            }
            return new OutageExecutionActor(context);
        }
    }

    private sealed class ContextCapturingTimeProvider : TimeProvider
    {
        internal ControllableTimeProvider Clock { get; } = new();

        public override DateTimeOffset GetUtcNow() => Clock.GetUtcNow();

        public override long GetTimestamp() => Clock.GetTimestamp();

        public override long TimestampFrequency => Clock.TimestampFrequency;

        public override ITimer CreateTimer(
            TimerCallback callback,
            object? state,
            TimeSpan dueTime,
            TimeSpan period
        )
        {
            var context = ExecutionContext.Capture();
            return Clock.CreateTimer(
                _ =>
                {
                    if (context is null)
                        callback(state);
                    else
                        ExecutionContext.Run(context, _ => callback(state), null);
                },
                null,
                dueTime,
                period
            );
        }
    }

    /// <summary>
    /// Observes the owner lease renewals that the runtime's own heartbeat submits. Tests use it
    /// instead of calling <c>RenewOwnerLeaseOnceAsync</c> a second time: a second submitter races
    /// the heartbeat operation in flight for the same Store version (Location Store section 4),
    /// while the heartbeat is the only submitter after the initial claim (Location runtime
    /// section 5).
    /// </summary>
    internal sealed class OwnerLeaseRenewalProbe
    {
        private volatile TaskCompletionSource _renewed = NewSignal();
        private volatile bool _armed;

        private volatile TaskCompletionSource _settled = NewSignal();

        internal OwnerLeaseRenewalProbe(ZLinkLocationRuntime locations)
        {
            locations.OwnerLeaseRenewed += _ =>
            {
                if (_armed)
                {
                    _renewed.TrySetResult();
                    _settled.TrySetResult();
                }
            };
            locations.OwnerLeaseRenewalFailed += () =>
            {
                if (_armed)
                    _settled.TrySetResult();
            };
        }

        /// <summary>Counts only renewals that complete after this call.</summary>
        internal void Arm()
        {
            _renewed = NewSignal();
            _settled = NewSignal();
            _armed = true;
        }

        /// <summary>
        /// Makes the heartbeat loop due. A loop operation in flight finishes first, then the loop
        /// submits the next operation without waiting for a timer because its schedule has passed.
        /// </summary>
        internal static void MakeHeartbeatDue(
            ControllableTimeProvider time,
            ZLinkLocationOptions options
        ) => time.AdvanceMonotonic(options.OwnerLeaseRenewInterval);

        internal bool Renewed => _renewed.Task.IsCompleted;

        internal Task RenewedAsync() => _renewed.Task.WaitAsync(TimeSpan.FromSeconds(5));

        /// <summary>Waits until a heartbeat operation ends in a renewal or a reported failure.</summary>
        internal Task SettledAsync() => _settled.Task.WaitAsync(TimeSpan.FromSeconds(5));

        private static TaskCompletionSource NewSignal() =>
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    internal sealed class OutageLeaseStore(IZLinkLocationRepository inner)
        : ZLinkLocationStoreTestDouble
    {
        internal Func<ValueTask>? AfterMembershipCommit;
        internal Func<ValueTask>? AfterLeaveCommit;
        internal Func<ValueTask>? AfterClosingCommit;
        internal Func<ValueTask>? BeforeAuthorityRead;
        internal Func<ZLinkAuthorityKey, bool, ValueTask>? AroundAuthorityRead;
        internal int DiscardedCleanupCalls;

        public override ValueTask<bool> CleanupDiscardedAuthorityAsync(
            ZLinkAuthorityKey key,
            ZLinkAuthoritySnapshot discarded,
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref DiscardedCleanupCalls);
            return inner.CleanupDiscardedAuthorityAsync(key, discarded, owner, cancellationToken);
        }

        internal Func<ValueTask>? BeforeRecoveryCas;
        internal ZLinkMeshNodeDescriptor? RecoveryDescriptor;
        internal int MeshListReads;
        internal long OriginalLease;
        internal bool HoldRecoveryDescriptor;
        internal bool HoldDescriptorBeforeApply;
        internal bool RejectRecoveryDescriptor;
        internal bool LoseRecoveryDescriptorReply;
        internal bool LoseRecoveryCasReply;
        internal bool FailRecoveryCasBeforeApplyOnce;
        internal bool HoldRecoveryCas;
        internal ZLinkAuthorityKey? HeldRecoveryAuthority;
        internal TaskCompletionSource RecoveryCasHeld { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal int ReplacementWrites;
        internal TaskCompletionSource SecondReplacementWriteStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal System.Collections.Concurrent.ConcurrentQueue<string> RecoveryOrder { get; } =
            new();
        internal TaskCompletionSource RecoveryDescriptorStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseRecoveryDescriptor { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource RecoveryCasStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseRecoveryCas { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override async ValueTask<ZLinkLocationWriteResult> UpdateMeshNodeAsync(
            ZLinkMeshNodeDescriptor descriptor,
            ZLinkLocationWriteIntent intent,
            CancellationToken cancellationToken = default
        )
        {
            var recovery = OriginalLease > 0 && descriptor.LeaseGeneration > OriginalLease;
            if (recovery)
            {
                Assert.Equal(ZLinkLocationWriteIntent.Renew, intent);
                RecoveryDescriptor = descriptor;
                RecoveryOrder.Enqueue("descriptor");
                RecoveryDescriptorStarted.TrySetResult();
                if (RejectRecoveryDescriptor)
                    return ZLinkLocationWriteResult.IgnoredStale;
                if (HoldRecoveryDescriptor && HoldDescriptorBeforeApply)
                    await ReleaseRecoveryDescriptor.Task;
            }
            var result = await inner.UpdateMeshNodeAsync(descriptor, intent, cancellationToken);
            if (recovery && HoldRecoveryDescriptor && !HoldDescriptorBeforeApply)
                await ReleaseRecoveryDescriptor.Task;
            if (recovery && LoseRecoveryDescriptorReply)
                throw new TimeoutException("Applied descriptor reply lost.");
            return result;
        }

        public override ValueTask<ZLinkLocationWriteStatus> RemoveMeshNodeAsync(
            ZLinkMeshNodeDescriptorKey key,
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveMeshNodeAsync(key, owner, cancellationToken);

        public override ValueTask<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> ListMeshNodesAsync(
            string meshName,
            ZLinkPageRequest page,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref MeshListReads);
            return inner.ListMeshNodesAsync(meshName, page, cancellationToken);
        }

        public override async ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
            ZLinkAuthorityKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (BeforeAuthorityRead is { } before)
                await before();
            if (AroundAuthorityRead is not { } around)
                return await inner.ReadAuthorityAsync(key, cancellationToken);
            await around(key, false);
            var result = await inner.ReadAuthorityAsync(key, cancellationToken);
            await around(key, true);
            return result;
        }

        public override async ValueTask<ZLinkAuthorityCompareExchangeResult> CompareExchangeAuthorityAsync(
            ZLinkAuthorityKey key,
            string expectedStoreVersion,
            ZLinkAuthorityMutation mutation,
            CancellationToken cancellationToken = default
        )
        {
            var recovery =
                mutation is ZLinkAuthorityMutation.Put
                {
                    GenerationTransition: ZLinkAuthorityGenerationTransition.Preserve,
                    TargetOwner: not null
                };
            if (recovery)
            {
                RecoveryOrder.Enqueue("cas");
                if (Interlocked.Increment(ref ReplacementWrites) == 2)
                    SecondReplacementWriteStarted.TrySetResult();
                RecoveryCasStarted.TrySetResult();
            }
            if (recovery && FailRecoveryCasBeforeApplyOnce)
            {
                FailRecoveryCasBeforeApplyOnce = false;
                throw new TimeoutException("CAS outcome remains unknown.");
            }
            if (recovery && BeforeRecoveryCas is { } before)
            {
                BeforeRecoveryCas = null;
                await before();
            }
            var result = await inner.CompareExchangeAuthorityAsync(
                key,
                expectedStoreVersion,
                mutation,
                cancellationToken
            );
            if (
                mutation is ZLinkAuthorityMutation.Put membershipPut
                && ZLinkActorAuthorityPayloadCodec.TryDecode(
                    membershipPut.Payload.Span,
                    out var membership
                )
                && (
                    membership.CurrentSpotKind == ZLinkSpotKind.User
                        ? AfterMembershipCommit
                        : AfterLeaveCommit
                )
                    is { } afterMembership
            )
                await afterMembership();
            if (
                mutation is ZLinkAuthorityMutation.Put closingPut
                && ZLinkUserSpotAuthorityPayloadCodec.TryDecode(
                    closingPut.Payload.Span,
                    out var closing
                )
                && closing.State == ZLinkUserSpotAuthorityState.Closing
                && AfterClosingCommit is { } afterClosing
            )
                await afterClosing();
            if (
                recovery
                && HoldRecoveryCas
                && (HeldRecoveryAuthority is null || HeldRecoveryAuthority == key)
            )
            {
                RecoveryCasHeld.TrySetResult();
                await ReleaseRecoveryCas.Task;
            }
            if (recovery && LoseRecoveryCasReply)
                throw new TimeoutException("Applied authority reply lost.");
            return result;
        }

        public override ValueTask<ZLinkAuthorityScanResult> ListAuthoritiesAsync(
            string prefix,
            ZLinkAuthorityScanCursor? cursor,
            int limit,
            CancellationToken cancellationToken = default
        ) => inner.ListAuthoritiesAsync(prefix, cursor, limit, cancellationToken);

        public override ValueTask<ReadOnlyMemory<byte>?> ReadCreationRequestAsync(
            string reservationId,
            CancellationToken cancellationToken = default
        ) => inner.ReadCreationRequestAsync(reservationId, cancellationToken);

        public override ValueTask<ZLinkObjectReserveResult> ReserveAsync(
            ZLinkObjectReservationRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ReserveAsync(request, cancellationToken);

        public override ValueTask<ZLinkObjectCommitResult> CommitAsync(
            ZLinkObjectReservation reservation,
            ReadOnlyMemory<byte> readyPayload,
            CancellationToken cancellationToken = default
        ) => inner.CommitAsync(reservation, readyPayload, cancellationToken);

        public override ValueTask<ZLinkObjectCreationCompleteResult> CompleteCreationAsync(
            ZLinkObjectReservation reservation,
            ZLinkObjectCreationCompletion completion,
            CancellationToken cancellationToken = default
        ) => inner.CompleteCreationAsync(reservation, completion, cancellationToken);

        public override ValueTask<ZLinkCreationTerminalReadResult> ReadCreationTerminalAsync(
            ZLinkCreationOperationId operation,
            CancellationToken cancellationToken = default
        ) => inner.ReadCreationTerminalAsync(operation, cancellationToken);

        public override ValueTask<ZLinkObjectAbortResult> AbortAsync(
            ZLinkObjectReservation reservation,
            CancellationToken cancellationToken = default
        ) => inner.AbortAsync(reservation, cancellationToken);

        public override ValueTask<long> RemoveAllByOwnerAsync(
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveAllByOwnerAsync(owner, cancellationToken);

        public override ValueTask<ulong?> GetMeshNodeChangeStampAsync(
            string meshName,
            CancellationToken cancellationToken = default
        ) => inner.GetMeshNodeChangeStampAsync(meshName, cancellationToken);

        internal bool Fail;
        internal bool Stale;
        internal bool HoldClaim;
        internal bool HoldRenew;
        internal bool ConflictClaim;
        internal bool HoldRead;
        internal bool FailRead;
        internal bool MissingRead;
        internal ZLinkOwnerLeaseReadResult? OwnerLeaseRead;
        internal int Claims;
        private int _readCalls;
        internal int ReadCalls => Volatile.Read(ref _readCalls);
        internal TaskCompletionSource ReadStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseRead { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource RenewStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseRenew { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override async ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref _readCalls);
            if (HoldRead)
            {
                ReadStarted.TrySetResult();
                await ReleaseRead.Task;
            }
            if (FailRead)
                throw new InvalidOperationException("Provider read failed");
            if (MissingRead)
                return new ZLinkOwnerLeaseReadResult.Missing();
            if (OwnerLeaseRead is { } exact)
                return exact;
            return await inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);
        }

        internal TaskCompletionSource ClaimStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseClaim { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override async ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        )
        {
            Claims++;
            if (ConflictClaim)
                return new ZLinkOwnerLeaseClaimResult.Conflict();
            var result = await inner.ClaimOwnerLeaseAsync(ownerId, leaseTtl, cancellationToken);
            if (HoldClaim)
            {
                ClaimStarted.TrySetResult();
                await ReleaseClaim.Task;
            }
            return result;
        }

        public override async ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        )
        {
            if (Fail)
                throw new TimeoutException("Store unavailable");
            if (Stale)
                return new ZLinkOwnerLeaseRenewResult.Stale();
            var result = await inner.RenewOwnerLeaseAsync(token, leaseTtl, cancellationToken);
            if (HoldRenew)
            {
                RenewStarted.TrySetResult();
                await ReleaseRenew.Task;
            }
            return result;
        }
    }

    [Fact]
    public async Task ForceStop2646_Expired_Stop_Closes_Local_Heartbeat_Without_Store_Work()
    {
        var store = new ZLinkInMemoryLocationStore();
        var ownerStore = new CancelingOwnerCleanupStore(store);
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions
            {
                OwnerLeaseRenewInterval = TimeSpan.FromHours(1),
                OwnerLeaseTtl = TimeSpan.FromHours(2),
            },
            ownerStore
        );
        await runtime.StartAsync(RoutingId.From("expired-stop"));
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            runtime.StopAsync(cancellation.Token).AsTask()
        );
        Assert.False(runtime.GetHealthSnapshot().Healthy);
        Assert.False(ownerStore.RemovalStarted.Task.IsCompleted);
        Assert.IsType<ZLinkOwnerLeaseReadResult.Found>(
            await store.ReadOwnerLeaseAsync(runtime.OwnerId)
        );
        await runtime.DisposeAsync();
    }

    [Fact]
    public async Task Owner_Lease_Renew_Tracks_Health_And_Recovers_After_Store_Failure()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationStore(time);
        var flaky = new FlakyOwnerLeaseStore(store);
        await using var runtime = NewRuntime(flaky, time);

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.GetHealthSnapshot().Healthy);
        Assert.Null(runtime.LastError);

        // Fail-static: a store outage is recorded, never thrown, and the
        // next successful renew clears the error.
        flaky.Fail = true;
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.False(runtime.GetHealthSnapshot().Healthy);
        Assert.NotNull(runtime.LastError);

        flaky.Fail = false;
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.GetHealthSnapshot().Healthy);
        Assert.Null(runtime.LastError);
    }

    [Fact]
    public async Task Owner_Admission_Uses_The_Monotonic_Fencing_Deadline()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationStore(time);
        var options = new ZLinkLocationOptions
        {
            OwnerLeaseTtl = TimeSpan.FromSeconds(15),
            OwnerLeaseFencingMargin = TimeSpan.FromSeconds(5),
        };
        await using var runtime = new ZLinkLocationRuntime(options, store, time);

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.IsOwnerAdmissionOpen);
        var cleanupToken = runtime.OwnerToken;

        time.AdvanceMonotonicOnly(TimeSpan.FromSeconds(10));
        Assert.False(runtime.IsOwnerAdmissionOpen);
        var closed = Assert.Throws<ZLinkFrameworkException>(() => _ = runtime.AdmissionOwnerToken);
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, closed.Kind);
        Assert.Equal(cleanupToken, runtime.OwnerToken);

        // A later exact-token renewal establishes a new shared deadline.
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.True(runtime.IsOwnerAdmissionOpen);

        // Wall-clock changes cannot lengthen or shorten the local fence.
        time.AdvanceWallClockOnly(TimeSpan.FromHours(1));
        Assert.True(runtime.IsOwnerAdmissionOpen);
    }

    [Fact]
    public async Task Owner_Lease_Claim_Timeout_RechecksAndInstallsTheConfirmedLease()
    {
        var store = new ZLinkInMemoryLocationStore();
        var ambiguous = new AmbiguousCommittedClaimStore(store);
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions { OwnerLeaseRenewTimeout = TimeSpan.FromMilliseconds(25) },
            ambiguous
        );

        var renewed = await runtime
            .RenewOwnerLeaseOnceAsync()
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(1));

        Assert.True(renewed);
        Assert.Equal(1, ambiguous.ClaimCalls);
        Assert.Equal(1, ambiguous.ReadCalls);
        Assert.True(runtime.IsOwnerAdmissionOpen);
        Assert.Equal(runtime.OwnerId, runtime.OwnerToken.OwnerId);
    }

    [Fact]
    public async Task ClaimExhaustingTheRenewDeadline_DoesNotStartConfirmationRead()
    {
        var time = new ControllableTimeProvider();
        var timeout = TimeSpan.FromMilliseconds(25);
        var store = new NonCooperativeClaimStore();
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions { OwnerLeaseRenewTimeout = timeout },
            store,
            time
        );

        var renew = runtime.RenewOwnerLeaseOnceAsync().AsTask();
        Assert.False(renew.IsCompleted);
        Assert.Equal(0, store.ReadCalls);
        time.Advance(timeout);
        Assert.False(await renew.WaitAsync(TimeSpan.FromSeconds(1)));
        Assert.Equal(0, store.ReadCalls);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task Tokenless_ClaimConflict_RechecksAndConvergesOnTheSameOwnerLease()
    {
        var time = new ControllableTimeProvider();
        var store = new ZLinkInMemoryLocationStore(time);
        var ambiguous = new AmbiguousCommittedClaimStore(store, hiddenReads: 1);
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions { OwnerLeaseRenewTimeout = TimeSpan.FromMilliseconds(25) },
            ambiguous,
            time
        );

        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.False(runtime.IsOwnerAdmissionOpen);

        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.Equal(2, ambiguous.ClaimCalls);
        Assert.Equal(2, ambiguous.ReadCalls);
        Assert.True(runtime.IsOwnerAdmissionOpen);
        Assert.Equal(runtime.OwnerId, runtime.OwnerToken.OwnerId);
    }

    [Fact]
    public async Task Startup_ClaimTimeout_CompletesWithoutAnAdmissionDeadline()
    {
        var store = new ZLinkInMemoryLocationStore();
        var hanging = new HangingOwnerLeaseStore(store);
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions
            {
                OwnerLeaseRenewTimeout = TimeSpan.FromMilliseconds(25),
                OwnerLeaseRenewInterval = TimeSpan.FromHours(1),
            },
            hanging
        );

        await runtime
            .StartAsync(RoutingId.From("timeout-node"))
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(1));

        Assert.False(runtime.IsOwnerAdmissionOpen);
        Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
            await store.ReadOwnerLeaseAsync(runtime.OwnerId)
        );
        await runtime.StopAsync();
    }

    [Fact]
    public async Task Authority_Reservation_Race_Gives_One_Winner_Across_Runtimes()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationStore(time);
        await using var runtimeA = NewRuntime(store, time);
        await using var runtimeB = NewRuntime(store, time);
        await runtimeA.RenewOwnerLeaseOnceAsync();
        await runtimeB.RenewOwnerLeaseOnceAsync();

        await RegisterObjectNodeAsync(runtimeA);
        var requestA = AuthorityReservation(
            runtimeA,
            "actor:play:actor-1",
            ZLinkPlacementObjectKind.Actor,
            "player"
        );
        var requestB = requestA with
        {
            CreationRequest = "intent:actor:play:actor-1:b"u8.ToArray(),
            TargetOwner = runtimeB.OwnerToken,
        };

        var winner = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.ReserveAsync(requestA)
        );
        var rejected = Assert.IsType<ZLinkObjectReserveResult.Conflict>(
            await store.ReserveAsync(requestB)
        );
        var current = Assert.IsType<ZLinkAuthorityReadResult.Found>(rejected.Current).Snapshot;
        Assert.Equal(ZLinkPlacementAllocationState.Reserved, current.Allocation.State);
        Assert.Equal(runtimeA.OwnerId, current.OwnerId);
        var committed = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await store.CommitAsync(winner.Reservation, new byte[] { 0x21 })
        );

        Assert.Equal(runtimeA.OwnerId, committed.Snapshot.OwnerId);
    }

    [Fact]
    public async Task Authority_Cas_Rejects_A_Stale_Writer_After_A_Newer_Commit()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationStore(time);
        await using var runtime = NewRuntime(store, time);
        await runtime.RenewOwnerLeaseOnceAsync();
        await RegisterObjectNodeAsync(runtime);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await store.ReserveAsync(
                AuthorityReservation(
                    runtime,
                    "actor:play:actor-1",
                    ZLinkPlacementObjectKind.Actor,
                    "player"
                )
            )
        );
        var committed = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await store.CommitAsync(reserved.Reservation, new byte[] { 0x31 })
        );
        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await store.CompareExchangeAuthorityAsync(
                reserved.Reservation.Key,
                committed.Snapshot.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    new byte[] { 0x32 },
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                )
            )
        );

        Assert.IsType<ZLinkAuthorityCompareExchangeResult.Conflict>(
            await store.CompareExchangeAuthorityAsync(
                reserved.Reservation.Key,
                committed.Snapshot.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    new byte[] { 0x33 },
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                )
            )
        );
    }

    [Fact]
    public async Task Shutdown_Removes_Owner_Lease_Then_Bulk_Removes_Rows()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationStore(time);
        await using var runtime = NewRuntime(store, time);
        await runtime.StartAsync(RoutingId.From("node-1"));
        await RegisterObjectNodeAsync(runtime);
        await CommitAuthorityAsync(
            runtime,
            "actor:play:actor-1",
            ZLinkPlacementObjectKind.Actor,
            "player"
        );
        await CommitAuthorityAsync(
            runtime,
            "spot:play:spot-1",
            ZLinkPlacementObjectKind.UserSpot,
            "game"
        );

        await runtime.StopAsync();

        Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
            await store.ReadOwnerLeaseAsync(runtime.OwnerId)
        );
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await store.ReadAuthorityAsync(new ZLinkAuthorityKey("actor:play:actor-1"))
        );
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await store.ReadAuthorityAsync(new ZLinkAuthorityKey("spot:play:spot-1"))
        );
        Assert.Single((await store.ListMeshNodesAsync("play", default)).Items);
    }

    [Fact]
    public async Task StopAsync_Propagates_Caller_Cancellation_And_Remains_Safe_To_Dispose()
    {
        var inner = new ZLinkInMemoryLocationStore();
        var ownerStore = new CancelingOwnerCleanupStore(inner);
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions
            {
                OwnerLeaseRenewInterval = TimeSpan.FromHours(1),
                OwnerLeaseTtl = TimeSpan.FromHours(2),
            },
            ownerStore
        );
        await runtime.StartAsync(RoutingId.From("cancel-stop-node"));
        using var cancellation = new CancellationTokenSource();

        var stop = runtime.StopAsync(cancellation.Token).AsTask();
        await ownerStore.RemovalStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        cancellation.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => stop);
        Assert.False(runtime.GetHealthSnapshot().Healthy);
        Assert.Equal(0, ownerStore.RenewCalls);

        await runtime.StopAsync(CancellationToken.None);
        await runtime.DisposeAsync();
        Assert.Equal(0, ownerStore.RenewCalls);
    }

    [Fact]
    public async Task Drain_Cleanup_Failure_Keeps_Lease_Heartbeat_Until_Retry_Succeeds()
    {
        var inner = new ZLinkInMemoryLocationStore();
        var store = new FailOnceOwnerCleanupStore(inner);
        var options = new ZLinkLocationOptions
        {
            OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(10),
            OwnerLeaseTtl = TimeSpan.FromSeconds(15),
        };
        var runtime = new ZLinkLocationRuntime(options, store);
        await runtime.StartAsync(RoutingId.From("node-1"));

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await runtime.CleanupOwnerForDrainAsync(CancellationToken.None)
        );
        await store.HeartbeatAfterFailure.Task.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.IsType<ZLinkOwnerLeaseReadResult.Found>(
            await inner.ReadOwnerLeaseAsync(runtime.OwnerId)
        );

        await runtime.CleanupOwnerForDrainAsync(CancellationToken.None);
        Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
            await inner.ReadOwnerLeaseAsync(runtime.OwnerId)
        );
        await runtime.StopAsync();
    }

    [Fact]
    public async Task Drain_Cleanup_Removes_Every_Owner_Row_And_The_Owner_Lease()
    {
        var store = new ZLinkInMemoryLocationStore();
        var runtime = new ZLinkLocationRuntime(new ZLinkLocationOptions(), store);
        await runtime.StartAsync(RoutingId.From("node-drain"));
        await RegisterObjectNodeAsync(runtime);
        await CommitAuthorityAsync(
            runtime,
            "actor:play:actor-1",
            ZLinkPlacementObjectKind.Actor,
            "player"
        );
        await CommitAuthorityAsync(
            runtime,
            "spot:play:spot-drain",
            ZLinkPlacementObjectKind.UserSpot,
            "game"
        );

        await runtime.CleanupOwnerForDrainAsync(CancellationToken.None);

        Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
            await store.ReadOwnerLeaseAsync(runtime.OwnerId)
        );
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await store.ReadAuthorityAsync(new ZLinkAuthorityKey("actor:play:actor-1"))
        );
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await store.ReadAuthorityAsync(new ZLinkAuthorityKey("spot:play:spot-drain"))
        );
        Assert.Single((await store.ListMeshNodesAsync("play", default)).Items);
        await runtime.StopAsync();
    }

    [Fact]
    public async Task Startup_WithoutAnOwnerLease_BlocksAdmission_AndHeartbeatClaimsAfterRecovery()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationStore(time);
        var flaky = new FlakyOwnerLeaseStore(store) { Fail = true };
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions
            {
                OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(5),
                OwnerLeaseRenewTimeout = TimeSpan.FromMilliseconds(25),
            },
            flaky,
            time
        );

        await runtime.StartAsync(RoutingId.From("node-1"));
        Assert.False(runtime.IsOwnerAdmissionOpen);
        var closed = Assert.Throws<ZLinkFrameworkException>(() => _ = runtime.AdmissionOwnerToken);
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, closed.Kind);
        Assert.Equal("The owner lease admission is not open yet.", closed.Message);
        Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
            await store.ReadOwnerLeaseAsync(runtime.OwnerId)
        );

        var renewed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        runtime.OwnerLeaseRenewed += _ => renewed.TrySetResult();
        flaky.Fail = false;
        await renewed.Task.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.True(runtime.IsOwnerAdmissionOpen);
        Assert.IsType<ZLinkOwnerLeaseReadResult.Found>(
            await store.ReadOwnerLeaseAsync(runtime.OwnerId)
        );
        await runtime.StopAsync();
    }

    [Fact]
    public async Task Startup_ClaimConflict_IsAnError()
    {
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions(),
            new TerminalClaimStore(new ZLinkOwnerLeaseClaimResult.Conflict())
        );

        await Assert.ThrowsAsync<ZLinkOwnerLeaseClaimRejectedException>(() =>
            runtime.StartAsync(RoutingId.From("conflict-node")).AsTask()
        );
    }

    [Fact]
    public async Task Startup_ClaimConflict_RemainsAnErrorWhenConfirmationReadTimesOut()
    {
        var time = new ControllableTimeProvider();
        var options = new ZLinkLocationOptions
        {
            OwnerLeaseRenewTimeout = TimeSpan.FromMilliseconds(25),
        };
        var store = new OutageLeaseStore(new ZLinkInMemoryLocationStore(time))
        {
            ConflictClaim = true,
            HoldRead = true,
        };
        await using var runtime = new ZLinkLocationRuntime(options, store, time);
        var budgetCreated = time.WaitForNextTimerAsync(options.OwnerLeaseRenewTimeout);
        var startup = runtime.StartAsync(RoutingId.From("conflict-read-timeout-node")).AsTask();
        try
        {
            await Task.WhenAll(budgetCreated, store.ReadStarted.Task)
                .WaitAsync(TimeSpan.FromSeconds(1));
            time.AdvanceMonotonic(options.OwnerLeaseRenewTimeout);
            await Assert.ThrowsAsync<ZLinkOwnerLeaseClaimRejectedException>(() =>
                startup.WaitAsync(TimeSpan.FromSeconds(1))
            );
            Assert.Equal(1, store.ReadCalls);
        }
        finally
        {
            store.ReleaseRead.TrySetResult();
        }
    }

    [Fact]
    public async Task Startup_ClaimGenerationExhausted_IsAnError()
    {
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions(),
            new TerminalClaimStore(new ZLinkOwnerLeaseClaimResult.GenerationExhausted())
        );

        await Assert.ThrowsAsync<ZLinkOwnerLeaseClaimRejectedException>(() =>
            runtime.StartAsync(RoutingId.From("exhausted-node")).AsTask()
        );
    }

    [Fact]
    public async Task Restart_UsesFreshOwnerGeneration_AndReportsStoppedLeaseUnhealthy()
    {
        var time = new ManualTimeProvider();
        var store = new ZLinkInMemoryLocationStore(time);
        await using var runtime = NewRuntime(store, time);

        await runtime.StartAsync(RoutingId.From("stable-node"));
        var firstOwner = runtime.OwnerId;
        Assert.True(runtime.GetHealthSnapshot().Healthy);

        await runtime.StopAsync();
        Assert.False(runtime.GetHealthSnapshot().Healthy);

        await runtime.StartAsync(RoutingId.From("stable-node"));
        Assert.NotEqual(firstOwner, runtime.OwnerId);
        Assert.True(runtime.GetHealthSnapshot().Healthy);
        await runtime.StopAsync();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task FirstHeartbeat_IsDueFromTheInitialLeaseOperationStart(bool claimFails)
    {
        var options = new ZLinkLocationOptions
        {
            OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(100),
        };
        var time = new HeartbeatTimeProvider(options.OwnerLeaseRenewTimeout);
        await using var runtime = new ZLinkLocationRuntime(
            options,
            new FlakyOwnerLeaseStore(new ZLinkInMemoryLocationStore(time)) { Fail = claimFails },
            time
        );
        runtime.OwnerLeaseRenewed += _ => time.Timestamp = 50;
        runtime.OwnerLeaseRenewalFailed += () => time.Timestamp = 50;

        await runtime.StartAsync(RoutingId.From("first-heartbeat-node"));

        var first = await time.FirstTimer.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(TimeSpan.FromMilliseconds(50), first.DueTime);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Heartbeat_RenewsWhenDeadlinePassesDuringTimerRegistration(bool atRegistration)
    {
        var options = new ZLinkLocationOptions();
        var time = new ControllableTimeProvider();
        await using var runtime = new ZLinkLocationRuntime(
            options,
            new ZLinkInMemoryLocationStore(time),
            time
        );
        var probe = new OwnerLeaseRenewalProbe(runtime);
        runtime.OwnerLeaseRenewed += OnInitialClaim;

        await runtime.StartAsync(RoutingId.From("heartbeat-registration-node"));
        await probe.RenewedAsync();
        Assert.Equal(options.OwnerLeaseRenewInterval.Ticks, time.GetTimestamp());

        void OnInitialClaim(ZLinkOwnerLeaseRenewal _)
        {
            runtime.OwnerLeaseRenewed -= OnInitialClaim;
            probe.Arm();
            if (atRegistration)
                time.AdvanceMonotonicBeforeNextTimerRegistration(options.OwnerLeaseRenewInterval);
            else
                time.AdvanceMonotonicAfterNextTimestampRead(options.OwnerLeaseRenewInterval);
        }
    }

    [Fact]
    public async Task Heartbeat_UsesActualStartAfterLateTimer_AndWaitsForInFlightRenewal()
    {
        var options = new ZLinkLocationOptions
        {
            OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(100),
        };
        var time = new HeartbeatTimeProvider(options.OwnerLeaseRenewTimeout);
        var inner = new ZLinkInMemoryLocationStore(time);
        var store = new BlockingHeartbeatStore(inner, blockedRenewCall: 1);
        var runtime = new ZLinkLocationRuntime(options, store, time);
        try
        {
            await runtime.StartAsync(RoutingId.From("late-heartbeat-node"));
            var first = await time.FirstTimer.Task.WaitAsync(TimeSpan.FromSeconds(5));
            time.Timestamp = 150;
            first.Fire();
            await store.HeartbeatStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(time.SecondTimer.Task.IsCompleted);
            Assert.Equal(1, store.RenewCalls);
            time.Timestamp = 200;
            store.ReleaseHeartbeat.TrySetResult();
            var second = await time.SecondTimer.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(TimeSpan.FromMilliseconds(50), second.DueTime);
        }
        finally
        {
            store.ReleaseHeartbeat.TrySetResult();
            await runtime.DisposeAsync();
        }
    }

    [Fact]
    public async Task DisposeAsync_WaitsForInFlightHeartbeatBeforeCleaningOwnerResources()
    {
        var inner = new ZLinkInMemoryLocationStore();
        var store = new BlockingHeartbeatStore(inner);
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions
            {
                OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(5),
                OwnerLeaseTtl = TimeSpan.FromSeconds(15),
            },
            store
        );
        await runtime.StartAsync(RoutingId.From("dispose-node"));
        await store.HeartbeatStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var firstDispose = runtime.DisposeAsync().AsTask();
        var secondDispose = runtime.DisposeAsync().AsTask();
        await Task.Delay(25);
        Assert.False(firstDispose.IsCompleted);
        Assert.False(secondDispose.IsCompleted);

        store.ReleaseHeartbeat.TrySetResult();
        await Task.WhenAll(firstDispose, secondDispose).WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(2, store.RenewCalls);
        Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
            await inner.ReadOwnerLeaseAsync(runtime.OwnerId)
        );
    }

    [Fact]
    public async Task DisposeAsync_PreventsQueuedStartFromCreatingANewRuntimeGeneration()
    {
        var inner = new ZLinkInMemoryLocationStore();
        var store = new BlockingHeartbeatStore(inner);
        var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions
            {
                OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(5),
                OwnerLeaseTtl = TimeSpan.FromSeconds(15),
            },
            store
        );
        await runtime.StartAsync(RoutingId.From("dispose-race-node"));
        await store.HeartbeatStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var stop = runtime.StopAsync().AsTask();
        await Task.Delay(25);
        Assert.False(stop.IsCompleted);
        var queuedStart = runtime.StartAsync(RoutingId.From("forbidden-generation")).AsTask();
        var dispose = runtime.DisposeAsync().AsTask();
        var repeatedDispose = runtime.DisposeAsync().AsTask();
        Assert.Same(dispose, repeatedDispose);

        store.ReleaseHeartbeat.TrySetResult();
        await stop.WaitAsync(TimeSpan.FromSeconds(5));
        await Assert.ThrowsAsync<ObjectDisposedException>(() => queuedStart);
        await dispose.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(2, store.RenewCalls);
        Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
            await inner.ReadOwnerLeaseAsync(runtime.OwnerId)
        );
        await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
            await runtime.StartAsync(RoutingId.From("after-dispose"))
        );
    }

    [Fact]
    public async Task SynchronousServiceProviderDispose_CannotSilentlyPartiallyDisposeLocationRuntime()
    {
        var store = new ZLinkInMemoryLocationStore();
        var runtime = new ZLinkLocationRuntime(new ZLinkLocationOptions(), store);
        var provider = new ServiceCollection().AddSingleton(_ => runtime).BuildServiceProvider();
        _ = provider.GetRequiredService<ZLinkLocationRuntime>();

        var failure = Assert.Throws<InvalidOperationException>(provider.Dispose);
        Assert.Contains("IAsyncDisposable", failure.Message, StringComparison.Ordinal);

        await runtime.DisposeAsync();
    }

    [Fact]
    public async Task InMemory_Registration_Resolves_Resolvers_Query_And_Shared_Store()
    {
        var services = new ServiceCollection();
        services.AddZLinkFramework(options => options.UseTestLocationStore());
        await using var provider = services.BuildServiceProvider();

        Assert.NotNull(provider.GetRequiredService<IZLinkMeshNodeLocationResolver>());
        Assert.NotNull(provider.GetRequiredService<ZLinkLocationAddressResolvers>());
        Assert.NotNull(provider.GetRequiredService<IZLinkLocationRuntimeQuery>());

        // The unified store is registered as one shared service instance.
        var first = provider.GetRequiredService<IZLinkLocationRepository>();
        var second = provider.GetRequiredService<IZLinkLocationRepository>();
        Assert.Same(first, second);
    }

    private static async ValueTask RegisterObjectNodeAsync(ZLinkLocationRuntime runtime)
    {
        var descriptor = InMemoryLocationStoreTests.MeshNode(
            runtime.OwnerId,
            nodeRid: "node-1"
        ) with
        {
            ObjectRole = ZLinkMeshNodeObjectRole.Server,
            EntrySpotId = "node-1-entry-test",
            ObjectCapabilities =
            [
                new ZLinkObjectCapability(
                    ZLinkPlacementObjectKind.Actor,
                    "player",
                    ZLinkObjectMaintenancePolicyKind.Recreate,
                    HasSnapshotAdapter: false,
                    Limit: 0
                ),
                new ZLinkObjectCapability(
                    ZLinkPlacementObjectKind.UserSpot,
                    "game",
                    ZLinkObjectMaintenancePolicyKind.Recreate,
                    HasSnapshotAdapter: false,
                    Limit: 0
                ),
            ],
            Capacity = new ZLinkPlacementCapacity(
                new ZLinkPopulationCapacity(0, 0, 0),
                new ZLinkPopulationCapacity(0, 0, 0),
                [new ZLinkSpotTypeCapacity(ZLinkPlacementObjectKind.UserSpot, "game", 0, 0, 0)]
            ),
        };
        Assert.Equal(
            ZLinkLocationWriteStatus.Stored,
            (
                await runtime.WriteDescriptorAsync(descriptor, ZLinkLocationWriteIntent.NewClaim)
            ).Status
        );
    }

    private static ZLinkObjectReservationRequest AuthorityReservation(
        ZLinkLocationRuntime runtime,
        string key,
        ZLinkPlacementObjectKind kind,
        string stableType
    )
    {
        var encoded = System.Text.Encoding.UTF8.GetBytes(key);
        return new ZLinkObjectReservationRequest(
            kind,
            new ZLinkAuthorityKey(key),
            stableType,
            kind == ZLinkPlacementObjectKind.InstanceSpot ? ReadOnlyMemory<byte>.Empty : encoded,
            new ZLinkMeshNodeDescriptorKey("play", RoutingId.From("node-1")),
            1,
            runtime.OwnerToken,
            new byte[] { 0x10 },
            kind == ZLinkPlacementObjectKind.Actor
                ? new ZLinkCapacityVector(1, 0, null)
                : new ZLinkCapacityVector(0, 1, new ZLinkSpotTypeCapacityDelta(kind, stableType, 1))
        )
        {
            ActivationRecovery =
                kind == ZLinkPlacementObjectKind.InstanceSpot
                    ? new($"intent:{key}", SHA256.HashData(encoded), encoded.Length)
                    : null,
        };
    }

    private static async ValueTask CommitAuthorityAsync(
        ZLinkLocationRuntime runtime,
        string key,
        ZLinkPlacementObjectKind kind,
        string stableType
    )
    {
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await runtime.Store.ReserveAsync(AuthorityReservation(runtime, key, kind, stableType))
        );
        Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await runtime.Store.CommitAsync(reserved.Reservation, new byte[] { 0x20 })
        );
    }

    private static ZLinkLocationRuntime NewRuntime(
        IZLinkLocationRepository store,
        ManualTimeProvider time
    ) => new(new ZLinkLocationOptions(), store, time);

    private sealed class FlakyOwnerLeaseStore(IZLinkLocationRepository inner)
        : ZLinkLocationStoreTestDouble
    {
        public bool Fail { get; set; }

        public override async ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        )
        {
            if (Fail)
                throw new InvalidOperationException("store unreachable");
            return await inner.ClaimOwnerLeaseAsync(ownerId, leaseTtl, cancellationToken);
        }

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        ) => inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) =>
            Fail
                ? throw new InvalidOperationException("store unreachable")
                : inner.RenewOwnerLeaseAsync(token, leaseTtl, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseReleaseResult> ReleaseOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            CancellationToken cancellationToken = default
        ) => inner.ReleaseOwnerLeaseAsync(token, cancellationToken);
    }

    private sealed class TerminalClaimStore(ZLinkOwnerLeaseClaimResult result)
        : ZLinkLocationStoreTestDouble
    {
        public override ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => ValueTask.FromResult(result);

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        ) =>
            ValueTask.FromResult<ZLinkOwnerLeaseReadResult>(
                new ZLinkOwnerLeaseReadResult.Missing()
            );
    }

    private sealed class HangingOwnerLeaseStore(IZLinkLocationRepository inner)
        : ZLinkLocationStoreTestDouble
    {
        private readonly TaskCompletionSource<ZLinkOwnerLeaseClaimResult> claim = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource<ZLinkOwnerLeaseRenewResult> renewal = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        public override ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => new(claim.Task);

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        ) => inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => new(renewal.Task);

        public override ValueTask<ZLinkOwnerLeaseReleaseResult> ReleaseOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            CancellationToken cancellationToken = default
        ) => inner.ReleaseOwnerLeaseAsync(token, cancellationToken);
    }

    private sealed class NonCooperativeClaimStore : ZLinkLocationStoreTestDouble
    {
        private readonly TaskCompletionSource<ZLinkOwnerLeaseClaimResult> _claim = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource<ZLinkOwnerLeaseReadResult> _read = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private int _readCalls;

        public int ReadCalls => Volatile.Read(ref _readCalls);

        public override ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => new(_claim.Task);

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref _readCalls);
            return new ValueTask<ZLinkOwnerLeaseReadResult>(_read.Task);
        }
    }

    private sealed class AmbiguousCommittedClaimStore(
        IZLinkLocationRepository inner,
        int hiddenReads = 0
    ) : ZLinkLocationStoreTestDouble
    {
        private int _claimCalls;
        private int _readCalls;

        public int ClaimCalls => Volatile.Read(ref _claimCalls);

        public int ReadCalls => Volatile.Read(ref _readCalls);

        public override async ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        )
        {
            var call = Interlocked.Increment(ref _claimCalls);
            var result = await inner.ClaimOwnerLeaseAsync(ownerId, leaseTtl, cancellationToken);
            if (call == 1)
                throw new TimeoutException("claim response was lost");
            return result;
        }

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        )
        {
            var call = Interlocked.Increment(ref _readCalls);
            return call <= hiddenReads
                ? ValueTask.FromResult<ZLinkOwnerLeaseReadResult>(
                    new ZLinkOwnerLeaseReadResult.Missing()
                )
                : inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);
        }
    }

    // Captures the heartbeat delay timers. Renew deadlines run on the same
    // clock with the renew timeout as due time; they are not heartbeat timers.
    private sealed class HeartbeatTimeProvider(TimeSpan renewTimeout) : TimeProvider
    {
        private int _timerCount;
        public long Timestamp { get; set; }
        public override long TimestampFrequency => 1000;

        public override long GetTimestamp() => Timestamp;

        public override DateTimeOffset GetUtcNow() => DateTimeOffset.UnixEpoch;

        public TaskCompletionSource<HeartbeatTimer> FirstTimer { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource<HeartbeatTimer> SecondTimer { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override ITimer CreateTimer(
            TimerCallback callback,
            object? state,
            TimeSpan dueTime,
            TimeSpan period
        )
        {
            var timer = new HeartbeatTimer(callback, state, dueTime);
            if (dueTime == renewTimeout || dueTime == Timeout.InfiniteTimeSpan)
                return timer;
            if (Interlocked.Increment(ref _timerCount) == 1)
                FirstTimer.TrySetResult(timer);
            else
                SecondTimer.TrySetResult(timer);
            return timer;
        }
    }

    private sealed class HeartbeatTimer(TimerCallback callback, object? state, TimeSpan dueTime)
        : ITimer
    {
        public TimeSpan DueTime { get; } = dueTime;

        public void Fire() => callback(state);

        public bool Change(TimeSpan dueTime, TimeSpan period) => false;

        public void Dispose() { }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class BlockingHeartbeatStore(
        IZLinkLocationRepository inner,
        int blockedRenewCall = 2
    ) : ZLinkLocationStoreTestDouble
    {
        private int _renewCalls;

        public TaskCompletionSource HeartbeatStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource ReleaseHeartbeat { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int RenewCalls => Volatile.Read(ref _renewCalls);

        public override ValueTask<long> RemoveAllByOwnerAsync(
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveAllByOwnerAsync(owner, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => inner.ClaimOwnerLeaseAsync(ownerId, leaseTtl, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        ) => inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);

        public override async ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        )
        {
            if (Interlocked.Increment(ref _renewCalls) == blockedRenewCall)
            {
                HeartbeatStarted.TrySetResult();
                await ReleaseHeartbeat.Task.ConfigureAwait(false);
            }

            return await inner
                .RenewOwnerLeaseAsync(token, leaseTtl, cancellationToken)
                .ConfigureAwait(false);
        }

        public override ValueTask<ZLinkOwnerLeaseReleaseResult> ReleaseOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            CancellationToken cancellationToken = default
        ) => inner.ReleaseOwnerLeaseAsync(token, cancellationToken);
    }

    private sealed class CancelingOwnerCleanupStore(IZLinkLocationRepository inner)
        : ZLinkLocationStoreTestDouble
    {
        private int _renewCalls;

        public TaskCompletionSource RemovalStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int RenewCalls => Volatile.Read(ref _renewCalls);

        public override ValueTask<long> RemoveAllByOwnerAsync(
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveAllByOwnerAsync(owner, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => inner.ClaimOwnerLeaseAsync(ownerId, leaseTtl, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        ) => inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        )
        {
            Interlocked.Increment(ref _renewCalls);
            return inner.RenewOwnerLeaseAsync(token, leaseTtl, cancellationToken);
        }

        public override async ValueTask<ZLinkOwnerLeaseReleaseResult> ReleaseOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            CancellationToken cancellationToken = default
        )
        {
            RemovalStarted.TrySetResult();
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken).ConfigureAwait(false);
            return ZLinkOwnerLeaseReleaseResult.Stale;
        }
    }

    private sealed class FailOnceOwnerCleanupStore(IZLinkLocationRepository inner)
        : ZLinkLocationStoreTestDouble
    {
        private int _fail = 1;
        private int _renewals;

        public TaskCompletionSource HeartbeatAfterFailure { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override ValueTask<long> RemoveAllByOwnerAsync(
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) =>
            Interlocked.Exchange(ref _fail, 0) != 0
                ? throw new InvalidOperationException("owner cleanup unavailable")
                : inner.RemoveAllByOwnerAsync(owner, cancellationToken);

        public override ValueTask<ZLinkLocationWriteResult> UpdateMeshNodeAsync(
            ZLinkMeshNodeDescriptor descriptor,
            ZLinkLocationWriteIntent intent,
            CancellationToken cancellationToken = default
        ) => inner.UpdateMeshNodeAsync(descriptor, intent, cancellationToken);

        public override ValueTask<ZLinkLocationWriteStatus> RemoveMeshNodeAsync(
            ZLinkMeshNodeDescriptorKey key,
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        ) => inner.RemoveMeshNodeAsync(key, owner, cancellationToken);

        public override ValueTask<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> ListMeshNodesAsync(
            string meshName,
            ZLinkPageRequest page,
            CancellationToken cancellationToken = default
        ) => inner.ListMeshNodesAsync(meshName, page, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        ) => inner.ClaimOwnerLeaseAsync(ownerId, leaseTtl, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        ) => inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);

        public override ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        )
        {
            if (Interlocked.Increment(ref _renewals) >= 2)
                HeartbeatAfterFailure.TrySetResult();
            return inner.RenewOwnerLeaseAsync(token, leaseTtl, cancellationToken);
        }

        public override ValueTask<ZLinkOwnerLeaseReleaseResult> ReleaseOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            CancellationToken cancellationToken = default
        ) => inner.ReleaseOwnerLeaseAsync(token, cancellationToken);

        public override ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
            ZLinkAuthorityKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAuthorityAsync(key, cancellationToken);

        public override ValueTask<ZLinkAuthorityCompareExchangeResult> CompareExchangeAuthorityAsync(
            ZLinkAuthorityKey key,
            string expectedStoreVersion,
            ZLinkAuthorityMutation mutation,
            CancellationToken cancellationToken = default
        ) =>
            inner.CompareExchangeAuthorityAsync(
                key,
                expectedStoreVersion,
                mutation,
                cancellationToken
            );

        public override ValueTask<ZLinkAuthorityScanResult> ListAuthoritiesAsync(
            string prefix,
            ZLinkAuthorityScanCursor? cursor,
            int limit,
            CancellationToken cancellationToken = default
        ) => inner.ListAuthoritiesAsync(prefix, cursor, limit, cancellationToken);

        public override ValueTask<ReadOnlyMemory<byte>?> ReadCreationRequestAsync(
            string reservationId,
            CancellationToken cancellationToken = default
        ) => inner.ReadCreationRequestAsync(reservationId, cancellationToken);

        public override ValueTask<ZLinkObjectReserveResult> ReserveAsync(
            ZLinkObjectReservationRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ReserveAsync(request, cancellationToken);

        public override ValueTask<ZLinkObjectCommitResult> CommitAsync(
            ZLinkObjectReservation reservation,
            ReadOnlyMemory<byte> readyPayload,
            CancellationToken cancellationToken = default
        ) => inner.CommitAsync(reservation, readyPayload, cancellationToken);

        public override ValueTask<ZLinkObjectCreationCompleteResult> CompleteCreationAsync(
            ZLinkObjectReservation reservation,
            ZLinkObjectCreationCompletion completion,
            CancellationToken cancellationToken = default
        ) => inner.CompleteCreationAsync(reservation, completion, cancellationToken);

        public override ValueTask<ZLinkCreationTerminalReadResult> ReadCreationTerminalAsync(
            ZLinkCreationOperationId operation,
            CancellationToken cancellationToken = default
        ) => inner.ReadCreationTerminalAsync(operation, cancellationToken);

        public override ValueTask<ZLinkObjectAbortResult> AbortAsync(
            ZLinkObjectReservation reservation,
            CancellationToken cancellationToken = default
        ) => inner.AbortAsync(reservation, cancellationToken);

        public override ValueTask<ZLinkAggregatePrepareResult> PrepareAggregateAsync(
            ZLinkAggregatePrepareRequest request,
            CancellationToken cancellationToken = default
        ) => inner.PrepareAggregateAsync(request, cancellationToken);

        public override ValueTask<ZLinkAggregateCommitResult> CommitAggregateAsync(
            ZLinkAggregateFence fence,
            CancellationToken cancellationToken = default
        ) => inner.CommitAggregateAsync(fence, cancellationToken);

        public override ValueTask<ZLinkAggregateAbortResult> AbortAggregateAsync(
            ZLinkAggregateFence fence,
            CancellationToken cancellationToken = default
        ) => inner.AbortAggregateAsync(fence, cancellationToken);
    }
}
