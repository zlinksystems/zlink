using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Net.NetworkInformation;
using System.Net.Sockets;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Systems.Zlink.Stream.Connector.Contracts;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.UnitTests.Runtime;

namespace Zlink.Framework.UnitTests;

public sealed class DrainCoordinatorTests : RegistrationValidationSupport
{
    [Fact]
    public async Task Host_relocation_section_14_closing_context()
    {
        var clock = new ControllableTimeProvider();
        var budget = TimeSpan.FromSeconds(5);
        var wallDeadline = clock.GetUtcNow() + budget;
        using var deadline = new ZLinkDeadlineDelay.Cancellation(budget, clock);
        clock.AdjustUtc(-budget);
        clock.AdvanceMonotonic(budget);
        var calls = 0;
        await ZLinkSpotClosingInvocation.InvokeAsync(
            (context, signal) =>
            {
                Assert.Equal(wallDeadline, context.Deadline);
                Assert.True(signal.IsCancellationRequested);
                calls++;
                return ValueTask.CompletedTask;
            },
            ZLinkSpotCloseReason.HostShutdown,
            wallDeadline,
            deadline.Token
        );

        Assert.Equal(1, calls);
    }

    [Theory]
    [InlineData("ZLink host lifecycle changed. state=Draining", false)]
    [InlineData("ZLink host lifecycle changed. state=Drained", false)]
    [InlineData("ZLink host lifecycle changed. state=ForceStopping", true)]
    [InlineData("ZLink drain execution failed before terminal teardown.", true)]
    [InlineData("ZLink drain owner snapshot failed.", true)]
    [InlineData("ZLink drain unfinished operation record failed.", true)]
    [InlineData("ZLink forced drain teardown failed.", true)]
    [InlineData("runtime drain deadline exceeded; unfinished:", true)]
    public async Task FrameworkDiagnosticLogTests_Drain_completes_while_the_provider_is_blocked(
        string message,
        bool force
    )
    {
        var logger = new BlockingDiagnosticLogger<ZLinkDrainCoordinator>(message);
        var failure = new InvalidOperationException("test failure");
        var executor = new FakeDrainExecutor
        {
            ForceCompletion = message.Contains("forced drain teardown", StringComparison.Ordinal)
                ? Task.FromException(failure)
                : null,
        };
        if (message.Contains("execution failed", StringComparison.Ordinal))
            executor.Complete.SetException(failure);
        else
            executor.Complete.SetResult(force ? ZLinkDrainForceReason.DeadlineExceeded : null);
        using var coordinator = new ZLinkDrainCoordinator(
            new ZLinkDrainAdmissionGate(),
            executor,
            flowCaptureEnabled: () => true,
            logger: logger,
            snapshotUnfinished: () => throw failure,
            traceUnfinished: _ => throw failure
        );
        var operation = Task.Run(async () => await coordinator.DrainAsync(TimeSpan.FromMinutes(1)));
        var log = await logger.AssertDeliveredWhileCompletingAsync(operation);
        Assert.Equal(force, await operation is ForceStopped);
        if (message.Contains("failed", StringComparison.Ordinal))
            Assert.Same(failure, log.Error);
    }

    [Fact]
    public async Task FrameworkDiagnosticLogTests_Drain_executor_completes_while_the_provider_is_blocked()
    {
        var logger = new BlockingDiagnosticLogger<ZLinkFrameworkDrainExecutor>(
            "ZLink drain operation failed"
        );
        var failure = new ZLinkDrainForceException(
            ZLinkDrainForceReason.OwnerCleanupFailed,
            [new InvalidOperationException("cleanup failure")]
        );
        var probe = new DrainExecutionProbe();
        var executor = new ZLinkFrameworkDrainExecutor(
            new AuditRuntimeFailureReporter(),
            probe.Operations with
            {
                CleanupOwner = _ => ValueTask.FromException(failure),
            },
            new ZLinkLocationOptions(),
            logger
        );
        var operation = Task.Run(async () =>
            await executor.ExecuteAsync(TimeSpan.FromMinutes(1), default)
        );
        var log = await logger.AssertDeliveredWhileCompletingAsync(operation);
        Assert.IsType<ZLinkDrainForceException>(log.Error);
        Assert.Equal(ZLinkDrainForceReason.OwnerCleanupFailed, await operation);
    }

    [Fact]
    public async Task ForceStop2646_Fallback_Uses_The_Expired_Drain_Token()
    {
        var entered = new TaskCompletionSource<CancellationToken>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var executor = new FakeDrainExecutor { WaitForDeadline = true, ForceEntered = entered };
        using var coordinator = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        var stopping = coordinator.DrainAsync(TimeSpan.FromMilliseconds(20)).AsTask();
        var token = await entered.Task;
        Assert.True(token.IsCancellationRequested);
        Assert.IsType<ForceStopped>(await stopping);
        Assert.Equal(1, executor.ForceCount);
    }

    [Fact]
    public async Task ForceStop2646_Uses_Expired_Shutdown_Token_And_Observes_Teardown()
    {
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        var pending = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource<CancellationToken>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var executor = new FakeDrainExecutor
        {
            ShutdownToken = cancellation.Token,
            ForceCompletion = pending.Task,
            ForceEntered = entered,
        };
        using var coordinator = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        var stopping = coordinator
            .ForceStopAsync(ZLinkDrainForceReason.DeadlineExceeded, TimeSpan.FromSeconds(1))
            .AsTask();
        Assert.Equal(cancellation.Token, await entered.Task);
        Assert.False(stopping.IsCompleted);
        pending.SetResult();
        Assert.IsType<ForceStopped>(await stopping);
        Assert.Equal(1, executor.ForceCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Force_cleanup_uses_the_coordinators_token_for_every_owner(bool expired)
    {
        var probe = new DrainExecutionProbe();
        using var bound = new CancellationTokenSource();
        if (expired)
            bound.Cancel();
        var observed = new List<CancellationToken>();
        var executor = new ZLinkFrameworkDrainExecutor(
            new AuditRuntimeFailureReporter(),
            probe.Operations with
            {
                StopAutoConnect = token =>
                {
                    observed.Add(token);
                    return ValueTask.CompletedTask;
                },
                ForceStopRuntime = token =>
                {
                    observed.Add(token);
                    return ValueTask.CompletedTask;
                },
                CleanupOwner = token =>
                {
                    observed.Add(token);
                    return ValueTask.CompletedTask;
                },
                StopLocation = token =>
                {
                    observed.Add(token);
                    return ValueTask.CompletedTask;
                },
            },
            new ZLinkLocationOptions()
        );
        executor.RequestShutdown(TimeSpan.FromMinutes(1));
        await executor.ForceStopAsync(ZLinkDrainForceReason.DeadlineExceeded, bound.Token);
        Assert.Equal(4, observed.Count);
        Assert.All(observed, token => Assert.Equal(bound.Token, token));
    }

    [Fact]
    public async Task Force_cleanup_preserves_independent_failures_for_the_coordinator()
    {
        var probe = new DrainExecutionProbe();
        using var bound = new CancellationTokenSource();
        var first = new OperationCanceledException(bound.Token);
        var second = new OperationCanceledException(bound.Token);
        var executor = new ZLinkFrameworkDrainExecutor(
            new AuditRuntimeFailureReporter(),
            probe.Operations with
            {
                StopAutoConnect = _ =>
                {
                    bound.Cancel();
                    return ValueTask.FromException(first);
                },
                ForceStopRuntime = _ => ValueTask.FromException(second),
            },
            new ZLinkLocationOptions()
        );
        // An expired shutdown deadline made the executor replace an aggregate
        // with a new cancellation exception, losing the original failures.
        executor.RequestShutdown(TimeSpan.FromMilliseconds(1));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            Task.Delay(Timeout.InfiniteTimeSpan, executor.ShutdownCancellationToken)
        );
        var failure = await Assert.ThrowsAsync<AggregateException>(() =>
            executor.ForceStopAsync(ZLinkDrainForceReason.DeadlineExceeded, bound.Token).AsTask()
        );
        Assert.Equal(new Exception[] { first, second }, failure.InnerExceptions);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Startup_Cancellation_Observes_Late_Commit_After_Renew_Deadline(bool hosted)
    {
        var store = new StartupPendingReleaseStore(commitBeforeResponse: false);
        var time = new ControllableTimeProvider();
        var options = new ZLinkLocationOptions { OwnerLeaseRenewTimeout = StartupRenewTimeout };
        var heartbeatTimer = time.WaitForNextTimerAsync(
            options.OwnerLeaseRenewInterval - StartupRenewTimeout
        );
        var location = new ZLinkLocationRuntime(options, store, time);
        await using var locationDispose = time.DisposeWithRealTimeAdvance(location);
        using var host = hosted ? CreateStartupClaimHost(location) : null;
        using var cancellation = new CancellationTokenSource();
        store.OnClaimStarted = cancellation.Cancel;
        var start = host is null
            ? location.StartAsync(RoutingId.From("late-claim"), cancellation.Token).AsTask()
            : host.StartAsync(cancellation.Token);
        try
        {
            await store.ClaimStarted.Task.WaitAsync(StartupTestTimeout);
            time.AdvanceMonotonic(StartupRenewTimeout);
            Assert.Equal(0, store.ReadCalls);
            await store.CommitClaimAsync();
            store.ReleaseAllowed.TrySetResult();

            var failure = await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                start.WaitAsync(StartupTestTimeout)
            );
            Assert.Null(failure.InnerException);
            Assert.Equal(1, store.ReadCalls);
            Assert.False(store.ReadBeforeClaimResponse);
            Assert.Equal(1, store.ReleaseCalls);
            Assert.Equal(0, store.RenewCalls);
            Assert.False(heartbeatTimer.IsCompleted);
            Assert.Equal(0, time.ActiveTimerCount);
            Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
                await store.Inner.ReadOwnerLeaseAsync(store.OwnerId!)
            );
        }
        finally
        {
            store.CompleteOutstandingCalls();
        }
    }

    [Fact]
    public async Task Startup_Cancellation_After_Renew_Deadline_Releases_Committed_Claim()
    {
        var store = new StartupPendingReleaseStore();
        var time = new ControllableTimeProvider();
        var location = new ZLinkLocationRuntime(
            new ZLinkLocationOptions { OwnerLeaseRenewTimeout = StartupRenewTimeout },
            store,
            time
        );
        await using var locationDispose = time.DisposeWithRealTimeAdvance(location);
        using var cancellation = new CancellationTokenSource();
        location.OwnerLeaseRenewalFailed += cancellation.Cancel;
        var start = location
            .StartAsync(RoutingId.From("cancelled-after-renew"), cancellation.Token)
            .AsTask();
        try
        {
            await store.ClaimStarted.Task.WaitAsync(StartupTestTimeout);
            using var response = store.ClaimToken.Register(() =>
                store.ClaimResponse.TrySetCanceled(store.ClaimToken)
            );
            store.ReleaseAllowed.TrySetResult();
            time.AdvanceMonotonic(StartupRenewTimeout);

            var failure = await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                start.WaitAsync(StartupTestTimeout)
            );
            Assert.Null(failure.InnerException);
            Assert.Equal(1, store.ReadCalls);
            Assert.Equal(1, store.ReleaseCalls);
            Assert.Equal(0, store.RenewCalls);
            Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
                await store.Inner.ReadOwnerLeaseAsync(store.OwnerId!)
            );
        }
        finally
        {
            store.CompleteOutstandingCalls();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Startup_Cancellation_Host_Awaits_Release_And_Preserves_Release_Failure(
        bool releaseFails
    )
    {
        var releaseFailure = releaseFails
            ? new InvalidOperationException("owner lease release failed")
            : null;
        var store = new StartupPendingReleaseStore { ReleaseFailure = releaseFailure };
        var time = new ControllableTimeProvider();
        var location = new ZLinkLocationRuntime(
            new ZLinkLocationOptions { OwnerLeaseRenewTimeout = StartupRenewTimeout },
            store,
            time
        );
        await using var locationDispose = time.DisposeWithRealTimeAdvance(location);
        using var host = CreateStartupClaimHost(location);
        using var cancellation = new CancellationTokenSource();
        store.OnClaimStarted = cancellation.Cancel;
        var start = host.StartAsync(cancellation.Token);
        try
        {
            await store.ClaimStarted.Task.WaitAsync(StartupTestTimeout);
            store.ClaimResponse.TrySetException(
                new InvalidOperationException("claim response lost")
            );
            await store.ReleaseStarted.Task.WaitAsync(StartupTestTimeout);
            time.AdvanceMonotonic(StartupRenewTimeout);
            Assert.False(start.IsCompleted);
            store.ReleaseAllowed.TrySetResult();

            var failure = await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                start.WaitAsync(StartupTestTimeout)
            );
            Assert.True(failure.CancellationToken.IsCancellationRequested);
            Assert.Same(releaseFailure, failure.InnerException);
            Assert.Equal(1, store.ReadCalls);
            Assert.Equal(1, store.ReleaseCalls);
            Assert.Equal(0, store.RenewCalls);
            if (releaseFails)
            {
                var terminal = host
                    .Services.GetRequiredService<IZLinkFrameworkRuntime>()
                    .Status.TerminationResult;
                Assert.NotNull(terminal);
                Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, terminal.Value.Outcome);
            }
            else
            {
                Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
                    await store.Inner.ReadOwnerLeaseAsync(store.OwnerId!)
                );
            }
        }
        finally
        {
            store.CompleteOutstandingCalls();
        }
    }

    [Fact]
    public async Task Startup_Cancellation_Default_Stop_Deadline_Abandons_Pending_Claim_Once()
    {
        var store = new StartupPendingReleaseStore();
        var time = new ControllableTimeProvider();
        var location = new ZLinkLocationRuntime(
            new ZLinkLocationOptions { OwnerLeaseRenewTimeout = StartupRenewTimeout },
            store,
            time
        );
        await using var locationDispose = time.DisposeWithRealTimeAdvance(location);
        using var cancellation = new CancellationTokenSource();
        store.OnClaimStarted = cancellation.Cancel;
        var start = location
            .StartAsync(RoutingId.From("pending-claim"), cancellation.Token)
            .AsTask();
        try
        {
            await store.ClaimStarted.Task.WaitAsync(StartupTestTimeout);
            var deadline = ZLinkFrameworkMaintenanceRuntime.DefaultDeadline;
            var stopping = location.StopAsync().AsTask();
            var hasDefaultDeadline = time.HasTimerDueIn(deadline);
            time.AdvanceMonotonic(deadline);
            var failure = await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                start.WaitAsync(StartupTestTimeout)
            );
            Assert.True(failure.CancellationToken.IsCancellationRequested);
            await stopping.WaitAsync(StartupTestTimeout);
            Assert.False(store.ClaimResponse.Task.IsCompleted);
            Assert.Equal(0, store.ReadCalls);
            Assert.Equal(0, store.ReleaseCalls);
            Assert.Equal(0, store.OwnerSweepCalls);
            Assert.Equal(0, store.RenewCalls);
            Assert.True(hasDefaultDeadline);
            Assert.IsType<ZLinkOwnerLeaseReadResult.Found>(
                await store.Inner.ReadOwnerLeaseAsync(store.OwnerId!)
            );
        }
        finally
        {
            store.CompleteOutstandingCalls();
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Startup_Cancellation_Expired_Stop_Deadline_Skips_Next_Store_Request(
        bool beforeRead
    )
    {
        const string scopeName = "startup-cleanup-before-read";
        var store = new StartupPendingReleaseStore();
        using var cancellation = new CancellationTokenSource();
        using var stopDeadline = new CancellationTokenSource();
        using var meter = new MeterListener();
        if (beforeRead)
        {
            // The renewal failure counter is emitted after the pending claim faults,
            // immediately before cleanup would submit the confirmation read.
            meter.InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Name == "zlink.location.owner_lease.renew.failures")
                    listener.EnableMeasurementEvents(instrument);
            };
            meter.SetMeasurementEventCallback<long>(
                (_, _, tags, _) =>
                {
                    foreach (var tag in tags)
                        if (tag.Key == "scope_name" && Equals(tag.Value, scopeName))
                            stopDeadline.Cancel();
                }
            );
            meter.Start();
        }
        else
        {
            store.OnReadCompleted = stopDeadline.Cancel;
        }

        var time = new ControllableTimeProvider();
        var location = new ZLinkLocationRuntime(
            new ZLinkLocationOptions(),
            store,
            time,
            metricScopes: [new("mesh", scopeName)]
        );
        await using var locationDispose = time.DisposeWithRealTimeAdvance(location);
        store.OnClaimStarted = cancellation.Cancel;
        var start = location
            .StartAsync(
                RoutingId.From("expired-before-store"),
                cancellation.Token,
                stopDeadline.Token
            )
            .AsTask();
        try
        {
            await store.ClaimStarted.Task.WaitAsync(StartupTestTimeout);
            if (beforeRead)
                store.ClaimResponse.TrySetException(
                    new InvalidOperationException("claim response lost")
                );
            else
                store.ReturnCommittedClaim();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                start.WaitAsync(StartupTestTimeout)
            );
            Assert.True(stopDeadline.IsCancellationRequested);
            Assert.Equal(beforeRead ? 0 : 1, store.ReadCalls);
            Assert.Equal(0, store.ReleaseCalls);
            Assert.Equal(0, store.OwnerSweepCalls);
            Assert.Equal(0, store.RenewCalls);
        }
        finally
        {
            store.CompleteOutstandingCalls();
        }
    }

    [Fact]
    public async Task Startup_Cancellation_Host_Stop_Deadline_Abandons_Pending_Claim_Once()
    {
        var store = new StartupPendingReleaseStore();
        var time = new ControllableTimeProvider();
        var location = new ZLinkLocationRuntime(new ZLinkLocationOptions(), store, time);
        await using var locationDispose = time.DisposeWithRealTimeAdvance(location);
        using var host = CreateStartupClaimHost(location);
        using var cancellation = new CancellationTokenSource();
        var runtime = host.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        Task<ZLinkFrameworkTerminationResult>? shutdown = null;
        store.OnClaimStarted = () =>
        {
            shutdown = runtime.ShutdownAsync(TimeSpan.FromMilliseconds(1)).AsTask();
            cancellation.Cancel();
        };
        var start = host.StartAsync(cancellation.Token);
        try
        {
            await store.ClaimStarted.Task.WaitAsync(StartupTestTimeout);
            var failure = await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                start.WaitAsync(StartupTestTimeout)
            );
            Assert.True(failure.CancellationToken.IsCancellationRequested);
            var result = await shutdown!.WaitAsync(StartupTestTimeout);
            Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, result.Outcome);
            Assert.False(store.ClaimResponse.Task.IsCompleted);
            Assert.Equal(0, store.ReadCalls);
            Assert.Equal(0, store.ReleaseCalls);
            Assert.Equal(0, store.OwnerSweepCalls);
            Assert.Equal(0, store.RenewCalls);
            // #5996: emit location.startup_claim_cleanup_abandoned here
        }
        finally
        {
            store.CompleteOutstandingCalls();
        }
    }

    [Fact]
    public async Task Startup_Cancellation_Direct_Stop_Deadline_Bounds_A_Release_Already_In_Progress()
    {
        var store = new StartupPendingReleaseStore();
        var time = new ControllableTimeProvider();
        var location = new ZLinkLocationRuntime(
            new ZLinkLocationOptions { OwnerLeaseRenewTimeout = StartupRenewTimeout },
            store,
            time
        );
        await using var locationDispose = time.DisposeWithRealTimeAdvance(location);
        using var cancellation = new CancellationTokenSource();
        using var stopDeadline = new CancellationTokenSource();
        store.OnClaimStarted = cancellation.Cancel;
        var start = location
            .StartAsync(RoutingId.From("pending-release"), cancellation.Token)
            .AsTask();
        try
        {
            await store.ClaimStarted.Task.WaitAsync(StartupTestTimeout);
            store.ReturnCommittedClaim();
            await store.ReleaseStarted.Task.WaitAsync(StartupTestTimeout);
            var stopping = location.StopAsync(stopDeadline.Token).AsTask();
            time.AdvanceMonotonic(StartupRenewTimeout);
            Assert.False(start.IsCompleted);
            Assert.Equal(1, store.ReleaseCalls);
            Assert.False(store.ReleaseToken.IsCancellationRequested);
            Assert.False(store.ReleaseAllowed.Task.IsCompleted);
            Assert.IsType<ZLinkOwnerLeaseReadResult.Found>(
                await store.Inner.ReadOwnerLeaseAsync(store.OwnerId!)
            );
            stopDeadline.Cancel();

            var failure = await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                start.WaitAsync(StartupTestTimeout)
            );
            Assert.True(failure.CancellationToken.IsCancellationRequested);
            await stopping.WaitAsync(StartupTestTimeout);
            Assert.Contains(
                "cleanup failed",
                location.LastError,
                StringComparison.OrdinalIgnoreCase
            );
            Assert.Equal(1, store.ReadCalls);
            Assert.Equal(1, store.ReleaseCalls);
            Assert.Equal(0, store.RenewCalls);
            Assert.IsType<ZLinkOwnerLeaseReadResult.Found>(
                await store.Inner.ReadOwnerLeaseAsync(store.OwnerId!)
            );
        }
        finally
        {
            store.CompleteOutstandingCalls();
        }
    }

    [Fact]
    public async Task Startup_Cancellation_Completed_Release_Is_Not_Cleanup_Failure()
    {
        var store = new StartupPendingReleaseStore();
        await using var location = new ZLinkLocationRuntime(
            new ZLinkLocationOptions { OwnerLeaseRenewTimeout = StartupRenewTimeout },
            store
        );
        using var cancellation = new CancellationTokenSource();
        using var stopDeadline = new CancellationTokenSource();
        store.OnClaimStarted = cancellation.Cancel;
        store.OnReleaseCompleted = stopDeadline.Cancel;
        var start = location
            .StartAsync(RoutingId.From("completed-release"), cancellation.Token, stopDeadline.Token)
            .AsTask();
        try
        {
            await store.ClaimStarted.Task.WaitAsync(StartupTestTimeout);
            store.ReturnCommittedClaim();
            await store.ReleaseStarted.Task.WaitAsync(StartupTestTimeout);
            store.ReleaseAllowed.TrySetResult();

            var failure = await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                start.WaitAsync(StartupTestTimeout)
            );
            Assert.Null(failure.InnerException);
            Assert.True(stopDeadline.IsCancellationRequested);
            Assert.DoesNotContain(
                "cleanup failed",
                location.LastError ?? string.Empty,
                StringComparison.OrdinalIgnoreCase
            );
            Assert.Equal(1, store.ReadCalls);
            Assert.Equal(1, store.ReleaseCalls);
            Assert.Equal(0, store.RenewCalls);
            Assert.IsType<ZLinkOwnerLeaseReadResult.Missing>(
                await store.Inner.ReadOwnerLeaseAsync(store.OwnerId!)
            );
        }
        finally
        {
            store.CompleteOutstandingCalls();
        }
    }

    [Fact]
    public async Task Startup_Cancellation_Already_Requested_Starts_Host_Deadline_Without_Claim()
    {
        var store = new StartupPendingReleaseStore();
        await using var location = new ZLinkLocationRuntime(new ZLinkLocationOptions(), store);
        using var host = CreateStartupClaimHost(location);
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        var frameworkHost = host
            .Services.GetServices<IHostedService>()
            .Single(service => service is ZLinkFrameworkHostedService);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            frameworkHost.StartAsync(cancellation.Token).WaitAsync(StartupTestTimeout)
        );
        Assert.Null(store.OwnerId);
        Assert.Equal(0, store.ReadCalls);
        Assert.Equal(0, store.ReleaseCalls);
        Assert.Equal(0, store.RenewCalls);
    }

    private static readonly TimeSpan StartupRenewTimeout = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan StartupTestTimeout = TimeSpan.FromSeconds(5);

    private static IHost CreateStartupClaimHost(
        ZLinkLocationRuntime location,
        TimeProvider? timeProvider = null
    )
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(options =>
        {
            if (timeProvider is not null)
                options.UseTestTimeProvider(timeProvider);
            options.AddLocationStore(new ZLinkInMemoryLocationStore());
        });
        builder.Services.AddSingleton(location);
        return builder.Build();
    }

    private sealed class StartupPendingReleaseStore(bool commitBeforeResponse = true)
        : ZLinkLocationStoreTestDouble
    {
        internal ZLinkInMemoryLocationRepository Inner { get; } = new();
        internal TaskCompletionSource ClaimStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReleaseAllowed { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource<ZLinkOwnerLeaseClaimResult> ClaimResponse { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal string? OwnerId { get; private set; }
        internal CancellationToken ClaimToken { get; private set; }
        internal bool ReadBeforeClaimResponse { get; private set; }
        internal int RenewCalls { get; private set; }
        internal int ReadCalls { get; private set; }
        internal int ReleaseCalls { get; private set; }
        internal CancellationToken ReleaseToken { get; private set; }
        internal int OwnerSweepCalls { get; private set; }
        internal Exception? ReleaseFailure { get; set; }
        internal Action? OnClaimStarted { get; set; }
        internal Action? OnReadCompleted { get; set; }
        internal Action? OnReleaseCompleted { get; set; }
        private ZLinkOwnerLeaseClaimResult? _committedClaim;
        private TimeSpan _leaseTtl;

        internal async Task CommitClaimAsync()
        {
            _committedClaim = await Inner.ClaimOwnerLeaseAsync(OwnerId!, _leaseTtl);
            ReturnCommittedClaim();
        }

        internal void ReturnCommittedClaim() => ClaimResponse.TrySetResult(_committedClaim!);

        internal void CompleteOutstandingCalls()
        {
            ClaimResponse.TrySetResult(
                _committedClaim ?? new ZLinkOwnerLeaseClaimResult.Conflict()
            );
            ReleaseAllowed.TrySetResult();
        }

        public override async ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
            string ownerId,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        )
        {
            OwnerId = ownerId;
            ClaimToken = cancellationToken;
            _leaseTtl = leaseTtl;
            if (commitBeforeResponse)
                _committedClaim = await Inner.ClaimOwnerLeaseAsync(ownerId, leaseTtl);
            OnClaimStarted?.Invoke();
            ClaimStarted.TrySetResult();
            return await ClaimResponse.Task;
        }

        public override async ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
            string ownerId,
            CancellationToken cancellationToken = default
        )
        {
            ReadCalls++;
            ReadBeforeClaimResponse |= !ClaimResponse.Task.IsCompleted;
            var result = await Inner.ReadOwnerLeaseAsync(ownerId, cancellationToken);
            OnReadCompleted?.Invoke();
            return result;
        }

        public override ValueTask<ZLinkOwnerLeaseReleaseResult> ReleaseOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            CancellationToken cancellationToken = default
        )
        {
            ReleaseCalls++;
            ReleaseToken = cancellationToken;
            ReleaseStarted.TrySetResult();
            var release = CompleteReleaseAsync(token);
            if (OnReleaseCompleted is { } completed)
                _ = release.ContinueWith(
                    _ => completed(),
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default
                );
            return new ValueTask<ZLinkOwnerLeaseReleaseResult>(release);
        }

        private async Task<ZLinkOwnerLeaseReleaseResult> CompleteReleaseAsync(
            ZLinkLocationOwnerToken token
        )
        {
            await ReleaseAllowed.Task;
            if (ReleaseFailure is not null)
                throw ReleaseFailure;
            return await Inner.ReleaseOwnerLeaseAsync(token);
        }

        public override ValueTask<long> RemoveAllByOwnerAsync(
            ZLinkLocationOwnerToken owner,
            CancellationToken cancellationToken = default
        )
        {
            OwnerSweepCalls++;
            return Inner.RemoveAllByOwnerAsync(owner, cancellationToken);
        }

        public override ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
            ZLinkLocationOwnerToken token,
            TimeSpan leaseTtl,
            CancellationToken cancellationToken = default
        )
        {
            RenewCalls++;
            return Inner.RenewOwnerLeaseAsync(token, leaseTtl, cancellationToken);
        }
    }

    [Fact]
    public void Shutdown_timer_keeps_the_caller_deadline_when_utc_moves_back()
    {
        var clock = new ControllableTimeProvider();
        var probe = new DrainExecutionProbe();
        var stopSignals = 0;
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            probe.Operations,
            new ZLinkLocationOptions(),
            timeProvider: clock
        );
        using var registration = executor.ShutdownCancellationToken.Register(() => stopSignals++);
        var timeout = TimeSpan.FromSeconds(10);
        var beforeDeadline = TimeSpan.FromSeconds(9);
        var remaining = timeout - beforeDeadline;
        var absoluteDeadline = clock.GetUtcNow() + timeout;
        executor.RequestShutdown(timeout);

        Assert.True(clock.HasTimerDueIn(timeout));
        clock.Advance(beforeDeadline);
        clock.AdjustUtc(-timeout);
        Assert.False(executor.ShutdownCancellationToken.IsCancellationRequested);

        clock.Advance(remaining);

        Assert.Equal(absoluteDeadline, executor.ShutdownDeadline);
        Assert.True(clock.GetUtcNow() < absoluteDeadline);
        Assert.True(executor.ShutdownCancellationToken.IsCancellationRequested);
        Assert.Equal(1, stopSignals);
    }

    [Fact]
    public void Request_shutdown_after_dispose_still_seals_application_admissions()
    {
        var probe = new DrainExecutionProbe();
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            probe.Operations,
            new ZLinkLocationOptions()
        );
        executor.Dispose();

        var deadline = TimeSpan.FromMinutes(1);
        executor.RequestShutdown(deadline);

        Assert.Contains("seal-admission", probe.Events);
        Assert.Equal(executor.ShutdownCancellationToken, probe.LastSealCancellationToken);
        Assert.NotNull(executor.ShutdownDeadline);
        Assert.NotNull(probe.LastReplyDeadline);
    }

    [Fact]
    public async Task Host_Shutdown_Releases_Deadline_Timer_And_Callback_After_Normal_Termination()
    {
        var clock = new ControllableTimeProvider();
        var deadlineCallbacks = 0;
        await using var host = await SpotCloseHost.StartAsync(timeProvider: clock);
        var shutdownToken = host.Runtime.Registration.Locations.ShutdownDeadline.Token;
        using var registration = shutdownToken.Register(() =>
            Interlocked.Increment(ref deadlineCallbacks)
        );

        var result = await host
            .Runtime.Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .ShutdownAsync();

        Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, result.Outcome);
        Assert.Equal(ZLinkFrameworkTerminationReason.None, result.Reason);
        Assert.Equal(0, clock.ActiveTimerCount);

        clock.AdvanceMonotonic(ZLinkDrainCoordinator.DefaultDeadline);

        Assert.False(shutdownToken.IsCancellationRequested);
        Assert.Equal(0, Volatile.Read(ref deadlineCallbacks));
        Assert.Equal(0, clock.ActiveTimerCount);
    }

    [Fact]
    public async Task Host_Shutdown_Releases_Deadline_Timer_After_Forced_Termination()
    {
        var clock = new ControllableTimeProvider();
        var probe = new DrainExecutionProbe();
        var operations = probe.Operations with { MarkDraining = _ => ValueTask.FromResult(false) };
        var executor = new ZLinkFrameworkDrainExecutor(
            new AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions(),
            timeProvider: clock
        );
        using var coordinator = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        var timeout = TimeSpan.FromSeconds(30);

        var result = await coordinator
            .DrainAsync(timeout)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));

        var forced = Assert.IsType<ForceStopped>(result);
        Assert.Equal(ZLinkDrainForceReason.DrainingStatePublishFailed, forced.Reason);
        Assert.Equal(0, clock.ActiveTimerCount);

        clock.AdvanceMonotonic(timeout);

        Assert.False(executor.ShutdownCancellationToken.IsCancellationRequested);
        Assert.Equal(0, clock.ActiveTimerCount);
    }

    [Fact]
    public async Task Host_Shutdown_Expiration_Cancels_InFlight_Work_And_Leaves_No_Active_Timers()
    {
        var clock = new ControllableTimeProvider();
        var waitEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var probe = new DrainExecutionProbe();
        var operations = probe.Operations with
        {
            WaitForAcceptedOperations = () =>
            {
                waitEntered.TrySetResult();
                return new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                ).Task;
            },
        };
        var executor = new ZLinkFrameworkDrainExecutor(
            new AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions(),
            timeProvider: clock
        );
        using var coordinator = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        var timeout = TimeSpan.FromSeconds(10);

        var drainTask = coordinator.DrainAsync(timeout).AsTask();
        await waitEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(clock.HasTimerDueIn(timeout));

        clock.AdvanceMonotonic(timeout);

        var result = await drainTask.WaitAsync(TimeSpan.FromSeconds(5));
        var forced = Assert.IsType<ForceStopped>(result);
        Assert.Equal(ZLinkDrainForceReason.DeadlineExceeded, forced.Reason);
        Assert.True(executor.ShutdownCancellationToken.IsCancellationRequested);
        Assert.Equal(0, clock.ActiveTimerCount);
    }

    [Fact]
    public async Task Host_Shutdown_Completion_Waits_For_InFlight_Deadline_Callback_Before_Terminal()
    {
        var clock = new ControllableTimeProvider();
        var stopLocationEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var allowStopLocation = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var callbackEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var allowCallbackExit = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var callbackCompleted = 0;
        var probe = new DrainExecutionProbe();
        var operations = probe.Operations with
        {
            StopLocation = async _ =>
            {
                stopLocationEntered.TrySetResult();
                await allowStopLocation.Task.ConfigureAwait(false);
            },
        };
        var executor = new ZLinkFrameworkDrainExecutor(
            new AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions(),
            timeProvider: clock
        );
        using var coordinator = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        using var registration = executor.ShutdownCancellationToken.Register(() =>
        {
            callbackEntered.TrySetResult();
            allowCallbackExit.Task.GetAwaiter().GetResult();
            Volatile.Write(ref callbackCompleted, 1);
        });
        var timeout = TimeSpan.FromSeconds(10);
        var drainTask = coordinator.DrainAsync(timeout).AsTask();
        var callbackCompletedAtTerminal = -1;
        var observeTerminal = drainTask.ContinueWith(
            _ =>
                Volatile.Write(
                    ref callbackCompletedAtTerminal,
                    Volatile.Read(ref callbackCompleted)
                ),
            TaskContinuationOptions.ExecuteSynchronously
        );

        try
        {
            await stopLocationEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var expiryTask = Task.Run(() => clock.AdvanceMonotonic(timeout));
            await callbackEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            allowStopLocation.TrySetResult();

            var raced = await Task.WhenAny(drainTask, Task.Delay(TimeSpan.FromMilliseconds(50)));
            Assert.NotSame(drainTask, raced);

            allowCallbackExit.TrySetResult();
            var result = await drainTask.WaitAsync(TimeSpan.FromSeconds(5));
            await expiryTask.WaitAsync(TimeSpan.FromSeconds(5));
            await observeTerminal.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.IsType<Drained>(result);
            Assert.Equal(1, Volatile.Read(ref callbackCompletedAtTerminal));
            Assert.Equal(0, clock.ActiveTimerCount);
        }
        finally
        {
            allowStopLocation.TrySetResult();
            allowCallbackExit.TrySetResult();
        }
    }

    [Fact]
    public async Task Host_Startup_Cancellation_Releases_Deadline_Timer_After_Failure_Terminal()
    {
        var clock = new ControllableTimeProvider();
        var store = new StartupPendingReleaseStore(commitBeforeResponse: false);
        var options = new ZLinkLocationOptions { OwnerLeaseRenewTimeout = StartupRenewTimeout };
        var location = new ZLinkLocationRuntime(options, store, clock);
        await using var locationDispose = clock.DisposeWithRealTimeAdvance(location);
        using var host = CreateStartupClaimHost(location, clock);
        using var cancellation = new CancellationTokenSource();
        store.OnClaimStarted = cancellation.Cancel;

        var start = host.StartAsync(cancellation.Token);
        await store.ClaimStarted.Task.WaitAsync(StartupTestTimeout);
        Assert.True(clock.HasTimerDueIn(ZLinkDrainCoordinator.DefaultDeadline));

        store.CompleteOutstandingCalls();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            start.WaitAsync(StartupTestTimeout)
        );

        Assert.Equal(0, clock.ActiveTimerCount);
    }

    [Fact]
    public async Task Shutdown_Seals_And_Waits_Accepted_Work_Then_Closes_Spots_Without_Relocating_Actors()
    {
        var probe = new DrainExecutionProbe();
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            probe.Operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromMilliseconds(1) }
        );

        var reason = await executor.ExecuteAsync(TimeSpan.FromSeconds(1), CancellationToken.None);

        Assert.Null(reason);
        Assert.Equal(
            new[]
            {
                "seal-admission",
                "marker",
                "quiesce-serving-channels",
                "wait-accepted",
                "wait-accepted-handoffs",
                "drain-sessions",
                "drain-spots",
                "freeze-owner-writes",
                "stop-auto-connect",
                "cleanup-owner",
                "stop-runtime",
                "stop-location",
            },
            probe.Events
        );
    }

    [Fact]
    public async Task Retire_Uses_Spot_Relocation_Instead_Of_Explicit_Close()
    {
        var probe = new DrainExecutionProbe();
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            probe.Operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromMilliseconds(1) }
        );

        var reason = await executor.ExecuteAsync(
            ZLinkFrameworkLifecycleIntent.Relocate,
            TimeSpan.FromSeconds(1),
            CancellationToken.None
        );

        Assert.Null(reason);
        Assert.True(probe.LastSpotDrainWasRelocation);
        // The relocation deadline does not end the replies of the requests already accepted.
        Assert.Contains("seal-admission", probe.Events);
        Assert.Null(probe.LastReplyDeadline);
    }

    [Fact]
    public async Task Relocation_workload_coordinator_moves_shells_then_actors_then_aggregates()
    {
        var events = new List<string>();
        var coordinator = new ZLinkRelocationWorkloadCoordinator(
            (phase, _) =>
            {
                events.Add(
                    phase == ZLinkSpotRelocationPhase.PerActorShells ? "shells" : "aggregates"
                );
                return ValueTask.FromResult(
                    new ZLinkSpotDrainResult(
                        true,
                        phase == ZLinkSpotRelocationPhase.PerActorShells ? 1UL : 3UL,
                        null,
                        ZLinkRelocationCommitKnowledge.Committed,
                        true
                    )
                );
            },
            (_, _) =>
            {
                events.Add("actors");
                return ValueTask.FromResult(
                    new ZLinkActorDrainResult(
                        true,
                        null,
                        2,
                        ZLinkRelocationCommitKnowledge.Committed,
                        true
                    )
                );
            }
        );

        var result = await coordinator.DrainAsync(
            new ZLinkRelocationWorkloadDrainControl(static () => false, CancellationToken.None)
        );

        Assert.True(result.Completed);
        Assert.Null(result.TerminalReason);
        Assert.Equal<ulong>(6, result.CommittedUnitCount);
        Assert.Equal(ZLinkRelocationCommitKnowledge.Committed, result.CommitKnowledge);
        Assert.True(result.SourceTerminalized);
        Assert.Equal(new[] { "shells", "actors", "aggregates" }, events);
    }

    [Fact]
    public async Task Relocation_workload_coordinator_preserves_aggregate_terminal_reason()
    {
        var coordinator = new ZLinkRelocationWorkloadCoordinator(
            (phase, _) =>
                ValueTask.FromResult(
                    phase == ZLinkSpotRelocationPhase.PerActorShells
                        ? new ZLinkSpotDrainResult(
                            true,
                            1,
                            null,
                            ZLinkRelocationCommitKnowledge.Committed,
                            true
                        )
                        : new ZLinkSpotDrainResult(
                            false,
                            0,
                            ZLinkFrameworkRelocationReason.RelocationFailed,
                            ZLinkRelocationCommitKnowledge.NotCommitted,
                            true
                        )
                ),
            (_, _) =>
                ValueTask.FromResult(
                    new ZLinkActorDrainResult(
                        true,
                        null,
                        1,
                        ZLinkRelocationCommitKnowledge.Committed,
                        true
                    )
                )
        );

        var result = await coordinator.DrainAsync(
            new ZLinkRelocationWorkloadDrainControl(static () => false, CancellationToken.None)
        );

        Assert.False(result.Completed);
        Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, result.TerminalReason);
        Assert.Equal<ulong>(2, result.CommittedUnitCount);
        Assert.Equal(ZLinkRelocationCommitKnowledge.Committed, result.CommitKnowledge);
        Assert.True(result.SourceTerminalized);
    }

    [Fact]
    public async Task Shutdown_signal_between_phases_starts_no_new_relocation_unit()
    {
        var events = new List<string>();
        var stopRequested = false;
        var coordinator = new ZLinkRelocationWorkloadCoordinator(
            (phase, _) =>
            {
                events.Add(
                    phase == ZLinkSpotRelocationPhase.PerActorShells ? "shells" : "aggregates"
                );
                stopRequested = true;
                return ValueTask.FromResult(new ZLinkSpotDrainResult(true, 1));
            },
            (_, _) =>
            {
                events.Add("actors");
                return ValueTask.FromResult(new ZLinkActorDrainResult(true, null, 1));
            }
        );

        var result = await coordinator.DrainAsync(
            new ZLinkRelocationWorkloadDrainControl(() => stopRequested, CancellationToken.None)
        );

        Assert.False(result.Completed);
        Assert.Equal<ulong>(1, result.CommittedUnitCount);
        Assert.Equal(new[] { "shells" }, events);
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(false, false)]
    public async Task Phase_boundary_non_cancel_unknown_commit_and_cancellation_follow_single_rule(
        bool unknownInShells,
        bool isNonCancelUnknown
    )
    {
        using var cancellation = new CancellationTokenSource();
        var priorCommit = isNonCancelUnknown
            ? ZLinkRelocationCommitKnowledge.Unknown
            : ZLinkRelocationCommitKnowledge.NotCommitted;
        var hasNonCancelUnknownCommit = ZLinkRelocationDrainAggregation.IsNonCancelUnknownCommit(
            priorCommit
        );
        var coordinator = new ZLinkRelocationWorkloadCoordinator(
            (phase, ct) =>
            {
                if (phase == ZLinkSpotRelocationPhase.PerActorShells)
                    return ValueTask.FromResult(
                        unknownInShells
                            ? new ZLinkSpotDrainResult(
                                true,
                                0,
                                null,
                                priorCommit,
                                SourceTerminalized: !isNonCancelUnknown,
                                AuthorityError: false,
                                HasNonCancelUnknownCommit: hasNonCancelUnknownCommit
                            )
                            : new ZLinkSpotDrainResult(
                                true,
                                0,
                                null,
                                ZLinkRelocationCommitKnowledge.NotCommitted,
                                SourceTerminalized: true
                            )
                    );
                cancellation.Cancel();
                ct.ThrowIfCancellationRequested();
                throw new InvalidOperationException("Unreachable.");
            },
            (_, ct) =>
            {
                if (unknownInShells)
                {
                    cancellation.Cancel();
                    ct.ThrowIfCancellationRequested();
                }
                return ValueTask.FromResult(
                    new ZLinkActorDrainResult(
                        true,
                        null,
                        0,
                        priorCommit,
                        SourceTerminalized: !isNonCancelUnknown,
                        AuthorityError: false,
                        HasNonCancelUnknownCommit: hasNonCancelUnknownCommit
                    )
                );
            }
        );

        var control = new ZLinkRelocationWorkloadDrainControl(
            static () => false,
            cancellation.Token
        );
        if (!isNonCancelUnknown)
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                coordinator.DrainAsync(control).AsTask()
            );
            return;
        }

        var result = await coordinator.DrainAsync(control);
        Assert.False(result.Completed);
        Assert.Equal<ulong>(0, result.CommittedUnitCount);
        Assert.Equal(ZLinkRelocationCommitKnowledge.Unknown, result.CommitKnowledge);
        Assert.False(result.SourceTerminalized);
        Assert.False(result.AuthorityError);
        Assert.True(result.HasNonCancelUnknownCommit);
        Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, result.TerminalReason);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Operation_in_progress_not_committed_recovers_serving_and_follows_single_rule(
        bool withSiblingCancellation
    )
    {
        Assert.False(
            ZLinkRelocationDrainAggregation.IsNonCancelUnknownCommit(
                ZLinkRelocationCommitKnowledge.NotCommitted
            )
        );
        Assert.True(
            ZLinkRelocationDrainAggregation.IsNonCancelUnknownCommit(
                ZLinkRelocationCommitKnowledge.Unknown
            )
        );

        using var cancellation = new CancellationTokenSource();
        var coordinator = new ZLinkRelocationWorkloadCoordinator(
            static (phase, _) =>
                ValueTask.FromResult(
                    new ZLinkSpotDrainResult(
                        true,
                        0,
                        null,
                        ZLinkRelocationCommitKnowledge.NotCommitted,
                        SourceTerminalized: true
                    )
                ),
            (_, _) =>
            {
                var nonCancel = ZLinkRelocationDrainAggregation.IsNonCancelUnknownCommit(
                    ZLinkRelocationCommitKnowledge.NotCommitted
                );
                if (!withSiblingCancellation)
                    return ValueTask.FromResult(
                        new ZLinkActorDrainResult(
                            false,
                            ZLinkFrameworkRelocationReason.OperationInProgress,
                            0,
                            ZLinkRelocationCommitKnowledge.NotCommitted,
                            SourceTerminalized: false,
                            AuthorityError: false,
                            HasNonCancelUnknownCommit: nonCancel
                        )
                    );

                cancellation.Cancel();
                ZLinkRelocationDrainAggregation.ThrowIfCancellationOnly(
                    new OperationCanceledException(cancellation.Token),
                    authorityError: false,
                    committedUnitCount: 0,
                    hasNonCancelUnknownCommit: nonCancel
                );
                throw new InvalidOperationException("Unreachable.");
            }
        );

        var control = new ZLinkRelocationWorkloadDrainControl(
            static () => false,
            cancellation.Token
        );
        if (withSiblingCancellation)
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                coordinator.DrainAsync(control).AsTask()
            );
            return;
        }

        var workloads = await coordinator.DrainAsync(control);
        Assert.False(workloads.Completed);
        Assert.Equal<ulong>(0, workloads.CommittedUnitCount);
        Assert.Equal(ZLinkRelocationCommitKnowledge.NotCommitted, workloads.CommitKnowledge);
        Assert.False(workloads.SourceTerminalized);
        Assert.False(workloads.AuthorityError);
        Assert.False(workloads.HasNonCancelUnknownCommit);
        Assert.Equal(ZLinkFrameworkRelocationReason.OperationInProgress, workloads.TerminalReason);

        var probe = new DrainExecutionProbe();
        var admission = new ZLinkDrainAdmissionGate();
        admission.BeginDrain();
        var operations = probe.Operations with
        {
            CaptureRelocationFence = () => new ZLinkRelocationAdmissionFence(1),
            RestoreServing = _ =>
            {
                probe.Events.Add("restore-serving");
                return ValueTask.FromResult(true);
            },
            ReopenRelocationAdmissions = (_, _) =>
            {
                probe.Events.Add("reopen-admission");
                admission.Reset();
                return true;
            },
            DrainRelocationWorkloads = _ => ValueTask.FromResult(workloads),
        };
        using var drainCoordinator = new ZLinkDrainCoordinator(
            admission,
            new ZLinkFrameworkDrainExecutor(
                new AuditRuntimeFailureReporter(),
                operations,
                new ZLinkLocationOptions { PollingInterval = TimeSpan.FromMilliseconds(1) }
            )
        );

        var result = await drainCoordinator.DrainAsync(
            ZLinkFrameworkLifecycleIntent.Relocate,
            TimeSpan.FromSeconds(1),
            cancellationToken: CancellationToken.None
        );

        var blocked = Assert.IsType<DrainBlocked>(result);
        Assert.Equal(ZLinkFrameworkRelocationReason.OperationInProgress, blocked.Reason);
        Assert.Equal(
            new[] { "publish-draining", "restore-serving", "reopen-admission" },
            probe.Events
        );
    }

    [Fact]
    public async Task GenerationExhaustionStopsSpotDrainWithoutPollingRetry()
    {
        var probe = new DrainExecutionProbe();
        var attempts = 0;
        var operations = probe.Operations with
        {
            RestoreServing = _ =>
            {
                probe.Events.Add("restore-serving");
                return ValueTask.FromResult(true);
            },
            ReopenRelocationAdmissions = (_, _) =>
            {
                probe.Events.Add("reopen-admission");
                return true;
            },
            DrainRelocationWorkloads = _ =>
            {
                Interlocked.Increment(ref attempts);
                return ValueTask.FromException<ZLinkRelocationWorkloadDrainResult>(
                    new ZLinkAuthorityGenerationExhaustedException("testing drain classification")
                );
            },
        };
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromMilliseconds(1) }
        );

        var forceReason = await executor.ExecuteAsync(
            ZLinkFrameworkLifecycleIntent.Relocate,
            TimeSpan.FromSeconds(1),
            CancellationToken.None
        );

        Assert.Equal(ZLinkDrainForceReason.RelocationFailed, forceReason);
        Assert.Equal(1, attempts);
        Assert.DoesNotContain("restore-serving", probe.Events);
        Assert.DoesNotContain("reopen-admission", probe.Events);
    }

    [Fact]
    public async Task RetireFailureBeforeFirstCommitRestoresServingAndReturnsBlocked()
    {
        var probe = new DrainExecutionProbe();
        var admission = new ZLinkDrainAdmissionGate();
        admission.BeginDrain();
        var operations = probe.Operations with
        {
            CaptureRelocationFence = () => new ZLinkRelocationAdmissionFence(1),
            ReopenRelocationAdmissions = (_, _) =>
            {
                probe.Events.Add("reopen-admission");
                admission.Reset();
                return true;
            },
            DrainRelocationWorkloads = _ =>
                ValueTask.FromResult(
                    new ZLinkRelocationWorkloadDrainResult(
                        false,
                        ZLinkFrameworkRelocationReason.RelocationFailed,
                        0
                    )
                ),
        };
        using var coordinator = new ZLinkDrainCoordinator(
            admission,
            new ZLinkFrameworkDrainExecutor(
                new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
                operations,
                new ZLinkLocationOptions()
            )
        );

        var result = await coordinator.DrainAsync(
            ZLinkFrameworkLifecycleIntent.Relocate,
            TimeSpan.FromSeconds(1)
        );

        var blocked = Assert.IsType<DrainBlocked>(result);
        Assert.Equal(ZLinkFrameworkRelocationReason.RelocationFailed, blocked.Reason);
        Assert.False(admission.IsDraining);
        Assert.Contains("reopen-admission", probe.Events);
    }

    [Fact]
    public async Task Executor_does_not_restore_serving_for_a_stale_relocation_fence()
    {
        var probe = new DrainExecutionProbe();
        var operations = probe.Operations with
        {
            RestoreServing = _ =>
            {
                probe.Events.Add("restore-serving");
                return ValueTask.FromResult(true);
            },
            CaptureRelocationFence = static () => new ZLinkRelocationAdmissionFence(2),
            AcquireRelocationRollback = static _ => null,
            DrainRelocationWorkloads = _ =>
                ValueTask.FromResult(
                    new ZLinkRelocationWorkloadDrainResult(
                        false,
                        ZLinkFrameworkRelocationReason.RelocationFailed,
                        0
                    )
                ),
        };
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions()
        );

        var forceReason = await executor.ExecuteAsync(
            ZLinkFrameworkLifecycleIntent.Relocate,
            TimeSpan.FromSeconds(1),
            CancellationToken.None
        );

        Assert.Equal(ZLinkDrainForceReason.TeardownFailed, forceReason);
        Assert.DoesNotContain("restore-serving", probe.Events);
    }

    [Fact]
    public async Task ServingRollbackFailureReportsCauseWithoutLogger()
    {
        var failures = new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter();
        var expected = new IOException("serving rollback failed");
        var probe = new DrainExecutionProbe();
        var operations = probe.Operations with
        {
            RestoreServing = _ => ValueTask.FromException<bool>(expected),
            DrainRelocationWorkloads = _ =>
                ValueTask.FromResult(
                    new ZLinkRelocationWorkloadDrainResult(
                        false,
                        ZLinkFrameworkRelocationReason.RelocationFailed,
                        0
                    )
                ),
        };
        var executor = new ZLinkFrameworkDrainExecutor(
            failures,
            operations,
            new ZLinkLocationOptions()
        );

        var forceReason = await executor.ExecuteAsync(
            ZLinkFrameworkLifecycleIntent.Relocate,
            TimeSpan.FromSeconds(1),
            CancellationToken.None
        );

        Assert.Equal(ZLinkDrainForceReason.TeardownFailed, forceReason);
        Assert.Same(expected, Assert.Single(failures.Failures));
    }

    [Fact]
    public async Task Executor_does_not_restore_serving_after_rollback_lease_is_invalidated()
    {
        var probe = new DrainExecutionProbe();
        var operations = probe.Operations with
        {
            RestoreServing = _ =>
            {
                probe.Events.Add("restore-serving");
                return ValueTask.FromResult(true);
            },
            CaptureRelocationFence = static () => new ZLinkRelocationAdmissionFence(3),
            AcquireRelocationRollback = static _ =>
            {
                var lease = new ZLinkRelocationRollbackLease();
                lease.Invalidate();
                return lease;
            },
            DrainRelocationWorkloads = _ =>
                ValueTask.FromResult(
                    new ZLinkRelocationWorkloadDrainResult(
                        false,
                        ZLinkFrameworkRelocationReason.RelocationFailed,
                        0
                    )
                ),
        };
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions()
        );

        var forceReason = await executor.ExecuteAsync(
            ZLinkFrameworkLifecycleIntent.Relocate,
            TimeSpan.FromSeconds(1),
            CancellationToken.None
        );

        Assert.Equal(ZLinkDrainForceReason.TeardownFailed, forceReason);
        Assert.DoesNotContain("restore-serving", probe.Events);
    }

    [Fact]
    public async Task Full_rollback_shutdown_takeover_returns_shutdown_blocked()
    {
        var probe = new DrainExecutionProbe();
        ZLinkFrameworkDrainExecutor? executor = null;
        ZLinkRelocationRollbackLease? lease = null;
        var operations = probe.Operations with
        {
            AcquireRelocationRollback = _ =>
            {
                lease = new ZLinkRelocationRollbackLease();
                return lease;
            },
            RestoreServing = _ =>
            {
                lease!.Invalidate();
                executor!.RequestShutdown(TimeSpan.FromSeconds(1));
                return ValueTask.FromResult(true);
            },
            DrainRelocationWorkloads = _ =>
                ValueTask.FromResult(
                    new ZLinkRelocationWorkloadDrainResult(
                        false,
                        ZLinkFrameworkRelocationReason.RelocationFailed,
                        0
                    )
                ),
        };
        executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions()
        );

        var result = await executor.ExecuteWithProgressAsync(
            ZLinkFrameworkLifecycleIntent.Relocate,
            TimeSpan.FromSeconds(1),
            null,
            CancellationToken.None
        );

        Assert.Equal(ZLinkDrainExecutionDisposition.Blocked, result.Disposition);
        Assert.Equal(ZLinkFrameworkRelocationReason.ShutdownRequested, result.BlockedReason);
    }

    [Fact]
    public async Task Partial_commit_failure_ends_without_restoring_serving()
    {
        var probe = new DrainExecutionProbe();
        var admission = new ZLinkDrainAdmissionGate();
        admission.BeginDrain();
        var operations = probe.Operations with
        {
            RestoreServing = _ =>
            {
                probe.Events.Add("restore-serving");
                return ValueTask.FromResult(true);
            },
            ReopenRelocationAdmissions = (_, _) =>
            {
                probe.Events.Add("reopen-admission");
                admission.Reset();
                return true;
            },
            DrainRelocationWorkloads = _ =>
                ValueTask.FromResult(
                    new ZLinkRelocationWorkloadDrainResult(
                        false,
                        ZLinkFrameworkRelocationReason.RelocationFailed,
                        1,
                        true
                    )
                ),
        };
        using var coordinator = new ZLinkDrainCoordinator(
            admission,
            new ZLinkFrameworkDrainExecutor(
                new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
                operations,
                new ZLinkLocationOptions()
            )
        );

        var result = await coordinator.DrainAsync(
            ZLinkFrameworkLifecycleIntent.Relocate,
            TimeSpan.FromSeconds(1)
        );

        var errored = Assert.IsType<RelocationErrored>(result);
        Assert.Equal(ZLinkDrainForceReason.RelocationFailed, errored.Reason);
        Assert.True(errored.HasCommitted);
        Assert.Equal<ulong>(1, errored.CommittedUnitCount);
        Assert.DoesNotContain("restore-serving", probe.Events);
        Assert.DoesNotContain("reopen-admission", probe.Events);
        Assert.DoesNotContain("stop-runtime", probe.Events);
        Assert.DoesNotContain("stop-auto-connect", probe.Events);
        Assert.DoesNotContain("cleanup-owner", probe.Events);
        Assert.DoesNotContain("stop-location", probe.Events);
        Assert.True(admission.IsDraining);

        var shutdownResult = await coordinator.DrainAsync(
            ZLinkFrameworkLifecycleIntent.Shutdown,
            TimeSpan.FromSeconds(1)
        );
        Assert.IsType<Drained>(shutdownResult);
        Assert.Equal(1, probe.Events.Count(static e => e == "stop-auto-connect"));
        Assert.Equal(1, probe.Events.Count(static e => e == "cleanup-owner"));
        Assert.Equal(1, probe.Events.Count(static e => e == "stop-runtime"));
        Assert.Equal(1, probe.Events.Count(static e => e == "stop-location"));
    }

    [Fact]
    public async Task Partial_commit_without_source_terminalization_fails_closed()
    {
        var probe = new DrainExecutionProbe();
        var operations = probe.Operations with
        {
            RestoreServing = _ =>
            {
                probe.Events.Add("restore-serving");
                return ValueTask.FromResult(true);
            },
            DrainRelocationWorkloads = _ =>
                ValueTask.FromResult(
                    new ZLinkRelocationWorkloadDrainResult(
                        false,
                        ZLinkFrameworkRelocationReason.RelocationFailed,
                        1,
                        false
                    )
                ),
        };
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions()
        );

        var result = await executor.ExecuteWithProgressAsync(
            ZLinkFrameworkLifecycleIntent.Relocate,
            TimeSpan.FromSeconds(1),
            null,
            CancellationToken.None
        );

        Assert.Equal(ZLinkDrainExecutionDisposition.RelocationError, result.Disposition);
        Assert.Equal(ZLinkDrainForceReason.TeardownFailed, result.ForceReason);
        Assert.Equal<ulong>(1, result.CommittedUnitCount);
        Assert.DoesNotContain("restore-serving", probe.Events);
    }

    [Fact]
    public async Task Stream_session_drain_deadline_is_reported_as_deadline_exceeded()
    {
        var probe = new DrainExecutionProbe();
        using var deadline = new CancellationTokenSource();
        var operations = probe.Operations with
        {
            HasAutoConnect = false,
            HasLocationRuntime = false,
            DrainStreamSessions = (_, _) =>
            {
                deadline.Cancel();
                return ValueTask.FromResult(false);
            },
        };
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions()
        );

        var result = await executor.ExecuteWithProgressAsync(
            ZLinkFrameworkLifecycleIntent.Shutdown,
            TimeSpan.FromSeconds(1),
            null,
            deadline.Token
        );

        Assert.Equal(ZLinkDrainExecutionDisposition.ForceStop, result.Disposition);
        Assert.Equal(ZLinkDrainForceReason.DeadlineExceeded, result.ForceReason);
    }

    [Fact]
    public async Task Stream_session_drain_failure_without_deadline_stays_teardown_failed()
    {
        var probe = new DrainExecutionProbe();
        var operations = probe.Operations with
        {
            HasAutoConnect = false,
            HasLocationRuntime = false,
            DrainStreamSessions = (_, _) => ValueTask.FromResult(false),
        };
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions()
        );

        var result = await executor.ExecuteWithProgressAsync(
            ZLinkFrameworkLifecycleIntent.Shutdown,
            TimeSpan.FromSeconds(1),
            null,
            CancellationToken.None
        );

        Assert.Equal(ZLinkDrainExecutionDisposition.ForceStop, result.Disposition);
        Assert.Equal(ZLinkDrainForceReason.TeardownFailed, result.ForceReason);
    }

    [Fact]
    public async Task Partial_commit_shutdown_takeover_returns_shutdown_blocked()
    {
        var probe = new DrainExecutionProbe();
        ZLinkFrameworkDrainExecutor? executor = null;
        var operations = probe.Operations with
        {
            RestoreServing = _ =>
            {
                probe.Events.Add("restore-serving");
                return ValueTask.FromResult(true);
            },
            ReopenRelocationAdmissions = (_, _) =>
            {
                probe.Events.Add("reopen-admission");
                return true;
            },
            DrainRelocationWorkloads = _ =>
            {
                executor!.RequestShutdown(TimeSpan.FromSeconds(1));
                return ValueTask.FromResult(
                    new ZLinkRelocationWorkloadDrainResult(
                        false,
                        ZLinkFrameworkRelocationReason.RelocationFailed,
                        1,
                        true
                    )
                );
            },
        };
        executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions()
        );

        var result = await executor.ExecuteWithProgressAsync(
            ZLinkFrameworkLifecycleIntent.Relocate,
            TimeSpan.FromSeconds(1),
            null,
            CancellationToken.None
        );

        Assert.Equal(ZLinkDrainExecutionDisposition.Blocked, result.Disposition);
        Assert.Equal(ZLinkFrameworkRelocationReason.ShutdownRequested, result.BlockedReason);
        Assert.Equal<ulong>(1, result.CommittedUnitCount);
        Assert.DoesNotContain("restore-serving", probe.Events);
        Assert.DoesNotContain("reopen-admission", probe.Events);
    }

    [Fact]
    public async Task Shutdown_request_seals_and_finishes_only_the_current_relocation_unit()
    {
        var probe = new DrainExecutionProbe();
        var currentUnitEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var releaseCurrentUnit = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var unitCount = 0;
        var operations = probe.Operations with
        {
            DrainRelocationWorkloads = async control =>
            {
                Interlocked.Increment(ref unitCount);
                currentUnitEntered.TrySetResult();
                await releaseCurrentUnit
                    .Task.WaitAsync(control.CancellationToken)
                    .ConfigureAwait(false);
                return new ZLinkRelocationWorkloadDrainResult(false, null, 1);
            },
        };
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromMilliseconds(1) }
        );

        var relocation = executor
            .ExecuteAsync(
                ZLinkFrameworkLifecycleIntent.Relocate,
                TimeSpan.FromSeconds(30),
                CancellationToken.None
            )
            .AsTask();
        await currentUnitEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));

        executor.RequestShutdown(TimeSpan.FromSeconds(2));
        Assert.Contains("seal-admission", probe.Events);
        releaseCurrentUnit.TrySetResult();

        var blocked = await Assert.ThrowsAsync<ZLinkDrainBlockedException>(() => relocation);
        Assert.Equal(ZLinkFrameworkRelocationReason.ShutdownRequested, blocked.Reason);
        Assert.Equal(1, unitCount);
    }

    [Fact]
    public async Task Shutdown_deadline_cancels_the_current_relocation_unit()
    {
        var probe = new DrainExecutionProbe();
        var currentUnitEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var operations = probe.Operations with
        {
            DrainRelocationWorkloads = async control =>
            {
                currentUnitEntered.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, control.CancellationToken)
                    .ConfigureAwait(false);
                return new ZLinkRelocationWorkloadDrainResult(false, null, 0);
            },
        };
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions()
        );

        var relocation = executor
            .ExecuteAsync(
                ZLinkFrameworkLifecycleIntent.Relocate,
                TimeSpan.FromSeconds(30),
                CancellationToken.None
            )
            .AsTask();
        await currentUnitEntered.Task.WaitAsync(TimeSpan.FromSeconds(2));

        executor.RequestShutdown(TimeSpan.FromMilliseconds(50));

        var blocked = await Assert.ThrowsAsync<ZLinkDrainBlockedException>(() =>
            relocation.WaitAsync(TimeSpan.FromSeconds(2))
        );
        Assert.Equal(ZLinkFrameworkRelocationReason.ShutdownRequested, blocked.Reason);
    }

    [Fact]
    public async Task Shutdown_Drain_Uses_The_Already_Expired_Host_Deadline()
    {
        var probe = new DrainExecutionProbe();
        var operations = probe.Operations with
        {
            StopRuntime = (_, _, token) =>
            {
                token.ThrowIfCancellationRequested();
                return ValueTask.CompletedTask;
            },
        };
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions()
        );
        using var coordinator = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        coordinator.RequestShutdown(TimeSpan.FromMilliseconds(50));
        var deadlineExpired = Task.Delay(
            Timeout.InfiniteTimeSpan,
            executor.ShutdownCancellationToken
        );
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            deadlineExpired.WaitAsync(TimeSpan.FromSeconds(2))
        );

        var result = await coordinator
            .DrainAsync(TimeSpan.FromSeconds(30))
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(2));

        var forced = Assert.IsType<ForceStopped>(result);
        Assert.Equal(ZLinkDrainForceReason.DeadlineExceeded, forced.Reason);
    }

    [Fact]
    public async Task Host_Force_Stop_Cancels_Work_And_Preserves_Provider_Cleanup_Deadline()
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(static _ => { });
        var workStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var workStopped = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        CancellationToken cleanupToken = default;
        CancellationToken hostDeadlineToken = default;
        var cleanupDeadlineExpiredAtInvocation = false;
        var cleanupCalls = 0;
        builder.Services.AddSingleton<IZLinkDrainExecutor>(services =>
        {
            var runtime = services.GetRequiredService<ZLinkFrameworkRuntime>();
            var runtimeOperations = ZLinkDrainExecutionOperations.Create(runtime, null, null);
            var operations = runtimeOperations with
            {
                HasAutoConnect = true,
                HasLocationRuntime = true,
                MarkDraining = _ =>
                    throw new InvalidOperationException("marker publication failed"),
                SealApplicationAdmissions = (token, replyDeadline) =>
                {
                    hostDeadlineToken = token;
                    runtimeOperations.SealApplicationAdmissions(token, replyDeadline);
                },
                CleanupOwner = token =>
                {
                    cleanupToken = token;
                    cleanupDeadlineExpiredAtInvocation = token.IsCancellationRequested;
                    cleanupCalls++;
                    Assert.True(workStopped.Task.IsCompleted);
                    return ValueTask.CompletedTask;
                },
            };
            return new ZLinkFrameworkDrainExecutor(
                new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
                operations,
                new ZLinkLocationOptions()
            );
        });
        using var host = builder.Build();
        await host.StartAsync();
        var runtime = host.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        var workLifetime = runtime.ShutdownToken;
        var forcedLifetime = runtime.ForceStopToken;
        runtime.RunDetached(
            "force-stop-work",
            async token =>
            {
                workStarted.TrySetResult();
                try
                {
                    await Task.Delay(Timeout.InfiniteTimeSpan, token);
                }
                finally
                {
                    workStopped.TrySetResult();
                }
            }
        );
        await workStarted.Task.WaitAsync(TimeSpan.FromSeconds(2));

        var result = await host
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .ShutdownAsync(TimeSpan.FromSeconds(1));

        Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, result.Outcome);
        Assert.True(workLifetime.IsCancellationRequested);
        Assert.True(forcedLifetime.IsCancellationRequested);
        Assert.True(workStopped.Task.IsCompleted);
        Assert.Equal(1, cleanupCalls);
        Assert.True(cleanupToken.CanBeCanceled);
        Assert.Equal(hostDeadlineToken, cleanupToken);
        Assert.False(cleanupDeadlineExpiredAtInvocation);
    }

    [Fact]
    public async Task Relocate_Detaches_Workload_Without_Shutting_Down_Infrastructure()
    {
        var probe = new DrainExecutionProbe();
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            probe.Operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromMilliseconds(1) }
        );

        var reason = await executor.ExecuteAsync(
            ZLinkFrameworkLifecycleIntent.Relocate,
            TimeSpan.FromSeconds(1),
            () => probe.Events.Add("host-relocated"),
            CancellationToken.None
        );

        Assert.Null(reason);
        Assert.True(
            probe.Events.IndexOf("drain-per-actor-shells") < probe.Events.IndexOf("seal-admission")
        );
        Assert.True(
            probe.Events.IndexOf("seal-admission") < probe.Events.IndexOf("host-relocated")
        );
        Assert.DoesNotContain("marker", probe.Events);
        Assert.DoesNotContain("stop-runtime", probe.Events);
    }

    [Fact]
    public async Task Drain_Executor_Seals_Admission_Before_Weight_Quiescence()
    {
        var probe = new DrainExecutionProbe();
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            probe.Operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromMilliseconds(1) }
        );

        await executor.ExecuteAsync(TimeSpan.FromSeconds(1), CancellationToken.None);
        Assert.True(
            probe.Events.IndexOf("seal-admission")
                < probe.Events.IndexOf("quiesce-serving-channels")
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Drain_Executor_Waits_Only_For_Publication_Terminals(bool holdServingWeight)
    {
        var probe = new DrainExecutionProbe();
        var publication = new TaskCompletionSource<bool>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var operations = probe.Operations;
        operations = holdServingWeight
            ? operations with
            {
                QuiesceServingChannels = _ => new(publication.Task),
            }
            : operations with
            {
                MarkDraining = _ => new(publication.Task),
            };
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromSeconds(2) }
        );

        var drain = executor.ExecuteAsync(TimeSpan.FromSeconds(1), CancellationToken.None).AsTask();

        Assert.Equal("seal-admission", probe.Events[0]);
        Assert.False(drain.IsCompleted);
        Assert.DoesNotContain("wait-accepted", probe.Events);
        Assert.DoesNotContain("drain-spots", probe.Events);
        Assert.DoesNotContain("cleanup-owner", probe.Events);
        publication.SetResult(true);

        Assert.Null(await drain.WaitAsync(TimeSpan.FromSeconds(1)));
        Assert.True(probe.Events.IndexOf("wait-accepted") < probe.Events.IndexOf("drain-spots"));
        Assert.True(probe.Events.IndexOf("drain-spots") < probe.Events.IndexOf("cleanup-owner"));
    }

    [Fact]
    public async Task Drain_Executor_Publishes_Marker_Before_Waiting_For_Accepted_Work()
    {
        var probe = new DrainExecutionProbe { HoldAcceptedOperations = true };
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            probe.Operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromMilliseconds(1) }
        );

        var drain = executor.ExecuteAsync(TimeSpan.FromSeconds(1), CancellationToken.None).AsTask();
        await probe.AcceptedOperationsSealed.Task.WaitAsync(TimeSpan.FromSeconds(1));

        Assert.Contains("marker", probe.Events);
        Assert.Contains("quiesce-serving-channels", probe.Events);
        Assert.Equal("wait-accepted", probe.Events[^1]);
        probe.AcceptedOperationsReleased.TrySetResult();
        Assert.Null(await drain.WaitAsync(TimeSpan.FromSeconds(1)));
        Assert.True(probe.Events.IndexOf("seal-admission") < probe.Events.IndexOf("marker"));
        Assert.True(probe.Events.IndexOf("marker") < probe.Events.IndexOf("wait-accepted"));
    }

    [Fact]
    public async Task Serving_Weight_Store_Failure_Consumes_First_Terminal_After_Admission_Seal()
    {
        var probe = new DrainExecutionProbe { WeightAlwaysFails = true };
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            probe.Operations with
            {
                HasAutoConnect = false,
            },
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromSeconds(2) }
        );
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var started = Stopwatch.GetTimestamp();

        var reason = await executor.ExecuteAsync(TimeSpan.FromSeconds(5), deadline.Token);

        Assert.True(Stopwatch.GetElapsedTime(started) < TimeSpan.FromSeconds(2));
        Assert.Equal(ZLinkDrainForceReason.DrainingStatePublishFailed, reason);
        Assert.Equal(1, probe.WeightAttempts);
        Assert.Equal(new[] { "seal-admission", "quiesce-serving-channels" }, probe.Events);
    }

    [Fact]
    public async Task Marker_Store_Failure_Consumes_First_Terminal_After_Admission_Seal()
    {
        var probe = new DrainExecutionProbe { MarkerAlwaysFails = true };
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            probe.Operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromSeconds(2) }
        );
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var started = Stopwatch.GetTimestamp();

        var reason = await executor.ExecuteAsync(TimeSpan.FromSeconds(5), deadline.Token);

        Assert.True(Stopwatch.GetElapsedTime(started) < TimeSpan.FromSeconds(2));
        Assert.Equal(ZLinkDrainForceReason.DrainingStatePublishFailed, reason);
        Assert.Equal(1, probe.MarkerAttempts);
        Assert.Equal(new[] { "seal-admission", "marker" }, probe.Events);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Shutdown_Publication_Failure_Consumes_First_Terminal(
        bool servingWeight,
        bool throws
    )
    {
        var probe = new DrainExecutionProbe();
        var logger = new DrainFailureLogger();
        var pollingInterval = TimeSpan.FromSeconds(2);
        var storeFailure = new InvalidOperationException("store publication failed once");
        var attempts = 0;
        ValueTask<bool> Publish(CancellationToken _)
        {
            probe.Events.Add(servingWeight ? "quiesce-serving-channels" : "marker");
            if (++attempts > 1)
                return ValueTask.FromResult(true);
            return throws
                ? ValueTask.FromException<bool>(storeFailure)
                : ValueTask.FromResult(false);
        }
        var operations = servingWeight
            ? probe.Operations with
            {
                QuiesceServingChannels = Publish,
            }
            : probe.Operations with
            {
                MarkDraining = Publish,
            };
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions { PollingInterval = pollingInterval },
            logger
        );
        using var coordinator = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        var started = Stopwatch.GetTimestamp();

        var result = await coordinator.DrainAsync(TimeSpan.FromSeconds(5));

        var elapsed = Stopwatch.GetElapsedTime(started);
        Assert.True(
            elapsed < pollingInterval,
            $"Shutdown took {elapsed}; polling interval is {pollingInterval}."
        );
        var forced = Assert.IsType<ForceStopped>(result);
        Assert.Equal(ZLinkDrainForceReason.DrainingStatePublishFailed, forced.Reason);
        Assert.Equal(1, attempts);
        Assert.Equal("seal-admission", probe.Events[0]);
        Assert.DoesNotContain("wait-accepted", probe.Events);
        Assert.DoesNotContain("drain-spots", probe.Events);
        Assert.Equal(1, probe.Events.Count(static item => item == "cleanup-owner"));
        Assert.Equal("stop-location", probe.Events[^1]);
        MessageFlowDeliveryTests.WaitForDelivery();
        var failure = Assert.IsType<ZLinkDrainForceException>(Assert.Single(logger.Failures));
        Assert.Equal(ZLinkDrainForceReason.DrainingStatePublishFailed, failure.Reason);
        if (throws)
            Assert.Same(storeFailure, failure.InnerException);
        else
            Assert.IsType<InvalidOperationException>(failure.InnerException);
    }

    [Fact]
    public async Task Shutdown_Success_Consumes_First_Terminals_Without_Polling()
    {
        var probe = new DrainExecutionProbe();
        var pollingInterval = TimeSpan.FromSeconds(2);
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            probe.Operations,
            new ZLinkLocationOptions { PollingInterval = pollingInterval }
        );
        using var coordinator = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        using var runtime = new ZLinkFrameworkMaintenanceRuntime(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            coordinator,
            new ZLinkFrameworkHostLifecycleState(),
            static (_, _, _) => ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null),
            static _ => ValueTask.FromResult(true),
            static (_, _) => throw new NotSupportedException()
        );
        var started = Stopwatch.GetTimestamp();

        var result = await runtime.ShutdownAsync(TimeSpan.FromSeconds(5));

        Assert.True(Stopwatch.GetElapsedTime(started) < pollingInterval);
        Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, result.Outcome);
        Assert.Equal(ZLinkFrameworkTerminationReason.None, result.Reason);
        Assert.IsType<Drained>(await coordinator.DrainAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal(1, probe.MarkerAttempts);
        Assert.Equal(1, probe.WeightAttempts);
        Assert.Equal(1, probe.Events.Count(static item => item == "cleanup-owner"));
        Assert.True(
            probe.Events.IndexOf("marker") < probe.Events.IndexOf("quiesce-serving-channels")
        );
        Assert.True(
            probe.Events.IndexOf("quiesce-serving-channels") < probe.Events.IndexOf("wait-accepted")
        );
        Assert.True(probe.Events.IndexOf("wait-accepted") < probe.Events.IndexOf("drain-spots"));
        Assert.True(probe.Events.IndexOf("drain-spots") < probe.Events.IndexOf("cleanup-owner"));
        Assert.True(probe.Events.IndexOf("cleanup-owner") < probe.Events.IndexOf("stop-runtime"));
        Assert.Equal("stop-location", probe.Events[^1]);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Shutdown_Owner_Cleanup_Failure_Consumes_First_Terminal(
        bool throwsSynchronously
    )
    {
        var probe = new DrainExecutionProbe();
        var logger = new DrainFailureLogger();
        var pollingInterval = TimeSpan.FromSeconds(2);
        var storeFailure = new InvalidOperationException("owner cleanup failed once");
        var attempts = 0;
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            probe.Operations with
            {
                CleanupOwner = _ =>
                {
                    probe.Events.Add("cleanup-owner");
                    if (++attempts > 1)
                        return ValueTask.CompletedTask;
                    if (throwsSynchronously)
                        throw storeFailure;
                    return ValueTask.FromException(storeFailure);
                },
            },
            new ZLinkLocationOptions { PollingInterval = pollingInterval },
            logger
        );
        using var coordinator = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        using var runtime = new ZLinkFrameworkMaintenanceRuntime(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            coordinator,
            new ZLinkFrameworkHostLifecycleState(),
            static (_, _, _) => ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null),
            static _ => ValueTask.FromResult(true),
            static (_, _) => throw new NotSupportedException()
        );
        var started = Stopwatch.GetTimestamp();

        var result = await runtime.ShutdownAsync(TimeSpan.FromSeconds(5));

        var elapsed = Stopwatch.GetElapsedTime(started);
        Assert.True(
            elapsed < pollingInterval,
            $"Shutdown took {elapsed}; polling interval is {pollingInterval}."
        );
        Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, result.Outcome);
        Assert.Equal(ZLinkFrameworkTerminationReason.TeardownFailed, result.Reason);
        var forced = Assert.IsType<ForceStopped>(
            await coordinator.DrainAsync(TimeSpan.FromSeconds(5))
        );
        Assert.Equal(ZLinkDrainForceReason.OwnerCleanupFailed, forced.Reason);
        Assert.Equal(1, attempts);
        Assert.True(probe.Events.IndexOf("drain-spots") < probe.Events.IndexOf("cleanup-owner"));
        Assert.Equal(1, probe.Events.Count(static item => item == "stop-runtime"));
        Assert.Equal("stop-location", probe.Events[^1]);
        MessageFlowDeliveryTests.WaitForDelivery();
        var failure = Assert.IsType<ZLinkDrainForceException>(Assert.Single(logger.Failures));
        Assert.Equal(ZLinkDrainForceReason.OwnerCleanupFailed, failure.Reason);
        Assert.Same(storeFailure, failure.InnerException);
    }

    public static TheoryData<string, bool, bool> ShutdownTerminationReasonCases()
    {
        var data = new TheoryData<string, bool, bool>();
        string[] sites =
        [
            "mark_draining_false",
            "mark_draining_invalid_op",
            "mark_draining_canceled",
            "serving_weight_false",
            "serving_weight_invalid_op",
            "serving_weight_canceled",
            "cleanup_owner_invalid_op",
            "cleanup_owner_canceled",
            "drain_stream_sessions_false",
            "drain_spots_terminal_reason",
            "drain_spots_authority_exhausted",
        ];
        foreach (var site in sites)
        foreach (var deadlineExpired in new[] { false, true })
        foreach (var handedOff in new[] { false, true })
            data.Add(site, deadlineExpired, handedOff);
        return data;
    }

    [Theory]
    [MemberData(nameof(ShutdownTerminationReasonCases))]
    public async Task Shutdown_Termination_Reason_Classifies_Deadline_And_Handed_Off_Store_Calls(
        string site,
        bool deadlineExpired,
        bool handedOff
    )
    {
        var clock = new ControllableTimeProvider();
        var probe = new DrainExecutionProbe();
        var timeout = TimeSpan.FromSeconds(10);
        var failOnce = true;

        void ExpireIfNeeded()
        {
            if (deadlineExpired)
                clock.AdvanceMonotonic(timeout);
        }

        ValueTask<bool> FailBool(string currentSite, CancellationToken token)
        {
            if (currentSite != site || !failOnce)
                return ValueTask.FromResult(true);
            failOnce = false;
            ExpireIfNeeded();
            if (site.EndsWith("_false", StringComparison.Ordinal))
                return ValueTask.FromResult(false);
            if (site.EndsWith("_canceled", StringComparison.Ordinal))
                return ValueTask.FromException<bool>(new OperationCanceledException(token));
            return ValueTask.FromException<bool>(new InvalidOperationException($"{site} failed"));
        }

        var operations = probe.Operations with
        {
            MarkDraining = token =>
                site.StartsWith("mark_draining_", StringComparison.Ordinal)
                    ? FailBool(site, token)
                    : probe.Operations.MarkDraining(token),
            QuiesceServingChannels = token =>
                site.StartsWith("serving_weight_", StringComparison.Ordinal)
                    ? FailBool(site, token)
                    : probe.Operations.QuiesceServingChannels(token),
            CleanupOwner = token =>
            {
                if (!site.StartsWith("cleanup_owner_", StringComparison.Ordinal) || !failOnce)
                    return probe.Operations.CleanupOwner(token);
                failOnce = false;
                ExpireIfNeeded();
                return site.EndsWith("_canceled", StringComparison.Ordinal)
                    ? ValueTask.FromException(new OperationCanceledException(token))
                    : ValueTask.FromException(new InvalidOperationException($"{site} failed"));
            },
            DrainStreamSessions = (token, deadline) =>
            {
                if (site != "drain_stream_sessions_false" || !failOnce)
                    return probe.Operations.DrainStreamSessions(token, deadline);
                failOnce = false;
                ExpireIfNeeded();
                return ValueTask.FromResult(false);
            },
            DrainSpots = (relocate, hostShutdown, deadline, token) =>
            {
                if (!site.StartsWith("drain_spots_", StringComparison.Ordinal) || !failOnce)
                    return probe.Operations.DrainSpots(relocate, hostShutdown, deadline, token);
                failOnce = false;
                ExpireIfNeeded();
                if (site == "drain_spots_authority_exhausted")
                    throw new ZLinkAuthorityGenerationExhaustedException("exhausted");
                return ValueTask.FromResult(
                    new ZLinkSpotDrainResult(
                        false,
                        0,
                        ZLinkFrameworkRelocationReason.RelocationFailed,
                        ZLinkRelocationCommitKnowledge.NotCommitted,
                        true
                    )
                );
            },
        };

        var executor = new ZLinkFrameworkDrainExecutor(
            new AuditRuntimeFailureReporter(),
            operations,
            new ZLinkLocationOptions { PollingInterval = TimeSpan.FromSeconds(5) },
            timeProvider: clock,
            hasHandedOffStoreCalls: () => handedOff
        );
        using var coordinator = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        using var runtime = new ZLinkFrameworkMaintenanceRuntime(
            new AuditRuntimeFailureReporter(),
            coordinator,
            new ZLinkFrameworkHostLifecycleState(),
            static (_, _, _) => ValueTask.FromResult<ZLinkFrameworkRelocationReason?>(null),
            static _ => ValueTask.FromResult(true),
            static (_, _) => throw new NotSupportedException()
        );

        var result = await runtime
            .ShutdownAsync(timeout)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));

        var expectedReason =
            handedOff || !deadlineExpired
                ? ZLinkFrameworkTerminationReason.TeardownFailed
                : ZLinkFrameworkTerminationReason.DeadlineExceeded;
        Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, result.Outcome);
        Assert.Equal(expectedReason, result.Reason);
    }

    [Theory]
    [InlineData(false, false, nameof(ZLinkDrainForceReason.OwnerCleanupFailed))]
    [InlineData(true, false, nameof(ZLinkDrainForceReason.DeadlineExceeded))]
    [InlineData(false, true, nameof(ZLinkDrainForceReason.TeardownFailed))]
    [InlineData(true, true, nameof(ZLinkDrainForceReason.TeardownFailed))]
    public async Task Force_Stop_Cleanup_Owner_Failure_Classifies_Deadline_And_Handed_Off_Store_Calls(
        bool deadlineExpired,
        bool handedOff,
        string expectedReasonName
    )
    {
        var expectedReason = Enum.Parse<ZLinkDrainForceReason>(expectedReasonName);
        var clock = new ControllableTimeProvider();
        var probe = new DrainExecutionProbe();
        var timeout = TimeSpan.FromSeconds(10);
        var executor = new ZLinkFrameworkDrainExecutor(
            new AuditRuntimeFailureReporter(),
            probe.Operations with
            {
                CleanupOwner = _ =>
                    ValueTask.FromException(new InvalidOperationException("cleanup failed")),
            },
            new ZLinkLocationOptions(),
            timeProvider: clock,
            hasHandedOffStoreCalls: () => handedOff
        );
        using var coordinator = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        coordinator.RequestShutdown(timeout);
        if (deadlineExpired)
            clock.AdvanceMonotonic(timeout);

        var result = await coordinator
            .ForceStopAsync(ZLinkDrainForceReason.DeadlineExceeded, timeout)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));

        var forced = Assert.IsType<ForceStopped>(result);
        Assert.Equal(expectedReason, forced.Reason);
    }

    [Fact]
    public async Task Shutdown_Failure_After_Monotonic_Deadline_Before_Timer_Fires_Reports_DeadlineExceeded()
    {
        var clock = new ControllableTimeProvider();
        var probe = new DrainExecutionProbe();
        var timeout = TimeSpan.FromSeconds(10);
        var executor = new ZLinkFrameworkDrainExecutor(
            new AuditRuntimeFailureReporter(),
            probe.Operations with
            {
                MarkDraining = _ =>
                {
                    clock.AdvanceMonotonicWithoutTimers(timeout);
                    return ValueTask.FromResult(false);
                },
            },
            new ZLinkLocationOptions(),
            timeProvider: clock
        );
        using var coordinator = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);

        var result = await coordinator
            .DrainAsync(timeout)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));

        var forced = Assert.IsType<ForceStopped>(result);
        Assert.Equal(ZLinkDrainForceReason.DeadlineExceeded, forced.Reason);
    }

    [Fact]
    public async Task Shutdown_Unexpected_Cancellation_Before_Deadline_Reports_TeardownFailed()
    {
        var clock = new ControllableTimeProvider();
        var probe = new DrainExecutionProbe();
        var timeout = TimeSpan.FromSeconds(10);
        var executor = new ZLinkFrameworkDrainExecutor(
            new AuditRuntimeFailureReporter(),
            probe.Operations with
            {
                WaitForAcceptedOperations = () =>
                    Task.FromException(new OperationCanceledException("unexpected cancel")),
            },
            new ZLinkLocationOptions(),
            timeProvider: clock
        );
        using var coordinator = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);

        var result = await coordinator
            .DrainAsync(timeout)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(5));

        var forced = Assert.IsType<ForceStopped>(result);
        Assert.Equal(ZLinkDrainForceReason.TeardownFailed, forced.Reason);
    }

    [Fact]
    public async Task Concurrent_Location_Resolution_Publishes_One_Repository()
    {
        using var barrier = new Barrier(2);
        var registrations = Enumerable
            .Range(0, 500)
            .Select(_ => new ZLinkLocationRegistration
            {
                StoreInstance = new UnresponsiveCleanupProvider(),
            })
            .ToArray();
        IZLinkLocationRepository?[] Resolve()
        {
            return registrations
                .Select(registration =>
                {
                    Assert.True(barrier.SignalAndWait(TimeSpan.FromSeconds(5)));
                    return registration.ResolveStore();
                })
                .ToArray();
        }

        var first = Task.Factory.StartNew(Resolve, TaskCreationOptions.LongRunning);
        var second = Task.Factory.StartNew(Resolve, TaskCreationOptions.LongRunning);
        var firstRepositories = await first.WaitAsync(TimeSpan.FromSeconds(5));
        var secondRepositories = await second.WaitAsync(TimeSpan.FromSeconds(5));
        for (var index = 0; index < registrations.Length; index++)
        {
            Assert.NotNull(firstRepositories[index]);
            Assert.Same(firstRepositories[index], secondRepositories[index]);
            await registrations[index].CloseStoresAsync();
        }
    }

    [Fact]
    public async Task Closing_Stores_Waits_For_Concurrent_Repository_Creation()
    {
        var budget = TimeSpan.FromSeconds(5);
        var creating = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var closing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var allowCreation = new ManualResetEventSlim();
        var store = new UnresponsiveCleanupProvider();
        var registration = new ZLinkLocationRegistration(() =>
        {
            creating.SetResult();
            Assert.True(allowCreation.Wait(budget));
            return TimeProvider.System;
        })
        {
            StoreInstance = store,
        };

        var resolve = Task.Factory.StartNew(
            registration.ResolveStore,
            TaskCreationOptions.LongRunning
        );
        Task close;
        Task completedWhileCreating;
        try
        {
            await creating.Task.WaitAsync(budget);
            close = Task
                .Factory.StartNew(
                    () =>
                    {
                        closing.SetResult();
                        return registration.CloseStoresAsync().AsTask();
                    },
                    TaskCreationOptions.LongRunning
                )
                .Unwrap();
            await closing.Task.WaitAsync(budget);
            completedWhileCreating = await Task.WhenAny(
                store.Disposed.Task,
                Task.Delay(TimeSpan.FromMilliseconds(250))
            );
        }
        finally
        {
            allowCreation.Set();
        }

        Assert.NotNull(await resolve.WaitAsync(budget));
        await close.WaitAsync(budget);
        Assert.NotSame(store.Disposed.Task, completedWhileCreating);
        Assert.Equal(1, store.Disposals);
    }

    [Fact]
    public async Task Independent_Service_Providers_Have_Independent_Shutdown_Deadlines()
    {
        var services = new ServiceCollection();
        services.AddZLinkFramework(_ => { });
        await using var first = services.BuildServiceProvider();
        await using var second = services.BuildServiceProvider();

        var firstDeadline = first
            .GetRequiredService<ZLinkFrameworkRegistration>()
            .Locations.ShutdownDeadline;
        var secondDeadline = second
            .GetRequiredService<ZLinkFrameworkRegistration>()
            .Locations.ShutdownDeadline;
        firstDeadline.Cancel();
        Assert.False(secondDeadline.IsCancellationRequested);
    }

    [Fact]
    public async Task Explicit_Store_Registration_Cannot_Transfer_Ownership_To_Two_Hosts()
    {
        var services = new ServiceCollection();
        var store = new UnresponsiveCleanupProvider();
        services.AddZLinkFramework(options => options.AddLocationStore(store));
        await using var first = services.BuildServiceProvider();
        await using var second = services.BuildServiceProvider();
        var registration = first.GetRequiredService<ZLinkFrameworkRegistration>();
        try
        {
            Assert.Throws<ZLinkConfigurationException>(() =>
                second.GetRequiredService<ZLinkFrameworkRegistration>()
            );
        }
        finally
        {
            await registration.Locations.CloseStoresAsync();
        }
        Assert.Equal(1, store.Disposals);
    }

    [Fact]
    public async Task Host_Disposal_Closes_Registered_Provider_Once()
    {
        var provider = new UnresponsiveCleanupProvider();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(options => options.AddLocationStore(provider));
        using (var host = builder.Build())
        {
            await host.StartAsync();
            var runtime = host.Services.GetRequiredService<IZLinkFrameworkRuntime>();
            var result = await runtime.ShutdownAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, result.Outcome);
            Assert.Equal(1, provider.Disposals);
        }
        Assert.Equal(1, provider.Disposals);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Shutdown_Hands_Off_Unresponsive_Provider_And_Disposes_After_Late_Terminal(
        bool disposeHostBeforeProviderCompletes
    )
    {
        var provider = new UnresponsiveCleanupProvider();
        var builder = Host.CreateApplicationBuilder();
        var clock = new ControllableTimeProvider();
        builder.Services.AddZLinkFramework(options =>
        {
            options.UseTestTimeProvider(clock);
            options.AddLocationStore(provider);
        });
        using var host = builder.Build();
        await host.StartAsync();
        var runtime = host.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        provider.HoldCleanup = true;
        var deadline = TimeSpan.FromMilliseconds(500);
        var shutdown = runtime.ShutdownAsync(deadline).AsTask();
        try
        {
            await provider.Entered.Task.WaitAsync(TimeSpan.FromSeconds(2));
            clock.AdvanceMonotonic(deadline);
            var result = await shutdown.WaitAsync(TimeSpan.FromSeconds(3));
            Assert.Equal(ZLinkFrameworkTerminationOutcome.ForceStopped, result.Outcome);
            Assert.Equal(ZLinkFrameworkTerminationReason.TeardownFailed, result.Reason);
            Assert.Equal(result, await runtime.ShutdownAsync(deadline));
            if (disposeHostBeforeProviderCompletes)
                host.Dispose();
            Assert.Equal(0, provider.Disposals);
            var calls = provider.Calls;
            provider.Release.TrySetResult(
                new ZLinkStoreScanResult.Page(new([], new("late"), DateTimeOffset.UtcNow))
            );
            await provider.Disposed.Task.WaitAsync(TimeSpan.FromSeconds(2));
            if (!disposeHostBeforeProviderCompletes)
                Assert.Equal(result, runtime.Status.TerminationResult);
            Assert.Equal(calls, provider.Calls);
            Assert.Equal(1, provider.Disposals);
        }
        finally
        {
            provider.Release.TrySetResult(
                new ZLinkStoreScanResult.Page(new([], null, DateTimeOffset.UtcNow))
            );
            await shutdown.WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    private sealed class UnresponsiveCleanupProvider : IZLinkLocationStore, IDisposable
    {
        private readonly ZLinkInMemoryLocationStore _inner = new();
        internal bool HoldCleanup;
        internal int Calls;
        internal int Disposals;
        internal TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Disposed { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource<ZLinkStoreScanResult> Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken
        )
        {
            Interlocked.Increment(ref Calls);
            return _inner.ReadAsync(key, cancellationToken);
        }

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken
        )
        {
            Interlocked.Increment(ref Calls);
            return _inner.WriteAsync(request, cancellationToken);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken
        )
        {
            Interlocked.Increment(ref Calls);
            if (HoldCleanup && request.Prefix.StartsWith("authority", StringComparison.Ordinal))
            {
                Entered.TrySetResult();
                return new(Release.Task);
            }
            return _inner.ScanAsync(request, cancellationToken);
        }

        public void Dispose()
        {
            Interlocked.Increment(ref Disposals);
            Disposed.TrySetResult();
        }
    }

    [Fact]
    public async Task Forced_Drain_Cleans_Owner_Before_Stopping_The_Location_Runtime()
    {
        var probe = new DrainExecutionProbe();
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            probe.Operations,
            new ZLinkLocationOptions(),
            stopMeshMonitoring: () =>
            {
                probe.Events.Add("stop-mesh-monitoring");
                return Task.CompletedTask;
            }
        );

        await executor.ForceStopAsync(
            ZLinkDrainForceReason.DeadlineExceeded,
            CancellationToken.None
        );

        Assert.Equal(
            new[]
            {
                "stop-mesh-monitoring",
                "stop-auto-connect",
                "stop-runtime",
                "cleanup-owner",
                "stop-location",
            },
            probe.Events
        );
    }

    [Fact]
    public async Task Forced_Drain_Awaits_Mesh_Monitoring_Without_Blocking_The_Caller()
    {
        var probe = new DrainExecutionProbe();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var executor = new ZLinkFrameworkDrainExecutor(
            new Zlink.Framework.UnitTests.Runtime.AuditRuntimeFailureReporter(),
            probe.Operations,
            new ZLinkLocationOptions(),
            stopMeshMonitoring: async () =>
            {
                entered.TrySetResult();
                await release.Task;
            }
        );

        var stopping = executor.ForceStopAsync(
            ZLinkDrainForceReason.DeadlineExceeded,
            CancellationToken.None
        );
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.False(stopping.IsCompleted);
        Assert.DoesNotContain("stop-runtime", probe.Events);

        release.TrySetResult();
        await stopping.AsTask().WaitAsync(TimeSpan.FromSeconds(1));
        Assert.Contains("stop-runtime", probe.Events);
    }

    [Fact]
    public async Task Fixed_Drain_Waits_For_Spot_Queue_Close_Before_Row_Release()
    {
        var closeStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var allowClose = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var events = new List<string>();

        var operation = ZLinkSpotNodeCatalog
            .CloseBeforeReleaseAsync(
                async () =>
                {
                    events.Add("close-started");
                    closeStarted.TrySetResult();
                    await allowClose.Task;
                    events.Add("queue-drained-and-closed");
                },
                () =>
                {
                    events.Add("row-released");
                    return ValueTask.CompletedTask;
                }
            )
            .AsTask();

        await closeStarted.Task.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.Equal(new[] { "close-started" }, events);
        Assert.False(operation.IsCompleted);
        allowClose.TrySetResult();
        await operation.WaitAsync(TimeSpan.FromSeconds(1));

        Assert.Equal(new[] { "close-started", "queue-drained-and-closed", "row-released" }, events);
    }

    [Fact]
    public void Draining_Gate_Rejects_Each_New_Public_Admission_With_The_Frozen_Error()
    {
        var gate = new ZLinkDrainAdmissionGate();
        Assert.True(gate.BeginDrain());

        var relocatingSpot = Assert.Throws<ZLinkFrameworkException>(gate.RequireSpotAdmission);
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, relocatingSpot.Kind);

        var relocatingActor = Assert.Throws<ZLinkFrameworkException>(gate.RequireActorAdmission);
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, relocatingActor.Kind);

        Assert.False(gate.TryEnterActorAdmission(out var rejectedJoin));
        rejectedJoin.Dispose();

        Assert.True(gate.BeginDrain(ZLinkDrainOwner.Shutdown));

        var spot = Assert.Throws<ZLinkFrameworkException>(gate.RequireSpotAdmission);
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, spot.Kind);

        var actor = Assert.Throws<ZLinkFrameworkException>(gate.RequireActorAdmission);
        Assert.Equal(ZLinkFrameworkErrorKind.ShuttingDown, actor.Kind);
    }

    [Fact]
    public void Shutdown_owner_prevents_a_relocation_fence_from_reopening_admission()
    {
        var gate = new ZLinkDrainAdmissionGate();
        Assert.True(gate.TryBeginRelocationAdmission(out _));
        Assert.True(
            gate.TryCommitRelocationAdmission(static snapshot => snapshot.ActiveCount == 0)
        );
        gate.Seal();
        Assert.True(gate.BeginDrain(ZLinkDrainOwner.Shutdown));

        Assert.False(gate.TryReopenRelocationFence(static () => true));
        Assert.True(gate.IsDraining);
        Assert.True(gate.IsSealed);
    }

    [Fact]
    public async Task Drain_Waits_For_Actor_Admission_Accepted_Before_The_Transition()
    {
        var gate = new ZLinkDrainAdmissionGate();
        Assert.True(gate.TryEnterActorAdmission(out var accepted));
        Assert.True(gate.BeginDrain());
        Assert.False(gate.TryEnterActorAdmission(out var rejected));
        rejected.Dispose();

        var wait = gate.WaitForAcceptedActorAdmissionsAsync(CancellationToken.None);
        Assert.False(wait.IsCompleted);

        accepted.Dispose();
        await wait.WaitAsync(TimeSpan.FromSeconds(1));
    }

    [Fact]
    public async Task Drain_Does_Not_Complete_Until_The_InFlight_Executor_Completes()
    {
        var executor = new FakeDrainExecutor();
        using var coordinator = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);

        var drain = coordinator.DrainAsync(TimeSpan.FromSeconds(3)).AsTask();
        await executor.Started.Task.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.False(drain.IsCompleted);

        executor.Complete.TrySetResult(null);

        Assert.IsType<Drained>(await drain.WaitAsync(TimeSpan.FromSeconds(1)));
    }

    [Fact]
    public async Task Executor_Reported_Marker_Publish_Failure_Is_The_Exact_ForceStopped_Reason()
    {
        var executor = new FakeDrainExecutor();
        using var coordinator = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);

        var drain = coordinator.DrainAsync(TimeSpan.FromSeconds(3)).AsTask();
        await executor.Started.Task.WaitAsync(TimeSpan.FromSeconds(1));
        executor.Complete.TrySetResult(ZLinkDrainForceReason.DrainingStatePublishFailed);

        var forced = Assert.IsType<ForceStopped>(await drain.WaitAsync(TimeSpan.FromSeconds(1)));
        Assert.Equal(ZLinkDrainForceReason.DrainingStatePublishFailed, forced.Reason);
        Assert.Equal(ZLinkDrainForceReason.DrainingStatePublishFailed, executor.ForceReason);
    }

    [Fact]
    public async Task Default_Drain_Uses_Thirty_Seconds_Without_Event_Registration()
    {
        var executor = new FakeDrainExecutor();
        using var coordinator = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);

        var drain = coordinator.DrainAsync().AsTask();
        Assert.Equal(
            TimeSpan.FromSeconds(30),
            await executor.Started.Task.WaitAsync(TimeSpan.FromSeconds(1))
        );
        executor.Complete.TrySetResult(null);

        Assert.IsType<Drained>(await drain.WaitAsync(TimeSpan.FromSeconds(1)));
    }

    [Fact]
    public async Task Host_Stop_Uses_The_Same_Thirty_Second_Default_Deadline()
    {
        var executor = new FakeDrainExecutor();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(_ => { });
        builder.Services.AddSingleton<IZLinkDrainExecutor>(executor);
        using var host = builder.Build();
        await host.StartAsync();

        var stop = host.StopAsync();
        var executorDeadline = await executor.Started.Task.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.InRange(executorDeadline, TimeSpan.FromSeconds(29), TimeSpan.FromSeconds(30));
        Assert.False(stop.IsCompleted);
        executor.Complete.TrySetResult(null);

        await stop.WaitAsync(TimeSpan.FromSeconds(1));
    }

    [Fact]
    public async Task Waiter_Cancellation_Does_Not_Cancel_Shared_Drain()
    {
        var executor = new FakeDrainExecutor();
        using var coordinator = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);
        using var waiterCancellation = new CancellationTokenSource();
        var canceledWaiter = coordinator.AwaitDrainedAsync(waiterCancellation.Token).AsTask();

        var drain = coordinator.DrainAsync(TimeSpan.FromSeconds(3)).AsTask();
        waiterCancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => canceledWaiter);

        executor.Complete.TrySetResult(null);
        var result = await drain;
        Assert.Same(result, await coordinator.AwaitDrainedAsync());
        Assert.IsType<Drained>(result);
    }

    [Fact]
    public async Task Deadline_Validation_Happens_Before_Drain_Starts()
    {
        var executor = new FakeDrainExecutor();
        var admission = new ZLinkDrainAdmissionGate();
        using var coordinator = new ZLinkDrainCoordinator(admission, executor);

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
            await coordinator.DrainAsync(TimeSpan.Zero)
        );

        Assert.False(admission.IsDraining);
        Assert.Equal(0, executor.ExecuteCount);
    }

    [Fact]
    public async Task Deadline_Expiry_Force_Stops_With_The_Frozen_Reason()
    {
        var executor = new FakeDrainExecutor { WaitForDeadline = true };
        using var coordinator = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);

        var result = await coordinator.DrainAsync(TimeSpan.FromMilliseconds(20));

        var forced = Assert.IsType<ForceStopped>(result);
        Assert.Equal(ZLinkDrainForceReason.DeadlineExceeded, forced.Reason);
        Assert.Equal(ZLinkDrainForceReason.DeadlineExceeded, executor.ForceReason);
    }

    [Fact]
    public async Task Deadline_Force_Stop_Records_Unfinished_Owners_Before_Teardown()
    {
        var executor = new FakeDrainExecutor();
        var unfinished = new[]
        {
            new ZLinkUnfinishedOperation("actor-lifecycle-barrier count=1", "actor:sample"),
            new ZLinkUnfinishedOperation("close-transaction:spot-a", "spot-node-catalog"),
        };
        var records = new List<string>();
        var snapshotCount = 0;
        using var coordinator = new ZLinkDrainCoordinator(
            new ZLinkDrainAdmissionGate(),
            executor,
            flowCaptureEnabled: static () => true,
            snapshotUnfinished: () =>
            {
                snapshotCount++;
                return ValueTask.FromResult<IReadOnlyList<ZLinkUnfinishedOperation>>(unfinished);
            },
            traceUnfinished: message =>
            {
                Assert.Equal(0, executor.ForceCount);
                records.Add(message);
            }
        );

        var result = await coordinator.ForceStopAsync(
            ZLinkDrainForceReason.DeadlineExceeded,
            TimeSpan.FromSeconds(1)
        );

        Assert.IsType<ForceStopped>(result);
        Assert.Equal(1, snapshotCount);
        var recorded = Assert.Single(records);
        Assert.Contains("actor-lifecycle-barrier count=1 owner=actor:sample", recorded);
        Assert.Contains("close-transaction:spot-a owner=spot-node-catalog", recorded);
        Assert.Equal(ZLinkDrainForceReason.DeadlineExceeded, executor.ForceReason);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Deadline_Force_Stop_Continues_When_Runtime_State_Is_Busy(bool pendingRequest)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(_ => { });
        using var host = builder.Build();
        await host.StartAsync();
        var runtime = host.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        var state = await runtime.GetStartedStateForRoutingAsync(CancellationToken.None);
        try
        {
            using var request = (
                await runtime.AdmitOperationAsync(countAsRequest: pendingRequest)
            ).Enter();
            var entered = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var release = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            // Keep the blocked owner off the pool that runs the deadline continuation.
            var owner = Task
                .Factory.StartNew(
                    () =>
                        state
                            .RunStateAsync(() =>
                            {
                                entered.TrySetResult();
                                release.Task.GetAwaiter().GetResult();
                            })
                            .AsTask(),
                    CancellationToken.None,
                    TaskCreationOptions.LongRunning,
                    TaskScheduler.Default
                )
                .Unwrap();
            try
            {
                await entered.Task.WaitAsync(TimeSpan.FromSeconds(1));

                var executor = new FakeDrainExecutor();
                var records = new List<string>();
                using var coordinator = new ZLinkDrainCoordinator(
                    new ZLinkDrainAdmissionGate(),
                    executor,
                    flowCaptureEnabled: static () => true,
                    snapshotUnfinished: runtime.SnapshotUnfinishedOperationsAsync,
                    traceUnfinished: records.Add
                );
                var result = await coordinator
                    .ForceStopAsync(ZLinkDrainForceReason.DeadlineExceeded, TimeSpan.FromSeconds(1))
                    .AsTask()
                    .WaitAsync(TimeSpan.FromSeconds(1));

                Assert.IsType<ForceStopped>(result);
                Assert.Equal(1, executor.ForceCount);
                var record = Assert.Single(records);
                Assert.Contains("owner snapshot pending owner=runtime-state-lane", record);
                if (pendingRequest)
                    Assert.Contains("pending-request count=1 owner=framework-runtime", record);
                else
                    Assert.DoesNotContain("pending-request", record);
            }
            finally
            {
                release.TrySetResult();
                await owner.WaitAsync(TimeSpan.FromSeconds(1));
            }
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Force_Stop_Reports_Owner_Cleanup_Failure_As_The_Terminal_Reason()
    {
        var executor = new FakeDrainExecutor
        {
            ForceFailureReason = ZLinkDrainForceReason.OwnerCleanupFailed,
        };
        using var coordinator = new ZLinkDrainCoordinator(new ZLinkDrainAdmissionGate(), executor);

        var drain = coordinator.DrainAsync(TimeSpan.FromSeconds(1)).AsTask();
        await executor.Started.Task;
        executor.Complete.TrySetResult(ZLinkDrainForceReason.DeadlineExceeded);

        var forced = Assert.IsType<ForceStopped>(await drain);
        Assert.Equal(ZLinkDrainForceReason.OwnerCleanupFailed, forced.Reason);
    }

    [Fact]
    public void Actor_Drain_Uses_Only_The_Mesh_That_Owns_The_Actor_Factory()
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.SpotNodes.Add(
            "rooms",
            new ZLinkSpotNodeRegistration
            {
                SpotNodeName = "rooms",
                SpotMeshChannelName = "room-mesh",
            }
        );
        var actors = new ZLinkSpotNodeRegistration
        {
            SpotNodeName = "actors",
            SpotMeshChannelName = "actor-mesh",
        };
        actors.ActorFactories.Add(
            "player",
            new ZLinkActorFactoryRegistration(
                typeof(object),
                new ZLinkObjectRelocationRegistration(
                    typeof(object),
                    new ZLinkObjectPlacementOptions(),
                    ZLinkObjectRelocationRegistration.DisabledPolicy,
                    null,
                    null
                )
            )
        );
        registration.SpotNodes.Add("actors", actors);

        Assert.Equal(
            "actor-mesh",
            ZLinkFrameworkRuntime.ResolveActorDrainMeshName(registration, "player")
        );
        Assert.Null(ZLinkFrameworkRuntime.ResolveActorDrainMeshName(registration, "unknown"));
    }

    [Fact]
    public void Actor_Drain_Retries_Only_Target_Local_Failures()
    {
        Assert.True(
            ZLinkActorDrainCoordinator.IsTargetLocalRetriable(
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    "target left",
                    ZLinkRetryAdvice.RetryAfterBackoff
                )
            )
        );
        Assert.False(
            ZLinkActorDrainCoordinator.IsTargetLocalRetriable(
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DataLost,
                    "durable state is invalid",
                    ZLinkRetryAdvice.DoNotRetry
                )
            )
        );
        Assert.False(
            ZLinkActorDrainCoordinator.IsTargetLocalRetriable(
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InternalFailure,
                    "authority terminal",
                    ZLinkRetryAdvice.RetryAfterBackoff
                )
            )
        );
    }

    [Fact]
    public void Spot_relocation_failure_mapping_preserves_precommit_reason_and_commit_boundary()
    {
        var cases = new (Exception Error, ZLinkFrameworkRelocationReason Expected)[]
        {
            (new OperationCanceledException(), ZLinkFrameworkRelocationReason.DeadlineExceeded),
            (
                new ZLinkRelocationDataLostException("invalid relocation payload"),
                ZLinkFrameworkRelocationReason.StateIncompatible
            ),
            (
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DeadlineExceeded,
                    "deadline expired"
                ),
                ZLinkFrameworkRelocationReason.DeadlineExceeded
            ),
            (
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DataLost,
                    "durable state is unavailable"
                ),
                ZLinkFrameworkRelocationReason.StateIncompatible
            ),
            (
                new InvalidOperationException("callback failed"),
                ZLinkFrameworkRelocationReason.RelocationFailed
            ),
        };

        foreach (var (error, expected) in cases)
        {
            Assert.Equal(
                expected,
                ZLinkSpotRetireScheduler.MapFailureReason(error, committed: false)
            );
            Assert.Equal(
                ZLinkFrameworkRelocationReason.RelocationFailed,
                ZLinkSpotRetireScheduler.MapFailureReason(error, committed: true)
            );
        }
    }

    [Fact]
    public async Task Drain_Health_Check_Projects_Readiness_Without_Starting_Drain()
    {
        var runtime = new MutableFrameworkRuntime();
        var registrations = new ServiceCollection()
            .AddLogging()
            .AddSingleton<IZLinkFrameworkRuntime>(runtime);
        await using var services = registrations
            .AddHealthChecks()
            .AddZLinkDrainHealthCheck()
            .Services.BuildServiceProvider();
        var health = services.GetRequiredService<HealthCheckService>();

        var serving = await health.CheckHealthAsync();
        Assert.Equal(HealthStatus.Healthy, serving.Status);
        Assert.Equal(HealthStatus.Healthy, serving.Entries["zlink-drain"].Status);

        runtime.IsReady = false;
        var draining = await health.CheckHealthAsync();
        Assert.Equal(HealthStatus.Unhealthy, draining.Status);
        Assert.Equal(HealthStatus.Unhealthy, draining.Entries["zlink-drain"].Status);
    }

    [Fact]
    public async Task Framework_Registration_Resolves_Host_Termination_Without_Locations()
    {
        var registrations = new ServiceCollection();
        registrations.AddZLinkFramework(_ => { });
        await using var services = registrations.BuildServiceProvider();

        var runtime = services.GetRequiredService<IZLinkFrameworkRuntime>();
        var result = await runtime.ShutdownAsync(TimeSpan.FromSeconds(1));

        Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, result.Outcome);
        Assert.False(runtime.Status.IsReady);
    }

    [Fact]
    public async Task Host_Stop_With_All_Channel_Kinds_And_An_Actor_Without_Relocation_Target_Is_Stopped()
    {
        var sessionProbe = new DrainSessionProbe();
        var trace = new RelocationBehaviorTrace();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(sessionProbe);
        builder.Services.AddSingleton(trace);
        builder.Services.AddSingleton(new BehaviorNode("source"));
        builder.Services.AddZLinkFramework(options =>
        {
            options.AddLocationStore(new ZLinkInMemoryLocationStore());
            var mesh = options.AddRouteMesh("shutdown-mesh").Listen("tcp://127.0.0.1:0");
            mesh.Channel("mesh-work")
                .Server()
                .AddRequestHandler<
                    TestChannelRequestHandler,
                    TestChannelRequest,
                    TestChannelReply
                >();
            mesh.Objects()
                .Server()
                .AddEntrySpot<BehaviorEntrySpot>()
                .AddActorFactory<BehaviorActor, BehaviorActorFactory>(
                    "shutdown-actor",
                    factory => factory.DisableRelocation()
                );
            options.AddClientServerChannel("client-server-work").Client();
            options
                .AddClientServerChannel("client-server-work")
                .Server()
                .Listen(0)
                .AddRequestHandler<
                    TestChannelRequestHandler,
                    TestChannelRequest,
                    TestChannelReply
                >();
            options
                .AddFanoutChannel("events")
                .EnablePublisher()
                .EnableSubscriber()
                .AddHandler<TestPublishHandler, TestPublishedEvent>();
            options
                .AddStreamNode("shutdown-stream")
                .Bind("tcp://127.0.0.1:0")
                .AddSession<DrainSession>();
        });
        using var host = builder.Build();
        await host.StartAsync();
        var streamEndpoint = Assert.IsType<string>(
            (
                await host
                    .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                    .GetStartedStateForRoutingAsync(CancellationToken.None)
            )
                .StreamNodes.Values.Single(node => node.NodeName == "shutdown-stream")
                .BoundEndpoint
        );
        var routes = host.Services.GetRequiredService<IZLinkRouteClient>();
        var reply = await routes
            .RequestToChannel("client-server-work", new TestChannelRequest("active"))
            .Timeout(TimeSpan.FromSeconds(5))
            .Async<TestChannelReply>();
        Assert.Equal("active", reply.Value);
        await host
            .Services.GetRequiredService<IZLinkFanoutClient>()
            .Publish("events", new TestPublishedEvent("active"))
            .Async();
        var frameworkRuntime = host.Services.GetRequiredService<ZLinkFrameworkRuntime>();
        var actor = await frameworkRuntime.PrepareReservedActorAsync(
            "shutdown-actor-1",
            "shutdown-actor",
            ZLinkMessage.From(new BehaviorCreate(7)),
            objectGeneration: 1,
            authorityOwnerGeneration: 1,
            CancellationToken.None
        );
        Assert.True(actor.Created);
        frameworkRuntime.PublishReservedActor("shutdown-actor-1");
        await using var connector = ZlinkStreamConnectorFactory.Create(
            new ZlinkStreamConnectorOptions
            {
                Endpoint = new Uri(streamEndpoint),
                DispatchMode = ZlinkStreamDispatchMode.Immediate,
                Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
                Heartbeat = new ZlinkStreamHeartbeatOptions { Enabled = false },
            }
        );
        await connector.Connect.Async();
        await connector.Send(new DrainProbeMessage("active")).Async();
        await sessionProbe.Connected.Task.WaitAsync(TimeSpan.FromSeconds(5));

        await host.StopAsync();

        var runtime = host.Services.GetRequiredService<IZLinkFrameworkRuntime>();
        Assert.Equal(
            new ZLinkFrameworkTerminationResult(
                ZLinkFrameworkTerminationOutcome.Stopped,
                ZLinkFrameworkTerminationReason.None
            ),
            runtime.Status.TerminationResult
        );
        Assert.DoesNotContain("sourceStateCaptured", trace.Events);
    }

    [Fact]
    public async Task Framework_Registration_Projects_And_Resets_Host_Capacity()
    {
        const ulong budgetBytes = 4 * 1024 * 1024;
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(options =>
        {
            options.ConfigureInboundDispatch().CoreHwmBudgetBytes = budgetBytes;
        });
        using var host = builder.Build();
        await host.StartAsync();
        var runtime = host.Services.GetRequiredService<IZLinkFrameworkRuntime>();

        var before = runtime.Status.Capacity;
        Assert.Equal(budgetBytes, before.CoreHwm.ConfiguredBudgetBytes);

        runtime.ResetCapacityMetrics();
        var after = runtime.Status.Capacity;

        Assert.True(after.MeasurementEpoch > before.MeasurementEpoch);
        Assert.Equal(before.CoreHwm.EffectiveBudgetBytes, after.CoreHwm.EffectiveBudgetBytes);

        await host.StopAsync();
        Assert.Equal(default, runtime.Status.Capacity);
        Assert.Throws<InvalidOperationException>(runtime.ResetCapacityMetrics);
    }

    [Fact]
    public void Legacy_Drain_Contracts_Are_Not_Public()
    {
        var contracts = typeof(IZLinkFrameworkRuntime).Assembly;
        Assert.Null(
            contracts.GetType("Zlink.Framework.Contracts.Configuration.IZLinkDrainControl")
        );
        Assert.Null(contracts.GetType("Zlink.Framework.Contracts.Configuration.ZLinkDrainResult"));
    }

    [Fact]
    public async Task Framework_Drain_Sends_ServerDrain_Before_Orderly_Stream_Close()
    {
        var sessionProbe = new DrainSessionProbe();
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(sessionProbe);
        builder.Services.AddZLinkFramework(options =>
        {
            options
                .AddStreamNode("drain-stream")
                .Bind("tcp://127.0.0.1:0")
                .AddSession<DrainSession>();
        });
        using var host = builder.Build();
        await host.StartAsync();
        var endpoint = Assert.IsType<string>(
            (
                await host
                    .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                    .GetStartedStateForRoutingAsync(CancellationToken.None)
            )
                .StreamNodes.Values.Single()
                .BoundEndpoint
        );

        var disconnected = new TaskCompletionSource<ZlinkStreamCloseReason>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        await using var connector = ZlinkStreamConnectorFactory.Create(
            new ZlinkStreamConnectorOptions
            {
                Endpoint = new Uri(endpoint),
                DispatchMode = ZlinkStreamDispatchMode.Immediate,
                Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
                Heartbeat = new ZlinkStreamHeartbeatOptions { Enabled = false },
            }
        );
        _ = connector.OnDisconnected(
            (closed, _) =>
            {
                disconnected.TrySetResult(closed.CloseReason);
                return ValueTask.CompletedTask;
            }
        );
        await connector.Connect.Async();
        await connector.Send(new DrainProbeMessage("connected")).PacketName("drain.probe").Async();
        await sessionProbe.Connected.Task.WaitAsync(TimeSpan.FromSeconds(30));

        var result = await host
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .ShutdownAsync(TimeSpan.FromSeconds(30));

        Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, result.Outcome);
        Assert.Equal(
            ZlinkStreamCloseReason.ServerDrain,
            await disconnected.Task.WaitAsync(TimeSpan.FromSeconds(30))
        );
        await host.StopAsync();
    }

    [Theory]
    [InlineData(64)]
    [InlineData(256)]
    public async Task Shutdown_seal_rejects_late_stream_sessions_without_serializing_the_shared_lane(
        int sessionCount
    )
    {
        var before = DescribeSocketUsage();
        var probe = new ShutdownSealSessionProbe(sessionCount);
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddSingleton(probe);
        builder.Services.AddZLinkFramework(options =>
        {
            options
                .AddStreamNode("shutdown-seal-stream")
                .Bind("tcp://127.0.0.1:0")
                .AddSession<ShutdownSealSession>();
        });
        using var host = builder.Build();
        await host.StartAsync();
        var endpoint = Assert.IsType<string>(
            (
                await host
                    .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                    .GetStartedStateForRoutingAsync(CancellationToken.None)
            )
                .StreamNodes.Values.Single()
                .BoundEndpoint
        );

        var connectors = Enumerable
            .Range(0, sessionCount)
            .Select(_ => CreateDrainConnector(endpoint))
            .ToArray();
        var lateConnectors = Enumerable
            .Range(0, sessionCount)
            .Select(_ => CreateDrainConnector(endpoint))
            .ToArray();
        var release = false;
        var lateDisposed = false;
        try
        {
            const int connectionBatchSize = 32;
            for (var offset = 0; offset < connectors.Length; offset += connectionBatchSize)
            {
                var batch = connectors
                    .Skip(offset)
                    .Take(Math.Min(connectionBatchSize, connectors.Length - offset));
                await Task.WhenAll(
                    batch.Select(async connector => await connector.Connect.Async())
                );
                for (
                    var index = 0;
                    index < Math.Min(connectionBatchSize, connectors.Length - offset);
                    index++
                )
                    Assert.True(await probe.Connected.WaitAsync(TimeSpan.FromSeconds(10)));
            }

            var orderlyDeadline = TimeSpan.FromSeconds(10);
            var framework = host.Services.GetRequiredService<IZLinkFrameworkRuntime>();
            var shutdown = framework.ShutdownAsync(orderlyDeadline).AsTask();
            Assert.Equal(ZLinkFrameworkRuntimeState.Draining, framework.Status.State);
            Assert.False(framework.Status.AcceptingWork);

            await Task.WhenAll(
                lateConnectors.Select(async connector =>
                {
                    try
                    {
                        await connector.Connect.Async();
                    }
                    catch (ZlinkStreamException error)
                        when (error.InnerException is not SocketException socket
                            || socket.SocketErrorCode is SocketError.ConnectionRefused
                                or SocketError.ConnectionReset
                                or SocketError.ConnectionAborted)
                    { }
                })
            );
            await Task.WhenAll(
                lateConnectors.Select(connector => connector.DisposeAsync().AsTask())
            );
            lateDisposed = true;

            release = true;
            probe.Release.TrySetResult();
            var result = await shutdown.WaitAsync(orderlyDeadline);

            Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, result.Outcome);
            Assert.Equal(ZLinkFrameworkTerminationReason.None, result.Reason);
            Assert.Equal(sessionCount, probe.ConnectedCount);
        }
        catch (ZlinkStreamException error) when (error.InnerException is SocketException socket)
        {
            var atFailure = DescribeSocketUsage();
            var ports = OperatingSystem.IsWindows() ? await DescribeDynamicPortsAsync() : "n/a";
            throw new InvalidOperationException(
                $"Shutdown seal connect failed (sessions={sessionCount}, connected={probe.ConnectedCount}, "
                    + $"socket={socket.SocketErrorCode}, before: {before}, at failure: {atFailure}, "
                    + $"IPv4 dynamic TCP ports={ports}).",
                error
            );
        }
        finally
        {
            if (!release)
                probe.Release.TrySetResult();
            if (!lateDisposed)
                await Task.WhenAll(
                    lateConnectors.Select(connector => connector.DisposeAsync().AsTask())
                );
            await Task.WhenAll(connectors.Select(connector => connector.DisposeAsync().AsTask()));
            await host.StopAsync();
        }
    }

    private static string DescribeSocketUsage()
    {
        var handles = ReadSocketDiagnostic(() =>
        {
            using var process = Process.GetCurrentProcess();
            return process.HandleCount.ToString();
        });
        var states = ReadSocketDiagnostic(() =>
            string.Join(
                ", ",
                IPGlobalProperties.GetIPGlobalProperties()
                    .GetActiveTcpConnections()
                    .GroupBy(connection => connection.State)
                    .OrderBy(group => group.Key)
                    .Select(group => $"{group.Key}={group.Count()}")
            )
        );
        return $"handles={handles}, TCP states=[{states}]";
    }

    private static string ReadSocketDiagnostic(Func<string> read)
    {
        try
        {
            return read();
        }
        catch (Exception error)
        {
            return $"unavailable ({error.Message})";
        }
    }

    private static async Task<string> DescribeDynamicPortsAsync()
    {
        try
        {
            using var netsh = Process.Start(new ProcessStartInfo
            {
                FileName = Path.Combine(Environment.SystemDirectory, "netsh.exe"),
                Arguments = "interface ipv4 show dynamicport tcp",
                UseShellExecute = false,
                CreateNoWindow = true,
                RedirectStandardOutput = true,
            });
            if (netsh is null)
                return "netsh failed to start";
            var output = netsh.StandardOutput.ReadToEndAsync();
            if (!netsh.WaitForExit(5000))
            {
                netsh.Kill();
                return "netsh timed out";
            }
            return (await output).Trim();
        }
        catch (Exception error)
        {
            return $"unavailable ({error.Message})";
        }
    }

    [Fact]
    public async Task New_Stream_Connection_After_Drain_Fails()
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(options =>
        {
            options
                .AddStreamNode("drain-stream")
                .Bind("tcp://127.0.0.1:0")
                .AddSession<DrainSession>();
        });
        using var host = builder.Build();
        await host.StartAsync();
        var endpoint = Assert.IsType<string>(
            (
                await host
                    .Services.GetRequiredService<ZLinkFrameworkRuntime>()
                    .GetStartedStateForRoutingAsync(CancellationToken.None)
            )
                .StreamNodes.Values.Single()
                .BoundEndpoint
        );

        var result = await host
            .Services.GetRequiredService<IZLinkFrameworkRuntime>()
            .ShutdownAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(ZLinkFrameworkTerminationOutcome.Stopped, result.Outcome);

        await using var connector = ZlinkStreamConnectorFactory.Create(
            new ZlinkStreamConnectorOptions
            {
                Endpoint = new Uri(endpoint),
                DispatchMode = ZlinkStreamDispatchMode.Immediate,
                Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
                Heartbeat = new ZlinkStreamHeartbeatOptions { Enabled = false },
            }
        );
        await Assert.ThrowsAsync<ZlinkStreamException>(async () => await connector.Connect.Async());
        await host.StopAsync();
    }

    private sealed class FakeDrainExecutor : IZLinkDrainExecutor
    {
        public TaskCompletionSource<TimeSpan> Started { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource<ZLinkDrainForceReason?> Complete { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int ExecuteCount { get; private set; }

        public ZLinkDrainForceReason? ForceReason { get; private set; }

        public int ForceCount { get; private set; }

        public CancellationToken ShutdownToken { get; init; }
        public CancellationToken ShutdownCancellationToken => ShutdownToken;
        public Task? ForceCompletion { get; init; }
        public TaskCompletionSource<CancellationToken>? ForceEntered { get; init; }

        public bool WaitForDeadline { get; init; }

        public ZLinkDrainForceReason? ForceFailureReason { get; init; }

        public async ValueTask<ZLinkDrainForceReason?> ExecuteAsync(
            TimeSpan deadline,
            CancellationToken deadlineToken
        )
        {
            ExecuteCount++;
            Started.TrySetResult(deadline);
            if (WaitForDeadline)
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, deadlineToken);
                return null;
            }
            return await Complete.Task.WaitAsync(deadlineToken);
        }

        public async ValueTask ForceStopAsync(
            ZLinkDrainForceReason reason,
            CancellationToken cancellationToken
        )
        {
            ForceEntered?.TrySetResult(cancellationToken);
            if (ForceCompletion is not null)
                await ForceCompletion;
            ForceCount++;
            ForceReason = reason;
            cancellationToken.ThrowIfCancellationRequested();
            if (ForceFailureReason is { } failureReason)
                throw new ZLinkDrainForceException(
                    failureReason,
                    [new InvalidOperationException("owner cleanup failed")]
                );
            return;
        }
    }

    private sealed class DrainFailureLogger : ILogger<ZLinkFrameworkDrainExecutor>
    {
        public List<Exception> Failures { get; } = [];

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
            if (exception is not null)
                Failures.Add(exception);
        }
    }

    private sealed class DrainExecutionProbe
    {
        public List<string> Events { get; } = [];

        public bool MarkerAlwaysFails { get; init; }

        public bool WeightAlwaysFails { get; init; }

        public bool HoldAcceptedOperations { get; init; }

        public TaskCompletionSource AcceptedOperationsSealed { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource AcceptedOperationsReleased { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int MarkerAttempts { get; private set; }

        public int WeightAttempts { get; private set; }

        public bool LastSpotDrainWasRelocation { get; private set; }

        public bool LastSpotDrainWasHostShutdown { get; private set; }

        public CancellationToken LastSealCancellationToken { get; private set; }

        public TimeSpan? LastReplyDeadline { get; private set; }

        public ZLinkDrainExecutionOperations Operations =>
            new(
                HasAutoConnect: true,
                HasLocationRuntime: true,
                QuiesceServingChannels: _ =>
                {
                    Events.Add("quiesce-serving-channels");
                    WeightAttempts++;
                    return ValueTask.FromResult(!WeightAlwaysFails);
                },
                MarkDraining: _ =>
                {
                    Events.Add("marker");
                    MarkerAttempts++;
                    return ValueTask.FromResult(!MarkerAlwaysFails);
                },
                RestoreServing: _ => ValueTask.FromResult(true),
                SealApplicationAdmissions: (cancellationToken, replyDeadline) =>
                {
                    LastSealCancellationToken = cancellationToken;
                    LastReplyDeadline = replyDeadline;
                    Events.Add("seal-admission");
                },
                SealRelocatedAdmissions: cancellationToken =>
                {
                    LastSealCancellationToken = cancellationToken;
                    LastReplyDeadline = null;
                    Events.Add("seal-admission");
                },
                PublishDrainingToPeers: () => Events.Add("publish-draining"),
                WaitForAcceptedOperations: () =>
                {
                    Events.Add("wait-accepted");
                    AcceptedOperationsSealed.TrySetResult();
                    return HoldAcceptedOperations
                        ? AcceptedOperationsReleased.Task
                        : Task.CompletedTask;
                },
                WaitForAcceptedActorHandoffs: _ =>
                {
                    Events.Add("wait-accepted-handoffs");
                    return Task.CompletedTask;
                },
                DrainSpots: (relocate, hostShutdown, _, _) =>
                {
                    LastSpotDrainWasRelocation = relocate;
                    LastSpotDrainWasHostShutdown = hostShutdown;
                    Events.Add("drain-spots");
                    return ValueTask.FromResult(new ZLinkSpotDrainResult(true, 0));
                },
                DrainRelocationWorkloads: _ =>
                {
                    LastSpotDrainWasRelocation = true;
                    Events.Add("drain-per-actor-shells");
                    Events.Add("drain-actors");
                    Events.Add("drain-aggregate-spots");
                    return ValueTask.FromResult(
                        new ZLinkRelocationWorkloadDrainResult(true, null, 0)
                    );
                },
                DrainStreamSessions: (_, _) =>
                {
                    Events.Add("drain-sessions");
                    return ValueTask.FromResult(true);
                },
                FreezeOwnerWrites: _ =>
                {
                    Events.Add("freeze-owner-writes");
                    return ValueTask.CompletedTask;
                },
                CleanupOwner: _ =>
                {
                    Events.Add("cleanup-owner");
                    return ValueTask.CompletedTask;
                },
                GetRemainderCounts: static () => new ZLinkDrainRemainderCounts(0, 0, 0, 0),
                StopRuntime: (_, _, _) =>
                {
                    Events.Add("stop-runtime");
                    return ValueTask.CompletedTask;
                },
                ForceStopRuntime: _ =>
                {
                    Events.Add("stop-runtime");
                    return ValueTask.CompletedTask;
                },
                StopAutoConnect: _ =>
                {
                    Events.Add("stop-auto-connect");
                    return ValueTask.CompletedTask;
                },
                StopLocation: _ =>
                {
                    Events.Add("stop-location");
                    return ValueTask.CompletedTask;
                },
                CaptureRelocationFence: static () => new ZLinkRelocationAdmissionFence(1),
                AcquireRelocationRollback: static _ => new ZLinkRelocationRollbackLease(),
                ReopenRelocationAdmissions: (_, _) =>
                {
                    Events.Add("reopen-admission");
                    return true;
                }
            );
    }

    private sealed class MutableFrameworkRuntime : IZLinkFrameworkRuntime
    {
        public ZLinkListenerStatus GetListenerStatus(ZLinkListenerKind kind, string name) =>
            throw new InvalidOperationException("The readiness check must not query listeners.");

        public bool IsReady { get; set; } = true;

        public ZLinkFrameworkRuntimeStatus Status =>
            new(
                IsReady ? ZLinkFrameworkRuntimeState.Serving : ZLinkFrameworkRuntimeState.Draining,
                IsReady,
                IsReady,
                null,
                null,
                null,
                0,
                DateTimeOffset.UtcNow
            );

        public IAsyncEnumerable<ZLinkObservedStatus<ZLinkFrameworkRuntimeStatus>> ObserveAsync(
            CancellationToken cancellationToken = default
        ) => throw new InvalidOperationException("The readiness check must not start observation.");

        public void ResetCapacityMetrics() =>
            throw new InvalidOperationException(
                "The readiness check must not reset host-capacity metrics."
            );

        public ValueTask<ZLinkFrameworkRelocationResult> RelocateAsync(
            ZLinkFrameworkRelocationOptions options,
            CancellationToken cancellationToken = default
        ) => throw new InvalidOperationException("The readiness check must not start relocation.");

        public ValueTask<ZLinkFrameworkTerminationResult> ShutdownAsync(
            TimeSpan? deadline = null,
            CancellationToken cancellationToken = default
        ) => throw new InvalidOperationException("The readiness check must not start termination.");
    }

    private sealed class DrainSessionProbe
    {
        public TaskCompletionSource Connected { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed record DrainProbeMessage(string Value);

    private static Systems.Zlink.Stream.Connector.Contracts.IZlinkStreamConnector CreateDrainConnector(
        string endpoint
    ) =>
        ZlinkStreamConnectorFactory.Create(
            new ZlinkStreamConnectorOptions
            {
                Endpoint = new Uri(endpoint),
                DispatchMode = ZlinkStreamDispatchMode.Immediate,
                Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
                Heartbeat = new ZlinkStreamHeartbeatOptions { Enabled = false },
            }
        );

    private sealed class ShutdownSealSessionProbe(int expectedConnections)
    {
        private int _blockingConnectionClaimed;
        private int _connected;

        public SemaphoreSlim Connected { get; } = new(0, expectedConnections);

        public int ConnectedCount => Volatile.Read(ref _connected);

        public TaskCompletionSource Release { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async ValueTask MarkConnectedAsync(CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _connected);
            Connected.Release();
            if (Interlocked.CompareExchange(ref _blockingConnectionClaimed, 1, 0) == 0)
                await Release.Task.WaitAsync(cancellationToken);
        }
    }

    private sealed class ShutdownSealSession(
        IZLinkSessionContext context,
        ShutdownSealSessionProbe probe
    ) : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public async ValueTask OnConnectedAsync(CancellationToken cancellationToken)
        {
            await probe.MarkConnectedAsync(cancellationToken);
        }

        public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnErrorAsync(
            ZLinkStreamError error,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    private sealed class DrainSession(IZLinkSessionContext context, DrainSessionProbe probe)
        : IZLinkSession
    {
        public IZLinkSessionContext Context { get; } = context;

        public ValueTask OnConnectedAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            probe.Connected.TrySetResult();
            return ValueTask.CompletedTask;
        }

        public ValueTask OnDisconnectedAsync(CancellationToken cancellationToken) =>
            ValueTask.CompletedTask;

        public ValueTask OnErrorAsync(
            ZLinkStreamError error,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }
}
