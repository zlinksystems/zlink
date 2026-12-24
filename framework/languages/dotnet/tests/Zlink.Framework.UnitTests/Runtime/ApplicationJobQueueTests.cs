using System.Runtime.CompilerServices;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Handlers;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class ApplicationJobQueueContractTests(Xunit.Abstractions.ITestOutputHelper output)
{
    [Fact]
    public async Task ResidentRelayCanExceedSourceLimit()
    {
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1)
        );
        const ZLinkApplicationJobOrigin origin = ZLinkApplicationJobOrigin.RemoteWithoutPause;
        using var held = await queue.ReserveOneAsync(CancellationToken.None, origin);
        using var relay = await queue.AcquireQueuedAsync(
            0,
            CancellationToken.None,
            origin,
            alreadyResident: true
        ).AsTask().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(2UL, queue.GetStatus().PermitsInUse);
        Assert.Equal(1UL, queue.GetStatus().QueuedApplicationJobs);
        Assert.Equal(0, queue.TryReserveBatch(1, origin));
        Assert.Equal(1, queue.TryReserveBatch(1, ZLinkApplicationJobOrigin.Remote));
        queue.ReleaseReserved(1, ZLinkApplicationJobOrigin.Remote);
    }
    [Fact]
    public async Task ReservedPermitDoesNotPauseIdleHost()
    {
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1)
        );
        using var permit = await queue.ReserveOneAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        Assert.Equal(0UL, queue.GetStatus().QueuedApplicationJobs);
        Assert.Equal(ZLinkApplicationJobQueuePressureState.Running, queue.GetStatus().PressureState);
    }
    [Fact]
    public async Task UncontendedAcquireAndHandlerRelease_AllocateAtMostOneLease()
    {
        const int iterations = 10_000;
        Task<long> measurement;
        using (ExecutionContext.SuppressFlow())
            measurement = Task.Run(Measure);

        var bytes = await measurement;
        var bytesPerOperation = bytes / (double)iterations;
        output.WriteLine(
            $"Uncontended acquire and handler-start release: {bytesPerOperation:F2} B/op"
        );
        Assert.True(
            bytes <= 32L * iterations,
            $"Expected at most 32 B/op, measured {bytesPerOperation:F2} B/op."
        );

        static long Measure()
        {
            using var queue = new ZLinkApplicationJobQueue(
                new(ZLinkApplicationJobQueueProfile.Balanced, 4_000, 1, 4_000)
            );
            var minimum = PerCallAllocation.MinWindow(
                RoundTrip,
                iterations,
                windows: 5,
                warmup: 2_000
            );
            Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
            return minimum;

            void RoundTrip()
            {
                var acquire = queue.AcquireAsync(
                    CancellationToken.None,
                    ZLinkApplicationJobOrigin.Remote
                );
                Assert.True(acquire.IsCompletedSuccessfully);
                var release = acquire.GetAwaiter().GetResult().ReleaseForHandlerStartAsync();
                Assert.True(release.IsCompletedSuccessfully);
                release.GetAwaiter().GetResult();
            }
        }
    }

    [Fact]
    public async Task HandlerStartReleaseFromQueueLaneReturnsPermitAfterTheTurn()
    {
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1)
        );
        using var lease = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );

        var lane = GetQueueLane(queue);
        var turn = await lane.RunAsync(() =>
        {
            Assert.True(lane.IsOnLane);
            var release = lease.ReleaseForHandlerStartAsync();
            return (Release: release, Completed: release.IsCompleted, Released: lease.IsReleased);
        });

        var failure = await Record.ExceptionAsync(async () => await turn.Release);
        var permitsInUse = queue.GetStatus().PermitsInUse;
        output.WriteLine(
            $"Inside turn: completed={turn.Completed}, released={turn.Released}. "
                + $"After turn: permits in use={permitsInUse}, completion error={failure}"
        );
        Assert.Null(failure);
        Assert.False(turn.Completed);
        Assert.False(turn.Released);
        Assert.Equal(0UL, permitsInUse);
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_lane")]
    private static extern ref ZLinkStateLane GetQueueLane(ZLinkApplicationJobQueue queue);

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LocalLifetimeReturnsGrantBeforeDestinationPublication(bool endedBeforeGrant)
    {
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1)
        );
        await using var destination = new Zlink.Framework.Runtime.Execution.ZLinkStateLane();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var blocked = destination
            .RunAsync(
                (Func<ValueTask>)(
                    async () =>
                    {
                        entered.TrySetResult();
                        await finish.Task;
                    }
                )
            )
            .AsTask();
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        using var lifetime = new CancellationTokenSource();
        if (endedBeforeGrant)
            lifetime.Cancel();
        ZLinkApplicationJobQueueLease? published = null;
        var acquisition = queue.AcquireAndPostAsync(
            0,
            CancellationToken.None,
            destination,
            lease => published = lease,
            ZLinkApplicationJobOrigin.Local,
            lifetime.Token
        );
        try
        {
            if (!endedBeforeGrant)
                lifetime.Cancel();
            Assert.Null(published);
            Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
            Assert.Equal(0UL, queue.GetStatus().CapacityWaiters);
        }
        finally
        {
            finish.TrySetResult();
            await blocked.WaitAsync(TimeSpan.FromSeconds(5));
            await acquisition.WaitAsync(TimeSpan.FromSeconds(5));
            published?.Dispose();
        }
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public void UncontendedPermitAcquisitionAddsNoAllocationBeyondLaneAndLease(
        bool batch,
        bool cancellable
    )
    {
        const int iterations = 1000;
        using var cancellation = new CancellationTokenSource();
        var cancellationToken = cancellable ? cancellation.Token : CancellationToken.None;
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 4000, 1, 4000)
        );
        var lane = GetQueueLane(queue);
        var leases = new ZLinkApplicationJobQueueLease[iterations];
        for (var index = 0; index < 128; index++)
        {
            using var warm = Acquire();
            Assert.Equal(1, queue.TryReserveBatch(1, ZLinkApplicationJobOrigin.Remote));
            queue.ReleaseReserved(1, ZLinkApplicationJobOrigin.Remote);
        }
        // Each window acquires 1000 permits, then releases them outside the window.
        void ReleaseWindow(int _)
        {
            Assert.Equal((ulong)iterations, queue.GetStatus().PermitsInUse);
            foreach (var lease in leases)
                lease.Dispose();
            Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
        }
        var actual = PerCallAllocation.MinWindow(
            index => leases[index] = Acquire(),
            iterations,
            afterWindow: ReleaseWindow
        );
        var baseline = PerCallAllocation.MinWindow(
            index =>
            {
                Assert.True(lane.TryRunSynchronously(static _ => true, 0, out _));
                leases[index] = new ZLinkApplicationJobQueueLease(
                    queue,
                    ZLinkApplicationJobOrigin.Remote,
                    0
                );
            },
            iterations,
            beforeWindow: _ =>
                Assert.Equal(
                    iterations,
                    queue.TryReserveBatch(iterations, ZLinkApplicationJobOrigin.Remote)
                ),
            afterWindow: ReleaseWindow
        );
        output.WriteLine(
            $"batch={batch}, cancellable={cancellable}, acquire={actual}B, baseline={baseline}B, excess={actual - baseline}B/window"
        );
        Assert.True(
            actual == baseline,
            $"acquire={actual}B, lane + lease baseline={baseline}B, excess={actual - baseline}B/window"
        );

        ZLinkApplicationJobQueueLease Acquire()
        {
            if (!batch)
            {
                Assert.Equal(1, queue.TryReserveBatch(1, ZLinkApplicationJobOrigin.Remote));
                return new ZLinkApplicationJobQueueLease(
                    queue,
                    ZLinkApplicationJobOrigin.Remote,
                    0
                );
            }
            var reservation = queue
                .AcquireBatchAsync(1, cancellationToken, ZLinkApplicationJobOrigin.Remote)
                .GetAwaiter()
                .GetResult();
            return reservation.Claim(0)!;
        }
    }

    [Fact]
    public void Public_configuration_and_status_surface_matches_the_exact_contract()
    {
        Assert.Equal(
            new[]
            {
                ZLinkApplicationJobQueueProfile.Compact,
                ZLinkApplicationJobQueueProfile.LowLatency,
                ZLinkApplicationJobQueueProfile.Balanced,
                ZLinkApplicationJobQueueProfile.Throughput,
            },
            Enum.GetValues<ZLinkApplicationJobQueueProfile>()
        );

        Assert.Equal(
            new[]
            {
                nameof(IZLinkInboundDispatchOptions.ApplicationJobQueuePauseThresholdPercent),
                nameof(IZLinkInboundDispatchOptions.ApplicationJobQueueProfile),
                nameof(IZLinkInboundDispatchOptions.ApplicationJobQueueResumeThresholdPercent),
                nameof(IZLinkInboundDispatchOptions.CoreHwmBudgetBytes),
                nameof(IZLinkInboundDispatchOptions.CoreHwmMemoryLimitBytes),
                nameof(IZLinkInboundDispatchOptions.CoreHwmProfile),
                nameof(IZLinkInboundDispatchOptions.MaxQueuedApplicationJobs),
            },
            typeof(IZLinkInboundDispatchOptions)
                .GetProperties()
                .Select(static property => property.Name)
                .Order(StringComparer.Ordinal)
                .ToArray()
        );

        var configure = typeof(IZLinkFrameworkOptions).GetMethod(
            nameof(IZLinkFrameworkOptions.ConfigureInboundDispatch)
        );
        Assert.NotNull(configure);
        Assert.Equal(typeof(IZLinkInboundDispatchOptions), configure.ReturnType);
        Assert.Null(typeof(IZLinkFrameworkOptions).GetMethod("ConfigureCoreHwm"));

        Assert.Equal(
            new[]
            {
                nameof(ZLinkApplicationJobQueueStatus.CapacityWaitCount),
                nameof(ZLinkApplicationJobQueueStatus.CapacityWaitDuration),
                nameof(ZLinkApplicationJobQueueStatus.CapacityWaiters),
                nameof(ZLinkApplicationJobQueueStatus.ConfiguredManualMax),
                nameof(ZLinkApplicationJobQueueStatus.ConfiguredPauseThresholdPercent),
                nameof(ZLinkApplicationJobQueueStatus.ConfiguredProfile),
                nameof(ZLinkApplicationJobQueueStatus.ConfiguredResumeThresholdPercent),
                nameof(ZLinkApplicationJobQueueStatus.CurrentPauseDuration),
                nameof(ZLinkApplicationJobQueueStatus.EffectiveMaxQueuedApplicationJobs),
                nameof(ZLinkApplicationJobQueueStatus.EffectiveProcessorCount),
                nameof(ZLinkApplicationJobQueueStatus.PausePermitCount),
                nameof(ZLinkApplicationJobQueueStatus.PeakPermitsInUse),
                nameof(ZLinkApplicationJobQueueStatus.PermitsInUse),
                nameof(ZLinkApplicationJobQueueStatus.PressureState),
                nameof(ZLinkApplicationJobQueueStatus.QueuedApplicationJobs),
                nameof(ZLinkApplicationJobQueueStatus.ReservedSupplyPermits),
                nameof(ZLinkApplicationJobQueueStatus.ResumePermitCount),
            },
            typeof(ZLinkApplicationJobQueueStatus)
                .GetProperties()
                .Select(static property => property.Name)
                .Order(StringComparer.Ordinal)
                .ToArray()
        );

        Assert.Equal(
            typeof(ZLinkHostCapacityStatus),
            typeof(ZLinkFrameworkRuntimeStatus)
                .GetProperty(nameof(ZLinkFrameworkRuntimeStatus.Capacity))!
                .PropertyType
        );
        Assert.NotNull(
            typeof(IZLinkFrameworkRuntime).GetMethod(
                nameof(IZLinkFrameworkRuntime.ResetCapacityMetrics)
            )
        );
        Assert.Null(typeof(IZLinkFrameworkRuntime).GetMethod("ResetCoreHwmBudgetMetrics"));
    }
}

public sealed class ApplicationJobQueueTests
{
    [Fact]
    public async Task BatchTransitions_PreserveFifoCancellationAndExactlyOncePermitReturn()
    {
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 4, 1, 4)
        );
        var reservation = new ZLinkApplicationJobQueueReservation(
            queue,
            ZLinkApplicationJobOrigin.RemoteWithoutPause,
            0
        );
        reservation.ReserveAvailable(4);
        Assert.Equal(4, reservation.Count);
        var leases = new ZLinkApplicationJobQueueLease[3];
        for (var index = 0; index < leases.Length; index++)
        {
            leases[index] = reservation.Claim(0)!;
            leases[index].MarkQueued();
        }
        Assert.Equal(3UL, queue.GetStatus().QueuedApplicationJobs);
        Assert.Equal(1UL, queue.GetStatus().ReservedSupplyPermits);

        using var cancellation = new CancellationTokenSource();
        var first = queue
            .ReserveOneAsync(CancellationToken.None, ZLinkApplicationJobOrigin.RemoteWithoutPause)
            .AsTask();
        var cancelled = queue
            .ReserveOneAsync(cancellation.Token, ZLinkApplicationJobOrigin.RemoteWithoutPause)
            .AsTask();
        var last = queue
            .ReserveOneAsync(CancellationToken.None, ZLinkApplicationJobOrigin.RemoteWithoutPause)
            .AsTask();
        cancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelled);
        // The one unclaimed permit and two claimed leases return; FIFO skips the
        // cancelled waiter and admits the first and last.
        reservation.Dispose();
        using var firstLease = await first.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(last.IsCompleted);
        leases[0].Dispose();
        using var lastLease = await last.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(2UL, queue.GetStatus().ReservedSupplyPermits);
        Assert.Equal(2UL, queue.GetStatus().QueuedApplicationJobs);
        foreach (var lease in leases)
            lease.Dispose();
        reservation.Dispose();
        Assert.Equal(2UL, queue.GetStatus().PermitsInUse);
        firstLease.Dispose();
        lastLease.Dispose();
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
    }

    [Fact]
    public async Task IngressBatch_ReservesAvailableBudgetAndDoesNotPassAnOlderWaiter()
    {
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 3, 1, 3)
        );
        Assert.Equal(3, queue.TryReserveBatch(64, ZLinkApplicationJobOrigin.RemoteWithoutPause));
        Assert.Equal(3UL, queue.GetStatus().PermitsInUse);
        Assert.Equal(0, queue.TryReserveBatch(64, ZLinkApplicationJobOrigin.RemoteWithoutPause));
        var waiting = queue
            .ReserveOneAsync(CancellationToken.None, ZLinkApplicationJobOrigin.RemoteWithoutPause)
            .AsTask();
        Assert.False(waiting.IsCompleted);
        queue.ReleaseReserved(1, ZLinkApplicationJobOrigin.RemoteWithoutPause);
        using var oldest = await waiting.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(0, queue.TryReserveBatch(1, ZLinkApplicationJobOrigin.RemoteWithoutPause));
        queue.ReleaseReserved(1, ZLinkApplicationJobOrigin.RemoteWithoutPause);
        Assert.Equal(1, queue.TryReserveBatch(1, ZLinkApplicationJobOrigin.RemoteWithoutPause));
        queue.ReleaseReserved(2, ZLinkApplicationJobOrigin.RemoteWithoutPause);
        oldest.Dispose();
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task ReceiveRotation_ReservesAvailableCountAndLeasesAtClaim(int capacity)
    {
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, (ulong)capacity, 1, (ulong)capacity)
        );
        var reservation = await queue.AcquireBatchAsync(
            ZLinkReceiveBatchBudget.MaximumRecords,
            CancellationToken.None,
            ZLinkApplicationJobOrigin.RemoteWithoutPause
        );
        Assert.Equal(capacity, reservation.Count);
        Assert.Equal((ulong)capacity, queue.GetStatus().ReservedSupplyPermits);
        using var claimed = reservation.Claim(0)!;
        Assert.Equal(capacity - 1, reservation.Count);
        claimed.MarkQueued();
        Assert.Equal(1UL, queue.GetStatus().QueuedApplicationJobs);
        reservation.Dispose();
        reservation.Dispose();
        Assert.Equal(0UL, queue.GetStatus().ReservedSupplyPermits);
        Assert.Equal(1UL, queue.GetStatus().PermitsInUse);
        await claimed.ReleaseForHandlerStartAsync();
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
    }

    [Fact]
    public async Task ReceiveRotation_BulkReturnGrantsCountsInSourceFifoOrder()
    {
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 3, 1, 3)
        );
        var held = await queue.AcquireBatchAsync(
            3,
            CancellationToken.None,
            ZLinkApplicationJobOrigin.RemoteWithoutPause
        );
        var first = queue.AcquireBatchAsync(
            2,
            CancellationToken.None,
            ZLinkApplicationJobOrigin.RemoteWithoutPause
        );
        var second = queue.ReserveOneAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.RemoteWithoutPause
        );
        Assert.False(first.IsCompleted);
        Assert.False(second.IsCompleted);
        Assert.Equal(2UL, queue.GetStatus().CapacityWaiters);
        Assert.Equal(0, queue.TryReserveBatch(3, ZLinkApplicationJobOrigin.RemoteWithoutPause));
        held.Dispose();
        var granted = await first;
        using var single = await second;
        Assert.Equal(2, granted.Count);
        Assert.Equal(3UL, queue.GetStatus().PermitsInUse);
        Assert.Equal(0UL, queue.GetStatus().CapacityWaiters);
        granted.Dispose();
        single.Dispose();
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ReceiveRotation_TwoSourcesAtZeroCapacityWaitUntilCancellationOrClose(
        bool close
    )
    {
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1)
        );
        using var held = await queue.ReserveOneAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.RemoteWithoutPause
        );
        using var stop = new CancellationTokenSource();
        var first = queue
            .AcquireBatchAsync(
                ZLinkReceiveBatchBudget.MaximumRecords,
                stop.Token,
                ZLinkApplicationJobOrigin.RemoteWithoutPause
            )
            .AsTask();
        var second = queue
            .AcquireBatchAsync(
                ZLinkReceiveBatchBudget.MaximumRecords,
                stop.Token,
                ZLinkApplicationJobOrigin.RemoteWithoutPause
            )
            .AsTask();
        Assert.Equal(2UL, queue.GetStatus().CapacityWaiters);
        Assert.False(first.IsCompleted);
        Assert.False(second.IsCompleted);
        if (close)
            queue.Dispose();
        else
            stop.Cancel();
        foreach (var pending in new[] { first, second })
        {
            if (close)
                await Assert.ThrowsAsync<ObjectDisposedException>(() => pending);
            else
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pending);
        }
        Assert.Equal(0UL, queue.GetStatus().CapacityWaiters);
        held.Dispose();
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
    }

    [Fact]
    public async Task Reservation_LeasesOnlyClaimedPermitsAndReturnsTheRestExactlyOnce()
    {
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 4, 1, 4)
        );
        var reservation = new ZLinkApplicationJobQueueReservation(
            queue,
            ZLinkApplicationJobOrigin.RemoteWithoutPause,
            0
        );
        reservation.ReserveAvailable(64);
        Assert.Equal(4, reservation.Count);
        Assert.Equal(4UL, queue.GetStatus().ReservedSupplyPermits);

        // A claim moves one counted permit to a lease without a queue turn.
        using var claimed = reservation.Claim(0)!;
        Assert.Equal(3, reservation.Count);
        Assert.Equal(4UL, queue.GetStatus().ReservedSupplyPermits);
        var first = queue
            .ReserveOneAsync(CancellationToken.None, ZLinkApplicationJobOrigin.RemoteWithoutPause)
            .AsTask();
        var second = queue
            .ReserveOneAsync(CancellationToken.None, ZLinkApplicationJobOrigin.RemoteWithoutPause)
            .AsTask();
        Assert.False(first.IsCompleted);

        // The three unclaimed permits return at once and admit both waiters
        // in FIFO order; the claimed lease still holds its own permit.
        reservation.Dispose();
        using var firstLease = await first.WaitAsync(TimeSpan.FromSeconds(5));
        using var secondLease = await second.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(3UL, queue.GetStatus().PermitsInUse);
        reservation.Dispose();
        Assert.Equal(3UL, queue.GetStatus().PermitsInUse);
        Assert.Throws<InvalidOperationException>(() => reservation.Claim(0));

        claimed.Dispose();
        firstLease.Dispose();
        secondLease.Dispose();
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
        Assert.Equal(4UL, queue.GetStatus().PeakPermitsInUse);
    }

    // Reservations no longer count toward PAUSED: only jobs that wait for a handler do (spec 04 §1).
    [Fact]
    public void Reservation_AloneNeverPausesAndItsReturnDoesNotResume()
    {
        // Pause at 8 jobs, resume at 6 (80 % / 60 % of 10).
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 10, 1, 10)
        );
        var applied = new List<ReceiveFlowState>();
        queue.RegisterReceiveFlowSocket(new object(), applied.Add);
        var reservation = new ZLinkApplicationJobQueueReservation(
            queue,
            ZLinkApplicationJobOrigin.Remote,
            0
        );
        reservation.ReserveAvailable(64);
        Assert.Equal(64UL, queue.GetStatus().ReservedSupplyPermits);
        var claimed = new List<ZLinkApplicationJobQueueLease>();
        for (var index = 0; index < 7; index++)
        {
            claimed.Add(reservation.Claim(0)!);
            claimed[index].MarkQueued();
        }
        Assert.Equal([ReceiveFlowState.Running], applied);

        claimed.Add(reservation.Claim(0)!);
        claimed[^1].MarkQueued();
        Assert.Equal([ReceiveFlowState.Running, ReceiveFlowState.Paused], applied);
        reservation.Dispose();
        Assert.Equal(ZLinkApplicationJobQueuePressureState.Paused, queue.GetStatus().PressureState);
        foreach (var lease in claimed)
            lease.Dispose();
        var metrics = queue.GetPressureMetrics();
        Assert.Equal(1UL, metrics.PausedTransitionCount);
        Assert.Equal(1UL, metrics.RunningTransitionCount);
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
    }

    [Fact]
    public void Pressure_thresholds_use_exact_rounding_and_validate_hysteresis()
    {
        var defaults = new ZLinkInboundDispatchOptionsModel();
        Assert.Equal(80U, defaults.ApplicationJobQueuePauseThresholdPercent);
        Assert.Equal(60U, defaults.ApplicationJobQueueResumeThresholdPercent);
        Assert.Throws<ZLinkConfigurationException>(() =>
            defaults.ApplicationJobQueuePauseThresholdPercent = 0
        );
        Assert.Throws<ZLinkConfigurationException>(() =>
            defaults.ApplicationJobQueueResumeThresholdPercent = 100
        );

        var resolved = ZLinkApplicationJobQueueCapacityResolver.Resolve(
            ZLinkApplicationJobQueueProfile.Balanced,
            configuredManualMax: 10,
            effectiveProcessorCount: 4,
            pauseThresholdPercent: 80,
            resumeThresholdPercent: 60
        );

        Assert.Equal(8UL, resolved.PausePermitCount);
        Assert.Equal(6UL, resolved.ResumePermitCount);
        Assert.Equal(2UL, ZLinkApplicationJobQueueCapacityResolver.ResolvePausePermitCount(3, 50));
        Assert.Equal(0UL, ZLinkApplicationJobQueueCapacityResolver.ResolveResumePermitCount(3, 33));
        Assert.Throws<ZLinkConfigurationException>(() =>
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                10,
                4,
                pauseThresholdPercent: 60,
                resumeThresholdPercent: 60
            )
        );
    }

    [Theory]
    [InlineData(16, 4, 4UL)]
    [InlineData(4, 16, 4UL)]
    [InlineData(8, null, 8UL)]
    [InlineData(0, null, 1UL)]
    public void Effective_processor_count_uses_the_minimum_known_positive_constraint(
        int runtimeProcessorCount,
        int? executorMaximum,
        ulong expected
    )
    {
        Assert.Equal(
            expected,
            ZLinkApplicationJobQueueCapacityResolver.ResolveEffectiveProcessorCount(
                runtimeProcessorCount,
                executorMaximum
            )
        );
    }

    [Theory]
    [InlineData(ZLinkApplicationJobQueueProfile.Compact, 4UL, 128UL)]
    [InlineData(ZLinkApplicationJobQueueProfile.LowLatency, 8UL, 512UL)]
    [InlineData(ZLinkApplicationJobQueueProfile.Balanced, 16UL, 2048UL)]
    [InlineData(ZLinkApplicationJobQueueProfile.Throughput, 4UL, 1024UL)]
    public void Auto_profiles_resolve_from_the_fixed_effective_processor_count(
        ZLinkApplicationJobQueueProfile profile,
        ulong processorCount,
        ulong expectedLimit
    )
    {
        var resolved = ZLinkApplicationJobQueueCapacityResolver.Resolve(
            profile,
            configuredManualMax: null,
            processorCount
        );

        Assert.Equal(processorCount, resolved.EffectiveProcessorCount);
        Assert.Equal(expectedLimit, resolved.EffectiveMaxQueuedApplicationJobs);
    }

    [Theory]
    [InlineData(0UL)]
    [InlineData(2147483648UL)]
    public void Manual_limit_outside_the_exact_range_is_rejected_before_startup(
        ulong configuredManualMax
    )
    {
        Assert.Throws<ZLinkConfigurationException>(() =>
            ZLinkApplicationJobQueueCapacityResolver.Resolve(
                ZLinkApplicationJobQueueProfile.Balanced,
                configuredManualMax,
                8
            )
        );
    }

    [Fact]
    public void Manual_limit_overrides_auto_and_accepts_the_exact_upper_bound()
    {
        var resolved = ZLinkApplicationJobQueueCapacityResolver.Resolve(
            ZLinkApplicationJobQueueProfile.Compact,
            int.MaxValue,
            16
        );

        Assert.Equal((ulong)int.MaxValue, resolved.ConfiguredManualMax);
        Assert.Equal((ulong)int.MaxValue, resolved.EffectiveMaxQueuedApplicationJobs);
    }

    [Fact]
    public async Task Saturation_waits_fifo_and_never_oversubscribes()
    {
        using var queue = CreateQueue(limit: 1);
        using var first = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        var secondTask = queue
            .AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Remote)
            .AsTask();
        var thirdTask = queue
            .AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Remote)
            .AsTask();

        Assert.False(secondTask.IsCompleted);
        Assert.False(thirdTask.IsCompleted);
        Assert.Equal(1UL, queue.GetStatus().PermitsInUse);
        Assert.Equal(2UL, queue.GetStatus().CapacityWaiters);

        await first.ReleaseForHandlerStartAsync();
        using var second = await secondTask.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.False(thirdTask.IsCompleted);
        Assert.Equal(1UL, queue.GetStatus().PermitsInUse);

        await second.ReleaseForHandlerStartAsync();
        using var third = await thirdTask.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.Equal(1UL, queue.GetStatus().PermitsInUse);
    }

    [Fact]
    public async Task Queued_jobs_drive_one_hysteretic_transition_each()
    {
        using var queue = CreateQueue(limit: 10);
        var applied = new List<ReceiveFlowState>();
        await using var registration = queue.RegisterReceiveFlowSocket(new object(), applied.Add);
        var leases = new List<ZLinkApplicationJobQueueLease>();
        for (var index = 0; index < 8; index++)
            leases.Add(
                await queue.AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Remote)
            );

        Assert.Equal([ReceiveFlowState.Running, ReceiveFlowState.Paused], applied);
        Assert.Equal(ZLinkApplicationJobQueuePressureState.Paused, queue.GetStatus().PressureState);
        Assert.Equal(0UL, queue.GetStatus().ReservedSupplyPermits);
        Assert.Equal(8UL, queue.GetStatus().QueuedApplicationJobs);

        await leases[0].ReleaseForHandlerStartAsync();
        Assert.Equal(ZLinkApplicationJobQueuePressureState.Paused, queue.GetStatus().PressureState);
        Assert.Equal(2, applied.Count);
        await leases[1].ReleaseForHandlerStartAsync();
        Assert.Equal(
            ZLinkApplicationJobQueuePressureState.Running,
            queue.GetStatus().PressureState
        );
        Assert.Equal(
            [ReceiveFlowState.Running, ReceiveFlowState.Paused, ReceiveFlowState.Running],
            applied
        );

        foreach (var lease in leases)
            lease.Dispose();
    }

    [Fact]
    public async Task Capacity_waiter_admitted_by_a_release_does_not_duplicate_flow_updates()
    {
        using var queue = CreateQueue(limit: 1);
        var applied = new List<ReceiveFlowState>();
        await using var registration = queue.RegisterReceiveFlowSocket(new object(), applied.Add);
        using var holder = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        holder.MarkQueued();
        var waiting = queue
            .AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Remote)
            .AsTask();

        Assert.False(waiting.IsCompleted);
        Assert.Equal([ReceiveFlowState.Running, ReceiveFlowState.Paused], applied);
        await holder.ReleaseForHandlerStartAsync();
        using var admitted = await waiting.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.Equal(ZLinkApplicationJobQueuePressureState.Paused, queue.GetStatus().PressureState);
        Assert.Equal(2, applied.Count);

        await admitted.ReleaseForHandlerStartAsync();
        Assert.Equal(ReceiveFlowState.Running, applied[^1]);
        Assert.Equal(3, applied.Count);
    }

    [Fact]
    public async Task Paused_registration_is_absolute_and_duplicate_identity_is_applied_once()
    {
        using var queue = CreateQueue(limit: 1);
        using var lease = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        var identity = new object();
        var applied = new List<ReceiveFlowState>();
        await using var first = queue.RegisterReceiveFlowSocket(identity, applied.Add);
        await using var duplicate = queue.RegisterReceiveFlowSocket(
            identity,
            _ =>
                throw new InvalidOperationException(
                    "duplicate registration must reuse the existing socket entry"
                )
        );

        Assert.Equal([ReceiveFlowState.Paused], applied);
        await first.DisposeAsync();
        await lease.ReleaseForHandlerStartAsync();
        Assert.Equal([ReceiveFlowState.Paused, ReceiveFlowState.Running], applied);
        await duplicate.DisposeAsync();
        using var unregisteredLease = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        Assert.Equal(2, applied.Count);
    }

    [Fact]
    public async Task Concurrent_transition_cannot_leave_a_stale_socket_state()
    {
        using var queue = CreateQueue(limit: 2);
        var applied = new List<ReceiveFlowState>();
        using var pauseEntered = new ManualResetEventSlim();
        using var releasePause = new ManualResetEventSlim();
        var blockPause = false;
        await using var registration = queue.RegisterReceiveFlowSocket(
            new object(),
            state =>
            {
                lock (applied)
                    applied.Add(state);
                if (!blockPause || state != ReceiveFlowState.Paused)
                    return;
                pauseEntered.Set();
                releasePause.Wait(TimeSpan.FromSeconds(2));
            }
        );
        using var first = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        blockPause = true;
        var secondTask = RunOnDedicatedThread(async () =>
            await queue.AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Remote)
        );

        Assert.True(pauseEntered.Wait(TimeSpan.FromSeconds(1)));
        var releaseTask = RunOnDedicatedThread(async () =>
            await first.ReleaseForHandlerStartAsync()
        );
        Assert.True(
            SpinWait.SpinUntil(
                () =>
                    queue.GetStatus().PressureState
                    == ZLinkApplicationJobQueuePressureState.Running,
                TimeSpan.FromSeconds(1)
            )
        );
        releasePause.Set();

        using var second = await secondTask.WaitAsync(TimeSpan.FromSeconds(1));
        await releaseTask.WaitAsync(TimeSpan.FromSeconds(1));
        lock (applied)
            Assert.Equal(
                [ReceiveFlowState.Running, ReceiveFlowState.Paused, ReceiveFlowState.Running],
                applied
            );
    }

    [Fact]
    public async Task Deregistered_socket_invalid_state_is_expected_but_other_config_failures_are_counted()
    {
        using var queue = CreateQueue(limit: 1);
        IAsyncDisposable? closingRegistration = null;
        Task? closingDisposal = null;
        closingRegistration = queue.RegisterReceiveFlowSocket(
            new object(),
            state =>
            {
                if (state != ReceiveFlowState.Paused)
                    return;
                closingDisposal = closingRegistration!.DisposeAsync().AsTask();
                throw new ZlinkConfigException(ZlinkConfigException.ErrorCode.InvalidState);
            }
        );

        using var lease = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        if (closingDisposal is not null)
            await closingDisposal;
        Assert.Equal(0UL, queue.GetPressureMetrics().FlowStateConfigFailures);

        Assert.Throws<ZlinkConfigException>(() =>
            queue.RegisterReceiveFlowSocket(
                new object(),
                _ => throw new ZlinkConfigException(ZlinkConfigException.ErrorCode.InternalError)
            )
        );
        Assert.Equal(1UL, queue.GetPressureMetrics().FlowStateConfigFailures);
        queue.ResetMetrics();
        Assert.Equal(0UL, queue.GetPressureMetrics().FlowStateConfigFailures);
    }

    [Fact]
    public async Task Dispose_fences_registration_and_suppresses_a_late_running_apply()
    {
        var queue = CreateQueue(limit: 1);
        var applied = new List<ReceiveFlowState>();
        await using var registration = queue.RegisterReceiveFlowSocket(new object(), applied.Add);
        using var lease = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        Assert.Equal([ReceiveFlowState.Running, ReceiveFlowState.Paused], applied);

        queue.Dispose();
        await lease.ReleaseForHandlerStartAsync();

        Assert.Equal([ReceiveFlowState.Running, ReceiveFlowState.Paused], applied);
        var afterDisposeApplyCount = 0;
        Assert.Throws<ObjectDisposedException>(() =>
            queue.RegisterReceiveFlowSocket(new object(), _ => afterDisposeApplyCount++)
        );
        Assert.Equal(0, afterDisposeApplyCount);
    }

    [Fact]
    public void Reentrant_dispose_fences_an_initial_invalid_state_without_counting_a_failure()
    {
        var queue = CreateQueue(limit: 1);

        Assert.Throws<ObjectDisposedException>(() =>
            queue.RegisterReceiveFlowSocket(
                new object(),
                _ =>
                {
                    queue.Dispose();
                    throw new ZlinkConfigException(ZlinkConfigException.ErrorCode.InvalidState);
                }
            )
        );

        Assert.Equal(0UL, queue.GetPressureMetrics().FlowStateConfigFailures);
    }

    [Fact]
    public async Task Dispose_does_not_wait_for_an_in_flight_receive_flow_apply()
    {
        var queue = CreateQueue(limit: 1);
        using var pauseEntered = new ManualResetEventSlim();
        using var releasePause = new ManualResetEventSlim();
        var registration = queue.RegisterReceiveFlowSocket(
            new object(),
            state =>
            {
                if (state != ReceiveFlowState.Paused)
                    return;
                pauseEntered.Set();
                releasePause.Wait();
            }
        );
        var acquire = RunOnDedicatedThread(async () =>
            await queue.AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Remote)
        );
        Assert.True(pauseEntered.Wait(TimeSpan.FromSeconds(1)));

        var dispose = RunOnDedicatedThread(queue.Dispose);
        await dispose.WaitAsync(TimeSpan.FromSeconds(1));

        var unregisterStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var unregister = RunOnDedicatedThread(async () =>
        {
            unregisterStarted.SetResult();
            await registration.DisposeAsync();
        });
        await unregisterStarted.Task.WaitAsync(TimeSpan.FromSeconds(1));
        await Task.Yield();
        Assert.False(unregister.IsCompleted);

        releasePause.Set();
        using var lease = await acquire.WaitAsync(TimeSpan.FromSeconds(1));
        await unregister.WaitAsync(TimeSpan.FromSeconds(1));
    }

    [Fact]
    public async Task Async_registration_disposal_awaits_apply_without_blocking_caller()
    {
        using var queue = CreateQueue(limit: 1);
        using var pauseEntered = new ManualResetEventSlim();
        using var releasePause = new ManualResetEventSlim();
        var registration = queue.RegisterReceiveFlowSocket(
            new object(),
            state =>
            {
                if (state != ReceiveFlowState.Paused)
                    return;
                pauseEntered.Set();
                releasePause.Wait();
            }
        );
        var acquire = RunOnDedicatedThread(async () =>
            await queue.AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Remote)
        );
        try
        {
            Assert.True(pauseEntered.Wait(TimeSpan.FromSeconds(1)));
            var disposal = registration.DisposeAsync();
            Assert.False(disposal.IsCompleted);

            releasePause.Set();
            using var lease = await acquire.WaitAsync(TimeSpan.FromSeconds(1));
            await disposal.AsTask().WaitAsync(TimeSpan.FromSeconds(1));
        }
        finally
        {
            releasePause.Set();
        }
    }

    [Fact]
    public async Task Reset_keeps_pause_state_and_current_duration_but_restarts_epoch_totals()
    {
        var time = new ManualTimeProvider();
        using var queue = CreateQueue(limit: 2, timeProvider: time);
        using var first = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        using var second = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        time.Advance(TimeSpan.FromSeconds(5));

        Assert.Equal(TimeSpan.FromSeconds(5), queue.GetStatus().CurrentPauseDuration);
        Assert.Equal(TimeSpan.FromSeconds(5), queue.GetPressureMetrics().CumulativePauseDuration);
        queue.ResetMetrics();

        var resetStatus = queue.GetStatus();
        var resetMetrics = queue.GetPressureMetrics();
        Assert.Equal(ZLinkApplicationJobQueuePressureState.Paused, resetStatus.PressureState);
        Assert.Equal(TimeSpan.FromSeconds(5), resetStatus.CurrentPauseDuration);
        Assert.Equal(0UL, resetMetrics.PausedTransitionCount);
        Assert.Equal(TimeSpan.Zero, resetMetrics.CumulativePauseDuration);

        time.Advance(TimeSpan.FromSeconds(3));
        await first.ReleaseForHandlerStartAsync();
        var resumed = queue.GetPressureMetrics();
        Assert.Equal(ZLinkApplicationJobQueuePressureState.Running, resumed.State);
        Assert.Equal(1UL, resumed.RunningTransitionCount);
        Assert.Equal(TimeSpan.Zero, resumed.CurrentPauseDuration);
        Assert.Equal(TimeSpan.FromSeconds(3), resumed.CumulativePauseDuration);
    }

    [Fact]
    public async Task Cancelling_the_oldest_waiter_removes_it_without_leaking_capacity()
    {
        using var queue = CreateQueue(limit: 1);
        using var holder = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        using var oldestCancellation = new CancellationTokenSource();
        var oldest = queue
            .AcquireAsync(oldestCancellation.Token, ZLinkApplicationJobOrigin.Remote)
            .AsTask();
        var next = queue
            .AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Remote)
            .AsTask();

        oldestCancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => oldest);
        await holder.ReleaseForHandlerStartAsync();

        using var admitted = await next.WaitAsync(TimeSpan.FromSeconds(1));
        var status = queue.GetStatus();
        Assert.Equal(0UL, status.CapacityWaiters);
        Assert.Equal(1UL, status.PermitsInUse);
        Assert.Equal(2UL, status.CapacityWaitCount);
    }

    [Fact]
    public async Task Permit_is_released_at_the_handler_first_instruction_not_async_completion()
    {
        using var queue = CreateQueue(limit: 1);
        using var lease = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        lease.MarkQueued();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var finish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task? handlerTask = null;
        ZLinkHandlerMethodInvoker invoker = (_, _, _, _, _, _) =>
            ZLinkHandlerResultAwaiter.AwaitTaskAsync(handlerTask = RunHandler());

        using var scope = ZLinkApplicationJobQueueInvocation.Enter(lease);
        var invocation = ZLinkHandlerInvocationEngine.InvokeAsync(new object(), invoker);

        await entered.Task.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
        Assert.Equal(0UL, queue.GetStatus().QueuedApplicationJobs);
        Assert.Equal(ZLinkApplicationJobQueuePressureState.Running, queue.GetStatus().PressureState);
        Assert.False(Assert.IsAssignableFrom<Task>(handlerTask).IsCompleted);

        finish.SetResult();
        await invocation;
        await handlerTask!;
        return;

        async Task RunHandler()
        {
            entered.SetResult();
            await finish.Task;
        }
    }

    [Fact]
    public async Task Handler_start_release_waits_for_its_lane_result_without_blocking_the_caller()
    {
        using var entered = new ManualResetEventSlim();
        using var resume = new ManualResetEventSlim();
        var time = new BlockingTimeProvider(entered, resume);
        using var queue = CreateQueue(limit: 1, time);
        using var lease = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        time.Arm();
        var waiting = RunOnDedicatedThread(async () =>
            await queue.AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Remote)
        );

        try
        {
            Assert.True(entered.Wait(TimeSpan.FromSeconds(2)));
            var release = lease.ReleaseForHandlerStartAsync();
            Assert.False(release.IsCompleted);
            resume.Set();
            await release;

            using var admitted = await waiting.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(1UL, queue.GetStatus().PermitsInUse);
        }
        finally
        {
            resume.Set();
        }
    }

    [Fact]
    public async Task One_hundred_handler_starts_release_under_default_thread_pool()
    {
        using var queue = CreateQueue(limit: 128);
        var leases = new ZLinkApplicationJobQueueLease[100];
        for (var index = 0; index < leases.Length; index++)
        {
            leases[index] = await queue.AcquireAsync(
                CancellationToken.None,
                ZLinkApplicationJobOrigin.Remote
            );
            leases[index].MarkQueued();
        }

        var started = 0;
        ZLinkHandlerMethodInvoker invoker = (_, _, _, _, _, _) =>
        {
            Interlocked.Increment(ref started);
            return default;
        };
        using var concurrency = new SemaphoreSlim(128);
        var calls = leases
            .Select(lease =>
                Task.Run(async () =>
                {
                    await concurrency.WaitAsync();
                    try
                    {
                        using var scope = ZLinkApplicationJobQueueInvocation.Enter(lease);
                        await ZLinkHandlerInvocationEngine.InvokeAsync(new object(), invoker);
                    }
                    finally
                    {
                        concurrency.Release();
                    }
                })
            )
            .ToArray();

        await Task.WhenAll(calls).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.Equal(100, Volatile.Read(ref started));
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
    }

    [Fact]
    public async Task Sequential_one_to_many_handlers_reacquire_one_per_handler()
    {
        using var queue = CreateQueue(limit: 1);
        using var lease = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        using var scope = ZLinkApplicationJobQueueInvocation.Enter(lease);

        await ZLinkApplicationJobQueueInvocation.EnsureQueuedPermitAsync(CancellationToken.None);
        Assert.Equal(1UL, queue.GetStatus().QueuedApplicationJobs);
        await ZLinkApplicationJobQueueInvocation.ReleaseForHandlerStartAsync();
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);

        await ZLinkApplicationJobQueueInvocation.EnsureQueuedPermitAsync(CancellationToken.None);
        Assert.Equal(1UL, queue.GetStatus().QueuedApplicationJobs);
        Assert.Equal(1UL, queue.GetStatus().PermitsInUse);
        await ZLinkApplicationJobQueueInvocation.ReleaseForHandlerStartAsync();
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
    }

    [Fact]
    public async Task Detached_async_activation_outliving_its_parent_call_retains_permit_and_payload_owner()
    {
        //  Spec 33-core-hwm-application-job-flow §8: an asynchronous activation
        //  that outlives its parent call retains BOTH the job permit and the
        //  binding envelope owner, and a terminal releases each exactly once.
        using var queue = CreateQueue(limit: 1);
        var payloadOwner = new CountingDisposable();
        var activationStarted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var finishActivation = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        Task? detachedActivation = null;

        async Task ParentCallAsync()
        {
            var lease = await queue.AcquireAsync(
                CancellationToken.None,
                ZLinkApplicationJobOrigin.Remote
            );
            lease.MarkQueued();
            //  The record-carried bundle the runtime attaches to inbound
            //  records: binding envelope ownership + application job admission.
            var admission = new ZLinkApplicationJobQueueRecordOwner(payloadOwner, lease);
            detachedActivation = Task.Run(async () =>
            {
                activationStarted.SetResult();
                await finishActivation.Task;
                admission.Dispose();
                //  Exactly-once: a second terminal-path dispose is a no-op.
                admission.Dispose();
            });
            //  The parent call returns here while the detached activation
            //  still owns the permit and payload envelope.
        }

        await ParentCallAsync();
        await activationStarted.Task.WaitAsync(TimeSpan.FromSeconds(1));

        var held = queue.GetStatus();
        Assert.Equal(1UL, held.QueuedApplicationJobs);
        Assert.Equal(1UL, held.PermitsInUse);
        Assert.Equal(0, payloadOwner.DisposeCount);
        var waiter = queue
            .AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Remote)
            .AsTask();
        Assert.False(waiter.IsCompleted);
        Assert.Equal(1UL, queue.GetStatus().CapacityWaiters);

        finishActivation.SetResult();
        await detachedActivation!.WaitAsync(TimeSpan.FromSeconds(1));

        Assert.Equal(1, payloadOwner.DisposeCount);
        using var admitted = await waiter.WaitAsync(TimeSpan.FromSeconds(1));
        var released = queue.GetStatus();
        Assert.Equal(1UL, released.PermitsInUse);
        Assert.Equal(0UL, released.CapacityWaiters);
    }

    [Fact]
    public async Task Reset_preserves_current_and_rebases_peak_while_clearing_wait_totals()
    {
        using var queue = CreateQueue(limit: 2);
        using var first = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        using var second = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        var waiting = queue
            .AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Remote)
            .AsTask();
        await first.ReleaseForHandlerStartAsync();
        using var admitted = await waiting.WaitAsync(TimeSpan.FromSeconds(1));
        await second.ReleaseForHandlerStartAsync();

        Assert.Equal(2UL, queue.GetStatus().PeakPermitsInUse);
        Assert.Equal(1UL, queue.GetStatus().CapacityWaitCount);
        queue.ResetMetrics();

        var reset = queue.GetStatus();
        Assert.Equal(1UL, reset.PermitsInUse);
        Assert.Equal(reset.PermitsInUse, reset.PeakPermitsInUse);
        Assert.Equal(0UL, reset.CapacityWaitCount);
        Assert.Equal(TimeSpan.Zero, reset.CapacityWaitDuration);
    }

    [Fact]
    public async Task Waiter_started_before_reset_is_not_attributed_to_the_new_epoch()
    {
        var time = new ManualTimeProvider();
        using var queue = CreateQueue(limit: 1, timeProvider: time);
        using var holder = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Remote
        );
        var oldEpochWaiter = queue
            .AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Remote)
            .AsTask();
        time.Advance(TimeSpan.FromSeconds(5));

        queue.ResetMetrics();
        time.Advance(TimeSpan.FromSeconds(3));
        await holder.ReleaseForHandlerStartAsync();
        using var admitted = await oldEpochWaiter.WaitAsync(TimeSpan.FromSeconds(1));

        var afterOldEpochCompletion = queue.GetStatus();
        Assert.Equal(0UL, afterOldEpochCompletion.CapacityWaitCount);
        Assert.Equal(TimeSpan.Zero, afterOldEpochCompletion.CapacityWaitDuration);

        var currentEpochWaiter = queue
            .AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Remote)
            .AsTask();
        time.Advance(TimeSpan.FromSeconds(2));
        await admitted.ReleaseForHandlerStartAsync();
        using var current = await currentEpochWaiter.WaitAsync(TimeSpan.FromSeconds(1));

        var currentEpoch = queue.GetStatus();
        Assert.Equal(1UL, currentEpoch.CapacityWaitCount);
        Assert.Equal(TimeSpan.FromSeconds(2), currentEpoch.CapacityWaitDuration);
    }

    // A test that parks a receive-flow or clock callback must not park a
    // ThreadPool worker, and the actor it then times against a budget must not
    // wait for one. The test host keeps a worker in its socket loop, so with
    // two effective processors the parked callback leaves no worker for a
    // Task.Run item until ThreadPool starvation injection, which a one-second
    // budget does not cover.
    private static Task RunOnDedicatedThread(Action work) =>
        Task.Factory.StartNew(
            work,
            CancellationToken.None,
            TaskCreationOptions.LongRunning,
            TaskScheduler.Default
        );

    private static Task RunOnDedicatedThread(Func<Task> work) =>
        Task
            .Factory.StartNew(
                work,
                CancellationToken.None,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default
            )
            .Unwrap();

    private static Task<T> RunOnDedicatedThread<T>(Func<Task<T>> work) =>
        Task
            .Factory.StartNew(
                work,
                CancellationToken.None,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default
            )
            .Unwrap();

    private static ZLinkApplicationJobQueue CreateQueue(
        ulong limit,
        TimeProvider? timeProvider = null
    ) =>
        new(
            new ZLinkApplicationJobQueueCapacity(
                ZLinkApplicationJobQueueProfile.Balanced,
                ConfiguredManualMax: limit,
                EffectiveProcessorCount: 8,
                EffectiveMaxQueuedApplicationJobs: limit
            ),
            timeProvider: timeProvider,
            jobMemoryLimitBytes: ApplicationJobQueueTestAccess.MemoryFor(limit)
        );

    private sealed class CountingDisposable : IDisposable
    {
        private int _disposeCount;

        internal int DisposeCount => Volatile.Read(ref _disposeCount);

        public void Dispose() => Interlocked.Increment(ref _disposeCount);
    }

    private sealed class BlockingTimeProvider(
        ManualResetEventSlim entered,
        ManualResetEventSlim resume
    ) : TimeProvider
    {
        private int _armed;

        internal void Arm() => Volatile.Write(ref _armed, 1);

        public override long GetTimestamp()
        {
            if (Interlocked.Exchange(ref _armed, 0) == 1)
            {
                entered.Set();
                if (!resume.Wait(TimeSpan.FromSeconds(5)))
                    throw new TimeoutException("The queue lane was not released.");
            }
            return TimeProvider.System.GetTimestamp();
        }
    }
}

/// <summary>Single permits for tests that stand in for a source or for a waiting job.</summary>
internal static class ApplicationJobQueueTestAccess
{
    /// <summary>The job memory in which this many jobs without a payload fit.</summary>
    internal static ulong MemoryFor(ulong jobs) =>
        jobs * ZLinkApplicationJobQueueLease.FixedMemoryBytes;

    /// <summary>The permit of a waiting job without a payload.</summary>
    internal static ValueTask<ZLinkApplicationJobQueueLease> AcquireAsync(
        this ZLinkApplicationJobQueue queue,
        CancellationToken cancellationToken,
        ZLinkApplicationJobOrigin origin
    ) => queue.AcquireQueuedAsync(0, cancellationToken, origin);

    /// <summary>The permit of a waiting job, when the source may receive now.</summary>
    internal static bool TryAcquire(
        this ZLinkApplicationJobQueue queue,
        out ZLinkApplicationJobQueueLease? lease,
        ZLinkApplicationJobOrigin origin
    )
    {
        lease =
            queue.TryReserveBatch(1, origin) == 0
                ? null
                : new ZLinkApplicationJobQueueLease(queue, origin, 0);
        lease?.MarkQueued();
        return lease is not null;
    }

    /// <summary>The permit of one received record that has not entered an owner queue yet.</summary>
    internal static async ValueTask<ZLinkApplicationJobQueueLease> ReserveOneAsync(
        this ZLinkApplicationJobQueue queue,
        CancellationToken cancellationToken,
        ZLinkApplicationJobOrigin origin
    ) => (await queue.AcquireBatchAsync(1, cancellationToken, origin)).Claim(0)!;
}
