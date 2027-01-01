using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Handlers;
using Zlink.Framework.Runtime.Host;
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
        using var relay = queue.CountHeld(origin, 0);
        Assert.Equal(2UL, queue.GetStatus().PermitsInUse);
        Assert.Equal(1UL, queue.GetStatus().QueuedApplicationJobs);
        Assert.Equal(0, queue.TryReserveBatch(1, origin));
        Assert.Equal(1, queue.TryReserveBatch(1, ZLinkApplicationJobOrigin.Remote));
    }

    [Theory]
    [InlineData((int)ZLinkApplicationJobOrigin.Remote)]
    [InlineData((int)ZLinkApplicationJobOrigin.RemoteWithoutPause)]
    public async Task ReservedPermitDoesNotPauseIdleHost(int origin)
    {
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1)
        );
        using var permit = await queue.ReserveOneAsync(
            CancellationToken.None,
            (ZLinkApplicationJobOrigin)origin
        );
        Assert.Equal(0UL, queue.GetStatus().QueuedApplicationJobs);
        Assert.Equal(
            ZLinkApplicationJobQueuePressureState.Running,
            queue.GetStatus().PressureState
        );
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
                // xunit assertions allocate, and so do async test helpers in a Debug build.
                var acquire = queue.AcquireBatchAsync(
                    1,
                    CancellationToken.None,
                    ZLinkApplicationJobOrigin.Remote
                );
                Assert.True(acquire.IsCompletedSuccessfully);
                var lease = acquire.GetAwaiter().GetResult().Claim(0)!;
                lease.MarkQueued();
                lease.Dispose();
            }
        }
    }

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_lane")]
    internal static extern ref ZLinkStateLane GetQueueLane(ZLinkApplicationJobQueue queue);

    // A granted permit reaches its requester. Once returned, the queue has its place back.
    [Fact]
    public async Task Granted_permit_reaches_its_requester_and_returns_to_the_queue()
    {
        var bound = TimeSpan.FromSeconds(10);
        // Not in a using statement: its Dispose waits for the queue's turns without a bound.
        var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1)
        );
        var lane = GetQueueLane(queue);
        const ZLinkApplicationJobOrigin origin = ZLinkApplicationJobOrigin.RemoteWithoutPause;
        var taken = await queue.ReserveOneAsync(CancellationToken.None, origin);
        using var close = new CancellationTokenSource();

        // Each step waits in the queue behind the one before it.
        var beforeRequest = await HoldAsync();
        var request = Run(() =>
            queue.AcquireBatchAsync(1, close.Token, origin).AsTask().GetAwaiter().GetResult()
        );
        await QueuedAsync(1);
        var beforeGrant = HoldAsync();
        await QueuedAsync(2);
        beforeRequest.TrySetResult();
        var held = await beforeGrant.WaitAsync(bound);
        // Wait for the request's cancellation-registration turn to queue behind beforeGrant;
        // the waiter is now registered so taken.Dispose() must enter the lane.
        await QueuedAsync(1);
        var grant = Run(() =>
        {
            taken.Dispose();
            return true;
        });
        await QueuedAsync(2);
        var cancel = Run(() =>
        {
            close.Cancel();
            return true;
        });
        await QueuedAsync(3);
        held.TrySetResult();

        (await request.WaitAsync(bound)).Dispose();
        await grant.WaitAsync(bound);
        await cancel.WaitAsync(bound);
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
        Assert.Equal(0UL, queue.GetStatus().CapacityWaiters);
        queue.Dispose();

        static Task<T> Run<T>(Func<T> work) =>
            Task.Factory.StartNew(work, TaskCreationOptions.LongRunning);

        async Task QueuedAsync(int turns)
        {
            using var guard = new CancellationTokenSource(bound);
            while (lane.QueuedWorkCount != turns)
                await Task.Delay(1, guard.Token);
        }

        // Ends when the turn has begun. The turn ends with the returned completion.
        Task<TaskCompletionSource> HoldAsync()
        {
            var begun = new TaskCompletionSource<TaskCompletionSource>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var end = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _ = lane.RunAsync(
                    (Func<ValueTask>)(
                        () =>
                        {
                            begun.SetResult(end);
                            return new ValueTask(end.Task);
                        }
                    )
                )
                .AsTask();
            return begun.Task;
        }
    }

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
            Assert.Equal(1, queue.TryReserveBatch(1, ZLinkApplicationJobOrigin.RemoteWithoutPause));
            queue.ReleaseReserved(1, ZLinkApplicationJobOrigin.RemoteWithoutPause);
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
                    ZLinkApplicationJobOrigin.RemoteWithoutPause,
                    0
                );
            },
            iterations,
            beforeWindow: _ =>
                Assert.Equal(
                    iterations,
                    queue.TryReserveBatch(iterations, ZLinkApplicationJobOrigin.RemoteWithoutPause)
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
                // Assert.Equal allocates.
                Assert.True(
                    queue.TryReserveBatch(1, ZLinkApplicationJobOrigin.RemoteWithoutPause) == 1
                );
                return new ZLinkApplicationJobQueueLease(
                    queue,
                    ZLinkApplicationJobOrigin.RemoteWithoutPause,
                    0
                );
            }
            var reservation = queue
                .AcquireBatchAsync(
                    1,
                    cancellationToken,
                    ZLinkApplicationJobOrigin.RemoteWithoutPause
                )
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
        claimed.Dispose();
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
            ZLinkApplicationJobOrigin.RemoteWithoutPause,
            0
        );
        reservation.ReserveAvailable(64);
        Assert.Equal(10UL, queue.GetStatus().ReservedSupplyPermits);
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
            ZLinkApplicationJobOrigin.Local
        );
        var secondTask = queue
            .AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Local)
            .AsTask();
        var thirdTask = queue
            .AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Local)
            .AsTask();

        Assert.False(secondTask.IsCompleted);
        Assert.False(thirdTask.IsCompleted);
        Assert.Equal(1UL, queue.GetStatus().PermitsInUse);
        Assert.Equal(2UL, queue.GetStatus().CapacityWaiters);

        first.Dispose();
        using var second = await secondTask.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.False(thirdTask.IsCompleted);
        Assert.Equal(1UL, queue.GetStatus().PermitsInUse);

        second.Dispose();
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
                await queue.AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Local)
            );

        Assert.Equal([ReceiveFlowState.Running, ReceiveFlowState.Paused], applied);
        Assert.Equal(ZLinkApplicationJobQueuePressureState.Paused, queue.GetStatus().PressureState);
        Assert.Equal(0UL, queue.GetStatus().ReservedSupplyPermits);
        Assert.Equal(8UL, queue.GetStatus().QueuedApplicationJobs);

        leases[0].Dispose();
        Assert.Equal(ZLinkApplicationJobQueuePressureState.Paused, queue.GetStatus().PressureState);
        Assert.Equal(2, applied.Count);
        leases[1].Dispose();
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
            ZLinkApplicationJobOrigin.Local
        );
        holder.MarkQueued();
        var waiting = queue
            .AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Local)
            .AsTask();

        Assert.False(waiting.IsCompleted);
        Assert.Equal([ReceiveFlowState.Running, ReceiveFlowState.Paused], applied);
        holder.Dispose();
        using var admitted = await waiting.WaitAsync(TimeSpan.FromSeconds(1));
        Assert.Equal(ZLinkApplicationJobQueuePressureState.Paused, queue.GetStatus().PressureState);
        Assert.Equal(2, applied.Count);

        admitted.Dispose();
        Assert.Equal(ReceiveFlowState.Running, applied[^1]);
        Assert.Equal(3, applied.Count);
    }

    [Fact]
    public async Task Paused_registration_is_absolute_and_duplicate_identity_is_applied_once()
    {
        using var queue = CreateQueue(limit: 1);
        using var lease = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Local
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
        lease.Dispose();
        Assert.Equal([ReceiveFlowState.Paused, ReceiveFlowState.Running], applied);
        await duplicate.DisposeAsync();
        using var unregisteredLease = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Local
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
            ZLinkApplicationJobOrigin.Local
        );
        blockPause = true;
        var secondTask = RunOnDedicatedThread(async () =>
            await queue.AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Local)
        );

        Assert.True(pauseEntered.Wait(TimeSpan.FromSeconds(1)));
        // The flow that changes the state back finds the socket taken and leaves. Only
        // the flow that holds the socket is left to apply the new state.
        await RunOnDedicatedThread(first.Dispose).WaitAsync(TimeSpan.FromSeconds(1));
        Assert.Equal(
            ZLinkApplicationJobQueuePressureState.Running,
            queue.GetStatus().PressureState
        );
        releasePause.Set();

        using var second = await secondTask.WaitAsync(TimeSpan.FromSeconds(1));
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
            ZLinkApplicationJobOrigin.Local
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
            ZLinkApplicationJobOrigin.Local
        );
        Assert.Equal([ReceiveFlowState.Running, ReceiveFlowState.Paused], applied);

        queue.Dispose();
        lease.Dispose();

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
            await queue.AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Local)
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
            await queue.AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Local)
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
            ZLinkApplicationJobOrigin.Local
        );
        using var second = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Local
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
        first.Dispose();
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
            ZLinkApplicationJobOrigin.Local
        );
        using var oldestCancellation = new CancellationTokenSource();
        var oldest = queue
            .AcquireAsync(oldestCancellation.Token, ZLinkApplicationJobOrigin.Local)
            .AsTask();
        var next = queue
            .AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Local)
            .AsTask();

        oldestCancellation.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => oldest);
        holder.Dispose();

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
            ZLinkApplicationJobOrigin.Local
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
        Assert.Equal(
            ZLinkApplicationJobQueuePressureState.Running,
            queue.GetStatus().PressureState
        );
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
    public async Task Handler_start_release_returns_after_its_lane_turn()
    {
        using var entered = new ManualResetEventSlim();
        using var resume = new ManualResetEventSlim();
        var time = new BlockingTimeProvider(entered, resume);
        using var queue = CreateQueue(limit: 1, time);
        using var lease = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Local
        );
        time.Arm();
        var waiting = RunOnDedicatedThread(async () =>
            await queue.AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Local)
        );

        try
        {
            Assert.True(entered.Wait(TimeSpan.FromSeconds(2)));
            // The handler starts after this returns, so the permit is back by then.
            var release = RunOnDedicatedThread(lease.Dispose);
            Assert.False(lease.IsReleased);
            resume.Set();
            await release.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.True(lease.IsReleased);

            using var admitted = await waiting.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(1UL, queue.GetStatus().PermitsInUse);
        }
        finally
        {
            resume.Set();
        }
    }

    [Fact]
    public async Task Release_bypasses_lane_when_no_waiters_and_pressure_is_running()
    {
        using var queue = CreateQueue(limit: 16);
        foreach (
            var origin in new[]
            {
                ZLinkApplicationJobOrigin.Remote,
                ZLinkApplicationJobOrigin.Local,
                ZLinkApplicationJobOrigin.RemoteWithoutPause,
            }
        )
        {
            using var lease = await queue.AcquireAsync(CancellationToken.None, origin);
            lease.Dispose();
        }

        Assert.Equal(0L, queue.ReleaseSlowPathCount);
        var status = queue.GetStatus();
        Assert.Equal(0UL, status.PermitsInUse);
        Assert.Equal(0UL, status.QueuedApplicationJobs);
        Assert.Equal(0UL, status.ReservedSupplyPermits);
        Assert.Equal(0UL, queue.JobMemoryBytes);
    }

    [Fact]
    public async Task Release_enters_lane_while_paused_without_waiters_and_returns_to_fast_path_after_resume()
    {
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 10, 1, 10, 80, 60)
        );
        var leases = new List<ZLinkApplicationJobQueueLease>(8);
        for (var i = 0; i < 8; i++)
            leases.Add(
                await queue.AcquireAsync(
                    CancellationToken.None,
                    ZLinkApplicationJobOrigin.RemoteWithoutPause
                )
            );

        Assert.Equal(ZLinkApplicationJobQueuePressureState.Paused, queue.GetStatus().PressureState);
        Assert.Equal(0UL, queue.GetStatus().CapacityWaiters);

        // Releasing down to ResumePermitCount (6) must enter the lane even with 0 waiters.
        leases[0].Dispose(); // 7 (still Paused)
        Assert.Equal(ZLinkApplicationJobQueuePressureState.Paused, queue.GetStatus().PressureState);
        leases[1].Dispose(); // 6 (transitions Paused -> Running)
        Assert.Equal(
            ZLinkApplicationJobQueuePressureState.Running,
            queue.GetStatus().PressureState
        );
        Assert.Equal(1UL, queue.GetPressureMetrics().RunningTransitionCount);
        var slowAfterResume = queue.ReleaseSlowPathCount;
        Assert.Equal(2L, slowAfterResume);

        // Once back in Running with no waiters, remaining releases bypass the lane.
        for (var i = 2; i < leases.Count; i++)
            leases[i].Dispose();
        Assert.Equal(slowAfterResume, queue.ReleaseSlowPathCount);
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
        Assert.Equal(0UL, queue.JobMemoryBytes);
    }

    [Fact]
    public void MarkQueued_and_concurrent_release_order_variants_keep_counts_exact_and_non_negative()
    {
        // Variant A: Release claims Reserved -> Released before MarkQueued transitions state.
        using (var queue = CreateQueue(limit: 4))
        {
            var reservation = new ZLinkApplicationJobQueueReservation(
                queue,
                ZLinkApplicationJobOrigin.RemoteWithoutPause,
                queue.TryReserveBatch(1, ZLinkApplicationJobOrigin.RemoteWithoutPause)
            );
            var lease = reservation.Claim(128)!;
            queue.OnBeforeMarkQueuedTransitionForTesting = () => lease.Dispose();
            lease.MarkQueued();
            queue.OnBeforeMarkQueuedTransitionForTesting = null;

            var status = queue.GetStatus();
            Assert.Equal(0UL, status.ReservedSupplyPermits);
            Assert.Equal(0UL, status.QueuedApplicationJobs);
            Assert.Equal(0UL, status.PermitsInUse);
            Assert.Equal(0UL, queue.JobMemoryBytes);
        }

        // Variant B: MarkQueued transitions Reserved -> Queued, then Release runs before ReturnReservedOnLane.
        using (var queue = CreateQueue(limit: 4))
        {
            var reservation = new ZLinkApplicationJobQueueReservation(
                queue,
                ZLinkApplicationJobOrigin.RemoteWithoutPause,
                queue.TryReserveBatch(1, ZLinkApplicationJobOrigin.RemoteWithoutPause)
            );
            var lease = reservation.Claim(128)!;
            queue.OnAfterMarkQueuedTransitionForTesting = () => lease.Dispose();
            lease.MarkQueued();
            queue.OnAfterMarkQueuedTransitionForTesting = null;

            var status = queue.GetStatus();
            Assert.Equal(0UL, status.ReservedSupplyPermits);
            Assert.Equal(0UL, status.QueuedApplicationJobs);
            Assert.Equal(0UL, status.PermitsInUse);
            Assert.Equal(0UL, queue.JobMemoryBytes);
        }
    }

    [Fact]
    public async Task Double_release_and_dispose_race_keep_counts_exact()
    {
        // Double release (sequential + parallel) must subtract at most once.
        using (var queue = CreateQueue(limit: 8))
        {
            var first = await queue.AcquireAsync(
                CancellationToken.None,
                ZLinkApplicationJobOrigin.RemoteWithoutPause
            );
            var second = await queue.AcquireAsync(
                CancellationToken.None,
                ZLinkApplicationJobOrigin.RemoteWithoutPause
            );
            Parallel.For(0, 8, _ => first.Dispose());
            first.Dispose();

            var mid = queue.GetStatus();
            Assert.Equal(1UL, mid.QueuedApplicationJobs);
            Assert.Equal(1UL, mid.PermitsInUse);
            Assert.Equal(ZLinkApplicationJobQueueLease.FixedMemoryBytes, queue.JobMemoryBytes);

            second.Dispose();
            Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
            Assert.Equal(0UL, queue.JobMemoryBytes);
        }

        // Concurrent Release + queue.Dispose() must never throw or leave non-zero permits.
        for (var round = 0; round < 32; round++)
        {
            var queue = CreateQueue(limit: 16);
            var leases = new ZLinkApplicationJobQueueLease[8];
            for (var i = 0; i < leases.Length; i++)
                leases[i] = await queue.AcquireAsync(
                    CancellationToken.None,
                    ZLinkApplicationJobOrigin.RemoteWithoutPause
                );

            using var start = new ManualResetEventSlim();
            var disposeTask = Task.Run(() =>
            {
                start.Wait();
                queue.Dispose();
            });
            var releaseTask = Task.Run(() =>
            {
                start.Wait();
                Parallel.ForEach(leases, static l => l.Dispose());
            });
            start.Set();
            await Task.WhenAll(disposeTask, releaseTask);

            var status = queue.GetStatus();
            Assert.Equal(0UL, status.PermitsInUse);
            Assert.Equal(0UL, status.CapacityWaiters);
            Assert.Equal(0UL, queue.JobMemoryBytes);
        }
    }

    [Fact]
    public async Task Concurrent_fast_release_and_waiter_registration_never_lose_wakeup()
    {
        using var queue = CreateQueue(limit: 1);
        for (var iter = 0; iter < 100; iter++)
        {
            var held = await queue.AcquireAsync(
                CancellationToken.None,
                ZLinkApplicationJobOrigin.RemoteWithoutPause
            );
            using var go = new ManualResetEventSlim();
            var acquireTask = Task.Run(async () =>
            {
                go.Wait();
                return await queue.AcquireAsync(
                    CancellationToken.None,
                    ZLinkApplicationJobOrigin.RemoteWithoutPause
                );
            });
            var releaseTask = Task.Run(() =>
            {
                go.Wait();
                held.Dispose();
            });
            go.Set();

            var next = await acquireTask.WaitAsync(TimeSpan.FromSeconds(30));
            await releaseTask.WaitAsync(TimeSpan.FromSeconds(30));
            next.Dispose();
        }

        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
        Assert.Equal(0UL, queue.GetStatus().CapacityWaiters);
        Assert.Equal(0UL, queue.JobMemoryBytes);
    }

    [Fact]
    public void Packed_queued_state_bits_cover_memory_bounded_job_count()
    {
        var maxJobsByMemory =
            ZLinkApplicationJobQueueCapacityResolver.MaximumJobMemoryBytes
            / ZLinkApplicationJobQueueLease.FixedMemoryBytes;
        Assert.True(
            maxJobsByMemory < (ulong)ZLinkApplicationJobQueue.QueuedCountMask,
            $"Memory-bounded job count ({maxJobsByMemory}) must fit within {ZLinkApplicationJobQueue.QueuedCountBits} bits."
        );
        Assert.Equal(0UL, ZLinkApplicationJobQueueLease.FixedMemoryBytes % 2UL);
        var maxHalfBytes = (1UL << (64 - ZLinkApplicationJobQueue.QueuedCountBits)) - 1UL;
        Assert.True(
            (ZLinkApplicationJobQueueCapacityResolver.MaximumJobMemoryBytes >> 1) <= maxHalfBytes
        );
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
                ZLinkApplicationJobOrigin.Local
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
            ZLinkApplicationJobOrigin.Local
        );
        using var scope = ZLinkApplicationJobQueueInvocation.Enter(lease);

        ZLinkApplicationJobQueueInvocation.EnsureQueuedPermit();
        Assert.Equal(1UL, queue.GetStatus().QueuedApplicationJobs);
        ZLinkApplicationJobQueueInvocation.ReleaseForHandlerStart();
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);

        ZLinkApplicationJobQueueInvocation.EnsureQueuedPermit();
        Assert.Equal(1UL, queue.GetStatus().QueuedApplicationJobs);
        Assert.Equal(1UL, queue.GetStatus().PermitsInUse);
        ZLinkApplicationJobQueueInvocation.ReleaseForHandlerStart();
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
                ZLinkApplicationJobOrigin.Local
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
            .AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Local)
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
            ZLinkApplicationJobOrigin.Local
        );
        using var second = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.Local
        );
        var waiting = queue
            .AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Local)
            .AsTask();
        first.Dispose();
        using var admitted = await waiting.WaitAsync(TimeSpan.FromSeconds(1));
        second.Dispose();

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
            ZLinkApplicationJobOrigin.Local
        );
        var oldEpochWaiter = queue
            .AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Local)
            .AsTask();
        time.Advance(TimeSpan.FromSeconds(5));

        queue.ResetMetrics();
        time.Advance(TimeSpan.FromSeconds(3));
        holder.Dispose();
        using var admitted = await oldEpochWaiter.WaitAsync(TimeSpan.FromSeconds(1));

        var afterOldEpochCompletion = queue.GetStatus();
        Assert.Equal(0UL, afterOldEpochCompletion.CapacityWaitCount);
        Assert.Equal(TimeSpan.Zero, afterOldEpochCompletion.CapacityWaitDuration);

        var currentEpochWaiter = queue
            .AcquireAsync(CancellationToken.None, ZLinkApplicationJobOrigin.Local)
            .AsTask();
        time.Advance(TimeSpan.FromSeconds(2));
        admitted.Dispose();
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

/// <summary>Who may receive, in which order, and what the sockets hear (spec 04 §3, §6).</summary>
public sealed class ReceivePermitRuleTests
{
    private const ZLinkApplicationJobOrigin Stream = ZLinkApplicationJobOrigin.RemoteWithoutPause;
    private const ZLinkApplicationJobOrigin Route = ZLinkApplicationJobOrigin.Remote;
    private const ZLinkApplicationJobOrigin Local = ZLinkApplicationJobOrigin.Local;
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(0UL, 512UL * 1024 * 1024)] // Core knows no limit.
    [InlineData(1UL, 1UL)]
    [InlineData(39UL, 1UL)]
    [InlineData(40UL, 2UL)]
    [InlineData(1024UL * 1024 * 1024, 53687091UL)]
    [InlineData(20UL * 512 * 1024 * 1024 - 1, 512UL * 1024 * 1024 - 1)]
    [InlineData(20UL * 512 * 1024 * 1024, 512UL * 1024 * 1024)]
    [InlineData(ulong.MaxValue, 512UL * 1024 * 1024)]
    public void Job_memory_limit_is_five_percent_of_the_core_limit_up_to_512_MiB(
        ulong coreLimit,
        ulong expected
    ) =>
        Assert.Equal(
            expected,
            ZLinkApplicationJobQueueCapacityResolver.ResolveJobMemoryLimit(coreLimit)
        );

    [Theory]
    [InlineData(100UL * 1024 * 1024, 5UL * 1024 * 1024)]
    [InlineData(1024UL * 1024 * 1024 * 1024, 512UL * 1024 * 1024)]
    public async Task Host_takes_its_job_memory_limit_from_the_core_at_startup(
        ulong coreLimit,
        ulong expected
    )
    {
        var services = new ServiceCollection();
        services.AddZLinkFramework(options =>
            options.ConfigureInboundDispatch().CoreHwmMemoryLimitBytes = coreLimit
        );
        await using var host = services.BuildServiceProvider();
        var runtime = host.GetRequiredService<ZLinkFrameworkRuntime>();
        await runtime.StartAsync(CancellationToken.None);
        var state = await runtime.EnsureStartedStateAsync(CancellationToken.None);
        Assert.Equal(expected, state.ApplicationJobQueue.JobMemoryLimitBytes);
    }

    [Theory]
    [InlineData((int)Stream)]
    [InlineData((int)Route)]
    [InlineData((int)Local)]
    public async Task Job_memory_counts_each_job_until_it_ends_once(int source)
    {
        var origin = (ZLinkApplicationJobOrigin)source;
        using var queue = CreateQueue(8);
        using var empty = await ReceiveAsync(queue, origin, 0);
        Assert.Equal(4096UL, queue.JobMemoryBytes);
        using var large = await ReceiveAsync(queue, origin, 1_000_000);
        // The other job of the same record holds the same payload and counts it again.
        using var child = queue.CountHeld(origin, 1_000_000);
        Assert.Equal(4096UL + 2 * (4096UL + 2_000_000), queue.JobMemoryBytes);

        using (ZLinkApplicationJobQueueInvocation.Enter(large))
            ZLinkApplicationJobQueueInvocation.ReleaseForHandlerStart();
        large.Dispose();
        Assert.Equal(4096UL + 4096UL + 2_000_000, queue.JobMemoryBytes);
        // These two end before a callback.
        child.Dispose();
        child.Dispose();
        empty.Dispose();
        Assert.Equal(0UL, queue.JobMemoryBytes);
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
    }

    [Theory]
    [InlineData(0L, 4)]
    [InlineData(1_000_000L, 1)]
    public async Task Full_job_memory_stops_every_source_and_room_starts_them_at_once(
        long payloadBytes,
        int jobs
    )
    {
        using var queue = CreateQueue(1000, (ulong)jobs * (4096 + 2 * (ulong)payloadBytes));
        var held = new List<ZLinkApplicationJobQueueLease>();
        for (var index = 0; index < jobs; index++)
        {
            Assert.Equal(1, queue.TryReserveBatch(1, Route));
            held.Add(queue.CountHeld(Route, payloadBytes));
        }
        Assert.Equal(0, queue.TryReserveBatch(64, Route));
        Assert.Equal(0, queue.TryReserveBatch(64, Stream));
        var waiting = new[] { Stream, Route, Local }
            .Select(origin => queue.AcquireAsync(CancellationToken.None, origin).AsTask())
            .ToArray();
        Assert.Equal(3UL, queue.GetStatus().CapacityWaiters);

        // One started handler is enough: there is no second, lower threshold.
        held[0].Dispose();
        Assert.Equal(0UL, queue.GetStatus().CapacityWaiters);
        foreach (var lease in await Task.WhenAll(waiting).WaitAsync(Bound))
            lease.Dispose();
        foreach (var lease in held)
            lease.Dispose();
        Assert.Equal(0UL, queue.JobMemoryBytes);
    }

    // The remaining bytes do not decide how many permits a rotation gets.
    [Fact]
    public void One_free_byte_admits_a_whole_receive_rotation()
    {
        using var queue = CreateQueue(1000, 4097);
        using var held = queue.CountHeld(Route, 0);
        Assert.Equal(64, queue.TryReserveBatch(64, Route));
        Assert.Equal(64, queue.TryReserveBatch(64, Stream));
        queue.ReleaseReserved(64, Stream);
    }

    // The metric's reserved value, and with it in_use and peak, leaves out what the other
    // sources reserve. Their receives change no counter for it.
    [Fact]
    public void Only_sources_without_pause_report_reserved_permits()
    {
        using var queue = CreateQueue(8);
        Assert.Equal(64, queue.TryReserveBatch(64, Route));
        var routed = queue.GetStatus();
        Assert.Equal(0UL, routed.ReservedSupplyPermits);
        Assert.Equal(0UL, routed.PermitsInUse);
        Assert.Equal(0UL, routed.PeakPermitsInUse);

        Assert.Equal(3, queue.TryReserveBatch(3, Stream));
        using var job = queue.CountHeld(Route, 0);
        var both = queue.GetStatus();
        Assert.Equal(3UL, both.ReservedSupplyPermits);
        Assert.Equal(1UL, both.QueuedApplicationJobs);
        Assert.Equal(4UL, both.PermitsInUse);
        Assert.Equal(4UL, both.PeakPermitsInUse);
        queue.ReleaseReserved(3, Stream);
        Assert.Equal(1UL, queue.GetStatus().PermitsInUse);
        Assert.Equal(4UL, queue.GetStatus().PeakPermitsInUse);
    }

    [Fact]
    public async Task Concurrent_unpausable_release_and_reserve_never_overshoots_peak_permits()
    {
        const int limit = 7;
        using var queue = CreateQueue(limit);
        var heldBatch = await queue.AcquireBatchAsync(
            limit - 1,
            CancellationToken.None,
            ZLinkApplicationJobOrigin.RemoteWithoutPause
        );
        Assert.Equal(limit - 1, heldBatch.Count);
        var l1 = await queue.AcquireAsync(
            CancellationToken.None,
            ZLinkApplicationJobOrigin.RemoteWithoutPause
        );
        l1.MarkQueued();

        using var betweenSteps = new ManualResetEventSlim();
        using var resumeRelease = new ManualResetEventSlim();
        var fired = 0;
        queue.OnBetweenSubtractQueuedStepsForTesting = () =>
        {
            if (Interlocked.Exchange(ref fired, 1) == 0)
            {
                betweenSteps.Set();
                Assert.True(resumeRelease.Wait(TimeSpan.FromSeconds(30)));
            }
        };

        var releaseTask = Task.Run(() => l1.Dispose());
        Assert.True(betweenSteps.Wait(TimeSpan.FromSeconds(30)));

        var reserveTask = queue
            .AcquireBatchAsync(
                1,
                CancellationToken.None,
                ZLinkApplicationJobOrigin.RemoteWithoutPause
            )
            .AsTask();
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
        while (!reserveTask.IsCompleted && queue.GetStatus().CapacityWaiters == 0)
        {
            Assert.True(DateTime.UtcNow < deadline, "Timed out waiting for concurrent reserve.");
            await Task.Delay(5);
        }

        resumeRelease.Set();
        await releaseTask.WaitAsync(TimeSpan.FromSeconds(30));
        var reserved = await reserveTask.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.Equal(1, reserved.Count);
        Assert.InRange(queue.GetStatus().PeakPermitsInUse, 1UL, (ulong)limit);

        queue.ReleaseReserved(reserved.Count, ZLinkApplicationJobOrigin.RemoteWithoutPause);
        queue.ReleaseReserved(heldBatch.Count, ZLinkApplicationJobOrigin.RemoteWithoutPause);
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
    }

    [Fact]
    public async Task Sources_without_pause_never_reserve_more_than_the_limit_together()
    {
        const int limit = 7;
        using var queue = CreateQueue(limit);
        var inUse = 0;
        var peak = 0;
        var received = 0;
        await Task.WhenAll(
                Enumerable
                    .Range(0, 3)
                    .Select(_ =>
                        Task.Factory.StartNew(Source, TaskCreationOptions.LongRunning).Unwrap()
                    )
            )
            .WaitAsync(Bound);
        Assert.Equal(3 * 2000, received);
        Assert.InRange(peak, 2, limit);
        Assert.InRange(queue.GetStatus().PeakPermitsInUse, 2UL, (ulong)limit);
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);

        async Task Source()
        {
            for (var rotation = 0; rotation < 2000; rotation++)
            {
                var reservation = await queue.AcquireBatchAsync(64, CancellationToken.None, Stream);
                var count = reservation.Count;
                var now = Interlocked.Add(ref inUse, count);
                for (var seen = peak; now > seen; seen = peak)
                    Interlocked.CompareExchange(ref peak, now, seen);
                var job = reservation.Claim(1)!;
                job.MarkQueued();
                Interlocked.Increment(ref received);
                // Give the count back before the queue can hand it to another source.
                Interlocked.Add(ref inUse, -count);
                reservation.Dispose();
                job.Dispose();
            }
        }
    }

    [Fact]
    public async Task Jobs_of_other_sources_neither_stop_a_stream_nor_are_stopped_by_it()
    {
        using var queue = CreateQueue(2);
        var routed = Enumerable.Range(0, 20).Select(_ => queue.CountHeld(Route, 1)).ToArray();
        var first = await ReceiveAsync(queue, Stream, 1);
        var second = await ReceiveAsync(queue, Stream, 1);
        Assert.Equal(0, queue.TryReserveBatch(1, Stream));
        Assert.Equal(64, queue.TryReserveBatch(64, Route));
        using var local = await queue.AcquireLocalAsync(1, CancellationToken.None);
        first.Dispose();
        Assert.Equal(1, queue.TryReserveBatch(64, Stream));
        queue.ReleaseReserved(1, Stream);
        second.Dispose();
        foreach (var lease in routed)
            lease.Dispose();
    }

    [Fact]
    public async Task A_waiter_without_room_keeps_its_place_and_holds_nobody_back()
    {
        using var queue = CreateQueue(1, 2 * 4096);
        var counted = await ReceiveAsync(queue, Stream, 0);
        var memory = queue.CountHeld(Route, 0);
        var firstStream = queue.AcquireAsync(CancellationToken.None, Stream).AsTask();
        var route = queue.AcquireAsync(CancellationToken.None, Route).AsTask();
        var secondStream = queue.AcquireAsync(CancellationToken.None, Stream).AsTask();
        Assert.Equal(3UL, queue.GetStatus().CapacityWaiters);

        // The stream in front still finds the count taken, and the route behind it goes.
        memory.Dispose();
        (await route.WaitAsync(Bound)).Dispose();
        Assert.False(firstStream.IsCompleted);
        Assert.Equal(2UL, queue.GetStatus().CapacityWaiters);

        // The count goes to the stream that waited longest.
        counted.Dispose();
        var first = await firstStream.WaitAsync(Bound);
        Assert.False(secondStream.IsCompleted);
        first.Dispose();
        (await secondStream.WaitAsync(Bound)).Dispose();
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
    }

    [Fact]
    public async Task One_return_grants_every_waiter_that_has_room_from_the_oldest()
    {
        using var queue = CreateQueue(1, 4096);
        var counted = await ReceiveAsync(queue, Stream, 0);
        var memory = queue.CountHeld(Route, 0);
        var firstStream = queue.AcquireAsync(CancellationToken.None, Stream).AsTask();
        var route = queue.AcquireAsync(CancellationToken.None, Route).AsTask();
        var secondStream = queue.AcquireAsync(CancellationToken.None, Stream).AsTask();
        Assert.Equal(3UL, queue.GetStatus().CapacityWaiters);

        // Memory is still full after the first release, so only the count has room.
        counted.Dispose();
        Assert.Equal(3UL, queue.GetStatus().CapacityWaiters);
        // Now both have room for the oldest waiter and for the route behind it. The
        // second stream finds the count taken.
        memory.Dispose();
        using var first = await firstStream.WaitAsync(Bound);
        using var routed = await route.WaitAsync(Bound);
        Assert.False(secondStream.IsCompleted);
        Assert.Equal(1UL, queue.GetStatus().CapacityWaiters);
        routed.Dispose();
        Assert.False(secondStream.IsCompleted);
        first.Dispose();
        (await secondStream.WaitAsync(Bound)).Dispose();
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_later_route_passes_a_stream_that_waits_for_the_count(bool cancelFirst)
    {
        using var queue = CreateQueue(1);
        var counted = await ReceiveAsync(queue, Stream, 0);
        using var close = new CancellationTokenSource();
        var first = queue.AcquireAsync(close.Token, Stream).AsTask();
        var next = queue.AcquireAsync(CancellationToken.None, Stream).AsTask();
        // A new request finds memory, which neither waiter could use.
        Assert.Equal(64, queue.TryReserveBatch(64, Route));
        Assert.Equal(2UL, queue.GetStatus().CapacityWaiters);
        if (cancelFirst)
        {
            close.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first);
            counted.Dispose();
        }
        else
        {
            counted.Dispose();
            var oldest = await first.WaitAsync(Bound);
            Assert.False(next.IsCompleted);
            oldest.Dispose();
        }
        (await next.WaitAsync(Bound)).Dispose();
        Assert.Equal(0UL, queue.GetStatus().CapacityWaiters);
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_last_place_returns_when_its_source_receives_nothing(bool memoryFull)
    {
        using var queue = CreateQueue(1, 4096);
        var rotation = await queue.AcquireBatchAsync(64, CancellationToken.None, Stream);
        Assert.Equal(1, rotation.Count);
        var other = queue.AcquireAsync(CancellationToken.None, Stream).AsTask();
        var full = memoryFull ? queue.CountHeld(Route, 0) : null;
        Assert.False(other.IsCompleted);
        rotation.Dispose();
        Assert.Equal(memoryFull ? 1UL : 0UL, queue.GetStatus().CapacityWaiters);
        full?.Dispose();
        (await other.WaitAsync(Bound)).Dispose();
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
    }

    [Theory]
    [InlineData((int)Stream)]
    [InlineData((int)Route)]
    [InlineData((int)Local)]
    public void Work_in_memory_never_waits_and_counts_where_its_record_came_from(int source)
    {
        var origin = (ZLinkApplicationJobOrigin)source;
        using (var full = CreateQueue(1, 4096))
        using (full.CountHeld(origin, 0))
        {
            Assert.Equal(0, full.TryReserveBatch(1, Route));
            using var held = full.CountHeld(origin, 10);
            Assert.Equal(2UL, full.GetStatus().QueuedApplicationJobs);
            Assert.Equal(4096UL + 4096 + 20, full.JobMemoryBytes);
            Assert.Equal(0UL, full.GetStatus().CapacityWaiters);
        }

        // Only a record that a source without PAUSED received takes one of its places.
        using var counted = CreateQueue(1);
        using var job = counted.CountHeld(origin, 0);
        Assert.Equal(origin == Stream ? 0 : 1, counted.TryReserveBatch(1, Stream));
    }

    // §6: the flow that changes the state tells the sockets itself, also when another flow
    // holds the queue at that moment. No pool thread or timer has to run for it.
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task The_flow_that_changes_the_state_applies_it(bool contended)
    {
        using var entered = new ManualResetEventSlim();
        using var resume = new ManualResetEventSlim();
        var time = new ParkingTimeProvider(entered, resume);
        using var queue = CreateQueue(1, timeProvider: time);
        var applied = new List<(ReceiveFlowState State, int Thread)>();
        await using var registration = queue.RegisterReceiveFlowSocket(
            new object(),
            state =>
            {
                lock (applied)
                    applied.Add((state, Environment.CurrentManagedThreadId));
            }
        );
        var taken = queue.TryReserveBatch(1, Stream);
        Assert.Equal(1, taken);
        var job = new ZLinkApplicationJobQueueLease(queue, Stream, 0);
        var lane = ApplicationJobQueueContractTests.GetQueueLane(queue);
        var holders = new List<Task<ZLinkApplicationJobQueueReservation>>();
        foreach (var change in new Action[] { job.MarkQueued, job.Dispose })
        {
            if (contended)
            {
                // A new waiter reads the clock inside its queue turn and parks there.
                entered.Reset();
                resume.Reset();
                time.Arm();
                holders.Add(
                    Task.Factory.StartNew(
                            () =>
                                queue.AcquireBatchAsync(1, CancellationToken.None, Stream).AsTask(),
                            TaskCreationOptions.LongRunning
                        )
                        .Unwrap()
                );
                Assert.True(entered.Wait(Bound));
            }
            var thread = 0;
            var flow = new Thread(() =>
            {
                thread = Environment.CurrentManagedThreadId;
                change();
            });
            flow.Start();
            if (contended)
            {
                // The change waits behind the turn that is parked.
                Assert.True(SpinWait.SpinUntil(() => lane.QueuedWorkCount == 1, Bound));
                resume.Set();
            }
            Assert.True(flow.Join(Bound));
            lock (applied)
                Assert.Equal(thread, applied[^1].Thread);
        }
        // The job's place goes to the first of them, and from it to the second.
        foreach (var holder in holders)
            (await holder.WaitAsync(Bound)).Dispose();
        Assert.Equal(0UL, queue.GetStatus().PermitsInUse);
        Assert.Equal(0UL, queue.GetStatus().CapacityWaiters);
        lock (applied)
            Assert.Equal(
                [ReceiveFlowState.Running, ReceiveFlowState.Paused, ReceiveFlowState.Running],
                applied.Select(static entry => entry.State)
            );
    }

    [Fact]
    public async Task Overlapping_changes_and_new_sockets_end_with_the_current_state()
    {
        using var queue = CreateQueue(1);
        var sockets = new System.Collections.Concurrent.ConcurrentBag<StrongBox<int>>();
        var registrations = new System.Collections.Concurrent.ConcurrentBag<IAsyncDisposable>();
        for (var round = 0; round < 60; round++)
        {
            ZLinkApplicationJobQueueLease? last = null;
            using var start = new Barrier(3);
            var jobs = Enumerable
                .Range(0, 2)
                .Select(flow =>
                    Task.Factory.StartNew(
                        () =>
                        {
                            start.SignalAndWait();
                            for (var index = 0; index < 20; index++)
                                queue.CountHeld(Route, 0).Dispose();
                            if (flow == 0 && round % 2 == 0)
                                last = queue.CountHeld(Route, 0);
                        },
                        TaskCreationOptions.LongRunning
                    )
                )
                .Append(
                    Task.Factory.StartNew(
                        () =>
                        {
                            start.SignalAndWait();
                            var socket = new StrongBox<int>(-1);
                            sockets.Add(socket);
                            registrations.Add(
                                queue.RegisterReceiveFlowSocket(
                                    socket,
                                    state => Volatile.Write(ref socket.Value, (int)state)
                                )
                            );
                            Assert.NotEqual(-1, Volatile.Read(ref socket.Value));
                        },
                        TaskCreationOptions.LongRunning
                    )
                )
                .ToArray();
            await Task.WhenAll(jobs).WaitAsync(Bound);
            var expected = round % 2 == 0 ? ReceiveFlowState.Paused : ReceiveFlowState.Running;
            Assert.All(
                sockets,
                socket => Assert.Equal((int)expected, Volatile.Read(ref socket.Value))
            );
            last?.Dispose();
        }
        Assert.Equal(0UL, queue.GetPressureMetrics().FlowStateConfigFailures);
        foreach (var registration in registrations)
            await registration.DisposeAsync();
    }

    [Fact]
    public void Receive_clock_stands_still_only_while_the_source_waits()
    {
        var time = new ManualTimeProvider();
        var clock = new ZLinkReceiveClock(time);
        time.Advance(TimeSpan.FromSeconds(3));
        var stopped = clock.GetTimestamp();
        clock.Stop();
        time.Advance(TimeSpan.FromSeconds(20));
        clock.Stop();
        Assert.True(clock.IsStopped);
        Assert.Equal(stopped, clock.GetTimestamp());
        clock.Resume();
        clock.Resume();
        Assert.Equal(stopped, clock.GetTimestamp());
        time.Advance(TimeSpan.FromSeconds(2));
        Assert.Equal(TimeSpan.FromSeconds(2), time.GetElapsedTime(stopped, clock.GetTimestamp()));
    }

    private static async Task<ZLinkApplicationJobQueueLease> ReceiveAsync(
        ZLinkApplicationJobQueue queue,
        ZLinkApplicationJobOrigin origin,
        long payloadBytes
    )
    {
        if (origin == Local)
            return await queue.AcquireLocalAsync(payloadBytes, CancellationToken.None);
        var reservation = await queue.AcquireBatchAsync(64, CancellationToken.None, origin);
        var lease = reservation.Claim(payloadBytes)!;
        lease.MarkQueued();
        reservation.Dispose();
        return lease;
    }

    private static ZLinkApplicationJobQueue CreateQueue(
        ulong limit,
        ulong jobMemoryLimitBytes = ZLinkApplicationJobQueueCapacityResolver.MaximumJobMemoryBytes,
        TimeProvider? timeProvider = null
    ) =>
        new(
            new(ZLinkApplicationJobQueueProfile.Balanced, limit, 1, limit),
            timeProvider: timeProvider,
            jobMemoryLimitBytes: jobMemoryLimitBytes
        );

    private sealed class ParkingTimeProvider(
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
                Assert.True(resume.Wait(Bound));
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

    /// <summary>
    /// The permit of a waiting job without a payload. A job of this host waits for
    /// memory as one job; another source waits for the permit of one receive.
    /// </summary>
    internal static ValueTask<ZLinkApplicationJobQueueLease> AcquireAsync(
        this ZLinkApplicationJobQueue queue,
        CancellationToken cancellationToken,
        ZLinkApplicationJobOrigin origin
    )
    {
        return origin == ZLinkApplicationJobOrigin.Local
            ? queue.AcquireLocalAsync(0, cancellationToken)
            : ReceiveAsync(queue.ReserveOneAsync(cancellationToken, origin));

        static async ValueTask<ZLinkApplicationJobQueueLease> ReceiveAsync(
            ValueTask<ZLinkApplicationJobQueueLease> pending
        )
        {
            var lease = await pending;
            lease.MarkQueued();
            return lease;
        }
    }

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
