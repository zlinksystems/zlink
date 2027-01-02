using System.Collections.Concurrent;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Execution;

namespace Zlink.Framework.UnitTests;

public sealed class ProcessExecutionPoolS1S2Tests
{
    private static readonly TimeSpan TestGuard = TimeSpan.FromSeconds(5);

    [Theory]
    [InlineData(1, 2)]
    [InlineData(2, 2)]
    [InlineData(3, 2)]
    [InlineData(4, 3)]
    [InlineData(8, 7)]
    [InlineData(16, 15)]
    public void DefaultWorkerBudget_FollowsS1Formula(int availableCpus, int expected)
    {
        Assert.Equal(expected, ZLinkProcessExecutionPool.DefaultWorkerBudget(availableCpus));
    }

    [Theory]
    [InlineData(1, 2, 2)]
    [InlineData(2, 2, 2)]
    [InlineData(4, 2, 2)]
    [InlineData(8, 3, 4)]
    [InlineData(16, 7, 8)]
    public void DefaultSplitWorkerBudget_FollowsS1FormulaAndMinimum2(
        int availableCpus,
        int expectedProcessPool,
        int expectedWorkerPool
    )
    {
        Assert.Equal(
            expectedProcessPool,
            ZLinkProcessExecutionPool.DefaultProcessPoolWorkerCount(availableCpus)
        );
        Assert.Equal(
            expectedWorkerPool,
            ZLinkProcessExecutionPool.DefaultWorkerPoolMaxThreads(availableCpus)
        );
        if (availableCpus >= 5)
        {
            Assert.Equal(
                ZLinkProcessExecutionPool.DefaultWorkerBudget(availableCpus),
                expectedProcessPool + expectedWorkerPool
            );
        }
    }

    [Fact]
    public void WorkerOptionsModel_MaxThreads_DefaultsToS1SplitBudgetAndAllowsExplicitOverride()
    {
        var expectedWorkerPool = ZLinkProcessExecutionPool.DefaultWorkerPoolMaxThreads(
            Environment.ProcessorCount
        );
        var expectedProcessPool = ZLinkProcessExecutionPool.DefaultProcessPoolWorkerCount(
            Environment.ProcessorCount
        );
        var options = new ZLinkWorkerOptionsModel();
        Assert.Equal(expectedWorkerPool, options.MaxThreads);
        Assert.Equal(expectedProcessPool, ZLinkProcessExecutionPool.ApplicationWorkerCount);

        options.MaxThreads = expectedWorkerPool + 5;
        Assert.Equal(expectedWorkerPool + 5, options.MaxThreads);
    }

#if DEBUG
    [Fact]
    public async Task CompleteUnderLock_WithHasMoreWork100Turns_TriggersZeroPollerWakes()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(ProcessExecutionPoolS1S2Tests),
                nameof(CompleteUnderLock_WithHasMoreWork100Turns_TriggersZeroPollerWakes)
            )
        )
            return;

        const int totalTurns = 100;
        var poller = new MeshReceiveWakeTests.ControlledReceivePoller();
        var receiver = ZLinkProcessExecutionPool.CreateReceiveSource(() => poller);
        var remaining = totalTurns;
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var gate = new ManualResetEventSlim(false);
        var failures = new ConcurrentQueue<Exception>();
        var source = ZLinkProcessExecutionPool.CreateApplicationSource(
            _ =>
            {
                if (firstEntered.TrySetResult())
                    Assert.True(gate.Wait(TestGuard));
                if (Interlocked.Decrement(ref remaining) == 0)
                    done.TrySetResult();
                return ValueTask.CompletedTask;
            },
            failures.Enqueue,
            maximumConcurrentTurns: 1,
            hasMoreWork: () => Volatile.Read(ref remaining) > 0
        );
        try
        {
            await poller.FirstWait.Task.WaitAsync(TestGuard);
            Assert.True(
                SpinWait.SpinUntil(
                    () => source.Parking.Parked == ZLinkProcessExecutionPool.ApplicationWorkerCount,
                    TestGuard
                )
            );
            source.Signal();
            await firstEntered.Task.WaitAsync(TestGuard);
            var pollerWakesBeforeTurns = source.Parking.PollerWakeRequests;
            gate.Set();
            await done.Task.WaitAsync(TestGuard);
            Assert.True(
                SpinWait.SpinUntil(
                    () => source.Parking.Parked == ZLinkProcessExecutionPool.ApplicationWorkerCount,
                    TestGuard
                )
            );
            var pollerWakesDuringTurns = source.Parking.PollerWakeRequests - pollerWakesBeforeTurns;
            Assert.Equal(0, pollerWakesDuringTurns);
            Assert.Empty(failures);
        }
        finally
        {
            gate.Set();
            poller.ReleaseWait();
            await source.DisposeAsync().AsTask().WaitAsync(TestGuard);
            await receiver.DisposeAsync().AsTask().WaitAsync(TestGuard);
        }
    }

    [Fact]
    public async Task Signal32_OnSingleReadyOwner_WakesAtMostOneIdleWorker()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(ProcessExecutionPoolS1S2Tests),
                nameof(Signal32_OnSingleReadyOwner_WakesAtMostOneIdleWorker)
            )
        )
            return;

        var poller = new MeshReceiveWakeTests.ControlledReceivePoller();
        var receiver = ZLinkProcessExecutionPool.CreateReceiveSource(() => poller);
        using var release = new ManualResetEventSlim(false);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        var failures = new ConcurrentQueue<Exception>();
        var source = ZLinkProcessExecutionPool.CreateApplicationSource(
            _ =>
            {
                Interlocked.Increment(ref calls);
                entered.TrySetResult();
                Assert.True(release.Wait(TestGuard));
                return ValueTask.CompletedTask;
            },
            failures.Enqueue,
            maximumConcurrentTurns: 1
        );
        try
        {
            await poller.FirstWait.Task.WaitAsync(TestGuard);
            Assert.True(
                SpinWait.SpinUntil(
                    () => source.Parking.Parked == ZLinkProcessExecutionPool.ApplicationWorkerCount,
                    TestGuard
                )
            );
            var before = source.Parking.WakeRequests;
            source.Signal(32);
            await entered.Task.WaitAsync(TestGuard);
            await Task.Delay(100);
            var wakes = source.Parking.WakeRequests - before;
            Assert.Equal(1, wakes);
            Assert.Equal(1, Volatile.Read(ref calls));
            Assert.Empty(failures);
        }
        finally
        {
            release.Set();
            poller.ReleaseWait();
            await source.DisposeAsync().AsTask().WaitAsync(TestGuard);
            await receiver.DisposeAsync().AsTask().WaitAsync(TestGuard);
        }
    }

    [Fact]
    public async Task Signal32_WhenOneWorkerAlreadyActive_WakesZeroAdditionalIdleWorkers()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(ProcessExecutionPoolS1S2Tests),
                nameof(Signal32_WhenOneWorkerAlreadyActive_WakesZeroAdditionalIdleWorkers)
            )
        )
            return;

        var poller = new MeshReceiveWakeTests.ControlledReceivePoller();
        var receiver = ZLinkProcessExecutionPool.CreateReceiveSource(() => poller);
        using var release = new ManualResetEventSlim(false);
        var firstEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var calls = 0;
        var failures = new ConcurrentQueue<Exception>();
        var source = ZLinkProcessExecutionPool.CreateApplicationSource(
            _ =>
            {
                if (Interlocked.Increment(ref calls) == 1)
                {
                    firstEntered.TrySetResult();
                    Assert.True(release.Wait(TestGuard));
                }
                return ValueTask.CompletedTask;
            },
            failures.Enqueue,
            maximumConcurrentTurns: 1
        );
        try
        {
            await poller.FirstWait.Task.WaitAsync(TestGuard);
            Assert.True(
                SpinWait.SpinUntil(
                    () => source.Parking.Parked == ZLinkProcessExecutionPool.ApplicationWorkerCount,
                    TestGuard
                )
            );
            source.Signal(1);
            await firstEntered.Task.WaitAsync(TestGuard);
            Assert.True(
                SpinWait.SpinUntil(
                    () =>
                        source.Parking.Parked
                        == ZLinkProcessExecutionPool.ApplicationWorkerCount - 1,
                    TestGuard
                )
            );
            var before = source.Parking.WakeRequests;
            source.Signal(32);
            await Task.Delay(100);
            var additionalWakes = source.Parking.WakeRequests - before;
            Assert.Equal(0, additionalWakes);
            Assert.Equal(1, Volatile.Read(ref calls));
            Assert.Empty(failures);
        }
        finally
        {
            release.Set();
            poller.ReleaseWait();
            await source.DisposeAsync().AsTask().WaitAsync(TestGuard);
            await receiver.DisposeAsync().AsTask().WaitAsync(TestGuard);
        }
    }

    [Fact]
    public async Task TwoIndependentReadyOwners_WakeUpToTwoIdleWorkers()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(ProcessExecutionPoolS1S2Tests),
                nameof(TwoIndependentReadyOwners_WakeUpToTwoIdleWorkers)
            )
        )
            return;

        var poller = new MeshReceiveWakeTests.ControlledReceivePoller();
        var receiver = ZLinkProcessExecutionPool.CreateReceiveSource(() => poller);
        using var release = new ManualResetEventSlim(false);
        var entered1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var failures = new ConcurrentQueue<Exception>();
        var source1 = ZLinkProcessExecutionPool.CreateApplicationSource(
            _ =>
            {
                entered1.TrySetResult();
                Assert.True(release.Wait(TestGuard));
                return ValueTask.CompletedTask;
            },
            failures.Enqueue,
            maximumConcurrentTurns: 1
        );
        var source2 = ZLinkProcessExecutionPool.CreateApplicationSource(
            _ =>
            {
                entered2.TrySetResult();
                Assert.True(release.Wait(TestGuard));
                return ValueTask.CompletedTask;
            },
            failures.Enqueue,
            maximumConcurrentTurns: 1
        );
        try
        {
            await poller.FirstWait.Task.WaitAsync(TestGuard);
            Assert.True(
                SpinWait.SpinUntil(
                    () =>
                        source1.Parking.Parked == ZLinkProcessExecutionPool.ApplicationWorkerCount,
                    TestGuard
                )
            );
            var before = source1.Parking.WakeRequests;
            source1.Signal(32);
            source2.Signal(32);
            await Task.WhenAll(entered1.Task, entered2.Task).WaitAsync(TestGuard);
            await Task.Delay(100);
            var wakes = source1.Parking.WakeRequests - before;
            Assert.Equal(2, wakes);
            Assert.Empty(failures);
        }
        finally
        {
            release.Set();
            poller.ReleaseWait();
            await source1.DisposeAsync().AsTask().WaitAsync(TestGuard);
            await source2.DisposeAsync().AsTask().WaitAsync(TestGuard);
            await receiver.DisposeAsync().AsTask().WaitAsync(TestGuard);
        }
    }

    [Fact]
    public async Task SignalWorkerCount_OnGateFreeOwner_WakesAllNeededWorkersConcurrently()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(ProcessExecutionPoolS1S2Tests),
                nameof(SignalWorkerCount_OnGateFreeOwner_WakesAllNeededWorkersConcurrently)
            )
        )
            return;

        var workerCount = ZLinkProcessExecutionPool.ApplicationWorkerCount;
        var poller = new MeshReceiveWakeTests.ControlledReceivePoller();
        var receiver = ZLinkProcessExecutionPool.CreateReceiveSource(() => poller);
        using var release = new ManualResetEventSlim(false);
        var allEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var entered = 0;
        var failures = new ConcurrentQueue<Exception>();
        var source = ZLinkProcessExecutionPool.CreateApplicationSource(
            _ =>
            {
                if (Interlocked.Increment(ref entered) == workerCount)
                    allEntered.TrySetResult();
                Assert.True(release.Wait(TestGuard));
                return ValueTask.CompletedTask;
            },
            failures.Enqueue,
            maximumConcurrentTurns: workerCount
        );
        try
        {
            await poller.FirstWait.Task.WaitAsync(TestGuard);
            Assert.True(SpinWait.SpinUntil(() => source.Parking.Parked == workerCount, TestGuard));
            var before = source.Parking.WakeRequests;
            source.Signal(workerCount);
            await allEntered.Task.WaitAsync(TestGuard);
            var wakes = source.Parking.WakeRequests - before;
            Assert.Equal(workerCount, wakes);
            Assert.Equal(workerCount, Volatile.Read(ref entered));
            Assert.Empty(failures);
        }
        finally
        {
            release.Set();
            poller.ReleaseWait();
            await source.DisposeAsync().AsTask().WaitAsync(TestGuard);
            await receiver.DisposeAsync().AsTask().WaitAsync(TestGuard);
        }
    }
#endif

    [Fact]
    public async Task CompletionDispatcher_Post_RunsInNewTurnAndClearsCurrentFlag()
    {
        Assert.False(ZLinkCompletionDispatcher.IsCurrentExecution);
        var item = new NewTurnProbeWorkItem();
        ZLinkCompletionDispatcher.Post(item);
        var (wasCurrent, isPoolThread, ranSynchronously) = await item.Done.Task.WaitAsync(
            TestGuard
        );
        Assert.True(wasCurrent);
        Assert.True(isPoolThread);
        Assert.False(ranSynchronously);
        Assert.False(ZLinkCompletionDispatcher.IsCurrentExecution);
    }

    [Fact]
    public async Task StateLane_DeferredRunAsync_EnforcesNewTurnAndNonReentrancy()
    {
        await using var lane = new ZLinkStateLane();
        var callerThreadId = Environment.CurrentManagedThreadId;
        var executed = false;
        var pending = lane.RunAsync(async () =>
        {
            Assert.True(lane.IsOnLane);
            Assert.Throws<InvalidOperationException>(lane.ThrowIfReentrant);
            executed = true;
            await ValueTask.CompletedTask;
        });
        // Deferred submission must not execute inline on the caller turn.
        Assert.False(lane.IsOnLane);
        await pending.AsTask().WaitAsync(TestGuard);
        Assert.True(executed);
        Assert.False(lane.IsOnLane);
        _ = callerThreadId;
    }

    private sealed class NewTurnProbeWorkItem : ZLinkCompletionDispatcher.WorkItem
    {
        private readonly int _submitThreadId = Environment.CurrentManagedThreadId;
        internal readonly TaskCompletionSource<(
            bool WasCurrent,
            bool IsPoolThread,
            bool RanSynchronously
        )> Done = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal override void Execute()
        {
            Done.TrySetResult(
                (
                    ZLinkCompletionDispatcher.IsCurrentExecution,
                    Thread.CurrentThread.IsThreadPoolThread,
                    Environment.CurrentManagedThreadId == _submitThreadId
                        && !Thread.CurrentThread.IsThreadPoolThread
                )
            );
        }

        internal override void Completed(Exception? failure)
        {
            if (failure is not null)
                Done.TrySetException(failure);
        }
    }
}
