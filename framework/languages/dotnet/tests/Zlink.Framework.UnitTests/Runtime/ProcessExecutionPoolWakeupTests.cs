using System.Collections.Concurrent;
using System.Diagnostics;
using Xunit.Abstractions;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Execution;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class ProcessExecutionPoolWakeupTests(ITestOutputHelper output)
{
    private static readonly TimeSpan TestGuard = TimeSpan.FromSeconds(30);

    [Theory]
    [InlineData(8, 4, 4)]
    [InlineData(32, 4, 28)]
    [InlineData(4, 4, 2)]
    [InlineData(2, 4, 2)]
    [InlineData(1, 4, 2)]
    [InlineData(8, 2, 6)]
    [InlineData(8, 0, 8)]
    public void ResolveApplicationWorkerCount_FollowsS1Formula(
        int availableCpus,
        int coreIoThreads,
        int expected
    )
    {
        Assert.Equal(
            expected,
            ZLinkProcessExecutionPool.ResolveApplicationWorkerCount(availableCpus, coreIoThreads)
        );
    }

    [Fact]
    public async Task DefaultApplicationWorkerCount_SubtractsCoreIoThreadsWithMinimumTwo()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(ProcessExecutionPoolWakeupTests),
                nameof(DefaultApplicationWorkerCount_SubtractsCoreIoThreadsWithMinimumTwo),
                processorCount: 8
            )
        )
            return;

        Assert.Equal(4, ZLinkProcessExecutionPool.ApplicationWorkerCount);
    }

    [Fact]
    public async Task FlushSignals_SingleFastBatch_WakesOnlyOneWorker()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(ProcessExecutionPoolWakeupTests),
                nameof(FlushSignals_SingleFastBatch_WakesOnlyOneWorker),
                processorCount: 8
            )
        )
            return;

        // Hold the receive poller inside Wait so 1ms stall escalation cannot fire
        // even if CI stalls mid-batch; only workers woken directly by FlushSignals run.
        var poller = new MeshReceiveWakeTests.ControlledReceivePoller();
        var receiver = ZLinkProcessExecutionPool.CreateReceiveSource(() => poller);
        const int batchSize = 64;
        var remaining = batchSize;
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var threads = new ConcurrentDictionary<int, byte>();
        var reporter = new AuditRuntimeFailureReporter();
        await using var queue = new ZLinkChannelApplicationDispatchQueue<int>(
            "s2-single-wake",
            reporter,
            CancellationToken.None,
            CancellationToken.None,
            (_, _) =>
            {
                threads.TryAdd(Environment.CurrentManagedThreadId, 0);
                if (Interlocked.Decrement(ref remaining) == 0)
                    done.TrySetResult();
                return ValueTask.CompletedTask;
            },
            _ => Assert.Fail("Accepted item was rejected."),
            maximumConcurrentTurns: ZLinkProcessExecutionPool.ApplicationWorkerCount
        );

        try
        {
            await poller.FirstWait.Task.WaitAsync(TestGuard);
#if DEBUG
            await using var probe = ZLinkProcessExecutionPool.CreateApplicationSource(
                _ => ValueTask.CompletedTask,
                _ => { }
            );
            Assert.True(
                SpinWait.SpinUntil(
                    () => probe.Parking.Parked == ZLinkProcessExecutionPool.ApplicationWorkerCount,
                    TestGuard
                ),
                $"Workers did not park; observed {probe.Parking}."
            );
            var wakesBefore = probe.Parking.WakeRequests;
#endif
            for (var i = 0; i < batchSize; i++)
                Assert.True(queue.TryEnqueue(i, CancellationToken.None, deferSignal: true));
            queue.FlushSignals(batchSize);

            await done.Task.WaitAsync(TestGuard);
            output.WriteLine($"distinctThreads={threads.Count}");
            Assert.Single(threads);
#if DEBUG
            Assert.Equal(1, probe.Parking.WakeRequests - wakesBefore);
#endif
        }
        finally
        {
            poller.ReleaseWait();
            await receiver.DisposeAsync().AsTask().WaitAsync(TestGuard);
        }
    }

    [Fact]
    public async Task FlushSignals_WhileHandlerBlocked_WakesSecondWorkerImmediatelyWithoutStallCheck()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(ProcessExecutionPoolWakeupTests),
                nameof(
                    FlushSignals_WhileHandlerBlocked_WakesSecondWorkerImmediatelyWithoutStallCheck
                ),
                processorCount: 8
            )
        )
            return;

        // Hold the receive poller inside Wait so 1ms stall check cannot fire.
        var poller = new MeshReceiveWakeTests.ControlledReceivePoller();
        var receiver = ZLinkProcessExecutionPool.CreateReceiveSource(() => poller);
        var firstEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var secondDone = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var firstDone = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var releaseFirst = new ManualResetEventSlim(false);
        var threads = new ConcurrentDictionary<int, byte>();
        var reporter = new AuditRuntimeFailureReporter();
        await using var queue = new ZLinkChannelApplicationDispatchQueue<int>(
            "s2-blocked-immediate-wake",
            reporter,
            CancellationToken.None,
            CancellationToken.None,
            (item, _) =>
            {
                threads.TryAdd(Environment.CurrentManagedThreadId, 0);
                if (item == 1)
                {
                    firstEntered.TrySetResult();
                    Assert.True(releaseFirst.Wait(TestGuard));
                    firstDone.TrySetResult();
                }
                else
                {
                    secondDone.TrySetResult();
                }
                return ValueTask.CompletedTask;
            },
            _ => Assert.Fail("Accepted item was rejected."),
            maximumConcurrentTurns: ZLinkProcessExecutionPool.ApplicationWorkerCount
        );

        try
        {
            await poller.FirstWait.Task.WaitAsync(TestGuard);
#if DEBUG
            await using var probe = ZLinkProcessExecutionPool.CreateApplicationSource(
                _ => ValueTask.CompletedTask,
                _ => { }
            );
            Assert.True(
                SpinWait.SpinUntil(
                    () => probe.Parking.Parked == ZLinkProcessExecutionPool.ApplicationWorkerCount,
                    TestGuard
                )
            );
#endif
            Assert.True(queue.TryEnqueue(1, CancellationToken.None, deferSignal: true));
            queue.FlushSignals(1);
            await firstEntered.Task.WaitAsync(TestGuard);
#if DEBUG
            var wakesBeforeSecond = probe.Parking.WakeRequests;
#endif
            Assert.True(queue.TryEnqueue(2, CancellationToken.None, deferSignal: true));
            queue.FlushSignals(1);

            // Must complete while item 1 is still blocked AND poller is frozen in Wait.
            await secondDone.Task.WaitAsync(TestGuard);
            Assert.Equal(2, threads.Count);
#if DEBUG
            Assert.Equal(1, probe.Parking.WakeRequests - wakesBeforeSecond);
#endif
            releaseFirst.Set();
            await firstDone.Task.WaitAsync(TestGuard);
            Assert.Empty(reporter.Failures);
        }
        finally
        {
            releaseFirst.Set();
            poller.ReleaseWait();
            await receiver.DisposeAsync().AsTask().WaitAsync(TestGuard);
        }
    }

#if DEBUG
    [Fact]
    public async Task Signal_WhileWokenWorkerHasNotStarted_DoesNotWakeAnotherWorker()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(ProcessExecutionPoolWakeupTests),
                nameof(Signal_WhileWokenWorkerHasNotStarted_DoesNotWakeAnotherWorker),
                processorCount: 8
            )
        )
            return;

        var poller = new MeshReceiveWakeTests.ControlledReceivePoller();
        var receiver = ZLinkProcessExecutionPool.CreateReceiveSource(() => poller);
        var beforeClaimEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var releaseClaim = new ManualResetEventSlim(false);
        var pending = 0;
        var completed = 0;
        var allDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var failures = new ConcurrentQueue<Exception>();
        var source = ZLinkProcessExecutionPool.CreateApplicationSource(
            _ =>
            {
                Interlocked.Decrement(ref pending);
                if (Interlocked.Increment(ref completed) == 2)
                    allDone.TrySetResult();
                return ValueTask.CompletedTask;
            },
            failures.Enqueue,
            maximumConcurrentTurns: ZLinkProcessExecutionPool.ApplicationWorkerCount,
            hasMoreWork: () => Volatile.Read(ref pending) > 0
        );
        var hooked = 0;
        source.BeforeClaim = () =>
        {
            if (Interlocked.CompareExchange(ref hooked, 1, 0) == 0)
            {
                beforeClaimEntered.TrySetResult();
                Assert.True(releaseClaim.Wait(TestGuard));
            }
        };

        try
        {
            await poller.FirstWait.Task.WaitAsync(TestGuard);
            Assert.True(
                SpinWait.SpinUntil(
                    () => source.Parking.Parked == ZLinkProcessExecutionPool.ApplicationWorkerCount,
                    TestGuard
                )
            );
            var wakesBefore = source.Parking.WakeRequests;

            Interlocked.Increment(ref pending);
            source.Signal(1);
            await beforeClaimEntered.Task.WaitAsync(TestGuard);
            Assert.Equal(1, source.Parking.WakeRequests - wakesBefore);

            // Second batch arrives before the already-woken worker starts executing.
            Interlocked.Increment(ref pending);
            source.Signal(1);
            Assert.Equal(1, source.Parking.WakeRequests - wakesBefore);

            releaseClaim.Set();
            await allDone.Task.WaitAsync(TestGuard);
            Assert.Equal(1, source.Parking.WakeRequests - wakesBefore);
            Assert.Empty(failures);
        }
        finally
        {
            releaseClaim.Set();
            poller.ReleaseWait();
            await source.DisposeAsync().AsTask().WaitAsync(TestGuard);
            await receiver.DisposeAsync().AsTask().WaitAsync(TestGuard);
        }
    }
#endif

    [Fact]
    public async Task FlushSignals_BlockingHandlerWithoutNextBatch_ProgressesViaStallEscalation()
    {
        var secondCompleted = new ManualResetEventSlim(false);
        var firstCompleted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var reporter = new AuditRuntimeFailureReporter();
        await using var queue = new ZLinkChannelApplicationDispatchQueue<int>(
            "s2-blocking-escalation",
            reporter,
            CancellationToken.None,
            CancellationToken.None,
            (item, _) =>
            {
                if (item == 1)
                {
                    Assert.True(secondCompleted.Wait(TestGuard));
                    firstCompleted.TrySetResult();
                }
                else
                {
                    secondCompleted.Set();
                }
                return ValueTask.CompletedTask;
            },
            _ => Assert.Fail("Accepted item was rejected."),
            maximumConcurrentTurns: ZLinkProcessExecutionPool.ApplicationWorkerCount
        );

        Assert.True(queue.TryEnqueue(1, CancellationToken.None, deferSignal: true));
        Assert.True(queue.TryEnqueue(2, CancellationToken.None, deferSignal: true));
        queue.FlushSignals(2);

        await firstCompleted.Task.WaitAsync(TestGuard);
        Assert.True(secondCompleted.IsSet);
        Assert.Empty(reporter.Failures);
    }

    [Fact]
    public async Task IdlePoller_DoesNotWakeRepeatedlyAfterBatchDrains()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(ProcessExecutionPoolWakeupTests),
                nameof(IdlePoller_DoesNotWakeRepeatedlyAfterBatchDrains),
                processorCount: 8
            )
        )
            return;

        var poller = new ObservingPoller();
        await using var receiver = ZLinkProcessExecutionPool.CreateReceiveSource(() => poller);
        await poller.FirstWait.Task.WaitAsync(TestGuard);

        const int batchSize = 8;
        var remaining = batchSize;
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var reporter = new AuditRuntimeFailureReporter();
        await using var queue = new ZLinkChannelApplicationDispatchQueue<int>(
            "s2-idle-poller",
            reporter,
            CancellationToken.None,
            CancellationToken.None,
            (_, _) =>
            {
                if (Interlocked.Decrement(ref remaining) == 0)
                    done.TrySetResult();
                return ValueTask.CompletedTask;
            },
            _ => Assert.Fail("Accepted item was rejected."),
            maximumConcurrentTurns: ZLinkProcessExecutionPool.ApplicationWorkerCount
        );

        for (var i = 0; i < batchSize; i++)
            Assert.True(queue.TryEnqueue(i, CancellationToken.None, deferSignal: true));
        queue.FlushSignals(batchSize);

        await done.Task.WaitAsync(TestGuard);
        await poller.WaitForInfiniteWaitAsync(TestGuard);

        var beforeIdle = poller.WaitCount;
        await Task.Delay(60);
        var afterIdle = poller.WaitCount;

        output.WriteLine($"idleWaits={afterIdle - beforeIdle} lastTimeout={poller.LastTimeout}");
        Assert.Equal(0, afterIdle - beforeIdle);
        Assert.Equal(Timeout.InfiniteTimeSpan, poller.LastTimeout);
    }

    [Fact]
    public async Task StallEscalation_OverlappingWithShutdown_CompletesCleanly()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(ProcessExecutionPoolWakeupTests),
                nameof(StallEscalation_OverlappingWithShutdown_CompletesCleanly),
                processorCount: 8
            )
        )
            return;

        var enteredCount = 0;
        var secondEntered = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        using var release = new ManualResetEventSlim(false);
        var reporter = new AuditRuntimeFailureReporter();
        var queue = new ZLinkChannelApplicationDispatchQueue<int>(
            "s2-stall-shutdown",
            reporter,
            CancellationToken.None,
            CancellationToken.None,
            (_, _) =>
            {
                if (Interlocked.Increment(ref enteredCount) == 2)
                    secondEntered.TrySetResult();
                release.Wait(TestGuard);
                return ValueTask.CompletedTask;
            },
            _ => { },
            maximumConcurrentTurns: ZLinkProcessExecutionPool.ApplicationWorkerCount
        );

        try
        {
            for (var i = 0; i < 8; i++)
                Assert.True(queue.TryEnqueue(i, CancellationToken.None, deferSignal: true));
            queue.FlushSignals(8);

            // Confirm stall escalation actually woke a second worker before starting shutdown.
            await secondEntered.Task.WaitAsync(TestGuard);

            var disposeTask = queue.DisposeAsync().AsTask();
            release.Set();
            await disposeTask.WaitAsync(TestGuard);
            Assert.Empty(reporter.Failures);
        }
        finally
        {
            release.Set();
        }
    }

    [Fact]
    public async Task SlowHandlerBatch64_CompletesAllItems()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(ProcessExecutionPoolWakeupTests),
                nameof(SlowHandlerBatch64_CompletesAllItems),
                processorCount: 8
            )
        )
            return;

        const int batchSize = 64;
        var halfMsTicks = (long)(Stopwatch.Frequency * 0.0005);
        var reporter = new AuditRuntimeFailureReporter();
        var remaining = batchSize;
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var queue = new ZLinkChannelApplicationDispatchQueue<int>(
            "s2-slow-64",
            reporter,
            CancellationToken.None,
            CancellationToken.None,
            (_, _) =>
            {
                var end = Stopwatch.GetTimestamp() + halfMsTicks;
                while (Stopwatch.GetTimestamp() < end)
                    Thread.SpinWait(10);
                if (Interlocked.Decrement(ref remaining) == 0)
                    done.TrySetResult();
                return ValueTask.CompletedTask;
            },
            _ => Assert.Fail("Accepted item was rejected."),
            maximumConcurrentTurns: ZLinkProcessExecutionPool.ApplicationWorkerCount
        );

        for (var i = 0; i < batchSize; i++)
            Assert.True(queue.TryEnqueue(i, CancellationToken.None, deferSignal: true));
        queue.FlushSignals(batchSize);

        await done.Task.WaitAsync(TestGuard);
        Assert.Empty(reporter.Failures);
    }

    private sealed class ObservingPoller : IPoller
    {
        private readonly IPoller _inner = Systems.Zlink.Zlink.CreatePoller();
        private int _waitCount;
        private long _lastTimeoutTicks;
        private TaskCompletionSource? _infiniteWaiter;

        internal TaskCompletionSource FirstWait { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal int WaitCount => Volatile.Read(ref _waitCount);
        internal TimeSpan LastTimeout => TimeSpan.FromTicks(Volatile.Read(ref _lastTimeoutTicks));

        internal Task WaitForInfiniteWaitAsync(TimeSpan guard)
        {
            var waiter = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            Volatile.Write(ref _infiniteWaiter, waiter);
            if (LastTimeout == Timeout.InfiniteTimeSpan)
                waiter.TrySetResult();
            return waiter.Task.WaitAsync(guard);
        }

        public int Size => _inner.Size;

        public void Add(IZlinkSocket socket, PollEventFlags events, nuint slot) =>
            _inner.Add(socket, events, slot);

        public void Add(ISocketMonitor monitor, PollEventFlags events, nuint slot) =>
            _inner.Add(monitor, events, slot);

        public void Add(IZlinkTimer timer, nuint slot) => _inner.Add(timer, slot);

        public void AddFd(int fd, PollEventFlags events, nuint slot) =>
            _inner.AddFd(fd, events, slot);

        public void Modify(IZlinkSocket socket, PollEventFlags events) =>
            _inner.Modify(socket, events);

        public void Modify(ISocketMonitor monitor, PollEventFlags events) =>
            _inner.Modify(monitor, events);

        public void ModifyFd(int fd, PollEventFlags events) => _inner.ModifyFd(fd, events);

        public bool Remove(IZlinkSocket socket) => _inner.Remove(socket);

        public bool Remove(ISocketMonitor monitor) => _inner.Remove(monitor);

        public bool Remove(IZlinkTimer timer) => _inner.Remove(timer);

        public bool Remove(int fd) => _inner.Remove(fd);

        public void Clear() => _inner.Clear();

        public int Wait(Span<PollEvent> events, TimeSpan timeout)
        {
            Volatile.Write(ref _lastTimeoutTicks, timeout.Ticks);
            Interlocked.Increment(ref _waitCount);
            FirstWait.TrySetResult();
            if (timeout == Timeout.InfiniteTimeSpan)
                Volatile.Read(ref _infiniteWaiter)?.TrySetResult();
            return _inner.Wait(events, timeout);
        }

        public void Close() => _inner.Close();

        public void Dispose() => _inner.Dispose();

        public ValueTask DisposeAsync() => _inner.DisposeAsync();
    }
}
