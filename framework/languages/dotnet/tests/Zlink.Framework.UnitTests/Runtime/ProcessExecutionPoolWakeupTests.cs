using System.Collections.Concurrent;
using System.Diagnostics;
using Xunit.Abstractions;
using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Execution;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class ProcessExecutionPoolWakeupTests(ITestOutputHelper output)
{
    private static readonly TimeSpan TestGuard = TimeSpan.FromSeconds(5);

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

        // Warm up pool so all workers are started and parked.
        var warmupDone = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        await using (
            var warmup = new ZLinkChannelApplicationDispatchQueue<int>(
                "s2-warmup",
                reporter,
                CancellationToken.None,
                CancellationToken.None,
                (_, _) =>
                {
                    warmupDone.TrySetResult();
                    return ValueTask.CompletedTask;
                },
                _ => { }
            )
        )
        {
            Assert.True(warmup.TryEnqueue(1, CancellationToken.None));
            await warmupDone.Task.WaitAsync(TestGuard);
        }
        await Task.Delay(20);

        for (var i = 0; i < batchSize; i++)
            Assert.True(queue.TryEnqueue(i, CancellationToken.None, deferSignal: true));
        queue.FlushSignals(batchSize);

        await done.Task.WaitAsync(TestGuard);
        output.WriteLine($"distinctThreads={threads.Count}");
        Assert.Single(threads);
    }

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
        // Allow at most one armed 1ms stall check to fire and disarm.
        await Task.Delay(30);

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

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new ManualResetEventSlim(false);
        var reporter = new AuditRuntimeFailureReporter();
        var queue = new ZLinkChannelApplicationDispatchQueue<int>(
            "s2-stall-shutdown",
            reporter,
            CancellationToken.None,
            CancellationToken.None,
            (item, _) =>
            {
                entered.TrySetResult();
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

            await entered.Task.WaitAsync(TestGuard);
            // Let stall check fire while handlers are blocked.
            await Task.Delay(10);

            var disposeTask = queue.DisposeAsync().AsTask();
            await Task.Delay(5);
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

        internal TaskCompletionSource FirstWait { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal int WaitCount => Volatile.Read(ref _waitCount);
        internal TimeSpan LastTimeout => TimeSpan.FromTicks(Volatile.Read(ref _lastTimeoutTicks));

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
            return _inner.Wait(events, timeout);
        }

        public void Close() => _inner.Close();

        public void Dispose() => _inner.Dispose();

        public ValueTask DisposeAsync() => _inner.DisposeAsync();
    }
}
