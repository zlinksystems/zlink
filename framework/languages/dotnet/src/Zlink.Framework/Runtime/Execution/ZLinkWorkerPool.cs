using System.Diagnostics;

namespace Zlink.Framework.Runtime.Execution;

/// <summary>
///     Single elastic worker pool. Threads are spawned on demand up to
///     <see cref="MaxThreads" />, exit after <see cref="_idleTimeout" /> of
///     inactivity. Work remains queued until a worker can run it; the pool
///     never runs work on the caller thread.
/// </summary>
internal sealed class ZLinkWorkerPool : IDisposable, IAsyncDisposable
{
    private readonly ZLinkIoWorkerShard[] _io = Enumerable
        .Range(0, Math.Min(Environment.ProcessorCount, 16))
        .Select(static _ => new ZLinkIoWorkerShard())
        .ToArray();

    internal ZLinkIoWorkerShard IoShard => _io[Thread.GetCurrentProcessorId() % _io.Length];

    private readonly TimeSpan _idleTimeout;
    private readonly IZLinkRuntimeFailureReporter _errorSink;
    private readonly int _minThreads;
    private readonly Queue<WorkerItem> _directQueue = new();
    private readonly Queue<WorkerItem> _queue = new();
    private readonly CancellationTokenSource _shutdownSource = new();
    internal readonly object _sync = new();
    private readonly Dictionary<Thread, WorkerSlot> _threads = [];
    internal TaskCompletionSource _directCapacityChanged = NewCapacitySignal();
    private int _directCapacityWaiters;
    private bool _disposed;
    private Task? _disposeTask;
    internal int _idleThreads;
    private int _threadCount;

    public ZLinkWorkerPool(
        int minThreads,
        int maxThreads,
        TimeSpan idleTimeout,
        IZLinkRuntimeFailureReporter errorSink
    )
    {
        if (minThreads < 0)
            throw new ArgumentOutOfRangeException(nameof(minThreads));

        if (maxThreads < Math.Max(1, minThreads))
            throw new ArgumentOutOfRangeException(nameof(maxThreads));

        if (idleTimeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(idleTimeout));

        ShutdownToken = _shutdownSource.Token;
        _minThreads = minThreads;
        MaxThreads = maxThreads;
        _idleTimeout = idleTimeout;
        _errorSink = errorSink;
    }

    public CancellationToken ShutdownToken { get; }

    public int MaxThreads { get; }

    public int ThreadCount
    {
        get
        {
            lock (_sync)
            {
                return _threadCount;
            }
        }
    }

    public int QueueLength
    {
        get
        {
            lock (_sync)
            {
                return _directQueue.Count + _queue.Count;
            }
        }
    }

    public void Dispose()
    {
        DisposeAsync().AsTask().GetAwaiter().GetResult();
    }

    public ValueTask DisposeAsync()
    {
        TaskCompletionSource completion;
        Thread[] threads;
        WorkerItem[] abandoned = [];
        var cancel = false;
        lock (_sync)
        {
            if (_threads.ContainsKey(Thread.CurrentThread))
                throw new InvalidOperationException("A worker cannot dispose its own pool.");
            if (_disposeTask is not null)
                return new ValueTask(_disposeTask);
            if (!_disposed)
            {
                _disposed = true;
                abandoned = _directQueue.Concat(_queue).ToArray();
                _directQueue.Clear();
                _queue.Clear();
                Monitor.PulseAll(_sync);
                SignalDirectCapacityChanged();
                cancel = true;
            }
            completion = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            _disposeTask = completion.Task;
            threads = _threads.Keys.ToArray();
        }

        var stopFailures = new ZLinkFailureCollector();
        foreach (var item in abandoned)
            if (item.CancelBeforeStart is { } cancelBeforeStart)
                stopFailures.Capture(cancelBeforeStart);
        if (cancel)
            stopFailures.Capture(_shutdownSource.Cancel);

        _ = CompleteStopAsync(threads, completion, stopFailures.BuildException());
        return new ValueTask(completion.Task);
    }

    public void RequestStop()
    {
        var cancel = false;
        WorkerItem[] abandoned = [];
        lock (_sync)
        {
            if (!_disposed)
            {
                _disposed = true;
                abandoned = _directQueue.Concat(_queue).ToArray();
                _directQueue.Clear();
                _queue.Clear();
                Monitor.PulseAll(_sync);
                SignalDirectCapacityChanged();
                cancel = true;
            }
        }

        var failures = new ZLinkFailureCollector();
        foreach (var item in abandoned)
            if (item.CancelBeforeStart is { } cancelBeforeStart)
                failures.Capture(cancelBeforeStart);
        if (cancel)
            failures.Capture(_shutdownSource.Cancel);
        failures.ThrowIfAny();
    }

    public ZLinkWorkerSubmitResult TrySubmit(
        Action<CancellationToken> work,
        Action? cancelBeforeStart = null
    )
    {
        lock (_sync)
        {
            if (_disposed)
                return ZLinkWorkerSubmitResult.Stopped;
            _queue.Enqueue(new WorkerItem(work, cancelBeforeStart));
            if (_idleThreads > 0)
            {
                Monitor.Pulse(_sync);
            }
            else if (_threadCount < MaxThreads)
            {
                _threadCount++;
                StartWorkerThread();
            }

            return ZLinkWorkerSubmitResult.Accepted;
        }
    }

    internal ZLinkWorkerSubmitResult TrySubmitDirect(
        Action<CancellationToken> work,
        Action? cancelBeforeStart = null
    )
    {
        lock (_sync)
        {
            if (_disposed)
                return ZLinkWorkerSubmitResult.Stopped;

            var availableReservations =
                _idleThreads + (MaxThreads - _threadCount) - _directQueue.Count;
            if (availableReservations <= 0)
                return ZLinkWorkerSubmitResult.Full;

            var reservedIdleThread = _idleThreads > _directQueue.Count;
            _directQueue.Enqueue(new WorkerItem(work, cancelBeforeStart));
            if (reservedIdleThread)
            {
                Monitor.Pulse(_sync);
            }
            else
            {
                _threadCount++;
                StartWorkerThread();
            }

            return ZLinkWorkerSubmitResult.Accepted;
        }
    }

    internal async ValueTask<ZLinkWorkerSubmitResult> SubmitDirectAsync(
        Action<CancellationToken> work,
        Action? cancelBeforeStart,
        CancellationToken cancellationToken
    )
    {
        while (true)
        {
            Task capacityChanged;
            lock (_sync)
            {
                if (_disposed)
                    return ZLinkWorkerSubmitResult.Stopped;

                var availableReservations =
                    _idleThreads + (MaxThreads - _threadCount) - _directQueue.Count;
                if (availableReservations > 0)
                {
                    var reservedIdleThread = _idleThreads > _directQueue.Count;
                    _directQueue.Enqueue(new WorkerItem(work, cancelBeforeStart));
                    if (reservedIdleThread)
                    {
                        Monitor.Pulse(_sync);
                    }
                    else
                    {
                        _threadCount++;
                        StartWorkerThread();
                    }

                    return ZLinkWorkerSubmitResult.Accepted;
                }

                capacityChanged = _directCapacityChanged.Task;
                _directCapacityWaiters++;
            }

            try
            {
                await capacityChanged.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                lock (_sync)
                    _directCapacityWaiters--;
            }
        }
    }

    private void StartWorkerThread()
    {
        var slot = new WorkerSlot();
        var thread = new Thread(() => WorkerLoop(slot))
        {
            IsBackground = true,
            Name = "zlink-worker",
        };
        _threads.Add(thread, slot);
        thread.Start();
    }

    private sealed class WorkerSlot
    {
        internal volatile WorkerItem? Current;
        internal long StartedAt;
    }

    private TaskCompletionSource? _idle;
    internal bool IsDraining => Volatile.Read(ref _idle) is not null;

    // No Spot can submit more work once all closing callbacks have returned.
    internal Task DrainAsync()
    {
        Task cpu;
        lock (_sync)
        {
            _idle ??= NewCapacitySignal();
            SignalIdle();
            cpu = _idle.Task;
        }
        return Task.WhenAll(_io.Select(static shard => shard.Close()).Append(cpu));
    }

    private void SignalIdle()
    {
        if (
            _idle is not null
            && _queue.Count == 0
            && _directQueue.Count == 0
            && _threads.Values.All(static slot => slot.Current is null)
        )
            _idle.TrySetResult();
    }

    internal void CollectRunning(List<string> items)
    {
        foreach (var shard in _io)
            shard.CollectRunning(items);
        lock (_sync)
            foreach (var slot in _threads.Values)
                if (slot.Current is { } item)
                    items.Add(
                        $"{((item.Run.Target as IZLinkWorkerOperation)?.Owner is { } owner ? "spot=" + owner.SpotId : "host")} worker {(item.Run.Target as IZLinkWorkerOperation)?.Name ?? item.Run.Method.Name} {Stopwatch.GetElapsedTime(slot.StartedAt).TotalMilliseconds:F0}ms"
                    );
    }

    private void WorkerLoop(WorkerSlot slot)
    {
        try
        {
            while (true)
            {
                WorkerItem item;
                lock (_sync)
                {
                    SignalIdle();
                    while (_directQueue.Count == 0 && _queue.Count == 0)
                    {
                        if (_disposed)
                            return;

                        _idleThreads++;
                        SignalDirectCapacityChanged();
                        var signaled = Monitor.Wait(_sync, _idleTimeout);
                        _idleThreads--;
                        if (
                            !signaled
                            && _directQueue.Count == 0
                            && _queue.Count == 0
                            && _threadCount > _minThreads
                        )
                            return;
                    }

                    item = _directQueue.Count > 0 ? _directQueue.Dequeue() : _queue.Dequeue();
                    slot.StartedAt = Stopwatch.GetTimestamp();
                    slot.Current = item;
                }

                try
                {
                    item.Run(_shutdownSource.Token);
                }
                catch (Exception failure)
                {
                    _errorSink.ReportRuntimeTaskException(nameof(WorkerLoop), failure);
                }
                finally
                {
                    slot.Current = null;
                }
            }
        }
        finally
        {
            lock (_sync)
            {
                _threads.Remove(Thread.CurrentThread);
                _threadCount--;
                Monitor.PulseAll(_sync);
                SignalDirectCapacityChanged();
            }
        }
    }

    private sealed record WorkerItem(Action<CancellationToken> Run, Action? CancelBeforeStart);

    private void SignalDirectCapacityChanged()
    {
        // Waiters register under _sync (every caller holds it), so with no
        // waiters the old signal is unobservable: skip the per-item TCS
        // rotation and its thread-pool completion.
        if (_directCapacityWaiters == 0)
            return;
        var signal = _directCapacityChanged;
        _directCapacityChanged = NewCapacitySignal();
        signal.TrySetResult();
    }

    private static TaskCompletionSource NewCapacitySignal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private async Task CompleteStopAsync(
        IReadOnlyList<Thread> threads,
        TaskCompletionSource completion,
        Exception? cancellationFailure
    )
    {
        var failures = new ZLinkFailureCollector(cancellationFailure);
        await failures
            .CaptureAsync(() =>
                new ValueTask(
                    Task.WhenAll(
                        threads
                            .Select(static thread => Task.Run(thread.Join))
                            .Concat(_io.Select(static shard => shard.Close()))
                    )
                )
            )
            .ConfigureAwait(false);
        failures.Capture(_shutdownSource.Dispose);
        var failure = failures.BuildException();
        if (failure is null)
            completion.TrySetResult();
        else
            completion.TrySetException(failure);
    }
}

internal enum ZLinkWorkerSubmitResult
{
    Accepted,
    Full,
    Stopped,
}
