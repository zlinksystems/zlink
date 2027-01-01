using System.Diagnostics;
using System.Threading.Tasks.Sources;
using Zlink.Framework.Runtime.Backend.Contracts;

namespace Zlink.Framework.Runtime.Execution;

// The process owns physical execution resources. Sources retain socket, permit and
// coroutine lifetimes; application entries only reserve a turn of their existing queue.
internal sealed class ZLinkProcessExecutionPool
{
    private static readonly object ProcessGate = new();
    private static ZLinkProcessExecutionPool? _current;

    // Call context for a finite receive continuation. Worker.Receiving alone
    // owns role assignment; this context only permits inline poller mutations.
    [ThreadStatic]
    private static ZLinkProcessExecutionPool? _receiving;

    [ThreadStatic]
    private static ApplicationTurn? _currentTurn;

    internal static ApplicationSource? CurrentApplicationSource => _currentTurn?.Source;

    internal static void NameHandler(string name)
    {
        if (_currentTurn is { Source: not null } turn)
            turn.Handler = name;
    }

    private readonly object _gate = new();
    private IPoller _poller = null!;
    private IZlinkTimer? _wake;
    private readonly List<ReceiveSource> _sources = [];
    private readonly HashSet<ApplicationSource> _applications = [];
    private readonly Dictionary<nuint, Registration> _registrations = [];
    private readonly HashSet<ReceiveSource> _dirty = [];
    private readonly HashSet<ReceiveSource> _resuming = [];
    private readonly List<ReceiveSource> _deadlines = [];

    // Ready-owner reservations (spec 04 §3); records stay in their owner queues.
    private readonly LinkedList<ApplicationSource> _ready = [];
    private readonly HashSet<ReceiveSource> _receiveReady = [];
    private readonly Worker[] _workers;
    private readonly LinkedList<Worker> _idle = [];
    private readonly TaskCompletionSource _joined = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private PollEvent[] _events = new PollEvent[1];
    private nuint _nextSlot = 1;
    private int _references;
    private int _remainingWorkers;
    private long _stallCheckDeadline = long.MaxValue;
    private bool _stopping;
    private Exception? _failure;
#if DEBUG
    private int _parkedWorkers;
    private long _applicationWakes;
    private long _receiverWakes;
    private long _wakeRequests;

    internal readonly record struct ParkingSnapshot(
        int Parked,
        long WakeRequests,
        long ApplicationWakes,
        long ReceiverWakes
    );

    private ParkingSnapshot GetParkingSnapshot()
    {
        lock (_gate)
            return new(_parkedWorkers, _wakeRequests, _applicationWakes, _receiverWakes);
    }
#endif

    private static readonly TimeSpan ReceiveWakeInterval = TimeSpan.FromTicks(1);
    private static readonly long StallCheckIntervalTicks = Math.Max(1L, Stopwatch.Frequency / 1000);
    private const int WakeFireCount = 1;
    private const int MinimumApplicationWorkers = 2;
    private const int DefaultCoreIoThreads = 4; // ZLINK_IO_THREADS_DFLT

    internal static int ResolveApplicationWorkerCount(
        int availableCpus,
        int coreIoThreads = DefaultCoreIoThreads
    ) => Math.Max(MinimumApplicationWorkers, availableCpus - Math.Max(0, coreIoThreads));

    internal static int ApplicationWorkerCount =>
        ResolveApplicationWorkerCount(Environment.ProcessorCount);
    internal static int WorkerCount => 1 + ApplicationWorkerCount;

    private ZLinkProcessExecutionPool(Func<IPoller>? factory, Task previousGeneration)
    {
        _workers = new Worker[WorkerCount];
        _remainingWorkers = 1;
        for (var index = 0; index < _workers.Length; index++)
        {
            var worker = new Worker { Receiving = index == 0 };
            _workers[index] = worker;
        }
        _ = ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(() =>
            StartAsync(factory, previousGeneration)
        );
    }

    private async Task StartAsync(Func<IPoller>? factory, Task previousGeneration)
    {
        // Only ordering is inherited from the old generation; its own callers
        // observe its failure. A new generation still starts after cleanup.
        await Task.WhenAny(previousGeneration).ConfigureAwait(false);
        List<(Action<object?> Callback, object? State)>? failedContinuations = null;
        try
        {
            lock (_gate)
            {
                try
                {
                    _poller = (factory ?? Systems.Zlink.Zlink.CreatePoller)();
                    _wake = Systems.Zlink.Zlink.CreateTimer();
                    _poller.Add(_wake, 0);
                    for (var index = 0; index < _workers.Length; index++)
                    {
                        var worker = _workers[index];
                        Interlocked.Increment(ref _remainingWorkers);
                        try
                        {
                            _ = ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(() =>
                                ZLinkRuntimeTaskRunner.StartDedicatedThread(
                                    _ => RunWorker(worker),
                                    null
                                )
                            );
                        }
                        catch
                        {
                            Interlocked.Decrement(ref _remainingWorkers);
                            throw;
                        }
                    }
                }
                catch (Exception failure)
                {
                    failedContinuations = FailPoolUnderLock(failure, receiverExited: true);
                }
            }
            NotifyFailedSources(failedContinuations);
        }
        finally
        {
            WorkerExited();
        }
    }

    private void WorkerExited()
    {
        if (Interlocked.Decrement(ref _remainingWorkers) != 0)
            return;
        ThreadPool.UnsafeQueueUserWorkItem(static pool => pool.JoinExitedWorkers(), this, false);
    }

    private void JoinExitedWorkers()
    {
        foreach (var worker in _workers)
        {
            if (worker.Thread is { } thread)
                thread.Join();
            else
                worker.Turn.Dispose();
            worker.Wake.Dispose();
        }
        if (_failure is { } error)
            _joined.TrySetException(error);
        else
            _joined.TrySetResult();
    }

    private void FailPool(Exception failure, bool receiverExited = false)
    {
        List<(Action<object?> Callback, object? State)>? continuations;
        lock (_gate)
            continuations = FailPoolUnderLock(failure, receiverExited);
        NotifyFailedSources(continuations);
    }

    private static void NotifyFailedSources(
        List<(Action<object?> Callback, object? State)>? continuations
    )
    {
        if (continuations is null)
            return;
        foreach (var (callback, state) in continuations)
            callback(state);
    }

    private HashSet<IZLinkRuntimeFailureReporter>? _reportedOwners;

    private List<(Action<object?> Callback, object? State)>? FailPoolUnderLock(
        Exception failure,
        bool receiverExited
    )
    {
        List<(Action<object?> Callback, object? State)> continuations = [];
        if (_stopping && _failure is not null && _poller is null)
            return null;
        _failure ??= failure;
        _stopping = true;
        _stallCheckDeadline = long.MaxValue;
        foreach (var application in _applications)
            if (application.ReserveFailureReportUnderLock())
                continuations.Add(
                    (static state => ((ApplicationSource)state!).ReportPoolFailure(), application)
                );
        DispatchApplicationsUnderLock();
        NotifyAllUnderLock();
        if (!receiverExited)
        {
            // Only the receiver can tear down a poller that is currently in Wait.
            WakeUnderLock();
            return continuations;
        }
        var failures = new ZLinkFailureCollector(_failure);
        if (_poller is not null)
            failures.Capture(_poller.Clear);
        if (_wake is not null)
            failures.Capture(_wake.Dispose);
        _wake = null;
        if (_poller is not null)
            failures.Capture(_poller.Dispose);
        _poller = null!;
        _failure = failures.BuildException()!;
        foreach (var source in _sources)
        {
            source.Closing = true;
            source.Failure = _failure;
            source.Removed.TrySetException(_failure);
            source.ResolveRegistrationWaiterUnderLock();
            if (source.Continuation is { } callback)
                continuations.Add((callback, source.ContinuationState));
            source.Continuation = null;
            source.Waiting = false;
        }
        _sources.Clear();
        _registrations.Clear();
        _dirty.Clear();
        _resuming.Clear();
        _receiveReady.Clear();
        foreach (var source in _deadlines)
            source.DeadlineIndex = -1;
        _deadlines.Clear();
        return continuations;
    }

    private static ZLinkProcessExecutionPool Acquire(Func<IPoller>? factory = null)
    {
        lock (ProcessGate)
        {
            if (_current is { } current)
                lock (current._gate)
                    if (!current._stopping)
                    {
                        current._references++;
                        return current;
                    }
            var pool = new ZLinkProcessExecutionPool(
                factory,
                _current?._joined.Task ?? Task.CompletedTask
            );
            lock (pool._gate)
                pool._references++;
            _current = pool;
            return pool;
        }
    }

    internal static ReceiveSource CreateReceiveSource(Func<IPoller>? factory = null)
    {
        var pool = Acquire(factory);
        lock (pool._gate)
        {
            var source = new ReceiveSource(pool, pool._nextSlot++);
            if (pool._failure is { } failure)
            {
                source.Closing = true;
                source.Failure = failure;
                source.Removed.TrySetException(failure);
            }
            else
            {
                pool._sources.Add(source);
                pool._deadlines.EnsureCapacity(pool._sources.Count);
                pool._dirty.EnsureCapacity(pool._sources.Count);
                pool._resuming.EnsureCapacity(pool._sources.Count);
                pool._receiveReady.EnsureCapacity(pool._sources.Count);
                pool._dirty.Add(source);
            }
            pool.WakeUnderLock();
            return source;
        }
    }

    internal static void CollectRunning(IZLinkRuntimeFailureReporter owner, List<string> items)
    {
        ZLinkProcessExecutionPool? pool;
        lock (ProcessGate)
            pool = _current;
        if (pool is null)
            return;
        lock (pool._gate)
        {
            foreach (var worker in pool._workers)
                worker.Turn.Source?.Describe(owner, items, worker.Turn);
            foreach (var source in pool._applications)
                source.CollectRetained(owner, items);
        }
    }

    internal static ApplicationSource CreateApplicationSource(
        Func<ApplicationTurn, ValueTask> turn,
        Action<Exception> report,
        Func<IPoller>? factory = null,
        int maximumConcurrentTurns = 1,
        Func<bool>? hasMoreWork = null,
        IZLinkRuntimeFailureReporter? owner = null,
        string? name = null
    )
    {
        var pool = Acquire(factory);
        lock (pool._gate)
        {
            var source = new ApplicationSource(
                pool,
                turn,
                report,
                maximumConcurrentTurns,
                hasMoreWork,
                owner,
                name
            );
            pool._applications.Add(source);
            if (source.ReserveFailureReportUnderLock())
                ThreadPool.UnsafeQueueUserWorkItem(
                    static app => app.ReportPoolFailure(),
                    source,
                    false
                );
            return source;
        }
    }

    private void BeginStopUnderLock()
    {
        if (_stopping)
            return;
        _stopping = true;
        _stallCheckDeadline = long.MaxValue;
        ResolveAllRegistrationWaitersUnderLock();
        WakeUnderLock();
        NotifyAllUnderLock();
    }

    private void ResolveAllRegistrationWaitersUnderLock()
    {
        foreach (var source in _sources)
            source.ResolveRegistrationWaiterUnderLock();
    }

    private Task ReleaseUnderLock()
    {
        if (--_references != 0)
            return Task.CompletedTask;
        BeginStopUnderLock();
        return _joined.Task;
    }

    private void WakeUnderLock() => _wake?.Start(ReceiveWakeInterval, WakeFireCount);

    private void ArmStallCheckUnderLock()
    {
        if (_stopping || _stallCheckDeadline != long.MaxValue)
            return;
        _stallCheckDeadline = Stopwatch.GetTimestamp() + StallCheckIntervalTicks;
        if (!ReferenceEquals(_receiving, this))
            WakeUnderLock();
    }

    private void CheckStalledApplicationsUnderLock(long now)
    {
        if (_stopping || _stallCheckDeadline > now)
            return;
        _stallCheckDeadline = long.MaxValue;
        var rearm = false;
        foreach (var application in _applications)
        {
            if (application.EscalateIfStalledUnderLock())
                rearm = true;
        }
        if (rearm)
            _stallCheckDeadline = now + StallCheckIntervalTicks;
    }

    private void NotifyWorkerUnderLock(Worker worker)
    {
#if DEBUG
        _wakeRequests++;
#endif
        worker.Wake.Set();
    }

    private void NotifyAllUnderLock()
    {
        foreach (var worker in _workers)
            NotifyWorkerUnderLock(worker);
    }

    private void DispatchApplicationsUnderLock(Worker? currentWorker = null)
    {
        // A failed generation no longer owns dedicated workers. Keep its source
        // reservations and concurrency accounting until their owners dispose them.
        if (_stopping && _failure is not null)
        {
            while (TakeApplicationUnderLock() is { } source)
                source.QueueFallback();
            return;
        }
        while (!_stopping && _idle.First is { } entry)
        {
            var application = TakeApplicationUnderLock();
            if (application is null)
                return;
            var worker = entry.Value;
            _idle.Remove(entry);
            worker.Application = application;
            if (!ReferenceEquals(worker, currentWorker))
            {
                worker.UnclaimedWake = true;
                application.UnclaimedWakes++;
                NotifyWorkerUnderLock(worker);
            }
        }
    }

    private void ReleaseWorkerUnderLock(Worker worker)
    {
        if (worker.IdleEntry.List is not null)
            _idle.Remove(worker.IdleEntry);
        if (worker.Application is { } reserved)
        {
            worker.Application = null;
            if (worker.UnclaimedWake)
            {
                worker.UnclaimedWake = false;
                reserved.UnclaimedWakes--;
            }
            // TakeApplicationUnderLock already charged this turn to Running.
            if (_failure is not null)
                reserved.QueueFallback();
            else
                reserved.CompleteUnderLock();
        }
    }

    private void RunWorker(Worker worker)
    {
        worker.Thread = Thread.CurrentThread;
        _currentTurn = worker.Turn;
        ApplicationSource? completed = null;
        try
        {
            while (true)
            {
                ApplicationSource? application;
                bool park;
                lock (_gate)
                {
                    if (completed is not null)
                    {
                        var finished = completed;
                        completed = null;
                        worker.Turn.Handler = null;
                        worker.Turn.Started = 0;
                        worker.Turn.Source = null;
                        if (!_stopping && !worker.Receiving && worker.IdleEntry.List is null)
                            _idle.AddFirst(worker.IdleEntry);
                        finished.CompleteUnderLock(worker);
                    }
                    if (_stopping && (!worker.Receiving || _poller is null))
                        return;
                    if (!worker.Receiving && worker.Application is null)
                    {
                        // Most recently idle first: a finishing worker takes queued work without a wake.
                        if (worker.IdleEntry.List is null)
                            _idle.AddFirst(worker.IdleEntry);
                        DispatchApplicationsUnderLock(worker);
                    }
                    application = worker.Application;
                    worker.Application = null;
                    if (worker.UnclaimedWake && application is not null)
                    {
                        worker.UnclaimedWake = false;
                        application.UnclaimedWakes--;
                    }
                    worker.Turn.Source = application;

                    park = !worker.Receiving && application is null;
#if DEBUG
                    if (park)
                        _parkedWorkers++;
#endif
                }
                if (park)
                {
#if DEBUG
                    try
                    {
                        worker.Wake.WaitOne();
                    }
                    finally
                    {
                        lock (_gate)
                        {
                            _parkedWorkers--;
                            if (worker.Receiving)
                                _receiverWakes++;
                            else
                                _applicationWakes++;
                        }
                    }
                    worker.Application?.BeforeClaim?.Invoke();
#else
                    worker.Wake.WaitOne();
#endif
                    continue;
                }
                if (worker.Receiving)
                {
                    _receiving = this;
                    try
                    {
                        Receive();
                    }
                    finally
                    {
                        _receiving = null;
                    }
                    return;
                }
                if (application is not null && application.RunInline(worker.Turn))
                    completed = application;
            }
        }
        catch (Exception failure)
        {
            FailPool(failure, worker.Receiving);
        }
        finally
        {
            _currentTurn = null;
            lock (_gate)
            {
                if (completed is not null)
                {
                    var finished = completed;
                    completed = null;
                    worker.Turn.Handler = null;
                    worker.Turn.Started = 0;
                    worker.Turn.Source = null;
                    try
                    {
                        finished.CompleteUnderLock();
                    }
                    finally
                    {
                        ReleaseWorkerUnderLock(worker);
                    }
                }
                else
                    ReleaseWorkerUnderLock(worker);
            }
            try
            {
                worker.Turn.Dispose();
            }
            catch (Exception failure)
            {
                FailPool(failure);
            }
            finally
            {
                WorkerExited();
            }
        }
    }

    private ApplicationSource? TakeApplicationUnderLock()
    {
        for (var entry = _ready.First; entry is not null; entry = entry.Next)
        {
            var application = entry.Value;
            if (application.Running >= application.MaximumConcurrentTurns)
                continue;
            application.Running++;
            if (--application._pendingSignals <= 0)
            {
                application._pendingSignals = 0;
                _ready.Remove(entry);
            }
            return application;
        }
        return null;
    }

    private void Receive()
    {
        var readySources = _receiveReady;
        while (true)
        {
            TimeSpan timeout = Timeout.InfiniteTimeSpan;
            List<(Action<object?> Callback, object? State)>? failedContinuations = null;
            var terminating = false;
            lock (_gate)
            {
                while (_dirty.Count != 0)
                {
                    var enumerator = _dirty.GetEnumerator();
                    enumerator.MoveNext();
                    var source = enumerator.Current;
                    _dirty.Remove(source);
                    ApplySourceUnderLock(source);
                }
                if (_stopping)
                {
                    if (_failure is { } failure)
                        failedContinuations = FailPoolUnderLock(failure, receiverExited: true);
                    else
                    {
                        ResolveAllRegistrationWaitersUnderLock();
                        _poller.Remove(_wake!);
                        _wake!.Dispose();
                        _wake = null;
                        _poller.Dispose();
                        _poller = null!;
                    }
                    terminating = true;
                    NotifyAllUnderLock();
                }
                if (!terminating)
                {
                    var now = Stopwatch.GetTimestamp();
                    CheckStalledApplicationsUnderLock(now);
                    CollectReadySourcesUnderLock(readySources, now);
                    if (readySources.Count != 0)
                        timeout = TimeSpan.Zero;
                    else
                    {
                        var earliest =
                            _deadlines.Count != 0 ? _deadlines[0].Deadline : long.MaxValue;
                        if (_stallCheckDeadline < earliest)
                            earliest = _stallCheckDeadline;
                        if (earliest != long.MaxValue)
                        {
                            var remaining = Stopwatch.GetElapsedTime(now, earliest);
                            timeout = remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero;
                        }
                    }
                    if (_events.Length != _registrations.Count + 1)
                        _events = new PollEvent[_registrations.Count + 1];
                }
            }
            if (terminating)
            {
                NotifyFailedSources(failedContinuations);
                return;
            }
            var count = _poller.Wait(_events, timeout);
            lock (_gate)
            {
                for (var index = 0; index < count; index++)
                {
                    var item = _events[index];
                    if (item.SourceKind == PollSourceKind.Timer && item.Slot == 0)
                    {
                        _wake!.Recv();
                        continue;
                    }
                    if (!_registrations.TryGetValue(item.Slot, out var registration))
                        continue;
                    var source = registration.Source;
                    if (!source.Waiting || source.Continuation is null)
                        continue;
                    source.Events.Add(
                        new ReceiveEvent(item.SourceKind, registration.LocalSlot, item.Revents)
                    );
                    readySources.Add(source);
                }
                var now = Stopwatch.GetTimestamp();
                CheckStalledApplicationsUnderLock(now);
                CollectReadySourcesUnderLock(readySources, now);
            }
            // Completing these waits resumes only the finite source turn. Every source
            // reaches its next readiness/permit/management await on this receive resource.
            foreach (var source in readySources)
            {
                Action<object?>? continuation;
                object? continuationState;
                int received;
                lock (_gate)
                {
                    continuation = source.Continuation;
                    continuationState = source.ContinuationState;
                    source.Continuation = null;
                    source.Waiting = false;
                    RemoveDeadlineUnderLock(source);
                    _resuming.Remove(source);
                    if (!source.Resuming)
                        source.Woken = false;
                    received = source.Events.Count;
                    for (
                        var index = 0;
                        index < Math.Min(received, source.Destination!.Length);
                        index++
                    )
                        source.Destination![index] = source.Events[index];
                    source.Events.Clear();
                    source.Received = Math.Min(received, source.Destination!.Length);
                }
                try
                {
                    continuation?.Invoke(continuationState);
                }
                finally
                {
                    lock (_gate)
                    {
                        if (source.Closing)
                            source.Removed.TrySetResult();
                        else if (!source.Waiting || source.Continuation is null)
                            _dirty.Add(source);
                    }
                }
            }
            readySources.Clear();
        }
    }

    private void CollectReadySourcesUnderLock(HashSet<ReceiveSource> ready, long now)
    {
        foreach (var source in _resuming)
            ready.Add(source);
        _resuming.Clear();
        while (_deadlines.Count != 0 && _deadlines[0].Deadline <= now)
        {
            var due = _deadlines[0];
            RemoveDeadlineUnderLock(due);
            ready.Add(due);
        }
    }

    private static bool Earlier(ReceiveSource left, ReceiveSource right) =>
        left.Deadline < right.Deadline || left.Deadline == right.Deadline && left.Id < right.Id;

    private void AddDeadlineUnderLock(ReceiveSource source)
    {
        source.DeadlineIndex = _deadlines.Count;
        _deadlines.Add(source);
        SiftDeadlineUp(source.DeadlineIndex);
    }

    private void RemoveDeadlineUnderLock(ReceiveSource source)
    {
        var index = source.DeadlineIndex;
        if (index < 0)
            return;
        source.DeadlineIndex = -1;
        var last = _deadlines[^1];
        _deadlines.RemoveAt(_deadlines.Count - 1);
        if (index == _deadlines.Count)
            return;
        _deadlines[index] = last;
        last.DeadlineIndex = index;
        if (index > 0 && Earlier(last, _deadlines[(index - 1) / 2]))
            SiftDeadlineUp(index);
        else
            SiftDeadlineDown(index);
    }

    private void SiftDeadlineUp(int index)
    {
        while (index > 0)
        {
            var parent = (index - 1) / 2;
            if (!Earlier(_deadlines[index], _deadlines[parent]))
                return;
            SwapDeadline(index, parent);
            index = parent;
        }
    }

    private void SiftDeadlineDown(int index)
    {
        while (index * 2 + 1 < _deadlines.Count)
        {
            var child = index * 2 + 1;
            if (child + 1 < _deadlines.Count && Earlier(_deadlines[child + 1], _deadlines[child]))
                child++;
            if (!Earlier(_deadlines[child], _deadlines[index]))
                return;
            SwapDeadline(index, child);
            index = child;
        }
    }

    private void SwapDeadline(int left, int right)
    {
        (_deadlines[left], _deadlines[right]) = (_deadlines[right], _deadlines[left]);
        _deadlines[left].DeadlineIndex = left;
        _deadlines[right].DeadlineIndex = right;
    }

    private void ApplySourceUnderLock(ReceiveSource source)
    {
        foreach (var registration in source.Registrations)
        {
            if (source.Closing)
            {
                if (registration.Registered)
                {
                    if (registration.Target is IZlinkSocket socket)
                        _poller.Remove(socket);
                    else
                        _poller.Remove((ISocketMonitor)registration.Target);
                    _registrations.Remove(registration.Slot);
                    registration.Registered = false;
                }
                continue;
            }
            if (_stopping)
                continue;
            var mask =
                source.Waiting && source.Continuation is not null && source.Destination!.Length != 0
                    ? registration.Events
                    : registration.Events & PollEventFlags.PollCompletion;
            if (!registration.Registered)
            {
                if (registration.Target is IZlinkSocket socket)
                    _poller.Add(socket, mask, registration.Slot);
                else
                    _poller.Add((ISocketMonitor)registration.Target, mask, registration.Slot);
                _registrations.Add(registration.Slot, registration);
                registration.Registered = true;
                registration.Applied = mask;
            }
            else if (registration.Applied != mask)
            {
                if (registration.Target is IZlinkSocket socket)
                    _poller.Modify(socket, mask);
                else
                    _poller.Modify((ISocketMonitor)registration.Target, mask);
                registration.Applied = mask;
            }
        }
        if (source.Closing)
        {
            _sources.Remove(source);
            RemoveDeadlineUnderLock(source);
            _resuming.Remove(source);
            source.Failure ??= new ObjectDisposedException(nameof(ReceiveSource));
            if (source.Waiting && source.Continuation is not null)
                _receiveReady.Add(source);
            else
                source.Removed.TrySetResult();
        }
        source.ResolveRegistrationWaiterUnderLock();
    }

    internal sealed class Worker
    {
        internal Thread? Thread;
        internal readonly ApplicationTurn Turn = new();
        internal bool Receiving { get; init; }
        internal readonly AutoResetEvent Wake = new(false);
        internal readonly LinkedListNode<Worker> IdleEntry;
        internal ApplicationSource? Application;
        internal bool UnclaimedWake;

        internal Worker() => IdleEntry = new(this);
    }

    internal sealed class Registration(
        ReceiveSource source,
        object target,
        PollEventFlags events,
        nuint localSlot,
        nuint slot
    )
    {
        internal readonly ReceiveSource Source = source;
        internal readonly object Target = target;
        internal PollEventFlags Events = events;
        internal readonly nuint LocalSlot = localSlot;
        internal readonly nuint Slot = slot;
        internal PollEventFlags Applied;
        internal bool Registered;
    }

    internal readonly record struct ReceiveEvent(
        PollSourceKind SourceKind,
        nuint Slot,
        PollEventFlags Revents
    );

    internal sealed class ReceiveSource(ZLinkProcessExecutionPool pool, nuint id)
        : IAsyncDisposable,
            IValueTaskSource<int>,
            IValueTaskSource
    {
        internal readonly nuint Id = id;
        internal readonly List<Registration> Registrations = [];
        internal readonly List<ReceiveEvent> Events = [];
        internal readonly TaskCompletionSource Removed = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        internal bool Waiting;
        internal Action<object?>? Continuation;
        internal object? ContinuationState;
        internal int Received;
        internal ReceiveEvent[]? Destination;
        internal long Deadline;
        internal int DeadlineIndex = -1;
        internal bool Woken;

        // A resume returns to the receive role only, so it leaves a wake for the next wait.
        internal bool Resuming;
        internal bool Closing;
        internal Exception? Failure;
        internal bool IsTerminated => Closing;
        private Task? _dispose;
        private TaskCompletionSource? _registrationWaiter;
        private CancellationToken _cancellationToken;
        private CancellationTokenRegistration _wakeOnStop;

        internal void SetCancellationToken(CancellationToken token)
        {
            if (_cancellationToken == token)
                return;
            _wakeOnStop.Dispose();
            _cancellationToken = token;
            _wakeOnStop = token.UnsafeRegister(
                static state => ((ReceiveSource)state!).Wake(),
                this
            );
        }

        internal void Add(IZlinkSocket socket, PollEventFlags events, nuint slot) =>
            AddCore(socket, events, slot);

        internal void Add(ISocketMonitor monitor, PollEventFlags events, nuint slot) =>
            AddCore(monitor, events, slot);

        // Single registration barrier for callers that submit async operations
        // requiring PollCompletion ownership (CompletionOwner.EnsurePublicOwner)
        // immediately after ReceiveSource.Add.
        internal ValueTask WaitRegisteredAsync(CancellationToken cancellationToken = default)
        {
            Task waitTask;
            lock (pool._gate)
            {
                if (GetRegistrationStopFailureUnderLock() is { } stopFailure)
                    return ValueTask.FromException(stopFailure);
                if (AllRegisteredUnderLock())
                    return ValueTask.CompletedTask;
                if (ReferenceEquals(_receiving, pool))
                {
                    pool.ApplySourceUnderLock(this);
                    return GetRegistrationStopFailureUnderLock() is { } applyFailure
                        ? ValueTask.FromException(applyFailure)
                        : ValueTask.CompletedTask;
                }
                _registrationWaiter ??= new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                waitTask = _registrationWaiter.Task;
                pool._dirty.Add(this);
                pool.WakeUnderLock();
            }
            return cancellationToken.CanBeCanceled
                ? new ValueTask(waitTask.WaitAsync(cancellationToken))
                : new ValueTask(waitTask);
        }

        internal void WaitRegistered()
        {
            var pending = WaitRegisteredAsync();
            if (!pending.IsCompleted)
                pending.AsTask().GetAwaiter().GetResult();
            else
                pending.GetAwaiter().GetResult();
        }

        private Exception? GetRegistrationStopFailureUnderLock() =>
            Failure
            ?? (
                Closing || pool._stopping
                    ? new ObjectDisposedException(nameof(ReceiveSource))
                    : null
            );

        internal bool AllRegisteredUnderLock()
        {
            foreach (var item in Registrations)
                if (!item.Registered)
                    return false;
            return true;
        }

        // Single decider for settling _registrationWaiter across failure,
        // source close, normal pool stop, and completed registration.
        internal void ResolveRegistrationWaiterUnderLock()
        {
            if (_registrationWaiter is null)
                return;
            if (GetRegistrationStopFailureUnderLock() is { } stopFailure)
            {
                var waiter = _registrationWaiter;
                _registrationWaiter = null;
                waiter.TrySetException(stopFailure);
                return;
            }
            if (AllRegisteredUnderLock())
            {
                var waiter = _registrationWaiter;
                _registrationWaiter = null;
                waiter.TrySetResult();
            }
        }

        private void AddCore(object target, PollEventFlags events, nuint slot)
        {
            lock (pool._gate)
            {
                if (Failure is { } failure)
                    System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure).Throw();
                ObjectDisposedException.ThrowIf(Closing, this);
                Registrations.Add(new Registration(this, target, events, slot, pool._nextSlot++));
                Events.EnsureCapacity(Registrations.Count);
                pool._dirty.Add(this);
                pool.WakeUnderLock();
            }
        }

        internal void Modify(IZlinkSocket socket, PollEventFlags events)
        {
            lock (pool._gate)
            {
                Registration? registration = null;
                foreach (var item in Registrations)
                    if (ReferenceEquals(item.Target, socket))
                    {
                        registration = item;
                        break;
                    }
                if (registration is null)
                    throw new InvalidOperationException("The receive socket is not registered.");
                if (ReferenceEquals(_receiving, pool) && registration.Registered)
                {
                    pool._poller.Modify(socket, events);
                    registration.Applied = events;
                }
                registration.Events = events;
                pool._dirty.Add(this);
                if (!ReferenceEquals(_receiving, pool))
                    pool.WakeUnderLock();
            }
        }

        internal ValueTask<int> WaitAsync(ReceiveEvent[] events, TimeSpan timeout) =>
            WaitAsync(events, timeout, resuming: false);

        private ValueTask<int> WaitAsync(ReceiveEvent[] events, TimeSpan timeout, bool resuming)
        {
            lock (pool._gate)
            {
                if (Failure is { } failure)
                    System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure).Throw();
                ObjectDisposedException.ThrowIf(Closing, this);
                if (Waiting)
                    throw new InvalidOperationException("A receive source already has a waiter.");
                Destination = events;
                Deadline =
                    timeout == Timeout.InfiniteTimeSpan
                        ? long.MaxValue
                        : (long)
                            Int128.Min(
                                long.MaxValue,
                                Stopwatch.GetTimestamp()
                                    + (Int128)timeout.Ticks
                                        * Stopwatch.Frequency
                                        / TimeSpan.TicksPerSecond
                            );
                // Inline continuations belong to the receive role, never the CLR pool.
                Waiting = true;
                Resuming = resuming;
                return new ValueTask<int>(this, 0);
            }
        }

        public ValueTaskSourceStatus GetStatus(short token) => ValueTaskSourceStatus.Pending;

        public int GetResult(short token)
        {
            if (Failure is { } error)
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(error).Throw();
            return Received;
        }

        public void OnCompleted(
            Action<object?> continuation,
            object? state,
            short token,
            ValueTaskSourceOnCompletedFlags flags
        )
        {
            lock (pool._gate)
            {
                if (Failure is not null)
                {
                    ThreadPool.QueueUserWorkItem(
                        static value => value.Callback(value.State),
                        (Callback: continuation, State: state),
                        false
                    );
                    return;
                }
                Continuation = continuation;
                ContinuationState = state;
                pool._dirty.Add(this);
                if (Woken || Deadline <= Stopwatch.GetTimestamp())
                    pool._resuming.Add(this);
                else if (Deadline != long.MaxValue)
                    pool.AddDeadlineUnderLock(this);
                if (!ReferenceEquals(_receiving, pool))
                    pool.WakeUnderLock();
            }
        }

        internal ValueTask WaitForWakeAsync(CancellationToken cancellationToken)
        {
            SetCancellationToken(cancellationToken);
            _ = WaitAsync([], Timeout.InfiniteTimeSpan);
            return new ValueTask(this, 0);
        }

        internal ValueTask ResumeAsync()
        {
            if (ReferenceEquals(_receiving, pool))
                return ValueTask.CompletedTask;
            _ = WaitAsync(Array.Empty<ReceiveEvent>(), TimeSpan.Zero, resuming: true);
            return new ValueTask(this, 0);
        }

        void IValueTaskSource.GetResult(short token) => _ = GetResult(token);

        internal void Wake()
        {
            lock (pool._gate)
            {
                if (Closing)
                    return;
                Woken = true;
                if (Waiting && Continuation is not null)
                    pool._resuming.Add(this);
                pool.WakeUnderLock();
            }
        }

        public ValueTask DisposeAsync()
        {
            lock (pool._gate)
                return new ValueTask(
                    _dispose ??= ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(
                        DisposeLaterAsync
                    )
                );
        }

        private async Task DisposeLaterAsync()
        {
            await Task.Yield();
            await DisposeCoreAsync().ConfigureAwait(false);
        }

        private async Task DisposeCoreAsync()
        {
            lock (pool._gate)
            {
                Closing = true;
                ResolveRegistrationWaiterUnderLock();
                pool._dirty.Add(this);
                pool.WakeUnderLock();
            }
            try
            {
                await Removed.Task.ConfigureAwait(false);
            }
            finally
            {
                _wakeOnStop.Dispose();
                Task joined;
                lock (pool._gate)
                    joined = pool.ReleaseUnderLock();
                await joined.ConfigureAwait(false);
            }
        }
    }

    // These are the old persistent pump worker's reusable batches/results, now
    // attached to process resources. Async suspension transfers their ownership.
    // These are the pump's existing task and record lists. Only the diagnostic
    // reader traverses the links. Completion still belongs to the retained turn.
    internal sealed class RouteBatch(int capacity) : List<ZLinkBackendRouteReceived>(capacity)
    {
        internal List<ZLinkBackendRouteReceived>? Previous;
    }

    internal sealed class MeshPending : List<Task>
    {
        internal volatile List<ZLinkBackendRouteReceived>? Routes;
        internal volatile MeshPending? NextClaim;

        internal bool Collect(List<string> items)
        {
            var count = items.Count;
            for (MeshPending? claim = this; claim is not null; claim = claim.NextClaim)
            for (
                var batch = claim.Routes;
                batch is not null;
                batch = (batch as RouteBatch)?.Previous
            )
                foreach (var record in batch)
                    record.CollectRunning(items);
            return count != items.Count;
        }
    }

    internal sealed class ApplicationTurn : IDisposable
    {
        internal long Started;
        internal string? Handler;
        internal ApplicationSource? Source;
        internal MeshReadyBatch Ready = new();
        internal MeshReceiveBatch Received = new();
        internal MeshPending Pending = [];

        internal void Transfer()
        {
            Ready = new MeshReadyBatch();
            Received = new MeshReceiveBatch();
        }

        public void Dispose()
        {
            Ready.Dispose();
            Received.Dispose();
        }
    }

    // The source owns these diagnostic slots under its existing retained-count lock.
    // Index zero is reserved for an unobserved call.
    internal struct RunningCalls
    {
        internal readonly record struct Ticket(int Index, uint Generation);

        private (
            long Started,
            int Next,
            uint Generation,
            string? Name,
            MeshPending? Mesh
        )[]? _slots;
        private int _free;
        private int _used;

        internal Ticket Start(long started, string? name = null, MeshPending? mesh = null)
        {
            int index;
            if (_free == 0)
            {
                index = ++_used;
                if (_slots is null || index > _slots.Length)
                    Array.Resize(ref _slots, Math.Max(8, _used * 2));
            }
            else
            {
                index = _free;
                _free = _slots![index - 1].Next;
            }
            ref var slot = ref _slots![index - 1];
            slot.Next = -1;
            slot.Started = started;
            slot.Name = name;
            slot.Mesh = mesh;
            return new(index, ++slot.Generation);
        }

        internal void Finish(Ticket ticket)
        {
            if (ticket.Index == 0)
                return;
            ref var slot = ref _slots![ticket.Index - 1];
            if (slot.Next != -1 || slot.Generation != ticket.Generation)
                return;
            slot.Name = null;
            slot.Mesh = null;
            slot.Next = _free;
            _free = ticket.Index;
        }

        internal void Collect(List<string> items, string? name)
        {
            for (var i = 0; i < _used; i++)
                if (_slots![i].Next == -1 && _slots[i].Mesh?.Collect(items) != true)
                    items.Add(
                        $"host handler {name} {_slots[i].Name} {Environment.TickCount64 - _slots[i].Started}ms"
                    );
        }
    }

    internal sealed class ApplicationSource(
        ZLinkProcessExecutionPool pool,
        Func<ApplicationTurn, ValueTask> turn,
        Action<Exception> report,
        int maximumConcurrentTurns,
        Func<bool>? hasMoreWork = null,
        IZLinkRuntimeFailureReporter? owner = null,
        string? name = null
    ) : IAsyncDisposable
    {
#if DEBUG
        internal ParkingSnapshot Parking => pool.GetParkingSnapshot();
#endif
        private readonly TaskCompletionSource _drained = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        internal readonly int MaximumConcurrentTurns = maximumConcurrentTurns;
        internal readonly LinkedListNode<ApplicationSource> ReadyEntry = new(null!);
        internal Task Completion => _drained.Task;
        private bool _closing;
        internal int Running;
        internal int UnclaimedWakes;
        internal int _pendingSignals;
        private int _retained;
        private Exception? _failure;
        private Task? _dispose;
        private CancellationTokenRegistration _stopRegistration;

        internal void StopOnCancellation(CancellationToken cancellationToken) =>
            _stopRegistration = cancellationToken.UnsafeRegister(
                static state => _ = ((ApplicationSource)state!).ObserveStopAsync(),
                this
            );

        private async Task ObserveStopAsync()
        {
            try
            {
                await DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception error)
            {
                if (!ReferenceEquals(error, PoolFailure))
                    Report(error);
            }
        }

#if DEBUG
        internal Action? BeforeClaim { get; set; }
#endif

        internal bool ReserveFailureReportUnderLock() =>
            pool._failure is not null
            && owner is not null
            && (pool._reportedOwners ??= new(ReferenceEqualityComparer.Instance)).Add(owner);

        internal void ReportPoolFailure()
        {
            if (PoolFailure is { } failure)
                Report(failure);
        }

        internal Exception? PoolFailure => Volatile.Read(ref pool._failure);

        internal void QueueFallback() =>
            ThreadPool.UnsafeQueueUserWorkItem(static app => app.RunFallback(), this, false);

        private void RunFallback()
        {
            using var worker = new ApplicationTurn { Source = this };
            _currentTurn = worker;
            try
            {
                if (RunInline(worker))
                    Complete();
            }
            finally
            {
                _currentTurn = null;
            }
        }

        internal void Signal()
        {
            lock (pool._gate)
            {
                if (_closing)
                    return;
                if (ReadyEntry.List is not null)
                    return;
                _pendingSignals = 1;
                ReadyEntry.Value = this;
                pool._ready.AddLast(ReadyEntry);
                pool.DispatchApplicationsUnderLock();
            }
        }

        // Bounded batch wake-up (spec 08 §4.5 S2): wake at most 1 worker per batch,
        // never waking another while a wake is already pending or unclaimed, and never
        // waking when no queued work remains.
        internal void Signal(int count)
        {
            if (count <= 0)
                return;
            lock (pool._gate)
            {
                if (_closing)
                    return;
                if (hasMoreWork is null)
                {
                    _pendingSignals = Math.Min(MaximumConcurrentTurns, _pendingSignals + count);
                    if (ReadyEntry.List is null)
                    {
                        ReadyEntry.Value = this;
                        pool._ready.AddLast(ReadyEntry);
                    }
                    pool.DispatchApplicationsUnderLock();
                    return;
                }
                var effectiveLimit = Math.Min(MaximumConcurrentTurns, ApplicationWorkerCount);
                var wasRunning = Running > 0;
                var woke = false;
                if (
                    _pendingSignals == 0
                    && UnclaimedWakes == 0
                    && Running < effectiveLimit
                    && hasMoreWork()
                )
                {
                    _pendingSignals = 1;
                    if (ReadyEntry.List is null)
                    {
                        ReadyEntry.Value = this;
                        pool._ready.AddLast(ReadyEntry);
                    }
                    pool.DispatchApplicationsUnderLock();
                    woke = true;
                }
                if (
                    effectiveLimit > 1
                    && Running < effectiveLimit
                    && (count > 1 || (!woke && wasRunning))
                )
                    pool.ArmStallCheckUnderLock();
            }
        }

        internal bool EscalateIfStalledUnderLock()
        {
            if (_closing || pool._stopping || hasMoreWork is null)
                return false;
            var effectiveLimit = Math.Min(MaximumConcurrentTurns, ApplicationWorkerCount);
            if (Running == 0 || Running >= effectiveLimit || !hasMoreWork())
                return false;
            if (_pendingSignals == 0 && UnclaimedWakes == 0)
            {
                _pendingSignals = 1;
                if (ReadyEntry.List is null)
                {
                    ReadyEntry.Value = this;
                    pool._ready.AddLast(ReadyEntry);
                }
                pool.DispatchApplicationsUnderLock();
            }
            return Running < effectiveLimit;
        }

        internal bool RunInline(ApplicationTurn worker)
        {
            try
            {
                var result = turn(worker);
                if (result.IsCompleted)
                {
                    result.GetAwaiter().GetResult();
                    return true;
                }
                _ = ObserveAsync(result);
                return false;
            }
            catch (Exception error)
            {
                Report(error);
                return true;
            }
        }

        private RunningCalls _calls;

        internal void Describe(
            IZLinkRuntimeFailureReporter expected,
            List<string> items,
            ApplicationTurn turn
        )
        {
            if (
                ReferenceEquals(expected, owner)
                && turn.Started != 0
                && !turn.Pending.Collect(items)
            )
                items.Add(
                    $"host handler {name} {turn.Handler} {Environment.TickCount64 - turn.Started}ms"
                );
        }

        internal void CollectRetained(IZLinkRuntimeFailureReporter expected, List<string> items)
        {
            if (ReferenceEquals(expected, owner))
                _calls.Collect(items, name);
        }

        internal void Retain(
            ValueTask result,
            ApplicationTurn? worker = null,
            MeshPending? mesh = null
        )
        {
            RunningCalls.Ticket slot;
            var next = mesh is null ? null : new MeshPending();
            lock (pool._gate)
            {
                _retained++;
                slot =
                    worker is not null && owner is not null
                        ? _calls.Start(worker.Started, worker.Handler, mesh)
                        : default;
                if (worker is not null && next is not null)
                    worker.Pending = next;
            }
            _ = ObserveRetainedAsync(result, slot);
        }

        private async Task ObserveRetainedAsync(ValueTask result, RunningCalls.Ticket slot)
        {
            try
            {
                await result.ConfigureAwait(false);
            }
            catch (Exception error)
            {
                Report(error);
            }
            finally
            {
                lock (pool._gate)
                {
                    _calls.Finish(slot);
                    _retained--;
                    CompleteDrainedUnderLock();
                }
            }
        }

        private void Report(Exception error)
        {
            try
            {
                report(error);
            }
            catch (Exception failure)
            {
                lock (pool._gate)
                    _failure ??= ReferenceEquals(error, failure)
                        ? error
                        : new AggregateException(error, failure);
                ZLinkFrameworkDebugLog.TaskFailure("process-application-report", failure);
            }
        }

        private async Task ObserveAsync(ValueTask result)
        {
            try
            {
                await result.ConfigureAwait(false);
            }
            catch (Exception error)
            {
                Report(error);
            }
            finally
            {
                Complete();
            }
        }

        private void CompleteDrainedUnderLock()
        {
            if (!_closing || ReadyEntry.List is not null || Running != 0 || _retained != 0)
                return;
            if ((_failure ?? pool._failure) is { } error)
                _drained.TrySetException(error);
            else
                _drained.TrySetResult();
        }

        private void Complete()
        {
            lock (pool._gate)
                CompleteUnderLock();
        }

        internal void CompleteUnderLock(Worker? currentWorker = null)
        {
            Running--;
            if (hasMoreWork is not null)
            {
                if (!hasMoreWork())
                {
                    _pendingSignals = 0;
                    if (ReadyEntry.List is not null)
                        pool._ready.Remove(ReadyEntry);
                }
                else if (ReadyEntry.List is null && !_closing)
                {
                    _pendingSignals = Math.Max(_pendingSignals, 1);
                    ReadyEntry.Value = this;
                    pool._ready.AddLast(ReadyEntry);
                }
            }
            CompleteDrainedUnderLock();
            pool.DispatchApplicationsUnderLock(currentWorker);
        }

        public ValueTask DisposeAsync()
        {
            lock (pool._gate)
            {
                if (_dispose is null)
                {
                    _closing = true;
                    CompleteDrainedUnderLock();
                    _dispose = ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(
                        DisposeLaterAsync
                    );
                }
                return new ValueTask(_dispose);
            }
        }

        private async Task DisposeLaterAsync()
        {
            await Task.Yield();
            await DisposeCoreAsync().ConfigureAwait(false);
        }

        private async Task DisposeCoreAsync()
        {
            try
            {
                await _drained.Task.ConfigureAwait(false);
            }
            finally
            {
                _stopRegistration.Dispose();
                Task joined;
                lock (pool._gate)
                {
                    pool._applications.Remove(this);
                    joined = pool.ReleaseUnderLock();
                }
                await joined.ConfigureAwait(false);
            }
        }
    }
}
