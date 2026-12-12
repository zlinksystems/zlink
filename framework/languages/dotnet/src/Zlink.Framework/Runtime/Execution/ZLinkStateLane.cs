using System.Collections.Concurrent;

namespace Zlink.Framework.Runtime.Execution;

/// <summary>
/// Single-owner execution lane for a component's mutable state.
/// </summary>
/// <remarks>
/// <para>
/// A component that owns state runs every read and write of that state through one lane. The lane
/// executes at most one work item at a time, so the state needs no lock and its collections stay
/// plain <see cref="Dictionary{TKey,TValue}"/> — ownership is what makes them safe, not a gate.
/// </para>
/// <para>
/// This exists because <c>lock</c> cannot span <c>await</c>. Any component that guards state with a
/// gate and then does asynchronous work has to release the gate first, which turns every async
/// boundary into "snapshot, release, act on a value that may already be stale". That shape is
/// forced by the mechanism, not chosen, and it is the source of the intermittent route/session
/// failures this design replaces. Inside a lane turn there is no release point, so no snapshot.
/// </para>
/// <para>
/// A lane is <b>not</b> reentrant. Calling <see cref="RunAsync{T}"/> from inside a lane turn on the
/// same lane would deadlock, so it throws <see cref="InvalidOperationException"/> at the call site
/// instead. Code reached from a turn must call the component's private state methods directly
/// rather than re-entering through its public surface.
/// </para>
/// <para>
/// Use this for state ownership. Spot and Actor <i>execution</i> keeps using
/// <see cref="ZLinkSerialExecutionQueue"/>, which additionally carries relocation sealing and
/// lifecycle admission that state owners do not need.
/// </para>
/// </remarks>
internal sealed class ZLinkStateLane : IAsyncDisposable
{
#if DEBUG
    internal static readonly AsyncLocal<Action<string, ZLinkStateLane?>?> WorkObserver = new();
#endif

    [System.Diagnostics.Conditional("DEBUG")]
    private void ObserveEntry()
    {
#if DEBUG
        WorkObserver.Value?.Invoke("lane-entry", this);
#endif
    }

    [System.Diagnostics.Conditional("DEBUG")]
    internal static void ObserveWork(string stage)
    {
#if DEBUG
        WorkObserver.Value?.Invoke(stage, Current);
#endif
    }

    private ConcurrentQueue<LaneWork>? _mailbox;
    private TaskCompletionSource? _completed;

    private ConcurrentQueue<LaneWork> Mailbox =>
        LazyInitializer.EnsureInitialized(ref _mailbox, static () => new());

    internal int QueuedWorkCount => Volatile.Read(ref _mailbox)?.Count ?? 0;

    private bool HasQueuedWork => Volatile.Read(ref _mailbox) is { IsEmpty: false };

    private int _scheduled;
    private int _closed;

    /// <summary>Tracks which lane the calling code is currently executing on.</summary>
    /// <remarks>
    /// Only used to turn reentrancy into a diagnosable exception instead of a hang. It is
    /// <see cref="AsyncLocal{T}"/> so it survives the awaits inside a single turn.
    /// </remarks>
    private static readonly AsyncLocal<ZLinkStateLane?> CurrentLane = new();

    [ThreadStatic]
    private static (ZLinkStateLane? Lane, ZLinkStateLane? FlowedLane) _synchronousTurn;

    [ThreadStatic]
    private static Stack<(
        ZLinkStateLane? Lane,
        ZLinkStateLane? FlowedLane
    )>? _outerSynchronousTurns;

    /// <summary>The lane whose turn the calling code is running on, if any.</summary>
    internal static ZLinkStateLane? Current
    {
        get
        {
            var flowedLane = CurrentLane.Value;
            var turn = _synchronousTurn;
            // A new flowed lane means an inline async turn entered after the synchronous turn.
            return turn.Lane is not null && ReferenceEquals(turn.FlowedLane, flowedLane)
                ? turn.Lane
                : flowedLane;
        }
    }

    /// <summary>Whether this lane owns a turn in the current execution.</summary>
    internal bool IsOnLane
    {
        get
        {
            if (
                ReferenceEquals(CurrentLane.Value, this)
                || ReferenceEquals(_synchronousTurn.Lane, this)
            )
                return true;

            if (_outerSynchronousTurns is { Count: > 0 } outerTurns)
                foreach (var turn in outerTurns)
                    if (ReferenceEquals(turn.Lane, this))
                        return true;

            return false;
        }
    }

    /// <summary>Runs <paramref name="work"/> on the lane and returns its result.</summary>
    /// <exception cref="InvalidOperationException">
    /// The caller is already on this lane. A lane turn cannot wait for another turn of the same
    /// lane, so this would otherwise hang.
    /// </exception>
    /// <exception cref="ObjectDisposedException">The lane is closed.</exception>
    internal ValueTask<T> RunAsync<T>(Func<T> work)
    {
        ArgumentNullException.ThrowIfNull(work);
        return RunAsync(static work => work(), work);
    }

    /// <summary>
    /// Runs <paramref name="work"/> with its <paramref name="state"/> on the lane; the same turn
    /// as <see cref="RunAsync{T}(Func{T})"/> without a closure for the state.
    /// </summary>
    internal ValueTask<T> RunAsync<TState, T>(Func<TState, T> work, TState state)
    {
        ArgumentNullException.ThrowIfNull(work);
        ObserveEntry();
        ThrowIfReentrant();
        if (Volatile.Read(ref _closed) != 0)
            throw new ObjectDisposedException(nameof(ZLinkStateLane));

        return RunSynchronous(work, null, state);
    }

    /// <summary>
    /// Runs a turn on the caller when the lane has no predecessor, without entering the async
    /// inline wrapper. Returns false when another turn owns the lane or queued work is ahead.
    /// </summary>
    /// <remarks>
    /// The ownership marker for this turn is thread-static, so it does not flow through
    /// <see cref="ExecutionContext"/>. Any callback or continuation that runs inline on this thread
    /// while <paramref name="work"/> runs (a <see cref="CancellationToken.Register(Action)"/> on an
    /// already cancelled token, or a <see cref="TaskCompletionSource"/> completed without
    /// <see cref="TaskCreationOptions.RunContinuationsAsynchronously"/>) observes this lane as owned.
    /// <paramref name="work"/> must therefore be a lane state operation that does not run external
    /// continuations inline; completion signals belong after the turn (spec 06 §5).
    /// </remarks>
    internal bool TryRunSynchronously<TState, T>(Func<TState, T> work, TState state, out T result)
    {
        ArgumentNullException.ThrowIfNull(work);
        ObserveEntry();
        ThrowIfReentrant();
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _closed) != 0, this);
        if (!TryClaimInlineTurn(out var ownsDrain))
        {
            if (ownsDrain && ReleaseDrain())
                _ = DrainAsync();
            result = default!;
            return false;
        }

        try
        {
            if (_synchronousTurn.Lane is not null)
                (_outerSynchronousTurns ??= new()).Push(_synchronousTurn);
            _synchronousTurn = (this, CurrentLane.Value);
            try
            {
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _closed) != 0, this);
                result = work(state);
                return true;
            }
            finally
            {
                _synchronousTurn = _outerSynchronousTurns is { Count: > 0 } outerTurns
                    ? outerTurns.Pop()
                    : default;
            }
        }
        finally
        {
            if (ReleaseDrain())
                _ = DrainAsync();
        }
    }

    // Orders input captured by producers with insertion into the same FIFO.
    // The monitor covers submission only. Lane turns still run under the lane's drain claim.
    internal ValueTask<TResult> EnqueueOrderedAsync<TState, TResult>(
        Func<TState> capture,
        Func<TState, TResult> work
    )
    {
        ObserveEntry();
        ThrowIfReentrant();
        ValueTask<TResult> completion;
        var mailbox = Mailbox;
        lock (mailbox)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _closed) != 0, this);
            completion = Enqueue(work, null, capture());
        }
        if (Volatile.Read(ref _scheduled) == 0)
            ScheduleDrain();
        return completion;
    }

    private ValueTask<T> RunSynchronous<TState, T>(
        Func<TState, T>? work,
        Action<TState>? post,
        TState state
    )
    {
        if (TryClaimInlineTurn(out var ownsDrain))
            return InvokeInlineAsync(work, post, state).GetAwaiter().GetResult();

        var completion = Enqueue(work, post, state);
        if (ownsDrain || TryClaimDrain())
            _ = DrainAsync();
        return completion;
    }

    // A caller that found queued work still owns the claim and must arrange its drain.
    private bool TryClaimInlineTurn(out bool ownsDrain)
    {
        ownsDrain = TryClaimDrain();
        return ownsDrain && !HasQueuedWork;
    }

    // The async builder restores the caller context even with suppressed flow.
    // The inner result keeps work failures faulted, as queued ResultWork does.
#pragma warning disable CS1998
    private async ValueTask<ValueTask<T>> InvokeInlineAsync<TState, T>(
        Func<TState, T>? work,
        Action<TState>? post,
        TState state
    )
    {
        await ValueTask.CompletedTask.ConfigureAwait(false);
        try
        {
            if (work is not null)
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _closed) != 0, this);
            CurrentLane.Value = this;
            if (post is not null)
            {
                post(state);
                return default;
            }
            return ValueTask.FromResult(work!(state));
        }
        catch (Exception error)
        {
            if (post is null)
                return ValueTask.FromException<T>(error);
            _ = Task.FromException(error);
            return default;
        }
        finally
        {
            if (ReleaseDrain())
                _ = DrainAsync();
        }
    }
#pragma warning restore CS1998

    private ValueTask<T> Enqueue<TState, T>(
        Func<TState, T>? work,
        Action<TState>? post,
        TState state
    )
    {
        if (post is not null)
        {
            Mailbox.Enqueue(new PostWork<TState>(post, state));
            return default;
        }
        var completion = new ResultWork<TState, T>(work!, state);
        Mailbox.Enqueue(completion);
        return new ValueTask<T>(completion.Task);
    }

    /// <summary>Runs <paramref name="work"/> on the lane.</summary>
    internal ValueTask RunAsync(Action work)
    {
        ArgumentNullException.ThrowIfNull(work);
        var operation = RunAsync(() =>
        {
            work();
            return true;
        });
        if (operation.IsCompletedSuccessfully)
        {
            operation.GetAwaiter().GetResult();
            return ValueTask.CompletedTask;
        }
        return new ValueTask(operation.AsTask());
    }

    /// <summary>
    /// Queues asynchronous work and returns its completion. Submission from this lane is deferred;
    /// callers on the lane must observe the completion without awaiting another turn.
    /// </summary>
    internal ValueTask RunAsync(Func<ValueTask> work)
    {
        ArgumentNullException.ThrowIfNull(work);
        ObserveEntry();
        if (Volatile.Read(ref _closed) != 0)
            return ValueTask.FromException(new ObjectDisposedException(nameof(ZLinkStateLane)));

        var completion = new AsyncWork(work);
        Mailbox.Enqueue(completion);
        ScheduleDrain();
        return new ValueTask(completion.Task);
    }

    /// <summary>
    /// Queues <paramref name="work"/> without waiting for it (spec 06 §5 <c>tryPost</c>). Returns
    /// false when the lane is closed.
    /// </summary>
    /// <remarks>
    /// The work joins the same FIFO as <see cref="RunAsync{T}"/>, so any later turn observes it.
    /// Nobody awaits it, so the work reports its own failures; an escaped exception is published
    /// as an unobserved task fault. A post from a turn of this lane waits for nothing and runs
    /// after that turn.
    /// </remarks>
    internal bool TryPost(Action work)
    {
        ArgumentNullException.ThrowIfNull(work);
        return TryPost(static work => work(), work);
    }

    /// <summary>
    /// Runs an idle turn directly, or queues <paramref name="work"/> with its
    /// <paramref name="state"/> without a closure when the lane has a predecessor.
    /// A post accepted by the entry check always runs, even if the lane closes
    /// before its turn, because callers hand release work to it.
    /// </summary>
    internal bool TryPost<TState>(Action<TState> work, TState state)
    {
        ArgumentNullException.ThrowIfNull(work);
        ObserveEntry();
        if (Volatile.Read(ref _closed) != 0)
            return false;
        _ = RunSynchronous<TState, bool>(null, work, state);
        return true;
    }

    /// <summary>
    /// Throws when the caller is already executing on this lane. Call this from any component
    /// method that will post to the lane, so a reentrant path fails at its source with a name
    /// attached instead of deadlocking somewhere later.
    /// </summary>
    internal void ThrowIfReentrant()
    {
        if (IsOnLane)
            throw new InvalidOperationException(
                "This code already runs on the state lane it is trying to enter. Call the "
                    + "component's private state method directly instead of re-entering its public "
                    + "surface."
            );
    }

    private bool TryClaimDrain() => Interlocked.CompareExchange(ref _scheduled, 1, 0) == 0;

    //  Deferred drain for submissions that must not run turns on the caller's
    //  thread. The worker claims the lane only when it runs; until then any
    //  caller can claim it and drain the same FIFO.
    private void ScheduleDrain() =>
        ThreadPool.UnsafeQueueUserWorkItem(
            static state =>
            {
                if (state.TryClaimDrain())
                    _ = state.DrainAsync();
            },
            this,
            preferLocal: false
        );

    //  Runs with the claim held and keeps it until the mailbox is empty. Turns
    //  queued while it runs are drained by this same owner, as the C++ lane's
    //  drain_loop does, instead of being handed to another ThreadPool worker.
    private async Task DrainAsync()
    {
        CurrentLane.Value = this;
        // The async method builder restores the caller's ExecutionContext on
        // suspension and return; clearing the value would only rebuild the map.
        do
        {
            while (_mailbox is { } mailbox && mailbox.TryDequeue(out var work))
#if DEBUG
                await work.RunObservedAsync().ConfigureAwait(false);
#else
                await work.RunAsync().ConfigureAwait(false);
#endif
        } while (ReleaseDrain());
    }

    //  Returns true when the caller has reclaimed the lane for work queued
    //  after its last turn and must drain it.
    private bool ReleaseDrain()
    {
        // The full fence orders the ownership release before the queue check;
        // otherwise a racing producer and drainer can both miss the wakeup.
        Interlocked.Exchange(ref _scheduled, 0);
        if (HasQueuedWork)
            return TryClaimDrain();
        if (Volatile.Read(ref _closed) != 0 && Volatile.Read(ref _scheduled) == 0)
            _completed?.TrySetResult();
        return false;
    }

    // The producer must serialize this with admission. A turn already claimed by
    // the drainer keeps its completion; a turn removed here never runs.
    internal void FailPending(Exception failure)
    {
        while (_mailbox is { } mailbox && mailbox.TryDequeue(out var work))
            work.Fail(failure);
    }

    // One queued item per turn. The item owns the result signal of its turn, so a
    // queued turn allocates no wrapper closure around the caller's work.
    private abstract class LaneWork
    {
#if DEBUG
        private readonly Action<string, ZLinkStateLane?>? _observer = WorkObserver.Value;

        internal async ValueTask RunObservedAsync()
        {
            // Queued turns run in the drainer's context. Carry only the test
            // observer, without changing runtime ExecutionContext ownership.
            var previous = WorkObserver.Value;
            WorkObserver.Value = _observer;
            try
            {
                await RunAsync().ConfigureAwait(false);
            }
            finally
            {
                WorkObserver.Value = previous;
            }
        }
#endif

        internal abstract ValueTask RunAsync();

        internal abstract void Fail(Exception failure);
    }

    private sealed class ResultWork<TState, T>(Func<TState, T> work, TState state) : LaneWork
    {
        private readonly TaskCompletionSource<T> _completion = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        internal Task<T> Task => _completion.Task;

        internal override void Fail(Exception failure) => _completion.TrySetException(failure);

        internal override ValueTask RunAsync()
        {
            try
            {
                _completion.TrySetResult(work(state));
            }
            catch (Exception error)
            {
                _completion.TrySetException(error);
            }
            return ValueTask.CompletedTask;
        }
    }

    private sealed class AsyncWork(Func<ValueTask> work) : LaneWork
    {
        private readonly TaskCompletionSource _completion = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        internal Task Task => _completion.Task;

        internal override void Fail(Exception failure) => _completion.TrySetException(failure);

        internal override async ValueTask RunAsync()
        {
            try
            {
                await work().ConfigureAwait(false);
                _completion.TrySetResult();
            }
            catch (Exception failure)
            {
                _completion.TrySetException(failure);
            }
        }
    }

    private sealed class PostWork<TState>(Action<TState> work, TState state) : LaneWork
    {
        // A posted turn has no completion to fail.
        internal override void Fail(Exception failure) { }

        internal override ValueTask RunAsync()
        {
            try
            {
                work(state);
            }
            catch (Exception failure)
            {
                // A posted turn has no awaiting caller. Its failure becomes an
                // unobserved task fault (the channel of any fire-and-forget
                // task) instead of stopping the turns queued behind it.
                _ = System.Threading.Tasks.Task.FromException(failure);
            }
            return ValueTask.CompletedTask;
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _closed, 1) != 0)
            return;

        //  A drain in flight completes the signal on its way out. With no drain scheduled there is
        //  nothing left to wait for.
        if (Volatile.Read(ref _scheduled) == 0 && !HasQueuedWork)
            return;
        var completed = LazyInitializer.EnsureInitialized(
            ref _completed,
            static () =>
                new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
        );
        if (Volatile.Read(ref _scheduled) == 0 && !HasQueuedWork)
            completed.TrySetResult();
        else
            ScheduleDrain();
        await completed.Task.ConfigureAwait(false);
    }
}

/// <summary>
/// The blocking compatibility boundary for state lanes (spec 06 §5 "완료 신호와 블로킹 호환
/// 경계").
/// </summary>
/// <remarks>
/// A synchronous surface that must return after its lane work has finished blocks here. Lane
/// completions run their continuations asynchronously, so the wait never runs the caller's
/// continuation inside the lane turn it waits for. Code that runs in a framework execution context
/// (handler, lane turn, dispatch worker, completion callback) uses the asynchronous surface instead.
/// </remarks>
internal static class ZLinkStateLaneWait
{
    internal static T AwaitStateLane<T>(ValueTask<T> operation) =>
        operation.GetAwaiter().GetResult();

    internal static void AwaitStateLane(ValueTask operation) => operation.GetAwaiter().GetResult();
}
