using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Actors;

// Actor lifecycle policy over the runtime's common serial execution engine.
// Ordinary dispatch uses the application lane. A deferred Join barrier uses
// the lifecycle lane so it runs before already queued ordinary work, while a
// terminal barrier closes admission and joins the application lane after all
// work accepted before the close.
internal sealed class ZLinkActorSerialExecutor : IAsyncDisposable
{
    internal readonly ZLinkStateLane _lane = new();
    internal readonly ZLinkSerialExecutionQueue _queue;
    private bool _admissionClosed;
    private int _acceptedTurns;
    private int _pendingRequests;

    internal Func<ZLinkObjectExecutionStatus>? ExecutionAllowed { get; set; }

    // A deferred Join holds the application records behind its barrier, also those that a burst of
    // lifecycle turns would let pass.
    internal Func<bool>? ApplicationReady { get; set; }

    public ZLinkActorSerialExecutor(ZLinkExecutionLanePolicy? lanePolicy = null)
    {
        var reporter = MailboxFailureReporter.Instance;
        _queue = new ZLinkSerialExecutionQueue(
            new ZLinkRuntimeTaskRunner(reporter, CancellationToken.None, this),
            reporter,
            CancellationToken.None,
            lanePolicy ?? ZLinkExecutionLanePolicy.Default,
            applicationStartAllowed: static item =>
                item.ExecutionStatus != ZLinkObjectExecutionStatus.Paused,
            executionAllowed: () => ExecutionAllowed?.Invoke() ?? ZLinkObjectExecutionStatus.Allowed
        );
    }

    public async ValueTask DisposeAsync()
    {
        await _queue.DisposeAsync().ConfigureAwait(false);
        await _lane.DisposeAsync().ConfigureAwait(false);
    }

    internal bool IsDisposed => _queue.IsDisposed;

    internal ValueTask ReleaseExecutionPlacementAsync() => _queue.ReleaseExecutionPlacementAsync();

    internal void BindExecutionOwner(Func<ZLinkSerialExecutionQueue?> provider) =>
        _queue.BindExecutionOwner(provider);

    public int PendingRequestCount
    {
        get => AwaitStateLane(_lane.RunAsync(() => _pendingRequests));
    }

    internal int PendingLifecycleCount => _queue.LifecyclePendingCount;

    internal void NotifyReadiness() => _queue.NotifyReadiness();

    internal IReadOnlyList<Task> AdmitDurablePrefix(IReadOnlyList<ZLinkActorDurableRecord> records)
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                var terminals = new List<Task>(records.Count);
                foreach (var record in records)
                {
                    ZLinkSerialPostAdmission admission;
                    ZLinkSerialWorkItem item;
                    using (ExecutionContext.SuppressFlow())
                        admission = _queue.TryPostDurableApplication(
                            record.Operation,
                            record.PrepareAsync ?? (static _ => ValueTask.CompletedTask),
                            record.CancelPreparation ?? (static () => { }),
                            out item,
                            ready: record.Ready ?? ApplicationReady,
                            errorReporter: record.ReportFailure
                        );
                    if (admission != ZLinkSerialPostAdmission.Accepted)
                        throw new InvalidOperationException("Actor FIFO is closed.");
                    record.OnAdmitted?.Invoke();
                    record.OnWithdrawable?.Invoke(() => _queue.WithdrawAsync(item));
                    terminals.Add(item.Completion);
                }
                return (IReadOnlyList<Task>)terminals;
            })
        );
    }

    public ValueTask<Turn> EnterAsync(
        CancellationToken cancellationToken,
        bool countAsPendingRequest = false
    ) => EnterAsync(cancellationToken, countAsPendingRequest, ZLinkSerialWorkLane.Application);

    // A turn that starts an application callback is refused by a pause when it is new, and held
    // when this mailbox already accepted it. Cleanup and transition turns are never held.
    public ValueTask<Turn> EnterLifecycleAsync(
        CancellationToken cancellationToken,
        bool runsCallback = false
    ) => EnterAsync(cancellationToken, false, ZLinkSerialWorkLane.Lifecycle, runsCallback);

    private ValueTask<Turn> EnterAsync(
        CancellationToken cancellationToken,
        bool countAsPendingRequest,
        ZLinkSerialWorkLane lane,
        bool runsLifecycleCallback = false
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var waiter = AwaitStateLane(
            _lane.RunAsync(
                static entry =>
                {
                    entry.Owner.EnsureAdmissionOpen();
                    if (
                        entry.RunsLifecycleCallback
                        && ZLinkObjectExecution.RefusesNewOperation(
                            entry.Owner.ExecutionAllowed?.Invoke()
                                ?? ZLinkObjectExecutionStatus.Allowed,
                            entry.Operation
                        )
                    )
                        throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.ShuttingDown,
                            "Actor lifecycle admission is paused."
                        );
                    return entry.Owner.PostWaiterOnLane(
                        entry.Lane,
                        entry.CancellationToken,
                        entry.CountAsPendingRequest,
                        runsLifecycleCallback: entry.RunsLifecycleCallback,
                        operation: entry.Operation,
                        permit: entry.Permit
                    );
                },
                (
                    Owner: this,
                    Lane: lane,
                    CancellationToken: cancellationToken,
                    CountAsPendingRequest: countAsPendingRequest,
                    RunsLifecycleCallback: runsLifecycleCallback,
                    // Another caller may run this entry, so read the caller's context here.
                    Operation: ZLinkFrameworkRuntime.CurrentOperation
                        ?? ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease.None,
                    Permit: ZLinkApplicationJobQueueInvocation.CurrentScope
                )
            )
        );
        return AwaitTurnAsync(waiter);
    }

    internal ValueTask AdmitDispatchAsync(
        Func<CancellationToken, ValueTask> callback,
        Action<Exception?> release,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        return AdmitDispatchAsync(
            callback,
            release,
            ZLinkFrameworkRuntime.CurrentOperation,
            ZLinkApplicationJobQueueInvocation.CurrentScope
        );
    }

    // Another caller may run this entry, so it takes the operation and the permit as values.
    internal ValueTask AdmitDispatchAsync(
        Func<CancellationToken, ValueTask> callback,
        Action<Exception?> release,
        ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease? operation,
        ZLinkApplicationJobQueueInvocation.Scope? permit
    )
    {
        var admission = _lane.RunAsync(
            static entry =>
            {
                entry.Owner.AdmitDispatchOnLane(
                    entry.Callback,
                    entry.Release,
                    entry.Operation,
                    entry.Permit
                );
                return true;
            },
            (
                Owner: this,
                Callback: callback,
                Release: release,
                Operation: operation ?? ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease.None,
                Permit: permit
            )
        );
        // A queued entry already owns its task, so waiting for it allocates nothing more.
        return admission.IsCompletedSuccessfully ? default : new ValueTask(admission.AsTask());
    }

    private void AdmitDispatchOnLane(
        Func<CancellationToken, ValueTask> callback,
        Action<Exception?> release,
        ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease operation,
        ZLinkApplicationJobQueueInvocation.Scope? permit
    )
    {
        EnsureAdmissionOpen();
        PostOnLane(
            ZLinkSerialWorkLane.Application,
            callback,
            item =>
            {
                _acceptedTurns++;
                item.AddTerminalRelease(failure =>
                {
                    try
                    {
                        release(failure);
                    }
                    finally
                    {
                        AwaitStateLane(
                            _lane.RunAsync(() =>
                            {
                                _acceptedTurns--;
                            })
                        );
                    }
                });
            },
            operation,
            permit
        );
    }

    // The running record keeps its FIFO claim but not the gate it shares with a joined Spot.
    // The placement it dispatches to takes that gate for the handler.
    internal void ReleaseSharedGate()
    {
        if (_queue.HasSharedConsumer)
            ZLinkSerialTurn.Current!.SignalSuspended();
    }

    private void EnsureAdmissionOpen()
    {
        if (_admissionClosed)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Rejected,
                "Actor dispatch admission is closed for a terminal lifecycle transition."
            );
    }

    public BarrierReservation ReserveBarrier()
    {
        var cancellation = new CancellationTokenSource();
        var waiter = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_admissionClosed)
                {
                    cancellation.Dispose();
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "Actor lifecycle admission is closed for a terminal transition."
                    );
                }
                return PostWaiterOnLane(
                    ZLinkSerialWorkLane.Lifecycle,
                    cancellation.Token,
                    countAsPendingRequest: false
                );
            })
        );
        return new BarrierReservation(waiter, cancellation);
    }

    public BarrierReservation CloseAdmissionAndReserveLifecycleBarrier(bool discardPending = false)
    {
        var cancellation = new CancellationTokenSource();
        var waiter = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_admissionClosed)
                {
                    cancellation.Dispose();
                    throw new InvalidOperationException(
                        "Actor terminal lifecycle barrier was already reserved."
                    );
                }

                _admissionClosed = true;
                try
                {
                    // A normal terminal drains accepted turns. Discard cleanup uses
                    // the lifecycle lane after those turns have lost execution rights.
                    return PostWaiterOnLane(
                        discardPending
                            ? ZLinkSerialWorkLane.Lifecycle
                            : ZLinkSerialWorkLane.Application,
                        cancellation.Token,
                        countAsPendingRequest: false,
                        terminal: true
                    );
                }
                catch
                {
                    _admissionClosed = false;
                    cancellation.Dispose();
                    throw;
                }
            })
        );
        return new BarrierReservation(waiter, cancellation);
    }

    /// <summary>
    /// Reopens admission for an Actor arriving back on this node. A completed
    /// migration leaves this mailbox closed, and an incoming handoff has to
    /// enter it before anything can reopen it, so a returning Actor would meet
    /// the state it left. Only an idle mailbox reopens: one still holding a
    /// turn or queued waiters is mid-lifecycle and keeps its closed admission.
    /// </summary>
    public bool TryReopenAdmissionForIncomingHandoff()
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (!_admissionClosed)
                    return true;
                if (_acceptedTurns != 0 || _queue.HasPendingDurableApplication)
                    return false;
                _admissionClosed = false;
                return true;
            })
        );
    }

    public void ReopenAdmission()
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_acceptedTurns != 0 || _queue.HasPendingDurableApplication)
                    throw new InvalidOperationException(
                        "Actor dispatch admission cannot reopen while a previous lifecycle turn remains."
                    );
                _admissionClosed = false;
            })
        );
    }

    private Waiter PostWaiterOnLane(
        ZLinkSerialWorkLane lane,
        CancellationToken cancellationToken,
        bool countAsPendingRequest,
        bool terminal = false,
        bool runsLifecycleCallback = false,
        ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease? operation = null,
        ZLinkApplicationJobQueueInvocation.Scope? permit = null
    )
    {
        var waiter = new Waiter(this, cancellationToken, countAsPendingRequest);
        if (countAsPendingRequest)
            _pendingRequests++;
        // Bind waiter ownership before a shared consumer can observe the record.
        void Initialize(ZLinkSerialWorkItem published)
        {
            if (terminal)
                published.ExecutionAllowed = null;
            else if (runsLifecycleCallback)
                published.ExecutionAllowed = ExecutionAllowed;
            if (cancellationToken.CanBeCanceled)
                published.AllowCancelBeforeStart();
            waiter.MarkAccepted();
            _acceptedTurns++;
            published.AddTerminalRelease(() =>
            {
                if (published.Completion.IsFaulted)
                    waiter.FailPreparation(published.Completion.Exception!.InnerException!);
                else if (published.Completion.IsCanceled)
                    waiter.FailPreparation(new TaskCanceledException(published.Completion));
                OnWaiterFinished(waiter);
            });
            waiter.BindItem(published);
        }
        ZLinkSerialWorkItem item;
        try
        {
            item = PostOnLane(lane, waiter.RunAsync, Initialize, operation, permit);
        }
        catch
        {
            if (countAsPendingRequest)
                _pendingRequests--;
            waiter.DisposeCancellationRegistration();
            throw;
        }
        if (item.Preparation is not null)
        {
            _ = item.Completion.ContinueWith(
                static (task, state) =>
                    ((Waiter)state!).FailPreparation(task.Exception!.InnerException!),
                waiter,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted
                    | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default
            );
        }
        return waiter;
    }

    private ZLinkSerialWorkItem PostOnLane(
        ZLinkSerialWorkLane lane,
        Func<CancellationToken, ValueTask> callback,
        Action<ZLinkSerialWorkItem> initialize,
        ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease? operation,
        ZLinkApplicationJobQueueInvocation.Scope? permit
    )
    {
        ZLinkSerialPostAdmission admission;
        ZLinkSerialWorkItem item;
        using (ZLinkApplicationJobQueueInvocation.Enter(permit))
        using (ExecutionContext.SuppressFlow())
            admission =
                lane == ZLinkSerialWorkLane.Lifecycle
                    ? _queue.TryPostNextWithAdmission(callback, out item, initialize)
                    : _queue.TryPostApplicationWithAdmission(
                        callback,
                        out item,
                        initialize,
                        operation,
                        ApplicationReady
                    );
        if (admission == ZLinkSerialPostAdmission.Accepted)
            return item;

        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.ShuttingDown,
            "Actor dispatch queue is closed."
        );
    }

    private ValueTask OnWaiterStartedAsync(Waiter waiter) =>
        _lane.RunAsync(() =>
        {
            if (waiter.TryStartAccepted() && waiter.CountsAsPendingRequest)
                _pendingRequests--;
        });

    private void OnWaiterFinished(Waiter waiter)
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                var previous = waiter.FinishAccepted();
                if (previous == Waiter.NotAccepted)
                    return;
                if (previous == Waiter.AcceptedWaiting && waiter.CountsAsPendingRequest)
                    _pendingRequests--;
                _acceptedTurns--;
            })
        );
    }

    private static async ValueTask<Turn> AwaitTurnAsync(Waiter waiter)
    {
        try
        {
            return await waiter.Task.ConfigureAwait(false);
        }
        finally
        {
            waiter.DisposeCancellationRegistration();
        }
    }

    public sealed class BarrierReservation(Waiter waiter, CancellationTokenSource cancellation)
    {
        internal Task Completion => waiter.Completion;
        internal Task Released => waiter.Released;
        private int _claimed;

        public async ValueTask<Turn> ClaimAsync()
        {
            if (Interlocked.Exchange(ref _claimed, 1) != 0)
                throw new InvalidOperationException(
                    "Actor barrier reservation was already consumed."
                );

            cancellation.Dispose();
            return await AwaitTurnAsync(waiter).ConfigureAwait(false);
        }

        public void Discard()
        {
            if (Interlocked.Exchange(ref _claimed, 1) != 0)
                return;
            cancellation.Cancel();
            cancellation.Dispose();
            _ = ReleaseIfAcquiredAsync(waiter);
        }

        private static async Task ReleaseIfAcquiredAsync(Waiter pending)
        {
            try
            {
                using var turn = await AwaitTurnAsync(pending).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { }
        }
    }

    public readonly struct Turn : IDisposable
    {
        private readonly Waiter? _waiter;

        internal Turn(Waiter waiter)
        {
            _waiter = waiter;
        }

        public void Dispose() => _waiter?.Release();
    }

    internal sealed class Waiter : IDisposable
    {
        private readonly ZLinkActorSerialExecutor _owner;
        private readonly CancellationToken _cancellationToken;
        private readonly TaskCompletionSource<Turn> _ready = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        private readonly TaskCompletionSource _released = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        internal Task Released => _released.Task;
        private readonly CancellationTokenRegistration _registration;
        private int _accepted;
        internal const int NotAccepted = 0;
        internal const int AcceptedWaiting = 1;
        private const int AcceptedStarted = 2;
        private ZLinkSerialWorkItem? _item;

        internal Waiter(
            ZLinkActorSerialExecutor owner,
            CancellationToken cancellationToken,
            bool countsAsPendingRequest
        )
        {
            _owner = owner;
            _cancellationToken = cancellationToken;
            CountsAsPendingRequest = countsAsPendingRequest;
            // Created inside a mailbox lane turn. A captured context would mark the callback as
            // still on that lane, and the callback enters the lane to return the accepted turn.
            if (cancellationToken.CanBeCanceled)
                _registration = cancellationToken.UnsafeRegister(
                    static state => ((Waiter)state!).Cancel(),
                    this
                );
        }

        internal Task<Turn> Task => _ready.Task;
        internal bool CountsAsPendingRequest { get; }

        internal void MarkAccepted() => Volatile.Write(ref _accepted, AcceptedWaiting);

        internal void BindItem(ZLinkSerialWorkItem item)
        {
            _item = item;
            if (_cancellationToken.IsCancellationRequested)
                Cancel();
        }

        internal void FailPreparation(Exception error)
        {
            _ready.TrySetException(error);
        }

        internal bool TryStartAccepted() =>
            Interlocked.CompareExchange(ref _accepted, AcceptedStarted, AcceptedWaiting)
            == AcceptedWaiting;

        internal int FinishAccepted() => Interlocked.Exchange(ref _accepted, NotAccepted);

        internal Task Completion => _item!.Completion;

        internal async ValueTask RunAsync(CancellationToken _)
        {
            await _owner.OnWaiterStartedAsync(this).ConfigureAwait(false);
            if (_cancellationToken.IsCancellationRequested || !_ready.TrySetResult(new Turn(this)))
            {
                return;
            }
            _owner.ReleaseSharedGate();
            await _released.Task.ConfigureAwait(false);
        }

        internal void Release()
        {
            if (!_owner._queue.HasSharedConsumer)
                _owner.OnWaiterFinished(this);
            _released.TrySetResult();
        }

        internal void DisposeCancellationRegistration() => _registration.Dispose();

        public void Dispose()
        {
            DisposeCancellationRegistration();
            Release();
        }

        private void Cancel()
        {
            _ready.TrySetException(new OperationCanceledException(_cancellationToken));
            if (Volatile.Read(ref _item) is { } item)
                _owner._queue.CancelBeforeStart(item, _cancellationToken);
        }
    }

    private sealed class MailboxFailureReporter : IZLinkRuntimeFailureReporter
    {
        internal static readonly MailboxFailureReporter Instance = new();

        public void ReportHandlerException(Exception exception)
        {
            ZLinkFrameworkDebugLog.TaskFailure("actor-dispatch-mailbox-handler", exception);
        }

        public void ReportUnhandledCallbackException(Exception exception)
        {
            ZLinkFrameworkDebugLog.TaskFailure("actor-dispatch-mailbox-callback", exception);
        }

        public void ReportRuntimeTaskException(string taskName, Exception exception)
        {
            ZLinkFrameworkDebugLog.TaskFailure(taskName, exception);
        }
    }
}

internal sealed record ZLinkActorDurableRecord(
    Func<CancellationToken, ValueTask> Operation,
    Func<CancellationToken, ValueTask>? PrepareAsync = null,
    Action? CancelPreparation = null,
    Action? OnAdmitted = null,
    Action<Func<ValueTask<bool>>>? OnWithdrawable = null,
    Func<bool>? Ready = null,
    Action<Exception>? ReportFailure = null
);
