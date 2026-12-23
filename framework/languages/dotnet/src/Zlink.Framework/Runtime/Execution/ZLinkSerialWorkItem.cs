using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Host;

namespace Zlink.Framework.Runtime.Execution;

internal interface IZLinkObjectExecutionRecord
{
    ZLinkObjectExecutionStatus ExecutionStatus { get; }
}

internal enum ZLinkObjectExecutionStatus
{
    Allowed,
    Stopped,
    OwnershipLost,
    Paused,
}

internal static class ZLinkObjectExecution
{
    /// <summary>
    /// Joins an object's own terminal state with another gate it depends on. A stopped or lost
    /// execution never reopens, so a pause does not hold its work.
    /// </summary>
    internal static ZLinkObjectExecutionStatus Combine(
        ZLinkObjectExecutionStatus own,
        ZLinkObjectExecutionStatus other
    ) =>
        own == ZLinkObjectExecutionStatus.OwnershipLost
        || other == ZLinkObjectExecutionStatus.OwnershipLost
            ? ZLinkObjectExecutionStatus.OwnershipLost
        : own == ZLinkObjectExecutionStatus.Stopped ? own
        : other;

    /// <summary>
    /// A pause refuses only a new operation. One the host already accepted can cross several
    /// local queues before its callback starts; each queue holds it until the gate reopens
    /// (Location runtime spec §5).
    /// </summary>
    internal static bool RefusesNewOperation(
        ZLinkObjectExecutionStatus status,
        ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease? operation
    ) => status == ZLinkObjectExecutionStatus.Paused && operation is not { IsActive: true };

    /// <summary>
    /// A pause holds accepted work until the gate reopens; a stopped execution ends it instead.
    /// </summary>
    internal static bool IsHeld(
        ZLinkObjectExecutionStatus status,
        CancellationToken executionToken
    ) => status == ZLinkObjectExecutionStatus.Paused && !executionToken.IsCancellationRequested;
}

internal interface IZLinkSerialTerminalRelease
{
    void Release();
}

internal sealed class ZLinkSerialWorkItem
{
    private readonly Func<CancellationToken, ValueTask> _callback;
    private readonly ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease? _operation;
    private readonly Action? _relocationRelease;
    private Func<ReadOnlyMemory<byte>>? _acceptedPayloadFactory;
    private ReadOnlyMemory<byte> _acceptedPayload;

    private readonly TaskCompletionSource? _completion;
    private object? _terminalRelease;
    private int _terminalReleased;

    // Decides once between the callback's start and its caller's cancellation. Work that no
    // cancellation can end stays in the first state; the other work leaves its state by one
    // exchange, which either the start or the cancellation wins.
    private int _start;
    private const int NotCancellable = 0;
    private const int CancellableStart = 1;
    private const int CancellableWhileHeld = 2;
    private const int Started = 3;
    private const int CancelledBeforeStart = 4;

    public ZLinkSerialWorkItem(
        Func<CancellationToken, ValueTask> callback,
        Action? relocationRelease = null,
        bool previousOwnerMessageFollow = false,
        ZLinkSerialWorkLane lane = ZLinkSerialWorkLane.Application,
        ulong acceptedSequence = 0,
        ReadOnlyMemory<byte> acceptedPayload = default,
        Func<ReadOnlyMemory<byte>>? acceptedPayloadFactory = null,
        bool reservationHeld = true,
        Func<bool>? ready = null,
        Func<ZLinkObjectExecutionStatus>? executionAllowed = null,
        ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease? operation = null
    )
    {
        _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        _callback = callback;
        _operation = operation ?? ZLinkFrameworkRuntime.CurrentOperation;
        _relocationRelease = relocationRelease;
        PreviousOwnerMessageFollow = previousOwnerMessageFollow;
        Lane = lane;
        AcceptedSequence = acceptedSequence;
        _acceptedPayload = acceptedPayload;
        _acceptedPayloadFactory = acceptedPayloadFactory;
        ReservationHeld = reservationHeld;
        Ready = ready;
        ExecutionAllowed = executionAllowed;
    }

    internal ZLinkSerialWorkItem(ZLinkSerialExecutionQueue? mailbox)
    {
        _callback = static _ => ValueTask.CompletedTask;
        Mailbox = mailbox;
    }

    public Task Completion =>
        _completion?.Task
        ?? throw new InvalidOperationException("Mailbox readiness has no payload completion.");

    internal ZLinkSerialWorkItem? Next;

    // Publication links belong to the publisher and the acquiring cursor;
    // Next belongs exclusively to the execution gate's mutable prefix.
    internal ZLinkSerialWorkItem? PublicationNext;
    internal ZLinkSerialExecutionQueue? Mailbox { get; }
    internal ZLinkSerialExecutionQueue? TerminalExecutionOwner { get; set; }
    internal Action? PreparePublication { get; set; }
    internal Func<ValueTask<ZLinkSerialWorkItemResult>>? Resume { get; init; }
    internal IZLinkSerialTerminalRelease? TerminalRelease { get; set; }
    internal ZLinkSerialWorkItem? LifecycleOwner { get; set; }
    internal ZLinkSerialWorkItem? ReadyContinuation { get; set; }
    internal object? AcceptedState { get; set; }

    public ulong AcceptedSequence { get; internal set; }
    public ReadOnlyMemory<byte> AcceptedPayload
    {
        get
        {
            if (_acceptedPayloadFactory is not null)
            {
                _acceptedPayload = _acceptedPayloadFactory();
                _acceptedPayloadFactory = null;
            }
            return _acceptedPayload;
        }
    }
    public bool IsAccepted => AcceptedSequence != 0;
    public bool PreviousOwnerMessageFollow { get; }
    public ZLinkSerialWorkLane Lane { get; internal set; }

    internal bool ReservationHeld { get; }

    /// <summary>
    /// Whether the gate lets a queue take this work. Work taken during a pause waits for the gate,
    /// and a pause does not extend its cancellation (Location runtime spec §5).
    /// </summary>
    internal bool IsAdmittedByGate()
    {
        var status = ExecutionStatus;
        if (status == ZLinkObjectExecutionStatus.Paused)
            AllowCancelBeforeStart();
        return !ZLinkObjectExecution.RefusesNewOperation(status, _operation);
    }

    // These two are called before the item is published to a consumer.
    internal void AllowCancelBeforeStart() => _start = CancellableStart;

    /// <summary>
    /// Lets a cancellation end this work only while a pause holds it. A queue that is not paused
    /// still runs work its caller gave up (submit and completion §9).
    /// </summary>
    internal void AllowCancelWhileHeld()
    {
        if (_start == NotCancellable)
            _start = CancellableWhileHeld;
    }

    /// <summary>
    /// Ends work whose callback has not started. From here it reads as permanently ended, so no
    /// queue starts it or lets it hold later work.
    /// </summary>
    internal bool TryCancelBeforeStart(
        CancellationToken cancellation,
        CancellationToken executionToken
    )
    {
        var state = Volatile.Read(ref _start);
        var cancellable =
            state == CancellableStart
            || state == CancellableWhileHeld
                && ZLinkObjectExecution.IsHeld(ExecutionStatus, executionToken);
        if (
            !cancellable
            || Interlocked.CompareExchange(ref _start, CancelledBeforeStart, state) != state
        )
            return false;
        _completion!.TrySetCanceled(cancellation);
        return true;
    }

    // Only the consumer calls this, once, after it read the gate as open.
    private bool TryStart()
    {
        var state = Volatile.Read(ref _start);
        return state == NotCancellable
            || state != CancelledBeforeStart
                && Interlocked.CompareExchange(ref _start, Started, state) == state;
    }

    internal bool IsTerminalReleased => Volatile.Read(ref _terminalReleased) != 0;
    internal Func<bool>? Ready { get; }
    internal Func<ZLinkObjectExecutionStatus>? ExecutionAllowed { get; set; }
    internal bool IsExecutionAllowed => ExecutionStatus == ZLinkObjectExecutionStatus.Allowed;
    internal ZLinkObjectExecutionStatus ExecutionStatus =>
        Volatile.Read(ref _start) == CancelledBeforeStart ? ZLinkObjectExecutionStatus.Stopped
        : AcceptedState is IZLinkObjectExecutionRecord record ? record.ExecutionStatus
        : ExecutionAllowed?.Invoke() ?? ZLinkObjectExecutionStatus.Allowed;
    internal bool CarriesExecutionStatus =>
        AcceptedState is IZLinkObjectExecutionRecord || ExecutionAllowed is not null;
    internal ZLinkSerialWorkPreparation? Preparation { get; set; }
    internal ZLinkApplicationJobQueueInvocation.Scope? QueuedAdmission;

    // The caller terminal returned the admission this accepted record was queued with.
    internal bool QueuedAdmissionReturned =>
        QueuedAdmission is { } scope && Volatile.Read(ref scope.Lease) is not { IsReleased: false };

    internal Action<Exception>? ErrorReporter { get; set; }
    internal CancellationToken? ExecutionToken { get; set; }
    internal bool IsReady => Ready?.Invoke() != false && Preparation?.IsReady != false;

    internal void BindTerminalRelease(ZLinkSerialExecutionQueue release)
    {
        ArgumentNullException.ThrowIfNull(release);
        if (Interlocked.CompareExchange(ref _terminalRelease, release, null) is not null)
            throw new InvalidOperationException(
                "ZLink serial work already has a terminal release callback."
            );
        release.RegisterPendingItemUnderLock();
    }

    internal void AddTerminalRelease(Action release) => AddTerminalRelease((Delegate)release);

    internal void AddTerminalRelease(Action<Exception?> release) =>
        AddTerminalRelease((Delegate)release);

    private void AddTerminalRelease(Delegate release)
    {
        ArgumentNullException.ThrowIfNull(release);
        var current =
            Volatile.Read(ref _terminalRelease)
            ?? throw new InvalidOperationException("The work item has no terminal owner.");
        if (
            Volatile.Read(ref _terminalReleased) != 0
            || Interlocked.CompareExchange(
                ref _terminalRelease,
                (Action<ZLinkSerialWorkItem, Exception?>)(
                    (item, failure) =>
                    {
                        try
                        {
                            if (release is Action<Exception?> releaseWithFailure)
                                releaseWithFailure(failure);
                            else
                                ((Action)release)();
                        }
                        finally
                        {
                            InvokeTerminalRelease(current, item, failure);
                        }
                    }
                ),
                current
            ) != current
        )
            throw new InvalidOperationException("The work item terminal release has changed.");
    }

    public ZLinkAcceptedWorkRecord CreateAcceptedRecord()
    {
        if (!IsAccepted)
            throw new InvalidOperationException(
                "Only accepted work can create a relocation record."
            );
        return new ZLinkAcceptedWorkRecord(AcceptedSequence, AcceptedPayload)
        {
            State = AcceptedState,
        };
    }

    public void ReleaseForRelocation(Action<Exception> onUnhandledException)
    {
        try
        {
            _relocationRelease?.Invoke();
            ReleaseTerminal();
            _completion!.TrySetResult();
        }
        catch (Exception exception)
        {
            onUnhandledException(exception);
            ReleaseTerminal(exception);
            _completion!.TrySetException(exception);
            _ = _completion!.Task.Exception;
        }
    }

    public async ValueTask<ZLinkSerialWorkItemResult> InvokeAsync(
        Action<Exception> onUnhandledException,
        CancellationToken cancellationToken,
        ZLinkSerialTurn turn,
        Action<object, ZLinkFrameworkException>? onExecutionLost = null
    )
    {
        var executionStatus = Resume is null ? ExecutionStatus : ZLinkObjectExecutionStatus.Allowed;
        if (ZLinkObjectExecution.IsHeld(executionStatus, cancellationToken))
            return ZLinkSerialWorkItemResult.Paused;
        if (Resume is null && executionStatus == ZLinkObjectExecutionStatus.Allowed && !TryStart())
            executionStatus = ZLinkObjectExecutionStatus.Stopped;
        if (executionStatus != ZLinkObjectExecutionStatus.Allowed)
        {
            ZLinkFrameworkException? failure = null;
            // Ownership loss ends with NotFound whether or not stop cleanup has cancelled the queue yet
            // (Location runtime spec §5.1).
            if (
                executionStatus == ZLinkObjectExecutionStatus.OwnershipLost
                || (
                    executionStatus != ZLinkObjectExecutionStatus.Stopped
                    && !cancellationToken.IsCancellationRequested
                )
            )
            {
                failure = new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.NotFound,
                    "The object no longer owns execution."
                );
                // Precedes the release, which gives up the record's reply route.
                if (AcceptedState is { } accepted)
                    try
                    {
                        onExecutionLost?.Invoke(accepted, failure);
                    }
                    catch (Exception replyFailure)
                    {
                        onUnhandledException(replyFailure);
                    }
            }
            _relocationRelease?.Invoke();
            if (failure is null)
                _completion!.TrySetCanceled(cancellationToken);
            else
            {
                _completion!.TrySetException(failure);
                _ = _completion.Task.Exception;
            }
            ReleaseTerminal(failure);
            return ZLinkSerialWorkItemResult.Completed;
        }
        onUnhandledException = ErrorReporter ?? onUnhandledException;
        Task? callbackTask = null;
        try
        {
            using var ambient = new AmbientScope(turn, _operation);
            if (Resume is { } resume)
            {
                var result = await resume().ConfigureAwait(false);
                if (result == ZLinkSerialWorkItemResult.Completed)
                {
                    ReleaseTerminal();
                    _completion!.TrySetResult();
                }
                return result;
            }
            Preparation?.Complete();
            var operation = _callback(cancellationToken);
            if (operation.IsCompletedSuccessfully)
            {
                ReleaseTerminal();
                _completion!.TrySetResult();
                return ZLinkSerialWorkItemResult.Completed;
            }

            callbackTask = operation.AsTask();
            turn.BindOwnerTask(callbackTask);
            // Cancellation still joins the callback. Keep observing its suspension
            // so that cleanup cannot retain a gate the yielded callback needs.
            var completed = await Task.WhenAny(callbackTask, turn.Suspended).ConfigureAwait(false);
            if (ReferenceEquals(completed, turn.Suspended))
            {
                _ = CompleteAfterSuspensionAsync(
                    callbackTask.WaitAsync(cancellationToken),
                    callbackTask,
                    onUnhandledException
                );
                return ZLinkSerialWorkItemResult.Suspended;
            }

            cancellationToken.ThrowIfCancellationRequested();
            await callbackTask.ConfigureAwait(false);
            ReleaseTerminal();
            _completion!.TrySetResult();
            return ZLinkSerialWorkItemResult.Completed;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            if (callbackTask is not null)
                await CompleteAfterCancellationAsync(
                        callbackTask,
                        cancellationToken,
                        onUnhandledException
                    )
                    .ConfigureAwait(false);
            else
            {
                ReleaseTerminal();
                _completion!.TrySetCanceled(cancellationToken);
            }
            return ZLinkSerialWorkItemResult.Completed;
        }
        catch (Exception ex)
        {
            // The failure report precedes the terminal on every path, so the caller that
            // observes the terminal also observes the report.
            onUnhandledException(ex);
            ReleaseTerminal(ex);
            _completion!.TrySetException(ex);
            _ = _completion!.Task.Exception;
            return ZLinkSerialWorkItemResult.Completed;
        }
    }

    // Installs the turn and the accepted operation for one item and restores the
    // caller's execution context once, instead of rebuilding it per ambient value.
    private readonly struct AmbientScope : IDisposable
    {
        private readonly ExecutionContext? _context;
        private readonly ZLinkSerialTurn.Scope _turn;
        private readonly ZLinkFrameworkRuntime.ZLinkRuntimeOperationScope _operation;

        internal AmbientScope(
            ZLinkSerialTurn turn,
            ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease? operation
        )
        {
            _context = ExecutionContext.Capture();
            _turn = ZLinkSerialTurn.Push(turn);
            _operation = ZLinkFrameworkRuntime.EnterAcceptedOperation(operation);
        }

        public void Dispose()
        {
            if (_context is not null)
            {
                ExecutionContext.Restore(_context);
                return;
            }
            // A suppressed flow has no context to restore; undo each value.
            _operation.Dispose();
            _turn.Dispose();
        }
    }

    private async Task CompleteAfterCancellationAsync(
        Task callbackTask,
        CancellationToken cancellationToken,
        Action<Exception> onUnhandledException,
        bool suspended = false
    )
    {
        try
        {
            await callbackTask.ConfigureAwait(false);
        }
        catch (OperationCanceledException) { }
        catch (Exception exception)
        {
            onUnhandledException(exception);
        }
        finally
        {
            if (suspended)
                await ReleaseSuspendedTerminalAsync().ConfigureAwait(false);
            else
                ReleaseTerminal();
            _completion!.TrySetCanceled(cancellationToken);
        }
    }

    private async Task CompleteAfterSuspensionAsync(
        Task boundedTask,
        Task callbackTask,
        Action<Exception> onUnhandledException
    )
    {
        try
        {
            await boundedTask.ConfigureAwait(false);
            await ReleaseSuspendedTerminalAsync().ConfigureAwait(false);
            _completion!.TrySetResult();
        }
        catch (OperationCanceledException cancellation)
        {
            await CompleteAfterCancellationAsync(
                    callbackTask,
                    cancellation.CancellationToken,
                    onUnhandledException,
                    suspended: true
                )
                .ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            if (ex is not OperationCanceledException)
                onUnhandledException(ex);
            await ReleaseSuspendedTerminalAsync(ex).ConfigureAwait(false);
            _completion!.TrySetException(ex);
            _ = _completion!.Task.Exception;
        }
    }

    private void ReleaseTerminal() => ReleaseTerminal(null);

    private void ReleaseTerminal(Exception? failure)
    {
        if (Interlocked.Exchange(ref _terminalReleased, 1) != 0)
            return;
        Preparation?.Cancel();
        try
        {
            TerminalRelease?.Release();
        }
        finally
        {
            InvokeTerminalRelease(
                Volatile.Read(ref _terminalRelease)
                    ?? throw new InvalidOperationException(
                        "ZLink serial work has no terminal release callback."
                    ),
                this,
                failure
            );
        }
    }

    private static void InvokeTerminalRelease(
        object release,
        ZLinkSerialWorkItem item,
        Exception? failure
    )
    {
        if (release is ZLinkSerialExecutionQueue owner)
            owner.CompletePendingItem(item);
        else
            ((Action<ZLinkSerialWorkItem, Exception?>)release)(item, failure);
    }

    private ValueTask ReleaseSuspendedTerminalAsync() =>
        TerminalExecutionOwner is { } owner
            ? owner.DispatchTerminalAsync(ReleaseTerminal)
            : ReleaseTerminalInline();

    private ValueTask ReleaseSuspendedTerminalAsync(Exception failure)
    {
        if (TerminalExecutionOwner is { } owner)
            return owner.DispatchTerminalAsync(() => ReleaseTerminal(failure));

        ReleaseTerminal(failure);
        return ValueTask.CompletedTask;
    }

    private ValueTask ReleaseTerminalInline()
    {
        ReleaseTerminal();
        return ValueTask.CompletedTask;
    }
}

internal enum ZLinkSerialWorkLane
{
    Application = 0,
    Lifecycle = 1,
}

internal enum ZLinkSerialWorkItemResult
{
    Completed,
    Suspended,
    Paused,
}

internal sealed record ZLinkAcceptedWorkRecord(ulong AcceptedSequence, ReadOnlyMemory<byte> Payload)
{
    internal object? State { get; init; }

    public ZLinkAcceptedWorkRecord Snapshot() => this with { Payload = Payload.ToArray() };
}
