using System.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;

namespace Zlink.Framework.Runtime.Execution;

internal sealed class ZLinkSerialExecutionQueue : IAsyncDisposable
{
    private const string AdmissionOperationName = "execution";

    private const int RelocationJournalRecordHeaderBytes = sizeof(ulong) + sizeof(int);
    private const int SharedGateIdle = 0;
    private const int SharedGateOwned = 1;
    private const int SharedGateNotified = 2;
    internal readonly object _admissionGate;
    private readonly object _disposeGate = new();

    private readonly TaskCompletionSource _drained = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private TaskCompletionSource? _applicationDrained;
    private TaskCompletionSource? _hostShutdownApplicationDrained;

    private readonly SemaphoreSlim? _drainGate;
    private ZLinkSerialExecutionQueue? _sharedOwner;
    private Func<ZLinkSerialExecutionQueue?>? _executionOwnerProvider;
    private ZLinkSerialWorkItem? _readyItem;
    private readonly Func<CancellationToken, ValueTask> _notifyShared;
    private readonly Action<ZLinkSerialWorkItem> _importSharedApplication;
    private readonly Action<ZLinkSerialWorkItem> _importSharedLifecycle;
    private readonly IZLinkRuntimeFailureReporter _errorSink;
    private readonly CancellationToken _executionToken;
    private readonly ZLinkExecutionLanePolicy _policy;
    private readonly Func<ZLinkSerialWorkItem, bool>? _applicationStartAllowed;
    private readonly Func<ZLinkObjectExecutionStatus>? _executionAllowed;

    // Instance method groups convert to a fresh delegate at every use site;
    // these run once per drained work item, so cache them.
    private readonly Func<ZLinkSerialTurn, Task> _postResume;
    private readonly Func<Func<CancellationToken, ValueTask>, bool> _tryPostCallback;
    private readonly Action<Exception> _reportHandlerException;
    internal readonly ZLinkSerialWorkQueue _applicationQueue = new();
    private readonly ZLinkSerialWorkQueue _lifecycleQueue = new();
    private readonly ZLinkRuntimeTaskRunner _taskRunner;
    private ZLinkProcessExecutionPool.ApplicationSource? _drainSource;
    internal ZLinkSerialWorkItem? _active;
    private ZLinkSerialWorkItem? _activeLifecycle;
    private int _completed;
    private bool _applicationAdmissionClosed;
    private int _disposed;
    private Task? _disposeTask;
    private int _drainScheduled;
    private int _pendingCount;
    private int _applicationPendingCount;
    private int _lifecyclePendingCount;
    private int _consecutiveLifecycleTurns;
    private bool _lifecycleYieldDebt;
    private int _acceptedOperations;
    private ulong _nextClaimGeneration = 1;
    private ulong _activeClaimGeneration;
    private ulong _nextAcceptedSequence = 1;
    private ulong _nextRelocationSerial = 1;
    private ZLinkRelocationQueueState? _relocation;
    private TaskCompletionSource<ZLinkSerialRelocationSeal>? _sealRequest;
    private Func<int>? _sealRequestReservation;
    private bool _relocated;

    // Optional observation at the consumer boundary, before active-record claim.
    internal Action? ConsumerSelected { get; set; }
    internal Action<ZLinkSerialGateOperation>? GateOperation { get; set; }

    internal bool HasExecutionSource => Volatile.Read(ref _drainSource) is not null;

    internal int ApplicationPendingCount
    {
        get
        {
            lock (_admissionGate)
                return _applicationPendingCount;
        }
    }

    // Existing permanent disposal state; used only to coalesce owner cleanup.
    internal bool IsDisposed => Volatile.Read(ref _disposed) != 0;

    internal int LifecyclePendingCount
    {
        get
        {
            lock (_admissionGate)
                return _lifecyclePendingCount;
        }
    }

    // A committed relocation moved this queue's work to the target.
    internal bool IsRelocated
    {
        get
        {
            lock (_admissionGate)
                return _relocated;
        }
    }

    internal Task ApplicationDrained
    {
        get
        {
            lock (_admissionGate)
                return _applicationPendingCount == 0
                    ? Task.CompletedTask
                    : (
                        _applicationDrained ??= new TaskCompletionSource(
                            TaskCreationOptions.RunContinuationsAsynchronously
                        )
                    ).Task;
        }
    }

    internal Task? ApplicationDrainedForHostShutdown
    {
        get
        {
            lock (_admissionGate)
            {
                if (HostShutdownApplicationDrainCompleteUnderLock())
                    return null;
                return (
                    _hostShutdownApplicationDrained ??= new TaskCompletionSource(
                        TaskCreationOptions.RunContinuationsAsynchronously
                    )
                ).Task;
            }
        }
    }

    internal void MarkRelocationTerminalWithUnrestoredWork(ZLinkSerialRelocationSeal seal)
    {
        ArgumentNullException.ThrowIfNull(seal);
        lock (_admissionGate)
        {
            if (!Matches(seal))
                return;
            _relocation!.TerminalWithUnrestoredWork = true;
            SignalHostShutdownApplicationDrainIfReadyUnderLock();
        }
    }

    private bool HostShutdownApplicationDrainCompleteUnderLock()
    {
        if (_applicationPendingCount == 0)
            return true;
        if (_relocation is not { TerminalWithUnrestoredWork: true } relocation)
            return false;
        relocation.Held.ImportPublished();
        var unrestoredReservations =
            relocation.Captured.Count(static item => item.IsAccepted && item.ReservationHeld)
            + relocation.Held.Count(static item => item.IsAccepted && item.ReservationHeld);
        return _applicationPendingCount == unrestoredReservations;
    }

    private void SignalHostShutdownApplicationDrainIfReadyUnderLock()
    {
        if (
            _hostShutdownApplicationDrained is null
            || !HostShutdownApplicationDrainCompleteUnderLock()
        )
            return;
        _hostShutdownApplicationDrained.TrySetResult();
        _hostShutdownApplicationDrained = null;
    }

    public ZLinkSerialExecutionQueue(
        ZLinkRuntimeTaskRunner taskRunner,
        IZLinkRuntimeFailureReporter errorSink,
        CancellationToken executionToken
    )
        : this(taskRunner, errorSink, executionToken, ZLinkExecutionLanePolicy.Default) { }

    public ZLinkSerialExecutionQueue(
        ZLinkRuntimeTaskRunner taskRunner,
        IZLinkRuntimeFailureReporter errorSink,
        CancellationToken executionToken,
        ZLinkExecutionLanePolicy policy,
        Func<ZLinkSerialWorkItem, bool>? applicationStartAllowed = null,
        bool sharedGate = false,
        ZLinkSerialExecutionQueue? sharedOwner = null,
        Func<ZLinkObjectExecutionStatus>? executionAllowed = null
    )
    {
        ArgumentNullException.ThrowIfNull(taskRunner);
        ArgumentNullException.ThrowIfNull(errorSink);
        ArgumentNullException.ThrowIfNull(policy);
        _taskRunner = taskRunner;
        _errorSink = errorSink;
        _executionToken = executionToken;
        _policy = policy;
        _sharedOwner = sharedOwner ?? (sharedGate ? this : null);
        _admissionGate = sharedOwner?._admissionGate ?? new object();
        _drainGate = _sharedOwner is null ? new SemaphoreSlim(1, 1) : null;
        _readyItem = sharedOwner is null ? null : new ZLinkSerialWorkItem(this);
        _notifyShared = NotifySharedAsync;
        _importSharedApplication = ImportSharedApplication;
        _importSharedLifecycle = ImportSharedLifecycle;
        _applicationStartAllowed = applicationStartAllowed;
        _executionAllowed = executionAllowed;
        _postResume = PostResume;
        _tryPostCallback = TryPostCallback;
        _reportHandlerException = ReportHandlerException;
    }

    internal bool HasSharedConsumer => _sharedOwner is not null;

    internal bool HasPendingDurableApplication
    {
        get
        {
            lock (_admissionGate)
                return HasPendingDurableApplicationUnderLock;
        }
    }

    private bool HasPendingDurableApplicationUnderLock
    {
        get
        {
            var tail = _applicationQueue.PendingTail;
            return tail is not null
                && (tail.Next is not null || _sharedOwner is not null)
                && (tail.Preparation is not null || tail.QueuedAdmissionReturned);
        }
    }

    internal ZLinkSerialPostAdmission TryPostDurableApplication(
        Func<CancellationToken, ValueTask> callback,
        Func<CancellationToken, ValueTask> prepare,
        Action cancel,
        out ZLinkSerialWorkItem item,
        Func<bool>? ready = null,
        Action<Exception>? errorReporter = null
    )
    {
        Func<CancellationToken, ValueTask>? drain;
        var candidate = new ZLinkSerialWorkItem(
            callback,
            ready: ready,
            executionAllowed: _executionAllowed
        )
        {
            Preparation = new ZLinkSerialWorkPreparation(prepare, cancel, NotifyReadiness),
            ErrorReporter = errorReporter,
        };
        lock (_admissionGate)
        {
            // A durable record transfers work a host already accepted, so a pause holds it here.
            if (IsApplicationAdmissionClosed)
            {
                item = null!;
                return ZLinkSerialPostAdmission.Closed;
            }
            item = candidate;
            CommitWorkItemUnderLock(_applicationQueue, candidate, ZLinkSerialWorkLane.Application);
            drain = ReserveDrainUnderLock();
        }
        PublishDrain(drain);
        return ZLinkSerialPostAdmission.Accepted;
    }

    /// <summary>
    /// Waits for posted work that its caller can cancel before the callback starts. A started
    /// callback decides its own result, which <paramref name="joinStarted"/> keeps waiting for.
    /// </summary>
    internal async ValueTask WaitCancellableAsync(
        ZLinkSerialWorkItem item,
        bool joinStarted,
        CancellationToken cancellationToken
    )
    {
        // Runs inside the caller's Cancel, so a gate that reopens after it cannot start the work.
        await using (
            cancellationToken.UnsafeRegister(
                static (state, cancellation) =>
                {
                    var (queue, posted) = ((ZLinkSerialExecutionQueue, ZLinkSerialWorkItem))state!;
                    queue.CancelWithoutJoining(posted, cancellation);
                },
                (this, item)
            )
        )
            try
            {
                await (
                    joinStarted ? item.Completion : item.Completion.WaitAsync(cancellationToken)
                ).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // The wait can observe the same cancellation before the callback above ran.
                CancelWithoutJoining(item, cancellationToken);
                throw;
            }
    }

    // Returning a Spot's execution claim can wait for a relocation to open, which includes a Store
    // write. The thread that cancels fixes the result here but does not wait for that return.
    private void CancelWithoutJoining(ZLinkSerialWorkItem item, CancellationToken cancellation)
    {
        if (item.TryCancelBeforeStart(cancellation))
            ThreadPool.UnsafeQueueUserWorkItem(
                static entry => _ = entry.Queue.WithdrawAsync(entry.Item),
                (Queue: this, Item: item),
                preferLocal: false
            );
    }

    // The result is fixed here once. The withdrawal then returns the item's reservations.
    internal void CancelBeforeStart(ZLinkSerialWorkItem item, CancellationToken cancellation)
    {
        if (item.TryCancelBeforeStart(cancellation))
            _ = WithdrawAsync(item);
    }

    internal ValueTask<bool> WithdrawAsync(ZLinkSerialWorkItem item)
    {
        if (_sharedOwner is not null)
            return RunOnSharedGateAsync(() =>
            {
                if (!WithdrawOnGate(item))
                    return false;
                ReleaseWithdrawn(item);
                return true;
            });
        bool withdrawn;
        lock (_admissionGate)
            withdrawn = WithdrawOnGate(item);
        if (withdrawn)
        {
            // The release can enter an owner's state lane, whose turn can be waiting for the
            // admission lock to post here. It therefore runs outside that lock.
            ReleaseWithdrawn(item);
            SchedulePendingWork();
        }
        return ValueTask.FromResult(withdrawn);
    }

    // Takes work that has not started out of its lane.
    private bool WithdrawOnGate(ZLinkSerialWorkItem item)
    {
        if (_sharedOwner is not null)
            ImportSharedPublished();
        return (
            item.Lane == ZLinkSerialWorkLane.Lifecycle ? _lifecycleQueue : _applicationQueue
        ).TryDequeueMatching(candidate => ReferenceEquals(candidate, item), out _);
    }

    private void ReleaseWithdrawn(ZLinkSerialWorkItem item)
    {
        item.Preparation?.Cancel();
        item.ReleaseForRelocation(_reportHandlerException);
    }

    internal void BindExecutionOwner(Func<ZLinkSerialExecutionQueue?> provider)
    {
        ArgumentNullException.ThrowIfNull(provider);
        lock (_admissionGate)
            _executionOwnerProvider = provider;
    }

    // The current consumer transfers an idle mailbox before the next claim.
    // Accepted records retain FIFO and their terminal owner during a turn.
    private bool RedirectIdleMailbox()
    {
        // A standalone queue never gains an owner provider back to null, so its
        // per-message drain skips the admission lock here.
        if (Volatile.Read(ref _executionOwnerProvider) is null)
            return false;
        lock (_admissionGate)
        {
            if (_active is not null || _activeLifecycle is not null)
                return false;
            var owner = _executionOwnerProvider();
            if (ReferenceEquals(owner, _sharedOwner))
                return false;
            if (_sharedOwner is not null)
            {
                ImportSharedPublished();
                // The old consumer owns this ready reservation even when the
                // mailbox changes owner at terminal release rather than selection.
                if (_readyItem is { } ready)
                    _sharedOwner._applicationQueue.TryDequeueMatching(
                        candidate => ReferenceEquals(candidate, ready),
                        out _
                    );
            }
            _readyItem ??= new ZLinkSerialWorkItem(this);
            Volatile.Write(ref _sharedOwner, owner);
            return true;
        }
    }

    public ValueTask DisposeAsync()
    {
        Task task;
        TaskCompletionSource? start = null;
        lock (_disposeGate)
        {
            if (_disposeTask is null)
            {
                Volatile.Write(ref _disposed, 1);
                start = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                _disposeTask = DisposeCoreAsync(start.Task);
            }
            task = _disposeTask;
        }
        start?.TrySetResult();
        return new ValueTask(task);
    }

    private async Task DisposeCoreAsync(Task started)
    {
        await started.ConfigureAwait(false);
        Complete();
        try
        {
            await _drained.Task.ConfigureAwait(false);
        }
        catch (OperationCanceledException) { }
        catch (ObjectDisposedException) { }

        await ReleaseExecutionSourceAsync().ConfigureAwait(false);
        _drainGate?.Dispose();
    }

    internal async ValueTask ReleaseExecutionSourceAsync()
    {
        if (DetachExecutionSource() is { } source)
            await source.DisposeAsync().ConfigureAwait(false);
    }

    private ZLinkProcessExecutionPool.ApplicationSource? DetachExecutionSource()
    {
        lock (_admissionGate)
        {
            var source = _drainSource;
            _drainSource = null;
            return source;
        }
    }

    internal async ValueTask ReleaseExecutionPlacementAsync()
    {
        // Capture only the ending placement's source. Refresh can schedule a
        // successor on a different source while the old source finishes.
        var source = DetachExecutionSource();
        try
        {
            var pending = await RunOnSharedGateAsync(() =>
                {
                    Task? active;
                    Task? lifecycle;
                    bool redirected;
                    lock (_admissionGate)
                    {
                        active = _active?.Completion;
                        lifecycle = _activeLifecycle?.Completion;
                        redirected = RedirectIdleMailbox();
                    }
                    if (redirected)
                        SchedulePendingWork();
                    return (Active: active, Lifecycle: lifecycle);
                })
                .ConfigureAwait(false);
            // ExecuteHandoffTransitionAsync returns its finite Import claim before
            // PrepareForTransferredActivationAsync observes the previous terminal.
            // Successor handlers start after that observation. Join only these
            // existing records' completion; their callers own their failures.
            if (pending.Active is not null)
                await Task.WhenAny(pending.Active).ConfigureAwait(false);
            if (
                pending.Lifecycle is not null
                && !ReferenceEquals(pending.Active, pending.Lifecycle)
            )
                await Task.WhenAny(pending.Lifecycle).ConfigureAwait(false);
        }
        finally
        {
            if (source is not null)
                await source.DisposeAsync().ConfigureAwait(false);
        }
    }

    public void Complete()
    {
        Func<CancellationToken, ValueTask>? drain;
        lock (_admissionGate)
        {
            if (_completed != 0)
                return;
            // Close follows the mailbox across placement changes, just like
            // terminal controls. Its terminal release participates in drain.
            CommitControlUnderLock(CloseOnGate);
            Volatile.Write(ref _completed, 1);
            drain = ReserveDrainUnderLock();
        }
        PublishDrain(drain);
    }

    private void CloseOnGate()
    {
        TaskCompletionSource<ZLinkSerialRelocationSeal>? pendingSeal;
        lock (_admissionGate)
        {
            pendingSeal = _sealRequest;
            _sealRequest = null;
            _sealRequestReservation = null;
            AbortRelocationUnderLock();
        }
        pendingSeal?.TrySetException(
            new InvalidOperationException(
                "ZLink serial execution queue closed before relocation seal completed."
            )
        );
    }

    internal void CloseApplicationAdmission()
    {
        lock (_admissionGate)
            _applicationAdmissionClosed = true;
    }

    public ValueTask<ZLinkSerialWorkItem> PostAsync(
        Func<CancellationToken, ValueTask> callback,
        CancellationToken cancellationToken
    ) =>
        PostAsync(
            callback,
            ZLinkApplicationJobQueueInvocation.HasTransferableOwnerReservation(),
            cancellationToken
        );

    internal ValueTask<ZLinkSerialWorkItem> PostAsync(
        Func<CancellationToken, ValueTask> callback,
        bool transferred,
        CancellationToken cancellationToken,
        Func<bool>? ready = null
    ) => ValueTask.FromResult(Post(callback, transferred, cancellationToken, ready));

    // Admission is synchronous: the item is accepted, or this throws the admission failure.
    internal ZLinkSerialWorkItem Post(
        Func<CancellationToken, ValueTask> callback,
        bool transferred,
        CancellationToken cancellationToken,
        Func<bool>? ready = null,
        object? executionState = null,
        IZLinkSerialTerminalRelease? terminalRelease = null
    )
    {
        cancellationToken.ThrowIfCancellationRequested();

        var admission = TryPostApplicationWithAdmission(
            callback,
            transferred,
            out var item,
            ready,
            executionState,
            terminalRelease
        );
        if (admission != ZLinkSerialPostAdmission.Accepted)
            throw CreateAdmissionException(AdmissionOperationName, admission);
        return item;
    }

    public bool TryPost(
        Func<CancellationToken, ValueTask> callback,
        out ZLinkSerialWorkItem item
    ) => TryPostApplicationWithAdmission(callback, out item) == ZLinkSerialPostAdmission.Accepted;

    public bool TryPostApplication(
        Func<CancellationToken, ValueTask> callback,
        out ZLinkSerialWorkItem item
    ) => TryPostApplicationWithAdmission(callback, out item) == ZLinkSerialPostAdmission.Accepted;

    internal ZLinkSerialPostAdmission TryPostApplicationWithAdmission(
        Func<CancellationToken, ValueTask> callback,
        out ZLinkSerialWorkItem item,
        Action<ZLinkSerialWorkItem>? initialize = null,
        ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease? operation = null
    ) =>
        TryPostApplicationWithAdmission(
            callback,
            ZLinkApplicationJobQueueInvocation.HasTransferableOwnerReservation(),
            out item,
            initialize: initialize,
            operation: operation
        );

    internal ZLinkSerialPostAdmission TryPostApplicationWithAdmission(
        Func<CancellationToken, ValueTask> callback,
        bool transferred,
        out ZLinkSerialWorkItem item,
        Func<bool>? ready = null,
        object? executionState = null,
        IZLinkSerialTerminalRelease? terminalRelease = null,
        Action<ZLinkSerialWorkItem>? initialize = null,
        ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease? operation = null
    )
    {
        var admission = TryPostApplicationWithAdmission(
            callback,
            transferred,
            out item,
            out var drain,
            ready,
            executionState,
            terminalRelease,
            initialize,
            operation
        );
        PublishDrain(drain);
        return admission;
    }

    private ZLinkSerialPostAdmission TryPostApplicationWithAdmission(
        Func<CancellationToken, ValueTask> callback,
        bool transferred,
        out ZLinkSerialWorkItem item,
        out Func<CancellationToken, ValueTask>? drain,
        Func<bool>? ready = null,
        object? executionState = null,
        IZLinkSerialTerminalRelease? terminalRelease = null,
        Action<ZLinkSerialWorkItem>? initialize = null,
        ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease? operation = null
    )
    {
        drain = null;
        ArgumentNullException.ThrowIfNull(callback);
        var candidate = new ZLinkSerialWorkItem(
            callback,
            lane: ZLinkSerialWorkLane.Application,
            ready: ready,
            executionAllowed: _executionAllowed,
            operation: operation
        );
        candidate.AcceptedState = executionState;
        ZLinkApplicationJobQueueInvocation.Scope? durable = null;
        lock (_admissionGate)
        {
            if (!CanAcceptApplicationUnderLock(candidate))
            {
                item = null!;
                return ZLinkSerialPostAdmission.Closed;
            }
            // Publication and durable inheritance use the same admission boundary.
            // A returned initial reservation uses the FIFO's existing preparation path.
            if (transferred && ZLinkApplicationJobQueueInvocation.CurrentScope is { } scope)
            {
                if (HasPendingDurableApplicationUnderLock)
                    durable = scope;
                candidate.QueuedAdmission = scope;
            }
            CommitWorkItemUnderLock(
                _applicationQueue,
                candidate,
                ZLinkSerialWorkLane.Application,
                terminalRelease,
                initialize
            );
            item = candidate;
            drain = ReserveDrainUnderLock();
        }

        durable?.ReleaseDurablePermit();
        if (transferred)
            _ = ZLinkApplicationJobQueueInvocation.TryTransferOwnerReservation();
        return ZLinkSerialPostAdmission.Accepted;
    }

    public bool TryPostNext(
        Func<CancellationToken, ValueTask> callback,
        out ZLinkSerialWorkItem item
    ) => TryPostNextWithAdmission(callback, out item) == ZLinkSerialPostAdmission.Accepted;

    internal ZLinkSerialPostAdmission TryPostNextWithAdmission(
        Func<CancellationToken, ValueTask> callback,
        out ZLinkSerialWorkItem item,
        Action<ZLinkSerialWorkItem>? initialize = null
    ) =>
        TryPostNextWithAdmission(
            callback,
            ZLinkApplicationJobQueueInvocation.HasTransferableOwnerReservation(),
            out item,
            initialize: initialize
        );

    internal ZLinkSerialPostAdmission TryPostNextWithAdmission(
        Func<CancellationToken, ValueTask> callback,
        bool transferred,
        out ZLinkSerialWorkItem item,
        Action<ZLinkSerialWorkItem>? initialize = null
    )
    {
        var admission = TryPostNextWithAdmission(
            callback,
            transferred,
            out item,
            out var drain,
            initialize
        );
        PublishDrain(drain);
        return admission;
    }

    private ZLinkSerialPostAdmission TryPostNextWithAdmission(
        Func<CancellationToken, ValueTask> callback,
        bool transferred,
        out ZLinkSerialWorkItem item,
        out Func<CancellationToken, ValueTask>? drain,
        Action<ZLinkSerialWorkItem>? initialize = null
    )
    {
        drain = null;
        ArgumentNullException.ThrowIfNull(callback);
        var candidate = new ZLinkSerialWorkItem(callback, lane: ZLinkSerialWorkLane.Lifecycle);
        lock (_admissionGate)
        {
            if (Volatile.Read(ref _completed) != 0)
            {
                item = null!;
                return ZLinkSerialPostAdmission.Closed;
            }
            CommitWorkItemUnderLock(
                _lifecycleQueue,
                candidate,
                ZLinkSerialWorkLane.Lifecycle,
                initialize: initialize
            );
            item = candidate;
            drain = ReserveDrainUnderLock();
        }

        if (transferred)
            _ = ZLinkApplicationJobQueueInvocation.TryTransferOwnerReservation();
        return ZLinkSerialPostAdmission.Accepted;
    }

    public ZLinkAcceptedWorkAdmission TryPostAccepted(
        ReadOnlyMemory<byte> payload,
        Func<CancellationToken, ValueTask> callback,
        Action relocationRelease,
        out ZLinkSerialWorkItem item
    ) =>
        TryPostAccepted(
            payload,
            callback,
            relocationRelease,
            previousOwnerMessageFollow: false,
            out item
        );

    public ZLinkAcceptedWorkAdmission TryPostAccepted(
        ReadOnlyMemory<byte> payload,
        Func<CancellationToken, ValueTask> callback,
        Action relocationRelease,
        bool previousOwnerMessageFollow,
        out ZLinkSerialWorkItem item
    ) =>
        TryPostAcceptedCore(
            payload.Length,
            null,
            payload,
            callback,
            relocationRelease,
            previousOwnerMessageFollow,
            out item
        );

    internal ZLinkAcceptedWorkAdmission TryPostAccepted(
        int payloadLength,
        Func<ReadOnlyMemory<byte>> payloadFactory,
        Func<CancellationToken, ValueTask> callback,
        Action relocationRelease,
        bool previousOwnerMessageFollow,
        out ZLinkSerialWorkItem item,
        object? acceptedState = null
    )
    {
        ArgumentNullException.ThrowIfNull(payloadFactory);
        return TryPostAcceptedCore(
            payloadLength,
            payloadFactory,
            default,
            callback,
            relocationRelease,
            previousOwnerMessageFollow,
            out item,
            acceptedState
        );
    }

    internal ZLinkAcceptedWorkAdmission TryImportAcceptedRelocation(
        ZLinkSerialRelocationSeal seal,
        ReadOnlyMemory<byte> payload,
        int payloadLength,
        object? acceptedState,
        Func<CancellationToken, ValueTask> callback,
        Action relocationRelease,
        out ZLinkSerialWorkItem item
    )
    {
        RequireSharedGate();
        return TryPostAcceptedCore(
            payloadLength,
            null,
            payload,
            callback,
            relocationRelease,
            previousOwnerMessageFollow: false,
            out item,
            acceptedState,
            capturedSeal: seal
        );
    }

    private ZLinkAcceptedWorkAdmission TryPostAcceptedCore(
        int payloadLength,
        Func<ReadOnlyMemory<byte>>? payloadFactory,
        ReadOnlyMemory<byte> payload,
        Func<CancellationToken, ValueTask> callback,
        Action relocationRelease,
        bool previousOwnerMessageFollow,
        out ZLinkSerialWorkItem item,
        object? acceptedState = null,
        ZLinkSerialRelocationSeal? capturedSeal = null
    )
    {
        ArgumentNullException.ThrowIfNull(callback);
        ArgumentNullException.ThrowIfNull(relocationRelease);
        if (payloadLength < 0)
            throw new ArgumentOutOfRangeException(nameof(payloadLength));
        EnsureRelocationRecordLength(payloadLength);
        Func<CancellationToken, ValueTask>? drain;

        lock (_admissionGate)
        {
            var candidate = new ZLinkSerialWorkItem(
                callback,
                relocationRelease,
                previousOwnerMessageFollow,
                ZLinkSerialWorkLane.Application,
                _nextAcceptedSequence,
                payload,
                payloadFactory,
                executionAllowed: _executionAllowed
            );
            candidate.AcceptedState = acceptedState;
            if (!CanAcceptApplicationUnderLock(candidate))
            {
                item = null!;
                return ZLinkAcceptedWorkAdmission.Closed;
            }
            if (
                capturedSeal is not null
                    ? !Matches(capturedSeal)
                    : _relocated || _relocation?.IngressFrozen == true
            )
            {
                item = null!;
                return ZLinkAcceptedWorkAdmission.RelocationMoving;
            }
            TryCommitAcceptedWorkUnderLock(
                candidate,
                out item,
                out var scheduleDrain,
                capturedSeal is not null
            );
            drain = scheduleDrain ? ReserveDrainUnderLock() : null;
        }

        _ = ZLinkApplicationJobQueueInvocation.TryTransferOwnerReservation();
        PublishDrain(drain);
        return ZLinkAcceptedWorkAdmission.Accepted;
    }

    private static void EnsureRelocationRecordLength(int payloadLength) =>
        _ = checked(RelocationJournalRecordHeaderBytes + (long)payloadLength);

    public bool TryPostFinal(
        Func<CancellationToken, ValueTask> callback,
        out ZLinkSerialWorkItem item
    )
    {
        ArgumentNullException.ThrowIfNull(callback);
        // The terminal closes admission, but it must remain behind every
        // application turn that was already accepted. Placing it in the
        // lifecycle lane would let lifecycle priority overtake and dispose
        // those accepted turns.
        var candidate = new ZLinkSerialWorkItem(callback, lane: ZLinkSerialWorkLane.Application);
        Func<CancellationToken, ValueTask>? drain;
        lock (_admissionGate)
        {
            if (Volatile.Read(ref _completed) != 0)
            {
                item = null!;
                return false;
            }

            if (_sharedOwner is null)
                AbortRelocationUnderLock();
            else
                candidate.PreparePublication = () =>
                {
                    lock (_admissionGate)
                        AbortRelocationUnderLock();
                };
            CommitWorkItemUnderLock(_applicationQueue, candidate, ZLinkSerialWorkLane.Application);
            Volatile.Write(ref _completed, 1);
            item = candidate;
            drain = ReserveDrainUnderLock();
        }
        PublishDrain(drain);
        return true;
    }

    internal ValueTask<ZLinkSerialRelocationSeal?> TrySealRelocationAsync() =>
        RunOnSharedGateAsync(() => TrySealRelocationOnGate(out var seal) ? seal : null);

    internal ValueTask<(
        bool Succeeded,
        ZLinkSerialRelocationSeal Seal,
        ulong FirstReservedSequence
    )> TrySealRelocationAsync(
        int reservedAcceptedSequences,
        Func<IReadOnlyList<ZLinkAcceptedWorkRecord>, bool> admit
    ) =>
        RunOnSharedGateAsync(() =>
        {
            var succeeded = TrySealRelocationOnGate(
                reservedAcceptedSequences,
                admit,
                out var seal,
                out var first
            );
            return (succeeded, seal, first);
        });

    internal ValueTask<bool> TryAbortRelocationAsync(ZLinkSerialRelocationSeal seal) =>
        RunOnSharedGateAsync(() => TryAbortRelocationOnGate(seal));

    internal ValueTask<bool> TryOpenRelocationAfterMessageFollowAsync(
        ZLinkSerialRelocationSeal seal
    ) => RunOnSharedGateAsync(() => TryOpenRelocationAfterMessageFollowOnGate(seal));

    internal ValueTask<(
        bool Succeeded,
        IReadOnlyList<ZLinkAcceptedWorkRecord> Held
    )> TryCommitRelocationAsync(ZLinkSerialRelocationSeal seal) =>
        RunOnSharedGateAsync(() =>
        {
            var succeeded = TryCommitRelocationOnGate(seal, out var held);
            return (succeeded, held);
        });

    internal ValueTask<(
        bool Succeeded,
        IReadOnlyList<ZLinkAcceptedWorkRecord> Held
    )> TryFreezeRelocationIngressAsync(ZLinkSerialRelocationSeal seal) =>
        RunOnSharedGateAsync(() =>
        {
            var succeeded = TryFreezeRelocationIngressOnGate(seal, out var held);
            return (succeeded, held);
        });

    private bool TrySealRelocationOnGate(out ZLinkSerialRelocationSeal seal)
    {
        RequireSharedGate();
        lock (_admissionGate)
        {
            if (_sharedOwner is not null)
                ImportSharedPublished();
            if (
                _relocated
                || _relocation is not null
                || _active is not null
                || _activeLifecycle is not null
                || _acceptedOperations != 0
                || _sealRequest is not null
                || Volatile.Read(ref _completed) != 0
            )
            {
                seal = null!;
                return false;
            }
            seal = SealUnderLock();
            return true;
        }
    }

    private bool TrySealRelocationOnGate(
        int reservedAcceptedSequences,
        Func<IReadOnlyList<ZLinkAcceptedWorkRecord>, bool> admit,
        out ZLinkSerialRelocationSeal seal,
        out ulong firstReservedSequence
    )
    {
        RequireSharedGate();
        ArgumentNullException.ThrowIfNull(admit);
        if (reservedAcceptedSequences < 0)
            throw new ArgumentOutOfRangeException(nameof(reservedAcceptedSequences));
        lock (_admissionGate)
        {
            if (_sharedOwner is not null)
                ImportSharedPublished();
            if (
                _relocated
                || _relocation is not null
                || _active is not null
                || _activeLifecycle is not null
                || _acceptedOperations != 0
                || _sealRequest is not null
                || Volatile.Read(ref _completed) != 0
            )
            {
                seal = null!;
                firstReservedSequence = 0;
                return false;
            }
            var captured = _applicationQueue
                .Where(static item => item.IsAccepted)
                .Select(static item => item.CreateAcceptedRecord())
                .ToArray();
            if (!admit(captured))
            {
                seal = null!;
                firstReservedSequence = 0;
                return false;
            }
            seal = SealUnderLock(reservedAcceptedSequences, captured);
            firstReservedSequence = seal.FirstReservedSequence;
            return true;
        }
    }

    public ValueTask<ZLinkSerialRelocationSeal> SealRelocationAsync(
        CancellationToken cancellationToken
    ) => SealRelocationAsync(static () => 0, cancellationToken);

    internal ValueTask<ZLinkSerialRelocationSeal> SealRelocationAsync(
        Func<int> reserveAcceptedSequencesAtBoundary,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(reserveAcceptedSequencesAtBoundary);
        TaskCompletionSource<ZLinkSerialRelocationSeal> request;
        Func<CancellationToken, ValueTask>? drain = null;
        lock (_admissionGate)
        {
            if (_relocated)
                throw new InvalidOperationException(
                    "ZLink serial queue owner has already relocated."
                );
            if (_relocation is not null)
                throw new InvalidOperationException(
                    "ZLink serial queue owner is already sealed for relocation."
                );
            if (Volatile.Read(ref _completed) != 0)
                throw new InvalidOperationException("ZLink serial execution queue is closed.");
            if (_sealRequest is not null)
                throw new InvalidOperationException(
                    "ZLink serial execution queue already has a pending relocation seal."
                );

            request = new TaskCompletionSource<ZLinkSerialRelocationSeal>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            _sealRequest = request;
            _sealRequestReservation = reserveAcceptedSequencesAtBoundary;
            if (
                _sharedOwner is null
                && _active is null
                && _activeLifecycle is null
                && _acceptedOperations == 0
            )
                CompleteSealRequestUnderLock();
            else
                drain = ReserveDrainUnderLock();
        }
        PublishDrain(drain);
        return AwaitSealRequestAsync(request, cancellationToken);
    }

    private async ValueTask<ZLinkSerialRelocationSeal> AwaitSealRequestAsync(
        TaskCompletionSource<ZLinkSerialRelocationSeal> request,
        CancellationToken cancellationToken
    )
    {
        try
        {
            return await request.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            if (!IsInsideSharedGate)
            {
                await DispatchTerminalAsync(() => CancelSealRequest(request)).ConfigureAwait(false);
                throw;
            }
            CancelSealRequest(request);
            throw;
        }
    }

    private void CancelSealRequest(TaskCompletionSource<ZLinkSerialRelocationSeal> request)
    {
        Func<CancellationToken, ValueTask>? drain = null;
        lock (_admissionGate)
        {
            if (ReferenceEquals(_sealRequest, request))
            {
                _sealRequest = null;
                _sealRequestReservation = null;
                drain = ReserveDrainUnderLock();
            }
            else if (request.Task.IsCompletedSuccessfully && Matches(request.Task.Result))
            {
                AbortRelocationUnderLock();
                drain = ReserveDrainUnderLock();
            }
        }
        PublishDrain(drain);
    }

    internal bool TryAbortRelocationOnGate(ZLinkSerialRelocationSeal seal)
    {
        RequireSharedGate();
        ArgumentNullException.ThrowIfNull(seal);
        Func<CancellationToken, ValueTask>? drain;
        lock (_admissionGate)
        {
            if (!Matches(seal))
                return false;
            AbortRelocationUnderLock();
            drain = ReserveDrainUnderLock();
        }
        PublishDrain(drain);
        return true;
    }

    internal void BeginTargetPreparationOnGate(ZLinkSerialRelocationSeal seal)
    {
        RequireSharedGate();
        lock (_admissionGate)
        {
            if (!Matches(seal) || _activeLifecycle is not null)
                throw new InvalidOperationException(
                    "Target staging requires an unowned sealed lifecycle."
                );
            _relocation!.PreparationOwner = new ZLinkSerialWorkItem(
                static _ => ValueTask.CompletedTask,
                lane: ZLinkSerialWorkLane.Lifecycle
            );
            _activeLifecycle = _relocation.PreparationOwner;
        }
    }

    internal ZLinkSerialWorkItem? TryPostTargetPreparation(
        Func<CancellationToken, ValueTask> callback
    )
    {
        Func<CancellationToken, ValueTask>? drain;
        ZLinkSerialWorkItem work;
        lock (_admissionGate)
        {
            if (_relocation?.PreparationOwner is not { } owner)
                return null;
            RequireSharedGate();
            work = new ZLinkSerialWorkItem(callback, lane: ZLinkSerialWorkLane.Lifecycle)
            {
                LifecycleOwner = owner,
            };
            CommitWorkItemUnderLock(_lifecycleQueue, work, ZLinkSerialWorkLane.Lifecycle);
            drain = ReserveDrainUnderLock();
        }
        PublishDrain(drain);
        return work;
    }

    internal bool TryOpenRelocationAfterMessageFollowOnGate(ZLinkSerialRelocationSeal seal)
    {
        RequireSharedGate();
        ArgumentNullException.ThrowIfNull(seal);
        Func<CancellationToken, ValueTask>? drain;
        lock (_admissionGate)
        {
            if (!Matches(seal))
                return false;
            var relocation = _relocation!;
            if (_sharedOwner is not null)
            {
                relocation.Captured.ImportPublished();
                relocation.Held.ImportPublished();
            }
            var direct = new ZLinkSerialWorkQueue();
            while (relocation.Captured.TryDequeue(out var item))
                RestoreInTargetOrder(item);
            while (relocation.Held.TryDequeue(out var item))
            {
                if (item.PreviousOwnerMessageFollow)
                    RestoreInTargetOrder(item);
                else
                    direct.Enqueue(item);
            }
            while (direct.TryDequeue(out var item))
                RestoreInTargetOrder(item);
            EndRelocationUnderLock();
            drain = ReserveDrainUnderLock();
        }
        PublishDrain(drain);
        return true;

        void RestoreInTargetOrder(ZLinkSerialWorkItem item)
        {
            // New ingress may have reserved its original sequence before the
            // imported prefix arrived. Later relocations use the order now
            // established by this target queue.
            if (item.IsAccepted)
            {
                item.AcceptedSequence = _nextAcceptedSequence;
                _nextAcceptedSequence = checked(_nextAcceptedSequence + 1);
            }
            RestoreHeldItemUnderGate(item);
        }
    }

    private void AbortRelocationUnderLock()
    {
        if (_relocation is null)
            return;
        if (_sharedOwner is not null)
        {
            _relocation.Captured.ImportPublished();
            _relocation.Held.ImportPublished();
        }
        while (_relocation.Captured.TryDequeue(out var item))
            _applicationQueue.Enqueue(item);
        while (_relocation.Held.TryDequeue(out var item))
            RestoreHeldItemUnderGate(item);
        EndRelocationUnderLock();
    }

    private void EndRelocationUnderLock()
    {
        if (_relocation?.PreparationOwner is { } owner && ReferenceEquals(_activeLifecycle, owner))
        {
            _activeLifecycle = null;
            owner.ReleaseForRelocation(_reportHandlerException);
        }
        _relocation = null;
    }

    private void RestoreHeldItemUnderGate(ZLinkSerialWorkItem item)
    {
        if (_sharedOwner is null)
            _applicationQueue.Enqueue(item);
        else
            _applicationQueue.Adopt(item);
    }

    internal bool TryCommitRelocationOnGate(
        ZLinkSerialRelocationSeal seal,
        out IReadOnlyList<ZLinkAcceptedWorkRecord> held
    )
    {
        RequireSharedGate();
        ArgumentNullException.ThrowIfNull(seal);
        ZLinkSerialWorkItem[] released;
        lock (_admissionGate)
        {
            if (!Matches(seal))
            {
                held = [];
                return false;
            }

            if (_sharedOwner is not null)
                _relocation!.Held.ImportPublished();
            held = _relocation!.Held.Select(static item => item.CreateAcceptedRecord()).ToArray();
            _relocation.Captured.ImportPublished();
            released = _relocation.Captured.Concat(_relocation.Held).ToArray();
            _relocation.Captured.Clear();
            _relocation.Held.Clear();
            EndRelocationUnderLock();
            _relocated = true;
        }

        foreach (var item in released)
            item.ReleaseForRelocation(ReportHandlerException);
        return true;
    }

    internal bool TryFreezeRelocationIngressOnGate(
        ZLinkSerialRelocationSeal seal,
        out IReadOnlyList<ZLinkAcceptedWorkRecord> held
    )
    {
        RequireSharedGate();
        ArgumentNullException.ThrowIfNull(seal);
        lock (_admissionGate)
        {
            if (!Matches(seal))
            {
                held = [];
                return false;
            }
            _relocation!.IngressFrozen = true;
            if (_sharedOwner is not null)
                _relocation.Held.ImportPublished();
            held = _relocation.Held.Select(static item => item.CreateAcceptedRecord()).ToArray();
            return true;
        }
    }

    private bool Matches(ZLinkSerialRelocationSeal seal)
    {
        return _relocation is not null && _relocation.Serial == seal.Serial;
    }

    private void CommitWorkItemUnderLock(
        ZLinkSerialWorkQueue destination,
        ZLinkSerialWorkItem item,
        ZLinkSerialWorkLane lane,
        IZLinkSerialTerminalRelease? terminalRelease = null,
        Action<ZLinkSerialWorkItem>? initialize = null
    )
    {
        // This queue owns ordering only. The queued callback retains the
        // actual Core receive owner until its terminal path disposes it.
        item.BindTerminalRelease(this);
        if (item.ReservationHeld)
            CommitReservationUnderLock(lane);
        item.TerminalRelease = terminalRelease;
        initialize?.Invoke(item);
        PublishWorkUnderLock(destination, item);
    }

    private void PublishWorkUnderLock(ZLinkSerialWorkQueue destination, ZLinkSerialWorkItem item)
    {
        if (_sharedOwner is null)
        {
            destination.Enqueue(item);
            return;
        }
        destination.Publish(item);
        if (_readyItem is not null)
            PublishSharedNotificationUnderLock();
    }

    private void PublishSharedNotificationUnderLock()
    {
        if (_executionOwnerProvider is null)
            _sharedOwner!._applicationQueue.Publish(new ZLinkSerialWorkItem(this));
    }

    private bool IsApplicationAdmissionClosed =>
        Volatile.Read(ref _completed) != 0 || _applicationAdmissionClosed;

    private bool CanAcceptApplicationUnderLock(ZLinkSerialWorkItem candidate) =>
        !IsApplicationAdmissionClosed && candidate.IsAdmittedByGate();

    private void TryCommitAcceptedWorkUnderLock(
        ZLinkSerialWorkItem candidate,
        out ZLinkSerialWorkItem item,
        out bool scheduleDrain,
        bool importCaptured = false
    )
    {
        if (_nextAcceptedSequence == ulong.MaxValue)
            throw new InvalidOperationException("ZLink accepted-work sequence is exhausted.");

        var acceptedSequence = _nextAcceptedSequence;
        var destination = importCaptured
            ? _relocation!.Captured
            : _relocation?.Held ?? _applicationQueue;
        CommitWorkItemUnderLock(destination, candidate, ZLinkSerialWorkLane.Application);
        _nextAcceptedSequence = acceptedSequence + 1;

        item = candidate;
        scheduleDrain = _relocation is null;
    }

    private void CommitReservationUnderLock(ZLinkSerialWorkLane lane)
    {
        ref var pendingCount = ref PendingCount(lane);
        if (lane == ZLinkSerialWorkLane.Application && pendingCount == 0)
            _applicationDrained = null;
        pendingCount++;
    }

    private void ReleaseReservedSlotUnderLock(ZLinkSerialWorkLane lane)
    {
        ref var pendingCount = ref PendingCount(lane);
        pendingCount--;
        if (lane == ZLinkSerialWorkLane.Application && pendingCount == 0)
            _applicationDrained?.TrySetResult();
        if (lane == ZLinkSerialWorkLane.Application)
            SignalHostShutdownApplicationDrainIfReadyUnderLock();
    }

    private ref int PendingCount(ZLinkSerialWorkLane lane)
    {
        if (lane == ZLinkSerialWorkLane.Application)
            return ref _applicationPendingCount;
        return ref _lifecyclePendingCount;
    }

    public async ValueTask RunAsync(
        Func<CancellationToken, ValueTask> callback,
        CancellationToken cancellationToken
    )
    {
        var completion = RunAsync(callback, cancellationToken, out var drain);
        PublishDrain(drain);
        await completion.ConfigureAwait(false);
    }

    internal ValueTask RunAsync(
        Func<CancellationToken, ValueTask> callback,
        CancellationToken cancellationToken,
        out Func<CancellationToken, ValueTask>? drain
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var admission = TryPostApplicationWithAdmission(
            callback,
            ZLinkApplicationJobQueueInvocation.HasTransferableOwnerReservation(),
            out var item,
            out drain
        );
        if (admission != ZLinkSerialPostAdmission.Accepted)
            throw CreateAdmissionException(AdmissionOperationName, admission);
        return new ValueTask(item.Completion.WaitAsync(cancellationToken));
    }

    internal async ValueTask RunLifecycleAsync(
        Func<CancellationToken, ValueTask> callback,
        CancellationToken cancellationToken,
        Action<ZLinkSerialWorkItem>? initialize = null
    )
    {
        var completion = RunLifecycleAsync(callback, cancellationToken, out var drain, initialize);
        PublishDrain(drain);
        await completion.ConfigureAwait(false);
    }

    internal ValueTask RunLifecycleAsync(
        Func<CancellationToken, ValueTask> callback,
        CancellationToken cancellationToken,
        out Func<CancellationToken, ValueTask>? drain,
        Action<ZLinkSerialWorkItem>? initialize = null
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var admission = TryPostNextWithAdmission(
            callback,
            ZLinkApplicationJobQueueInvocation.HasTransferableOwnerReservation(),
            out var item,
            out drain,
            initialize
        );
        if (admission != ZLinkSerialPostAdmission.Accepted)
            throw CreateAdmissionException("lifecycle", admission);
        return new ValueTask(item.Completion.WaitAsync(cancellationToken));
    }

    private static ZLinkFrameworkException CreateAdmissionException(
        string lane,
        ZLinkSerialPostAdmission admission
    )
    {
        return new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.ShuttingDown,
            $"The serial {lane} queue is closed."
        );
    }

    private Func<CancellationToken, ValueTask>? ReserveDrainUnderLock()
    {
        if (_sharedOwner is not null)
            return _notifyShared;
        if (
            _drainScheduled != 0
            || (
                PoolFailure is null
                && !HasRunnableApplicationUnderLock()
                && _activeLifecycle?.ReadyContinuation is null
                && !HasRunnableLifecycle()
            )
        )
            return null;
        Volatile.Write(ref _drainScheduled, 1);
        return DrainAsync;
    }

    internal void PublishDrain(Func<CancellationToken, ValueTask>? drain)
    {
        if (drain is null)
            return;
        if (_sharedOwner is not null)
        {
            _ = drain(CancellationToken.None);
            return;
        }
        ScheduleSharedDrain();
    }

    internal void SchedulePendingWork()
    {
        Func<CancellationToken, ValueTask>? drain;
        lock (_admissionGate)
        {
            if (_readyItem is not null)
                PublishSharedNotificationUnderLock();
            drain = ReserveDrainUnderLock();
        }
        PublishDrain(drain);
    }

    internal void NotifyReadiness()
    {
        if (_sharedOwner is null)
        {
            SchedulePendingWork();
            return;
        }
        lock (_admissionGate)
            if (_readyItem is not null)
                PublishSharedNotificationUnderLock();
        _ = NotifySharedAsync(CancellationToken.None);
    }

    private ValueTask NotifySharedAsync(CancellationToken cancellationToken)
    {
        var owner = Volatile.Read(ref _sharedOwner);
        if (owner is null)
        {
            Func<CancellationToken, ValueTask>? drain;
            lock (_admissionGate)
                drain = ReserveDrainUnderLock();
            PublishDrain(drain);
            return ValueTask.CompletedTask;
        }
        if (_executionOwnerProvider is not null)
            lock (owner._admissionGate)
                owner._applicationQueue.Publish(new ZLinkSerialWorkItem(this));
        owner.GateOperation?.Invoke(ZLinkSerialGateOperation.Acquire);
        if (
            Interlocked.CompareExchange(ref owner._drainScheduled, SharedGateOwned, SharedGateIdle)
            == SharedGateIdle
        )
            owner.ScheduleSharedDrain();
        else
        {
            // 2 records a publication made while the one gate owner is busy.
            // Its failed idle transition forces another acquire scan, so a
            // publisher cannot lose a wakeup at the end of a drain.
            owner.GateOperation?.Invoke(ZLinkSerialGateOperation.Notify);
            if (
                Interlocked.CompareExchange(
                    ref owner._drainScheduled,
                    SharedGateNotified,
                    SharedGateOwned
                ) == SharedGateIdle
            )
                _ = owner.NotifySharedAsync(cancellationToken);
        }
        return ValueTask.CompletedTask;
    }

    private ValueTask RunScheduledDrain(ZLinkProcessExecutionPool.ApplicationSource source)
    {
        var drain = _taskRunner.RunQueuedTurn(
            static (self, token) =>
                ReferenceEquals(self._sharedOwner, self)
                    ? self.DrainSharedAsync(token)
                    : self.DrainAsync(token),
            this
        );
        if (drain.IsCompleted)
            drain.GetAwaiter().GetResult();
        else
            source.Retain(drain);
        return ValueTask.CompletedTask;
    }

    private void ScheduleSharedDrain()
    {
        ZLinkProcessExecutionPool.ApplicationSource source;
        lock (_admissionGate)
        {
            if (_drained.Task.IsCompleted)
                return;
            if (_drainSource is null)
            {
                ZLinkProcessExecutionPool.ApplicationSource? created = null;
                created = ZLinkProcessExecutionPool.CreateApplicationSource(
                    _ => RunScheduledDrain(created!),
                    error => _errorSink.ReportRuntimeTaskException("serial-queue-drain", error),
                    maximumConcurrentTurns: ZLinkProcessExecutionPool.ApplicationWorkerCount,
                    onPoolFailure: ScheduleFailedDrain
                );
                _drainSource = created;
            }
            source = _drainSource;
            if (source.Signal() is not null)
                ScheduleFailedDrain(source);
        }
    }

    private Exception? PoolFailure => (_sharedOwner ?? this)._drainSource?.PoolFailure;

    private void ScheduleFailedDrain(ZLinkProcessExecutionPool.ApplicationSource source)
    {
        // An idle gate has no consumer reservation. The next publication will
        // acquire it and encounter the failed source when signalling.
        if (_sharedOwner is null)
        {
            lock (_admissionGate)
            {
                if (!ReferenceEquals(source, _drainSource))
                    return;
                if (_drainScheduled == 0 && ReserveDrainUnderLock() is null)
                    return;
            }
        }
        else if (Volatile.Read(ref _drainScheduled) == SharedGateIdle)
            return;
        if (Interlocked.Exchange(ref _failureScheduled, 1) == 0)
            ThreadPool.UnsafeQueueUserWorkItem(
                static state => _ = state.Queue.ContinueDrainAsync(state.Source),
                (Queue: this, Source: source),
                false
            );
    }

    private int _failureScheduled;

    private async Task ContinueDrainAsync(ZLinkProcessExecutionPool.ApplicationSource source)
    {
        await source.Completion.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        lock (_admissionGate)
        {
            Volatile.Write(ref _failureScheduled, 0);
            if (!ReferenceEquals(source, _drainSource) || _drainScheduled == 0)
                return;
        }
        try
        {
            if (ReferenceEquals(this, _sharedOwner))
                await DrainSharedAsync(CancellationToken.None).ConfigureAwait(false);
            else
                await DrainAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception error)
        {
            _errorSink.ReportRuntimeTaskException("serial-queue-drain", error);
        }
    }

    private void ImportSharedApplication(ZLinkSerialWorkItem item)
    {
        item.PreparePublication?.Invoke();
        if (item.Mailbox is { } mailbox)
        {
            if (!ReferenceEquals(mailbox._sharedOwner, this))
                return;
            mailbox.ImportSharedPublished();
            mailbox.RegisterSharedHead();
        }
        else
            _applicationQueue.Enqueue(item);
    }

    private void ImportSharedLifecycle(ZLinkSerialWorkItem item)
    {
        if (
            ReferenceEquals(item.LifecycleOwner, _relocation?.PreparationOwner)
            && item.LifecycleOwner is not null
            && item.Resume is null
        )
        {
            _lifecycleQueue.Enqueue(item);
            return;
        }
        if (item.LifecycleOwner is { } owner)
        {
            if (ReferenceEquals(_activeLifecycle, owner) && owner.ReadyContinuation is null)
                owner.ReadyContinuation = item;
            else if (item.Resume is not null)
            {
                // The original lifecycle slot ended. This continuation drains as application work.
                item.Lane = ZLinkSerialWorkLane.Application;
                _applicationQueue.Enqueue(item);
            }
            else
                item.ReleaseForRelocation(_reportHandlerException);
        }
        else
            _lifecycleQueue.Enqueue(item);
    }

    private void ImportSharedPublished()
    {
        _applicationQueue.ImportPublished(_importSharedApplication);
        _lifecycleQueue.ImportPublished(_importSharedLifecycle);
    }

    private void RegisterSharedHead()
    {
        if (_readyItem is not { Next: null } ready)
            return;
        if (
            PoolFailure is not null && (_applicationQueue.Count > 0 || _lifecycleQueue.Count > 0)
            || HasRunnableApplicationUnderLock()
            || _activeLifecycle?.ReadyContinuation is not null
            || HasRunnableLifecycle()
        )
            _sharedOwner!._applicationQueue.Enqueue(ready);
    }

    private async ValueTask DrainSharedAsync(CancellationToken cancellationToken)
    {
        var sliceStartedAt = Stopwatch.GetTimestamp();
        while (true)
        {
            ImportSharedPublished();
            if (TryTakeNextCore(out var selected, out _))
            {
                var mailbox = selected.Mailbox ?? this;
                var item = selected;
                if (selected.Mailbox is not null)
                {
                    if (!ReferenceEquals(mailbox._sharedOwner, this))
                        continue;
                    if (mailbox.RedirectIdleMailbox())
                    {
                        Func<CancellationToken, ValueTask>? redirected;
                        lock (mailbox._admissionGate)
                            redirected = mailbox.ReserveDrainUnderLock();
                        mailbox.PublishDrain(redirected);
                        continue;
                    }
                    if (!mailbox.TryTakeNextCore(out item, out _))
                        continue;
                }
                var turn = new ZLinkSerialTurn(
                    mailbox._postResume,
                    mailbox._tryPostCallback,
                    mailbox._reportHandlerException,
                    item,
                    this
                );
                var result = await item.InvokeAsync(
                        mailbox._reportHandlerException,
                        mailbox.GetExecutionToken(item),
                        turn,
                        PoolFailure
                    )
                    .ConfigureAwait(false);
                if (result == ZLinkSerialWorkItemResult.Paused)
                    mailbox.RestorePaused(item);
                if (ReferenceEquals(mailbox._sharedOwner, this))
                {
                    if (mailbox._readyItem is null)
                        mailbox._active = null;
                    mailbox.CompleteSharedSealRequest();
                    mailbox.RegisterSharedHead();
                }
                if (Stopwatch.GetElapsedTime(sliceStartedAt) >= _policy.OwnerTimeBudget)
                {
                    ScheduleSharedDrain();
                    return;
                }
                continue;
            }
            // A producer either marks this owner notified or wins the idle
            // CAS itself. There is no independent Actor drain reservation.
            GateOperation?.Invoke(ZLinkSerialGateOperation.Release);
            if (
                Interlocked.CompareExchange(ref _drainScheduled, SharedGateIdle, SharedGateOwned)
                == SharedGateOwned
            )
            {
                TrySignalDrained();
                return;
            }
            GateOperation?.Invoke(ZLinkSerialGateOperation.Scan);
            Interlocked.CompareExchange(ref _drainScheduled, SharedGateOwned, SharedGateNotified);
        }
    }

    internal bool IsCurrentLifecycleTurn =>
        ZLinkSerialTurn.Current?.LifecycleOwner is { } owner
        && ReferenceEquals(_activeLifecycle, owner);

    internal bool IsInsideSharedGate =>
        _sharedOwner is null
        || ZLinkSerialTurn.Current is { } turn
            && ReferenceEquals(turn.ExecutionGate, _sharedOwner)
            && !turn.Suspended.IsCompleted;

    private void RequireSharedGate()
    {
        if (!IsInsideSharedGate)
            throw new InvalidOperationException("Shared queue state requires its execution gate.");
    }

    internal async ValueTask<T> RunOnSharedGateAsync<T>(Func<T> operation)
    {
        bool insideSharedGate;
        lock (_admissionGate)
            insideSharedGate = IsInsideSharedGate;
        // Decide under admission, run the operation outside it.
        if (insideSharedGate)
            return operation();
        T result = default!;
        var item = PostControl(() => result = operation());
        await item.Completion.ConfigureAwait(false);
        return result;
    }

    private ZLinkSerialWorkItem PostControl(Action operation)
    {
        ZLinkSerialWorkItem item;
        Func<CancellationToken, ValueTask>? drain;
        lock (_admissionGate)
        {
            item = CommitControlUnderLock(operation);
            drain = ReserveDrainUnderLock();
        }
        PublishDrain(drain);
        return item;
    }

    private ZLinkSerialWorkItem CommitControlUnderLock(Action operation)
    {
        var item = new ZLinkSerialWorkItem(
            _ =>
            {
                operation();
                return ValueTask.CompletedTask;
            },
            reservationHeld: false
        );
        CommitWorkItemUnderLock(_applicationQueue, item, ZLinkSerialWorkLane.Application);
        return item;
    }

    internal ValueTask DispatchTerminalAsync(Action operation) =>
        new(PostControl(operation).Completion);

    private void CompleteSharedSealRequest()
    {
        if (_sealRequest is not null)
            lock (_admissionGate)
                CompleteSealRequestUnderLock();
    }

    private void ReleaseDrain()
    {
        Func<CancellationToken, ValueTask>? drain;
        lock (_admissionGate)
        {
            Volatile.Write(ref _drainScheduled, 0);
            drain =
                _applicationQueue.Count > 0
                || _lifecycleQueue.Count > 0
                || _activeLifecycle?.ReadyContinuation is not null
                    ? ReserveDrainUnderLock()
                    : null;
        }
        PublishDrain(drain);
        TrySignalDrained();
    }

    private async ValueTask DrainAsync(CancellationToken cancellationToken)
    {
        _ = cancellationToken;
        if (!await _drainGate!.WaitAsync(0, CancellationToken.None).ConfigureAwait(false))
            return;

        try
        {
            var sliceStartedAt = Stopwatch.GetTimestamp();
            while (true)
            {
                // A standalone drain captured before promotion can start after
                // the shared owner has already taken over this mailbox.
                if (RedirectIdleMailbox() || _sharedOwner is not null)
                {
                    GateOperation?.Invoke(ZLinkSerialGateOperation.ConsumerTransfer);
                    break;
                }
                if (!TryTakeNext(out var item, out var claimGeneration))
                    break;
                var turn = new ZLinkSerialTurn(
                    _postResume,
                    _tryPostCallback,
                    _reportHandlerException,
                    item
                );
                var result = await item.InvokeAsync(
                        _reportHandlerException,
                        GetExecutionToken(item),
                        turn,
                        PoolFailure
                    )
                    .ConfigureAwait(false);
                if (result == ZLinkSerialWorkItemResult.Paused)
                    RestorePaused(item);
                lock (_admissionGate)
                {
                    if (ReferenceEquals(_active, item) && _activeClaimGeneration == claimGeneration)
                    {
                        _active = null;
                        _activeClaimGeneration = 0;
                    }
                    CompleteSealRequestUnderLock();
                    if (RedirectIdleMailbox())
                        break;
                }
                if (Stopwatch.GetElapsedTime(sliceStartedAt) >= _policy.OwnerTimeBudget)
                    break;
            }
        }
        finally
        {
            lock (_admissionGate)
            {
                if (_sharedOwner is null)
                {
                    _active = null;
                    _activeClaimGeneration = 0;
                }
            }
            _drainGate.Release();
            ReleaseDrain();
        }
    }

    private bool TryTakeNext(out ZLinkSerialWorkItem item, out ulong claimGeneration)
    {
        GateOperation?.Invoke(ZLinkSerialGateOperation.ConsumerAdmissionLock);
        lock (_admissionGate)
            return TryTakeNextCore(out item, out claimGeneration);
    }

    private bool TryTakeNextCore(out ZLinkSerialWorkItem item, out ulong claimGeneration)
    {
        claimGeneration = 0;
        if (PoolFailure is not null && (_sealRequest is not null || _relocation is not null))
            CloseOnGate();
        if (_sealRequest is not null)
        {
            if (_acceptedOperations == 0)
                CompleteSealRequestUnderLock();
            else
            {
                if (!TryDequeueInfrastructureUnderLock(out item!))
                    return false;
                claimGeneration = ClaimUnderLock(item);
                return true;
            }
        }
        if (!TryDequeueNextUnderLock(out item!))
            return false;
        claimGeneration = ClaimUnderLock(item);
        if (item.IsAccepted)
            _acceptedOperations++;
        return true;
    }

    private void RestorePaused(ZLinkSerialWorkItem item)
    {
        lock (_admissionGate)
        {
            // Selection already placed this item ahead of the unready prefix.
            // Preserve that decision when invocation pauses. A yielded lifecycle turn
            // resumes from the application lane; a lifecycle callback that did not start
            // returns to its own lane.
            var unstartedLifecycle =
                item.Lane == ZLinkSerialWorkLane.Lifecycle && item.Resume is null;
            (unstartedLifecycle ? _lifecycleQueue : _applicationQueue).InsertAfter(item, null);
            if (unstartedLifecycle && ReferenceEquals(_activeLifecycle, item))
                _activeLifecycle = null;
            if (ReferenceEquals(_active, item))
            {
                _active = null;
                _activeClaimGeneration = 0;
            }
            if (item.IsAccepted)
                _acceptedOperations--;
            if (item.TerminalExecutionOwner is { } owner)
            {
                item.TerminalExecutionOwner = null;
                if (!ReferenceEquals(owner, this))
                    lock (owner._admissionGate)
                        owner._pendingCount--;
            }
            GateOperation?.Invoke(ZLinkSerialGateOperation.PausedRestored);
        }
    }

    private long _startedAt;
    private long _lifecycleStartedAt;

    internal void CollectRunning(List<string> items, string owner, string kind)
    {
        var current = Volatile.Read(ref _active);
        var lifecycle = Volatile.Read(ref _activeLifecycle);
        if (lifecycle is not null)
            Add(lifecycle, Volatile.Read(ref _lifecycleStartedAt), "lifecycle");
        if (current is not null && current != lifecycle && current.Resume is null)
            Add(current, Volatile.Read(ref _startedAt), kind);

        void Add(ZLinkSerialWorkItem item, long started, string category)
        {
            if (started != 0 && !item.Completion.IsCompleted)
                items.Add(
                    $"{owner} {category} {item.CallbackName} {Stopwatch.GetElapsedTime(started).TotalMilliseconds:F0}ms"
                );
        }
    }

    private ulong ClaimUnderLock(ZLinkSerialWorkItem item)
    {
        ConsumerSelected?.Invoke();
        _startedAt = Stopwatch.GetTimestamp();
        if (item.Lane == ZLinkSerialWorkLane.Lifecycle && item.LifecycleOwner is null)
            _lifecycleStartedAt = _startedAt;
        if (_sharedOwner is { } owner)
        {
            item.TerminalExecutionOwner = owner;
            if (!ReferenceEquals(owner, this))
                lock (owner._admissionGate)
                    owner._pendingCount++;
            if (item.ReservationHeld)
                _active = item;
            if (item.Lane == ZLinkSerialWorkLane.Lifecycle && item.LifecycleOwner is null)
                _activeLifecycle = item;
            return 0;
        }
        if (_nextClaimGeneration == ulong.MaxValue)
            throw new InvalidOperationException("ZLink serial claim generation is exhausted.");
        var claimGeneration = _nextClaimGeneration++;
        _active = item;
        _activeClaimGeneration = claimGeneration;
        if (item.Lane == ZLinkSerialWorkLane.Lifecycle && item.LifecycleOwner is null)
            _activeLifecycle = item;
        return claimGeneration;
    }

    private bool TryDequeueInfrastructureUnderLock(out ZLinkSerialWorkItem item)
    {
        if (_lifecycleYieldDebt && TryDequeueContinuationUnderLock(out item!))
        {
            _consecutiveLifecycleTurns = 0;
            _lifecycleYieldDebt = false;
            return true;
        }
        if (_activeLifecycle is { ReadyContinuation: { } continuation })
        {
            _activeLifecycle.ReadyContinuation = null;
            item = continuation;
            RegisterSelectedLaneUnderLock(item);
            return true;
        }
        if (
            _relocation?.PreparationOwner is { } preparation
            && _lifecycleQueue.TryDequeueMatching(
                item => ReferenceEquals(item.LifecycleOwner, preparation),
                out item!
            )
        )
        {
            RegisterSelectedLaneUnderLock(item);
            return true;
        }
        if (
            _activeLifecycle is null
            && HasRunnableLifecycle()
            && TryDequeueLifecycleUnderLock(out item!)
        )
        {
            RegisterSelectedLaneUnderLock(item);
            return true;
        }
        if (!TryDequeueContinuationUnderLock(out item!))
            return false;
        _consecutiveLifecycleTurns = 0;
        _lifecycleYieldDebt = false;
        return true;
    }

    private bool TryDequeueContinuationUnderLock(out ZLinkSerialWorkItem item)
    {
        var continuation = SelectApplicationUnderLock(
            out var previous,
            out _,
            continuationOnly: true
        );
        if (continuation is null)
        {
            item = null!;
            return false;
        }
        item = continuation;
        _applicationQueue.Remove(item, previous);
        return true;
    }

    internal bool TryDequeueNextUnderLock(out ZLinkSerialWorkItem item)
    {
        if (
            _relocation?.PreparationOwner is not null
            && (_activeLifecycle?.ReadyContinuation is not null || HasRunnableLifecycle())
        )
            return TryDequeueInfrastructureUnderLock(out item);
        var application = SelectApplicationUnderLock(
            out var applicationPrevious,
            out var headRunnable
        );
        if (!headRunnable && _applicationQueue.Head is not null)
        {
            if (TryDequeueInfrastructureUnderLock(out item))
                return true;
            if (application is null)
                return false;
            item = application;
            _applicationQueue.Remove(item, applicationPrevious);
            return true;
        }
        var lifecycleReady =
            _activeLifecycle?.ReadyContinuation is not null || HasRunnableLifecycle();
        if (!lifecycleReady && application is null)
        {
            item = null!;
            return false;
        }

        var chooseLifecycle = lifecycleReady && (application is null || !_lifecycleYieldDebt);
        if (chooseLifecycle)
        {
            if (_activeLifecycle?.ReadyContinuation is { } continuation)
            {
                _activeLifecycle.ReadyContinuation = null;
                item = continuation;
                RegisterSelectedLaneUnderLock(item);
                return true;
            }
            // The gate can pause after the readiness check above.
            if (TryDequeueLifecycleUnderLock(out item!))
            {
                RegisterSelectedLaneUnderLock(item);
                return true;
            }
            if (application is null)
                return false;
        }

        item = application!;
        _applicationQueue.Remove(item, applicationPrevious);
        _consecutiveLifecycleTurns = 0;
        _lifecycleYieldDebt = false;
        return true;
    }

    private bool HasRunnableLifecycle()
    {
        if (_lifecycleQueue.Count == 0)
            return false;
        if (_relocation?.PreparationOwner is not { } owner)
            return _activeLifecycle is null && FindRunnableLifecycle(out _) is not null;
        foreach (var item in _lifecycleQueue)
            if (ReferenceEquals(item.LifecycleOwner, owner))
                return true;
        return false;
    }

    // Only a lifecycle item that runs an application callback carries an execution status.
    // Cleanup and transition barriers carry none and an ended item starts no callback, so these
    // pass a held callback. A later callback does not, even when the gate reopens during this
    // scan: the wake that follows the reopening scans again from the held one.
    private ZLinkSerialWorkItem? FindRunnableLifecycle(out ZLinkSerialWorkItem? previous)
    {
        previous = null;
        var held = false;
        foreach (var item in _lifecycleQueue)
        {
            if (PoolFailure is not null)
                return item;
            var status = item.ExecutionStatus;
            if (ZLinkObjectExecution.IsHeld(status, GetExecutionToken(item)))
                held = true;
            else if (
                !held
                || !item.CarriesExecutionStatus
                || status
                    is ZLinkObjectExecutionStatus.Stopped
                        or ZLinkObjectExecutionStatus.OwnershipLost
            )
                return item;
            previous = item;
        }
        return null;
    }

    private bool TryDequeueLifecycleUnderLock(out ZLinkSerialWorkItem item)
    {
        item = FindRunnableLifecycle(out var previous)!;
        if (item is null)
            return false;
        _lifecycleQueue.Remove(item, previous);
        return true;
    }

    internal bool HasRunnableApplicationUnderLock() =>
        SelectApplicationUnderLock(out _, out _) is not null;

    // The start condition can open during a scan. The item found behind one that the condition
    // held may have passed only for that reason, so the scan repeats until it finds the same item
    // again: the ones before it were then held after it had passed.
    private ZLinkSerialWorkItem? SelectApplicationUnderLock(
        out ZLinkSerialWorkItem? previous,
        out bool headRunnable,
        bool continuationOnly = false
    )
    {
        ZLinkSerialWorkItem? selected = null;
        while (true)
        {
            var found = ScanApplicationsUnderLock(
                out previous,
                out headRunnable,
                out var startHeld,
                continuationOnly
            );
            if (found is null || !startHeld || ReferenceEquals(found, selected))
                return found;
            selected = found;
        }
    }

    private ZLinkSerialWorkItem? ScanApplicationsUnderLock(
        out ZLinkSerialWorkItem? previous,
        out bool headRunnable,
        out bool startHeld,
        bool continuationOnly
    )
    {
        previous = null;
        startHeld = false;
        headRunnable = false;
        if (_applicationQueue.Head is not { } head)
            return null;

        if (!continuationOnly && PoolFailure is not null)
        {
            headRunnable = true;
            return head;
        }
        var applicationAvailable = _sharedOwner is null || _readyItem is null || _active is null;
        // Read the head only when a candidate needs it, preserving short-circuit guards.
        // Reuse that value so a later publication cannot pass a rejected head.
        bool? headReady = null;
        foreach (var candidate in _applicationQueue)
        {
            var isHead = ReferenceEquals(candidate, head);
            if (
                (!continuationOnly || !candidate.ReservationHeld && candidate.Mailbox is null)
                && (applicationAvailable || !candidate.ReservationHeld)
                && (
                    (!candidate.ReservationHeld && candidate.Mailbox is null)
                    || (headReady ??= head.IsReady)
                )
                && (isHead ? (headReady ??= head.IsReady) : candidate.IsReady)
            )
            {
                if (
                    (
                        _activeLifecycle is not { } owner
                        || _applicationStartAllowed?.Invoke(owner) != false
                        || !candidate.IsAccepted
                    )
                    && _applicationStartAllowed?.Invoke(candidate) != false
                )
                {
                    headRunnable = isHead;
                    return candidate;
                }
                startHeld = true;
            }
            previous = candidate;
        }
        return null;
    }

    internal bool HasPendingAcceptedState(Func<object, bool> predicate)
    {
        lock (_admissionGate)
            return HasPendingAcceptedStateUnderLock(predicate);
    }

    // Spot messaging §7 step 3 under the admission lock: an accepted state
    // already waiting keeps admission open for the next incarnation; otherwise
    // application admission closes in the same decision, so a later message is
    // refused before admission. The caller runs this in the turn that admits
    // accepted states, so a state admitted before the decision is seen here.
    internal bool HasPendingAcceptedStateOrCloseApplicationAdmission(Func<object, bool> predicate)
    {
        lock (_admissionGate)
        {
            if (HasPendingAcceptedStateUnderLock(predicate))
                return true;
            _applicationAdmissionClosed = true;
            return false;
        }
    }

    private bool HasPendingAcceptedStateUnderLock(Func<object, bool> predicate)
    {
        if (_sharedOwner is not null && !IsInsideSharedGate)
            return _relocation is null
                && !_relocated
                && _applicationQueue.AnyPublishedOrQueued(item =>
                    item.AcceptedState is { } state && predicate(state)
                );
        if (_sharedOwner is not null)
            ImportSharedPublished();
        return _applicationQueue.Any(item => item.AcceptedState is { } state && predicate(state));
    }

    internal void VisitPendingAcceptedStateOnGate(
        ZLinkSerialExecutionQueue? successor,
        Action<object> visit
    )
    {
        RequireSharedGate();
        lock (_admissionGate)
        {
            if (_sharedOwner is not null)
                ImportSharedPublished();
            if (successor is null)
                return;
            lock (successor._admissionGate)
            {
                foreach (var item in _applicationQueue)
                {
                    if (item.AcceptedState is not { } state)
                        continue;
                    visit(state);
                    item.AcceptedState = null;
                }
            }
        }
    }

    private void RegisterSelectedLaneUnderLock(ZLinkSerialWorkItem item)
    {
        if (item.Lane != ZLinkSerialWorkLane.Lifecycle)
            throw new InvalidOperationException(
                "A lifecycle queue item was submitted to the wrong lane."
            );
        if (++_consecutiveLifecycleTurns >= _policy.LifecycleBurstLimit)
        {
            _consecutiveLifecycleTurns = 0;
            _lifecycleYieldDebt = true;
        }
    }

    private ZLinkSerialRelocationSeal SealUnderLock(
        int reservedAcceptedSequences = 0,
        IReadOnlyList<ZLinkAcceptedWorkRecord>? capturedRecords = null
    )
    {
        if (_nextRelocationSerial == ulong.MaxValue)
            throw new InvalidOperationException("ZLink relocation serial is exhausted.");
        if (reservedAcceptedSequences < 0)
            throw new ArgumentOutOfRangeException(nameof(reservedAcceptedSequences));
        if (
            reservedAcceptedSequences != 0
            && (
                _nextAcceptedSequence == ulong.MaxValue
                || checked((ulong)reservedAcceptedSequences)
                    > ulong.MaxValue - _nextAcceptedSequence
            )
        )
            throw new InvalidOperationException("ZLink accepted-work sequence is exhausted.");

        var captured = new ZLinkSerialWorkQueue();
        var held = new ZLinkSerialWorkQueue();
        var retainedApplication = new ZLinkSerialWorkQueue();
        while (_applicationQueue.TryDequeue(out var item))
        {
            if (!item.IsAccepted)
                retainedApplication.Enqueue(item);
            else
                captured.Enqueue(item);
        }
        while (retainedApplication.TryDequeue(out var item))
            _applicationQueue.Enqueue(item);

        var serial = _nextRelocationSerial++;
        var firstReservedSequence = _nextAcceptedSequence;
        _nextAcceptedSequence = checked(_nextAcceptedSequence + (ulong)reservedAcceptedSequences);
        _relocation = new ZLinkRelocationQueueState(
            serial,
            captured,
            held,
            firstReservedSequence,
            reservedAcceptedSequences
        );
        SignalHostShutdownApplicationDrainIfReadyUnderLock();
        return new ZLinkSerialRelocationSeal(
            serial,
            capturedRecords
                ?? captured.Select(static item => item.CreateAcceptedRecord()).ToArray(),
            firstReservedSequence,
            reservedAcceptedSequences
        );
    }

    private void CompleteSealRequestUnderLock()
    {
        if (
            _sealRequest is null
            || _acceptedOperations != 0
            || _active is not null
            || _activeLifecycle is not null
        )
            return;
        if (_sharedOwner is not null && !Monitor.IsEntered(_admissionGate))
        {
            lock (_admissionGate)
                CompleteSealRequestUnderLock();
            return;
        }
        if (_sharedOwner is not null)
            ImportSharedPublished();
        var request = _sealRequest;
        var reserveAcceptedSequencesAtBoundary = _sealRequestReservation;
        _sealRequest = null;
        _sealRequestReservation = null;
        try
        {
            var reservedAcceptedSequences =
                reserveAcceptedSequencesAtBoundary?.Invoke()
                ?? throw new InvalidOperationException(
                    "Relocation seal reservation callback was lost."
                );
            request.TrySetResult(SealUnderLock(reservedAcceptedSequences));
        }
        catch (Exception exception)
        {
            request.TrySetException(exception);
        }
    }

    private void ReportHandlerException(Exception exception)
    {
        try
        {
            _errorSink.ReportHandlerException(exception);
        }
        catch (Exception reportException)
        {
            _taskRunner.ReportErrorSinkFailure("handler-exception-report", reportException);
        }
    }

    // Admission owns registration until the record is published to a consumer.
    internal void RegisterPendingItemUnderLock() => _pendingCount++;

    internal void CompletePendingItem(ZLinkSerialWorkItem item)
    {
        try
        {
            if (_sharedOwner is not null)
            {
                if (ReferenceEquals(_active, item))
                    _active = null;
                if (ReferenceEquals(_activeLifecycle, item))
                    _activeLifecycle = null;
                if (item.IsAccepted)
                    _acceptedOperations--;
                lock (_admissionGate)
                {
                    _pendingCount--;
                    if (item.ReservationHeld)
                        ReleaseReservedSlotUnderLock(item.Lane);
                }
                CompleteSharedSealRequest();
                ImportSharedPublished();
                if (RedirectIdleMailbox())
                    SchedulePendingWork();
                else
                    RegisterSharedHead();
                TrySignalDrained();
            }
            else
            {
                Func<CancellationToken, ValueTask>? drain = null;
                lock (_admissionGate)
                {
                    if (ReferenceEquals(_activeLifecycle, item))
                    {
                        _activeLifecycle = null;
                        if (_lifecycleQueue.Count > 0)
                            drain = ReserveDrainUnderLock();
                    }
                    if (item.IsAccepted)
                        _acceptedOperations--;
                    _pendingCount--;
                    if (item.ReservationHeld)
                        ReleaseReservedSlotUnderLock(item.Lane);
                    CompleteSealRequestUnderLock();
                }
                PublishDrain(drain);
                TrySignalDrained();
            }
        }
        finally
        {
            if (item.TerminalExecutionOwner is { } owner && !ReferenceEquals(owner, this))
            {
                lock (owner._admissionGate)
                    owner._pendingCount--;
                owner.TrySignalDrained();
            }
        }
    }

    private void TrySignalDrained()
    {
        if (
            Volatile.Read(ref _completed) != 0
            && Volatile.Read(ref _pendingCount) == 0
            && (
                _sharedOwner is not null && _readyItem is not null
                || Volatile.Read(ref _drainScheduled) == 0
            )
        )
            _drained.TrySetResult();
    }

    private Task PostResume(ZLinkSerialTurn turn)
    {
        Func<CancellationToken, ValueTask>? drain;
        TaskCompletionSource resume;
        lock (_admissionGate)
        {
            // A completed callback has no application turn to resume. Its result
            // may still be observed by a caller outside the gate (e.g. Context Close).
            if (turn.Item.IsTerminalReleased)
                return Task.CompletedTask;

            var lifecycleOwner = turn.LifecycleOwner;
            resume = new TaskCompletionSource();
            var item = new ZLinkSerialWorkItem(
                static _ => ValueTask.CompletedTask,
                lane: lifecycleOwner is null
                    ? ZLinkSerialWorkLane.Application
                    : ZLinkSerialWorkLane.Lifecycle,
                reservationHeld: false,
                executionAllowed: () =>
                    !turn.Item.IsTerminalReleased
                    && GetResumeAdmission(turn, GetExecutionToken(turn.Item))
                        == ZLinkSerialPostAdmission.Paused
                        ? ZLinkObjectExecutionStatus.Paused
                        : ZLinkObjectExecutionStatus.Allowed
            )
            {
                LifecycleOwner = lifecycleOwner,
                Resume = () => ResumeOnGateAsync(turn, resume),
            };

            // A live callback owns terminal delivery even after Complete closes admission.
            if (lifecycleOwner is null)
                CommitWorkItemUnderLock(_applicationQueue, item, ZLinkSerialWorkLane.Application);
            else if (_sharedOwner is not null)
                CommitWorkItemUnderLock(_lifecycleQueue, item, ZLinkSerialWorkLane.Lifecycle);
            else if (
                ReferenceEquals(_activeLifecycle, lifecycleOwner)
                && lifecycleOwner.ReadyContinuation is null
            )
            {
                item.BindTerminalRelease(this);
                lifecycleOwner.ReadyContinuation = item;
            }
            else
            {
                item.Lane = ZLinkSerialWorkLane.Application;
                CommitWorkItemUnderLock(_applicationQueue, item, item.Lane);
            }

            drain = ReserveDrainUnderLock();
        }
        PublishDrain(drain);
        return resume.Task;
    }

    private async ValueTask<ZLinkSerialWorkItemResult> ResumeOnGateAsync(
        ZLinkSerialTurn turn,
        TaskCompletionSource resume
    )
    {
        if (turn.Item.IsTerminalReleased)
        {
            resume.TrySetResult();
            return ZLinkSerialWorkItemResult.Completed;
        }

        var executionToken = GetExecutionToken(turn.Item);
        var admission = GetResumeAdmission(turn, executionToken);
        if (admission == ZLinkSerialPostAdmission.Paused)
            return ZLinkSerialWorkItemResult.Paused;

        turn.ResetSuspension();
        switch (admission)
        {
            case ZLinkSerialPostAdmission.Accepted when !executionToken.IsCancellationRequested:
                resume.TrySetResult();
                break;
            case ZLinkSerialPostAdmission.Accepted:
                resume.TrySetCanceled(executionToken);
                break;
            default:
                resume.TrySetException(
                    new ZLinkFrameworkException(
                        admission == ZLinkSerialPostAdmission.OwnershipLost
                            ? ZLinkFrameworkErrorKind.NotFound
                            : ZLinkFrameworkErrorKind.ShuttingDown,
                        admission switch
                        {
                            ZLinkSerialPostAdmission.Sealed =>
                                "The execution unit is sealed for relocation before a yielded turn can resume.",
                            ZLinkSerialPostAdmission.OwnershipLost =>
                                "The object no longer owns execution before a yielded turn can resume.",
                            _ => "The Spot is closed before a yielded turn can resume.",
                        }
                    )
                );
                break;
        }

        if (turn.OwnerTask is { IsCompleted: false } ownerTask)
            await Task.WhenAny(ownerTask, turn.Suspended).ConfigureAwait(false);
        return ZLinkSerialWorkItemResult.Completed;
    }

    private CancellationToken GetExecutionToken(ZLinkSerialWorkItem item) =>
        item.ExecutionToken ?? _executionToken;

    private ZLinkSerialPostAdmission GetResumeAdmission(
        ZLinkSerialTurn turn,
        CancellationToken executionToken
    )
    {
        if (Volatile.Read(ref _completed) != 0)
            return ZLinkSerialPostAdmission.Closed;
        if (
            _relocated
            || _relocation is { } relocation
                && !(
                    relocation.PreparationOwner is { } preparation
                    && ReferenceEquals(turn.LifecycleOwner, preparation)
                )
        )
            return ZLinkSerialPostAdmission.Sealed;

        if (turn.LifecycleOwner is { } owner && !ReferenceEquals(_activeLifecycle, owner))
            return ZLinkSerialPostAdmission.Closed;

        var queueStatus = _executionAllowed?.Invoke() ?? ZLinkObjectExecutionStatus.Allowed;
        var recordStatus = turn.Item.ExecutionStatus;
        if (
            queueStatus == ZLinkObjectExecutionStatus.OwnershipLost
            || recordStatus == ZLinkObjectExecutionStatus.OwnershipLost
        )
            return ZLinkSerialPostAdmission.OwnershipLost;
        if (queueStatus == ZLinkObjectExecutionStatus.Stopped)
            return ZLinkSerialPostAdmission.Closed;
        if (
            !executionToken.IsCancellationRequested
            && (
                queueStatus == ZLinkObjectExecutionStatus.Paused
                || recordStatus == ZLinkObjectExecutionStatus.Paused
            )
        )
            return ZLinkSerialPostAdmission.Paused;

        // Actor destroy closes new payload admission. The existing turn still
        // owns its terminal; only the queue and Location can prevent its resume.
        return ZLinkSerialPostAdmission.Accepted;
    }

    private bool TryPostCallback(Func<CancellationToken, ValueTask> callback)
    {
        return TryPostApplicationWithAdmission(
                callback,
                ZLinkApplicationJobQueueInvocation.HasTransferableOwnerReservation(),
                out _,
                executionState: ZLinkSerialTurn.Current?.Item.AcceptedState
            ) == ZLinkSerialPostAdmission.Accepted;
    }

    private sealed class ZLinkRelocationQueueState(
        ulong serial,
        ZLinkSerialWorkQueue captured,
        ZLinkSerialWorkQueue held,
        ulong firstReservedSequence,
        int reservedAcceptedSequences
    )
    {
        public ulong Serial { get; } = serial;

        public ZLinkSerialWorkQueue Captured { get; } = captured;

        public ulong FirstReservedSequence { get; } = firstReservedSequence;

        public int ReservedAcceptedSequences { get; } = reservedAcceptedSequences;

        public ZLinkSerialWorkQueue Held { get; } = held;

        public bool IngressFrozen { get; set; }
        public bool TerminalWithUnrestoredWork { get; set; }
        public ZLinkSerialWorkItem? PreparationOwner { get; set; }
    }
}

internal enum ZLinkSerialGateOperation
{
    Acquire,
    Notify,
    Release,
    Scan,
    ConsumerAdmissionLock,
    ConsumerTransfer,
    PausedRestored,
    HostShutdownApplicationDrainWait,
    HostShutdownBarrierStarted,
}

internal sealed record ZLinkSerialRelocationSeal(
    ulong Serial,
    IReadOnlyList<ZLinkAcceptedWorkRecord> Captured,
    ulong FirstReservedSequence = 0,
    int ReservedAcceptedSequences = 0
);

internal enum ZLinkAcceptedWorkAdmission
{
    Accepted = 0,
    Closed = 1,
    RelocationMoving = 2,
    Closing = 3,
}

internal static class ZLinkAcceptedWorkAdmissionErrors
{
    // The one mapping from a refused admission to its error kind
    // (spec 06-spot-address-messaging §9, 07-framework-error-model).
#pragma warning disable CS8524 // Only named admission results are returned by the queue.
    internal static ZLinkFrameworkErrorKind ErrorKind(this ZLinkAcceptedWorkAdmission admission) =>
        admission switch
        {
            ZLinkAcceptedWorkAdmission.Accepted => ZLinkFrameworkErrorKind.InternalFailure,
            ZLinkAcceptedWorkAdmission.Closed => ZLinkFrameworkErrorKind.ShuttingDown,
            ZLinkAcceptedWorkAdmission.RelocationMoving => ZLinkFrameworkErrorKind.Unavailable,
            ZLinkAcceptedWorkAdmission.Closing => ZLinkFrameworkErrorKind.NotFound,
        };
#pragma warning restore CS8524
}

internal enum ZLinkSerialPostAdmission
{
    Accepted = 0,
    Closed = 1,
    Sealed,
    OwnershipLost,
    Paused,
}
