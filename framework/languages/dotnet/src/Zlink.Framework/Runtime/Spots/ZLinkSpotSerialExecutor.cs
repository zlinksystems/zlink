using System.Diagnostics;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Locations;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Spots;

internal interface IZLinkCancellableRegistration
{
    bool TryCancelRegistration();
}

internal sealed class ZLinkSpotSerialExecutor : IAsyncDisposable
{
    private const string ApplicationAdmissionOperationName = "spot-application-admission";

    private readonly ZLinkSpotActivation _activation;
    private readonly Func<bool> _isDisposed;
    private readonly Func<bool> _flowCaptureEnabled;
    private readonly ZLinkSerialExecutionQueue _queue;
    private readonly ZLinkUserSpotExecutionMode _executionMode;
    private readonly ZLinkStateLane _stateLane = new();
    private readonly Dictionary<ZLinkActorId, ZLinkSerialExecutionQueue> _actorLanes = [];
    private readonly Dictionary<ZLinkTimerName, ZLinkSerialExecutionQueue> _timerLanes = [];
    private ZLinkSerialExecutionQueue[]? _completedChildLanes;
    private readonly IZLinkRuntimeFailureReporter _errorSink;
    private readonly CancellationToken _stopToken;
    private readonly object _executionOwner;
    private readonly ZLinkRuntimeTaskRunner _taskRunner;
    private readonly ZLinkExecutionLanePolicy _spotLanePolicy;
    private readonly ZLinkExecutionLanePolicy _actorLanePolicy;
    private readonly ZLinkExecutionLanePolicy _timerLanePolicy;
    private readonly Action? _actorConsumerSelected;
    private readonly Action<ZLinkSerialGateOperation>? _executionGateObserved;
    private ZLinkExecutionBarrierState? _relocationBarrier;
    private ActivationPreparation? _preparation;
    private ZLinkRelocationAdmissionOpeningState? _relocationAdmissionOpening;
    private bool _relocationAdmissionQueueOpened;
    private ulong _nextBarrierGeneration = 1;
    private int _activeApplicationClaims;
    private int _activeActorClaims;
    private long _lastApplicationWorkCompletedAt;
    private static readonly AsyncLocal<ZLinkRelocationAdmissionOpeningScope?> CurrentRelocationAdmissionOpening =
        new();

    public ZLinkSpotSerialExecutor(
        ZLinkSpotActivation activation,
        Func<bool> isDisposed,
        CancellationToken stopToken,
        IZLinkRuntimeFailureReporter errorSink,
        Func<bool>? flowCaptureEnabled = null,
        object? executionOwner = null,
        ZLinkUserSpotExecutionMode executionMode = ZLinkUserSpotExecutionMode.SpotWide,
        ZLinkExecutionLanePolicy? spotLanePolicy = null,
        ZLinkExecutionLanePolicy? actorLanePolicy = null,
        ZLinkExecutionLanePolicy? timerLanePolicy = null,
        Action? actorConsumerSelected = null,
        Action<ZLinkSerialGateOperation>? executionGateObserved = null
    )
    {
        _activation = activation;
        _isDisposed = isDisposed;
        _flowCaptureEnabled = flowCaptureEnabled ?? AlwaysDisabled;
        _executionMode = executionMode;
        _errorSink = errorSink;
        _stopToken = stopToken;
        _spotLanePolicy = spotLanePolicy ?? ZLinkExecutionLanePolicy.Default;
        _actorLanePolicy = actorLanePolicy ?? ZLinkExecutionLanePolicy.Default;
        _timerLanePolicy = timerLanePolicy ?? ZLinkExecutionLanePolicy.Default;
        _actorConsumerSelected = actorConsumerSelected;
        _executionGateObserved = executionGateObserved;
        _executionOwner = executionOwner ?? activation?.RuntimeExecutionOwner ?? new object();
        _taskRunner = new ZLinkRuntimeTaskRunner(_errorSink, _stopToken, _executionOwner);
        _queue = CreateQueue(_spotLanePolicy);
        _lastApplicationWorkCompletedAt = Stopwatch.GetTimestamp();
    }

    private ZLinkSerialExecutionQueue CreateQueue(
        ZLinkExecutionLanePolicy policy,
        ZLinkSerialExecutionQueue? sharedOwner = null
    )
    {
        var queue = new ZLinkSerialExecutionQueue(
            _taskRunner,
            _errorSink,
            _stopToken,
            policy,
            IsApplicationStartAllowed,
            sharedGate: _executionMode == ZLinkUserSpotExecutionMode.SpotWide,
            sharedOwner: sharedOwner,
            executionAllowed: () =>
                _activation?.ExecutionStatus ?? ZLinkObjectExecutionStatus.Allowed
        );
        queue.GateOperation = _executionGateObserved;
        return queue;
    }

    internal ZLinkSerialExecutionQueue? ActorIngressOwner =>
        _executionMode == ZLinkUserSpotExecutionMode.SpotWide ? _queue : null;

    private static bool AlwaysDisabled() => false;

    private bool IsApplicationStartAllowed(ZLinkSerialWorkItem item) =>
        !ZLinkObjectExecution.IsHeld(item.ExecutionStatus, _stopToken)
        && (item.Lane != ZLinkSerialWorkLane.Lifecycle || !IsTargetPreparing)
        && (
            item.Lane != ZLinkSerialWorkLane.Application
            || Volatile.Read(ref _preparation) is not { } preparation
            || !item.ReservationHeld
            || preparation.Terminal.Task.IsCompletedSuccessfully
                && preparation.Terminal.Task.Result is not null
        )
        && (
            Volatile.Read(ref _relocationBarrier)?.Kind != ZLinkExecutionSealKind.Close
            || item.Lane == ZLinkSerialWorkLane.Application
                && (
                    !item.ReservationHeld
                    || !item.IsAccepted && (_activation?.HasCommittedClose ?? true)
                    || item.IsAccepted && (_activation?.HasCompletedClose ?? true)
                )
        );

    /// <summary>The queue has not opened yet.</summary>
    internal bool IsPreparing =>
        Volatile.Read(ref _preparation) is { Terminal.Task.IsCompleted: false }
        || IsTargetPreparing;

    /// <summary>
    /// The preparation still holds the lifecycle lane, for a cold-activated Spot until the message
    /// that activated it has ended.
    /// </summary>
    internal bool IsLifecycleHeld =>
        Volatile.Read(ref _preparation) is not null || IsTargetPreparing;

    internal bool IsCurrentLifecycleTurn => _queue.IsCurrentLifecycleTurn;

    // This observation selects the gate for publishing staging work. Only
    // the queue's current lifecycle owner decides whether to accept it.
    private bool IsTargetPreparing => Volatile.Read(ref _relocationBarrier)?.QueueSeal is not null;

    internal async ValueTask ExecuteTargetPreparationAsync(
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        CancellationToken ct
    )
    {
        if (!await TryExecuteTargetPreparationAsync(operation, ct).ConfigureAwait(false))
            throw new InvalidOperationException("Target preparation has no staging seal.");
    }

    // The barrier state lane defers submissions until the replay reservation
    // callback settles. The queue selects the staging owner at publication.
    internal async ValueTask<bool> TryExecuteTargetPreparationAsync(
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        CancellationToken ct
    )
    {
        var item = await RunBarrierStateAsync(
                () =>
                    _queue.TryPostTargetPreparation(token =>
                        ExecuteLifecycleOperationAsync(operation, token)
                    ),
                gateTurn: IsTargetPreparing
            )
            .ConfigureAwait(false);
        if (item is null)
            return false;
        await item.Completion.WaitAsync(ct).ConfigureAwait(false);
        return true;
    }

    internal async ValueTask PrepareActivationAsync(
        Func<CancellationToken, ValueTask> initialize,
        CancellationToken cancellationToken
    )
    {
        var preparation = new ActivationPreparation();
        if (Interlocked.CompareExchange(ref _preparation, preparation, null) is not null)
            throw new InvalidOperationException(
                "Activation preparation already has a lifecycle owner."
            );
        preparation.Execution =
            PostLifecycleOperation(
                async (_, ct) =>
                {
                    try
                    {
                        using var initialization = cancellationToken.CanBeCanceled
                            ? CancellationTokenSource.CreateLinkedTokenSource(ct, cancellationToken)
                            : null;
                        await initialize(initialization?.Token ?? ct).ConfigureAwait(false);
                        preparation.Prepared.TrySetResult();
                    }
                    catch (Exception failure)
                    {
                        preparation.Prepared.TrySetException(failure);
                    }
                    var turn = ZLinkSerialTurn.Current!;
                    await turn.SuspendWithoutResumeAsync(
                            async token =>
                            {
                                var finish = await preparation.Terminal.Task.ConfigureAwait(false);
                                if (finish is not null)
                                    await finish(token).ConfigureAwait(false);
                            },
                            CancellationToken.None
                        )
                        .ConfigureAwait(false);
                    return true;
                },
                () =>
                {
                    Interlocked.CompareExchange(ref _preparation, null, preparation);
                    SchedulePendingApplications();
                }
            ) ?? throw new InvalidOperationException("Activation lifecycle admission is closed.");
        await preparation.Prepared.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    internal Task FinishActivationPreparation()
    {
        if (Volatile.Read(ref _preparation) is not { } preparation)
            return Task.CompletedTask;
        preparation.Terminal.TrySetResult(null);
        return preparation.Execution;
    }

    /// <summary>
    /// Opens the queue of a cold-activated Spot. A Close that its initialization requested stays
    /// behind the message that activated it (Spot messaging §7).
    /// </summary>
    internal void OpenAfterActivation(Task firstMessage)
    {
        if (Volatile.Read(ref _preparation) is not { } preparation)
            return;
        preparation.Terminal.TrySetResult(async _ =>
            await firstMessage.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing)
        );
        SchedulePendingApplications();
    }

    internal async Task FinishPublishedUserPreparationAsync()
    {
        try
        {
            await FinishActivationPreparation().ConfigureAwait(false);
        }
        catch (OperationCanceledException cancellation)
            when (cancellation.CancellationToken == _stopToken && _stopToken.IsCancellationRequested
            )
        {
            // Initialization and publication have committed. Shutdown owns
            // the closing callback and finalization of the published Spot.
        }
    }

    private sealed class ActivationPreparation
    {
        internal TaskCompletionSource Prepared { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource<Func<CancellationToken, ValueTask>?> Terminal { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal Task Execution { get; set; } = Task.CompletedTask;
    }

    public async ValueTask DisposeAsync()
    {
        var lanes = await _stateLane.RunAsync(CompleteChildLanesOnStateLane).ConfigureAwait(false);
        foreach (var lane in lanes)
            await lane.DisposeAsync().ConfigureAwait(false);
        _queue.Complete();
        await _queue.DisposeAsync().ConfigureAwait(false);
        await _stateLane.DisposeAsync().ConfigureAwait(false);
        await _taskRunner.StopAsync().ConfigureAwait(false);
    }

    public void RequestStop()
    {
        _stateLane.ThrowIfReentrant();
        AwaitStateLane(
            _stateLane.RunAsync(() =>
            {
                _ = CompleteChildLanesOnStateLane();
                _queue.Complete();
            })
        );
    }

    public async ValueTask ExecuteAsync(
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        CancellationToken cancellationToken
    )
    {
        if (_isDisposed())
            return;

        var claim = AcquireApplicationClaim();
        await RunClaimedAsync(
                _queue,
                ct => ExecuteOperationAsync(operation, null, ct),
                claim,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    public ValueTask ExecuteActorAsync<TState>(
        string actorId,
        Func<ZLinkSpotActivation, TState, CancellationToken, ValueTask> operation,
        TState state,
        CancellationToken cancellationToken
    ) => ExecuteActorAsync(actorId, operation, state, transferred: false, cancellationToken);

    internal ValueTask ExecuteActorAsync<TState>(
        string actorId,
        Func<ZLinkSpotActivation, TState, CancellationToken, ValueTask> operation,
        TState state,
        bool transferred,
        CancellationToken cancellationToken
    ) =>
        TryExecuteActorAsync(actorId, operation, state, transferred, cancellationToken)
        ?? throw ActorAdmissionSealed(new ZLinkActorRuntimeState.RelocationAdmissionRefusal());

    // Only an unclaimed relocation returns null. Never retry a returned operation on failure.
    internal ValueTask? TryExecuteActorAsync<TState>(
        string actorId,
        Func<ZLinkSpotActivation, TState, CancellationToken, ValueTask> operation,
        TState state,
        bool transferred,
        CancellationToken cancellationToken
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(actorId);
        if (_isDisposed())
            return _queue.IsRelocated ? null : ValueTask.CompletedTask;
        (ZLinkSerialExecutionQueue lane, ZLinkExecutionClaim claim) accepted;
        try
        {
            if (TryAcquireActorApplicationAdmission(actorId) is not { } admission)
                return null;
            accepted = admission;
        }
        catch (ObjectDisposedException) when (_queue.IsRelocated)
        {
            // The state lane closed between the disposal check and the claim.
            return null;
        }
        var (lane, claim) = accepted;
        // The turn runs in the lane's own execution context, and the handler's first
        // instruction returns the permit of the record that this call dispatches.
        var invocation = ZLinkApplicationJobQueueInvocation.CurrentScope;
        return RunClaimedAsync(
            lane,
            ct => ExecuteActorOperationAsync(actorId, operation, state, ct, invocation),
            claim,
            cancellationToken,
            transferred,
            executionState: state
        );
    }

    internal ValueTask ExecuteRelocationActorAsync<TState>(
        ZLinkSpotExecutionRelocationSeal seal,
        string actorId,
        Func<ZLinkSpotActivation, TState, CancellationToken, ValueTask> operation,
        TState state,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(seal);
        ArgumentException.ThrowIfNullOrWhiteSpace(actorId);
        if (_isDisposed())
            return ValueTask.CompletedTask;
        var admission = TryAcquireRelocationActorAdmission(seal, actorId);
        if (admission is not { } accepted)
            return ValueTask.CompletedTask;
        var (lane, claim) = accepted;
        return RunClaimedAsync(
            lane,
            ct => ExecuteActorOperationAsync(actorId, operation, state, ct),
            claim,
            cancellationToken,
            executionState: state
        );
    }

    internal ZLinkSpotRelocationActorQueueReservation ReserveRelocationActorQueue(
        ZLinkSpotExecutionRelocationSeal seal,
        string actorId
    )
    {
        ArgumentNullException.ThrowIfNull(seal);
        ArgumentException.ThrowIfNullOrWhiteSpace(actorId);
        if (_isDisposed())
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ShuttingDown,
                "SPOT relocation replay cannot reserve a stopped execution queue."
            );

        var (lane, claim) = AcquireRelocationActorReservationAdmission(seal, actorId);
        var reservation = new ZLinkSpotRelocationActorQueueReservation(actorId);
        try
        {
            // SpotWide ordering is owned by the shared queue. Reserving that
            // queue now prevents Message Follow or direct ingress from
            // overtaking a target-captured Actor frame while its mailbox turn
            // is still pending.
            var execution = RunClaimedAsync(
                    lane,
                    ct =>
                        ExecuteActorOperationAsync(
                            actorId,
                            static (_, replay, token) => replay.RunAsync(token),
                            reservation,
                            ct
                        ),
                    claim,
                    CancellationToken.None,
                    ready: _executionMode == ZLinkUserSpotExecutionMode.SpotWide
                        ? () => reservation.IsReady
                        : null
                )
                .AsTask();
            reservation.BindExecution(execution, lane);
            return reservation;
        }
        catch
        {
            reservation.Discard();
            claim.Release();
            throw;
        }
    }

    public async ValueTask ExecuteTimerAsync<TState>(
        string timerName,
        Func<ZLinkSpotActivation, TState, CancellationToken, ValueTask> operation,
        TState state,
        CancellationToken cancellationToken
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(timerName);
        if (_isDisposed())
            return;
        var lane =
            _executionMode == ZLinkUserSpotExecutionMode.SpotWide
                ? _queue
                : await _stateLane
                    .RunAsync(() =>
                        GetLaneOnStateLane(
                            _timerLanes,
                            ZLinkTimerName.FromBoundary(timerName, nameof(timerName)),
                            _timerLanePolicy
                        )
                    )
                    .ConfigureAwait(false);
        // A sealed Spot (Close or relocation) does not run the tick. The tick
        // stays undelivered: Close cleans it with the old incarnation and a
        // relocation seal carries it as a pending tick (Spot messaging §7,
        // host relocation §12). It is not an application handler failure.
        if (await TryAcquireApplicationClaimAsync().ConfigureAwait(false) is not { } claim)
            return;
        await RunClaimedAsync(
                lane,
                ct =>
                    cancellationToken.IsCancellationRequested
                    || _activation?.IsTimerScheduleFrozen == true
                        ? ValueTask.CompletedTask
                        : ExecuteTimerOperationAsync(operation, state, ct),
                claim,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    public bool TryRunDetached(string name, Func<CancellationToken, ValueTask> operation)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(operation);
        return !_isDisposed() && _taskRunner.TryRunDetached(name, operation);
    }

    public async ValueTask ExecuteLifecycleAsync(
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        CancellationToken cancellationToken,
        Action<ZLinkSerialWorkItem>? initialize = null
    )
    {
        if (_isDisposed())
            return;

        var callerFlow = ZLinkFlowContext.Current;
        var transferred = ZLinkApplicationJobQueueInvocation.HasTransferableOwnerReservation();
        var (admission, item) = await RunBarrierStateAsync(
                () =>
                {
                    if (
                        _queue.TryPostTargetPreparation(ct =>
                            ExecuteLifecycleOperationAsync(operation, ct, callerFlow)
                        ) is
                        { } staged
                    )
                        return (ZLinkAcceptedWorkAdmission.Accepted, staged);

                    cancellationToken.ThrowIfCancellationRequested();
                    return PostLifecycleOnStateLane(
                        _ =>
                            ExecuteLifecycleOperationAsync(
                                operation,
                                cancellationToken,
                                callerFlow
                            ),
                        transferred,
                        onSkipped: null,
                        _queue,
                        initialize
                    );
                },
                gateTurn: IsTargetPreparing
            )
            .ConfigureAwait(false);
        if (admission != ZLinkAcceptedWorkAdmission.Accepted)
            throw new ZLinkFrameworkException(
                admission.ErrorKind(),
                "SPOT lifecycle admission is sealed."
            );
        if (initialize == ZLinkSpotClosingInvocation.PrepareWorkItem)
            await _queue
                .WaitCancellableAsync(item!, joinStarted: true, cancellationToken)
                .ConfigureAwait(false);
        else
            await item!.Completion.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    internal async ValueTask<T> ExecuteActorLifecycleAsync<T>(
        string actorId,
        Func<CancellationToken, ValueTask<T>> operation,
        CancellationToken cancellationToken,
        Func<ZLinkObjectExecutionStatus>? executionAllowed = null
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var lane = RunBarrierState(() =>
            GetLaneOnStateLane(
                _actorLanes,
                ZLinkActorId.FromBoundary(actorId, nameof(actorId)),
                _actorLanePolicy
            )
        );
        T result = default!;
        var admission = PostLifecycle(
            _ =>
                ExecuteActorOperationAsync(
                    actorId,
                    async (_, _, ct) => result = await operation(ct).ConfigureAwait(false),
                    0,
                    cancellationToken
                ),
            out var item,
            lane: lane,
            initialize: posted =>
            {
                // The mailbox turn accepted this callback; a pause that began since holds it here.
                posted.ExecutionAllowed = executionAllowed;
                posted.AllowCancelBeforeStart();
            }
        );
        if (admission != ZLinkAcceptedWorkAdmission.Accepted)
            throw new ZLinkFrameworkException(
                admission.ErrorKind(),
                "Actor lifecycle admission is sealed."
            );
        await lane.WaitCancellableAsync(item, joinStarted: true, cancellationToken)
            .ConfigureAwait(false);
        return result;
    }

    // Lifecycle admission is decided with the seal in one state-lane turn: a
    // Close seal (spec 06 §7 step 2) and a committed relocation end it; a
    // relocation or quiescent seal keeps it.
    private ZLinkAcceptedWorkAdmission PostLifecycle(
        Func<CancellationToken, ValueTask> callback,
        out ZLinkSerialWorkItem item,
        Action? onSkipped = null,
        ZLinkSerialExecutionQueue? lane = null,
        Action<ZLinkSerialWorkItem>? initialize = null
    )
    {
        var transferred = ZLinkApplicationJobQueueInvocation.HasTransferableOwnerReservation();
        var result = RunBarrierState(() =>
            PostLifecycleOnStateLane(callback, transferred, onSkipped, lane ?? _queue, initialize)
        );
        item = result.Item2!;
        return result.Item1;
    }

    private (ZLinkAcceptedWorkAdmission, ZLinkSerialWorkItem?) PostLifecycleOnStateLane(
        Func<CancellationToken, ValueTask> callback,
        bool transferred,
        Action? onSkipped,
        ZLinkSerialExecutionQueue lane,
        Action<ZLinkSerialWorkItem>? initialize = null
    )
    {
        var admission = LifecycleAdmission;
        if (admission != ZLinkAcceptedWorkAdmission.Accepted)
            return (admission, (ZLinkSerialWorkItem?)null);
        var posted = lane.TryPostNextWithAdmission(
            ct =>
            {
                if (LifecycleAdmission != ZLinkAcceptedWorkAdmission.Closing)
                    return callback(ct);
                if (onSkipped is not null)
                {
                    onSkipped();
                    return ValueTask.CompletedTask;
                }
                return ValueTask.FromException(
                    new ZLinkFrameworkException(
                        ZLinkAcceptedWorkAdmission.Closing.ErrorKind(),
                        "SPOT lifecycle admission is sealed."
                    )
                );
            },
            transferred,
            out var postedItem,
            initialize
        );
        return posted == ZLinkSerialPostAdmission.Accepted
            ? (ZLinkAcceptedWorkAdmission.Accepted, postedItem)
            : (ZLinkAcceptedWorkAdmission.Closed, null);
    }

    private ZLinkAcceptedWorkAdmission LifecycleAdmission =>
        _activation?.HasCommittedClose == true ? ZLinkAcceptedWorkAdmission.Closing
        : _queue.IsRelocated ? ZLinkAcceptedWorkAdmission.RelocationMoving
        : ZLinkAcceptedWorkAdmission.Accepted;

    internal async ValueTask ExecuteApplicationCallbackAsync<TState>(
        Func<ZLinkSpotActivation, TState, CancellationToken, ValueTask> operation,
        TState state,
        CancellationToken cancellationToken
    )
    {
        // A lifecycle item may notify application code after the authority
        // transition. Transferred callbacks use the application lane.
        if (
            (
                ZLinkApplicationExecutionContext.Current is { YieldAllowed: true }
                || _preparation is { Prepared.Task.IsCompleted: false }
            ) && (ZLinkSerialTurn.Current is not null || IsTargetPreparing)
        )
        {
            try
            {
                await operation(_activation, state, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                RecordApplicationWorkCompleted();
            }
            return;
        }

        var application = ExecuteAsync(operation, state, cancellationToken);
        if (ZLinkSerialTurn.Current is { } lifecycleTurn)
        {
            await lifecycleTurn
                .YieldFrameworkCallAsync(_ => application, cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        await application.ConfigureAwait(false);
    }

    internal async ValueTask<bool> ExecuteQuiescentLifecycleAsync(
        Func<ZLinkSpotActivation, CancellationToken, ValueTask<bool>> operation,
        CancellationToken cancellationToken,
        ZLinkSpotCloseReason? closeReason = null
    )
    {
        var barrier = await TryBeginRelocationBarrierAsync(
                ZLinkExecutionSealKind.Quiescent,
                allowActorClaims: false,
                closeReason
            )
            .ConfigureAwait(false);
        if (barrier is null)
            throw new InvalidOperationException("SPOT execution lanes are already sealed.");

        try
        {
            if (
                closeReason == ZLinkSpotCloseReason.HostShutdown
                && barrier.ApplicationDrained.Length != 0
            )
                _executionGateObserved?.Invoke(
                    ZLinkSerialGateOperation.HostShutdownApplicationDrainWait
                );
            if (closeReason == ZLinkSpotCloseReason.HostShutdown)
                // Do not mark the claim boundary until accepted queue slots drain: a slot may
                // acquire its claim after an earlier claim reaches zero.
                await Task.WhenAll(barrier.ApplicationDrained)
                    .WaitAsync(cancellationToken)
                    .ConfigureAwait(false);
            await _queue
                .RunLifecycleAsync(
                    _ =>
                    {
                        MarkBarrierBoundary(barrier.Generation);
                        return ValueTask.CompletedTask;
                    },
                    cancellationToken
                )
                .ConfigureAwait(false);
            await barrier.Quiescent.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            var result = false;
            await ExecuteLifecycleAsync(
                    async (activation, ct) =>
                        result = await operation(activation, ct).ConfigureAwait(false),
                    cancellationToken,
                    closeReason == ZLinkSpotCloseReason.HostShutdown
                        ? ZLinkSpotClosingInvocation.PrepareWorkItem
                        : null
                )
                .ConfigureAwait(false);
            if (!result)
                AbortBarrier(barrier.Generation);
            return result;
        }
        catch
        {
            AbortBarrier(barrier.Generation);
            throw;
        }
    }

    // Posts one lifecycle operation (a Close attempt or an activation's
    // preparation) to the lifecycle lane. Only the queue's own
    // admission decides. Null means the lane no longer admits work.
    internal Task<T>? PostLifecycleOperation<T>(
        Func<ZLinkSpotActivation, CancellationToken, ValueTask<T>> operation,
        Action? terminalRelease = null
    )
    {
        var outcome = new TaskCompletionSource<T>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var admission = _queue.TryPostNextWithAdmission(
            ct =>
            {
                return ExecuteLifecycleOperationAsync(
                    async (activation, token) =>
                    {
                        try
                        {
                            outcome.TrySetResult(
                                await operation(activation, token).ConfigureAwait(false)
                            );
                        }
                        catch (Exception exception)
                        {
                            // The posting caller owns the failure; the lane item ends normally.
                            outcome.TrySetException(exception);
                        }
                    },
                    ct
                );
            },
            out var item,
            initialize: terminalRelease is null
                ? null
                : item => item.AddTerminalRelease(terminalRelease)
        );
        return admission == ZLinkSerialPostAdmission.Accepted ? CompleteAsync() : null;

        async Task<T> CompleteAsync()
        {
            try
            {
                await item.Completion.ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (outcome.Task.IsCompletedSuccessfully)
            {
                return outcome.Task.Result;
            }
            if (_isDisposed())
                outcome.TrySetResult(default!);
            return await outcome.Task.ConfigureAwait(false);
        }
    }

    // Spot messaging §7: the lifecycle boundary keeps unstarted message
    // records behind Close while started continuations retain their turn.
    internal async ValueTask BeginCloseBoundaryAsync(CancellationToken cancellationToken)
    {
        var barrier = await TryBeginRelocationBarrierAsync(
                ZLinkExecutionSealKind.Close,
                allowActorClaims: false
            )
            .ConfigureAwait(false);
        if (barrier is null)
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "SPOT admission is already sealed by another lifecycle operation."
            );
        }
        MarkBarrierBoundary(barrier.Generation);
    }

    internal bool HasPendingAcceptedState(Func<object, bool> predicate) =>
        _queue.HasPendingAcceptedState(predicate);

    // Ingress admits accepted states in a state lane turn, so the step 3
    // decision of Spot messaging §7 runs in one too: an intent that reached
    // this Spot before the decision is admitted before it.
    internal ValueTask<bool> HasPendingAcceptedStateOrCloseApplicationAdmissionAsync(
        Func<object, bool> predicate
    ) =>
        RunBarrierStateAsync(() =>
            _queue.HasPendingAcceptedStateOrCloseApplicationAdmission(predicate)
        );

    internal ValueTask<bool> VisitPendingAcceptedStateAsync(
        ZLinkSpotSerialExecutor? successor,
        Action<object> visit
    ) =>
        _queue.RunOnSharedGateAsync(() =>
        {
            _queue.VisitPendingAcceptedStateOnGate(successor?._queue, visit);
            return true;
        });

    internal Task PendingApplicationCompletion => _queue.ApplicationDrained;

    internal Task? ApplicationDrainedForHostShutdown => _queue.ApplicationDrainedForHostShutdown;

    internal async ValueTask AwaitStartedCloseCallsAsync(CancellationToken cancellationToken)
    {
        var barrier =
            Volatile.Read(ref _relocationBarrier)
            ?? throw new InvalidOperationException("Close boundary has not started.");
        var turn =
            ZLinkSerialTurn.Current
            ?? throw new InvalidOperationException("Close requires a lifecycle turn.");
        await turn.YieldFrameworkCallAsync(
                ct => new ValueTask(barrier.Quiescent.Task.WaitAsync(ct)),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal void AbortCloseBoundary()
    {
        // Closing authority is irreversible.
        if (_activation is { HasCommittedClose: true })
            return;
        if (Volatile.Read(ref _relocationBarrier) is { Kind: ZLinkExecutionSealKind.Close } barrier)
        {
            AbortBarrier(barrier.Generation);
            SchedulePendingApplications();
        }
    }

    internal void SchedulePendingApplications() => RunBarrierState(ScheduleAllLanesOnStateLane);

    // Cancelled work needs no admission decision, and the stop that cancelled it must not wait
    // for one: an opening relocation boundary completes only after its Store record.
    internal void ScheduleCancelledWork() => PostWake(ScheduleAllLanesOnStateLane);

    internal void SchedulePendingActor(ZLinkActorId actorId) =>
        PostWake(() =>
        {
            if (_actorLanes.TryGetValue(actorId, out var lane))
                lane.SchedulePendingWork();
            else
                ScheduleCompletedChildLanesOnStateLane();
        });

    // An executor that already closed its state lane has drained every lane.
    private void PostWake(Action wake) =>
        _stateLane.TryPost(
            static wake =>
                ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(
                    static wake =>
                    {
                        wake();
                        return true;
                    },
                    wake
                ),
            wake
        );

    internal void CollectRunning(List<string> items)
    {
        _queue.CollectRunning(items, _activation.SpotId, "spot");
        RunBarrierState(() =>
        {
            foreach (var (id, lane) in _actorLanes)
                lane.CollectRunning(items, id.ToString(), "actor");
            foreach (var (name, lane) in _timerLanes)
                lane.CollectRunning(items, _activation.SpotId, $"timer {name}");
        });
    }

    private void ScheduleAllLanesOnStateLane()
    {
        _queue.SchedulePendingWork();
        foreach (var lane in _actorLanes.Values)
            lane.SchedulePendingWork();
        foreach (var lane in _timerLanes.Values)
            lane.SchedulePendingWork();
        ScheduleCompletedChildLanesOnStateLane();
    }

    private void ScheduleCompletedChildLanesOnStateLane()
    {
        if (_completedChildLanes is { } completed)
            foreach (var lane in completed)
                lane.SchedulePendingWork();
    }

    private async ValueTask ExecuteLifecycleOperationAsync(
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        CancellationToken cancellationToken,
        ZLinkFlowValue? callerFlow = null
    )
    {
        // A lifecycle item that a message started (Join, leave) keeps that
        // message's flow; one without a caller flow starts a Lifecycle flow.
        using var flow = ZLinkFlowContext.Enter(
            callerFlow?.FlowId,
            callerFlow?.Origin,
            _flowCaptureEnabled(),
            ZLinkFlowOrigin.Lifecycle
        );
        await ExecuteOperationAsync(
                operation,
                null,
                cancellationToken,
                yieldAllowed: _executionMode == ZLinkUserSpotExecutionMode.SpotWide
            )
            .ConfigureAwait(false);
    }

    public async ValueTask ExecuteAsync<TState>(
        Func<ZLinkSpotActivation, TState, CancellationToken, ValueTask> operation,
        TState state,
        CancellationToken cancellationToken
    )
    {
        if (_isDisposed())
            return;

        var claim = AcquireApplicationClaim();
        await RunClaimedAsync(
                _queue,
                ct => ExecuteOperationAsync(operation, state, ct),
                claim,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    public bool Queue(
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        Action? onSkipped = null
    ) =>
        QueueWithAdmission(operation, onSkipped, reportUnobservedAdmission: onSkipped is null)
        == ZLinkSerialPostAdmission.Accepted;

    internal ZLinkSerialPostAdmission QueueWithAdmission(
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        Action? onSkipped = null,
        bool reportUnobservedAdmission = false
    ) => AwaitStateLane(QueueWithAdmissionAsync(operation, onSkipped, reportUnobservedAdmission));

    internal async ValueTask<ZLinkSerialPostAdmission> QueueWithAdmissionAsync(
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        Action? onSkipped = null,
        bool reportUnobservedAdmission = false
    )
    {
        var claim = await TryAcquireApplicationClaimAsync().ConfigureAwait(false);
        if (claim is null)
        {
            onSkipped?.Invoke();
            var claimAdmission = ZLinkSerialPostAdmission.Closed;
            ReportApplicationAdmissionIfUnobserved(
                ApplicationAdmissionOperationName,
                claimAdmission,
                reportUnobservedAdmission
            );
            return claimAdmission;
        }
        var admission = _queue.TryPostApplicationWithAdmission(
            async ct =>
            {
                try
                {
                    if (!TrySkipClosingApplication(onSkipped))
                        await ExecuteOperationAsync(operation, onSkipped, ct).ConfigureAwait(false);
                }
                finally
                {
                    await claim.ReleaseAsync().ConfigureAwait(false);
                }
            },
            out _
        );
        if (admission == ZLinkSerialPostAdmission.Accepted)
            return admission;

        claim.Release();
        onSkipped?.Invoke();
        ReportApplicationAdmissionIfUnobserved(
            ApplicationAdmissionOperationName,
            admission,
            reportUnobservedAdmission
        );
        return admission;
    }

    internal bool QueueLifecycle(
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        Action? onSkipped = null
    )
    {
        if (_isDisposed())
        {
            onSkipped?.Invoke();
            return false;
        }

        var admission = PostLifecycle(
            ct => ExecuteLifecycleOperationAsync(operation, ct),
            out _,
            onSkipped
        );
        if (admission == ZLinkAcceptedWorkAdmission.Accepted)
            return true;

        onSkipped?.Invoke();
        if (admission == ZLinkAcceptedWorkAdmission.Closed)
            ReportLifecycleAdmission();
        return false;
    }

    internal bool QueueNext(
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        Action? onSkipped = null
    ) =>
        QueueNextWithAdmission(operation, onSkipped, reportUnobservedAdmission: onSkipped is null)
        == ZLinkSerialPostAdmission.Accepted;

    internal ZLinkSerialPostAdmission QueueNextWithAdmission(
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        Action? onSkipped = null,
        bool reportUnobservedAdmission = false
    )
    {
        var claim = TryAcquireApplicationClaim();
        if (claim is null)
        {
            onSkipped?.Invoke();
            var claimAdmission = ZLinkSerialPostAdmission.Closed;
            ReportApplicationAdmissionIfUnobserved(
                ApplicationAdmissionOperationName,
                claimAdmission,
                reportUnobservedAdmission
            );
            return claimAdmission;
        }
        var admission = _queue.TryPostApplicationWithAdmission(
            async ct =>
            {
                try
                {
                    if (!TrySkipClosingApplication(onSkipped))
                        await ExecuteOperationAsync(operation, onSkipped, ct).ConfigureAwait(false);
                }
                finally
                {
                    await claim.ReleaseAsync().ConfigureAwait(false);
                }
            },
            out _
        );
        if (admission == ZLinkSerialPostAdmission.Accepted)
            return admission;

        claim.Release();
        onSkipped?.Invoke();
        ReportApplicationAdmissionIfUnobserved(
            ApplicationAdmissionOperationName,
            admission,
            reportUnobservedAdmission
        );
        return admission;
    }

    private void ReportLifecycleAdmission()
    {
        if (_isDisposed())
            return;
        _errorSink.ReportRuntimeTaskException(
            "spot-lifecycle-admission",
            new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ShuttingDown,
                "The SPOT lifecycle queue closed before admission."
            )
        );
    }

    private void ReportApplicationAdmissionIfUnobserved(
        string operation,
        ZLinkSerialPostAdmission admission,
        bool unobserved
    )
    {
        if (!unobserved || _isDisposed())
            return;
        _errorSink.ReportRuntimeTaskException(
            operation,
            new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ShuttingDown,
                "The SPOT application queue closed before admission."
            )
        );
    }

    public ZLinkAcceptedWorkAdmission QueueAccepted(
        ReadOnlyMemory<byte> acceptedJournalRecord,
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        Action relocationRelease,
        out Task completion
    ) =>
        QueueAccepted(
            acceptedJournalRecord,
            operation,
            relocationRelease,
            previousOwnerMessageFollow: false,
            out completion
        );

    public ZLinkAcceptedWorkAdmission QueueAccepted(
        ReadOnlyMemory<byte> acceptedJournalRecord,
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        Action relocationRelease,
        bool previousOwnerMessageFollow,
        out Task completion
    ) =>
        QueueAcceptedCore(
            acceptedJournalRecord.Length,
            null,
            acceptedJournalRecord,
            operation,
            relocationRelease,
            previousOwnerMessageFollow,
            out completion
        );

    internal ZLinkAcceptedWorkAdmission QueueAccepted(
        int acceptedJournalLength,
        Func<ReadOnlyMemory<byte>> acceptedJournalFactory,
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        Action relocationRelease,
        bool previousOwnerMessageFollow,
        out Task completion,
        object? acceptedState = null
    )
    {
        ArgumentNullException.ThrowIfNull(acceptedJournalFactory);
        return QueueAcceptedCore(
            acceptedJournalLength,
            acceptedJournalFactory,
            default,
            operation,
            relocationRelease,
            previousOwnerMessageFollow,
            out completion,
            acceptedState
        );
    }

    private ZLinkAcceptedWorkAdmission QueueAcceptedCore(
        int acceptedJournalLength,
        Func<ReadOnlyMemory<byte>>? acceptedJournalFactory,
        ReadOnlyMemory<byte> acceptedJournalRecord,
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        Action relocationRelease,
        bool previousOwnerMessageFollow,
        out Task completion,
        object? acceptedState = null
    )
    {
        var result = RunBarrierState(() =>
            QueueAcceptedCoreOnLane(
                acceptedJournalLength,
                acceptedJournalFactory,
                acceptedJournalRecord,
                operation,
                relocationRelease,
                previousOwnerMessageFollow,
                acceptedState
            )
        );
        completion = result.Item2;
        return result.Item1;
    }

    internal async ValueTask RunIngressAsync(Action work) =>
        await RunBarrierStateAsync(() =>
            {
                work();
                return true;
            })
            .ConfigureAwait(false);

    // An ingress turn that awaits another owner's decision (the runtime inbound
    // admission) keeps the state lane for its whole duration without holding a
    // thread. A relocation opening defers it exactly like a synchronous turn.
    internal async ValueTask RunIngressAsync(Func<ValueTask> work)
    {
        ArgumentNullException.ThrowIfNull(work);
        _stateLane.ThrowIfReentrant();
        while (true)
        {
            Task? retry = null;
            await _stateLane
                .RunAsync(() =>
                {
                    if (_relocationAdmissionOpening is { } opening)
                    {
                        retry = opening.Completion.Task;
                        return ValueTask.CompletedTask;
                    }
                    return work();
                })
                .ConfigureAwait(false);
            if (retry is null)
                return;
            await retry.ConfigureAwait(false);
        }
    }

    internal ZLinkAcceptedWorkAdmission QueueAcceptedOnLane(
        int acceptedJournalLength,
        Func<ReadOnlyMemory<byte>> acceptedJournalFactory,
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        Action relocationRelease,
        bool previousOwnerMessageFollow,
        out Task completion,
        object? acceptedState = null
    )
    {
        var result = QueueAcceptedCoreOnLane(
            acceptedJournalLength,
            acceptedJournalFactory,
            default,
            operation,
            relocationRelease,
            previousOwnerMessageFollow,
            acceptedState
        );
        completion = result.Item2;
        return result.Item1;
    }

    private (ZLinkAcceptedWorkAdmission, Task) QueueAcceptedCoreOnLane(
        int acceptedJournalLength,
        Func<ReadOnlyMemory<byte>>? acceptedJournalFactory,
        ReadOnlyMemory<byte> acceptedJournalRecord,
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        Action relocationRelease,
        bool previousOwnerMessageFollow,
        object? acceptedState
    )
    {
        if (acceptedState is not null && _activation?.CompletedSuccessor is { } successor)
        {
            var forwarded = successor._serial.QueueAcceptedCore(
                acceptedJournalLength,
                acceptedJournalFactory,
                acceptedJournalRecord,
                operation,
                relocationRelease,
                previousOwnerMessageFollow,
                out var forwardedCompletion,
                acceptedState
            );
            return (forwarded, forwardedCompletion);
        }
        switch (_relocationBarrier?.Kind)
        {
            case ZLinkExecutionSealKind.Quiescent:
                return (ZLinkAcceptedWorkAdmission.Closed, Task.CompletedTask);
        }
        var callback = CreateAcceptedOperation(operation, relocationRelease);
        ZLinkAcceptedWorkAdmission admission;
        ZLinkSerialWorkItem item;
        if (acceptedJournalFactory is null)
        {
            admission = _queue.TryPostAccepted(
                acceptedJournalRecord,
                callback,
                relocationRelease,
                previousOwnerMessageFollow,
                out item
            );
        }
        else
        {
            admission = _queue.TryPostAccepted(
                acceptedJournalLength,
                acceptedJournalFactory,
                callback,
                relocationRelease,
                previousOwnerMessageFollow,
                out item,
                acceptedState
            );
        }
        if (admission == ZLinkAcceptedWorkAdmission.Accepted)
            return (admission, item.Completion);
        // A queue closed under the Close seal is the release decision of
        // Close step 3: this incarnation no longer admits the message.
        if (
            admission == ZLinkAcceptedWorkAdmission.Closed
            && _relocationBarrier?.Kind == ZLinkExecutionSealKind.Close
        )
            return (ZLinkAcceptedWorkAdmission.Closing, Task.CompletedTask);
        return (admission, Task.CompletedTask);
    }

    internal ValueTask<Task> ImportAcceptedRelocationAsync(
        ZLinkSpotExecutionRelocationSeal seal,
        ZLinkRelocationQueuedJob job,
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        Action relocationRelease
    ) =>
        RunBarrierStateAsync(
            () =>
            {
                if (
                    _relocationBarrier?.Generation != seal.Generation
                    || _queue.TryImportAcceptedRelocation(
                        seal.QueueSeal,
                        default,
                        job.RequireFrozenRecord().MeasureLength(),
                        job,
                        CreateAcceptedOperation(operation, relocationRelease),
                        relocationRelease,
                        out var admitted
                    ) != ZLinkAcceptedWorkAdmission.Accepted
                )
                    throw new ZLinkRelocationDataLostException(
                        "Target Spot cannot admit its captured work."
                    );
                return admitted.Completion;
            },
            gateTurn: true
        );

    private Func<CancellationToken, ValueTask> CreateAcceptedOperation(
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        Action relocationRelease
    ) =>
        async ct =>
        {
            var claim = await AcquireAdmittedApplicationClaimAsync().ConfigureAwait(false);
            try
            {
                await ExecuteOperationAsync(operation, relocationRelease, ct).ConfigureAwait(false);
            }
            finally
            {
                await claim.ReleaseAsync().ConfigureAwait(false);
            }
        };

    internal async ValueTask<ZLinkSpotExecutionRelocationSeal?> TrySealRelocationAsync()
    {
        if (Volatile.Read(ref _relocationBarrier) is { QueueSeal: { } target } existing)
            return new ZLinkSpotExecutionRelocationSeal(existing.Generation, target);
        var barrier = await TryBeginRelocationBarrierAsync(
                ZLinkExecutionSealKind.Relocation,
                allowActorClaims: false
            )
            .ConfigureAwait(false);
        if (barrier is null)
        {
            return null;
        }
        var queueSeal = await _queue.TrySealRelocationAsync().ConfigureAwait(false);
        if (queueSeal is null)
        {
            AbortBarrier(barrier.Generation);
            return null;
        }
        MarkBarrierBoundary(barrier.Generation);
        if (!barrier.Quiescent.Task.IsCompleted)
        {
            await _queue.TryAbortRelocationAsync(queueSeal).ConfigureAwait(false);
            AbortBarrier(barrier.Generation);
            return null;
        }

        return new ZLinkSpotExecutionRelocationSeal(barrier.Generation, queueSeal);
    }

    internal async ValueTask BeginTargetPreparationAsync()
    {
        var seal =
            await TrySealRelocationAsync().ConfigureAwait(false)
            ?? throw new InvalidOperationException(
                "Target activation could not reserve staging admission."
            );
        await RunBarrierStateAsync(
                () =>
                {
                    _relocationBarrier!.QueueSeal = seal.QueueSeal;
                    _queue.BeginTargetPreparationOnGate(seal.QueueSeal);
                    return true;
                },
                gateTurn: true
            )
            .ConfigureAwait(false);
    }

    internal async ValueTask<ZLinkSpotExecutionRelocationSeal?> TrySealPerActorShellRelocationAsync()
    {
        if (_executionMode != ZLinkUserSpotExecutionMode.PerActor)
            return null;
        var barrier = await TryBeginRelocationBarrierAsync(
                ZLinkExecutionSealKind.Relocation,
                allowActorClaims: true
            )
            .ConfigureAwait(false);
        if (barrier is null)
        {
            return null;
        }
        var queueSeal = await _queue.TrySealRelocationAsync().ConfigureAwait(false);
        if (queueSeal is null)
        {
            AbortBarrier(barrier.Generation);
            return null;
        }
        MarkBarrierBoundary(barrier.Generation);
        if (!barrier.Quiescent.Task.IsCompleted)
        {
            await _queue.TryAbortRelocationAsync(queueSeal).ConfigureAwait(false);
            AbortBarrier(barrier.Generation);
            return null;
        }

        return new ZLinkSpotExecutionRelocationSeal(barrier.Generation, queueSeal);
    }

    internal void MarkRelocationTerminalWithUnrestoredWork(ZLinkSpotExecutionRelocationSeal seal) =>
        _queue.MarkRelocationTerminalWithUnrestoredWork(seal.QueueSeal);

    internal bool IsRelocated => _queue.IsRelocated;

    internal bool IsRelocationReady =>
        RunBarrierState(() => _relocationBarrier is null && _activeApplicationClaims == 0);

    internal bool IsPerActorShellRelocationReady =>
        RunBarrierState(() =>
            _executionMode == ZLinkUserSpotExecutionMode.PerActor
            && _relocationBarrier is null
            && _activeApplicationClaims - _activeActorClaims == 0
        );

    // Advisory read for the idle-eviction sweep: a stale atomic read is
    // tolerated because eviction re-validates before closing, and taking
    // a state-lane turn here would contend with every message's claim/release.
    internal bool HasPendingApplicationWork => Volatile.Read(ref _activeApplicationClaims) != 0;

    internal int PendingApplicationCount =>
        RunBarrierState(() =>
            _queue.ApplicationPendingCount
            + _actorLanes.Values.Sum(static lane => lane.ApplicationPendingCount)
            + _timerLanes.Values.Sum(static lane => lane.ApplicationPendingCount)
        );

    internal bool HasRelocationBarrier =>
        RunBarrierState(static owner => owner._relocationBarrier is not null, this);

    // A Close or quiescent seal is in place. Catalog lookup reads it; it does
    // not decide admission, which the queue entry decides under the seal.
    internal bool HasClosingSeal =>
        Volatile.Read(ref _relocationBarrier)
            is { Kind: ZLinkExecutionSealKind.Close or ZLinkExecutionSealKind.Quiescent };

    // Lock-free snapshot for any active Close, Quiescent, or Relocation barrier.
    internal bool HasAnyBarrier => Volatile.Read(ref _relocationBarrier) is not null;

    internal long LastApplicationWorkCompletedAt =>
        Volatile.Read(ref _lastApplicationWorkCompletedAt);

    internal Task? PendingClosingDecision =>
        Volatile.Read(ref _relocationBarrier)?.ClosingDecision?.Task;

    internal void CompleteClosingDecision(bool committed)
    {
        if (committed)
            Volatile.Read(ref _relocationBarrier)?.ClosingDecision?.TrySetResult(true);
    }

    internal async ValueTask<ZLinkSpotExecutionRelocationSeal?> SealRelocationForRetireAsync(
        bool allowActorClaims,
        Func<int> reserveAcceptedSequencesAtBoundary,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(reserveAcceptedSequencesAtBoundary);
        ZLinkExecutionBarrierState? barrier;
        while (true)
        {
            BarrierAttempt attempt;
            try
            {
                attempt = await TryBeginRelocationBarrierAttemptAsync(
                        ZLinkExecutionSealKind.Relocation,
                        allowActorClaims
                    )
                    .ConfigureAwait(false);
            }
            catch (ObjectDisposedException)
                when (_activation?.GetRelocationDecision().Eligibility
                    == ZLinkRelocationEligibility.Skip
                )
            {
                return null;
            }
            if (attempt.Barrier is { } acquired)
            {
                barrier = acquired;
                break;
            }
            if (attempt.ClosingDecision is { } closingDecision)
            {
                await closingDecision.WaitAsync(cancellationToken).ConfigureAwait(false);
                if (
                    _activation?.GetRelocationDecision().Eligibility
                    == ZLinkRelocationEligibility.Skip
                )
                    return null;
                continue;
            }
            if (_activation?.GetRelocationDecision().Eligibility == ZLinkRelocationEligibility.Skip)
                return null;
            throw new InvalidOperationException(
                "SPOT execution lanes are already sealed for relocation."
            );
        }

        ZLinkSerialRelocationSeal? queueSeal = null;
        try
        {
            queueSeal = await _queue
                .SealRelocationAsync(reserveAcceptedSequencesAtBoundary, cancellationToken)
                .ConfigureAwait(false);
            MarkBarrierBoundary(barrier.Generation);
            await barrier.Quiescent.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            return new ZLinkSpotExecutionRelocationSeal(barrier.Generation, queueSeal);
        }
        catch
        {
            if (queueSeal is not null)
                await _queue.TryAbortRelocationAsync(queueSeal).ConfigureAwait(false);
            AbortBarrier(barrier.Generation);
            throw;
        }
    }

    internal async ValueTask<ZLinkSpotExecutionRelocationSeal> SealRelocationAsync(
        CancellationToken cancellationToken
    ) =>
        await SealRelocationAsync(
                allowActorClaims: false,
                reserveAcceptedSequencesAtBoundary: static () => 0,
                cancellationToken
            )
            .ConfigureAwait(false);

    internal async ValueTask<ZLinkSpotExecutionRelocationSeal> SealRelocationAsync(
        bool allowActorClaims,
        Func<int> reserveAcceptedSequencesAtBoundary,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(reserveAcceptedSequencesAtBoundary);
        var barrier = await TryBeginRelocationBarrierAsync(
                ZLinkExecutionSealKind.Relocation,
                allowActorClaims
            )
            .ConfigureAwait(false);
        if (barrier is null)
            throw new InvalidOperationException(
                "SPOT execution lanes are already sealed for relocation."
            );

        ZLinkSerialRelocationSeal? queueSeal = null;
        try
        {
            queueSeal = await _queue
                .SealRelocationAsync(reserveAcceptedSequencesAtBoundary, cancellationToken)
                .ConfigureAwait(false);
            MarkBarrierBoundary(barrier.Generation);
            await barrier.Quiescent.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            return new ZLinkSpotExecutionRelocationSeal(barrier.Generation, queueSeal);
        }
        catch
        {
            if (queueSeal is not null)
                await _queue.TryAbortRelocationAsync(queueSeal).ConfigureAwait(false);
            AbortBarrier(barrier.Generation);
            throw;
        }
    }

    internal async ValueTask<bool> TryAbortRelocationAsync(ZLinkSpotExecutionRelocationSeal seal)
    {
        ArgumentNullException.ThrowIfNull(seal);
        var aborted = await RunBarrierStateAsync(
                () =>
                {
                    if (_relocationBarrier?.Generation != seal.Generation)
                        return false;
                    if (!_queue.TryAbortRelocationOnGate(seal.QueueSeal))
                        return false;
                    _relocationAdmissionQueueOpened = false;
                    _relocationBarrier = null;
                    return true;
                },
                gateTurn: true
            )
            .ConfigureAwait(false);
        if (aborted)
            SchedulePendingApplications();
        return aborted;
    }

    internal async ValueTask<bool> TryOpenRelocationAfterMessageFollowAsync(
        ZLinkSpotExecutionRelocationSeal seal,
        Action reserveBeforeApplicationAdmission,
        Func<ValueTask> recordDispatchOpening
    )
    {
        ArgumentNullException.ThrowIfNull(seal);
        ArgumentNullException.ThrowIfNull(reserveBeforeApplicationAdmission);
        ArgumentNullException.ThrowIfNull(recordDispatchOpening);
        var opening = await RunBarrierStateAsync(
                () =>
                {
                    if (_relocationBarrier?.Generation != seal.Generation)
                        return null;
                    if (!_relocationAdmissionQueueOpened)
                    {
                        if (!_queue.TryOpenRelocationAfterMessageFollowOnGate(seal.QueueSeal))
                            return null;
                        _relocationAdmissionQueueOpened = true;
                    }

                    var barrier = _relocationBarrier;
                    _activeApplicationClaims++;
                    barrier.ActiveClaims++;
                    var pending = new ZLinkRelocationAdmissionOpeningState(barrier);
                    _relocationAdmissionOpening = pending;
                    return pending;
                },
                gateTurn: true
            )
            .ConfigureAwait(false);
        if (opening is null)
            return false;

        try
        {
            using (EnterRelocationAdmissionOpening(opening))
                reserveBeforeApplicationAdmission();
            // The queue has switched to the target and trailing work has been
            // reserved. Publish the boundary before releasing ordinary ingress.
            await recordDispatchOpening().ConfigureAwait(false);
        }
        catch
        {
            CompleteRelocationAdmissionOpening(opening, succeeded: false);
            throw;
        }

        CompleteRelocationAdmissionOpening(opening, succeeded: true);
        return true;
    }

    internal async ValueTask ExecuteSealedRelocationAsync(
        ZLinkSpotExecutionRelocationSeal seal,
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(seal);
        ArgumentNullException.ThrowIfNull(operation);
        var staged = await RunBarrierStateAsync(
                () =>
                {
                    if (
                        _relocationBarrier?.Generation != seal.Generation
                        || !_relocationBarrier.BoundaryReached
                        || !_relocationBarrier.Quiescent.Task.IsCompleted
                    )
                        throw new InvalidOperationException(
                            "SPOT relocation lifecycle requires the current quiescent seal."
                        );
                    return _queue.TryPostTargetPreparation(ct =>
                        ExecuteLifecycleOperationAsync(operation, ct)
                    );
                },
                gateTurn: IsTargetPreparing
            )
            .ConfigureAwait(false);
        if (staged is not null)
            await staged.Completion.WaitAsync(cancellationToken).ConfigureAwait(false);
        else
            await ExecuteLifecycleOperationAsync(operation, cancellationToken)
                .ConfigureAwait(false);
    }

    internal ValueTask<(
        bool Succeeded,
        IReadOnlyList<ZLinkAcceptedWorkRecord> Held
    )> TryCommitRelocationAsync(
        ZLinkSpotExecutionRelocationSeal seal,
        bool preserveActorExecution = false
    )
    {
        ArgumentNullException.ThrowIfNull(seal);
        return RunBarrierStateAsync(
            () =>
            {
                if (_relocationBarrier?.Generation != seal.Generation)
                    return (Succeeded: false, Held: (IReadOnlyList<ZLinkAcceptedWorkRecord>)[]);
                if (
                    preserveActorExecution
                    && (
                        _executionMode != ZLinkUserSpotExecutionMode.PerActor
                        || !_relocationBarrier.AllowActorClaims
                    )
                )
                    return (Succeeded: false, Held: (IReadOnlyList<ZLinkAcceptedWorkRecord>)[]);
                if (!_queue.TryCommitRelocationOnGate(seal.QueueSeal, out var committed))
                    return (Succeeded: false, Held: (IReadOnlyList<ZLinkAcceptedWorkRecord>)[]);
                _relocationAdmissionQueueOpened = false;
                // The queue now answers every Spot-level admission as relocated.
                // Actor and timer lanes end with it unless PerActor execution stays.
                _relocationBarrier = null;
                if (!preserveActorExecution)
                    _ = CompleteChildLanesOnStateLane();
                return (Succeeded: true, Held: committed);
            },
            gateTurn: true
        );
    }

    internal ValueTask<(
        bool Succeeded,
        IReadOnlyList<ZLinkAcceptedWorkRecord> Held
    )> TryFreezeRelocationIngressAsync(ZLinkSpotExecutionRelocationSeal seal)
    {
        ArgumentNullException.ThrowIfNull(seal);
        return RunBarrierStateAsync(
            () =>
            {
                if (_relocationBarrier?.Generation != seal.Generation)
                    return (Succeeded: false, Held: (IReadOnlyList<ZLinkAcceptedWorkRecord>)[]);
                var succeeded = _queue.TryFreezeRelocationIngressOnGate(
                    seal.QueueSeal,
                    out var frozen
                );
                return (Succeeded: succeeded, Held: frozen);
            },
            gateTurn: true
        );
    }

    private async ValueTask ExecuteOperationAsync(
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        Action? onSkipped,
        CancellationToken cancellationToken
    )
    {
        if (_isDisposed())
        {
            onSkipped?.Invoke();
            return;
        }

        using var _ = ZLinkSpotAmbientContext.Push(_activation);
        using var execution = PushExecutionScope(
            actorId: null,
            _executionMode == ZLinkUserSpotExecutionMode.SpotWide
        );
        try
        {
            await operation(_activation, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            RecordApplicationWorkCompleted();
        }
    }

    private async ValueTask ExecuteOperationAsync<TState>(
        Func<ZLinkSpotActivation, TState, CancellationToken, ValueTask> operation,
        TState state,
        CancellationToken cancellationToken
    )
    {
        if (_isDisposed())
            return;

        using var _ = ZLinkSpotAmbientContext.Push(_activation);
        using var execution = PushExecutionScope(
            actorId: null,
            _executionMode == ZLinkUserSpotExecutionMode.SpotWide
        );
        try
        {
            await operation(_activation, state, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            RecordApplicationWorkCompleted();
        }
    }

    private async ValueTask ExecuteOperationAsync(
        Func<ZLinkSpotActivation, CancellationToken, ValueTask> operation,
        Action? onSkipped,
        CancellationToken cancellationToken,
        bool yieldAllowed
    )
    {
        if (_isDisposed())
        {
            onSkipped?.Invoke();
            return;
        }

        using var _ = ZLinkSpotAmbientContext.Push(_activation);
        using var execution = PushExecutionScope(actorId: null, yieldAllowed);
        await operation(_activation, cancellationToken).ConfigureAwait(false);
    }

    internal async ValueTask ExecuteActorOperationAsync<TState>(
        string actorId,
        Func<ZLinkSpotActivation, TState, CancellationToken, ValueTask> operation,
        TState state,
        CancellationToken cancellationToken,
        ZLinkApplicationJobQueueInvocation.Scope? invocation = null
    )
    {
        if (_isDisposed())
            return;
        ZLinkApplicationJobQueueInvocation.ContinueOnTurn(invocation);
        using var _ = ZLinkSpotAmbientContext.Push(_activation);
        using var execution = PushExecutionScope(
            actorId,
            _executionMode == ZLinkUserSpotExecutionMode.SpotWide
        );
        try
        {
            await operation(_activation, state, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            RecordApplicationWorkCompleted();
        }
    }

    private async ValueTask ExecuteTimerOperationAsync<TState>(
        Func<ZLinkSpotActivation, TState, CancellationToken, ValueTask> operation,
        TState state,
        CancellationToken cancellationToken
    )
    {
        if (_isDisposed())
            return;
        using var _ = ZLinkSpotAmbientContext.Push(_activation);
        using var execution = PushExecutionScope(
            actorId: null,
            _executionMode == ZLinkUserSpotExecutionMode.SpotWide
        );
        try
        {
            await operation(_activation, state, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            RecordApplicationWorkCompleted();
        }
    }

    internal void RecordApplicationWorkCompleted() =>
        Volatile.Write(ref _lastApplicationWorkCompletedAt, Stopwatch.GetTimestamp());

    private ZLinkApplicationExecutionContext.Scope PushExecutionScope(
        string? actorId,
        bool yieldAllowed
    )
    {
        return ZLinkApplicationExecutionContext.Push(
            new ZLinkApplicationExecutionScope(
                _activation?.SpotId ?? "test-spot",
                _executionMode,
                actorId,
                yieldAllowed,
                _activation is null ? null : _activation.ContainsActor
            )
        );
    }

    private T RunBarrierState<T>(Func<T> work, bool allowRelocationReservation = false)
    {
        ArgumentNullException.ThrowIfNull(work);
        return RunBarrierState(static callback => callback(), work, allowRelocationReservation);
    }

    private T RunBarrierState<TState, T>(
        Func<TState, T> work,
        TState state,
        bool allowRelocationReservation = false
    )
    {
        ArgumentNullException.ThrowIfNull(work);
        while (true)
        {
            var callbackOpening =
                allowRelocationReservation
                && ReferenceEquals(CurrentRelocationAdmissionOpening.Value?.Owner, this)
                    ? CurrentRelocationAdmissionOpening.Value!.Opening
                    : null;
            var turn = RunState(
                static call => call.Owner.RunBarrierStateTurn(call.Work, call.State, call.Opening),
                (Owner: this, Work: work, State: state, Opening: callbackOpening)
            );
            if (turn.Retry is null)
                return turn.Result!;
            turn.Retry.GetAwaiter().GetResult();
        }
    }

    private ValueTask<T> RunBarrierStateAsync<T>(Func<T> work, bool gateTurn = false) =>
        work is null
            ? ValueTask.FromException<T>(new ArgumentNullException(nameof(work)))
            : RunBarrierStateAsync(static callback => callback(), work, gateTurn);

    private async ValueTask<T> RunBarrierStateAsync<TState, T>(
        Func<TState, T> work,
        TState state,
        bool gateTurn = false
    )
    {
        ArgumentNullException.ThrowIfNull(work);
        while (true)
        {
            var turn =
                gateTurn && _executionMode == ZLinkUserSpotExecutionMode.SpotWide
                    ? await RunBarrierStateOnGateAsync(work, state).ConfigureAwait(false)
                    : await _stateLane
                        .RunAsync(
                            static call =>
                                call.Owner.RunBarrierStateTurn(
                                    call.Work,
                                    call.State,
                                    callbackOpening: null
                                ),
                            (Owner: this, Work: work, State: state)
                        )
                        .ConfigureAwait(false);
            if (turn.Retry is null)
                return turn.Result!;
            await turn.Retry.ConfigureAwait(false);
        }
    }

    private ValueTask<ZLinkBarrierStateTurn<T>> RunBarrierStateOnGateAsync<TState, T>(
        Func<TState, T> work,
        TState state
    ) =>
        _queue.RunOnSharedGateAsync(() =>
            RunState(() => RunBarrierStateTurn(work, state, callbackOpening: null))
        );

    private ZLinkBarrierStateTurn<T> RunBarrierStateTurn<TState, T>(
        Func<TState, T> work,
        TState state,
        ZLinkRelocationAdmissionOpeningState? callbackOpening
    )
    {
        if (
            _relocationAdmissionOpening is { } opening
            && !ReferenceEquals(opening, callbackOpening)
        )
            return ZLinkBarrierStateTurn<T>.RetryAfter(opening.Completion.Task);
        return ZLinkBarrierStateTurn<T>.FromResult(
            ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(work, state)
        );
    }

    private void RunBarrierState(Action work)
    {
        ArgumentNullException.ThrowIfNull(work);
        _ = RunBarrierState(
            static callback =>
            {
                callback();
                return true;
            },
            work
        );
    }

    private T RunState<T>(Func<T> work) => RunState(static callback => callback(), work);

    private T RunState<TState, T>(Func<TState, T> work, TState state)
    {
        _stateLane.ThrowIfReentrant();
        if (ZLinkSerialTurn.Current is { ExecutionGate: not null } turn)
            return AwaitStateLane(
                _stateLane.RunAsync(
                    static call =>
                    {
                        using var scope = ZLinkSerialTurn.Push(call.Turn);
                        return call.Work(call.State);
                    },
                    (Work: work, State: state, Turn: turn)
                )
            );
        return AwaitStateLane(_stateLane.RunAsync(work, state));
    }

    private void RunState(Action work)
    {
        _stateLane.ThrowIfReentrant();
        AwaitStateLane(_stateLane.RunAsync(work));
    }

    private IDisposable EnterRelocationAdmissionOpening(
        ZLinkRelocationAdmissionOpeningState opening
    )
    {
        var previous = CurrentRelocationAdmissionOpening.Value;
        CurrentRelocationAdmissionOpening.Value = new ZLinkRelocationAdmissionOpeningScope(
            this,
            opening
        );
        return new ZLinkRelocationAdmissionOpeningScopeLease(previous);
    }

    private void CompleteRelocationAdmissionOpening(
        ZLinkRelocationAdmissionOpeningState opening,
        bool succeeded
    )
    {
        RunState(() =>
        {
            if (
                !ReferenceEquals(_relocationAdmissionOpening, opening)
                || !ReferenceEquals(_relocationBarrier, opening.Barrier)
            )
                throw new InvalidOperationException(
                    "SPOT relocation admission opening changed before settlement."
                );
            if (_activeApplicationClaims <= 0 || opening.Barrier.ActiveClaims <= 0)
                throw new InvalidOperationException(
                    "SPOT relocation admission placeholder claim is inconsistent."
                );

            // Reservations created by the callback have already acquired their
            // exact execution claims. Removing this one placeholder publishes
            // those claims as the complete reservation set in the same turn
            // that ordinary admission is reopened.
            _activeApplicationClaims--;
            opening.Barrier.ActiveClaims--;
            if (opening.Barrier.ActiveClaims == 0 && opening.Barrier.BoundaryReached)
                opening.Barrier.Quiescent.TrySetResult();
            if (succeeded)
            {
                _relocationAdmissionQueueOpened = false;
                _relocationBarrier = null;
            }
            _relocationAdmissionOpening = null;
            opening.Completion.TrySetResult();
        });
    }

    private ZLinkSerialExecutionQueue GetLaneOnStateLane<TIdentifier>(
        Dictionary<TIdentifier, ZLinkSerialExecutionQueue> lanes,
        TIdentifier key,
        ZLinkExecutionLanePolicy policy
    )
        where TIdentifier : notnull
    {
        if (lanes.TryGetValue(key, out var lane))
            return lane;
        if (_completedChildLanes is not null)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ShuttingDown,
                "SPOT execution lanes are complete."
            );
        lane = CreateQueue(
            policy,
            _executionMode == ZLinkUserSpotExecutionMode.SpotWide ? _queue : null
        );
        if (ReferenceEquals(lanes, _actorLanes))
            lane.ConsumerSelected = _actorConsumerSelected;
        lanes.Add(key, lane);
        return lane;
    }

    private ZLinkSerialExecutionQueue[] CompleteChildLanesOnStateLane()
    {
        if (_completedChildLanes is not null)
            return _completedChildLanes;

        var lanes = _actorLanes.Values.Concat(_timerLanes.Values).ToArray();
        _actorLanes.Clear();
        _timerLanes.Clear();
        foreach (var lane in lanes)
            lane.Complete();
        _completedChildLanes = lanes;
        return lanes;
    }

    private ValueTask RunClaimedAsync(
        ZLinkSerialExecutionQueue lane,
        Func<CancellationToken, ValueTask> operation,
        ZLinkExecutionClaim claim,
        CancellationToken cancellationToken,
        bool transferred = false,
        Func<bool>? ready = null,
        object? executionState = null
    )
    {
        try
        {
            ZLinkSerialWorkItem item;
            try
            {
                item = lane.Post(
                    ct => claim.RunAsync(operation, ct),
                    transferred,
                    cancellationToken,
                    ready,
                    executionState,
                    claim
                );
            }
            catch
            {
                claim.Release();
                throw;
            }

            // Caller cancellation stops only the wait. The admitted callback and a
            // yielded continuation retain the application claim until their actual
            // terminal completion, so relocation cannot capture overlapping state.
            // Work taken during a pause also ends if its callback has not started.
            var wait = item.CanCancelBeforeStart
                ? lane.WaitCancellableAsync(item, joinStarted: false, cancellationToken)
                : new ValueTask(item.Completion.WaitAsync(cancellationToken));
            return
                cancellationToken.CanBeCanceled
                && executionState is IZLinkCancellableRegistration registration
                ? WaitForRegistrationAsync(wait, item, registration)
                : wait;
        }
        catch (Exception error)
        {
            var completion = System.Runtime.CompilerServices.AsyncValueTaskMethodBuilder.Create();
            completion.SetException(error);
            return completion.Task;
        }
    }

    private static async ValueTask WaitForRegistrationAsync(
        ValueTask wait,
        ZLinkSerialWorkItem item,
        IZLinkCancellableRegistration registration
    )
    {
        try
        {
            await wait.ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Once registration owns the turn, publish cancellation only after it returns.
            if (!registration.TryCancelRegistration())
                await item.Completion.ConfigureAwait(false);
            throw;
        }
    }

    private bool TrySkipClosingApplication(Action? onSkipped)
    {
        if (Volatile.Read(ref _relocationBarrier)?.Kind != ZLinkExecutionSealKind.Close)
            return false;
        onSkipped?.Invoke();
        return true;
    }

    private ZLinkExecutionClaim AcquireApplicationClaim()
    {
        return TryAcquireApplicationClaim() ?? RejectedApplicationClaim();
    }

    private static ZLinkExecutionClaim RejectedApplicationClaim() =>
        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.Rejected,
            "SPOT application admission is sealed."
        );

    private static ZLinkFrameworkException ActorAdmissionSealed(Exception? cause = null) =>
        new(
            ZLinkFrameworkErrorKind.Rejected,
            "SPOT Actor application admission is sealed.",
            innerException: cause
        );

    // The host still owns accepted ingress after the old Spot runner has stopped.
    internal bool TryRunActorIngress(
        ZLinkFrameworkRuntime runtime,
        Func<CancellationToken, ValueTask> dispatch
    ) =>
        TryRunDetached("user-spot-actor-frames", dispatch)
        || (_queue.IsRelocated && runtime.TryRunDetached("relocated-actor-frames", dispatch));

    private (
        ZLinkSerialExecutionQueue Lane,
        ZLinkExecutionClaim Claim
    )? TryAcquireActorApplicationAdmission(string actorId)
    {
        var actorKey = ZLinkActorId.FromBoundary(actorId, nameof(actorId));
        return RunBarrierState(
            static state =>
            {
                if (state.Owner._completedChildLanes is not null)
                    return state.Owner._queue.IsRelocated
                        ? ((ZLinkSerialExecutionQueue, ZLinkExecutionClaim)?)null
                        : throw ActorAdmissionSealed();
                if (state.Owner._relocationBarrier is { AllowActorClaims: false } barrier)
                    return barrier.Kind == ZLinkExecutionSealKind.Relocation
                        ? null
                        : throw ActorAdmissionSealed();

                var lane = state.Owner.GetLaneOnStateLane(
                    state.Owner._actorLanes,
                    state.ActorKey,
                    state.Owner._actorLanePolicy
                );
                state.Owner._activeApplicationClaims++;
                state.Owner._activeActorClaims++;
                return (lane, new ZLinkExecutionClaim(state.Owner, actorLane: true));
            },
            (Owner: this, ActorKey: actorKey)
        );
    }

    // Spot-level application admission: any seal, or a committed relocation
    // of the Spot queue, refuses it.
    private ZLinkExecutionClaim? TryAcquireApplicationClaim()
    {
        return RunBarrierState(static owner => owner.TryAcquireApplicationClaimOnLane(), this);
    }

    private ValueTask<ZLinkExecutionClaim?> TryAcquireApplicationClaimAsync() =>
        RunBarrierStateAsync(static owner => owner.TryAcquireApplicationClaimOnLane(), this);

    private ZLinkExecutionClaim? TryAcquireApplicationClaimOnLane()
    {
        if (_relocationBarrier is not null || _queue.IsRelocated)
            return null;
        _activeApplicationClaims++;
        return new ZLinkExecutionClaim(this, actorLane: false);
    }

    private ValueTask<ZLinkExecutionClaim> AcquireAdmittedApplicationClaimAsync() =>
        RunBarrierStateAsync(
            static owner =>
            {
                owner._activeApplicationClaims++;
                if (owner._relocationBarrier is { } barrier)
                    barrier.ActiveClaims++;
                return new ZLinkExecutionClaim(owner, actorLane: false);
            },
            this
        );

    private (
        ZLinkSerialExecutionQueue Lane,
        ZLinkExecutionClaim Claim
    )? TryAcquireRelocationActorAdmission(ZLinkSpotExecutionRelocationSeal seal, string actorId)
    {
        var actorKey = ZLinkActorId.FromBoundary(actorId, nameof(actorId));
        return RunBarrierState(
            () =>
            {
                if (_completedChildLanes is not null)
                    return null;

                var barrier =
                    _relocationBarrier
                    ?? throw new InvalidOperationException(
                        "SPOT relocation replay requires an active relocation seal."
                    );
                if (
                    barrier.Generation != seal.Generation
                    || !barrier.BoundaryReached
                    || !barrier.Quiescent.Task.IsCompleted
                )
                    throw new InvalidOperationException(
                        "SPOT relocation replay requires the current quiescent seal."
                    );

                var lane = GetLaneOnStateLane(_actorLanes, actorKey, _actorLanePolicy);
                _activeApplicationClaims++;
                _activeActorClaims++;
                barrier.ActiveClaims++;
                return ((ZLinkSerialExecutionQueue Lane, ZLinkExecutionClaim Claim)?)
                    (lane, new ZLinkExecutionClaim(this, actorLane: true));
            },
            allowRelocationReservation: true
        );
    }

    private (
        ZLinkSerialExecutionQueue Lane,
        ZLinkExecutionClaim Claim
    ) AcquireRelocationActorReservationAdmission(
        ZLinkSpotExecutionRelocationSeal seal,
        string actorId
    )
    {
        return RunBarrierState(
            () =>
            {
                if (_queue.IsRelocated || _completedChildLanes is not null)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.ShuttingDown,
                        "SPOT relocation replay cannot reserve a stopped execution queue."
                    );

                var barrier =
                    _relocationBarrier
                    ?? throw new InvalidOperationException(
                        "SPOT relocation replay requires an active relocation seal."
                    );
                if (
                    barrier.Generation != seal.Generation
                    || !barrier.BoundaryReached
                    || !barrier.Quiescent.Task.IsCompleted
                )
                    throw new InvalidOperationException(
                        "SPOT relocation replay requires the current quiescent seal."
                    );

                var lane =
                    _executionMode == ZLinkUserSpotExecutionMode.SpotWide
                        ? _queue
                        : GetLaneOnStateLane(
                            _actorLanes,
                            ZLinkActorId.FromBoundary(actorId, nameof(actorId)),
                            _actorLanePolicy
                        );
                _activeApplicationClaims++;
                _activeActorClaims++;
                barrier.ActiveClaims++;
                return (lane, new ZLinkExecutionClaim(this, actorLane: true));
            },
            allowRelocationReservation: true
        );
    }

    private async ValueTask ReleaseApplicationClaimAsync(bool actorLane) =>
        await RunBarrierStateAsync(
                static state =>
                {
                    state.Owner.ReleaseApplicationClaimOnLane(state.ActorLane);
                    return true;
                },
                (Owner: this, ActorLane: actorLane)
            )
            .ConfigureAwait(false);

    private void ReleaseApplicationClaimOnLane(bool actorLane)
    {
        if (_activeApplicationClaims <= 0)
            throw new InvalidOperationException("SPOT execution claim count is inconsistent.");
        _activeApplicationClaims--;
        if (actorLane)
        {
            if (_activeActorClaims <= 0)
                throw new InvalidOperationException(
                    "SPOT Actor execution claim count is inconsistent."
                );
            _activeActorClaims--;
        }
        if (
            _relocationBarrier is { } barrier
            && (!actorLane || !barrier.AllowActorClaims)
            && --barrier.ActiveClaims == 0
            && barrier.BoundaryReached
        )
            barrier.Quiescent.TrySetResult();
    }

    private readonly record struct BarrierAttempt(
        ZLinkExecutionBarrierState? Barrier,
        ZLinkExecutionSealKind? ExistingKind,
        Task? ClosingDecision
    );

    private async ValueTask<ZLinkExecutionBarrierState?> TryBeginRelocationBarrierAsync(
        ZLinkExecutionSealKind kind,
        bool allowActorClaims,
        ZLinkSpotCloseReason? closeReason = null
    ) =>
        (
            await TryBeginRelocationBarrierAttemptAsync(kind, allowActorClaims, closeReason)
                .ConfigureAwait(false)
        ).Barrier;

    private ValueTask<BarrierAttempt> TryBeginRelocationBarrierAttemptAsync(
        ZLinkExecutionSealKind kind,
        bool allowActorClaims,
        ZLinkSpotCloseReason? closeReason = null
    )
    {
        return RunBarrierStateAsync<BarrierAttempt>(() =>
        {
            // Host shutdown closes every Spot after the relocation units have ended
            // (host-relocation §14 steps 3-4). A seal left by an uncertain commit has
            // no live owner, so HostShutdown takes it over; the new generation fences
            // a late owner without creating a second gate.
            if (
                _relocationBarrier is not null && closeReason != ZLinkSpotCloseReason.HostShutdown
                || _nextBarrierGeneration == ulong.MaxValue
            )
                return new BarrierAttempt(
                    null,
                    _relocationBarrier?.Kind,
                    _relocationBarrier?.ClosingDecision?.Task
                );

            var previous = _relocationBarrier;
            // Snapshot each queue with the admission seal in this state-lane turn. A queue sealed
            // for relocation cannot run its captured application slots during HostShutdown.
            var created = new ZLinkExecutionBarrierState(
                _nextBarrierGeneration++,
                allowActorClaims
                    ? _activeApplicationClaims - _activeActorClaims
                    : _activeApplicationClaims,
                kind,
                allowActorClaims,
                kind == ZLinkExecutionSealKind.Quiescent
                && closeReason == ZLinkSpotCloseReason.HostShutdown
                    ?
                    [
                        .. new Task?[] { _queue.ApplicationDrainedForHostShutdown }
                            .Concat(
                                _actorLanes.Values.Select(static lane =>
                                    lane.ApplicationDrainedForHostShutdown
                                )
                            )
                            .Concat(
                                _timerLanes.Values.Select(static lane =>
                                    lane.ApplicationDrainedForHostShutdown
                                )
                            )
                            .OfType<Task>(),
                    ]
                    : []
            );
            _relocationBarrier = created;
            _relocationAdmissionQueueOpened = false;
            previous?.ClosingDecision?.TrySetResult(true);
            if (closeReason == ZLinkSpotCloseReason.HostShutdown)
                _executionGateObserved?.Invoke(ZLinkSerialGateOperation.HostShutdownBarrierStarted);
            return new BarrierAttempt(created, null, null);
        });
    }

    private void MarkBarrierBoundary(ulong generation)
    {
        RunState(() =>
        {
            if (_relocationBarrier is not { } barrier || barrier.Generation != generation)
                return;
            barrier.BoundaryReached = true;
            if (barrier.ActiveClaims == 0)
                barrier.Quiescent.TrySetResult();
        });
    }

    private void AbortBarrier(ulong generation)
    {
        TaskCompletionSource<bool>? closing = null;
        RunState(() =>
        {
            if (_relocationBarrier?.Generation == generation)
            {
                closing = _relocationBarrier.ClosingDecision;
                _relocationAdmissionQueueOpened = false;
                _relocationBarrier = null;
            }
        });
        closing?.TrySetResult(false);
    }

    private readonly record struct ZLinkBarrierStateTurn<T>(T Result, Task? Retry)
    {
        internal static ZLinkBarrierStateTurn<T> FromResult(T result) => new(result, null);

        internal static ZLinkBarrierStateTurn<T> RetryAfter(Task retry) => new(default!, retry);
    }

    private sealed class ZLinkRelocationAdmissionOpeningState(ZLinkExecutionBarrierState barrier)
    {
        internal ZLinkExecutionBarrierState Barrier { get; } = barrier;

        internal TaskCompletionSource Completion { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed record ZLinkRelocationAdmissionOpeningScope(
        ZLinkSpotSerialExecutor Owner,
        ZLinkRelocationAdmissionOpeningState Opening
    );

    private sealed class ZLinkRelocationAdmissionOpeningScopeLease(
        ZLinkRelocationAdmissionOpeningScope? previous
    ) : IDisposable
    {
        private int _disposed;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
                CurrentRelocationAdmissionOpening.Value = previous;
        }
    }

    private sealed class ZLinkExecutionClaim(ZLinkSpotSerialExecutor owner, bool actorLane)
        : IZLinkSerialTerminalRelease
    {
        private int _released;

        // The claim knows its executor, so a queued call stores only the claim and its work.
        public async ValueTask RunAsync(
            Func<CancellationToken, ValueTask> operation,
            CancellationToken cancellationToken
        )
        {
            try
            {
                if (!owner.TrySkipClosingApplication(null))
                    await operation(cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                await ReleaseAsync().ConfigureAwait(false);
            }
        }

        // Blocking compatibility surface for the synchronous admission paths.
        public void Release() => AwaitStateLane(ReleaseAsync());

        public ValueTask ReleaseAsync() =>
            Interlocked.Exchange(ref _released, 1) == 0
                ? owner.ReleaseApplicationClaimAsync(actorLane)
                : ValueTask.CompletedTask;
    }

    private sealed class ZLinkExecutionBarrierState(
        ulong generation,
        int activeClaims,
        ZLinkExecutionSealKind kind,
        bool allowActorClaims,
        Task[] applicationDrained
    )
    {
        public ulong Generation { get; } = generation;

        public int ActiveClaims { get; set; } = activeClaims;

        // The one field that tells the seals apart: what new ingress gets.
        public ZLinkExecutionSealKind Kind { get; } = kind;

        public ZLinkSerialRelocationSeal? QueueSeal { get; set; }

        public bool AllowActorClaims { get; } = allowActorClaims;

        public Task[] ApplicationDrained { get; } = applicationDrained;

        public bool BoundaryReached { get; set; }

        public TaskCompletionSource Quiescent { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource<bool>? ClosingDecision { get; } =
            kind is ZLinkExecutionSealKind.Close or ZLinkExecutionSealKind.Quiescent
                ? new(TaskCreationOptions.RunContinuationsAsynchronously)
                : null;
    }
}

internal sealed record ZLinkSpotExecutionRelocationSeal(
    ulong Generation,
    ZLinkSerialRelocationSeal QueueSeal
);

// What a sealed Spot execution queue gives new ingress (spec 06 §9): a
// relocation seal holds it, a Close seal answers Closing, and the quiescent
// seal of operational cleanup answers Closed.
internal enum ZLinkExecutionSealKind
{
    Relocation = 0,
    Close = 1,
    Quiescent = 2,
}
