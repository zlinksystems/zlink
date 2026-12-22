using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Execution;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Dispatch;

internal readonly record struct ZLinkApplicationJobQueueCapacity(
    ZLinkApplicationJobQueueProfile ConfiguredProfile,
    ulong? ConfiguredManualMax,
    ulong EffectiveProcessorCount,
    ulong EffectiveMaxQueuedApplicationJobs,
    uint ConfiguredPauseThresholdPercent =
        ZLinkInboundDispatchOptionsModel.DefaultPauseThresholdPercent,
    uint ConfiguredResumeThresholdPercent =
        ZLinkInboundDispatchOptionsModel.DefaultResumeThresholdPercent
)
{
    internal ulong PausePermitCount =>
        ZLinkApplicationJobQueueCapacityResolver.ResolvePausePermitCount(
            EffectiveMaxQueuedApplicationJobs,
            ConfiguredPauseThresholdPercent
        );

    internal ulong ResumePermitCount =>
        ZLinkApplicationJobQueueCapacityResolver.ResolveResumePermitCount(
            EffectiveMaxQueuedApplicationJobs,
            ConfiguredResumeThresholdPercent
        );
}

internal static class ZLinkApplicationJobQueueCapacityResolver
{
    private const ulong MaximumQueueLimit = int.MaxValue;

    internal static ulong ResolveEffectiveProcessorCount(
        int runtimeProcessorCount,
        int? executorMaximum = null
    )
    {
        var runtime = runtimeProcessorCount > 0 ? checked((ulong)runtimeProcessorCount) : 1UL;
        if (executorMaximum is > 0)
            runtime = Math.Min(runtime, checked((ulong)executorMaximum.Value));
        return Math.Max(1UL, runtime);
    }

    internal static ZLinkApplicationJobQueueCapacity Resolve(
        ZLinkApplicationJobQueueProfile profile,
        ulong? configuredManualMax,
        ulong effectiveProcessorCount,
        uint pauseThresholdPercent = ZLinkInboundDispatchOptionsModel.DefaultPauseThresholdPercent,
        uint resumeThresholdPercent = ZLinkInboundDispatchOptionsModel.DefaultResumeThresholdPercent
    )
    {
        if (!Enum.IsDefined(profile))
            throw new ZLinkConfigurationException(
                $"Unknown ApplicationJobQueueProfile value '{(int)profile}'."
            );
        if (configuredManualMax is 0 or > MaximumQueueLimit)
            throw new ZLinkConfigurationException(
                $"MaxQueuedApplicationJobs must be positive and at most {MaximumQueueLimit}."
            );
        ValidatePressureThresholds(pauseThresholdPercent, resumeThresholdPercent);

        var processors = Math.Max(1UL, effectiveProcessorCount);
        var coefficient = profile switch
        {
            ZLinkApplicationJobQueueProfile.Compact => 32UL,
            ZLinkApplicationJobQueueProfile.LowLatency => 64UL,
            ZLinkApplicationJobQueueProfile.Balanced => 128UL,
            ZLinkApplicationJobQueueProfile.Throughput => 256UL,
            _ => throw new ZLinkConfigurationException(
                $"Unknown ApplicationJobQueueProfile value '{(int)profile}'."
            ),
        };
        ulong automatic;
        try
        {
            automatic = checked(processors * coefficient);
        }
        catch (OverflowException)
        {
            throw new ZLinkConfigurationException(
                "The automatic Application Job Queue limit exceeds the supported range."
            );
        }
        if (automatic > MaximumQueueLimit)
            throw new ZLinkConfigurationException(
                $"The automatic Application Job Queue limit exceeds {MaximumQueueLimit}."
            );

        return new ZLinkApplicationJobQueueCapacity(
            profile,
            configuredManualMax,
            processors,
            configuredManualMax ?? automatic,
            pauseThresholdPercent,
            resumeThresholdPercent
        );
    }

    internal static ulong ResolvePausePermitCount(
        ulong effectiveMaximum,
        uint pauseThresholdPercent
    )
    {
        if (pauseThresholdPercent is 0 or > 100)
            throw new ZLinkConfigurationException(
                "ApplicationJobQueuePauseThresholdPercent must be between 1 and 100."
            );
        return checked((effectiveMaximum * pauseThresholdPercent + 99UL) / 100UL);
    }

    internal static ulong ResolveResumePermitCount(
        ulong effectiveMaximum,
        uint resumeThresholdPercent
    )
    {
        if (resumeThresholdPercent > 99)
            throw new ZLinkConfigurationException(
                "ApplicationJobQueueResumeThresholdPercent must be between 0 and 99."
            );
        return checked(effectiveMaximum * resumeThresholdPercent / 100UL);
    }

    internal static void ValidatePressureThresholds(
        uint pauseThresholdPercent,
        uint resumeThresholdPercent
    )
    {
        _ = ResolvePausePermitCount(1, pauseThresholdPercent);
        _ = ResolveResumePermitCount(1, resumeThresholdPercent);
        if (resumeThresholdPercent >= pauseThresholdPercent)
            throw new ZLinkConfigurationException(
                "ApplicationJobQueueResumeThresholdPercent must be less than "
                    + "ApplicationJobQueuePauseThresholdPercent."
            );
    }
}

internal readonly record struct ZLinkApplicationJobQueuePressureMetrics(
    ZLinkApplicationJobQueuePressureState State,
    ulong PausedTransitionCount,
    ulong RunningTransitionCount,
    TimeSpan CurrentPauseDuration,
    TimeSpan CumulativePauseDuration,
    ulong FlowStateConfigFailures
);

internal enum ZLinkApplicationJobOrigin
{
    Remote,
    Local,
}

/// <summary>
/// The party one permit waiter hands its grant to. The queue decides who is
/// granted and when; the receiver decides where its work continues. The queue
/// calls it once for each wait, after the lane turn that ended the wait.
/// </summary>
internal interface IZLinkPermitReceiver
{
    /// <summary>
    /// Takes ownership of <paramref name="reservation"/>, or returns false so the
    /// queue returns it and grants the next waiter.
    /// </summary>
    bool TryDeliver(ZLinkApplicationJobQueueReservation reservation);

    /// <summary>The wait ended without a grant: cancellation or queue close.</summary>
    void EndWait(Exception reason);
}

/// <summary>
/// Owns the host-wide FIFO permit lifecycle. A permit accounts only a reserved
/// supply record or a queued application job; running user code is outside it.
/// </summary>
internal sealed class ZLinkApplicationJobQueue : IDisposable
{
    private readonly ZLinkStateLane _lane = new();
    private readonly ILogger<ZLinkApplicationJobQueue>? _logger;
    private readonly ZLinkTelemetrySubmission _telemetrySubmission;
    private readonly ZLinkRuntimeErrorSink? _loggerFailureSink;
    private readonly TimeProvider _timeProvider;
    private readonly LinkedList<Waiter> _waiters = new();
    private readonly ZLinkApplicationJobQueueCapacity _capacity;
    private readonly ZLinkReceiveFlowController _receiveFlowController;
    private ulong _reservedSupplyPermits;
    private ulong _queuedApplicationJobs;
    private ulong _peakPermitsInUse;
    private ulong _capacityWaiters;
    private long _localWaiters;
    private bool _localBacklogLogged;
    private ulong _capacityWaitCount;
    private TimeSpan _capacityWaitDuration;
    private ulong _measurementEpoch;
    private ZLinkApplicationJobQueuePressureState _pressureState;
    private ulong _pressureTransitionSequence;
    private ulong _pausedTransitionCount;
    private ulong _runningTransitionCount;
    private long _pauseStartedTimestamp;
    private long _cumulativePauseStartedTimestamp;
    private TimeSpan _cumulativePauseDuration;
    private bool _disposed;

    internal ZLinkApplicationJobQueue(
        ZLinkApplicationJobQueueCapacity capacity,
        TimeProvider? timeProvider = null,
        Action<Exception>? receiveFlowFailureReporter = null,
        ILogger<ZLinkApplicationJobQueue>? logger = null,
        ZLinkTelemetrySubmission? telemetrySubmission = null,
        ZLinkRuntimeErrorSink? loggerFailureSink = null
    )
    {
        if (capacity.EffectiveMaxQueuedApplicationJobs is 0 or > int.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(capacity));
        ZLinkApplicationJobQueueCapacityResolver.ValidatePressureThresholds(
            capacity.ConfiguredPauseThresholdPercent,
            capacity.ConfiguredResumeThresholdPercent
        );
        _capacity = capacity;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _logger = logger;
        _loggerFailureSink = loggerFailureSink;
        _telemetrySubmission = telemetrySubmission ?? new ZLinkTelemetrySubmission();
        _receiveFlowController = new ZLinkReceiveFlowController(receiveFlowFailureReporter);
    }

    internal ValueTask<ZLinkApplicationJobQueueLease> AcquireAsync(
        CancellationToken cancellationToken,
        ZLinkApplicationJobOrigin origin
    )
    {
        // Queue-turn exceptions keep their synchronous delivery.
        return ClaimAsync(AcquireBatchAsync(1, cancellationToken, origin));

        static async ValueTask<ZLinkApplicationJobQueueLease> ClaimAsync(
            ValueTask<ZLinkApplicationJobQueueReservation> pending
        )
        {
            var reservation = await pending.ConfigureAwait(false);
            return reservation.Claim()!;
        }
    }

    internal ValueTask<ZLinkApplicationJobQueueReservation> AcquireBatchAsync(
        int maximum,
        CancellationToken cancellationToken,
        ZLinkApplicationJobOrigin origin
    )
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maximum);
        return AcquireAsyncCore(maximum, cancellationToken, null, origin);
    }

    // Reserves the free permits up to maximum now. With none free the receiver
    // joins the same FIFO as its one waiter and the empty reservation returns.
    internal ZLinkApplicationJobQueueReservation AcquireOrResume(
        IZLinkPermitReceiver receiver,
        int maximum,
        CancellationToken cancellationToken,
        ZLinkApplicationJobOrigin origin
    )
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maximum);
        cancellationToken.ThrowIfCancellationRequested();
        return Acquire(
            new AcquireState(this, maximum, cancellationToken, null, origin, receiver)
        ).Reservation;
    }

    internal async Task AcquireAndPostAsync(
        CancellationToken cancellationToken,
        ZLinkStateLane destination,
        Action<ZLinkApplicationJobQueueLease> publish,
        ZLinkApplicationJobOrigin origin,
        CancellationToken lifetime
    )
    {
        ValueTask publication = default;
        var reservation = await AcquireAsyncCore(
                1,
                cancellationToken,
                granted =>
                {
                    granted.BindLifetime(lifetime);
                    // Only enqueue on the reservation turn. The consumer runs
                    // on the destination lane, in the order of the queue's grants.
                    publication = destination.RunAsync(
                        (Func<ValueTask>)(
                            () =>
                            {
                                publish(granted);
                                return ValueTask.CompletedTask;
                            }
                        )
                    );
                },
                origin
            )
            .ConfigureAwait(false);
        var admission = reservation.Claim()!;
        try
        {
            await publication.ConfigureAwait(false);
            admission = null;
        }
        finally
        {
            admission?.Dispose();
        }
    }

    private ValueTask<ZLinkApplicationJobQueueReservation> AcquireAsyncCore(
        int maximum,
        CancellationToken cancellationToken,
        Action<ZLinkApplicationJobQueueLease>? onGranted,
        ZLinkApplicationJobOrigin origin
    )
    {
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled<ZLinkApplicationJobQueueReservation>(cancellationToken);

        var acquired = Acquire(
            new AcquireState(this, maximum, cancellationToken, onGranted, origin, null)
        );
        return acquired.Waiter is { } waiter
            ? new ValueTask<ZLinkApplicationJobQueueReservation>(
                ((TaskPermitReceiver)waiter.Receiver).Task
            )
            : ValueTask.FromResult(acquired.Reservation);
    }

    private AcquireResult Acquire(AcquireState state)
    {
        AcquireResult acquired;
        if (!_lane.TryRunSynchronously(AcquireOnLane, state, out acquired))
            acquired = AwaitStateLane(_lane.RunAsync(AcquireOnLane, state));

        if (acquired.LocalBacklogWarning is { } localWaiters)
            LogLocalBacklog(localWaiters);
        if (acquired.PressureChanged)
            _receiveFlowController.ApplyPending();

        if (acquired.Waiter is { } waiter && state.CancellationToken.CanBeCanceled)
        {
            var registration = state.CancellationToken.UnsafeRegister(
                static state =>
                {
                    var registrationState = (CancellationRegistrationState)state!;
                    registrationState.Owner.CancelWaiter(registrationState.Waiter);
                },
                new CancellationRegistrationState(this, waiter)
            );
            AwaitStateLane(
                _lane.RunAsync(
                    static state =>
                    {
                        // Unregister does not wait for a running callback, which
                        // itself waits for this lane.
                        if (state.Waiter.State == WaiterState.Waiting)
                            state.Waiter.CancellationRegistration = state.Registration;
                        else
                            state.Registration.Unregister();
                        return true;
                    },
                    (Waiter: waiter, Registration: registration)
                )
            );
        }

        return acquired;
    }

    private static AcquireResult AcquireOnLane(AcquireState state)
    {
        var queue = state.Queue;
        var reserved = queue.ReserveAvailableOnLane(state.Maximum);
        if (reserved.Count != 0)
            return new AcquireResult(
                null,
                queue.CreateReservation(reserved.Count, state.Origin, state.OnGranted),
                reserved.PressureChanged
            );
        var waiter = new Waiter(
            state.CancellationToken,
            queue._timeProvider.GetTimestamp(),
            queue._measurementEpoch,
            state.OnGranted,
            state.Origin,
            state.Maximum,
            state.Receiver ?? new TaskPermitReceiver()
        );
        waiter.Node = queue._waiters.AddLast(waiter);
        queue._capacityWaiters = checked(queue._capacityWaiters + 1);
        return new AcquireResult(
            waiter,
            default,
            false,
            queue.UpdateLocalWaitersOnLane(state.Origin, 1)
        );
    }

    internal bool TryAcquire(
        out ZLinkApplicationJobQueueLease? lease,
        ZLinkApplicationJobOrigin origin
    )
    {
        lease = AwaitStateLane(TryAcquireAsync(origin));
        return lease is not null;
    }

    internal async ValueTask<ZLinkApplicationJobQueueLease?> TryAcquireAsync(
        ZLinkApplicationJobOrigin origin
    )
    {
        var acquired = await _lane
            .RunAsync(static queue => queue.ReserveAvailableOnLane(1), this)
            .ConfigureAwait(false);
        if (acquired.PressureChanged)
            _receiveFlowController.ApplyPending();
        return acquired.Count == 0 ? null : new ZLinkApplicationJobQueueLease(this, origin);
    }

    // Spec 08 I1: one receive rotation reserves its permit budget as a count
    // before it claims any record. ZLinkApplicationJobQueueReservation creates
    // a lease only for a claimed record and returns the rest.
    internal int TryReserveBatch(int maximum)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(maximum);
        var acquired = AwaitStateLane(
            _lane.RunAsync(
                static state => state.Queue.ReserveAvailableOnLane(state.Maximum),
                (Queue: this, Maximum: maximum)
            )
        );
        if (acquired.PressureChanged)
            _receiveFlowController.ApplyPending();
        return acquired.Count;
    }

    private (int Count, bool PressureChanged) ReserveAvailableOnLane(int maximum)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_waiters.Count != 0)
            return (0, false);
        return ReserveOnLane(maximum);
    }

    private (int Count, bool PressureChanged) ReserveOnLane(int maximum)
    {
        var count = (int)
            Math.Min(
                (ulong)maximum,
                _capacity.EffectiveMaxQueuedApplicationJobs - PermitsInUseUnderLock()
            );
        if (count == 0)
            return (0, false);
        _reservedSupplyPermits = checked(_reservedSupplyPermits + (ulong)count);
        ObservePeakUnderLock();
        return (count, UpdatePressureStateOnLane());
    }

    private ZLinkApplicationJobQueueReservation CreateReservation(
        int count,
        ZLinkApplicationJobOrigin origin,
        Action<ZLinkApplicationJobQueueLease>? onGranted
    )
    {
        ZLinkApplicationJobQueueLease? held = null;
        if (onGranted is not null)
        {
            held = new ZLinkApplicationJobQueueLease(this, origin);
            onGranted(held);
            count--;
        }
        return new ZLinkApplicationJobQueueReservation(this, origin, held, count);
    }

    internal ZLinkApplicationJobQueueStatus GetStatus()
    {
        return AwaitStateLane(_lane.RunAsync(GetStatusOnLane));
    }

    private ZLinkApplicationJobQueueStatus GetStatusOnLane()
    {
        return new ZLinkApplicationJobQueueStatus(
            _capacity.ConfiguredProfile,
            _capacity.ConfiguredManualMax,
            _capacity.ConfiguredPauseThresholdPercent,
            _capacity.ConfiguredResumeThresholdPercent,
            _capacity.EffectiveProcessorCount,
            _capacity.EffectiveMaxQueuedApplicationJobs,
            _capacity.PausePermitCount,
            _capacity.ResumePermitCount,
            _reservedSupplyPermits,
            _queuedApplicationJobs,
            PermitsInUseUnderLock(),
            _peakPermitsInUse,
            _capacityWaiters,
            _capacityWaitCount,
            _capacityWaitDuration,
            _pressureState,
            CurrentPauseDurationUnderLock()
        );
    }

    internal ZLinkApplicationJobQueuePressureMetrics GetPressureMetrics()
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                return new ZLinkApplicationJobQueuePressureMetrics(
                    _pressureState,
                    _pausedTransitionCount,
                    _runningTransitionCount,
                    CurrentPauseDurationUnderLock(),
                    CumulativePauseDurationUnderLock(),
                    _receiveFlowController.FlowStateConfigFailures
                );
            })
        );
    }

    internal void ResetMetrics()
    {
        AwaitStateLane(_lane.RunAsync(ResetMetricsOnLane));
    }

    private void ResetMetricsOnLane()
    {
        _peakPermitsInUse = PermitsInUseUnderLock();
        _measurementEpoch = unchecked(_measurementEpoch + 1);
        _capacityWaitCount = 0;
        _capacityWaitDuration = TimeSpan.Zero;
        _pausedTransitionCount = 0;
        _runningTransitionCount = 0;
        _cumulativePauseDuration = TimeSpan.Zero;
        _receiveFlowController.ResetMetrics();
        if (_pressureState == ZLinkApplicationJobQueuePressureState.Paused)
            _cumulativePauseStartedTimestamp = _timeProvider.GetTimestamp();
    }

    // Marking and releasing only move a permit between counters; the caller
    // consumes no result. Each joins the lane FIFO before it returns, so every
    // later acquisition and status turn observes it, and the lease state CAS
    // decides between a mark and a release of the same lease.
    internal void MarkQueued(ZLinkApplicationJobQueueLease lease) =>
        _lane.TryPost(
            static state => state.Queue.MarkQueuedOnLane(state.Lease),
            (Queue: this, Lease: lease)
        );

    // Moves one receive batch's reserved permits to queued in a single lane turn.
    // Called before any item in the batch is enqueued or signaled so workers
    // cannot observe those records while their leases are still reserved;
    // TryMarkQueued CAS still guards against double-counting on any interleaving.
    internal void MarkQueuedBatch(List<ZLinkApplicationJobQueueLease> leases)
    {
        var count = leases.Count;
        if (count == 0)
            return;
        if (count == 1)
        {
            MarkQueued(leases[0]);
            return;
        }
        if (
            !_lane.IsOnLane
            && _lane.TryRunSynchronously(
                static state => state.Queue.MarkQueuedBatchOnLane(state.Leases),
                (Queue: this, Leases: leases),
                out _
            )
        )
            return;
        var snapshot = leases.ToArray();
        _lane.TryPost(
            static state => state.Queue.MarkQueuedBatchOnLane(state.Leases),
            (Queue: this, Leases: (IReadOnlyList<ZLinkApplicationJobQueueLease>)snapshot)
        );
    }

    private void MarkQueuedOnLane(ZLinkApplicationJobQueueLease lease)
    {
        if (!lease.TryMarkQueued())
            return;
        _reservedSupplyPermits = checked(_reservedSupplyPermits - 1);
        _queuedApplicationJobs = checked(_queuedApplicationJobs + 1);
    }

    private bool MarkQueuedBatchOnLane(IReadOnlyList<ZLinkApplicationJobQueueLease> leases)
    {
        ulong marked = 0;
        for (var index = 0; index < leases.Count; index++)
            if (leases[index].TryMarkQueued())
                marked++;
        if (marked == 0)
            return false;
        _reservedSupplyPermits = checked(_reservedSupplyPermits - marked);
        _queuedApplicationJobs = checked(_queuedApplicationJobs + marked);
        return true;
    }

    internal void Release(ZLinkApplicationJobQueueLease lease) => _ = ReleaseAsync(lease);

    internal ValueTask ReleaseForHandlerStartAsync(ZLinkApplicationJobQueueLease lease)
    {
        try
        {
            if (
                !_lane.IsOnLane
                && _lane.TryRunSynchronously(
                    static state => state.Queue.ReleaseOnLane(state.Lease),
                    (Queue: this, Lease: lease),
                    out var released
                )
            )
            {
                CompleteRelease(released);
                return ValueTask.CompletedTask;
            }
            return new ValueTask(ReleaseAsync(lease));
        }
        catch (Exception error)
        {
            // Match ReleaseAsync's faulted completion instead of throwing at the
            // call site when the synchronous lane turn fails.
            return ValueTask.FromException(error);
        }
    }

    // The waiter wake and the receive-flow update run after the lane turn,
    // outside it (spec 06 §5).
    private async Task ReleaseAsync(ZLinkApplicationJobQueueLease lease)
    {
        var released = await (
            _lane.IsOnLane
                ? ReleaseAfterCurrentTurnAsync(lease)
                : _lane.RunAsync(
                    static state => state.Queue.ReleaseOnLane(state.Lease),
                    (Queue: this, Lease: lease)
                )
        ).ConfigureAwait(false);
        CompleteRelease(released);
    }

    private async ValueTask<ReleaseResult> ReleaseAfterCurrentTurnAsync(
        ZLinkApplicationJobQueueLease lease
    )
    {
        ReleaseResult released = default;
        await _lane
            .RunAsync(
                (Func<ValueTask>)(
                    () =>
                    {
                        released = ReleaseOnLane(lease);
                        return ValueTask.CompletedTask;
                    }
                )
            )
            .ConfigureAwait(false);
        return released;
    }

    // The single return of a rotation's reserved permits that no claimed
    // record took. Each returned permit may admit the oldest waiter, as a
    // released lease does.
    internal void ReleaseReserved(int count)
    {
        if (count > 0)
            _ = ReleaseReservedAsync(count);
    }

    private async Task ReleaseReservedAsync(int count)
    {
        var released = await _lane
            .RunAsync(
                static state => state.Queue.ReleaseReservedOnLane(state.Count),
                (Queue: this, Count: count)
            )
            .ConfigureAwait(false);
        if (released is not null)
            foreach (var result in released)
                CompleteRelease(result);
    }

    private List<ReleaseResult>? ReleaseReservedOnLane(int count)
    {
        _reservedSupplyPermits = checked(_reservedSupplyPermits - (ulong)count);
        List<ReleaseResult>? results = null;
        ReleaseResult result;
        do
        {
            result = AdmitNextWaiterOnLane();
            if (result.AdmittedWaiter is not null || result.PressureChanged)
                (results ??= []).Add(result);
        } while (result.AdmittedWaiter is not null);
        return results;
    }

    private ReleaseResult ReleaseOnLane(ZLinkApplicationJobQueueLease lease)
    {
        var previous = lease.TryRelease();
        if (previous == ZLinkApplicationJobQueueLease.LeaseState.Released)
            return default;
        if (previous == ZLinkApplicationJobQueueLease.LeaseState.Reserved)
            _reservedSupplyPermits = checked(_reservedSupplyPermits - 1);
        else
            _queuedApplicationJobs = checked(_queuedApplicationJobs - 1);
        return AdmitNextWaiterOnLane();
    }

    private ReleaseResult AdmitNextWaiterOnLane()
    {
        if (_waiters.First is { } node)
        {
            var candidate = node.Value;
            var reserved = ReserveOnLane(candidate.Maximum);
            if (reserved.Count != 0)
            {
                _waiters.RemoveFirst();
                candidate.Node = null;
                candidate.State = WaiterState.Admitted;
                _capacityWaiters = checked(_capacityWaiters - 1);
                RecordCompletedWaitUnderLock(candidate);
                var reservation = CreateReservation(
                    reserved.Count,
                    candidate.Origin,
                    candidate.OnGranted
                );
                return new ReleaseResult(candidate, reservation, reserved.PressureChanged);
            }
        }
        return new ReleaseResult(null, default, UpdatePressureStateOnLane());
    }

    private void CompleteRelease(ReleaseResult released)
    {
        if (released.PressureChanged)
            _receiveFlowController.ApplyPending();
        if (released.AdmittedWaiter is { } waiter)
        {
            waiter.CancellationRegistration.Unregister();
            var reservation = released.Reservation;
            if (!waiter.Receiver.TryDeliver(reservation))
                reservation.Dispose();
        }
    }

    private void CancelWaiter(Waiter waiter)
    {
        var cancelled = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (waiter.State != WaiterState.Waiting)
                    return false;
                waiter.State = WaiterState.Cancelled;
                if (waiter.Node is { } node)
                {
                    _waiters.Remove(node);
                    waiter.Node = null;
                }
                _capacityWaiters = checked(_capacityWaiters - 1);
                RecordCompletedWaitUnderLock(waiter);
                return true;
            })
        );
        if (cancelled)
            waiter.Receiver.EndWait(new OperationCanceledException(waiter.CancellationToken));
    }

    private ulong? UpdateLocalWaitersOnLane(ZLinkApplicationJobOrigin origin, int delta)
    {
        if (origin != ZLinkApplicationJobOrigin.Local)
            return null;
        _localWaiters += delta;
        if (_localWaiters == 0)
            _localBacklogLogged = false;
        if (
            !_localBacklogLogged
            && (ulong)_localWaiters > _capacity.EffectiveMaxQueuedApplicationJobs
        )
        {
            _localBacklogLogged = true;
            return (ulong)_localWaiters;
        }
        return null;
    }

    private void LogLocalBacklog(ulong localWaiters)
    {
        if (_logger is null)
            return;

        _telemetrySubmission.LogDiagnostic(
            _logger,
            LogLevel.Warning,
            default,
            null,
            "zlink.runtime.host.local_job_backlog_exceeded source_kind={source_kind} source_name={source_name} local_waiters={local_waiters} effective_maximum={effective_maximum}",
            [
                "host",
                "zlink.runtime.host",
                localWaiters,
                _capacity.EffectiveMaxQueuedApplicationJobs,
            ],
            _loggerFailureSink?.CaptureUnhandledCallbackReporter()
        );
    }

    private void RecordCompletedWaitUnderLock(Waiter waiter)
    {
        UpdateLocalWaitersOnLane(waiter.Origin, -1);
        if (waiter.MeasurementEpoch != _measurementEpoch)
            return;
        _capacityWaitCount = checked(_capacityWaitCount + 1);
        var elapsed = _timeProvider.GetElapsedTime(
            waiter.StartedTimestamp,
            _timeProvider.GetTimestamp()
        );
        if (elapsed <= TimeSpan.Zero)
            return;
        try
        {
            _capacityWaitDuration += elapsed;
        }
        catch (OverflowException)
        {
            _capacityWaitDuration = TimeSpan.MaxValue;
        }
    }

    private ulong PermitsInUseUnderLock() =>
        checked(_reservedSupplyPermits + _queuedApplicationJobs);

    private void ObservePeakUnderLock()
    {
        _peakPermitsInUse = Math.Max(_peakPermitsInUse, PermitsInUseUnderLock());
    }

    internal ValueTask<IAsyncDisposable> RegisterReceiveFlowSocketAsync(IRouterSocket socket)
    {
        ArgumentNullException.ThrowIfNull(socket);
        return RegisterReceiveFlowSocketAsync(socket, socket.SetReceiveFlowState);
    }

    internal IAsyncDisposable RegisterReceiveFlowSocket(
        object identity,
        Action<ReceiveFlowState> apply
    ) => RegisterReceiveFlowSocketAsync(identity, apply).GetAwaiter().GetResult();

    internal async ValueTask<IAsyncDisposable> RegisterReceiveFlowSocketAsync(
        object identity,
        Action<ReceiveFlowState> apply
    )
    {
        var registration = RegisterReceiveFlowSocketUnapplied(identity, apply);
        return await _receiveFlowController
            .ApplyRegistrationAsync(identity, registration)
            .ConfigureAwait(false);
    }

    internal IAsyncDisposable RegisterReceiveFlowSocketUnapplied(
        object identity,
        Action<ReceiveFlowState> apply
    )
    {
        ArgumentNullException.ThrowIfNull(identity);
        ArgumentNullException.ThrowIfNull(apply);
        return AwaitStateLane(
            _lane.RunAsync(() => _receiveFlowController.Register(identity, apply))
        );
    }

    internal void ApplyReceiveFlowRegistration(object identity, IAsyncDisposable registration) =>
        _receiveFlowController.ApplyRegistration(identity, registration);

    private bool UpdatePressureStateOnLane()
    {
        var permits = PermitsInUseUnderLock();
        var next = _pressureState;
        if (
            _pressureState == ZLinkApplicationJobQueuePressureState.Running
            && permits >= _capacity.PausePermitCount
        )
            next = ZLinkApplicationJobQueuePressureState.Paused;
        else if (
            _pressureState == ZLinkApplicationJobQueuePressureState.Paused
            && permits <= _capacity.ResumePermitCount
        )
            next = ZLinkApplicationJobQueuePressureState.Running;
        if (next == _pressureState)
            return false;

        var now = _timeProvider.GetTimestamp();
        _pressureState = next;
        _pressureTransitionSequence = checked(_pressureTransitionSequence + 1);
        if (next == ZLinkApplicationJobQueuePressureState.Paused)
        {
            _pausedTransitionCount = checked(_pausedTransitionCount + 1);
            _pauseStartedTimestamp = now;
            _cumulativePauseStartedTimestamp = now;
        }
        else
        {
            _runningTransitionCount = checked(_runningTransitionCount + 1);
            AddCumulativePauseUnderLock(ElapsedSince(_cumulativePauseStartedTimestamp, now));
            _pauseStartedTimestamp = 0;
            _cumulativePauseStartedTimestamp = 0;
        }
        _receiveFlowController.Transition(next, _pressureTransitionSequence);
        return true;
    }

    private TimeSpan CurrentPauseDurationUnderLock() =>
        _pressureState == ZLinkApplicationJobQueuePressureState.Paused
            ? ElapsedSince(_pauseStartedTimestamp, _timeProvider.GetTimestamp())
            : TimeSpan.Zero;

    private TimeSpan CumulativePauseDurationUnderLock()
    {
        if (_pressureState != ZLinkApplicationJobQueuePressureState.Paused)
            return _cumulativePauseDuration;
        return AddSaturated(
            _cumulativePauseDuration,
            ElapsedSince(_cumulativePauseStartedTimestamp, _timeProvider.GetTimestamp())
        );
    }

    private TimeSpan ElapsedSince(long startedTimestamp, long nowTimestamp)
    {
        if (nowTimestamp <= startedTimestamp)
            return TimeSpan.Zero;
        return _timeProvider.GetElapsedTime(startedTimestamp, nowTimestamp);
    }

    private void AddCumulativePauseUnderLock(TimeSpan duration) =>
        _cumulativePauseDuration = AddSaturated(_cumulativePauseDuration, duration);

    private static TimeSpan AddSaturated(TimeSpan left, TimeSpan right)
    {
        try
        {
            return left + right;
        }
        catch (OverflowException)
        {
            return TimeSpan.MaxValue;
        }
    }

    public void Dispose()
    {
        var waiters = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_disposed)
                    return Array.Empty<Waiter>();
                _disposed = true;
                _receiveFlowController.BeginClose();
                var waiting = _waiters.ToArray();
                _waiters.Clear();
                foreach (var waiter in waiting)
                {
                    waiter.Node = null;
                    if (waiter.State != WaiterState.Waiting)
                        continue;
                    waiter.State = WaiterState.Cancelled;
                    _capacityWaiters = checked(_capacityWaiters - 1);
                    RecordCompletedWaitUnderLock(waiter);
                }
                return waiting;
            })
        );
        foreach (var waiter in waiters)
        {
            waiter.CancellationRegistration.Unregister();
            waiter.Receiver.EndWait(new ObjectDisposedException(nameof(ZLinkApplicationJobQueue)));
        }
    }

    private sealed class Waiter(
        CancellationToken cancellationToken,
        long startedTimestamp,
        ulong measurementEpoch,
        Action<ZLinkApplicationJobQueueLease>? onGranted,
        ZLinkApplicationJobOrigin origin,
        int maximum,
        IZLinkPermitReceiver receiver
    )
    {
        internal int Maximum { get; } = maximum;
        internal IZLinkPermitReceiver Receiver { get; } = receiver;
        internal ZLinkApplicationJobOrigin Origin { get; } = origin;
        internal CancellationToken CancellationToken { get; } = cancellationToken;
        internal long StartedTimestamp { get; } = startedTimestamp;
        internal ulong MeasurementEpoch { get; } = measurementEpoch;
        internal Action<ZLinkApplicationJobQueueLease>? OnGranted { get; } = onGranted;
        internal LinkedListNode<Waiter>? Node { get; set; }
        internal CancellationTokenRegistration CancellationRegistration { get; set; }
        internal WaiterState State { get; set; }
    }

    private sealed class TaskPermitReceiver()
        : TaskCompletionSource<ZLinkApplicationJobQueueReservation>(
            TaskCreationOptions.RunContinuationsAsynchronously
        ),
            IZLinkPermitReceiver
    {
        public bool TryDeliver(ZLinkApplicationJobQueueReservation reservation) =>
            TrySetResult(reservation);

        public void EndWait(Exception reason)
        {
            if (reason is OperationCanceledException cancelled)
                TrySetCanceled(cancelled.CancellationToken);
            else
                TrySetException(reason);
        }
    }

    private sealed record CancellationRegistrationState(
        ZLinkApplicationJobQueue Owner,
        Waiter Waiter
    );

    private enum WaiterState
    {
        Waiting = 0,
        Admitted = 1,
        Cancelled = 2,
    }

    private readonly record struct AcquireState(
        ZLinkApplicationJobQueue Queue,
        int Maximum,
        CancellationToken CancellationToken,
        Action<ZLinkApplicationJobQueueLease>? OnGranted,
        ZLinkApplicationJobOrigin Origin,
        IZLinkPermitReceiver? Receiver
    );

    private readonly record struct AcquireResult(
        Waiter? Waiter,
        ZLinkApplicationJobQueueReservation Reservation,
        bool PressureChanged,
        ulong? LocalBacklogWarning = null
    );

    private readonly record struct ReleaseResult(
        Waiter? AdmittedWaiter,
        ZLinkApplicationJobQueueReservation Reservation,
        bool PressureChanged
    );
}

/// <summary>
/// Serializes absolute receive-flow updates for the host's supported paired
/// sockets. Its registry state shares the queue gate so permit transitions and
/// the desired socket state have one linearization point; binding calls run
/// only after that gate has been released.
/// </summary>
internal sealed class ZLinkReceiveFlowController
{
    private static readonly AsyncLocal<Entry?> CurrentApplyingEntry = new();
    private readonly ZLinkStateLane _lane = new();
    private readonly Action<Exception>? _failureReporter;
    private readonly Dictionary<object, Entry> _entries = new(ReferenceEqualityComparer.Instance);
    private ZLinkApplicationJobQueuePressureState _state;
    private ulong _sequence;
    private ulong _flowStateConfigFailures;
    private bool _closed;

    internal ZLinkReceiveFlowController(Action<Exception>? failureReporter)
    {
        _failureReporter = failureReporter;
    }

    internal ulong FlowStateConfigFailures
    {
        get => AwaitStateLane(_lane.RunAsync(() => _flowStateConfigFailures));
    }

    internal IAsyncDisposable Register(object identity, Action<ReceiveFlowState> apply)
    {
        Entry entry;
        entry = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                ObjectDisposedException.ThrowIf(_closed, this);
                if (_entries.TryGetValue(identity, out entry!))
                {
                    entry.ReferenceCount = checked(entry.ReferenceCount + 1);
                }
                else
                {
                    entry = new Entry(identity, apply);
                    entry.Pending.Enqueue(new FlowUpdate(_sequence, _state));
                    _entries.Add(identity, entry);
                }
                return entry;
            })
        );

        return new Registration(this, entry);
    }

    internal async ValueTask<IAsyncDisposable> ApplyRegistrationAsync(
        object identity,
        IAsyncDisposable registration
    )
    {
        try
        {
            ApplyRegistration(identity, registration);
            return registration;
        }
        catch
        {
            await registration.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    internal void ApplyRegistration(object identity, IAsyncDisposable registration)
    {
        var entry = ((Registration)registration).Entry;
        Apply(entry, rethrowUnexpected: true);
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                ObjectDisposedException.ThrowIf(
                    _closed
                        || entry.Removed
                        || !_entries.TryGetValue(identity, out var current)
                        || !ReferenceEquals(current, entry),
                    this
                );
            })
        );
    }

    internal void Transition(ZLinkApplicationJobQueuePressureState state, ulong sequence)
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_closed)
                    return;
                if (sequence <= _sequence)
                    throw new InvalidOperationException(
                        "Receive-flow transition sequences must increase monotonically."
                    );
                _state = state;
                _sequence = sequence;
                foreach (var entry in _entries.Values)
                    if (!entry.Removed)
                        entry.Pending.Enqueue(new FlowUpdate(sequence, state));
            })
        );
    }

    internal void ApplyPending()
    {
        var entries = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_closed)
                    return Array.Empty<Entry>();
                return _entries.Values.ToArray();
            })
        );
        foreach (var entry in entries)
            Apply(entry, rethrowUnexpected: false);
    }

    internal void BeginClose()
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_closed)
                    return;
                _closed = true;
                foreach (var entry in _entries.Values)
                {
                    entry.Removed = true;
                    entry.Pending.Clear();
                }
                _entries.Clear();
            })
        );
    }

    internal void ResetMetrics()
    {
        AwaitStateLane(_lane.RunAsync(() => _flowStateConfigFailures = 0));
    }

    private void Apply(Entry entry, bool rethrowUnexpected)
    {
        while (true)
        {
            var preparation = AwaitStateLane(_lane.RunAsync(() => PrepareApply(entry)));
            if (!preparation.ShouldApply)
                return;

            Exception? failure = null;
            var previous = CurrentApplyingEntry.Value;
            CurrentApplyingEntry.Value = entry;
            try
            {
                entry.Apply(ToBindingState(preparation.Update.State));
            }
            catch (Exception error)
            {
                failure = error;
            }
            finally
            {
                CurrentApplyingEntry.Value = previous;
            }

            var expectedCloseRace = AwaitStateLane(
                _lane.RunAsync(() => CompleteApply(entry, preparation.Update, failure))
            );

            if (failure is null || expectedCloseRace)
                continue;
            try
            {
                _failureReporter?.Invoke(failure);
            }
            catch { }
            if (rethrowUnexpected)
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure).Throw();
        }
    }

    internal static ValueTask DisposeRegistrationAsync(IAsyncDisposable? registration) =>
        registration is null ? ValueTask.CompletedTask : registration.DisposeAsync();

    private async ValueTask UnregisterAsync(Entry entry)
    {
        var applying = await _lane
            .RunAsync(() =>
            {
                if (!entry.Removed)
                {
                    entry.ReferenceCount--;
                    if (entry.ReferenceCount > 0)
                        return entry.ApplyCompleted?.Task;
                    entry.Removed = true;
                    entry.Pending.Clear();
                    _entries.Remove(entry.Identity);
                }
                return entry.ApplyCompleted?.Task;
            })
            .ConfigureAwait(false);

        // Wait for an already-started binding call before the socket owner
        // closes the native handle.
        if (applying is not null && !ReferenceEquals(CurrentApplyingEntry.Value, entry))
            await applying.ConfigureAwait(false);
    }

    private ApplyPreparation PrepareApply(Entry entry)
    {
        if (entry.Removed || entry.Pending.Count == 0 || entry.ApplyCompleted is not null)
            return default;
        entry.ApplyCompleted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        return new ApplyPreparation(true, entry.Pending.Peek());
    }

    private bool CompleteApply(Entry entry, FlowUpdate update, Exception? failure)
    {
        if (entry.Pending.Count > 0 && entry.Pending.Peek() == update)
            entry.Pending.Dequeue();
        var expectedCloseRace =
            (entry.Removed || _closed)
            && failure
                is ZlinkConfigException { Result: ZlinkConfigException.ErrorCode.InvalidState };
        if (failure is not null && !expectedCloseRace)
            _flowStateConfigFailures = checked(_flowStateConfigFailures + 1);
        entry.ApplyCompleted!.TrySetResult();
        entry.ApplyCompleted = null;
        return expectedCloseRace;
    }

    private static ReceiveFlowState ToBindingState(ZLinkApplicationJobQueuePressureState state) =>
        state switch
        {
            ZLinkApplicationJobQueuePressureState.Running => ReceiveFlowState.Running,
            ZLinkApplicationJobQueuePressureState.Paused => ReceiveFlowState.Paused,
            _ => throw new ArgumentOutOfRangeException(nameof(state)),
        };

    private sealed class Entry(object identity, Action<ReceiveFlowState> apply)
    {
        internal object Identity { get; } = identity;
        internal Action<ReceiveFlowState> Apply { get; } = apply;
        internal Queue<FlowUpdate> Pending { get; } = new();
        internal int ReferenceCount { get; set; } = 1;
        internal bool Removed { get; set; }
        internal TaskCompletionSource? ApplyCompleted { get; set; }
    }

    private readonly record struct FlowUpdate(
        ulong Sequence,
        ZLinkApplicationJobQueuePressureState State
    );

    private readonly record struct ApplyPreparation(bool ShouldApply, FlowUpdate Update);

    private sealed class Registration : IAsyncDisposable
    {
        private readonly Entry _entry;
        private ZLinkReceiveFlowController? _owner;

        internal Registration(ZLinkReceiveFlowController owner, Entry entry)
        {
            _owner = owner;
            _entry = entry;
        }

        internal Entry Entry => _entry;

        public ValueTask DisposeAsync() =>
            Interlocked.Exchange(ref _owner, null)?.UnregisterAsync(_entry)
            ?? ValueTask.CompletedTask;
    }
}

internal sealed class ZLinkApplicationJobQueueLease : IDisposable
{
    private readonly ZLinkApplicationJobQueue _owner;
    private int _state;

    internal ZLinkApplicationJobOrigin Origin { get; }

    internal ZLinkApplicationJobQueueLease(
        ZLinkApplicationJobQueue owner,
        ZLinkApplicationJobOrigin origin
    )
    {
        _owner = owner;
        Origin = origin;
    }

    internal void MarkQueued()
    {
        // The state is monotonic: a queued/released lease cannot become reserved again.
        if (Volatile.Read(ref _state) == (int)LeaseState.Reserved)
            _owner.MarkQueued(this);
    }

    internal ZLinkApplicationJobQueue Owner => _owner;

    internal bool IsReleased => Volatile.Read(ref _state) == (int)LeaseState.Released;

    internal void BindLifetime(CancellationToken terminal)
    {
        // The operation cancels and disposes this lifetime at its terminal boundary.
        terminal.UnsafeRegister(
            static value => ((ZLinkApplicationJobQueueLease)value!).Dispose(),
            this
        );
    }

    internal ValueTask ReleaseForHandlerStartAsync() => _owner.ReleaseForHandlerStartAsync(this);

    internal bool TryMarkQueued() =>
        Interlocked.CompareExchange(ref _state, (int)LeaseState.Queued, (int)LeaseState.Reserved)
        == (int)LeaseState.Reserved;

    internal LeaseState TryRelease() =>
        (LeaseState)Interlocked.Exchange(ref _state, (int)LeaseState.Released);

    public void Dispose()
    {
        if (!IsReleased)
            _owner.Release(this);
    }

    internal enum LeaseState
    {
        Reserved = 0,
        Queued = 1,
        Released = 2,
    }
}

/// <summary>
/// One receive rotation's permits, reserved on the queue before any record is
/// claimed (spec 08 I1). A lease exists only for a claimed record: the
/// reserved count stays in <see cref="ZLinkApplicationJobQueue"/>'s reserved
/// supply counter, and <see cref="Dispose"/> is the one place that returns the
/// permits no record took. Without a queue, claims carry no lease.
/// </summary>
internal struct ZLinkApplicationJobQueueReservation : IDisposable
{
    private readonly ZLinkApplicationJobQueue? _owner;
    private readonly ZLinkApplicationJobOrigin _origin;
    private ZLinkApplicationJobQueueLease? _held;
    private int _unleased;

    internal ZLinkApplicationJobQueueReservation(
        ZLinkApplicationJobQueue? owner,
        ZLinkApplicationJobOrigin origin,
        ZLinkApplicationJobQueueLease? held,
        int unleased = 0
    )
    {
        _owner = owner;
        _origin = origin;
        _held = held;
        _unleased = unleased;
    }

    internal readonly int Count => (_held is null ? 0 : 1) + _unleased;

    /// <summary>Reserves the queue's available permits up to <paramref name="maximum"/> in all.</summary>
    internal void ReserveAvailable(int maximum) =>
        _unleased += _owner!.TryReserveBatch(Math.Max(0, maximum - Count));

    /// <summary>Takes one reserved permit for a claimed record.</summary>
    internal ZLinkApplicationJobQueueLease? Claim()
    {
        if (Count == 0)
            throw new InvalidOperationException("The reservation has no unclaimed permit.");
        if (_held is { } held)
        {
            _held = null;
            return held;
        }
        _unleased--;
        return _owner is null ? null : new ZLinkApplicationJobQueueLease(_owner, _origin);
    }

    public void Dispose()
    {
        var held = _held;
        var unleased = _unleased;
        _held = null;
        _unleased = 0;
        try
        {
            held?.Dispose();
        }
        finally
        {
            _owner?.ReleaseReserved(unleased);
        }
    }
}

internal sealed class ZLinkApplicationJobQueueRecordOwner : IDisposable
{
    private IDisposable? _payloadOwner;
    private ZLinkApplicationJobQueueLease? _admission;

    internal ZLinkApplicationJobQueueRecordOwner(
        IDisposable? payloadOwner,
        ZLinkApplicationJobQueueLease admission
    )
    {
        _payloadOwner = payloadOwner;
        _admission = admission;
    }

    internal ZLinkApplicationJobQueueLease? Admission => Volatile.Read(ref _admission);

    public void Dispose()
    {
        try
        {
            Interlocked.Exchange(ref _payloadOwner, null)?.Dispose();
        }
        finally
        {
            Interlocked.Exchange(ref _admission, null)?.Dispose();
        }
    }
}

internal static class ZLinkApplicationJobQueueInvocation
{
    private static readonly AsyncLocal<Scope?> Current = new();

    // Handler entry releases the queue permit, but the invocation still owns its turn.
    internal static bool IsActive => Current.Value is not null;

    internal static ZLinkApplicationJobOrigin? CurrentOrigin => Current.Value?.Origin;
    internal static Scope? CurrentScope => Current.Value;

    internal static IDisposable Enter(ZLinkApplicationJobQueueLease lease)
    {
        ArgumentNullException.ThrowIfNull(lease);
        var scope = new Scope(Current.Value, lease);
        Current.Value = scope;
        return scope;
    }

    internal static ValueTask ReleaseForHandlerStartAsync()
    {
        var scope = Current.Value;
        return scope is null
            ? ValueTask.CompletedTask
            : Interlocked.Exchange(ref scope.Lease, null)?.ReleaseForHandlerStartAsync()
                ?? ValueTask.CompletedTask;
    }

    // A mesh mailbox claim may cross exactly one owner-queue admission
    // boundary without another capacity decision. Consuming this marker does
    // not release the host-wide permit; the invocation boundary still returns
    // that permit immediately before the handler's first instruction.
    internal static bool HasTransferableOwnerReservation()
    {
        var scope = Current.Value;
        return scope is not null
            && Volatile.Read(ref scope.Lease) is not null
            && Volatile.Read(ref scope.OwnerReservationTransferred) == 0;
    }

    internal static bool TryTransferOwnerReservation()
    {
        var scope = Current.Value;
        return scope is not null
            && Volatile.Read(ref scope.Lease) is not null
            && Interlocked.CompareExchange(ref scope.OwnerReservationTransferred, 1, 0) == 0;
    }

    internal static async ValueTask EnsureQueuedPermitAsync(CancellationToken cancellationToken)
    {
        var scope = Current.Value;
        if (scope is null)
            return;

        while (true)
        {
            var current = Volatile.Read(ref scope.Lease);
            if (current is not null && !current.IsReleased)
            {
                current.MarkQueued();
                return;
            }

            var acquired = await scope
                .Owner.AcquireAsync(cancellationToken, scope.Origin)
                .ConfigureAwait(false);
            if (Interlocked.CompareExchange(ref scope.Lease, acquired, current) == current)
            {
                acquired.MarkQueued();
                return;
            }

            acquired.Dispose();
        }
    }

    internal sealed class Scope(Scope? previous, ZLinkApplicationJobQueueLease lease) : IDisposable
    {
        private readonly Scope? _previous = previous;
        internal readonly ZLinkApplicationJobQueue Owner = lease.Owner;
        internal readonly ZLinkApplicationJobOrigin Origin = lease.Origin;
        internal ZLinkApplicationJobQueueLease? Lease = lease;
        internal int OwnerReservationTransferred;
        private int _disposed;

        internal void ReleaseDurablePermit() => Interlocked.Exchange(ref Lease, null)?.Dispose();

        internal async ValueTask ReacquireAsync(CancellationToken cancellationToken)
        {
            var previous = Interlocked.Exchange(ref Lease, null);
            previous?.Dispose();
            var acquired = await Owner
                .AcquireAsync(cancellationToken, Origin)
                .ConfigureAwait(false);
            if (Interlocked.CompareExchange(ref Lease, acquired, null) is not null)
            {
                acquired.Dispose();
                throw new InvalidOperationException(
                    "The durable Actor record already owns a permit."
                );
            }
            if (Volatile.Read(ref _disposed) != 0 || cancellationToken.IsCancellationRequested)
            {
                ReleaseDurablePermit();
                throw new OperationCanceledException(cancellationToken);
            }
            acquired.MarkQueued();
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
                return;
            Interlocked.Exchange(ref Lease, null)?.Dispose();
            if (ReferenceEquals(Current.Value, this))
                Current.Value = _previous;
        }
    }
}
