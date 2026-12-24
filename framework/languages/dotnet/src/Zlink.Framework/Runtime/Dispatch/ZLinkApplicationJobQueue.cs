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
    internal const ulong MaximumJobMemoryBytes = 512UL * 1024 * 1024;

    // Core reports 0 when neither the option nor the operating system names a limit.
    internal static ulong ResolveJobMemoryLimit(ulong coreMemoryLimitBytes) =>
        coreMemoryLimitBytes == 0
            ? MaximumJobMemoryBytes
            : Math.Clamp(coreMemoryLimitBytes / 20, 1, MaximumJobMemoryBytes);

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

    /// <summary>
    /// STREAM, PUB/SUB and Classic fanout: PAUSED cannot tell the peer to stop,
    /// so the source also stops receiving by the number of its jobs.
    /// </summary>
    RemoteWithoutPause,
}

/// <summary>
/// Owns the host-wide permit lifecycle. A permit is reserved for a record before
/// it is received and becomes a queued job until its handler starts. The queued
/// jobs decide PAUSED and RUNNING; their memory decides whether to receive.
/// </summary>
internal sealed class ZLinkApplicationJobQueue : IDisposable
{
    private readonly ZLinkStateLane _lane = new();
    private readonly ILogger<ZLinkApplicationJobQueue>? _logger;
    private readonly ZLinkTelemetrySubmission _telemetrySubmission;
    private readonly ZLinkRuntimeErrorSink? _loggerFailureSink;
    private readonly TimeProvider _timeProvider;

    // A source that waits because of the number must not hold back the sources
    // that wait only for memory, so each condition has its own FIFO.
    private readonly LinkedList<Waiter> _waiters = new();
    private readonly ZLinkApplicationJobQueueCapacity _capacity;
    private readonly ulong _jobMemoryLimitBytes;
    private readonly ZLinkReceiveFlowController _receiveFlowController;
    private ulong _reservedSupplyPermits;
    private ulong _queuedApplicationJobs;
    private ulong _permitsWithoutPause;
    private ulong _jobMemoryBytes;
    private ulong _peakPermitsInUse;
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
        ZLinkRuntimeErrorSink? loggerFailureSink = null,
        ulong jobMemoryLimitBytes = ZLinkApplicationJobQueueCapacityResolver.MaximumJobMemoryBytes
    )
    {
        ArgumentOutOfRangeException.ThrowIfZero(jobMemoryLimitBytes);
        if (capacity.EffectiveMaxQueuedApplicationJobs is 0 or > int.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(capacity));
        ZLinkApplicationJobQueueCapacityResolver.ValidatePressureThresholds(
            capacity.ConfiguredPauseThresholdPercent,
            capacity.ConfiguredResumeThresholdPercent
        );
        _capacity = capacity;
        _jobMemoryLimitBytes = jobMemoryLimitBytes;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _logger = logger;
        _loggerFailureSink = loggerFailureSink;
        _telemetrySubmission = telemetrySubmission ?? new ZLinkTelemetrySubmission();
        _receiveFlowController = new ZLinkReceiveFlowController(receiveFlowFailureReporter);
    }

    internal ulong JobMemoryBytes =>
        AwaitStateLane(_lane.RunAsync(static queue => queue._jobMemoryBytes, this));

    /// <summary>
    /// Waits until the source may receive and reserves permits for up to
    /// <paramref name="maximum"/> records of one receive rotation.
    /// </summary>
    internal ValueTask<ZLinkApplicationJobQueueReservation> AcquireBatchAsync(
        int maximum,
        CancellationToken cancellationToken,
        ZLinkApplicationJobOrigin origin
    )
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maximum);
        // Queue-turn exceptions keep their synchronous delivery.
        return ReserveAsync(AcquireAsync(new(origin, maximum), cancellationToken), this, origin);

        static async ValueTask<ZLinkApplicationJobQueueReservation> ReserveAsync(
            ValueTask<Grant> pending,
            ZLinkApplicationJobQueue queue,
            ZLinkApplicationJobOrigin origin
        ) => new(queue, origin, (await pending.ConfigureAwait(false)).Count);
    }

    /// <summary>
    /// Waits for job memory and returns the permit of a job that this host
    /// already holds. Its size is known, so the grant already counts it as queued.
    /// </summary>
    internal ValueTask<ZLinkApplicationJobQueueLease> AcquireQueuedAsync(
        long payloadBytes,
        CancellationToken cancellationToken,
        ZLinkApplicationJobOrigin origin,
        bool alreadyResident = false
    )
    {
        var request = new Request(origin, 1, payloadBytes, AlreadyResident: alreadyResident);
        return TakeAsync(AcquireAsync(request, cancellationToken));

        static async ValueTask<ZLinkApplicationJobQueueLease> TakeAsync(ValueTask<Grant> pending) =>
            (await pending.ConfigureAwait(false)).Job!;
    }

    internal async Task AcquireAndPostAsync(
        long payloadBytes,
        CancellationToken cancellationToken,
        ZLinkStateLane destination,
        Action<ZLinkApplicationJobQueueLease> publish,
        ZLinkApplicationJobOrigin origin,
        CancellationToken lifetime
    )
    {
        ValueTask publication = default;
        var request = new Request(
            origin,
            1,
            payloadBytes,
            granted =>
            {
                granted.BindLifetime(lifetime);
                // Only enqueue on the grant's turn. The consumer runs on the
                // destination lane, in the order of the queue's grants.
                publication = destination.RunAsync(
                    (Func<ValueTask>)(
                        () =>
                        {
                            publish(granted);
                            return ValueTask.CompletedTask;
                        }
                    )
                );
            }
        );
        var admission = (await AcquireAsync(request, cancellationToken).ConfigureAwait(false)).Job;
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

    private ValueTask<Grant> AcquireAsync(Request request, CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
            return ValueTask.FromCanceled<Grant>(cancellationToken);

        var state = new AcquireState(this, request, cancellationToken);
        AcquireResult acquired;
        if (!_lane.TryRunSynchronously(AcquireOnLane, state, out acquired))
            acquired = AwaitStateLane(_lane.RunAsync(AcquireOnLane, state));

        if (acquired.LocalBacklogWarning is { } localWaiters)
            LogLocalBacklog(localWaiters);
        if (acquired.PressureChanged)
            _receiveFlowController.ApplyPending();
        if (acquired.Waiter is not { } waiter)
            return ValueTask.FromResult(acquired.Grant);

        if (cancellationToken.CanBeCanceled)
        {
            var registration = cancellationToken.UnsafeRegister(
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
                        state.Waiter.CancellationRegistration = state.Registration;
                        if (state.Waiter.State != WaiterState.Waiting)
                            state.Registration.Dispose();
                        return true;
                    },
                    (Waiter: waiter, Registration: registration)
                )
            );
        }

        return new ValueTask<Grant>(waiter.Completion.Task);
    }

    private static AcquireResult AcquireOnLane(AcquireState state)
    {
        var queue = state.Queue;
        ObjectDisposedException.ThrowIf(queue._disposed, queue);
        var granted = queue.GrantOnLane(state.Request);
        if (granted.Count != 0)
            return new AcquireResult(null, granted, queue.UpdatePressureStateOnLane());
        var waiter = new Waiter(
            state.Request,
            state.CancellationToken,
            queue._timeProvider.GetTimestamp(),
            queue._measurementEpoch
        );
        waiter.Node = queue._waiters.AddLast(waiter);
        return new AcquireResult(
            waiter,
            default,
            false,
            queue.UpdateLocalWaitersOnLane(state.Request.Origin, 1)
        );
    }

    // Spec 08 I1: one receive rotation reserves its permit budget as a count
    // before it claims any record. ZLinkApplicationJobQueueReservation creates
    // a lease only for a claimed record and returns the rest.
    internal int TryReserveBatch(int maximum, ZLinkApplicationJobOrigin origin)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(maximum);
        var state = (Queue: this, Maximum: maximum, Origin: origin);
        if (_lane.TryRunSynchronously(Reserve, state, out var count))
            return count;
        return AwaitStateLane(_lane.RunAsync(Reserve, state));

        static int Reserve((ZLinkApplicationJobQueue Queue, int Maximum, ZLinkApplicationJobOrigin Origin) state)
        {
            ObjectDisposedException.ThrowIf(state.Queue._disposed, state.Queue);
            return state.Queue.GrantOnLane(new(state.Origin, state.Maximum)).Count;
        }
    }

    // The one decision whether to receive, and how much (spec 04 §3). Every turn
    // that makes room grants it to the waiters before it ends, so room seen here
    // is room that no earlier waiter of the same condition could use.
    private int RoomOnLane(bool limitedByCount, int maximum)
    {
        if (_jobMemoryBytes >= _jobMemoryLimitBytes)
            return 0;
        // A record that is not received yet takes at least the fixed part of a job.
        const ulong job = ZLinkApplicationJobQueueLease.FixedMemoryBytes;
        var room = (_jobMemoryLimitBytes - _jobMemoryBytes + job - 1) / job;
        if (limitedByCount)
        {
            var limit = _capacity.EffectiveMaxQueuedApplicationJobs;
            room = Math.Min(room, limit - Math.Min(limit, _permitsWithoutPause));
        }
        return (int)Math.Min(room, (ulong)maximum);
    }

    private Grant GrantOnLane(in Request request)
    {
        var count = request.AlreadyResident
            ? 1
            : RoomOnLane(request.LimitedByCount, request.Maximum);
        if (count == 0)
            return default;
        if (request.Origin == ZLinkApplicationJobOrigin.RemoteWithoutPause)
            _permitsWithoutPause = checked(_permitsWithoutPause + (ulong)count);
        ZLinkApplicationJobQueueLease? job = null;
        if (request.PayloadBytes is { } payloadBytes)
        {
            job = new ZLinkApplicationJobQueueLease(this, request.Origin, payloadBytes);
            job.TryMarkQueued();
            CountQueuedOnLane(job);
        }
        else
            _reservedSupplyPermits = checked(_reservedSupplyPermits + (ulong)count);
        ObservePeakUnderLock();
        if (job is not null)
            request.OnGranted?.Invoke(job);
        return new Grant(count, job);
    }

    private void CountQueuedOnLane(ZLinkApplicationJobQueueLease job)
    {
        _queuedApplicationJobs = checked(_queuedApplicationJobs + 1);
        _jobMemoryBytes = checked(_jobMemoryBytes + job.MemoryBytes);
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
            (ulong)_waiters.Count,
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
    internal void MarkQueued(ZLinkApplicationJobQueueLease lease)
    {
        if (
            !_lane.IsOnLane
            && _lane.TryRunSynchronously(
                static state => state.Queue.MarkQueuedOnLane(state.Lease),
                (Queue: this, Lease: lease),
                out var pressureChanged
            )
        )
        {
            if (pressureChanged)
                _receiveFlowController.ApplyPending();
            return;
        }
        _lane.TryPost(
            static state =>
                state.Queue.ApplyPendingAfterTurn(state.Queue.MarkQueuedOnLane(state.Lease)),
            (Queue: this, Lease: lease)
        );
    }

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
                out var pressureChanged
            )
        )
        {
            if (pressureChanged)
                _receiveFlowController.ApplyPending();
            return;
        }
        var snapshot = leases.ToArray();
        _lane.TryPost(
            static state =>
                state.Queue.ApplyPendingAfterTurn(state.Queue.MarkQueuedBatchOnLane(state.Leases)),
            (Queue: this, Leases: (IReadOnlyList<ZLinkApplicationJobQueueLease>)snapshot)
        );
    }

    // Nobody waits for a posted turn, so the pool tells the sockets after it.
    private void ApplyPendingAfterTurn(bool pressureChanged)
    {
        if (pressureChanged)
            ThreadPool.UnsafeQueueUserWorkItem(
                static controller => controller.ApplyPending(),
                _receiveFlowController,
                preferLocal: false
            );
    }

    private bool MarkQueuedOnLane(ZLinkApplicationJobQueueLease lease)
    {
        if (!TryMoveToQueuedOnLane(lease))
            return false;
        return UpdatePressureStateOnLane();
    }

    private bool MarkQueuedBatchOnLane(IReadOnlyList<ZLinkApplicationJobQueueLease> leases)
    {
        for (var index = 0; index < leases.Count; index++)
            TryMoveToQueuedOnLane(leases[index]);
        return UpdatePressureStateOnLane();
    }

    private bool TryMoveToQueuedOnLane(ZLinkApplicationJobQueueLease lease)
    {
        if (!lease.TryMarkQueued())
            return false;
        _reservedSupplyPermits = checked(_reservedSupplyPermits - 1);
        CountQueuedOnLane(lease);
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
    // record took. It makes room for waiters, as a released lease does.
    internal void ReleaseReserved(int count, ZLinkApplicationJobOrigin origin)
    {
        if (count > 0)
            _ = ReleaseReservedAsync(count, origin);
    }

    private async Task ReleaseReservedAsync(int count, ZLinkApplicationJobOrigin origin) =>
        CompleteRelease(
            await _lane
                .RunAsync(
                    static state => state.Queue.ReleaseReservedOnLane(state.Count, state.Origin),
                    (Queue: this, Count: (ulong)count, Origin: origin)
                )
                .ConfigureAwait(false)
        );

    private ReleaseResult ReleaseReservedOnLane(ulong count, ZLinkApplicationJobOrigin origin)
    {
        _reservedSupplyPermits = checked(_reservedSupplyPermits - count);
        return FinishReleaseOnLane(count, origin);
    }

    private ReleaseResult ReleaseOnLane(ZLinkApplicationJobQueueLease lease)
    {
        var previous = lease.TryRelease();
        if ((previous & ZLinkApplicationJobQueueLease.LeaseState.Released) != 0)
            return default;
        if (previous == ZLinkApplicationJobQueueLease.LeaseState.Reserved)
            _reservedSupplyPermits = checked(_reservedSupplyPermits - 1);
        else
        {
            _queuedApplicationJobs = checked(_queuedApplicationJobs - 1);
            _jobMemoryBytes = checked(_jobMemoryBytes - lease.MemoryBytes);
        }
        return FinishReleaseOnLane(1, lease.Origin);
    }

    private ReleaseResult FinishReleaseOnLane(ulong count, ZLinkApplicationJobOrigin origin)
    {
        if (origin == ZLinkApplicationJobOrigin.RemoteWithoutPause)
            _permitsWithoutPause = checked(_permitsWithoutPause - count);
        List<Waiter>? granted = null;
        while (GrantOldestWaiterOnLane() is { } waiter)
            (granted ??= []).Add(waiter);
        // The grants above belong to the same turn, so it changes the state at most once.
        return new ReleaseResult(granted, UpdatePressureStateOnLane());
    }

    private Waiter? GrantOldestWaiterOnLane()
    {
        for (var node = _waiters.First; node is not null; node = node.Next)
        {
            if (TryGrantOnLane(node.Value))
                return node.Value;
        }
        return null;
    }

    private bool TryGrantOnLane(Waiter? waiter)
    {
        if (waiter is null)
            return false;
        waiter.Grant = GrantOnLane(waiter.Request);
        if (waiter.Grant.Count == 0)
            return false;
        EndWaitOnLane(waiter, WaiterState.Admitted);
        return true;
    }

    private void EndWaitOnLane(Waiter waiter, WaiterState state)
    {
        waiter.State = state;
        waiter.Node!.List!.Remove(waiter.Node);
        waiter.Node = null;
        RecordCompletedWaitUnderLock(waiter);
    }

    private void CompleteRelease(ReleaseResult released)
    {
        if (released.PressureChanged)
            _receiveFlowController.ApplyPending();
        if (released.Granted is not { } waiters)
            return;
        foreach (var waiter in waiters)
        {
            waiter.CancellationRegistration.Dispose();
            waiter.Completion.TrySetResult(waiter.Grant);
        }
    }

    private void CancelWaiter(Waiter waiter)
    {
        var cancelled = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (waiter.State != WaiterState.Waiting)
                    return false;
                EndWaitOnLane(waiter, WaiterState.Cancelled);
                return true;
            })
        );
        if (cancelled)
            waiter.Completion.TrySetCanceled(waiter.CancellationToken);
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
        UpdateLocalWaitersOnLane(waiter.Request.Origin, -1);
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
        var jobs = _queuedApplicationJobs;
        var next = _pressureState;
        if (
            _pressureState == ZLinkApplicationJobQueuePressureState.Running
            && jobs >= _capacity.PausePermitCount
        )
            next = ZLinkApplicationJobQueuePressureState.Paused;
        else if (
            _pressureState == ZLinkApplicationJobQueuePressureState.Paused
            && jobs <= _capacity.ResumePermitCount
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
                foreach (var waiter in waiting)
                    EndWaitOnLane(waiter, WaiterState.Cancelled);
                return waiting;
            })
        );
        foreach (var waiter in waiters)
        {
            waiter.CancellationRegistration.Dispose();
            waiter.Completion.TrySetException(
                new ObjectDisposedException(nameof(ZLinkApplicationJobQueue))
            );
        }
    }

    /// <summary>
    /// What a caller waits for: permits for records it has not received yet, or
    /// the permit of one held job, whose payload size it gives.
    /// </summary>
    private readonly record struct Request(
        ZLinkApplicationJobOrigin Origin,
        int Maximum,
        long? PayloadBytes = null,
        Action<ZLinkApplicationJobQueueLease>? OnGranted = null,
        bool AlreadyResident = false
    )
    {
        // Not reading is how this source tells its peer to stop. A held job reads nothing.
        internal bool LimitedByCount =>
            Origin == ZLinkApplicationJobOrigin.RemoteWithoutPause && PayloadBytes is null;
    }

    private readonly record struct Grant(int Count, ZLinkApplicationJobQueueLease? Job);

    private sealed class Waiter(
        Request request,
        CancellationToken cancellationToken,
        long startedTimestamp,
        ulong measurementEpoch
    )
    {
        internal Request Request { get; } = request;
        internal CancellationToken CancellationToken { get; } = cancellationToken;
        internal long StartedTimestamp { get; } = startedTimestamp;
        internal ulong MeasurementEpoch { get; } = measurementEpoch;
        internal TaskCompletionSource<Grant> Completion { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal Grant Grant { get; set; }
        internal LinkedListNode<Waiter>? Node { get; set; }
        internal CancellationTokenRegistration CancellationRegistration { get; set; }
        internal WaiterState State { get; set; }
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
        Request Request,
        CancellationToken CancellationToken
    );

    private readonly record struct AcquireResult(
        Waiter? Waiter,
        Grant Grant,
        bool PressureChanged,
        ulong? LocalBacklogWarning = null
    );

    private readonly record struct ReleaseResult(List<Waiter>? Granted, bool PressureChanged);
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
    internal const ulong FixedMemoryBytes = 4096;
    private const int OriginShift = 2;

    private readonly ZLinkApplicationJobQueue _owner;
    private readonly uint _payloadBytes;

    // The state flags with the origin above them. Sharing one word keeps a lease,
    // which every record allocates, at the size it had without the payload size.
    private int _stateAndOrigin;

    internal ZLinkApplicationJobQueueLease(
        ZLinkApplicationJobQueue owner,
        ZLinkApplicationJobOrigin origin,
        long payloadBytes
    )
    {
        _owner = owner;
        _payloadBytes = (uint)Math.Clamp(payloadBytes, 0, uint.MaxValue);
        _stateAndOrigin = (int)origin << OriginShift;
    }

    internal ZLinkApplicationJobOrigin Origin =>
        (ZLinkApplicationJobOrigin)(Volatile.Read(ref _stateAndOrigin) >> OriginShift);

    internal long PayloadBytes => _payloadBytes;

    /// <summary>The job memory this record takes while it waits for its handler (spec 04 §3).</summary>
    internal ulong MemoryBytes => FixedMemoryBytes + 2UL * _payloadBytes;

    private LeaseState State =>
        (LeaseState)(Volatile.Read(ref _stateAndOrigin) & ((1 << OriginShift) - 1));

    internal void MarkQueued()
    {
        // The state is monotonic: a queued/released lease cannot become reserved again.
        if (State == LeaseState.Reserved)
            _owner.MarkQueued(this);
    }

    internal ZLinkApplicationJobQueue Owner => _owner;

    internal bool IsReleased => (State & LeaseState.Released) != 0;

    internal void BindLifetime(CancellationToken terminal)
    {
        // The operation cancels and disposes this lifetime at its terminal boundary.
        terminal.UnsafeRegister(
            static value => ((ZLinkApplicationJobQueueLease)value!).Dispose(),
            this
        );
    }

    internal ValueTask ReleaseForHandlerStartAsync() => _owner.ReleaseForHandlerStartAsync(this);

    internal bool TryMarkQueued()
    {
        var reserved = (int)Origin << OriginShift;
        return Interlocked.CompareExchange(
                ref _stateAndOrigin,
                reserved | (int)LeaseState.Queued,
                reserved
            ) == reserved;
    }

    /// <summary>Releases the lease and returns the state it had before.</summary>
    internal LeaseState TryRelease() =>
        (LeaseState)(
            Interlocked.Or(ref _stateAndOrigin, (int)LeaseState.Released) & ((1 << OriginShift) - 1)
        );

    public void Dispose()
    {
        if (!IsReleased)
            _owner.Release(this);
    }

    [Flags]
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

    internal ZLinkApplicationJobQueueReservation(
        ZLinkApplicationJobQueue? owner,
        ZLinkApplicationJobOrigin origin,
        int count
    )
    {
        _owner = owner;
        _origin = origin;
        Count = count;
    }

    internal int Count { get; private set; }

    /// <summary>Reserves the queue's available permits up to <paramref name="maximum"/> in all.</summary>
    internal void ReserveAvailable(int maximum) =>
        Count += _owner!.TryReserveBatch(Math.Max(0, maximum - Count), _origin);

    /// <summary>Takes one reserved permit for a claimed record of the given size.</summary>
    internal ZLinkApplicationJobQueueLease? Claim(long payloadBytes)
    {
        if (Count == 0)
            throw new InvalidOperationException("The reservation has no unclaimed permit.");
        Count--;
        return _owner is null
            ? null
            : new ZLinkApplicationJobQueueLease(_owner, _origin, payloadBytes);
    }

    /// <summary>Hands the unclaimed permits to the caller, who reserves or returns them.</summary>
    internal int Detach()
    {
        var count = Count;
        Count = 0;
        return count;
    }

    public void Dispose() => _owner?.ReleaseReserved(Detach(), _origin);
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
                .Owner.AcquireQueuedAsync(scope.PayloadBytes, cancellationToken, scope.Origin, alreadyResident: true)
                .ConfigureAwait(false);
            if (Interlocked.CompareExchange(ref scope.Lease, acquired, current) == current)
                return;

            acquired.Dispose();
        }
    }

    internal sealed class Scope(Scope? previous, ZLinkApplicationJobQueueLease lease) : IDisposable
    {
        private readonly Scope? _previous = previous;
        internal readonly ZLinkApplicationJobQueue Owner = lease.Owner;
        internal readonly ZLinkApplicationJobOrigin Origin = lease.Origin;
        internal readonly long PayloadBytes = lease.PayloadBytes;
        internal ZLinkApplicationJobQueueLease? Lease = lease;
        internal int OwnerReservationTransferred;
        private int _disposed;

        internal void ReleaseDurablePermit() => Interlocked.Exchange(ref Lease, null)?.Dispose();

        internal async ValueTask ReacquireAsync(CancellationToken cancellationToken)
        {
            var previous = Interlocked.Exchange(ref Lease, null);
            previous?.Dispose();
            var acquired = await Owner
                .AcquireQueuedAsync(PayloadBytes, cancellationToken, Origin, alreadyResident: true)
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
