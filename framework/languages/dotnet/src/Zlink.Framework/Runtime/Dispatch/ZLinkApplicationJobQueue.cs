using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Channels;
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

internal enum ZLinkApplicationJobOrigin : byte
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
/// Owns the host-wide permit lifecycle. A source takes permits before it receives,
/// and a received record keeps its permit as a queued job until its handler starts.
/// The number of queued jobs decides PAUSED and RUNNING; their memory decides
/// whether to receive (spec 04 §3, §6).
/// </summary>
internal sealed class ZLinkApplicationJobQueue : IDisposable, IZLinkClientServerReplyMemory
{
    private readonly ZLinkStateLane _lane = new();
    private readonly ILogger<ZLinkApplicationJobQueue>? _logger;
    private readonly ZLinkTelemetrySubmission _telemetrySubmission;
    private readonly ZLinkRuntimeErrorSink? _loggerFailureSink;
    private readonly TimeProvider _timeProvider;

    // One order for the host. A waiter that has no room keeps its place and holds
    // back nobody behind it. Every turn grants all waiters that have room before it
    // ends, so room that a new request finds is room that no waiter could use.
    private readonly LinkedList<Waiter> _waiters = new();
    private readonly ZLinkApplicationJobQueueCapacity _capacity;
    private readonly ulong _jobMemoryLimitBytes;
    private readonly ZLinkReceiveFlowController _receiveFlowController;

    // _queuedState packs queuedApplicationJobs (lower 24 bits) and jobMemoryBytes / 2 (upper 40 bits).
    // Even though queue limit options accept up to int.MaxValue, each job charges at least
    // FixedMemoryBytes (4,096 B) and MaximumJobMemoryBytes caps admission at 512 MiB (~131,072 jobs),
    // which is well within the 24-bit (~16.77M) count field.
    // Charge is always even (4096 + 2 * payloadBytes), so 40-bit half-bytes covers up to ~2 TiB.
    internal const int QueuedCountBits = 24;
    internal const long QueuedCountMask = (1L << QueuedCountBits) - 1L;

    // _unpausableSplit packs reservedSupplyPermits (upper 32 bits) and queuedJobsWithoutPause (lower 32 bits).
    // Only sources without PAUSED count the permits they hold ahead of a receive.
    private const long UnpausableReservedUnit = 1L << 32;
    private const long UnpausableQueuedMask = 0xFFFF_FFFFL;

    private long _queuedState;
    private long _unpausableSplit;
    private long _replyMemoryBytes;
    private int _hasWaiters;

    // Dekker flag: 1 whenever _disposed || _waiters.Count > 0 || _pressureState == Paused.
    // Updated via UpdateSlowReleaseFlagOnLane() when lowering to 0; published with Interlocked.Exchange(..., 1)
    // before re-reading atomic counters when raising to 1.
    private int _slowReleaseRequired;
    private int _replyReleaseScheduled;
    private long _releaseSlowPathCount;
    private ulong _peakPermitsInUse;
    private long _localWaiters;
    private bool _localBacklogLogged;
    private ulong _capacityWaitCount;
    private TimeSpan _capacityWaitDuration;
    private ulong _measurementEpoch;
    private ZLinkApplicationJobQueuePressureState _pressureState;
    private ulong _pausedTransitionCount;
    private ulong _runningTransitionCount;
    private long _pauseStartedTimestamp;
    private long _cumulativePauseStartedTimestamp;
    private TimeSpan _cumulativePauseDuration;
    private bool _disposed;

    // Jobs whose operation had ended when a turn granted them. The flow of that turn
    // returns them right after it.
    private List<ZLinkApplicationJobQueueLease>? _endedInTurn;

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

    internal ulong JobMemoryLimitBytes => _jobMemoryLimitBytes;

    internal ulong JobMemoryBytes =>
        AwaitStateLane(_lane.RunAsync(static queue => queue.TotalJobMemoryBytesOnLane(), this));

    internal long ReleaseSlowPathCount => Volatile.Read(ref _releaseSlowPathCount);

    internal Action? OnBeforeMarkQueuedTransitionForTesting { get; set; }

    internal Action? OnAfterMarkQueuedTransitionForTesting { get; set; }

    internal Action? OnBetweenSubtractQueuedStepsForTesting { get; set; }

    private static long QueuedStateDelta(ulong memoryBytes)
    {
        System.Diagnostics.Debug.Assert(
            (memoryBytes & 1UL) == 0,
            "Job memory charge must be even."
        );
        return (long)((memoryBytes >> 1) << QueuedCountBits) + 1L;
    }

    private ulong QueuedApplicationJobsSnapshot() =>
        (ulong)(Volatile.Read(ref _queuedState) & QueuedCountMask);

    private ulong JobMemoryBytesSnapshot() =>
        ((ulong)Volatile.Read(ref _queuedState) >> QueuedCountBits) << 1;

    private ulong ReservedSupplyPermitsSnapshot() =>
        (ulong)Volatile.Read(ref _unpausableSplit) >> 32;

    private void AddReserved(ulong count)
    {
        if (count == 0)
            return;
        Interlocked.Add(ref _unpausableSplit, checked((long)count) * UnpausableReservedUnit);
    }

    private void SubtractReserved(ulong count)
    {
        if (count == 0)
            return;
        var after = Interlocked.Add(
            ref _unpausableSplit,
            -checked((long)count) * UnpausableReservedUnit
        );
        System.Diagnostics.Debug.Assert(after >= 0, "Reserved supply permits dropped below zero.");
    }

    private void AddQueued(ZLinkApplicationJobOrigin origin, ulong memoryBytes)
    {
        if (origin == ZLinkApplicationJobOrigin.RemoteWithoutPause)
            Interlocked.Add(ref _unpausableSplit, 1L);
        Interlocked.Add(ref _queuedState, QueuedStateDelta(memoryBytes));
    }

    private void SubtractQueued(ZLinkApplicationJobOrigin origin, ulong memoryBytes)
    {
        // Decrement _queuedState before freeing the unpausable slot in _unpausableSplit so a
        // concurrent lane turn that reserves the newly freed slot cannot observe both the new
        // reservation and the outgoing queued job in ObservePeakOnLane().
        var stateAfter = Interlocked.Add(ref _queuedState, -QueuedStateDelta(memoryBytes));
        System.Diagnostics.Debug.Assert(
            stateAfter >= 0 && (stateAfter & QueuedCountMask) != QueuedCountMask,
            "Queued application jobs or job memory dropped below zero."
        );
        if (origin == ZLinkApplicationJobOrigin.RemoteWithoutPause)
        {
            OnBetweenSubtractQueuedStepsForTesting?.Invoke();
            var splitAfter = Interlocked.Add(ref _unpausableSplit, -1L);
            System.Diagnostics.Debug.Assert(
                (splitAfter & UnpausableQueuedMask) != UnpausableQueuedMask,
                "Queued unpausable jobs dropped below zero."
            );
        }
    }

    private void UpdateSlowReleaseFlagOnLane() =>
        Volatile.Write(
            ref _slowReleaseRequired,
            (
                _disposed
                || _waiters.Count > 0
                || _pressureState == ZLinkApplicationJobQueuePressureState.Paused
            )
                ? 1
                : 0
        );

    public void AddReplyMemory(long payloadBytes)
    {
        var bytes = checked(
            (long)ZLinkApplicationJobQueueLease.MemoryBytesForPayload(payloadBytes)
        );
        Interlocked.Add(ref _replyMemoryBytes, bytes);
    }

    public void ReleaseReplyMemory(long payloadBytes)
    {
        var bytes = checked(
            (long)ZLinkApplicationJobQueueLease.MemoryBytesForPayload(payloadBytes)
        );
        var after = Interlocked.Add(ref _replyMemoryBytes, -bytes);
        System.Diagnostics.Debug.Assert(after >= 0, "Waiting reply memory dropped below zero.");
        if (Volatile.Read(ref _hasWaiters) != 0 && (ulong)Math.Max(0, after) < _jobMemoryLimitBytes)
            ScheduleReplyMemoryWake();
    }

    private void ScheduleReplyMemoryWake()
    {
        if (Interlocked.CompareExchange(ref _replyReleaseScheduled, 1, 0) != 0)
            return;
        ThreadPool.UnsafeQueueUserWorkItem(
            static queue => queue.DrainReplyMemoryWake(),
            this,
            preferLocal: false
        );
    }

    private void DrainReplyMemoryWake()
    {
        Interlocked.Exchange(ref _replyReleaseScheduled, 0);
        var released = RunTurn(
            static queue => queue._disposed ? default : queue.FinishReleaseOnLane(),
            this
        );
        CompleteRelease(released);
    }

    private ulong TotalJobMemoryBytesOnLane()
    {
        var job = JobMemoryBytesSnapshot();
        var reply = (ulong)Math.Max(0, Volatile.Read(ref _replyMemoryBytes));
        return reply >= ulong.MaxValue - job ? ulong.MaxValue : job + reply;
    }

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
    /// Waits for job memory and counts the job that a call on this host makes.
    /// </summary>
    internal ValueTask<ZLinkApplicationJobQueueLease> AcquireLocalAsync(
        long payloadBytes,
        CancellationToken cancellationToken
    )
    {
        return TakeAsync(AcquireAsync(Request.Local(payloadBytes), cancellationToken));

        static async ValueTask<ZLinkApplicationJobQueueLease> TakeAsync(ValueTask<Grant> pending) =>
            (await pending.ConfigureAwait(false)).Job!;
    }

    /// <summary>
    /// Counts a job whose payload this host already holds. Refusing it would free no
    /// memory, so it never waits and may pass the limits.
    /// </summary>
    internal ZLinkApplicationJobQueueLease CountHeld(
        ZLinkApplicationJobOrigin origin,
        long payloadBytes
    )
    {
        var (job, pressureChanged) = RunTurn(
            static state =>
            {
                ObjectDisposedException.ThrowIf(state.Queue._disposed, state.Queue);
                var job = state.Queue.CountQueuedOnLane(state.Origin, state.PayloadBytes);
                return (job, state.Queue.UpdatePressureStateOnLane());
            },
            (Queue: this, Origin: origin, PayloadBytes: payloadBytes)
        );
        if (pressureChanged)
            _receiveFlowController.ApplyCurrent();
        return job;
    }

    // The flow that runs the turn also acts on its result: it wakes the granted
    // waiters and tells the sockets. Turns are short and wait for nothing.
    private TResult RunTurn<TState, TResult>(Func<TState, TResult> work, TState state) =>
        _lane.TryRunSynchronously(work, state, out var result)
            ? result
            : AwaitStateLane(_lane.RunAsync(work, state));

    /// <summary>Waits as <see cref="AcquireLocalAsync"/> does and posts the job in the order of the grants.</summary>
    internal async Task AcquireAndPostAsync(
        long payloadBytes,
        CancellationToken cancellationToken,
        ZLinkStateLane destination,
        Action<ZLinkApplicationJobQueueLease> publish,
        CancellationToken lifetime
    )
    {
        ValueTask publication = default;
        var request = Request.Local(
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

        var acquired = RunTurn(AcquireOnLane, new AcquireState(this, request, cancellationToken));
        if (acquired.LocalBacklogWarning is { } localWaiters)
            LogLocalBacklog(localWaiters);
        if (acquired.PressureChanged)
            _receiveFlowController.ApplyCurrent();
        ReleaseEnded(acquired.Ended);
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
            var waiting = AwaitStateLane(
                _lane.RunAsync(
                    static state =>
                    {
                        if (state.Waiter.State != WaiterState.Waiting)
                            return false;
                        state.Waiter.CancellationRegistration = state.Registration;
                        return true;
                    },
                    (Waiter: waiter, Registration: registration)
                )
            );
            // Like every registration of this queue, it is disposed outside the turns.
            if (!waiting)
                registration.Dispose();
        }

        return new ValueTask<Grant>(waiter.Completion.Task);
    }

    private static AcquireResult AcquireOnLane(AcquireState state)
    {
        var queue = state.Queue;
        ObjectDisposedException.ThrowIf(queue._disposed, queue);
        var granted = queue.GrantOnLane(state.Request);
        if (granted.Count != 0)
            return new AcquireResult(
                null,
                granted,
                queue.UpdatePressureStateOnLane(),
                Ended: queue.TakeEndedOnLane()
            );
        var waiter = new Waiter(
            state.Request,
            state.CancellationToken,
            queue._timeProvider.GetTimestamp(),
            queue._measurementEpoch
        );
        waiter.Node = queue._waiters.AddLast(waiter);
        // Publish waiter presence and slow-release flag (full fence) before re-checking
        // room so a concurrent fast-path Release or ReleaseReplyMemory cannot miss this waiter.
        Volatile.Write(ref queue._hasWaiters, 1);
        Interlocked.Exchange(ref queue._slowReleaseRequired, 1);
        if (queue._waiters.Count == 1)
        {
            var rechecked = queue.GrantOnLane(state.Request);
            if (rechecked.Count != 0)
            {
                waiter.Node.List!.Remove(waiter.Node);
                waiter.Node = null;
                waiter.State = WaiterState.Admitted;
                Volatile.Write(ref queue._hasWaiters, 0);
                var pressureChanged = queue.UpdatePressureStateOnLane();
                queue.UpdateSlowReleaseFlagOnLane();
                return new AcquireResult(
                    null,
                    rechecked,
                    pressureChanged,
                    Ended: queue.TakeEndedOnLane()
                );
            }
        }
        else if (queue.RoomOnLane(state.Request.Origin, state.Request.Maximum) != 0)
        {
            queue.ScheduleReplyMemoryWake();
        }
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
        return RunTurn(
            static state =>
            {
                ObjectDisposedException.ThrowIf(state.Queue._disposed, state.Queue);
                return state.Queue.GrantOnLane(new(state.Origin, state.Maximum)).Count;
            },
            (Queue: this, Maximum: maximum, Origin: origin)
        );
    }

    // The one decision whether a source may take new permits, and how many (spec 04
    // §3). The remaining memory does not limit how many: a record's size is known
    // only after its receive.
    private int RoomOnLane(ZLinkApplicationJobOrigin origin, int maximum)
    {
        if (TotalJobMemoryBytesOnLane() >= _jobMemoryLimitBytes)
            return 0;
        if (origin != ZLinkApplicationJobOrigin.RemoteWithoutPause)
            return maximum;
        var limit = _capacity.EffectiveMaxQueuedApplicationJobs;
        var split = (ulong)Volatile.Read(ref _unpausableSplit);
        var taken = checked((split >> 32) + (split & UnpausableQueuedMask));
        return taken >= limit ? 0 : (int)Math.Min(limit - taken, (ulong)maximum);
    }

    private Grant GrantOnLane(in Request request)
    {
        var count = RoomOnLane(request.Origin, request.Maximum);
        if (count == 0)
            return default;
        if (request.PayloadBytes is { } payloadBytes)
        {
            var job = CountQueuedOnLane(request.Origin, payloadBytes);
            request.OnGranted?.Invoke(job);
            return new Grant(count, job);
        }
        if (request.Origin == ZLinkApplicationJobOrigin.RemoteWithoutPause)
        {
            AddReserved((ulong)count);
            ObservePeakOnLane();
        }
        return new Grant(count, null);
    }

    private ZLinkApplicationJobQueueLease CountQueuedOnLane(
        ZLinkApplicationJobOrigin origin,
        long payloadBytes
    )
    {
        var job = new ZLinkApplicationJobQueueLease(this, origin, payloadBytes);
        job.MarkQueuedInitially();
        AddQueued(job.Origin, job.MemoryBytes);
        ObservePeakOnLane();
        return job;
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
            ReservedSupplyPermitsSnapshot(),
            QueuedApplicationJobsSnapshot(),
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

    internal void MarkQueued(ZLinkApplicationJobQueueLease lease)
    {
        if (
            RunTurn(
                static state =>
                {
                    state.Queue.MoveToQueuedOnLane(state.Lease);
                    return state.Queue.UpdatePressureStateOnLane();
                },
                (Queue: this, Lease: lease)
            )
        )
            _receiveFlowController.ApplyCurrent();
    }

    // Moves one receive batch's permits to queued jobs in a single lane turn.
    // Called before any item in the batch is enqueued or signaled so workers
    // cannot observe those records while their leases are still reserved.
    internal void MarkQueuedBatch<T>(
        List<T> items,
        Func<T, ZLinkApplicationJobQueueLease> selectLease
    )
    {
        if (items.Count == 0)
            return;
        if (
            RunTurn(
                static state =>
                {
                    foreach (var item in state.Items)
                        state.Queue.MoveToQueuedOnLane(state.SelectLease(item));
                    return state.Queue.UpdatePressureStateOnLane();
                },
                (Queue: this, Items: items, SelectLease: selectLease)
            )
        )
            _receiveFlowController.ApplyCurrent();
    }

    private void MoveToQueuedOnLane(ZLinkApplicationJobQueueLease lease)
    {
        if (lease.State != ZLinkApplicationJobQueueLease.LeaseState.Reserved)
            return;
        // Add queued counters before transitioning state to Queued so a concurrent
        // off-lane Release that observes Queued can never drive counters negative.
        AddQueued(lease.Origin, lease.MemoryBytes);
        OnBeforeMarkQueuedTransitionForTesting?.Invoke();
        if (!lease.TryTransitionReservedToQueued())
        {
            SubtractQueued(lease.Origin, lease.MemoryBytes);
            return;
        }
        OnAfterMarkQueuedTransitionForTesting?.Invoke();
        ReturnReservedOnLane(lease.Origin, 1);
        ObservePeakOnLane();
    }

    private void ReturnReservedOnLane(ZLinkApplicationJobOrigin origin, ulong count)
    {
        if (origin == ZLinkApplicationJobOrigin.RemoteWithoutPause)
            SubtractReserved(count);
    }

    internal void Release(ZLinkApplicationJobQueueLease lease)
    {
        if (Volatile.Read(ref _slowReleaseRequired) == 0)
        {
            var previous = lease.ClaimRelease();
            if (previous == ZLinkApplicationJobQueueLease.LeaseState.Released)
                return;

            if (previous == ZLinkApplicationJobQueueLease.LeaseState.Reserved)
            {
                if (lease.Origin != ZLinkApplicationJobOrigin.RemoteWithoutPause)
                    return;
                SubtractReserved(1);
            }
            else
            {
                SubtractQueued(lease.Origin, lease.MemoryBytes);
            }

            if (Volatile.Read(ref _slowReleaseRequired) == 0)
                return;

            Interlocked.Increment(ref _releaseSlowPathCount);
            CompleteRelease(RunTurn(static queue => queue.FinishReleaseOnLane(), this));
            return;
        }

        Interlocked.Increment(ref _releaseSlowPathCount);
        CompleteRelease(
            RunTurn(
                static state => state.Queue.ReleaseOnLane(state.Lease),
                (Queue: this, Lease: lease)
            )
        );
    }

    private ReleaseResult ReleaseOnLane(ZLinkApplicationJobQueueLease lease)
    {
        var previous = lease.ClaimRelease();
        if (previous == ZLinkApplicationJobQueueLease.LeaseState.Released)
            return default;
        if (previous == ZLinkApplicationJobQueueLease.LeaseState.Reserved)
            ReturnReservedOnLane(lease.Origin, 1);
        else
            SubtractQueued(lease.Origin, lease.MemoryBytes);
        return FinishReleaseOnLane();
    }

    /// <summary>Returns the permit of a job whose operation ended before its handler started.</summary>
    internal void EndLifetime(ZLinkApplicationJobQueueLease lease)
    {
        if (_lane.IsOnLane)
            (_endedInTurn ??= []).Add(lease);
        else
            lease.Dispose();
    }

    private List<ZLinkApplicationJobQueueLease>? TakeEndedOnLane()
    {
        var ended = _endedInTurn;
        _endedInTurn = null;
        return ended;
    }

    private static void ReleaseEnded(List<ZLinkApplicationJobQueueLease>? ended)
    {
        if (ended is not null)
            foreach (var lease in ended)
                lease.Dispose();
    }

    // The single return of a rotation's reserved permits that no claimed record
    // took. Only a source without PAUSED counted them.
    internal void ReleaseReserved(int count, ZLinkApplicationJobOrigin origin)
    {
        if (count == 0 || origin != ZLinkApplicationJobOrigin.RemoteWithoutPause)
            return;

        var alreadySubtracted = false;
        if (Volatile.Read(ref _slowReleaseRequired) == 0)
        {
            SubtractReserved((ulong)count);
            if (Volatile.Read(ref _slowReleaseRequired) == 0)
                return;
            alreadySubtracted = true;
        }

        Interlocked.Increment(ref _releaseSlowPathCount);
        CompleteRelease(
            RunTurn(
                static state =>
                {
                    if (!state.AlreadySubtracted)
                        state.Queue.SubtractReserved(state.Count);
                    return state.Queue.FinishReleaseOnLane();
                },
                (Queue: this, Count: (ulong)count, AlreadySubtracted: alreadySubtracted)
            )
        );
    }

    private ReleaseResult FinishReleaseOnLane()
    {
        if (_disposed)
            return default;
        List<Waiter>? granted = null;
        var node = _waiters.First;
        // Without memory no source has room, however many of them wait.
        while (node is not null && RoomOnLane(ZLinkApplicationJobOrigin.Local, 1) != 0)
        {
            var waiter = node.Value;
            node = node.Next;
            waiter.Grant = GrantOnLane(waiter.Request);
            if (waiter.Grant.Count == 0)
                continue;
            EndWaitOnLane(waiter, WaiterState.Admitted);
            (granted ??= []).Add(waiter);
        }
        // The grants above belong to the same turn, so it changes the state at most once.
        var pressureChanged = UpdatePressureStateOnLane();
        UpdateSlowReleaseFlagOnLane();
        return new ReleaseResult(granted, pressureChanged, TakeEndedOnLane());
    }

    private void EndWaitOnLane(Waiter waiter, WaiterState state)
    {
        waiter.State = state;
        waiter.Node!.List!.Remove(waiter.Node);
        waiter.Node = null;
        if (_waiters.Count == 0)
            Volatile.Write(ref _hasWaiters, 0);
        UpdateSlowReleaseFlagOnLane();
        RecordCompletedWaitUnderLock(waiter);
    }

    private void CompleteRelease(ReleaseResult released)
    {
        if (released.PressureChanged)
            _receiveFlowController.ApplyCurrent();
        ReleaseEnded(released.Ended);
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
        checked(ReservedSupplyPermitsSnapshot() + QueuedApplicationJobsSnapshot());

    private void ObservePeakOnLane()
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
        var jobs = QueuedApplicationJobsSnapshot();
        var next = _pressureState;
        if (
            _pressureState == ZLinkApplicationJobQueuePressureState.Running
            && jobs >= _capacity.PausePermitCount
        )
        {
            // Dekker: publish slowReleaseRequired before re-reading queued jobs so no
            // concurrent fast-path release can drop below PausePermitCount/ResumePermitCount unseen.
            Interlocked.Exchange(ref _slowReleaseRequired, 1);
            jobs = QueuedApplicationJobsSnapshot();
            if (jobs >= _capacity.PausePermitCount)
                next = ZLinkApplicationJobQueuePressureState.Paused;
            else
                UpdateSlowReleaseFlagOnLane();
        }
        else if (
            _pressureState == ZLinkApplicationJobQueuePressureState.Paused
            && jobs <= _capacity.ResumePermitCount
        )
        {
            next = ZLinkApplicationJobQueuePressureState.Running;
        }
        if (next == _pressureState)
            return false;

        var now = _timeProvider.GetTimestamp();
        _pressureState = next;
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
            UpdateSlowReleaseFlagOnLane();
        }
        _receiveFlowController.Transition(next);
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
                Interlocked.Exchange(ref _slowReleaseRequired, 1);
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
    /// the permit of the one job that a call on this host makes.
    /// </summary>
    private readonly record struct Request(
        ZLinkApplicationJobOrigin Origin,
        int Maximum,
        long? PayloadBytes = null,
        Action<ZLinkApplicationJobQueueLease>? OnGranted = null
    )
    {
        internal static Request Local(
            long payloadBytes,
            Action<ZLinkApplicationJobQueueLease>? onGranted = null
        ) => new(ZLinkApplicationJobOrigin.Local, 1, payloadBytes, onGranted);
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
        ulong? LocalBacklogWarning = null,
        List<ZLinkApplicationJobQueueLease>? Ended = null
    );

    private readonly record struct ReleaseResult(
        List<Waiter>? Granted,
        bool PressureChanged,
        List<ZLinkApplicationJobQueueLease>? Ended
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
        // Receiving starts after this, so a turn that another flow holds ends first.
        while (Apply(entry, rethrowUnexpected: true) is { } applying)
            AwaitStateLane(new ValueTask(applying));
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

    internal void Transition(ZLinkApplicationJobQueuePressureState state) =>
        AwaitStateLane(_lane.RunAsync(() => _state = state));

    internal void ApplyCurrent()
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
                    entry.Removed = true;
                _entries.Clear();
            })
        );
    }

    internal void ResetMetrics()
    {
        AwaitStateLane(_lane.RunAsync(() => _flowStateConfigFailures = 0));
    }

    // One flow at a time applies to a socket and reads the state after it got the
    // turn. A flow that finds the turn taken leaves: the holder reads the state
    // again before it leaves, so the last value applied is current. Returns the end
    // of the call that holds the turn.
    private Task? Apply(Entry entry, bool rethrowUnexpected)
    {
        while (true)
        {
            var (current, applying) = AwaitStateLane(_lane.RunAsync(() => PrepareApply(entry)));
            if (current is not { } state)
                return applying;

            Exception? failure = null;
            var previous = CurrentApplyingEntry.Value;
            CurrentApplyingEntry.Value = entry;
            try
            {
                entry.Apply(ToBindingState(state));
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
                _lane.RunAsync(() => CompleteApply(entry, state, failure))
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

    private (ZLinkApplicationJobQueuePressureState? State, Task? Applying) PrepareApply(Entry entry)
    {
        if (entry.ApplyCompleted is { } applying)
            return (null, applying.Task);
        if (entry.Removed || entry.Applied == _state)
            return default;
        entry.ApplyCompleted = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        return (_state, null);
    }

    private bool CompleteApply(
        Entry entry,
        ZLinkApplicationJobQueuePressureState state,
        Exception? failure
    )
    {
        // A refused state is reported once and not tried again.
        entry.Applied = state;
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
        internal ZLinkApplicationJobQueuePressureState? Applied { get; set; }
        internal int ReferenceCount { get; set; } = 1;
        internal bool Removed { get; set; }
        internal TaskCompletionSource? ApplyCompleted { get; set; }
    }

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

    internal static ulong MemoryBytesForPayload(long payloadBytes) =>
        FixedMemoryBytes + 2UL * (ulong)Math.Clamp(payloadBytes, 0, uint.MaxValue);

    private readonly ZLinkApplicationJobQueue _owner;

    private const int StateMask = 0xFF;
    private const int OriginShift = 8;

    // Every record allocates a lease, so the size, origin and state share 8 bytes.
    private readonly uint _payloadBytes;
    private int _originAndState;

    internal ZLinkApplicationJobQueueLease(
        ZLinkApplicationJobQueue owner,
        ZLinkApplicationJobOrigin origin,
        long payloadBytes
    )
    {
        _owner = owner;
        _originAndState = ((int)origin << OriginShift) | (int)LeaseState.Reserved;
        // One record past 4 GiB fills the job memory many times over either way.
        _payloadBytes = (uint)Math.Clamp(payloadBytes, 0, uint.MaxValue);
    }

    internal ZLinkApplicationJobQueue Owner => _owner;

    internal ZLinkApplicationJobOrigin Origin =>
        (ZLinkApplicationJobOrigin)(_originAndState >> OriginShift);

    internal long PayloadBytes => _payloadBytes;

    /// <summary>The job memory this record takes while it waits for its handler (spec 04 §3).</summary>
    internal ulong MemoryBytes => MemoryBytesForPayload(_payloadBytes);

    /// <summary>
    /// Moves forward only via atomic transitions (Reserved -> Queued -> Released, or Reserved -> Released),
    /// so readers outside the lane may skip work that the state has passed.
    /// </summary>
    internal LeaseState State => (LeaseState)(Volatile.Read(ref _originAndState) & StateMask);

    internal void MarkQueuedInitially() =>
        Volatile.Write(
            ref _originAndState,
            (_originAndState & ~StateMask) | (int)LeaseState.Queued
        );

    internal bool TryTransitionReservedToQueued()
    {
        var originBits = _originAndState & ~StateMask;
        return Interlocked.CompareExchange(
                ref _originAndState,
                originBits | (int)LeaseState.Queued,
                originBits | (int)LeaseState.Reserved
            ) == (originBits | (int)LeaseState.Reserved);
    }

    internal LeaseState ClaimRelease()
    {
        var originBits = _originAndState & ~StateMask;
        return (LeaseState)(
            Interlocked.Exchange(ref _originAndState, originBits | (int)LeaseState.Released)
            & StateMask
        );
    }

    internal bool IsReleased => State == LeaseState.Released;

    internal void MarkQueued()
    {
        if (State == LeaseState.Reserved)
            _owner.MarkQueued(this);
    }

    // The operation cancels and disposes this lifetime at its terminal boundary.
    internal void BindLifetime(CancellationToken terminal) =>
        terminal.UnsafeRegister(
            static value =>
            {
                var lease = (ZLinkApplicationJobQueueLease)value!;
                lease._owner.EndLifetime(lease);
            },
            this
        );

    public void Dispose()
    {
        if (!IsReleased)
            _owner.Release(this);
    }

    internal enum LeaseState : byte
    {
        Reserved,
        Queued,
        Released,
    }
}

/// <summary>
/// One receive rotation's permits, reserved on the queue before any record is
/// claimed (spec 08 I1). A lease exists only for a claimed record, and
/// <see cref="Dispose"/> is the one place that returns the permits no record
/// took. Without a queue, claims carry no lease.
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
    private static readonly Scope[] SharedActiveScopes = CreateSharedActiveScopes();

    private static Scope[] CreateSharedActiveScopes()
    {
        var values = Enum.GetValues<ZLinkApplicationJobOrigin>();
        var max = 0;
        foreach (var value in values)
            if ((int)value > max)
                max = (int)value;
        var scopes = new Scope[max + 1];
        foreach (var value in values)
            scopes[(int)value] = new Scope(value);
        return scopes;
    }

    // Handler entry releases the queue permit, but the invocation still owns its turn.
    internal static bool IsActive => Current.Value is not null;

    internal static ZLinkApplicationJobOrigin? CurrentOrigin => Current.Value?.Origin;
    internal static Scope? CurrentScope => Current.Value;

    internal static Scope Enter(ZLinkApplicationJobQueueLease lease)
    {
        ArgumentNullException.ThrowIfNull(lease);
        var scope = new Scope(Current.Value, lease);
        Current.Value = scope;
        return scope;
    }

    /// <summary>
    /// Enters an immutable turn-level active invocation scope for unfiltered ClientServer
    /// dispatch batches. Per-message leases are released explicitly rather than stored on
    /// this shared scope, avoiding per-message AsyncLocal ExecutionContext copies.
    /// </summary>
    internal static TurnScope EnterActiveTurn(ZLinkApplicationJobOrigin origin)
    {
        var shared = SharedActiveScopes[(int)origin];
        var previous = Current.Value;
        if (ReferenceEquals(previous, shared))
            return default;
        Current.Value = shared;
        return new TurnScope(previous, shared);
    }

    internal readonly struct TurnScope(Scope? previous, Scope? entered) : IDisposable
    {
        public void Dispose()
        {
            if (entered is not null && ReferenceEquals(Current.Value, entered))
                Current.Value = previous;
        }
    }

    /// <summary>
    /// Continues the invocation on the turn of another owner, whose execution context is
    /// that of the flow which happens to run it. Call this from the async method that runs
    /// the turn; the invocation leaves that context when the method returns.
    /// </summary>
    internal static void ContinueOnTurn(Scope? invocation) => Current.Value = invocation;

    internal static void ReleaseForHandlerStart()
    {
        if (Current.Value is { } scope && Volatile.Read(ref scope.Lease) is not null)
            Interlocked.Exchange(ref scope.Lease, null)?.Dispose();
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

    // One record can start several callbacks. The first uses the record's permit,
    // and each later one counts its own: the record is already in memory.
    internal static void EnsureQueuedPermit()
    {
        if (Current.Value is not { } scope)
            return;
        if (Volatile.Read(ref scope.Lease) is { IsReleased: false } lease)
            lease.MarkQueued();
        else
            scope.CountAgain();
    }

    internal sealed class Scope : IDisposable
    {
        private readonly Scope? _previous;
        internal readonly ZLinkApplicationJobQueue? Owner;
        internal readonly ZLinkApplicationJobOrigin Origin;
        internal readonly long PayloadBytes;
        internal ZLinkApplicationJobQueueLease? Lease;
        internal int OwnerReservationTransferred;
        private int _disposed;

        internal Scope(Scope? previous, ZLinkApplicationJobQueueLease lease)
        {
            _previous = previous;
            Owner = lease.Owner;
            Origin = lease.Origin;
            PayloadBytes = lease.PayloadBytes;
            Lease = lease;
        }

        internal Scope(ZLinkApplicationJobOrigin origin)
        {
            Owner = null;
            Origin = origin;
            _disposed = 1;
        }

        internal void ReleaseDurablePermit() => Interlocked.Exchange(ref Lease, null)?.Dispose();

        private ZLinkApplicationJobQueue RequireOwner(string operation) =>
            Owner
            ?? throw new InvalidOperationException(
                $"Cannot call {operation} on a shared turn-level invocation scope without a per-message admission owner."
            );

        /// <summary>
        /// Enters the job that a relay of this packet to an Actor on the same host
        /// makes. It counts as a job of the source that the packet came from.
        /// </summary>
        internal Scope EnterRelay() =>
            Enter(RequireOwner(nameof(EnterRelay)).CountHeld(Origin, PayloadBytes));

        /// <summary>
        /// Counts the job again after its permit was returned. Fails when the dispatch
        /// that owns the record has ended, because the record's payload ended with it.
        /// </summary>
        internal void CountAgain()
        {
            var owner = RequireOwner(nameof(CountAgain));
            Interlocked.Exchange(ref Lease, owner.CountHeld(Origin, PayloadBytes))?.Dispose();
            if (Volatile.Read(ref _disposed) == 0)
                return;
            ReleaseDurablePermit();
            throw new OperationCanceledException("The record's dispatch ended before its turn.");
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

/// <summary>
/// The time during which one receive source could read its socket. The clock stands
/// still while the source waits for a permit, so a peer's silence is measured only
/// while its messages could arrive (transport liveness). It runs no timer.
/// </summary>
/// <remarks>
/// Only the receive source stops and resumes the clock. It resumes when the first reads
/// after the wait have reached every peer of the socket, so what arrived meanwhile counts
/// before the time runs on.
/// </remarks>
internal sealed class ZLinkReceiveClock(TimeProvider time)
{
    // Not negative: the time already spent waiting. Negative: the complement of the
    // reading at which the clock stands still.
    private long _state;

    internal bool IsStopped => Volatile.Read(ref _state) < 0;

    /// <summary>The reading of this clock at a timestamp of its time provider.</summary>
    internal long At(long timestamp)
    {
        var state = Volatile.Read(ref _state);
        return state < 0 ? ~state : timestamp - state;
    }

    internal long GetTimestamp() => At(time.GetTimestamp());

    internal void Stop()
    {
        if (!IsStopped)
            Volatile.Write(ref _state, ~GetTimestamp());
    }

    internal void Resume()
    {
        if (IsStopped)
            Volatile.Write(ref _state, time.GetTimestamp() - GetTimestamp());
    }
}
