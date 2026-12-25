using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Execution;

namespace Zlink.Framework.Runtime.Host;

internal sealed class ZLinkFrameworkDrainExecutor : IZLinkDrainExecutor, IDisposable
{
    private readonly IZLinkRuntimeFailureReporter _failureReporter;
    private readonly ZLinkDrainExecutionOperations _operations;
    private readonly ZLinkLocationOptions _locationOptions;
    private readonly TimeProvider _timeProvider;
    private readonly ZLinkLocationRegistration? _storeRegistration;
    private readonly Func<bool>? _hasHandedOffStoreCalls;
    private readonly ILogger<ZLinkFrameworkDrainExecutor>? _logger;
    private readonly ZLinkTelemetrySubmission _telemetrySubmission;
    private readonly Func<Task> _stopMeshMonitoring;
    private readonly CancellationTokenSource _shutdownDeadline;
    private readonly object _shutdownGate = new();
    private (DateTimeOffset WallTime, TimeSpan MonotonicTime)? _shutdownAt;
    private IDisposable? _shutdownDeadlineTimer;
    private bool _shutdownFinished;
    private int _deadlineCallbackThreadId;

    public ZLinkFrameworkDrainExecutor(
        ZLinkFrameworkRuntime runtime,
        ZLinkRouteMeshRuntimeService routeMeshRuntime,
        ZLinkLocationOptions locationOptions,
        ZLinkLocationAutoConnectHost? autoConnect,
        ZLinkLocationRuntime? locationRuntime,
        ILogger<ZLinkFrameworkDrainExecutor>? logger = null
    )
        : this(
            runtime.ErrorSink,
            ZLinkDrainExecutionOperations.Create(runtime, autoConnect, locationRuntime),
            locationOptions,
            logger,
            routeMeshRuntime.StopAsync,
            runtime.TelemetrySubmission,
            runtime.Registration.TimeProvider,
            runtime.Registration.Locations.ShutdownDeadline
        )
    {
        _storeRegistration = runtime.Registration.Locations;
    }

    internal ZLinkFrameworkDrainExecutor(
        IZLinkRuntimeFailureReporter failureReporter,
        ZLinkDrainExecutionOperations operations,
        ZLinkLocationOptions locationOptions,
        ILogger<ZLinkFrameworkDrainExecutor>? logger = null,
        Func<Task>? stopMeshMonitoring = null,
        ZLinkTelemetrySubmission? telemetrySubmission = null,
        TimeProvider? timeProvider = null,
        CancellationTokenSource? shutdownDeadline = null,
        Func<bool>? hasHandedOffStoreCalls = null
    )
    {
        _failureReporter = failureReporter;
        _operations = operations;
        _locationOptions = locationOptions;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _logger = logger;
        _telemetrySubmission = telemetrySubmission ?? new ZLinkTelemetrySubmission();
        _stopMeshMonitoring = stopMeshMonitoring ?? Noop;
        _shutdownDeadline = shutdownDeadline ?? new();
        _hasHandedOffStoreCalls = hasHandedOffStoreCalls;
    }

    private bool HasHandedOffStoreCalls =>
        _hasHandedOffStoreCalls?.Invoke() ?? _storeRegistration?.HandedOffStoreCalls == true;

    internal static ZLinkDrainForceReason ResolveForceReason(
        bool hasHandedOffStoreCalls,
        bool deadlineExpired,
        ZLinkDrainForceReason failureReason = ZLinkDrainForceReason.TeardownFailed
    )
    {
        if (hasHandedOffStoreCalls)
            return ZLinkDrainForceReason.TeardownFailed;
        if (deadlineExpired)
            return ZLinkDrainForceReason.DeadlineExceeded;
        return failureReason;
    }

    public ZLinkDrainForceReason ResolveForceReason(
        CancellationToken deadlineToken,
        ZLinkDrainForceReason failureReason = ZLinkDrainForceReason.TeardownFailed
    ) => ResolveForceReason(deadlineToken, null, failureReason);

    private ZLinkDrainForceReason ResolveForceReason(
        CancellationToken deadlineToken,
        TimeSpan? monotonicDeadline,
        ZLinkDrainForceReason failureReason = ZLinkDrainForceReason.TeardownFailed
    ) =>
        ResolveForceReason(
            HasHandedOffStoreCalls,
            IsDeadlineExpired(deadlineToken, monotonicDeadline),
            failureReason
        );

    private bool IsDeadlineExpired(CancellationToken deadlineToken, TimeSpan? monotonicDeadline)
    {
        if (deadlineToken.IsCancellationRequested || _shutdownDeadline.IsCancellationRequested)
            return true;
        if (monotonicDeadline is null)
        {
            lock (_shutdownGate)
                monotonicDeadline = _shutdownAt?.MonotonicTime;
        }
        return monotonicDeadline is { } deadline
            && _timeProvider.GetElapsedTime(0, _timeProvider.GetTimestamp()) >= deadline;
    }

    private static Task Noop() => Task.CompletedTask;

    public CancellationToken ShutdownCancellationToken => _shutdownDeadline.Token;

    public DateTimeOffset? ShutdownDeadline
    {
        get
        {
            lock (_shutdownGate)
                return _shutdownAt?.WallTime;
        }
    }

    public void RequestShutdown(TimeSpan deadline)
    {
        if (deadline <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(deadline));
        if (!ArmShutdownDeadline(deadline))
            return;
        Zlink.Framework.Runtime.Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"admission_sealed site=request_shutdown"
        );
        TimeSpan replyDeadline;
        lock (_shutdownGate)
            replyDeadline = _shutdownAt!.Value.MonotonicTime;
        _operations.SealApplicationAdmissions(_shutdownDeadline.Token, replyDeadline);
    }

    private bool ArmShutdownDeadline(TimeSpan timeout)
    {
        lock (_shutdownGate)
        {
            if (_shutdownAt is not null)
                return false;
            var deadline = _timeProvider.GetElapsedTime(0, _timeProvider.GetTimestamp()) + timeout;
            _shutdownAt = (_timeProvider.GetUtcNow() + timeout, deadline);
            if (!_shutdownFinished)
                _shutdownDeadlineTimer = ZLinkDeadlineDelay.Schedule(
                    deadline,
                    _timeProvider,
                    OnShutdownDeadlineExpired
                );
            return true;
        }
    }

    private void OnShutdownDeadlineExpired()
    {
        lock (_shutdownGate)
        {
            if (_shutdownFinished)
                return;
            _shutdownDeadlineTimer = null;
            _deadlineCallbackThreadId = Environment.CurrentManagedThreadId;
        }
        try
        {
            _shutdownDeadline.Cancel();
        }
        finally
        {
            lock (_shutdownGate)
            {
                _deadlineCallbackThreadId = 0;
                Monitor.PulseAll(_shutdownGate);
            }
        }
    }

    public void FinishShutdownDeadline()
    {
        IDisposable? timer;
        lock (_shutdownGate)
        {
            _shutdownFinished = true;
            timer = _shutdownDeadlineTimer;
            _shutdownDeadlineTimer = null;
            var currentThreadId = Environment.CurrentManagedThreadId;
            while (_deadlineCallbackThreadId != 0 && _deadlineCallbackThreadId != currentThreadId)
                Monitor.Wait(_shutdownGate);
        }
        timer?.Dispose();
    }

    public void Dispose() => FinishShutdownDeadline();

    public ValueTask<ZLinkDrainForceReason?> ExecuteAsync(
        TimeSpan deadline,
        CancellationToken deadlineToken
    ) => ExecuteAsync(ZLinkFrameworkLifecycleIntent.Shutdown, deadline, deadlineToken);

    public async ValueTask<ZLinkDrainForceReason?> ExecuteAsync(
        ZLinkFrameworkLifecycleIntent intent,
        TimeSpan deadline,
        CancellationToken deadlineToken
    ) => await ExecuteAsync(intent, deadline, null, deadlineToken).ConfigureAwait(false);

    public async ValueTask<ZLinkDrainForceReason?> ExecuteAsync(
        ZLinkFrameworkLifecycleIntent intent,
        TimeSpan deadline,
        Action? relocationDetached,
        CancellationToken deadlineToken
    )
    {
        var result = await ExecuteWithProgressAsync(
                intent,
                deadline,
                relocationDetached,
                deadlineToken
            )
            .ConfigureAwait(false);
        if (result.Disposition == ZLinkDrainExecutionDisposition.Blocked)
            throw new ZLinkDrainBlockedException(
                result.BlockedReason ?? ZLinkFrameworkRelocationReason.RelocationFailed
            );
        return result.ForceReason;
    }

    public async ValueTask<ZLinkDrainExecutionResult> ExecuteWithProgressAsync(
        ZLinkFrameworkLifecycleIntent intent,
        TimeSpan deadline,
        Action? relocationDetached,
        CancellationToken deadlineToken
    )
    {
        DateTimeOffset absoluteDeadline;
        TimeSpan monotonicDeadline;
        var sealCancellationToken = deadlineToken;
        if (intent == ZLinkFrameworkLifecycleIntent.Shutdown)
        {
            ArmShutdownDeadline(deadline);
            lock (_shutdownGate)
                (absoluteDeadline, monotonicDeadline) = _shutdownAt!.Value;
            sealCancellationToken = _shutdownDeadline.Token;
            if (!deadlineToken.CanBeCanceled)
                deadlineToken = sealCancellationToken;
        }
        else
        {
            monotonicDeadline =
                _timeProvider.GetElapsedTime(0, _timeProvider.GetTimestamp()) + deadline;
            absoluteDeadline = _timeProvider.GetUtcNow() + deadline;
        }
        ulong committedUnitCount = 0;
        var relocationFence =
            intent == ZLinkFrameworkLifecycleIntent.Relocate
                ? _operations.CaptureRelocationFence?.Invoke()
                : null;
        try
        {
            //  Shutdown 경로는 단계별 흔적이 없어 deadline이 어디서 소진되는지
            //  알 수 없었다. 각 단계의 시작을 남긴다.
            void ShutdownStep(string step) =>
                Zlink.Framework.Runtime.Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"shutdown_step step={step} intent={intent}"
                );
            if (intent == ZLinkFrameworkLifecycleIntent.Shutdown)
            {
                ShutdownStep("seal_admissions");
                Zlink.Framework.Runtime.Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"admission_sealed site=shutdown_intent"
                );
                _operations.SealApplicationAdmissions(sealCancellationToken, monotonicDeadline);
            }

            if (intent == ZLinkFrameworkLifecycleIntent.Shutdown)
            {
                ShutdownStep("publish_draining_marker");
                await PublishDrainingMarkerAsync(deadlineToken).ConfigureAwait(false);
                ShutdownStep("publish_serving_weight");
                await PublishServingWeightAsync(deadlineToken).ConfigureAwait(false);
            }

            if (intent == ZLinkFrameworkLifecycleIntent.Shutdown)
            {
                ShutdownStep("wait_accepted_operations");
                await _operations
                    .WaitForAcceptedOperations()
                    .WaitAsync(deadlineToken)
                    .ConfigureAwait(false);
                ShutdownStep("wait_accepted_actor_handoffs");
                await _operations.WaitForAcceptedActorHandoffs(deadlineToken).ConfigureAwait(false);
                ShutdownStep("accepted_drained");
            }

            if (intent == ZLinkFrameworkLifecycleIntent.Relocate)
            {
                //  Spec 28 §567은 이동을 시작한 node를 새 selection과 placement에서
                //  빼도록 요구한다. Shutdown 경로는 serving weight를 내리며 함께
                //  게시하지만 Relocate는 그 경로를 타지 않는다.
                _operations.PublishDrainingToPeers();
                while (true)
                {
                    ThrowIfShutdownRequested();
                    ZLinkRelocationWorkloadDrainResult workloads;
                    try
                    {
                        using var unitCancellation =
                            CancellationTokenSource.CreateLinkedTokenSource(
                                deadlineToken,
                                _shutdownDeadline.Token
                            );
                        workloads = await _operations
                            .DrainRelocationWorkloads(
                                new ZLinkRelocationWorkloadDrainControl(
                                    ShutdownRequested,
                                    unitCancellation.Token,
                                    absoluteDeadline
                                )
                            )
                            .ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (ShutdownDeadline is not null)
                    {
                        throw new ZLinkDrainBlockedException(
                            ZLinkFrameworkRelocationReason.ShutdownRequested
                        );
                    }
                    catch (ZLinkAuthorityGenerationExhaustedException)
                    {
                        return committedUnitCount == 0
                            ? await RollBackBlockedRetireAsync(
                                    ZLinkFrameworkRelocationReason.RelocationFailed,
                                    relocationFence
                                )
                                .ConfigureAwait(false)
                            : Result(ZLinkDrainForceReason.RelocationFailed);
                    }
                    committedUnitCount = checked(committedUnitCount + workloads.CommittedUnitCount);
                    ThrowIfShutdownRequested();
                    if (workloads.TerminalReason is not null)
                        return workloads.CommitKnowledge
                                == ZLinkRelocationCommitKnowledge.NotCommitted
                            && committedUnitCount == 0
                                ? await RollBackBlockedRetireAsync(
                                        workloads.TerminalReason.Value,
                                        relocationFence
                                    )
                                    .ConfigureAwait(false)
                            : workloads.CommitKnowledge != ZLinkRelocationCommitKnowledge.Unknown
                            && workloads.SourceTerminalized
                                ? await RestorePartialRelocationAsync(
                                        relocationFence,
                                        committedUnitCount
                                    )
                                    .ConfigureAwait(false)
                            : Result(ZLinkDrainForceReason.TeardownFailed);
                    if (workloads.Completed)
                        break;
                    try
                    {
                        await Task.Delay(_locationOptions.PollingInterval, deadlineToken)
                            .ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (deadlineToken.IsCancellationRequested)
                    {
                        return committedUnitCount == 0
                                ? await RollBackBlockedRetireAsync(
                                        ZLinkFrameworkRelocationReason.DeadlineExceeded,
                                        relocationFence
                                    )
                                    .ConfigureAwait(false)
                            : !workloads.HasUnknownCommit && workloads.SourceTerminalized
                                ? await RestorePartialRelocationAsync(
                                        relocationFence,
                                        committedUnitCount,
                                        ZLinkFrameworkRelocationReason.DeadlineExceeded
                                    )
                                    .ConfigureAwait(false)
                            : Result(ZLinkDrainForceReason.DeadlineExceeded);
                    }
                }

                Zlink.Framework.Runtime.Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"admission_sealed site=relocate_completed"
                );
                // The reply deadline belongs to Shutdown: a relocated host still answers the
                // requests it accepted, and a later Shutdown brings its own deadline.
                _operations.SealRelocatedAdmissions(deadlineToken);
                relocationDetached?.Invoke();
                return Result(null);
            }

            // Host relocation flow §14: step 3 completes session barriers while
            // Spots and Actors are still live, before step 4 delivers HostShutdown
            // closing callbacks.
            ShutdownStep("drain_stream_sessions");
            var streamSessionsDrained = await _operations
                .DrainStreamSessions(deadlineToken, monotonicDeadline)
                .ConfigureAwait(false);
            if (!streamSessionsDrained)
            {
                var forceReason = ResolveForceReason(deadlineToken, monotonicDeadline);
                Zlink.Framework.Runtime.Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"stream_session_drain_failed cancellation_requested={deadlineToken.IsCancellationRequested} reason={forceReason}"
                );
                return Result(forceReason);
            }

            // Host relocation flow §14: shutdown preserves membership for
            // Spot closing callbacks, then destroys local scopes. Only the
            // relocation workload owner above may start actor handoffs.
            var spotsDrained = false;
            while (!spotsDrained)
            {
                try
                {
                    ShutdownStep("drain_spots");
                    var spotDrain = await _operations
                        .DrainSpots(false, true, absoluteDeadline, deadlineToken)
                        .ConfigureAwait(false);
                    committedUnitCount = checked(committedUnitCount + spotDrain.CommittedUnitCount);
                    if (spotDrain.TerminalReason is not null)
                        return Result(
                            ResolveForceReason(
                                deadlineToken,
                                monotonicDeadline,
                                ZLinkDrainForceReason.RelocationFailed
                            )
                        );
                    spotsDrained = spotDrain.Completed;
                }
                catch (ZLinkAuthorityGenerationExhaustedException)
                {
                    return Result(
                        ResolveForceReason(
                            deadlineToken,
                            monotonicDeadline,
                            ZLinkDrainForceReason.RelocationFailed
                        )
                    );
                }
                if (!spotsDrained)
                    await Task.Delay(_locationOptions.PollingInterval, deadlineToken)
                        .ConfigureAwait(false);
            }

            ShutdownStep("freeze_owner_writes");
            if (_operations.HasAutoConnect)
                await _operations.FreezeOwnerWrites(deadlineToken).ConfigureAwait(false);
            if (_operations.HasAutoConnect)
                await _operations.StopAutoConnect(deadlineToken).ConfigureAwait(false);
            await CleanupOwnerAsync(deadlineToken).ConfigureAwait(false);
            await _stopMeshMonitoring().ConfigureAwait(false);
            await _operations
                .StopRuntime(absoluteDeadline, monotonicDeadline, deadlineToken)
                .ConfigureAwait(false);
            deadlineToken.ThrowIfCancellationRequested();
            if (_operations.HasLocationRuntime)
                await _operations.StopLocation(deadlineToken).ConfigureAwait(false);
            await CloseRegisteredStoresAsync().ConfigureAwait(false);
            FinishShutdownDeadline();
            return Result(null);
        }
        catch (ZLinkDrainForceException failure)
        {
            var reason = ResolveForceReason(deadlineToken, monotonicDeadline, failure.Reason);
            if (_logger is not null)
                _telemetrySubmission.LogDiagnostic(
                    _logger,
                    LogLevel.Error,
                    failure,
                    "ZLink drain operation failed with '{Reason}'.",
                    reason
                );
            return Result(reason);
        }
        catch (OperationCanceledException) when (intent == ZLinkFrameworkLifecycleIntent.Shutdown)
        {
            return Result(ResolveForceReason(deadlineToken, monotonicDeadline));
        }
        catch (OperationCanceledException)
            when (deadlineToken.IsCancellationRequested
                && intent == ZLinkFrameworkLifecycleIntent.Relocate
            )
        {
            return committedUnitCount == 0
                ? await RollBackBlockedRetireAsync(
                        ZLinkFrameworkRelocationReason.DeadlineExceeded,
                        relocationFence
                    )
                    .ConfigureAwait(false)
                : Result(ZLinkDrainForceReason.DeadlineExceeded);
        }

        ZLinkDrainExecutionResult Result(ZLinkDrainForceReason? reason) =>
            reason is { } forceReason
                ? ZLinkDrainExecutionResult.ForceStop(forceReason, committedUnitCount)
                : ZLinkDrainExecutionResult.Completed(committedUnitCount);

        void ThrowIfShutdownRequested()
        {
            if (ShutdownRequested())
                throw new ZLinkDrainBlockedException(
                    ZLinkFrameworkRelocationReason.ShutdownRequested
                );
        }

        bool ShutdownRequested() => ShutdownDeadline is not null;
    }

    private async ValueTask<ZLinkDrainExecutionResult> RollBackBlockedRetireAsync(
        ZLinkFrameworkRelocationReason reason,
        ZLinkRelocationAdmissionFence? relocationFence
    )
    {
        using var rollbackBound = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        try
        {
            if (
                relocationFence is not { } expectedFence
                || _operations.AcquireRelocationRollback is null
                || _operations.ReopenRelocationAdmissions is null
            )
                return OwnershipLostResult();
            var rollbackLease = _operations.AcquireRelocationRollback(expectedFence);
            if (rollbackLease is null || !rollbackLease.IsCurrent)
                return OwnershipLostResult();
            using (rollbackLease)
            using (
                var restoreBound = CancellationTokenSource.CreateLinkedTokenSource(
                    rollbackBound.Token,
                    rollbackLease.CancellationToken
                )
            )
            {
                if (
                    !await _operations.RestoreServing(restoreBound.Token).ConfigureAwait(false)
                    || !rollbackLease.IsCurrent
                    || !_operations.ReopenRelocationAdmissions(expectedFence, rollbackLease)
                )
                    return OwnershipLostResult();
            }
            throw new ZLinkDrainBlockedException(reason);
        }
        catch (ZLinkDrainBlockedException)
        {
            throw;
        }
        catch (OperationCanceledException) when (ShutdownRequested())
        {
            return ZLinkDrainExecutionResult.Blocked(
                ZLinkFrameworkRelocationReason.ShutdownRequested
            );
        }
        catch (Exception error)
        {
            _failureReporter.ReportRuntimeTaskException(nameof(RollBackBlockedRetireAsync), error);
            return OwnershipLostResult();
        }

        ZLinkDrainExecutionResult OwnershipLostResult() =>
            ShutdownRequested()
                ? ZLinkDrainExecutionResult.Blocked(
                    ZLinkFrameworkRelocationReason.ShutdownRequested
                )
                : ZLinkDrainExecutionResult.ForceStop(ZLinkDrainForceReason.TeardownFailed);

        bool ShutdownRequested() => ShutdownDeadline is not null;
    }

    private async ValueTask<ZLinkDrainExecutionResult> RestorePartialRelocationAsync(
        ZLinkRelocationAdmissionFence? relocationFence,
        ulong committedUnitCount,
        ZLinkFrameworkRelocationReason reason = ZLinkFrameworkRelocationReason.RelocationFailed
    )
    {
        if (ShutdownRequested())
            return ZLinkDrainExecutionResult.Blocked(
                ZLinkFrameworkRelocationReason.ShutdownRequested,
                committedUnitCount
            );
        if (
            relocationFence is not { } expectedFence
            || _operations.AcquireRelocationRollback is null
            || _operations.ReopenRelocationAdmissions is null
        )
            return ZLinkDrainExecutionResult.ForceStop(
                ZLinkDrainForceReason.TeardownFailed,
                committedUnitCount
            );

        var lease = _operations.AcquireRelocationRollback(expectedFence);
        if (lease is null || !lease.IsCurrent)
            return ShutdownRequested()
                ? ZLinkDrainExecutionResult.Blocked(
                    ZLinkFrameworkRelocationReason.ShutdownRequested,
                    committedUnitCount
                )
                : ZLinkDrainExecutionResult.ForceStop(
                    ZLinkDrainForceReason.TeardownFailed,
                    committedUnitCount
                );

        using (lease)
        using (var terminalBound = new CancellationTokenSource(TimeSpan.FromSeconds(2)))
        using (
            var restoreBound = CancellationTokenSource.CreateLinkedTokenSource(
                terminalBound.Token,
                lease.CancellationToken
            )
        )
        {
            try
            {
                if (
                    !await _operations.RestoreServing(restoreBound.Token).ConfigureAwait(false)
                    || !lease.IsCurrent
                    || !_operations.ReopenRelocationAdmissions(expectedFence, lease)
                )
                {
                    return ShutdownRequested()
                        ? ZLinkDrainExecutionResult.Blocked(
                            ZLinkFrameworkRelocationReason.ShutdownRequested,
                            committedUnitCount
                        )
                        : ZLinkDrainExecutionResult.ForceStop(
                            ZLinkDrainForceReason.TeardownFailed,
                            committedUnitCount
                        );
                }
            }
            catch (OperationCanceledException) when (ShutdownRequested())
            {
                return ZLinkDrainExecutionResult.Blocked(
                    ZLinkFrameworkRelocationReason.ShutdownRequested,
                    committedUnitCount
                );
            }
            catch (Exception error)
            {
                _failureReporter.ReportRuntimeTaskException(
                    nameof(RestorePartialRelocationAsync),
                    error
                );
                return ZLinkDrainExecutionResult.ForceStop(
                    ZLinkDrainForceReason.TeardownFailed,
                    committedUnitCount
                );
            }
        }

        return ZLinkDrainExecutionResult.Blocked(reason, committedUnitCount);

        bool ShutdownRequested() => ShutdownDeadline is not null;
    }

    public async ValueTask ForceStopAsync(
        ZLinkDrainForceReason reason,
        CancellationToken cancellationToken
    )
    {
        // The runtime force-stop owner sends the ServerDrain notification and
        // cancels session work before disposing the component state. Waiting
        // for the same sessions here would consume the entire force budget
        // before that owner can perform the actual bounded teardown.
        var failures = new List<Exception>();
        try
        {
            await CaptureAsync(
                    "stop_mesh_monitoring",
                    () => new ValueTask(_stopMeshMonitoring()),
                    failures
                )
                .ConfigureAwait(false);
            if (_operations.HasAutoConnect)
                await CaptureAsync(
                        "stop_auto_connect",
                        () => _operations.StopAutoConnect(cancellationToken),
                        failures
                    )
                    .ConfigureAwait(false);
            await CaptureAsync(
                    "force_runtime",
                    () => _operations.ForceStopRuntime(cancellationToken),
                    failures
                )
                .ConfigureAwait(false);
            var ownerCleanupFailed = false;
            if (_operations.HasLocationRuntime)
            {
                // OwnerCleanupFailed already consumed this operation's terminal.
                // Forced teardown still closes the remaining location resources.
                if (reason != ZLinkDrainForceReason.OwnerCleanupFailed)
                {
                    try
                    {
                        await _operations.CleanupOwner(cancellationToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException error)
                        when (cancellationToken.IsCancellationRequested)
                    {
                        failures.Add(error);
                    }
                    catch (Exception error)
                    {
                        ownerCleanupFailed = true;
                        failures.Add(error);
                        LogCleanupFailure("cleanup_owner", error);
                    }
                }
                await CaptureAsync(
                        "stop_location",
                        () => _operations.StopLocation(cancellationToken),
                        failures
                    )
                    .ConfigureAwait(false);
            }
            await CloseRegisteredStoresAsync(failures).ConfigureAwait(false);
            if (ownerCleanupFailed)
                throw new ZLinkDrainForceException(
                    ResolveForceReason(
                        cancellationToken,
                        null,
                        ZLinkDrainForceReason.OwnerCleanupFailed
                    ),
                    failures
                );
            if (failures.Count == 1)
                throw failures[0];
            if (failures.Count > 1)
                throw new AggregateException(failures);
        }
        finally
        {
            FinishShutdownDeadline();
        }
    }

    private async ValueTask CloseRegisteredStoresAsync(List<Exception>? failures = null)
    {
        if (_storeRegistration is null)
            return;
        if (failures is null)
            await _storeRegistration.CloseStoresAsync().ConfigureAwait(false);
        else
            await CaptureAsync("close_stores", _storeRegistration.CloseStoresAsync, failures)
                .ConfigureAwait(false);
        if (HasHandedOffStoreCalls)
            throw new ZLinkDrainForceException(
                ResolveForceReason(hasHandedOffStoreCalls: true, deadlineExpired: false),
                failures ?? []
            );
    }

    private async ValueTask PublishDrainingMarkerAsync(CancellationToken cancellationToken)
    {
        if (!_operations.HasAutoConnect)
            return;
        try
        {
            if (!await _operations.MarkDraining(cancellationToken).ConfigureAwait(false))
                throw new InvalidOperationException(
                    "Draining descriptor publication returned false."
                );
        }
        catch (Exception error)
        {
            throw new ZLinkDrainForceException(
                ZLinkDrainForceReason.DrainingStatePublishFailed,
                [error]
            );
        }
    }

    private async ValueTask CleanupOwnerAsync(CancellationToken cancellationToken)
    {
        if (!_operations.HasLocationRuntime)
            return;
        try
        {
            await _operations.CleanupOwner(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception error)
        {
            throw new ZLinkDrainForceException(ZLinkDrainForceReason.OwnerCleanupFailed, [error]);
        }
    }

    private async ValueTask PublishServingWeightAsync(CancellationToken cancellationToken)
    {
        try
        {
            if (!await _operations.QuiesceServingChannels(cancellationToken).ConfigureAwait(false))
                throw new InvalidOperationException("Serving weight publication returned false.");
        }
        catch (Exception error)
        {
            throw new ZLinkDrainForceException(
                ZLinkDrainForceReason.DrainingStatePublishFailed,
                [error]
            );
        }
    }

    private static async ValueTask CaptureAsync(
        string stage,
        Func<ValueTask> operation,
        List<Exception> failures
    )
    {
        try
        {
            await operation().ConfigureAwait(false);
        }
        catch (Exception error)
        {
            failures.Add(error);
            LogCleanupFailure(stage, error);
        }
    }

    private static void LogCleanupFailure(string stage, Exception error)
    {
        Zlink.Framework.Runtime.Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"force_stop_cleanup_failed stage={stage} type={error.GetType().Name} message={error.Message.Replace('\r', ' ').Replace('\n', ' ')} detail={error.ToString().Replace('\r', ' ').Replace("\n", " | ")}"
        );
    }
}

internal sealed record ZLinkDrainExecutionOperations(
    bool HasAutoConnect,
    bool HasLocationRuntime,
    Func<CancellationToken, ValueTask<bool>> QuiesceServingChannels,
    Func<CancellationToken, ValueTask<bool>> MarkDraining,
    Func<CancellationToken, ValueTask<bool>> RestoreServing,
    Action<CancellationToken, TimeSpan?> SealApplicationAdmissions,
    Action<CancellationToken> SealRelocatedAdmissions,
    Action PublishDrainingToPeers,
    Func<Task> WaitForAcceptedOperations,
    Func<CancellationToken, Task> WaitForAcceptedActorHandoffs,
    Func<bool, bool, DateTimeOffset, CancellationToken, ValueTask<ZLinkSpotDrainResult>> DrainSpots,
    Func<
        ZLinkRelocationWorkloadDrainControl,
        ValueTask<ZLinkRelocationWorkloadDrainResult>
    > DrainRelocationWorkloads,
    Func<CancellationToken, TimeSpan, ValueTask<bool>> DrainStreamSessions,
    Func<CancellationToken, ValueTask> FreezeOwnerWrites,
    Func<CancellationToken, ValueTask> CleanupOwner,
    Func<ZLinkDrainRemainderCounts> GetRemainderCounts,
    Func<DateTimeOffset, TimeSpan, CancellationToken, ValueTask> StopRuntime,
    Func<CancellationToken, ValueTask> ForceStopRuntime,
    Func<CancellationToken, ValueTask> StopAutoConnect,
    Func<CancellationToken, ValueTask> StopLocation,
    Func<ZLinkRelocationAdmissionFence?>? CaptureRelocationFence = null,
    Func<ZLinkRelocationAdmissionFence, ZLinkRelocationRollbackLease?>? AcquireRelocationRollback =
        null,
    Func<
        ZLinkRelocationAdmissionFence,
        ZLinkRelocationRollbackLease,
        bool
    >? ReopenRelocationAdmissions = null
)
{
    internal static ZLinkDrainExecutionOperations Create(
        ZLinkFrameworkRuntime runtime,
        ZLinkLocationAutoConnectHost? autoConnect,
        ZLinkLocationRuntime? locationRuntime
    ) =>
        new(
            autoConnect is not null,
            locationRuntime is not null,
            cancellationToken =>
                runtime.QuiesceServingChannelsForDrainAsync(autoConnect, cancellationToken),
            autoConnect is null
                ? static _ => ValueTask.FromResult(true)
                : autoConnect.MarkDrainingAsync,
            autoConnect is null
                ? static _ => ValueTask.FromResult(true)
                : autoConnect.MarkServingAsync,
            runtime.SealApplicationAdmissionsForDrain,
            runtime.SealApplicationAdmissionsForRelocation,
            runtime.PublishDrainingToPeers,
            runtime.WaitForAcceptedOperationsForDrainAsync,
            runtime.WaitForShutdownActorHandoffsAsync,
            runtime.TryDrainSpotsAsync,
            runtime.DrainRelocationWorkloadsAsync,
            runtime.DrainStreamSessionsAsync,
            autoConnect is null
                ? static _ => ValueTask.CompletedTask
                : autoConnect.FreezeOwnerWritesAsync,
            locationRuntime is null
                ? static _ => ValueTask.CompletedTask
                : locationRuntime.CleanupOwnerForDrainAsync,
            runtime.GetDrainRemainderCounts,
            (wallTime, monotonicTime, token) =>
                runtime.StopAsync(
                    wallTime,
                    monotonicTime,
                    token,
                    deferTelemetryRetirement: true,
                    spotCloseSignal: runtime.ShutdownDeadlineToken
                ),
            token => runtime.ForceStopAsync(token, deferTelemetryRetirement: true),
            autoConnect is null
                ? static _ => ValueTask.CompletedTask
                : runtime
                    .Services.GetRequiredService<ZLinkAutoConnectLifecycleCoordinator>()
                    .StopAsync,
            locationRuntime is null
                ? static _ => ValueTask.CompletedTask
                : locationRuntime.StopAsync,
            runtime.CaptureRelocationAdmissionFence,
            runtime.TryAcquireRelocationRollbackLease,
            runtime.TryReopenRetireAdmissionsAfterRollback
        );
}
