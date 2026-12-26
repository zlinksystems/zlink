using System.Diagnostics;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Execution;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Host;

internal sealed class ZLinkFrameworkMaintenanceRuntime
    : IZLinkFrameworkRuntime,
        IZLinkRuntimeTerminalFailureSink,
        IDisposable
{
    private readonly IZLinkRuntimeFailureReporter _failureReporter;

    // The Shutdown default deadline: a stop call without a deadline uses it.
    internal static readonly TimeSpan DefaultDeadline = TimeSpan.FromSeconds(30);

    private readonly ZLinkDrainCoordinator _lifecycle;
    private readonly ZLinkFrameworkHostLifecycleState _hostLifecycle;
    private readonly Func<
        ZLinkFrameworkRelocationMode,
        long,
        CancellationToken,
        ValueTask<ZLinkFrameworkRelocationReason?>
    > _relocationPreflight;
    private readonly Func<CancellationToken, ValueTask<bool>> _publishRelocating;
    private readonly long _sourceApplicationVersion;
    private readonly IDisposable _metricRegistration;
    private readonly IDisposable _capacityMetricRegistration;
    private readonly Func<bool> _acceptingWorkSnapshot;
    private readonly Func<ZLinkHostCapacityStatus?> _capacitySnapshot;
    private readonly Func<bool> _safeToShutdownSnapshot;
    private readonly Func<bool> _flowCaptureEnabled;
    private readonly Action? _resetCapacityMetrics;
    private readonly Func<ZLinkListenerKind, string, ZLinkListenerStatus> _listenerStatus;
    private readonly ILogger<ZLinkFrameworkMaintenanceRuntime>? _logger;
    private readonly ZLinkTelemetrySubmission _telemetrySubmission;
    private readonly ZLinkStateLane _lane = new();
    private readonly List<ZLinkObservationQueue<ZLinkFrameworkRuntimeStatus>> _observers = [];

    private Task<ZLinkFrameworkRelocationResult>? _relocationOperation;
    private Task<ZLinkFrameworkTerminationResult>? _shutdownOperation;
    private CancellationTokenSource? _relocationCancellation = new();
    private ZLinkFrameworkRuntimeState? _relocationOriginState;
    private ZLinkFrameworkRelocationResult? _relocationResult;
    private ZLinkFrameworkTerminationResult? _terminationResult;
    private DateTimeOffset? _deadline;
    private ZLinkFrameworkRelocationMode? _activeMode;
    private long? _activeTargetVersion;
    private ZLinkFrameworkRuntimeStatus? _publishedStatus;
    private int _disposed;

    internal ZLinkFrameworkMaintenanceRuntime(
        IZLinkRuntimeFailureReporter failureReporter,
        ZLinkDrainCoordinator lifecycle,
        ZLinkFrameworkHostLifecycleState hostLifecycle,
        Func<
            ZLinkFrameworkRelocationMode,
            long,
            CancellationToken,
            ValueTask<ZLinkFrameworkRelocationReason?>
        > relocationPreflight,
        Func<CancellationToken, ValueTask<bool>> publishRelocating,
        Func<ZLinkListenerKind, string, ZLinkListenerStatus> listenerStatus,
        long sourceApplicationVersion = 0,
        Func<bool>? acceptingWorkSnapshot = null,
        Func<ZLinkHostCapacityStatus?>? capacitySnapshot = null,
        Action? resetCapacityMetrics = null,
        ILogger<ZLinkFrameworkMaintenanceRuntime>? logger = null,
        Func<bool>? safeToShutdownSnapshot = null,
        Action<Action>? subscribeSafeToShutdownChanged = null,
        Func<bool>? flowCaptureEnabled = null,
        ZLinkTelemetrySubmission? telemetrySubmission = null
    )
    {
        _failureReporter = failureReporter;
        _lifecycle = lifecycle;
        _hostLifecycle = hostLifecycle;
        _relocationPreflight = relocationPreflight;
        _publishRelocating = publishRelocating;
        _sourceApplicationVersion = sourceApplicationVersion;
        _acceptingWorkSnapshot = acceptingWorkSnapshot ?? (() => true);
        _capacitySnapshot = capacitySnapshot ?? (() => null);
        _safeToShutdownSnapshot = safeToShutdownSnapshot ?? (() => true);
        _flowCaptureEnabled = flowCaptureEnabled ?? (() => false);
        _resetCapacityMetrics = resetCapacityMetrics;
        _listenerStatus = listenerStatus;
        _logger = logger;
        _telemetrySubmission = telemetrySubmission ?? new ZLinkTelemetrySubmission();
        _metricRegistration = ZLinkRuntimeMetrics.RegisterHostState(() =>
            HostStateMetricValue(_hostLifecycle.State)
        );
        _capacityMetricRegistration = ZLinkRuntimeMetrics.RegisterHostCapacity(_capacitySnapshot);
        //  Spec 30 §11: SafeToShutdown is confirmed by "상태 조회·변화 관찰"
        //  (status query and change observation), not by polling alone —
        //  ObserveAsync subscribers must see the flip even though it isn't
        //  a host-state transition. subscribeSafeToShutdownChanged wires
        //  this republish without this class depending on the concrete
        //  relocation runtime type.
        if (subscribeSafeToShutdownChanged is not null)
        {
            void OnSafeToShutdownChanged()
            {
                RunState(() =>
                {
                    if (Volatile.Read(ref _disposed) != 0)
                        return;
                    PublishUnderLock();
                });
            }
            subscribeSafeToShutdownChanged(OnSafeToShutdownChanged);
        }
    }

    public ZLinkListenerStatus GetListenerStatus(ZLinkListenerKind kind, string name) =>
        _listenerStatus(kind, name);

    public ZLinkFrameworkRuntimeStatus Status
    {
        get { return RunState(() => PublishUnderLock()); }
    }

    public void ResetCapacityMetrics()
    {
        ThrowIfDisposed();
        var reset =
            _resetCapacityMetrics
            ?? throw new InvalidOperationException(
                "The Framework host-capacity runtime is not active."
            );
        reset();
    }

    internal void MarkServing()
    {
        RunState(() =>
        {
            if (_hostLifecycle.State == ZLinkFrameworkRuntimeState.Preparing)
                TransitionUnderLock(ZLinkFrameworkRuntimeState.Serving);
        });
    }

    internal void MarkError()
    {
        RunState(() =>
        {
            if (_hostLifecycle.State != ZLinkFrameworkRuntimeState.Stopped)
                TransitionUnderLock(ZLinkFrameworkRuntimeState.Error);
        });
    }

    void IZLinkRuntimeTerminalFailureSink.SealError(Exception error)
    {
        ArgumentNullException.ThrowIfNull(error);
        MarkError();
    }

    public async IAsyncEnumerable<ZLinkObservedStatus<ZLinkFrameworkRuntimeStatus>> ObserveAsync(
        [EnumeratorCancellation] CancellationToken cancellationToken = default
    )
    {
        var observer = RunState(() =>
        {
            ThrowIfDisposed();
            var initial = PublishUnderLock();
            var subscription = new ZLinkObservationQueue<ZLinkFrameworkRuntimeStatus>(
                initial,
                IsTerminal(initial),
                static _ => "framework-runtime"
            );
            _observers.Add(subscription);
            return subscription;
        });
        try
        {
            await foreach (
                var status in observer.ReadAllAsync(cancellationToken).ConfigureAwait(false)
            )
                yield return status;
        }
        finally
        {
            RunState(() => _observers.Remove(observer));
        }
    }

    public ValueTask<ZLinkFrameworkRelocationResult> RelocateAsync(
        ZLinkFrameworkRelocationOptions options,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(options);
        var (effectiveTargetVersion, timeout) = Validate(options);

        Task<ZLinkFrameworkRelocationResult>? operation = null;
        ZLinkFrameworkRelocationResult? immediate = null;
        RunState(() =>
        {
            ThrowIfDisposed();
            if (
                _shutdownOperation is not null
                || _hostLifecycle.State
                    is ZLinkFrameworkRuntimeState.Draining
                        or ZLinkFrameworkRuntimeState.Stopped
            )
            {
                if (
                    _relocationResult is { } shutdownCompleted
                    && Matches(shutdownCompleted, options.Mode, effectiveTargetVersion)
                )
                {
                    immediate = shutdownCompleted;
                    return;
                }
                immediate = Blocked(
                    options.Mode,
                    effectiveTargetVersion,
                    ZLinkFrameworkRelocationReason.ShutdownRequested
                );
                return;
            }
            if (_relocationOperation is not null)
            {
                if (_activeMode != options.Mode || _activeTargetVersion != effectiveTargetVersion)
                {
                    immediate = Blocked(
                        options.Mode,
                        effectiveTargetVersion,
                        ZLinkFrameworkRelocationReason.OperationInProgress
                    );
                    return;
                }
                operation = _relocationOperation;
            }
            else
            {
                if (
                    _hostLifecycle.State == ZLinkFrameworkRuntimeState.Relocated
                    && _relocationResult is { } completed
                )
                {
                    immediate = completed;
                    return;
                }
                if (_hostLifecycle.State != ZLinkFrameworkRuntimeState.Serving)
                {
                    immediate = Blocked(
                        options.Mode,
                        effectiveTargetVersion,
                        ZLinkFrameworkRelocationReason.RuntimeNotReady
                    );
                    return;
                }
                _relocationOriginState = _hostLifecycle.State;
                _relocationResult = null;
                _activeMode = options.Mode;
                _activeTargetVersion = effectiveTargetVersion;
                _deadline = DateTimeOffset.UtcNow + timeout;
                var relocationFlow = _flowCaptureEnabled() ? ZLinkFlowContext.Current : null;
                using (ExecutionContext.SuppressFlow())
                    _relocationOperation = ExecuteRelocationAsync(
                        options.Mode,
                        effectiveTargetVersion,
                        Stopwatch.GetElapsedTime(0) + timeout,
                        _relocationCancellation!.Token,
                        relocationFlow
                    );
                operation = _relocationOperation;
            }
        });
        if (immediate is { } result)
            return ValueTask.FromResult(result);
        return new ValueTask<ZLinkFrameworkRelocationResult>(
            operation!.WaitAsync(cancellationToken)
        );
    }

    internal CancellationToken ShutdownCancellationToken => _lifecycle.ShutdownCancellationToken;

    internal void RequestStartupCancellation() => _lifecycle.RequestShutdown(DefaultDeadline);

    internal ValueTask<ZLinkFrameworkTerminationResult> ShutdownAfterStartupFailureAsync(
        ZLinkDrainForceReason reason
    ) => ShutdownCoreAsync(null, CancellationToken.None, reason);

    public ValueTask<ZLinkFrameworkTerminationResult> ShutdownAsync(
        TimeSpan? deadline = null,
        CancellationToken cancellationToken = default
    ) => ShutdownCoreAsync(deadline, cancellationToken, null);

    private ValueTask<ZLinkFrameworkTerminationResult> ShutdownCoreAsync(
        TimeSpan? deadline,
        CancellationToken cancellationToken,
        ZLinkDrainForceReason? forcedReason
    )
    {
        var timeout = deadline ?? DefaultDeadline;
        if (timeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(
                nameof(deadline),
                deadline,
                "Shutdown deadline must be greater than zero."
            );

        Task<ZLinkFrameworkTerminationResult>? operation = null;
        CancellationTokenSource? relocationCancellation = null;
        ZLinkFrameworkTerminationResult? immediate = null;
        RunState(() =>
        {
            ThrowIfDisposed();
            if (_terminationResult is { } completed)
            {
                immediate = completed;
                return;
            }
            if (_shutdownOperation is null)
            {
                _lifecycle.RequestShutdown(timeout);
                _deadline = _lifecycle.ShutdownDeadline ?? DateTimeOffset.UtcNow + timeout;
                TransitionUnderLock(ZLinkFrameworkRuntimeState.Draining);
                relocationCancellation = _relocationCancellation;
                _relocationCancellation = null;
                using (ExecutionContext.SuppressFlow())
                    _shutdownOperation = ExecuteShutdownAsync(
                        Stopwatch.GetElapsedTime(0) + timeout,
                        timeout,
                        forcedReason
                    );
            }
            operation = _shutdownOperation;
        });
        if (immediate is { } completed)
            return ValueTask.FromResult(completed);
        using (relocationCancellation)
            relocationCancellation?.Cancel();
        return new ValueTask<ZLinkFrameworkTerminationResult>(
            operation!.WaitAsync(cancellationToken)
        );
    }

    private async Task<ZLinkFrameworkRelocationResult> ExecuteRelocationAsync(
        ZLinkFrameworkRelocationMode mode,
        long targetApplicationVersion,
        TimeSpan absoluteDeadline,
        CancellationToken shutdownCancellation,
        ZLinkFlowValue? relocationFlow
    )
    {
        await Task.Yield();
        using var flowScope = relocationFlow is { } capturedFlow
            ? ZLinkFlowContext.EnterExisting(capturedFlow.FlowId, capturedFlow.Origin)
            : default;
        var metricStarted = ZLinkRuntimeMetrics.StartHostRelocation(
            mode == ZLinkFrameworkRelocationMode.PlannedMaintenance
                ? "planned_maintenance"
                : "rolling_update"
        );
        using var deadline = CreateDeadline(absoluteDeadline);
        using var operationCancellation = CancellationTokenSource.CreateLinkedTokenSource(
            deadline.Token,
            shutdownCancellation
        );
        ZLinkFrameworkRelocationReason? blocker;
        try
        {
            blocker = await _relocationPreflight(
                    mode,
                    targetApplicationVersion,
                    operationCancellation.Token
                )
                .ConfigureAwait(false);
            if (shutdownCancellation.IsCancellationRequested)
                blocker = ZLinkFrameworkRelocationReason.ShutdownRequested;
        }
        catch (OperationCanceledException) when (shutdownCancellation.IsCancellationRequested)
        {
            //  세 catch가 서로 다른 이유를 만들지만 밖에서는 결과만 보이므로
            //  어느 것이 탔는지 알 수 없다. 조사할 때마다 여기에 계측을 다시
            //  심게 되어 표시를 남긴다.
            ZLinkFrameworkDebugLog.SpotDiscovery($"relocation_preflight_blocked path=shutdown");
            blocker = ZLinkFrameworkRelocationReason.ShutdownRequested;
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested)
        {
            ZLinkFrameworkDebugLog.SpotDiscovery($"relocation_preflight_blocked path=deadline");
            blocker = ZLinkFrameworkRelocationReason.DeadlineExceeded;
        }
        catch (Exception error)
        {
            _failureReporter.ReportRuntimeTaskException(nameof(ExecuteRelocationAsync), error);
            blocker = ZLinkFrameworkRelocationReason.StoreUnavailable;
        }
        if (blocker is { } preflightBlocker)
            return CompleteBlocked(mode, targetApplicationVersion, preflightBlocker, metricStarted);

        bool published;
        try
        {
            published = await _publishRelocating(operationCancellation.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (shutdownCancellation.IsCancellationRequested)
        {
            return CompleteBlocked(
                mode,
                targetApplicationVersion,
                ZLinkFrameworkRelocationReason.ShutdownRequested,
                metricStarted
            );
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested)
        {
            return CompleteBlocked(
                mode,
                targetApplicationVersion,
                ZLinkFrameworkRelocationReason.DeadlineExceeded,
                metricStarted
            );
        }
        catch (ZLinkRetiringPublicationRollbackException publicationFailure)
        {
            var lease = _telemetrySubmission.Current;
            var ownsTermination = false;
            try
            {
                _failureReporter.ReportRuntimeTaskException(
                    nameof(ExecuteRelocationAsync),
                    publicationFailure
                );
                try
                {
                    await _lifecycle
                        .ForceStopAsync(
                            ZLinkDrainForceReason.TeardownFailed,
                            TimeSpan.FromSeconds(2)
                        )
                        .ConfigureAwait(false);
                }
                catch (Exception cleanupFailure)
                {
                    _failureReporter.ReportRuntimeTaskException(
                        nameof(ExecuteRelocationAsync),
                        cleanupFailure
                    );
                }
                var publicationResult = CompleteForceStoppedRelocation(
                    mode,
                    targetApplicationVersion,
                    ZLinkFrameworkRelocationReason.RelocationFailed,
                    metricStarted,
                    shutdownCancellation
                );
                ownsTermination =
                    publicationResult.Reason != ZLinkFrameworkRelocationReason.ShutdownRequested;
                return publicationResult;
            }
            finally
            {
                if (ownsTermination)
                    lease.Dispose();
            }
        }
        catch (Exception error)
        {
            _failureReporter.ReportRuntimeTaskException(nameof(ExecuteRelocationAsync), error);
            return CompleteBlocked(
                mode,
                targetApplicationVersion,
                ZLinkFrameworkRelocationReason.StoreUnavailable,
                metricStarted
            );
        }
        if (!published)
            return CompleteBlocked(
                mode,
                targetApplicationVersion,
                ZLinkFrameworkRelocationReason.StoreUnavailable,
                metricStarted
            );

        var startBlocker = RunState(() =>
        {
            if (_shutdownOperation is not null || shutdownCancellation.IsCancellationRequested)
                return (ZLinkFrameworkRelocationReason?)
                    ZLinkFrameworkRelocationReason.ShutdownRequested;
            if (_hostLifecycle.State != ZLinkFrameworkRuntimeState.Serving)
                return ZLinkFrameworkRelocationReason.RuntimeNotReady;
            TransitionUnderLock(ZLinkFrameworkRuntimeState.Relocating);
            return null;
        });
        if (startBlocker is { } blockerReason)
            return CompleteBlocked(
                mode,
                targetApplicationVersion,
                blockerReason,
                metricStarted,
                restoreServing: false
            );

        ZLinkDrainResult result;
        try
        {
            var remaining = absoluteDeadline - Stopwatch.GetElapsedTime(0);
            if (remaining <= TimeSpan.Zero)
                remaining = TimeSpan.FromTicks(1);
            result = await _lifecycle
                .DrainAsync(
                    ZLinkFrameworkLifecycleIntent.Relocate,
                    remaining,
                    () => MarkRelocated(mode, targetApplicationVersion),
                    CancellationToken.None
                )
                .ConfigureAwait(false);
        }
        catch (Exception error)
        {
            _failureReporter.ReportRuntimeTaskException(nameof(ExecuteRelocationAsync), error);
            result = new ForceStopped(ZLinkDrainForceReason.RelocationFailed);
        }

        if (result is DrainBlocked blocked)
            return CompleteBlocked(mode, targetApplicationVersion, blocked.Reason, metricStarted);
        if (result is ForceStopped forced)
            return CompleteForceStoppedRelocation(
                mode,
                targetApplicationVersion,
                ZLinkFrameworkRelocationReason.RelocationFailed,
                metricStarted,
                shutdownCancellation,
                MapTerminationReason(forced.Reason)
            );
        if (result is not Drained)
        {
            var shutdownRequested = RunState(() =>
            {
                if (_shutdownOperation is not null || shutdownCancellation.IsCancellationRequested)
                    return true;
                TransitionUnderLock(ZLinkFrameworkRuntimeState.Error);
                return false;
            });
            return CompleteBlocked(
                mode,
                targetApplicationVersion,
                shutdownRequested
                    ? ZLinkFrameworkRelocationReason.ShutdownRequested
                    : ZLinkFrameworkRelocationReason.RelocationFailed,
                metricStarted,
                restoreServing: false
            );
        }

        ZLinkFrameworkRelocationResult? committed = null;
        var won = RunState(() =>
        {
            if (
                _relocationResult is { Outcome: ZLinkFrameworkRelocationOutcome.Relocated } existing
                && Matches(existing, mode, targetApplicationVersion)
            )
            {
                committed = existing;
                if (_shutdownOperation is null)
                    _deadline = null;
                _activeMode = null;
                _activeTargetVersion = null;
                _relocationOperation = null;
                _relocationOriginState = null;
                LogRelocationChanged(existing);
                RecordRelocationCompletion(metricStarted, existing);
                return true;
            }
            return false;
        });
        if (!won)
            return CompleteBlocked(
                mode,
                targetApplicationVersion,
                ZLinkFrameworkRelocationReason.ShutdownRequested,
                metricStarted,
                restoreServing: false
            );
        return committed!.Value;
    }

    private async Task<ZLinkFrameworkTerminationResult> ExecuteShutdownAsync(
        TimeSpan absoluteDeadline,
        TimeSpan teardownBound,
        ZLinkDrainForceReason? forcedReason
    )
    {
        // Runtime teardown can finish before the drain and termination records are submitted.
        using var lease = _telemetrySubmission.Current;
        await Task.Yield();
        var metricStarted = ZLinkRuntimeMetrics.StartHostShutdown();
        var shutdownToken = _lifecycle.ShutdownCancellationToken;
        using var fallbackDeadline = shutdownToken.CanBeCanceled
            ? null
            : CreateDeadline(absoluteDeadline);
        var deadlineToken = fallbackDeadline?.Token ?? shutdownToken;

        var relocation = RunState(() => _relocationOperation);
        ZLinkDrainResult drained;
        try
        {
            if (forcedReason is { } reason)
            {
                drained = await _lifecycle
                    .ForceStopAsync(reason, teardownBound, deadlineToken)
                    .ConfigureAwait(false);
            }
            else
            {
                if (relocation is not null)
                    await relocation.WaitAsync(deadlineToken).ConfigureAwait(false);
                deadlineToken.ThrowIfCancellationRequested();
                var remaining = fallbackDeadline is null
                    ? teardownBound
                    : absoluteDeadline - Stopwatch.GetElapsedTime(0);
                if (remaining <= TimeSpan.Zero)
                {
                    fallbackDeadline?.Cancel();
                    throw new OperationCanceledException(deadlineToken);
                }
                drained = await _lifecycle
                    .DrainAsync(
                        ZLinkFrameworkLifecycleIntent.Shutdown,
                        remaining,
                        cancellationToken: CancellationToken.None
                    )
                    .ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException exception)
            when (exception.CancellationToken == deadlineToken)
        {
            drained = await _lifecycle
                .ForceStopAsync(
                    ZLinkDrainForceReason.DeadlineExceeded,
                    teardownBound,
                    deadlineToken
                )
                .ConfigureAwait(false);
        }
        catch (Exception error)
        {
            _failureReporter.ReportRuntimeTaskException(nameof(ExecuteShutdownAsync), error);
            drained = new ForceStopped(_lifecycle.ResolveForceReason(deadlineToken));
        }

        var result = drained switch
        {
            Drained => new ZLinkFrameworkTerminationResult(
                ZLinkFrameworkTerminationOutcome.Stopped,
                ZLinkFrameworkTerminationReason.None
            ),
            ForceStopped forced => new ZLinkFrameworkTerminationResult(
                ZLinkFrameworkTerminationOutcome.ForceStopped,
                MapTerminationReason(forced.Reason)
            ),
            _ => new ZLinkFrameworkTerminationResult(
                ZLinkFrameworkTerminationOutcome.ForceStopped,
                ZLinkFrameworkTerminationReason.TeardownFailed
            ),
        };
        _lifecycle.FinishShutdownDeadline();
        return RunState(() =>
        {
            _terminationResult = result;
            _deadline = null;
            TransitionUnderLock(ZLinkFrameworkRuntimeState.Stopped);
            LogTerminationChanged(result);
            metricStarted.Complete(
                result.Outcome,
                result.Reason == ZLinkFrameworkTerminationReason.None ? "none"
                    : result.Reason == ZLinkFrameworkTerminationReason.DeadlineExceeded
                        ? "deadline_exceeded"
                    : "teardown_failed"
            );
            return result;
        });
    }

    private void MarkRelocated(ZLinkFrameworkRelocationMode mode, long targetApplicationVersion)
    {
        RunState(() =>
        {
            if (
                _shutdownOperation is not null
                || _hostLifecycle.State != ZLinkFrameworkRuntimeState.Relocating
            )
                return;
            _relocationResult = new ZLinkFrameworkRelocationResult(
                mode,
                targetApplicationVersion,
                ZLinkFrameworkRelocationOutcome.Relocated,
                ZLinkFrameworkRelocationReason.None
            );
            TransitionUnderLock(ZLinkFrameworkRuntimeState.Relocated);
        });
    }

    private ZLinkFrameworkRelocationResult CompleteForceStoppedRelocation(
        ZLinkFrameworkRelocationMode mode,
        long targetApplicationVersion,
        ZLinkFrameworkRelocationReason reason,
        ZLinkRuntimeMetrics.ZLinkHostMetricOperation metricStarted,
        CancellationToken shutdownCancellation,
        ZLinkFrameworkTerminationReason terminationReason =
            ZLinkFrameworkTerminationReason.TeardownFailed
    ) =>
        RunState(() =>
        {
            if (_shutdownOperation is not null || shutdownCancellation.IsCancellationRequested)
                return CompleteBlockedUnderLock(
                    mode,
                    targetApplicationVersion,
                    ZLinkFrameworkRelocationReason.ShutdownRequested,
                    metricStarted,
                    restoreServing: false
                );
            return CompleteForceStoppedRelocationUnderLock(
                mode,
                targetApplicationVersion,
                reason,
                metricStarted,
                terminationReason
            );
        });

    private ZLinkFrameworkRelocationResult CompleteForceStoppedRelocationUnderLock(
        ZLinkFrameworkRelocationMode mode,
        long targetApplicationVersion,
        ZLinkFrameworkRelocationReason reason,
        ZLinkRuntimeMetrics.ZLinkHostMetricOperation metricStarted,
        ZLinkFrameworkTerminationReason terminationReason
    )
    {
        var result = Blocked(mode, targetApplicationVersion, reason);
        var termination = new ZLinkFrameworkTerminationResult(
            ZLinkFrameworkTerminationOutcome.ForceStopped,
            terminationReason
        );
        _relocationResult = result;
        _terminationResult = termination;
        _deadline = null;
        _activeMode = null;
        _activeTargetVersion = null;
        _relocationOperation = null;
        _relocationOriginState = null;
        TransitionUnderLock(ZLinkFrameworkRuntimeState.Stopped);
        LogRelocationChanged(result);
        LogTerminationChanged(termination);
        RecordRelocationCompletion(metricStarted, result);
        return result;
    }

    private ZLinkFrameworkRelocationResult CompleteBlocked(
        ZLinkFrameworkRelocationMode mode,
        long targetApplicationVersion,
        ZLinkFrameworkRelocationReason reason,
        ZLinkRuntimeMetrics.ZLinkHostMetricOperation metricStarted,
        bool restoreServing = true
    ) =>
        RunState(() =>
            CompleteBlockedUnderLock(
                mode,
                targetApplicationVersion,
                reason,
                metricStarted,
                restoreServing
            )
        );

    private ZLinkFrameworkRelocationResult CompleteBlockedUnderLock(
        ZLinkFrameworkRelocationMode mode,
        long targetApplicationVersion,
        ZLinkFrameworkRelocationReason reason,
        ZLinkRuntimeMetrics.ZLinkHostMetricOperation metricStarted,
        bool restoreServing
    )
    {
        var result = Blocked(mode, targetApplicationVersion, reason);
        var originState = _relocationOriginState ?? ZLinkFrameworkRuntimeState.Serving;
        if (reason == ZLinkFrameworkRelocationReason.ShutdownRequested)
            _relocationResult = result;
        if (_shutdownOperation is null)
            _deadline = null;
        _activeMode = null;
        _activeTargetVersion = null;
        _relocationOperation = null;
        _relocationOriginState = null;
        if (
            restoreServing
            && reason != ZLinkFrameworkRelocationReason.ShutdownRequested
            && _hostLifecycle.State == ZLinkFrameworkRuntimeState.Relocating
        )
            TransitionUnderLock(originState);
        else
            PublishUnderLock();
        LogRelocationChanged(result);
        if (reason != ZLinkFrameworkRelocationReason.ShutdownRequested)
        {
            PublishUnderLock(result);
        }
        RecordRelocationCompletion(metricStarted, result);
        return result;
    }

    private static ZLinkFrameworkTerminationReason MapTerminationReason(
        ZLinkDrainForceReason reason
    ) =>
        reason == ZLinkDrainForceReason.DeadlineExceeded
            ? ZLinkFrameworkTerminationReason.DeadlineExceeded
            : ZLinkFrameworkTerminationReason.TeardownFailed;

    private (long EffectiveTargetVersion, TimeSpan Timeout) Validate(
        ZLinkFrameworkRelocationOptions options
    )
    {
        if (!Enum.IsDefined(options.Mode))
            throw new ArgumentOutOfRangeException(nameof(options.Mode));
        var timeout = options.Deadline ?? DefaultDeadline;
        if (timeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(options.Deadline));

        return options.Mode switch
        {
            ZLinkFrameworkRelocationMode.PlannedMaintenance
                when options.TargetApplicationVersion is not null => throw new ArgumentException(
                "PlannedMaintenance does not accept TargetApplicationVersion.",
                nameof(options)
            ),
            ZLinkFrameworkRelocationMode.PlannedMaintenance => (_sourceApplicationVersion, timeout),
            ZLinkFrameworkRelocationMode.RollingUpdate
                when options.TargetApplicationVersion is not { } target
                    || target <= _sourceApplicationVersion => throw new ArgumentException(
                "RollingUpdate requires a target application version greater than the source version.",
                nameof(options)
            ),
            ZLinkFrameworkRelocationMode.RollingUpdate => (
                options.TargetApplicationVersion!.Value,
                timeout
            ),
            _ => throw new ArgumentOutOfRangeException(nameof(options.Mode)),
        };
    }

    private static ZLinkFrameworkRelocationResult Blocked(
        ZLinkFrameworkRelocationMode mode,
        long targetApplicationVersion,
        ZLinkFrameworkRelocationReason reason
    ) => new(mode, targetApplicationVersion, ZLinkFrameworkRelocationOutcome.Blocked, reason);

    private static bool Matches(
        ZLinkFrameworkRelocationResult result,
        ZLinkFrameworkRelocationMode mode,
        long targetApplicationVersion
    ) => result.Mode == mode && result.TargetApplicationVersion == targetApplicationVersion;

    private static CancellationTokenSource CreateDeadline(TimeSpan absoluteDeadline)
    {
        var remaining = absoluteDeadline - Stopwatch.GetElapsedTime(0);
        return new CancellationTokenSource(
            remaining > TimeSpan.Zero ? remaining : TimeSpan.FromTicks(1)
        );
    }

    private void TransitionUnderLock(ZLinkFrameworkRuntimeState state)
    {
        _hostLifecycle.TransitionTo(state);
        PublishUnderLock();
    }

    private ZLinkFrameworkRuntimeStatus PublishUnderLock(
        ZLinkFrameworkRelocationResult? relocationResult = null
    )
    {
        var previous = _publishedStatus;
        var state = _hostLifecycle.State;
        var accepting = state == ZLinkFrameworkRuntimeState.Serving && _acceptingWorkSnapshot();
        var status = new ZLinkFrameworkRuntimeStatus(
            state,
            state == ZLinkFrameworkRuntimeState.Serving,
            accepting,
            _deadline,
            relocationResult ?? _relocationResult,
            _terminationResult,
            previous?.Sequence ?? 0,
            previous?.ObservedAt ?? default,
            _capacitySnapshot() ?? default,
            _safeToShutdownSnapshot()
        );
        if (previous is not null && status == previous)
            return previous;

        status = status with
        {
            Sequence = checked(status.Sequence + 1),
            ObservedAt = DateTimeOffset.UtcNow,
        };
        _publishedStatus = status;
        foreach (var observer in _observers)
            observer.Publish(status, IsTerminal(status));
        return status;
    }

    private static bool IsTerminal(ZLinkFrameworkRuntimeStatus status) =>
        status.RelocationResult is not null || status.TerminationResult is not null;

    private void LogRelocationChanged(ZLinkFrameworkRelocationResult result)
    {
        if (_logger is null)
            return;

        _telemetrySubmission.LogDiagnostic(
            _logger,
            LogLevel.Information,
            null,
            "zlink.runtime.host.relocation_changed mode={Mode} targetApplicationVersion={TargetApplicationVersion} state={State} outcome={Outcome} reason={Reason}",
            result.Mode,
            result.TargetApplicationVersion,
            _hostLifecycle.State,
            result.Outcome,
            result.Reason
        );
    }

    private void LogTerminationChanged(ZLinkFrameworkTerminationResult result)
    {
        if (_logger is null)
            return;

        _telemetrySubmission.LogDiagnostic(
            _logger,
            LogLevel.Information,
            null,
            "zlink.runtime.host.termination_changed state={State} outcome={Outcome} reason={Reason}",
            _hostLifecycle.State,
            result.Outcome,
            result.Reason
        );
    }

    private static void RecordRelocationCompletion(
        ZLinkRuntimeMetrics.ZLinkHostMetricOperation started,
        ZLinkFrameworkRelocationResult result
    ) => started.Complete(result.Outcome, RelocationReasonMetricValue(result.Reason));

    private static string HostStateMetricValue(ZLinkFrameworkRuntimeState state) =>
        state switch
        {
            ZLinkFrameworkRuntimeState.Preparing => "preparing",
            ZLinkFrameworkRuntimeState.Serving => "serving",
            ZLinkFrameworkRuntimeState.Relocating => "relocating",
            ZLinkFrameworkRuntimeState.Relocated => "relocated",
            ZLinkFrameworkRuntimeState.Draining => "draining",
            ZLinkFrameworkRuntimeState.Stopped => "stopped",
            ZLinkFrameworkRuntimeState.Error => "error",
            _ => "error",
        };

    private static string RelocationReasonMetricValue(ZLinkFrameworkRelocationReason reason) =>
        reason switch
        {
            ZLinkFrameworkRelocationReason.None => "none",
            ZLinkFrameworkRelocationReason.TargetUnavailable => "target_unavailable",
            ZLinkFrameworkRelocationReason.StoreUnavailable => "store_unavailable",
            ZLinkFrameworkRelocationReason.RelocationDisabled => "relocation_disabled",
            ZLinkFrameworkRelocationReason.StateIncompatible => "state_incompatible",
            ZLinkFrameworkRelocationReason.DeadlineExceeded => "deadline_exceeded",
            ZLinkFrameworkRelocationReason.RelocationFailed => "relocation_failed",
            ZLinkFrameworkRelocationReason.RuntimeNotReady => "runtime_not_ready",
            ZLinkFrameworkRelocationReason.ManualTopologyUnsupported =>
                "manual_topology_unsupported",
            ZLinkFrameworkRelocationReason.ShutdownRequested => "shutdown_requested",
            ZLinkFrameworkRelocationReason.OperationInProgress => "operation_in_progress",
            _ => "relocation_failed",
        };

    private void ThrowIfDisposed() =>
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

    private T RunState<T>(Func<T> operation) => AwaitStateLane(_lane.RunAsync(operation));

    private void RunState(Action operation) => AwaitStateLane(_lane.RunAsync(operation));

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;
        RunState(() =>
        {
            _relocationCancellation?.Dispose();
            _relocationCancellation = null;
            foreach (var observer in _observers)
                observer.Complete();
            _observers.Clear();
        });
        _metricRegistration.Dispose();
        _capacityMetricRegistration.Dispose();
    }
}
