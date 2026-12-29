using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.Runtime.Host;

internal enum ZLinkFrameworkLifecycleIntent
{
    Relocate = 0,
    Shutdown = 1,
}

internal enum ZLinkDrainState
{
    Serving = 0,
    Draining = 1,
    Drained = 2,
    ForceStopping = 3,
}

internal enum ZLinkDrainForceReason
{
    DeadlineExceeded = 0,
    DrainingStatePublishFailed = 1,
    OwnerCleanupFailed = 2,
    TeardownFailed = 3,
    RelocationFailed = 4,
}

internal abstract record ZLinkDrainResult
{
    private protected ZLinkDrainResult() { }
}

internal sealed record Drained : ZLinkDrainResult;

internal sealed record ForceStopped(
    ZLinkDrainForceReason Reason,
    bool HasCommitted = false,
    ulong CommittedUnitCount = 0
) : ZLinkDrainResult;

internal sealed record DrainBlocked(ZLinkFrameworkRelocationReason Reason) : ZLinkDrainResult;

internal sealed record RelocationErrored(
    ZLinkDrainForceReason Reason,
    bool HasCommitted = false,
    ulong CommittedUnitCount = 0
) : ZLinkDrainResult;

internal readonly record struct ZLinkUnfinishedOperation(string Name, string Owner);

internal enum ZLinkDrainExecutionDisposition
{
    Completed = 0,
    Blocked = 1,
    ForceStop = 2,
    RelocationError = 3,
}

internal readonly record struct ZLinkDrainExecutionResult
{
    private ZLinkDrainExecutionResult(
        ZLinkDrainExecutionDisposition disposition,
        ZLinkFrameworkRelocationReason? blockedReason,
        ZLinkDrainForceReason? forceReason,
        ulong committedUnitCount
    )
    {
        Disposition = disposition;
        BlockedReason = blockedReason;
        ForceReason = forceReason;
        CommittedUnitCount = committedUnitCount;
    }

    internal ZLinkDrainExecutionDisposition Disposition { get; }

    internal ZLinkFrameworkRelocationReason? BlockedReason { get; }

    internal ZLinkDrainForceReason? ForceReason { get; }

    internal ulong CommittedUnitCount { get; }

    internal bool HasCommitted => CommittedUnitCount != 0;

    internal static ZLinkDrainExecutionResult Completed(ulong committedUnitCount = 0) =>
        new(ZLinkDrainExecutionDisposition.Completed, null, null, committedUnitCount);

    internal static ZLinkDrainExecutionResult Blocked(
        ZLinkFrameworkRelocationReason reason,
        ulong committedUnitCount = 0
    ) => new(ZLinkDrainExecutionDisposition.Blocked, reason, null, committedUnitCount);

    internal static ZLinkDrainExecutionResult ForceStop(
        ZLinkDrainForceReason reason,
        ulong committedUnitCount = 0
    ) => new(ZLinkDrainExecutionDisposition.ForceStop, null, reason, committedUnitCount);

    internal static ZLinkDrainExecutionResult RelocationError(
        ZLinkDrainForceReason reason,
        ulong committedUnitCount = 0
    ) => new(ZLinkDrainExecutionDisposition.RelocationError, null, reason, committedUnitCount);
}

internal sealed class ZLinkDrainBlockedException(ZLinkFrameworkRelocationReason reason)
    : Exception($"The Relocate operation was blocked before its first relocation commit: {reason}.")
{
    internal ZLinkFrameworkRelocationReason Reason { get; } = reason;
}

internal interface IZLinkDrainExecutor
{
    CancellationToken ShutdownCancellationToken => CancellationToken.None;

    DateTimeOffset? ShutdownDeadline => null;

    void RequestShutdown(TimeSpan deadline) { }

    void FinishShutdownDeadline() { }

    ZLinkDrainForceReason ResolveForceReason(
        CancellationToken deadlineToken,
        ZLinkDrainForceReason failureReason = ZLinkDrainForceReason.TeardownFailed
    ) =>
        ZLinkFrameworkDrainExecutor.ResolveForceReason(
            hasHandedOffStoreCalls: false,
            deadlineExpired: deadlineToken.IsCancellationRequested,
            failureReason
        );

    ValueTask<ZLinkDrainForceReason?> ExecuteAsync(
        TimeSpan deadline,
        CancellationToken deadlineToken
    );

    ValueTask<ZLinkDrainForceReason?> ExecuteAsync(
        ZLinkFrameworkLifecycleIntent intent,
        TimeSpan deadline,
        CancellationToken deadlineToken
    ) => ExecuteAsync(deadline, deadlineToken);

    async ValueTask<ZLinkDrainForceReason?> ExecuteAsync(
        ZLinkFrameworkLifecycleIntent intent,
        TimeSpan deadline,
        Action? relocationDetached,
        CancellationToken deadlineToken
    )
    {
        var result = await ExecuteAsync(intent, deadline, deadlineToken).ConfigureAwait(false);
        if (result is null)
            relocationDetached?.Invoke();
        return result;
    }

    async ValueTask<ZLinkDrainExecutionResult> ExecuteWithProgressAsync(
        ZLinkFrameworkLifecycleIntent intent,
        TimeSpan deadline,
        Action? relocationDetached,
        CancellationToken deadlineToken
    )
    {
        var forceReason = await ExecuteAsync(intent, deadline, relocationDetached, deadlineToken)
            .ConfigureAwait(false);
        return forceReason is { } reason
            ? ZLinkDrainExecutionResult.ForceStop(reason)
            : ZLinkDrainExecutionResult.Completed();
    }

    ValueTask ForceStopAsync(ZLinkDrainForceReason reason, CancellationToken cancellationToken);
}

internal sealed class ZLinkDrainForceException(
    ZLinkDrainForceReason reason,
    IReadOnlyList<Exception> failures
)
    : Exception(
        $"Forced drain teardown failed with '{reason}'.",
        failures.Count == 1 ? failures[0] : new AggregateException(failures)
    )
{
    public ZLinkDrainForceReason Reason { get; } = reason;
}

internal sealed class ZLinkDrainCoordinator : IDisposable
{
    internal static readonly TimeSpan OwnerSnapshotTimeout = TimeSpan.FromMilliseconds(350);

    internal static readonly TimeSpan DefaultDeadline = TimeSpan.FromSeconds(30);

    private readonly ZLinkDrainAdmissionGate _admission;
    private readonly IZLinkDrainExecutor _executor;
    private readonly Func<bool> _flowCaptureEnabled;
    private readonly Func<ValueTask<IReadOnlyList<ZLinkUnfinishedOperation>>> _snapshotUnfinished;
    private readonly Action<string>? _traceUnfinished;
    private readonly ILogger<ZLinkDrainCoordinator>? _logger;
    private readonly ZLinkTelemetrySubmission _telemetrySubmission;
    private readonly ZLinkStateLane _lane = new();
    private readonly TaskCompletionSource<ZLinkDrainResult> _terminal = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private Task<ZLinkDrainResult>? _operation;
    private Task<ZLinkDrainResult>? _forceStopOperation;

    public ZLinkDrainCoordinator(
        ZLinkDrainAdmissionGate admission,
        IZLinkDrainExecutor executor,
        Func<bool>? flowCaptureEnabled = null,
        ILogger<ZLinkDrainCoordinator>? logger = null,
        Func<ValueTask<IReadOnlyList<ZLinkUnfinishedOperation>>>? snapshotUnfinished = null,
        Action<string>? traceUnfinished = null,
        ZLinkTelemetrySubmission? telemetrySubmission = null
    )
    {
        _admission = admission;
        _executor = executor;
        _flowCaptureEnabled = flowCaptureEnabled ?? AlwaysDisabled;
        _logger = logger;
        _telemetrySubmission = telemetrySubmission ?? new ZLinkTelemetrySubmission();
        _snapshotUnfinished =
            snapshotUnfinished
            ?? (static () => ValueTask.FromResult<IReadOnlyList<ZLinkUnfinishedOperation>>([]));
        _traceUnfinished = traceUnfinished;
    }

    internal void RequestShutdown(TimeSpan deadline)
    {
        if (deadline <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(deadline));
        _admission.BeginDrain(ZLinkDrainOwner.Shutdown);
        _executor.RequestShutdown(deadline);
    }

    internal CancellationToken ShutdownCancellationToken => _executor.ShutdownCancellationToken;

    internal DateTimeOffset? ShutdownDeadline => _executor.ShutdownDeadline;

    internal void FinishShutdownDeadline() => _executor.FinishShutdownDeadline();

    internal void SignalOutboundDraining() => _admission.SignalOutboundDraining();

    internal CancellationToken OutboundDrainingToken => _admission.OutboundDrainingToken;

    internal void ResetOutboundDrainingSignal() => _admission.ResetOutboundDrainingSignal();

    internal ZLinkDrainForceReason ResolveForceReason(
        CancellationToken deadlineToken,
        ZLinkDrainForceReason failureReason = ZLinkDrainForceReason.TeardownFailed
    ) => _executor.ResolveForceReason(deadlineToken, failureReason);

    public ValueTask<ZLinkDrainResult> DrainAsync(CancellationToken cancellationToken = default) =>
        DrainAsync(
            ZLinkFrameworkLifecycleIntent.Shutdown,
            DefaultDeadline,
            cancellationToken: cancellationToken
        );

    public async ValueTask<ZLinkDrainResult> DrainAsync(
        TimeSpan deadline,
        CancellationToken cancellationToken = default
    ) =>
        await DrainAsync(
                ZLinkFrameworkLifecycleIntent.Shutdown,
                deadline,
                cancellationToken: cancellationToken
            )
            .ConfigureAwait(false);

    internal async ValueTask<ZLinkDrainResult> DrainAsync(
        ZLinkFrameworkLifecycleIntent intent,
        TimeSpan deadline,
        Action? relocationDetached = null,
        CancellationToken cancellationToken = default
    )
    {
        if (deadline <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(
                nameof(deadline),
                deadline,
                "Drain deadline must be greater than zero."
            );

        var preparation = await _lane
            .RunAsync(() => PrepareOperation(intent, deadline, relocationDetached))
            .ConfigureAwait(false);
        preparation.Start?.Invoke();
        var operation = preparation.Operation;

        var result = await operation.WaitAsync(cancellationToken).ConfigureAwait(false);
        if (intent == ZLinkFrameworkLifecycleIntent.Relocate && result is Drained)
        {
            await _lane
                .RunAsync(() =>
                {
                    if (ReferenceEquals(_operation, operation))
                        _operation = null;
                })
                .ConfigureAwait(false);
        }
        return result;
    }

    private DrainOperationPreparation PrepareOperation(
        ZLinkFrameworkLifecycleIntent intent,
        TimeSpan deadline,
        Action? relocationDetached
    )
    {
        if (_operation is not null)
            return new DrainOperationPreparation(_operation, null);

        var completion = new TaskCompletionSource<ZLinkDrainResult>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        _operation = completion.Task;
        return new DrainOperationPreparation(
            _operation,
            () => StartSharedOperation(intent, deadline, relocationDetached, completion)
        );
    }

    private void StartSharedOperation(
        ZLinkFrameworkLifecycleIntent intent,
        TimeSpan deadline,
        Action? relocationDetached,
        TaskCompletionSource<ZLinkDrainResult> completion
    )
    {
        Action? effectiveRelocationDetached = relocationDetached;
        if (intent == ZLinkFrameworkLifecycleIntent.Shutdown)
        {
            _admission.BeginDrain(ZLinkDrainOwner.Shutdown);
        }
        else
        {
            effectiveRelocationDetached = () =>
            {
                _admission.BeginDrain(ZLinkDrainOwner.Relocation);
                relocationDetached?.Invoke();
            };
        }

        using (ExecutionContext.SuppressFlow())
            _ = Task.Run(async () =>
            {
                try
                {
                    completion.TrySetResult(
                        await ExecuteSharedAsync(intent, deadline, effectiveRelocationDetached)
                            .ConfigureAwait(false)
                    );
                }
                catch (Exception exception)
                {
                    completion.TrySetException(exception);
                }
            });
    }

    public async ValueTask<ZLinkDrainResult> AwaitDrainedAsync(
        CancellationToken cancellationToken = default
    )
    {
        return await _terminal.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    internal async ValueTask<ZLinkDrainResult> ForceStopAsync(
        ZLinkDrainForceReason reason,
        TimeSpan deadline,
        CancellationToken? cleanupToken = null
    )
    {
        if (deadline <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(deadline));
        _admission.BeginDrain(ZLinkDrainOwner.Shutdown);
        var effectiveToken = cleanupToken ?? ShutdownCancellationToken;
        using var fallbackDeadline = effectiveToken.CanBeCanceled
            ? null
            : new CancellationTokenSource(deadline);
        var forced = await ForceStopAsync(
                reason,
                deadline,
                hasCommitted: false,
                committedUnitCount: 0,
                cleanupToken: fallbackDeadline?.Token ?? effectiveToken
            )
            .ConfigureAwait(false);
        PublishTerminal(forced);
        return forced;
    }

    private async Task<ZLinkDrainResult> ExecuteSharedAsync(
        ZLinkFrameworkLifecycleIntent intent,
        TimeSpan deadline,
        Action? relocationDetached
    )
    {
        using var flow = ZLinkFlowContext.Enter(
            null,
            null,
            _flowCaptureEnabled(),
            ZLinkFlowOrigin.Lifecycle
        );
        var shutdownToken =
            intent == ZLinkFrameworkLifecycleIntent.Shutdown
                ? ShutdownCancellationToken
                : CancellationToken.None;
        using var deadlineSource = shutdownToken.CanBeCanceled
            ? null
            : new CancellationTokenSource(deadline);
        var deadlineToken = shutdownToken.CanBeCanceled ? shutdownToken : deadlineSource!.Token;
        ZLinkDrainResult result;
        try
        {
            TaskCompletionSource? detached = null;
            Action? observedRelocationDetached = relocationDetached;
            if (intent == ZLinkFrameworkLifecycleIntent.Relocate)
            {
                detached = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                observedRelocationDetached = () =>
                {
                    relocationDetached?.Invoke();
                    detached.TrySetResult();
                };
            }
            else
            {
                LogState(ZLinkDrainState.Draining);
            }

            var execution = _executor
                .ExecuteWithProgressAsync(
                    intent,
                    deadline,
                    observedRelocationDetached,
                    deadlineToken
                )
                .AsTask();
            if (detached is not null)
            {
                var first = await Task.WhenAny(detached.Task, execution).ConfigureAwait(false);
                if (ReferenceEquals(first, detached.Task))
                    LogState(ZLinkDrainState.Draining);
            }
            var executionResult = await execution.ConfigureAwait(false);
            result = executionResult.Disposition switch
            {
                ZLinkDrainExecutionDisposition.Completed => new Drained(),
                ZLinkDrainExecutionDisposition.Blocked => new DrainBlocked(
                    executionResult.BlockedReason ?? ZLinkFrameworkRelocationReason.RelocationFailed
                ),
                ZLinkDrainExecutionDisposition.RelocationError => new RelocationErrored(
                    executionResult.ForceReason ?? ZLinkDrainForceReason.RelocationFailed,
                    executionResult.HasCommitted,
                    executionResult.CommittedUnitCount
                ),
                ZLinkDrainExecutionDisposition.ForceStop => await ForceStopAsync(
                        executionResult.ForceReason ?? ZLinkDrainForceReason.TeardownFailed,
                        deadline,
                        executionResult.HasCommitted,
                        executionResult.CommittedUnitCount,
                        deadlineToken
                    )
                    .ConfigureAwait(false),
                _ => throw new InvalidOperationException(
                    "The drain execution returned an unknown disposition."
                ),
            };
        }
        catch (ZLinkDrainBlockedException blocked)
        {
            result = new DrainBlocked(blocked.Reason);
        }
        catch (Exception error)
            when (error is OperationCanceledException
                || ZLinkSpotClosingInvocation.IsDeadlineExceeded(error)
            )
        {
            result = await ForceStopAsync(
                    ZLinkSpotClosingInvocation.IsDeadlineExceeded(error)
                        ? _executor.ResolveForceReason(
                            deadlineToken,
                            ZLinkDrainForceReason.DeadlineExceeded
                        )
                        : _executor.ResolveForceReason(deadlineToken),
                    deadline,
                    cleanupToken: deadlineToken
                )
                .ConfigureAwait(false);
        }
        catch (Exception error)
        {
            _telemetrySubmission.LogDiagnostic(
                _logger,
                LogLevel.Error,
                error,
                "ZLink drain execution failed before terminal teardown."
            );
            result = await ForceStopAsync(
                    _executor.ResolveForceReason(deadlineToken),
                    deadline,
                    cleanupToken: deadlineToken
                )
                .ConfigureAwait(false);
        }

        if (result is DrainBlocked or RelocationErrored)
        {
            await _lane.RunAsync(() => _operation = null).ConfigureAwait(false);
            return result;
        }

        if (result is Drained && intent == ZLinkFrameworkLifecycleIntent.Shutdown)
            LogState(ZLinkDrainState.Drained);

        if (intent != ZLinkFrameworkLifecycleIntent.Relocate || result is not Drained)
        {
            PublishTerminal(result);
        }
        return result;
    }

    private async ValueTask<ZLinkDrainResult> ForceStopAsync(
        ZLinkDrainForceReason reason,
        TimeSpan deadline,
        bool hasCommitted = false,
        ulong committedUnitCount = 0,
        CancellationToken? cleanupToken = null
    )
    {
        RequestShutdown(deadline);
        var teardownToken = cleanupToken ?? ShutdownCancellationToken;
        var operation = await _lane
            .RunAsync(() =>
            {
                if (_forceStopOperation is not null)
                    return _forceStopOperation;

                using (ExecutionContext.SuppressFlow())
                    _forceStopOperation = Task.Run(() =>
                        ExecuteForceStopAsync(
                            reason,
                            teardownToken,
                            hasCommitted,
                            committedUnitCount
                        )
                    );
                _operation ??= _forceStopOperation;
                return _forceStopOperation;
            })
            .ConfigureAwait(false);
        return await operation.ConfigureAwait(false);
    }

    private async Task<ZLinkDrainResult> ExecuteForceStopAsync(
        ZLinkDrainForceReason reason,
        CancellationToken teardownToken,
        bool hasCommitted,
        ulong committedUnitCount
    )
    {
        if (reason == ZLinkDrainForceReason.DeadlineExceeded)
        {
            IReadOnlyList<ZLinkUnfinishedOperation> unfinished;
            try
            {
                var snapshotTask = _snapshotUnfinished().AsTask();
                if (
                    await Task.WhenAny(snapshotTask, Task.Delay(OwnerSnapshotTimeout))
                        .ConfigureAwait(false) != snapshotTask
                )
                {
                    unfinished = [new("owner snapshot pending", "framework-runtime")];
                }
                else
                {
                    unfinished = await snapshotTask.ConfigureAwait(false);
                }
            }
            catch (Exception error)
            {
                _telemetrySubmission.LogDiagnostic(
                    _logger,
                    LogLevel.Error,
                    error,
                    "ZLink drain owner snapshot failed."
                );
                unfinished = [new("owner snapshot unavailable", "framework-runtime")];
            }
            try
            {
                RecordUnfinished(unfinished);
            }
            catch (Exception error)
            {
                _telemetrySubmission.LogDiagnostic(
                    _logger,
                    LogLevel.Error,
                    error,
                    "ZLink drain unfinished operation record failed."
                );
            }
        }
        LogState(ZLinkDrainState.ForceStopping);
        try
        {
            await _executor.ForceStopAsync(reason, teardownToken).ConfigureAwait(false);
        }
        catch (ZLinkDrainForceException failure)
        {
            reason = _executor.ResolveForceReason(teardownToken, failure.Reason);
        }
        catch (Exception error)
        {
            _telemetrySubmission.LogDiagnostic(
                _logger,
                LogLevel.Error,
                error,
                "ZLink forced drain teardown failed."
            );
            reason = _executor.ResolveForceReason(teardownToken);
        }
        return new ForceStopped(reason, hasCommitted, committedUnitCount);
    }

    private void RecordUnfinished(IReadOnlyList<ZLinkUnfinishedOperation> unfinished)
    {
        var names =
            unfinished.Count == 0
                ? "none"
                : string.Join(
                    ", ",
                    unfinished.Select(static operation =>
                        $"{operation.Name} owner={operation.Owner}"
                    )
                );
        var message = $"runtime drain deadline exceeded; unfinished: {names}";
        if (_logger is not null)
            _telemetrySubmission.LogDiagnostic(
                _logger,
                LogLevel.Error,
                null,
                "{DrainUnfinished}",
                message
            );
        if (_flowCaptureEnabled())
            _traceUnfinished?.Invoke(message);
    }

    private void LogState(ZLinkDrainState state)
    {
        if (_logger is not null)
            _telemetrySubmission.LogDiagnostic(
                _logger,
                LogLevel.Information,
                null,
                "ZLink host lifecycle changed. state={State}",
                state
            );
    }

    private static bool AlwaysDisabled() => false;

    private readonly record struct DrainOperationPreparation(
        Task<ZLinkDrainResult> Operation,
        Action? Start
    );

    private void PublishTerminal(ZLinkDrainResult result)
    {
        _executor.FinishShutdownDeadline();
        _terminal.TrySetResult(result);
    }

    public void Dispose() => _executor.FinishShutdownDeadline();
}
