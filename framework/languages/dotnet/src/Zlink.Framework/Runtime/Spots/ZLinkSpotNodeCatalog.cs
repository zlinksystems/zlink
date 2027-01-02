using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Timers;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Spots;

internal enum ZLinkSpotRelocationPhase
{
    PerActorShells,
    Aggregates,
}

internal sealed class ZLinkSpotNodeCatalog(
    IServiceProvider services,
    ZLinkFrameworkRuntime runtime,
    ZLinkFrameworkRegistration frameworkRegistration,
    ZLinkSpotNodeRegistration registration,
    IZLinkBackendSpotNode node,
    string spotChannelName,
    ZLinkLocationLifecycle? lifecycle,
    ZLinkTimerScheduler timerScheduler,
    ZLinkActivationConcurrencyAdmission? activationAdmission = null
) : IAsyncDisposable
{
    // Idle eviction is maintenance work. Limit the amount of candidate
    // inspection in one tick so a large catalog cannot monopolize the
    // scheduler or delay application dispatch on the same node.
    internal const int IdleEvictionBatchSize = 64;

    private readonly ZLinkStateLane _lane = new();

    // Context Close must claim and post before its calling handler returns, even
    // when the catalog lane is busy. Claims outlive activation retirement.
    private readonly ConcurrentDictionary<
        (string SpotId, ulong Generation),
        TaskCompletionSource<bool>
    > _closes = new();
    private readonly CancellationTokenSource _idleEvictionStop = new();
    private readonly TimeSpan _instanceSpotIdleTimeout = registration.InstanceSpotIdleTimeout;
    private readonly ZLinkChannelName _spotChannelName = ZLinkChannelName.FromBoundary(
        spotChannelName,
        nameof(spotChannelName)
    );
    private Task? _disposeTask;
    internal Func<ValueTask> CloseRegistrationReleasedBeforeTerminal { get; set; } =
        static () => ValueTask.CompletedTask;
    internal Action? CloseTransactionJoined { get; set; }
    internal Action? ReadyFallbackWaitingForSource { get; set; }
    private Task? _idleEvictionTask;
    private ZLinkSpotId? _idleEvictionCursor;
    private int _idleEvictionStopped;
    private readonly ZLinkSpotActivationFactory _activationFactory = new(
        services,
        runtime,
        frameworkRegistration,
        registration,
        node,
        ZLinkChannelName.FromBoundary(spotChannelName, nameof(spotChannelName)).Value,
        timerScheduler
    );
    private readonly ZLinkActivationConcurrencyAdmission _activationAdmission =
        activationAdmission ?? new(registration.ActivationConcurrencyLimit);
    private readonly ZLinkSpotRetireScheduler? _retireScheduler = CreateRetireScheduler(
        services,
        runtime,
        frameworkRegistration,
        node
    );

    private readonly Dictionary<ZLinkSpotId, string> _instanceSpotTypes = [];
    private readonly Dictionary<ZLinkSpotId, ZLinkSpotActivation> _preparedSpots = [];
    private readonly Dictionary<Type, int> _generatedSpotCreations = [];
    private readonly Dictionary<ZLinkSpotId, PendingSpotCreation> _pending = [];
    private readonly Dictionary<ZLinkSpotId, ZLinkSpotActivation> _spots = [];
    private TaskCompletionSource? _creationsDrained;
    private int _activeCreations;
    private bool _closed;

    public IReadOnlyCollection<ZLinkSpotActivation> Spots =>
        AwaitStateLane(SnapshotActivationsAsync());

    internal ZLinkFrameworkRuntime Runtime => runtime;

    internal bool HasPendingIsolatedCreation(IReadOnlySet<ZLinkAuthorityKey> keys) =>
        AwaitStateLane(
            _lane.RunAsync(() =>
                _pending
                    .Keys.Concat(_preparedSpots.Keys)
                    .Any(id => keys.Contains(ZLinkAuthorityKeyCodec.EncodeSpot(id.Value)))
                || _closes.Keys.Any(pair =>
                    keys.Contains(ZLinkAuthorityKeyCodec.EncodeSpot(pair.SpotId))
                )
            )
        );

    /// <summary>Spots activated on this MeshNode, counted without copying the catalog.</summary>
    internal int ActiveSpotCount => AwaitStateLane(_lane.RunAsync(() => _spots.Count));

    internal ValueTask<string[]> SnapshotPendingCloseNamesAsync() =>
        _lane.RunAsync(() =>
            _closes
                .Where(static close => !close.Value.Task.IsCompleted)
                .Select(static close => close.Key.SpotId)
                .ToArray()
        );

    internal void StartIdleEviction()
    {
        if (_instanceSpotIdleTimeout <= TimeSpan.Zero)
            return;
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_idleEvictionTask is null)
                {
                    using (ExecutionContext.SuppressFlow())
                        _idleEvictionTask = RunIdleEvictionAsync();
                }
            })
        );
    }

    internal ZLinkInstanceSpotCatalogSnapshot InstanceSpotSnapshot(string stableType)
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                var active = _instanceSpotTypes.Count(entry =>
                    StringComparer.Ordinal.Equals(entry.Value, stableType)
                    && _spots.ContainsKey(entry.Key)
                );
                var activating = _pending.Values.Count(pending =>
                    IsStableTypeLocked(pending.SpotType, stableType)
                );
                activating += _preparedSpots.Values.Count(prepared =>
                    IsStableTypeLocked(prepared.Spot.GetType(), stableType)
                );
                activating += _generatedSpotCreations
                    .Where(entry => IsStableTypeLocked(entry.Key, stableType))
                    .Sum(static entry => entry.Value);
                var closing = _instanceSpotTypes.Count(entry =>
                    StringComparer.Ordinal.Equals(entry.Value, stableType)
                    && IsClosingLocked(entry.Key.Value)
                );
                return new ZLinkInstanceSpotCatalogSnapshot(
                    checked((ulong)active),
                    checked((ulong)activating),
                    checked((ulong)closing)
                );
            })
        );
    }

    internal async ValueTask<bool> TryDrainAsync(
        bool hostShutdown,
        DateTimeOffset deadline,
        CancellationToken cancellationToken
    )
    {
        var activations = await SnapshotActivationsAsync().ConfigureAwait(false);
        if (hostShutdown)
            await Task.WhenAll(activations.Select(CloseOneAsync)).ConfigureAwait(false);
        else
            foreach (var activation in activations)
                await CloseOneAsync(activation).ConfigureAwait(false);

        async Task CloseOneAsync(ZLinkSpotActivation activation)
        {
            //  Close의 반환값을 버리면 "닫으라고 했는데 안 닫혔다"를 구분할 수 없다.
            //  Spec 28 §178은 Shutdown이 "이미 수락한 work와 resource를 정리한다"고
            //  정하고, config-11 OBS-C4는 "Spot에 closing callback을 알린 뒤"를
            //  요구한다. Member actor가 남았다고 close를 거부하면 그 callback조차
            //  불리지 않고 drain 루프가 deadline만 태운다.
            var closed = await CloseCoreAsync(
                    activation.SpotId,
                    hostShutdown ? deadline : null,
                    releaseLocation: true,
                    //  Shutdown만 member를 가진 채 닫는다. Relocate 배수는 actor를
                    //  옮긴 뒤 닫아야 하므로 가드를 유지해야 한다.
                    requireNoActors: !hostShutdown,
                    hostShutdown
                        ? ZLinkSpotCloseReason.HostShutdown
                        : ZLinkSpotCloseReason.ExplicitClose,
                    cancellationToken,
                    closingDeadline: hostShutdown ? runtime.ShutdownClosingDeadline : null
                )
                .ConfigureAwait(false);
            if (!closed)
                Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"spot_close_refused spot={activation.SpotId}"
                );
        }

        return await _lane
            .RunAsync(() =>
            {
                //  Drain 루프는 이 bool만 보고 다시 돈다. 안 닫히는 spot이 무엇인지
                //  남기지 않으면 deadline 소진의 이유를 밖에서 알 수 없다.
                if (_spots.Count != 0)
                    Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                        $"spot_drain_pending count={_spots.Count} spots={string.Join(",", _spots.Keys)}"
                    );
                return _spots.Count == 0;
            })
            .ConfigureAwait(false);
    }

    internal async ValueTask<ZLinkFrameworkRelocationReason?> PreflightRetireAsync(
        ZLinkRetirePreflightPlan plan,
        ZLinkRelocationTargetSelection selection,
        CancellationToken cancellationToken
    )
    {
        var units = await _lane
            .RunAsync(() =>
            {
                if (_spots.Count == 0)
                    return ((ZLinkSpotActivation Activation, bool Instance)[]?)null;
                if (_retireScheduler is null)
                    return Array.Empty<(ZLinkSpotActivation Activation, bool Instance)>();
                return _spots
                    .Values.Where(static activation =>
                        activation.GetRelocationDecision().Eligibility
                        != ZLinkRelocationEligibility.Skip
                    )
                    .Select(activation =>
                        (activation, _instanceSpotTypes.ContainsKey(activation.SpotId))
                    )
                    .ToArray();
            })
            .ConfigureAwait(false);
        if (units is null || units.Length == 0 && _retireScheduler is not null)
            return null;
        if (_retireScheduler is null)
            return ZLinkFrameworkRelocationReason.RelocationDisabled;
        return await _retireScheduler
            .PreflightAsync(units, plan, selection, cancellationToken)
            .ConfigureAwait(false);
    }

    internal async ValueTask<ZLinkSpotDrainResult> TryRelocateForRetireAsync(
        ZLinkRelocationTargetSelection selection,
        ZLinkSpotRelocationPhase phase,
        CancellationToken cancellationToken,
        DateTimeOffset? absoluteDeadline = null
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var units = await _lane
            .RunAsync(() =>
            {
                if (_spots.Count == 0)
                    return ((ZLinkSpotActivation Activation, bool Instance)[]?)null;
                //  Preflight(같은 파일의 RelocationDisabled 분기)와 같은 판정이다.
                //  Scheduler가 없으면 다시 불러도 결과가 달라지지 않는다.
                if (_retireScheduler is null)
                    return Array.Empty<(ZLinkSpotActivation Activation, bool Instance)>();
                return _spots
                    .Values.Where(static activation =>
                        activation.GetRelocationDecision().Eligibility
                        != ZLinkRelocationEligibility.Skip
                    )
                    .Select(activation =>
                        (
                            Activation: activation,
                            Instance: _instanceSpotTypes.ContainsKey(activation.SpotId)
                        )
                    )
                    .Where(unit =>
                        phase == ZLinkSpotRelocationPhase.PerActorShells
                            ? !unit.Instance
                                && unit.Activation.ExecutionMode
                                    == ZLinkUserSpotExecutionMode.PerActor
                            : unit.Instance
                                || unit.Activation.ExecutionMode
                                    != ZLinkUserSpotExecutionMode.PerActor
                    )
                    .ToArray();
            })
            .ConfigureAwait(false);
        if (units is null)
            return new ZLinkSpotDrainResult(
                true,
                0,
                null,
                ZLinkRelocationCommitKnowledge.NotCommitted,
                true
            );
        if (_retireScheduler is null)
            return new ZLinkSpotDrainResult(
                false,
                0,
                ZLinkFrameworkRelocationReason.RelocationDisabled,
                ZLinkRelocationCommitKnowledge.NotCommitted,
                true
            );
        if (units.Length == 0)
            return new ZLinkSpotDrainResult(
                true,
                0,
                null,
                ZLinkRelocationCommitKnowledge.NotCommitted,
                true
            );

        var deadline =
            absoluteDeadline
            ?? frameworkRegistration.TimeProvider.GetUtcNow()
                + units
                    .Select(static unit => unit.Activation.DefaultRequestTimeout)
                    .DefaultIfEmpty(TimeSpan.FromSeconds(30))
                    .Max();
        var moves = units.Select(unit => RelocateAsync(unit).AsTask()).ToArray();
        var outcomes = await Task.WhenAll(moves).ConfigureAwait(false);
        var committedUnitCount = checked(
            (ulong)outcomes.Sum(static outcome => checked((long)outcome.Result.CommittedUnitCount))
        );
        var authorityError = outcomes.Any(static outcome => outcome.AuthorityError);
        var terminal = outcomes.FirstOrDefault(static outcome =>
            outcome.AuthorityError
            && outcome.Result.Outcome == ZLinkRelocationUnitOutcome.TerminalFailure
        );
        if (terminal.Result.Outcome != ZLinkRelocationUnitOutcome.TerminalFailure)
            terminal = outcomes.FirstOrDefault(static outcome =>
                outcome.Result.Outcome == ZLinkRelocationUnitOutcome.TerminalFailure
            );
        var commitKnowledge = ZLinkRelocationCommitKnowledge.NotCommitted;
        foreach (var outcome in outcomes)
            commitKnowledge = ZLinkRelocationDrainAggregation.CombineCommitKnowledge(
                commitKnowledge,
                outcome.Result.CommitKnowledge,
                committedUnitCount
            );
        var hasNonCancelUnknownCommit = outcomes.Any(static outcome =>
            outcome.Cancellation is null
            && ZLinkRelocationDrainAggregation.IsNonCancelUnknownCommit(
                outcome.Result.CommitKnowledge
            )
        );
        var cancellation = outcomes
            .Select(static outcome => outcome.Cancellation)
            .FirstOrDefault(static error => error is not null);
        ZLinkRelocationDrainAggregation.ThrowIfCancellationOnly(
            cancellation,
            authorityError,
            committedUnitCount,
            hasNonCancelUnknownCommit
        );
        return new ZLinkSpotDrainResult(
            outcomes.All(static outcome =>
                outcome.Result.Outcome
                    is ZLinkRelocationUnitOutcome.Completed
                        or ZLinkRelocationUnitOutcome.Skipped
            ),
            committedUnitCount,
            terminal.Result.TerminalReason,
            commitKnowledge,
            outcomes.All(static outcome => outcome.Result.SourceTerminalized),
            authorityError,
            hasNonCancelUnknownCommit
        );

        async ValueTask<(
            ZLinkRelocationUnitResult Result,
            bool AuthorityError,
            OperationCanceledException? Cancellation
        )> RelocateAsync((ZLinkSpotActivation Activation, bool Instance) unit)
        {
            try
            {
                return (
                    await _retireScheduler
                        .TryRelocateAsync(
                            unit.Activation,
                            unit.Instance,
                            selection,
                            deadline,
                            DetachRelocatedSourceAsync,
                            cancellationToken
                        )
                        .ConfigureAwait(false),
                    false,
                    null
                );
            }
            catch (OperationCanceledException exception)
                when (cancellationToken.IsCancellationRequested)
            {
                return (
                    ZLinkRelocationUnitResult.Terminal(
                        ZLinkFrameworkRelocationReason.RelocationFailed,
                        ZLinkRelocationCommitKnowledge.Unknown,
                        sourceTerminalized: false
                    ),
                    false,
                    exception
                );
            }
            catch (ZLinkAuthorityGenerationExhaustedException exception)
            {
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"relocation_authority_exhausted spot={unit.Activation.SpotId} error={exception}"
                );
                return (
                    ZLinkRelocationUnitResult.Terminal(
                        ZLinkFrameworkRelocationReason.RelocationFailed,
                        ZLinkRelocationCommitKnowledge.Unknown,
                        sourceTerminalized: false
                    ),
                    true,
                    null
                );
            }
            catch (Exception exception)
            {
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"relocation_failed spot={unit.Activation.SpotId} error={exception}"
                );
                return (
                    ZLinkRelocationUnitResult.Terminal(
                        ZLinkFrameworkRelocationReason.RelocationFailed,
                        ZLinkRelocationCommitKnowledge.Unknown,
                        sourceTerminalized: false
                    ),
                    false,
                    null
                );
            }
        }
    }

    private async ValueTask DetachRelocatedSourceAsync(ZLinkSpotActivation activation)
    {
        await RemoveActivationAsync(activation).ConfigureAwait(false);
    }

    internal static async ValueTask ScheduleRelocatedSourceCleanupAsync(
        ZLinkFrameworkRuntime runtime,
        ZLinkSpotActivation activation,
        bool invokeRelocationClosing = false
    )
    {
        ArgumentNullException.ThrowIfNull(runtime);
        ArgumentNullException.ThrowIfNull(activation);
        var waitForPerActorMembers = activation.PerActorShellRelocationPlan is not null;
        async ValueTask CompleteAfterMessageFollowAsync(CancellationToken detachedCancellationToken)
        {
            var failures = new ZLinkFailureCollector();
            if (runtime.LocationLifecycle is { } locationLifecycle)
                await failures
                    .CaptureAsync(() =>
                        locationLifecycle.SpotLocations.ForgetTrackedAsync(
                            activation.RuntimeSpotId,
                            activation.ObjectGeneration
                        )
                    )
                    .ConfigureAwait(false);
            if (!waitForPerActorMembers && invokeRelocationClosing)
                await failures
                    .CaptureAsync(() => activation.InvokeRelocationClosingAfterCommitAsync())
                    .ConfigureAwait(false);
            await failures
                .CaptureAsync(async () =>
                {
                    try
                    {
                        var messageFollow = activation
                            .WaitForMessageFollowDrainedAsync(detachedCancellationToken)
                            .AsTask();
                        if (waitForPerActorMembers)
                            await activation
                                .InvokePerActorRelocationClosingAfterDrainAsync(
                                    messageFollow,
                                    detachedCancellationToken
                                )
                                .ConfigureAwait(false);
                        else
                            await messageFollow.ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                        when (detachedCancellationToken.IsCancellationRequested) { }
                })
                .ConfigureAwait(false);
            await failures.CaptureAsync(activation.DisposeAsync).ConfigureAwait(false);
            ZLinkRuntimeMetrics.RecordSpotClosed(activation.MeshName, activation.KindName);
            failures.ThrowIfAny();
        }

        if (
            !runtime.TryRunDetached(
                waitForPerActorMembers
                    ? "per-actor-shell-message-follow"
                    : "spot-message-follow-duration",
                CompleteAfterMessageFollowAsync
            )
        )
            await CompleteAfterMessageFollowAsync(runtime.ShutdownToken).ConfigureAwait(false);
    }

    private static ZLinkSpotRetireScheduler? CreateRetireScheduler(
        IServiceProvider services,
        ZLinkFrameworkRuntime runtime,
        ZLinkFrameworkRegistration registration,
        IZLinkBackendSpotNode node
    )
    {
        var location = registration.Locations.ResolveStore();
        var target = services.GetService<IZLinkSpotRetireTarget>();
        return location is null || target is null
            ? null
            : new ZLinkSpotRetireScheduler(location, target, runtime, node);
    }

    internal async ValueTask CancelActiveOperationsAsync()
    {
        foreach (var activation in await SnapshotActivationsAsync().ConfigureAwait(false))
            activation.CancelActiveOperations();
    }

    internal Func<Task>? BeforeLeaseRegistrationForTest { get; set; }

    internal Func<ZLinkSpotActivation, ValueTask>? BeforeShutdownCloseForTest { get; set; }

    internal async ValueTask CloseLifecycleAsync(
        ZLinkSpotClosingDeadline deadline,
        CancellationToken forceStopToken = default
    )
    {
        await StopIdleEvictionAsync().ConfigureAwait(false);
        var activations = await SnapshotActivationsAsync().ConfigureAwait(false);
        var outcomes = await Task.WhenAll(activations.Select(CaptureCloseActivationAsync))
            .ConfigureAwait(false);
        var failures = outcomes.OfType<Exception>().ToArray();
        if (failures.Length == 1)
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failures[0]).Throw();
        if (failures.Length > 1)
            throw new AggregateException(failures);

        async Task<Exception?> CaptureCloseActivationAsync(ZLinkSpotActivation activation)
        {
            try
            {
                await CloseActivationAsync(activation).ConfigureAwait(false);
                return null;
            }
            catch (Exception exception)
            {
                return exception;
            }
        }

        async Task CloseActivationAsync(ZLinkSpotActivation activation)
        {
            var failures = new ZLinkFailureCollector();
            var spotId = activation.SpotId;
            var registration = await _lane
                .RunAsync(() => RegisterCloseLocked(spotId, null, CancellationToken.None))
                .ConfigureAwait(false);
            if (registration.Owner is null && registration.Joined is null)
                return;

            await failures
                .CaptureAsync(async () =>
                {
                    if (registration.Owner is { } owner)
                    {
                        if (BeforeShutdownCloseForTest is { } beforeClose)
                            await beforeClose(owner.Activation).ConfigureAwait(false);
                        _ = await ExecuteCloseTransactionAsync(
                                spotId,
                                owner.Activation,
                                owner.Transaction,
                                ZLinkSpotCloseReason.HostShutdown,
                                deadline: null,
                                requireNoActors: false,
                                closingDeadline: deadline,
                                cancellationToken: forceStopToken
                            )
                            .ConfigureAwait(false);
                    }
                    else
                        _ = await registration.Joined!.ConfigureAwait(false);
                })
                .ConfigureAwait(false);

            var stillTracked = await _lane
                .RunAsync(() => _spots.ContainsKey(spotId))
                .ConfigureAwait(false);
            if (stillTracked)
                await failures
                    .CaptureAsync(() =>
                        ForceCloseForShutdownAsync(activation, deadline, forceStopToken)
                    )
                    .ConfigureAwait(false);
            failures.ThrowIfAny();
        }
    }

    internal ValueTask CloseCreationAdmissionAsync() =>
        _lane.RunAsync(CloseCreationAdmissionLocked);

    private void CloseCreationAdmissionLocked() => _closed = true;

    public ValueTask DisposeAsync() =>
        DisposeAsync(
            ZLinkSpotClosingDeadline.After(
                ZLinkFrameworkMaintenanceRuntime.DefaultDeadline,
                frameworkRegistration.TimeProvider
            )
        );

    internal ValueTask DisposeAsync(
        ZLinkSpotClosingDeadline deadline,
        CancellationToken forceStopToken = default
    )
    {
        return new ValueTask(
            AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    if (_disposeTask is not null)
                        return _disposeTask;

                    Task creationsDrained;
                    CloseCreationAdmissionLocked();
                    creationsDrained =
                        _activeCreations == 0
                            ? Task.CompletedTask
                            : (
                                _creationsDrained ??= new TaskCompletionSource(
                                    TaskCreationOptions.RunContinuationsAsynchronously
                                )
                            ).Task;
                    using (ExecutionContext.SuppressFlow())
                        return _disposeTask = Task.Run(() =>
                            DisposeCoreAsync(creationsDrained, deadline, forceStopToken)
                        );
                })
            )
        );
    }

    private async Task DisposeCoreAsync(
        Task creationsDrained,
        ZLinkSpotClosingDeadline deadline,
        CancellationToken forceStopToken
    )
    {
        List<Exception>? failures = null;
        await CaptureAsync(StopIdleEvictionAsync).ConfigureAwait(false);
        await CaptureAsync(() => new ValueTask(creationsDrained)).ConfigureAwait(false);
        await CaptureAsync(() => CloseLifecycleAsync(deadline, forceStopToken))
            .ConfigureAwait(false);

        ZLinkSpotActivation[] activations;
        activations = await _lane.RunAsync(() => _spots.Values.ToArray()).ConfigureAwait(false);

        foreach (var activation in activations)
        {
            await CaptureAsync(activation.DisposeAsync).ConfigureAwait(false);
            await RemoveActivationAsync(activation).ConfigureAwait(false);
        }

        if (failures is { Count: 1 })
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failures[0]).Throw();
        if (failures is { Count: > 1 })
            throw new AggregateException(failures);
        return;

        async ValueTask CaptureAsync(Func<ValueTask> cleanup)
        {
            try
            {
                await cleanup().ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                (failures ??= []).Add(exception);
            }
        }
    }

    private async Task RunIdleEvictionAsync()
    {
        var interval =
            _instanceSpotIdleTimeout < TimeSpan.FromSeconds(1)
                ? _instanceSpotIdleTimeout
                : TimeSpan.FromSeconds(1);
        try
        {
            using var timer = new PeriodicTimer(interval);
            while (await timer.WaitForNextTickAsync(_idleEvictionStop.Token).ConfigureAwait(false))
            {
                foreach (
                    var activation in await SnapshotIdleEvictionCandidatesAsync()
                        .ConfigureAwait(false)
                )
                {
                    if (!IsIdleInstanceCandidate(activation))
                        continue;
                    try
                    {
                        var closed = await CloseCoreAsync(
                                activation.SpotId,
                                null,
                                releaseLocation: true,
                                requireNoActors: true,
                                ZLinkSpotCloseReason.IdleEvicted,
                                _idleEvictionStop.Token,
                                objectGeneration: activation.ObjectGeneration
                            )
                            .ConfigureAwait(false);
                        if (!closed)
                            Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                                $"instance_spot_idle_eviction_deferred spot={activation.SpotId}"
                            );
                    }
                    catch (OperationCanceledException)
                        when (_idleEvictionStop.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (ZLinkFrameworkException error)
                        when (error.FrameworkFailureCode
                                == (int)Pb.FrameworkErrorCode.SpotGenerationStale
                            || (
                                !activation.HasCommittedClose
                                && error.Kind == ZLinkFrameworkErrorKind.Unavailable
                            )
                        )
                    {
                        Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                            $"instance_spot_idle_eviction_deferred spot={activation.SpotId} error={error.Kind}"
                        );
                    }
                    catch (Exception exception)
                    {
                        runtime.ErrorSink.ReportRuntimeTaskException(
                            "instance-spot-idle-eviction",
                            exception
                        );
                    }
                }
            }
        }
        catch (OperationCanceledException) when (_idleEvictionStop.IsCancellationRequested) { }
        catch (Exception exception)
        {
            runtime.ErrorSink.ReportRuntimeTaskException("instance-spot-idle-eviction", exception);
        }
    }

    internal ValueTask<IReadOnlyList<ZLinkSpotActivation>> SnapshotIdleEvictionCandidatesAsync() =>
        _lane.RunAsync<IReadOnlyList<ZLinkSpotActivation>>(() =>
        {
            if (_spots.Count == 0)
            {
                _idleEvictionCursor = null;
                return Array.Empty<ZLinkSpotActivation>();
            }

            var candidates = new List<ZLinkSpotActivation>(
                Math.Min(_spots.Count, IdleEvictionBatchSize)
            );
            var cursor = _idleEvictionCursor;
            var cursorPresent = cursor is { } cursorValue && _spots.ContainsKey(cursorValue);
            var collecting = cursor is null || !cursorPresent;

            foreach (var (spotId, activation) in _spots)
            {
                if (!collecting)
                {
                    if (spotId == cursor)
                        collecting = true;
                    continue;
                }

                candidates.Add(activation);
                if (candidates.Count == IdleEvictionBatchSize)
                    break;
            }

            // The cursor can be near the end of the dictionary. Wrap once so
            // every activation receives a bounded inspection opportunity.
            if (candidates.Count < IdleEvictionBatchSize && cursorPresent)
            {
                foreach (var (spotId, activation) in _spots)
                {
                    if (spotId == cursor)
                    {
                        // Include the cursor itself only after all entries
                        // before it have been visited. This closes the cycle
                        // when the cursor is the last (or only) entry.
                        if (candidates.Count < IdleEvictionBatchSize)
                            candidates.Add(activation);
                        break;
                    }

                    candidates.Add(activation);
                    if (candidates.Count == IdleEvictionBatchSize)
                        break;
                }
            }

            _idleEvictionCursor = candidates.Count == 0 ? cursor : candidates[^1].RuntimeSpotId;
            return candidates.ToArray();
        });

    private bool IsIdleInstanceCandidate(ZLinkSpotActivation activation) =>
        IsIdleInstanceCandidateCore(activation, checkQueueAndBarrier: false);

    private bool IsIdleInstanceCandidateForClose(ZLinkSpotActivation activation) =>
        IsIdleInstanceCandidateCore(activation, checkQueueAndBarrier: true);

    private bool IsIdleInstanceCandidateCore(
        ZLinkSpotActivation activation,
        bool checkQueueAndBarrier
    )
    {
        if (
            _instanceSpotIdleTimeout <= TimeSpan.Zero
            || !activation.SupportsIdleEviction
            || activation.JoinedActorCount != 0
            || (
                checkQueueAndBarrier
                    ? activation.HasIdleRelocationParticipationWithoutBarrier
                    : activation.HasIdleRelocationParticipation
            )
            || activation.HasPendingApplicationWork
            || activation.HasRunningWorkers
            || (checkQueueAndBarrier && activation._serial.PendingApplicationCount != 0)
        )
            return false;

        var elapsed = Stopwatch.GetTimestamp() - activation.LastApplicationWorkCompletedAt;
        var required = _instanceSpotIdleTimeout.TotalSeconds * Stopwatch.Frequency;
        return elapsed >= required;
    }

    private async ValueTask StopIdleEvictionAsync()
    {
        if (Interlocked.Exchange(ref _idleEvictionStopped, 1) != 0)
            return;
        var task = await _lane
            .RunAsync(() =>
            {
                _idleEvictionStop.Cancel();
                return _idleEvictionTask;
            })
            .ConfigureAwait(false);
        if (task is not null)
            await task.ConfigureAwait(false);
        _idleEvictionStop.Dispose();
    }

    public async ValueTask<ZLinkSpotCreateResult> CreateAsync(
        Type spotType,
        ZLinkMessage request,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(request);
        cancellationToken.ThrowIfCancellationRequested();
        var admission = await _lane
            .RunAsync(() =>
            {
                EnsureSpotTypeRegisteredLocked(spotType);
                EnsureLocalSpotCapacityLocked(spotType);
                var lease = BeginCreationLocked();
                IncrementGeneratedSpotCreationLocked(spotType);
                return lease;
            })
            .ConfigureAwait(false);

        IZLinkBackendSpot? nativeSpot = null;
        ZLinkSpotActivation? activation = null;
        try
        {
            var spotId = Guid.NewGuid().ToString("D");
            nativeSpot = node.GetOrCreateSpot(spotId, out var created);
            if (!created)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.AlreadyExists,
                    $"Generated User Spot ID '{spotId}' is already active."
                );
            var creation = await _activationFactory.CreateAsync(
                spotType,
                nativeSpot,
                spotId,
                request,
                cancellationToken
            );
            activation = creation.Activation;

            if (!creation.Response.Accepted)
            {
                var rejected = new ZLinkSpotCreateResult(
                    Reference(activation),
                    ZLinkSpotCreateState.Rejected,
                    creation.Response.Reply
                );
                await DisposeFailedCreationAsync(activation);
                return rejected;
            }

            cancellationToken.ThrowIfCancellationRequested();
            await ClaimSpotLocationAsync(activation, spotType, cancellationToken)
                .ConfigureAwait(false);
            await _lane
                .RunAsync(() =>
                {
                    PublishActivationLocked(activation);
                })
                .ConfigureAwait(false);
            ZLinkRuntimeMetrics.RecordSpotCreated(registration.SpotNodeName, "user");
            await activation._serial.FinishPublishedUserPreparationAsync().ConfigureAwait(false);

            return new ZLinkSpotCreateResult(
                Reference(activation),
                ZLinkSpotCreateState.Created,
                creation.Response.Reply
            );
        }
        catch (Exception error)
        {
            await RemoveActivationAsync(activation).ConfigureAwait(false);
            var failures = new ZLinkFailureCollector(WrapSpotCreateFailed(spotType, error));
            if (activation is not null)
                await failures.CaptureAsync(activation.DisposeAsync).ConfigureAwait(false);
            failures.ThrowIfAny();
            throw new InvalidOperationException(
                "Unreachable after creation cleanup failure propagation."
            );
        }
        finally
        {
            TaskCompletionSource? drained = null;
            await _lane
                .RunAsync(() =>
                {
                    DecrementGeneratedSpotCreationLocked(spotType);
                    EndCreationLocked(out drained);
                })
                .ConfigureAwait(false);
            admission.Release();
            drained?.TrySetResult();
        }
    }

    public async ValueTask<ZLinkSpotCreateResult> GetOrCreateAsync(
        Type spotType,
        string requestedSpotId,
        ZLinkMessage request,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(request);
        PendingSpotCreation pending;
        var owner = false;
        ZLinkActivationConcurrencyAdmission.Lease? admission = null;
        cancellationToken.ThrowIfCancellationRequested();
        var start = await _lane
            .RunAsync(() =>
            {
                EnsureSpotTypeRegisteredLocked(spotType);
                EnsureCreationAdmissionOpenLocked();
                lifecycle?.EnsureSpotAvailable(requestedSpotId);
                ThrowIfClosingLocked(requestedSpotId);

                if (_spots.TryGetValue(requestedSpotId, out var existing))
                {
                    ThrowIfSpotTypeMismatch(existing.Spot.GetType(), spotType, requestedSpotId);
                    return (
                        (ZLinkSpotCreateResult?)
                            new ZLinkSpotCreateResult(
                                Reference(existing),
                                ZLinkSpotCreateState.Existing,
                                null
                            ),
                        (PendingSpotCreation?)null,
                        false
                    );
                }

                if (_pending.TryGetValue(requestedSpotId, out pending!))
                {
                    ThrowIfSpotTypeMismatch(pending.SpotType, spotType, requestedSpotId);
                }
                else
                {
                    EnsureLocalSpotCapacityLocked(spotType);
                    admission = BeginCreationLocked();
                    pending = new PendingSpotCreation(spotType);
                    _pending.Add(requestedSpotId, pending);
                    return ((ZLinkSpotCreateResult?)null, (PendingSpotCreation?)pending, true);
                }
                return ((ZLinkSpotCreateResult?)null, (PendingSpotCreation?)pending, false);
            })
            .ConfigureAwait(false);
        if (start.Item1 is { } existingResult)
            return existingResult;
        pending = start.Item2!;
        owner = start.Item3;

        if (owner)
            using (ExecutionContext.SuppressFlow())
                _ = CompleteReservedCreationAsync(
                    spotType,
                    requestedSpotId,
                    request,
                    pending,
                    admission!,
                    runtime.ShutdownToken,
                    claimLegacyLocation: true
                );

        var result = await pending.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        return !owner && result.State == ZLinkSpotCreateState.Created
            ? result with
            {
                State = ZLinkSpotCreateState.Existing,
            }
            : result;
    }

    private async ValueTask CompleteReservedCreationAsync(
        Type spotType,
        string requestedSpotId,
        ZLinkMessage request,
        PendingSpotCreation pending,
        ZLinkActivationConcurrencyAdmission.Lease admission,
        CancellationToken cancellationToken,
        bool claimLegacyLocation
    )
    {
        IZLinkBackendSpot? nativeSpot = null;
        ZLinkSpotActivation? activation = null;
        var factoryOwnsNativeSpot = false;
        try
        {
            nativeSpot = node.GetOrCreateSpot(requestedSpotId, out var created);
            if (!created)
            {
                var existingNativeSpot = nativeSpot;
                nativeSpot = null;
                await existingNativeSpot.DisposeAsync();
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InternalFailure,
                    $"SPOT routing id '{requestedSpotId}' already exists in core but no framework SPOT is registered."
                );
            }

            factoryOwnsNativeSpot = true;
            var creation = await _activationFactory.CreateAsync(
                spotType,
                nativeSpot,
                requestedSpotId,
                request,
                cancellationToken
            );
            activation = creation.Activation;

            if (!creation.Response.Accepted)
            {
                var rejected = new ZLinkSpotCreateResult(
                    Reference(activation),
                    ZLinkSpotCreateState.Rejected,
                    creation.Response.Reply
                );
                await DisposeFailedCreationAsync(activation).ConfigureAwait(false);
                await _lane
                    .RunAsync(() =>
                    {
                        _pending.Remove(requestedSpotId);
                        pending.Complete(rejected);
                    })
                    .ConfigureAwait(false);
                return;
            }

            cancellationToken.ThrowIfCancellationRequested();
            if (claimLegacyLocation)
                await ClaimSpotLocationAsync(activation, spotType, cancellationToken)
                    .ConfigureAwait(false);

            var result = new ZLinkSpotCreateResult(
                Reference(activation),
                ZLinkSpotCreateState.Created,
                creation.Response.Reply
            );
            await _lane
                .RunAsync(() =>
                {
                    _pending.Remove(requestedSpotId);
                    PublishActivationLocked(activation);
                    pending.Complete(result);
                })
                .ConfigureAwait(false);
            ZLinkRuntimeMetrics.RecordSpotCreated(registration.SpotNodeName, "user");
            await activation._serial.FinishPublishedUserPreparationAsync().ConfigureAwait(false);
        }
        catch (Exception error)
        {
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"SPOT '{requestedSpotId}' creation failed on node '{node.RoutingId}': {error}"
            );
            var wrapped = WrapSpotCreateFailed(spotType, error);
            await _lane
                .RunAsync(() =>
                {
                    RemoveActivationLocked(activation);
                })
                .ConfigureAwait(false);

            var failures = new ZLinkFailureCollector(wrapped);
            if (activation is not null)
                await failures.CaptureAsync(activation.DisposeAsync).ConfigureAwait(false);
            else if (!factoryOwnsNativeSpot && nativeSpot is not null)
                await failures.CaptureAsync(nativeSpot.DisposeAsync).ConfigureAwait(false);
            var finalFailure = failures.BuildException()!;
            await _lane
                .RunAsync(() =>
                {
                    _pending.Remove(requestedSpotId);
                    pending.Fail(finalFailure);
                })
                .ConfigureAwait(false);
        }
        finally
        {
            admission.Release();
            await EndCreationAsync().ConfigureAwait(false);
        }
    }

    internal async ValueTask<PreparedReservedSpot> PrepareReservedAsync(
        Type spotType,
        string requestedSpotId,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        ZLinkMessage request,
        CancellationToken cancellationToken,
        bool invokeCreate = true,
        IReadOnlyList<ZLinkRelocationLogicalTimer>? logicalTimers = null
    )
    {
        ArgumentNullException.ThrowIfNull(request);
        var pending = new PendingSpotCreation(spotType);
        ZLinkActivationConcurrencyAdmission.Lease? admission = null;
        cancellationToken.ThrowIfCancellationRequested();
        var authorityKey = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(requestedSpotId);
        var term = lifecycle?.CaptureOwnerExecutionTerm();
        if (lifecycle is not null)
            await lifecycle
                .AwaitLocalDiscardAsync(authorityKey, cancellationToken)
                .ConfigureAwait(false);
        var existingPrepared = await _lane
            .RunAsync(() =>
            {
                EnsureSpotTypeRegisteredLocked(spotType);
                EnsureCreationAdmissionOpenLocked();
                lifecycle?.EnsureSpotAvailable(requestedSpotId);
                if (_spots.TryGetValue(requestedSpotId, out var existing))
                {
                    ThrowIfClosingLocked(requestedSpotId);
                    ThrowIfSpotTypeMismatch(existing.Spot.GetType(), spotType, requestedSpotId);
                    return new PreparedReservedSpot(existing, true, null);
                }
                if (_pending.ContainsKey(requestedSpotId))
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        $"SPOT '{requestedSpotId}' is already being materialized.",
                        ZLinkRetryAdvice.RetryAfterBackoff
                    );

                EnsureLocalSpotCapacityLocked(spotType);
                admission = BeginCreationLocked();
                _pending.Add(requestedSpotId, pending);
                return null;
            })
            .ConfigureAwait(false);
        if (existingPrepared is not null)
            return existingPrepared;

        using var preparation = new ReservedSpotPreparation(
            this,
            lifecycle,
            runtime.ErrorSink,
            requestedSpotId,
            authorityKey,
            pending,
            admission!,
            "SPOT",
            cancellationToken
        );
        try
        {
            if (BeforeLeaseRegistrationForTest is { } beforeRegistration)
                await beforeRegistration().ConfigureAwait(false);
            preparation.RegisterDiscard(term);
            var nativeSpot = node.GetOrCreateReservedSpot(
                requestedSpotId,
                objectGeneration,
                authorityOwnerGeneration,
                out var created
            );
            if (!created)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"SPOT '{requestedSpotId}' is already materialized."
                );
            await preparation.AttachNativeSpotAsync(nativeSpot).ConfigureAwait(false);
            ZLinkSpotActivation activation;
            ZLinkSpotCreateResponse? response;
            if (invokeCreate)
            {
                var creation = await _activationFactory
                    .CreateAsync(
                        spotType,
                        nativeSpot,
                        requestedSpotId,
                        request,
                        cancellationToken,
                        durableCreation: true,
                        onActivationCreated: preparation.AttachActivation
                    )
                    .ConfigureAwait(false);
                activation = creation.Activation;
                response = creation.Response;
            }
            else
            {
                activation = await _activationFactory
                    .CreateForRelocationAsync(
                        spotType,
                        nativeSpot,
                        requestedSpotId,
                        cancellationToken,
                        logicalTimers,
                        onActivationCreated: preparation.AttachActivation
                    )
                    .ConfigureAwait(false);
                response = null;
            }
            await preparation.CommitPreparedAsync(activation).ConfigureAwait(false);
            // The admission stays with the prepared Spot until publication or discard.
            return new PreparedReservedSpot(activation, false, response, Admission: admission);
        }
        catch
        {
            await preparation.CleanupOnFailureAsync().ConfigureAwait(false);
            throw;
        }
    }

    internal async ValueTask<PreparedReservedSpot> PrepareInstanceReservedAsync(
        string stableType,
        string requestedSpotId,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        CancellationToken cancellationToken,
        bool restoreLogicalTimers = false,
        IReadOnlyList<ZLinkRelocationLogicalTimer>? logicalTimers = null,
        bool relocationTarget = false
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!registration.InstanceSpotFactories.TryGetValue(stableType, out var factory))
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.TypeMismatch,
                $"Instance Spot type '{stableType}' is not registered."
            );

        var authorityKey = ZLinkAuthorityKeyCodec.EncodeSpot(requestedSpotId);
        var term = lifecycle?.CaptureOwnerExecutionTerm();
        if (lifecycle is not null)
            await lifecycle
                .AwaitLocalDiscardAsync(authorityKey, cancellationToken)
                .ConfigureAwait(false);
        var pending = new PendingSpotCreation(factory.SpotType);
        ZLinkActivationConcurrencyAdmission.Lease? admission = null;
        var existingPrepared = await _lane
            .RunAsync(() =>
            {
                EnsureCreationAdmissionOpenLocked();
                lifecycle?.EnsureSpotAvailable(requestedSpotId);
                ThrowIfClosingLocked(requestedSpotId);
                if (_spots.TryGetValue(requestedSpotId, out var existing))
                {
                    ThrowIfSpotTypeMismatch(
                        existing.Spot.GetType(),
                        factory.SpotType,
                        requestedSpotId
                    );
                    return new PreparedReservedSpot(existing, true, null, stableType);
                }
                if (_pending.ContainsKey(requestedSpotId))
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        $"Instance Spot '{requestedSpotId}' is already being materialized.",
                        ZLinkRetryAdvice.RetryAfterBackoff
                    );

                EnsureLocalSpotCapacityLocked(factory.SpotType);
                admission = BeginCreationLocked();
                _pending.Add(requestedSpotId, pending);
                return null;
            })
            .ConfigureAwait(false);
        if (existingPrepared is not null)
            return existingPrepared;

        using var preparation = new ReservedSpotPreparation(
            this,
            lifecycle,
            runtime.ErrorSink,
            requestedSpotId,
            authorityKey,
            pending,
            admission!,
            "Instance Spot",
            cancellationToken
        );
        try
        {
            if (BeforeLeaseRegistrationForTest is { } beforeRegistration)
                await beforeRegistration().ConfigureAwait(false);
            preparation.RegisterDiscard(term);
            var nativeSpot = node.GetOrCreateReservedSpot(
                requestedSpotId,
                objectGeneration,
                authorityOwnerGeneration,
                out var created
            );
            if (!created)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"Instance Spot '{requestedSpotId}' is already materialized."
                );
            await preparation.AttachNativeSpotAsync(nativeSpot).ConfigureAwait(false);
            var activation = await _activationFactory
                .CreateInstanceAsync(
                    factory.SpotType,
                    nativeSpot,
                    requestedSpotId,
                    cancellationToken,
                    restoreLogicalTimers,
                    logicalTimers,
                    relocationTarget,
                    onActivationCreated: preparation.AttachActivation
                )
                .ConfigureAwait(false);
            await preparation.CommitPreparedAsync(activation).ConfigureAwait(false);
            // The admission stays with the prepared Spot until publication or discard.
            return new PreparedReservedSpot(activation, false, null, stableType, admission);
        }
        catch
        {
            await preparation.CleanupOnFailureAsync().ConfigureAwait(false);
            throw;
        }
    }

    private sealed class ReservedSpotPreparation : IDisposable
    {
        private readonly ZLinkSpotNodeCatalog _catalog;
        private readonly ZLinkLocationLifecycle? _lifecycle;
        private readonly ZLinkRuntimeErrorSink _errorSink;
        private readonly string _requestedSpotId;
        private readonly ZLinkAuthorityKey _authorityKey;
        private readonly PendingSpotCreation _pending;
        private readonly ZLinkActivationConcurrencyAdmission.Lease _admission;
        private readonly string _label;
        private readonly object _ownershipLock = new();
        private readonly CancellationToken _cancellationToken;
        private CancellationTokenRegistration _cancelRegistration;
        private IDisposable? _leaseLostRegistration;
        private IZLinkBackendSpot? _createdNativeSpot;
        private ZLinkSpotActivation? _activation;
        private bool _activationReturnedFromFactory;
        private bool _ownsPreparedRegistration;

        // 0 = active, 1 = committed to _preparedSpots, 2 = discarded
        private int _state;

        public ReservedSpotPreparation(
            ZLinkSpotNodeCatalog catalog,
            ZLinkLocationLifecycle? lifecycle,
            ZLinkRuntimeErrorSink errorSink,
            string requestedSpotId,
            ZLinkAuthorityKey authorityKey,
            PendingSpotCreation pending,
            ZLinkActivationConcurrencyAdmission.Lease admission,
            string label,
            CancellationToken cancellationToken
        )
        {
            _catalog = catalog;
            _lifecycle = lifecycle;
            _errorSink = errorSink;
            _requestedSpotId = requestedSpotId;
            _authorityKey = authorityKey;
            _pending = pending;
            _admission = admission;
            _label = label;
            _cancellationToken = cancellationToken;
        }

        public void RegisterDiscard(long? term)
        {
            // Admission can lose its term while the lane returns the pending entry.
            // Throw before native creation so CleanupOnFailureAsync removes only our entry.
            if (term is { } captured)
                _leaseLostRegistration =
                    _lifecycle!.TryRegisterLeaseLoss(captured, _authorityKey, DetachPending)
                    ?? throw CreateDiscardedException();
            _cancelRegistration = _cancellationToken.Register(DetachPending);
        }

        public void AttachActivation(ZLinkSpotActivation activation)
        {
            bool attached;
            lock (_ownershipLock)
            {
                attached = Volatile.Read(ref _state) == 0 && _createdNativeSpot is not null;
                if (attached)
                {
                    _createdNativeSpot = null;
                    _activation = activation;
                }
            }
            if (!attached)
                throw CreateDiscardedException();
        }

        public async ValueTask AttachNativeSpotAsync(IZLinkBackendSpot nativeSpot)
        {
            bool discarded;
            lock (_ownershipLock)
            {
                discarded = Volatile.Read(ref _state) != 0;
                if (!discarded)
                    _createdNativeSpot = nativeSpot;
            }
            if (discarded)
            {
                await nativeSpot.DisposeAsync().ConfigureAwait(false);
                throw CreateDiscardedException();
            }
        }

        public async ValueTask CommitPreparedAsync(ZLinkSpotActivation activation)
        {
            _activationReturnedFromFactory = true;
            var stillOwned =
                Interlocked.CompareExchange(ref _state, 1, 0) == 0
                && await _catalog
                    ._lane.RunAsync(() =>
                    {
                        if (
                            !_catalog._pending.TryGetValue(_requestedSpotId, out var currentPending)
                            || !ReferenceEquals(currentPending, _pending)
                        )
                            return false;
                        _catalog._pending.Remove(_requestedSpotId);
                        _catalog._preparedSpots.Add(_requestedSpotId, activation);
                        return true;
                    })
                    .ConfigureAwait(false);
            if (!stillOwned)
                throw CreateDiscardedException();
            _ownsPreparedRegistration = true;
            Interlocked.Exchange(ref _leaseLostRegistration, null)?.Dispose();
            await _catalog.EndCreationAsync().ConfigureAwait(false);
        }

        private Exception CreateDiscardedException()
        {
            _cancellationToken.ThrowIfCancellationRequested();
            return new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"{_label} '{_requestedSpotId}' creation was discarded before preparation completed."
            );
        }

        public async ValueTask CleanupOnFailureAsync()
        {
            Interlocked.CompareExchange(ref _state, 2, 0);
            Interlocked.Exchange(ref _leaseLostRegistration, null)?.Dispose();
            await _catalog
                ._lane.RunAsync(() =>
                {
                    if (
                        _catalog._pending.TryGetValue(_requestedSpotId, out var currentPending)
                        && ReferenceEquals(currentPending, _pending)
                    )
                        _catalog._pending.Remove(_requestedSpotId);
                    if (
                        _ownsPreparedRegistration
                        && _activation is not null
                        && _catalog._preparedSpots.TryGetValue(
                            _requestedSpotId,
                            out var currentPrepared
                        )
                        && ReferenceEquals(currentPrepared, _activation)
                    )
                        _catalog._preparedSpots.Remove(_requestedSpotId);
                })
                .ConfigureAwait(false);
            IZLinkBackendSpot? nativeToDispose;
            ZLinkSpotActivation? activationToDispose;
            lock (_ownershipLock)
            {
                nativeToDispose = _createdNativeSpot;
                _createdNativeSpot = null;
                activationToDispose = _activationReturnedFromFactory ? _activation : null;
            }
            if (activationToDispose is not null)
                await activationToDispose.DisposeAsync().ConfigureAwait(false);
            else if (nativeToDispose is not null)
                await nativeToDispose.DisposeAsync().ConfigureAwait(false);
            _admission.Release();
            await _catalog.EndCreationAsync().ConfigureAwait(false);
        }

        public void Dispose()
        {
            _cancelRegistration.Dispose();
            Interlocked.Exchange(ref _leaseLostRegistration, null)?.Dispose();
        }

        private void DetachPending() => DetachPending(null);

        private void DetachPending(IDisposable? publishedSlot)
        {
            if (Interlocked.CompareExchange(ref _state, 2, 0) != 0)
            {
                publishedSlot?.Dispose();
                return;
            }
            var discardSlot = publishedSlot ?? _lifecycle?.BeginLocalDiscard(_authorityKey);
            Interlocked.Exchange(ref _leaseLostRegistration, null)?.Dispose();
            _ = Task.Run(async () =>
            {
                try
                {
                    await _catalog
                        ._lane.RunAsync(() =>
                        {
                            if (
                                _catalog._pending.TryGetValue(
                                    _requestedSpotId,
                                    out var currentPending
                                ) && ReferenceEquals(currentPending, _pending)
                            )
                                _catalog._pending.Remove(_requestedSpotId);
                        })
                        .ConfigureAwait(false);
                    IZLinkBackendSpot? nativeToDispose;
                    ZLinkSpotActivation? activationToDetach;
                    lock (_ownershipLock)
                    {
                        nativeToDispose = _createdNativeSpot;
                        _createdNativeSpot = null;
                        activationToDetach = _activation;
                    }
                    if (activationToDetach is not null)
                        await activationToDetach
                            .DetachNativeSpotForDiscardAsync()
                            .ConfigureAwait(false);
                    else if (nativeToDispose is not null)
                        await nativeToDispose.DisposeAsync().ConfigureAwait(false);
                }
                catch (Exception error)
                {
                    _errorSink.ReportRuntimeTaskException("spot-preparation-discard", error);
                }
                finally
                {
                    discardSlot?.Dispose();
                }
            });
        }
    }

    /// <summary>
    /// Opens the Spot whose Ready authority is committed. Nothing here can refuse it any more. If
    /// the lease ended or the node closed since the commit, or the Spot cannot open, it is
    /// discarded with its authority like any other one (§5.1). The first two return false. The
    /// queue of an Instance Spot stays closed until <see cref="OpenInstanceAsync"/>.
    /// </summary>
    internal async ValueTask<bool> PublishReservedAsync(
        PreparedReservedSpot prepared,
        string stableType,
        ZLinkAuthoritySnapshot committed
    )
    {
        try
        {
            return await PublishReservedCoreAsync(prepared, stableType, committed)
                .ConfigureAwait(false);
        }
        finally
        {
            prepared.Admission?.Release();
        }
    }

    private async ValueTask<bool> PublishReservedCoreAsync(
        PreparedReservedSpot prepared,
        string stableType,
        ZLinkAuthoritySnapshot committed
    )
    {
        if (prepared.Existing)
            return true;
        var instanceType = prepared.InstanceStableType;
        var activation = prepared.Activation;
        var open = false;
        try
        {
            if (lifecycle is not null)
                await lifecycle
                    .SpotLocations.TrackCommittedAsync(
                        committed,
                        ZLinkMeshName.FromBoundary(
                            _spotChannelName.Value,
                            nameof(_spotChannelName)
                        ),
                        activation.RuntimeSpotId,
                        stableType,
                        instanceType is null ? ZLinkSpotKind.User : ZLinkSpotKind.Instance,
                        node.RoutingId,
                        node.MeshStatus().LifecycleGeneration,
                        deactivate: _ => runtime.DiscardLocationExecutionAsync(activation)
                    )
                    .ConfigureAwait(false);
            // The node's stop and a lease loss both end the Spots they can see. One that came
            // before this Spot was added did not see it, and one that comes later will.
            open =
                await _lane
                    .RunAsync(() =>
                    {
                        if (
                            !_preparedSpots.TryGetValue(activation.SpotId, out var currentPrepared)
                            || !ReferenceEquals(currentPrepared, activation)
                        )
                            return false;
                        _preparedSpots.Remove(activation.SpotId);
                        if (_closed)
                            return false;
                        if (_spots.ContainsKey(activation.SpotId))
                            throw new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.Unavailable,
                                $"SPOT '{activation.SpotId}' became visible before publication."
                            );
                        if (instanceType is null)
                            AddActivationLocked(activation);
                        else
                        {
                            if (
                                activation is ZLinkInstanceSpotActivation instance
                                && committed is not null
                            )
                                instance.RecordReadyAuthorityFence(
                                    committed.AuthorityOwnerGeneration,
                                    checked((ulong)committed.OwnerLeaseGeneration)
                                );
                            RegisterSpotLocked(activation.RuntimeSpotId, activation);
                            _instanceSpotTypes.Add(activation.SpotId, instanceType);
                        }
                        return true;
                    })
                    .ConfigureAwait(false)
                && (
                    lifecycle is null
                    || !await lifecycle
                        .HasOwnerLeaseEndedAsync(
                            new(committed.OwnerId, committed.OwnerLeaseGeneration)
                        )
                        .ConfigureAwait(false)
                );
        }
        finally
        {
            if (!open)
                await runtime.DiscardLocationExecutionAsync(activation).ConfigureAwait(false);
        }
        if (!open)
            return false;
        ZLinkRuntimeMetrics.RecordSpotCreated(
            registration.SpotNodeName,
            instanceType is null ? "user" : "instance"
        );
        if (instanceType is null)
            await activation._serial.FinishPublishedUserPreparationAsync().ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// Opens the queue of a published Instance Spot once it holds the message that activated it and
    /// those that joined (Location runtime §7.1). Messages that already used the Ready route wait in
    /// the native mailbox and enter behind them.
    /// </summary>
    internal async ValueTask OpenInstanceAsync(PreparedReservedSpot prepared, Task firstMessage)
    {
        if (prepared.Existing)
            return;
        var activation = prepared.Activation;
        await _lane
            .RunAsync(() =>
            {
                if (
                    _spots.TryGetValue(activation.SpotId, out var current)
                    && ReferenceEquals(current, activation)
                )
                    activation.AttachNativeDispatch();
            })
            .ConfigureAwait(false);
        activation._serial.OpenAfterActivation(firstMessage);
    }

    internal ValueTask ValidateRelocatedReservedAsync(
        PreparedReservedSpot prepared,
        string stableType,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        CancellationToken cancellationToken
    ) =>
        prepared.Existing || lifecycle is null
            ? ValueTask.CompletedTask
            : ValidateRelocatedReservedCoreAsync(
                prepared,
                stableType,
                objectGeneration,
                authorityOwnerGeneration,
                cancellationToken
            );

    private async ValueTask ValidateRelocatedReservedCoreAsync(
        PreparedReservedSpot prepared,
        string stableType,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        CancellationToken cancellationToken
    )
    {
        var activation = prepared.Activation;
        var status = await lifecycle!
            .SpotLocations.TrackRelocatedAsync(
                ZLinkMeshName.FromBoundary(_spotChannelName.Value, nameof(_spotChannelName)),
                activation.RuntimeSpotId,
                objectGeneration,
                authorityOwnerGeneration,
                stableType,
                node.RoutingId,
                node.MeshStatus().LifecycleGeneration,
                activation.SpotKind,
                deactivate: _ => runtime.DiscardLocationExecutionAsync(activation),
                cancellationToken
            )
            .ConfigureAwait(false);
        if (status != ZLinkLocationWriteStatus.Stored)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"SPOT '{activation.SpotId}' relocation authority is not published for this target.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        if (activation is ZLinkInstanceSpotActivation instance)
            instance.RecordReadyAuthorityFence(
                authorityOwnerGeneration,
                checked((ulong)lifecycle.OwnerToken.LeaseGeneration)
            );
    }

    internal async ValueTask PublishRelocatedReservedAsync(PreparedReservedSpot prepared)
    {
        try
        {
            await PublishRelocatedReservedCoreAsync(prepared).ConfigureAwait(false);
        }
        finally
        {
            prepared.Admission?.Release();
        }
    }

    private async ValueTask PublishRelocatedReservedCoreAsync(PreparedReservedSpot prepared)
    {
        if (prepared.Existing)
            return;
        await _lane
            .RunAsync(() =>
            {
                if (_spots.ContainsKey(prepared.Activation.SpotId))
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        $"SPOT '{prepared.Activation.SpotId}' became visible before relocation publication."
                    );
                if (
                    !_preparedSpots.TryGetValue(prepared.Activation.SpotId, out var currentPrepared)
                    || !ReferenceEquals(currentPrepared, prepared.Activation)
                )
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        $"SPOT '{prepared.Activation.SpotId}' prepared incarnation is no longer current."
                    );
                _preparedSpots.Remove(prepared.Activation.SpotId);
                PublishActivationLocked(prepared.Activation);
                if (prepared.InstanceStableType is not null)
                    _instanceSpotTypes.Add(
                        prepared.Activation.SpotId,
                        prepared.InstanceStableType
                            ?? throw new InvalidOperationException(
                                "Instance Spot stable type is missing."
                            )
                    );
            })
            .ConfigureAwait(false);
        ZLinkRuntimeMetrics.RecordSpotCreated(
            registration.SpotNodeName,
            prepared.Activation.KindName
        );
        await prepared.Activation._serial.FinishActivationPreparation().ConfigureAwait(false);
    }

    //  The remaining relocation coordinator is outside this conversion's allowed
    //  caller set. Keep its synchronous boundary while the catalog's state API
    //  itself stays lane-backed.
    internal void PublishRelocatedReserved(PreparedReservedSpot prepared) =>
        AwaitStateLane(PublishRelocatedReservedAsync(prepared));

    internal ValueTask<ZLinkInstanceSpotActivation?> TryGetReadyInstanceActivationAsync(
        string spotId,
        string stableType
    ) =>
        _lane.RunAsync(() =>
        {
            if (
                !IsClosingLocked(spotId)
                && _spots.TryGetValue(spotId, out var existing)
                && existing is ZLinkInstanceSpotActivation instance
                && !instance.HasAnyBarrier
                && runtime.CheckLocationExecutionTerm(existing.ExecutionTerm)
                    == ZLinkObjectExecutionStatus.Allowed
                && instance.IsLocationExecutionAllowed
                && _instanceSpotTypes.TryGetValue(spotId, out var existingStableType)
                && string.Equals(existingStableType, stableType, StringComparison.Ordinal)
                && registration.InstanceSpotFactories.TryGetValue(stableType, out var factory)
                && factory.SpotType.IsInstanceOfType(existing.Spot)
            )
            {
                return instance;
            }
            return null;
        });

    internal ValueTask<ZLinkSpotActivation?> TryGetInstanceActivationAsync(
        string spotId,
        string stableType,
        ulong? objectGeneration
    ) =>
        _lane.RunAsync(() =>
        {
            if (
                _spots.TryGetValue(spotId, out var existing)
                && _instanceSpotTypes.TryGetValue(spotId, out var existingStableType)
                && string.Equals(existingStableType, stableType, StringComparison.Ordinal)
                && (
                    objectGeneration is null
                    || existing.NativeSpot.LifecycleGeneration == objectGeneration
                )
                && registration.InstanceSpotFactories.TryGetValue(stableType, out var factory)
                && factory.SpotType.IsInstanceOfType(existing.Spot)
            )
            {
                return existing;
            }
            return null;
        });

    internal ValueTask<ZLinkSpotActivation?> TryGetPerActorRelocationShellAsync(
        string spotId,
        ulong objectGeneration,
        RoutingId nodeRid,
        ulong nodeLifecycleGeneration,
        ZLinkLocationOwnerToken owner
    ) =>
        _lane.RunAsync(() =>
        {
            if (
                !IsClosingLocked(spotId)
                && _spots.TryGetValue(spotId, out var existing)
                && existing.ExecutionMode == ZLinkUserSpotExecutionMode.PerActor
                && existing.ObjectGeneration == objectGeneration
                && existing.NodeRid == nodeRid
                && existing.SourceNodeLifecycleGeneration == nodeLifecycleGeneration
                && existing.SourceOwnerToken == owner
            )
            {
                return existing;
            }
            return null;
        });

    //  ZLinkStandaloneActorRelocationRuntime is outside the allowed caller
    //  set for this conversion; preserve that synchronous compatibility edge.
    internal bool TryGetPerActorRelocationShell(
        string spotId,
        ulong objectGeneration,
        RoutingId nodeRid,
        ulong nodeLifecycleGeneration,
        ZLinkLocationOwnerToken owner,
        out ZLinkSpotActivation activation
    )
    {
        activation = AwaitStateLane(
            TryGetPerActorRelocationShellAsync(
                spotId,
                objectGeneration,
                nodeRid,
                nodeLifecycleGeneration,
                owner
            )
        )!;
        return activation is not null;
    }

    internal async ValueTask DiscardReservedAsync(PreparedReservedSpot prepared)
    {
        if (prepared.Existing)
            return;
        try
        {
            await _lane
                .RunAsync(() =>
                {
                    if (
                        _preparedSpots.TryGetValue(
                            prepared.Activation.SpotId,
                            out var currentPrepared
                        ) && ReferenceEquals(currentPrepared, prepared.Activation)
                    )
                        _preparedSpots.Remove(prepared.Activation.SpotId);
                })
                .ConfigureAwait(false);
            await prepared.Activation.DisposeAsync().ConfigureAwait(false);
        }
        finally
        {
            prepared.Admission?.Release();
        }
    }

    internal ValueTask<ReservedSpotCloseReadiness> CloseReadinessAsync(string spotId) =>
        _lane.RunAsync(() =>
        {
            if (!_spots.TryGetValue(spotId, out var activation))
                return ReservedSpotCloseReadiness.LocalMissing;
            if (IsClosingLocked(spotId))
                return ReservedSpotCloseReadiness.Closing;
            return activation.JoinedActorCount == 0
                ? ReservedSpotCloseReadiness.Ready
                : ReservedSpotCloseReadiness.HasActors;
        });

    private static SpotRef Reference(ZLinkSpotActivation activation) =>
        new(
            activation.SpotId,
            activation.NativeSpot.LifecycleGeneration,
            activation.SpotNodeName,
            activation.NodeRid
        );

    public ValueTask<ZLinkSpotInfo?> GetAsync(string spotId, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkSpotInfo?>(() =>
        {
            ZLinkSpotInfo? result = _spots.TryGetValue(spotId, out var activation)
                ? new ZLinkSpotInfo(activation.SpotId)
                : null;
            return result;
        });
    }

    public ValueTask<IReadOnlyList<ZLinkSpotInfo>> ListAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<IReadOnlyList<ZLinkSpotInfo>>(() =>
        {
            IReadOnlyList<ZLinkSpotInfo> result = _spots
                .Values.Select(static activation => new ZLinkSpotInfo(activation.SpotId))
                .OrderBy(static item => item.SpotId, StringComparer.Ordinal)
                .ToArray();
            return result;
        });
    }

    public async ValueTask<bool> CloseAsync(string spotId, CancellationToken cancellationToken)
    {
        return await CloseAsync(spotId, null, cancellationToken).ConfigureAwait(false);
    }

    internal ValueTask<bool> CloseAsync(
        string spotId,
        ulong objectGeneration,
        CancellationToken cancellationToken
    ) =>
        CloseCoreAsync(
            spotId,
            null,
            releaseLocation: true,
            requireNoActors: true,
            ZLinkSpotCloseReason.ExplicitClose,
            cancellationToken,
            objectGeneration
        );

    internal async ValueTask<bool> CloseFromContextAsync(
        ZLinkSpotActivation activation,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var claimed = RegisterClose(
            activation.SpotId,
            activation.ObjectGeneration,
            activation,
            cancellationToken
        );
        if (claimed.Joined is { } joined)
            return await joined.ConfigureAwait(false);

        var transaction = claimed.Owner!.Value.Transaction;
        return await RunContextCloseOwnerAsync(activation, transaction).ConfigureAwait(false);
    }

    private async ValueTask<bool> RunContextCloseOwnerAsync(
        ZLinkSpotActivation activation,
        TaskCompletionSource<bool> transaction
    )
    {
        ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease? operation = null;
        try
        {
            var attempt = activation.PostLifecycleOperation(
                async (current, ct) =>
                {
                    var turn = ZLinkSerialTurn.Current!;
                    await current.BeginCloseBoundaryAsync(ct).ConfigureAwait(false);
                    try
                    {
                        operation = (
                            await turn.YieldFrameworkCallAsync(
                                    _ => runtime.AdmitOperationAsync(allowDuringRelocation: true),
                                    ct
                                )
                                .ConfigureAwait(false)
                        ).Enter();
                    }
                    catch
                    {
                        current.AbortCloseBoundary();
                        throw;
                    }
                    return await CloseOnLifecycleLaneAsync(current, null, null, "Spot context", ct)
                        .ConfigureAwait(false);
                }
            );
            return await CompleteExplicitCloseAsync(activation, transaction, attempt)
                .ConfigureAwait(false);
        }
        finally
        {
            // The record acquires admission; completion owns it through successor publication.
            operation?.Dispose();
        }
    }

    internal async ValueTask<bool> CloseAsync(
        string spotId,
        DateTimeOffset? deadline,
        CancellationToken cancellationToken
    )
    {
        return await CloseCoreAsync(
                spotId,
                deadline,
                releaseLocation: true,
                requireNoActors: true,
                ZLinkSpotCloseReason.ExplicitClose,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal ValueTask<bool> CloseReservedAsync(
        string spotId,
        DateTimeOffset? deadline,
        UserSpotCloseFence fence,
        CancellationToken cancellationToken
    ) =>
        CloseCoreAsync(
            spotId,
            deadline,
            releaseLocation: false,
            requireNoActors: true,
            ZLinkSpotCloseReason.ExplicitClose,
            cancellationToken,
            fence.ObjectGeneration,
            fence
        );

    // The owner retains the shared transaction. A joining caller retains only
    // its cancellable wait, established when the catalog decides the claim.
    private readonly record struct CloseRegistration(
        (ZLinkSpotActivation Activation, TaskCompletionSource<bool> Transaction)? Owner,
        Task<bool>? Joined
    );

    // Lookup reads the Spot's admission seal (spec 06 §7 step 2, §9); the seal,
    // not the catalog, decides whether new work is admitted.
    private bool IsClosingLocked(string spotId) =>
        _spots.TryGetValue(spotId, out var activation) && activation.HasClosingSeal;

    private CloseRegistration RegisterCloseLocked(
        string spotId,
        ulong? objectGeneration,
        CancellationToken cancellationToken
    )
    {
        _spots.TryGetValue(spotId, out var current);
        if (objectGeneration is { } expected && current is not null)
            ThrowIfOtherIncarnation(spotId, expected, current.ObjectGeneration);
        var generation = objectGeneration ?? current?.ObjectGeneration;
        return generation is { } value
            ? RegisterClose(current?.SpotId ?? spotId, value, current, cancellationToken)
            : default;
    }

    private CloseRegistration RegisterClose(
        string spotId,
        ulong objectGeneration,
        ZLinkSpotActivation? activation,
        CancellationToken cancellationToken
    )
    {
        var key = (spotId, objectGeneration);
        if (!_closes.TryGetValue(key, out var pending))
        {
            if (activation is null)
                return default;
            var transaction = new TaskCompletionSource<bool>(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            pending = _closes.GetOrAdd(key, transaction);
            if (ReferenceEquals(pending, transaction))
                return new CloseRegistration((activation, transaction), null);
        }
        CloseTransactionJoined?.Invoke();
        return new CloseRegistration(null, pending.Task.WaitAsync(cancellationToken));
    }

    private void ReleaseClose(
        ZLinkSpotActivation activation,
        TaskCompletionSource<bool> transaction
    ) => _closes.TryRemove(new((activation.SpotId, activation.ObjectGeneration), transaction));

    private void CompleteClose(
        ZLinkSpotActivation activation,
        TaskCompletionSource<bool> transaction,
        bool? result = null,
        Exception? exception = null
    )
    {
        if (exception is null)
            transaction.TrySetResult(result ?? true);
        else
            transaction.TrySetException(exception);
        ReleaseClose(activation, transaction);
    }

    internal ValueTask<int> CloseTransactionCountAsync() => _lane.RunAsync(() => _closes.Count);

    private async ValueTask<bool> CloseCoreAsync(
        string spotId,
        DateTimeOffset? deadline,
        bool releaseLocation,
        bool requireNoActors,
        ZLinkSpotCloseReason reason,
        CancellationToken cancellationToken,
        ulong? objectGeneration = null,
        UserSpotCloseFence? fence = null,
        ZLinkSpotClosingDeadline? closingDeadline = null
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (
            objectGeneration is not null
            && ZLinkSpotAmbientContext.CurrentOrDefault is { } caller
            && caller.SpotId == spotId
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"Spot '{spotId}' closes itself through its context Close."
            );
        // External Close resolves its exact incarnation and claims on the catalog lane.
        var (registration, attempt) = await _lane
            .RunAsync(() =>
            {
                var claimed = RegisterCloseLocked(spotId, objectGeneration, cancellationToken);
                var posted =
                    objectGeneration is not null && claimed.Owner is { } owner
                        ? ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(() =>
                            PostExplicitClose(owner.Activation, fence, deadline, reason)
                        )
                        : null;
                return (claimed, posted);
            })
            .ConfigureAwait(false);
        if (registration.Joined is { } joined)
            return await joined.ConfigureAwait(false);
        if (registration.Owner is not { } closeOwner)
            return objectGeneration is { } expectedGeneration
                && await CloseWithoutActivationAsync(spotId, expectedGeneration, cancellationToken)
                    .ConfigureAwait(false);
        var (activation, transaction) = closeOwner;

        // A Close that names the incarnation is the Spot Close of spec §7;
        // any other Close is operational cleanup.
        if (objectGeneration is null)
            return await ExecuteCloseTransactionAsync(
                    spotId,
                    activation,
                    transaction,
                    reason,
                    deadline,
                    releaseLocation,
                    requireNoActors,
                    closingDeadline,
                    cancellationToken
                )
                .ConfigureAwait(false);

        var explicitClose = CompleteExplicitCloseAsync(activation, transaction, attempt).AsTask();
        if (!cancellationToken.CanBeCanceled)
            return await explicitClose.ConfigureAwait(false);
        _ = explicitClose.ContinueWith(
            static task => _ = task.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default
        );
        return await explicitClose.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    private void PublishActivationLocked(ZLinkSpotActivation activation)
    {
        if (
            lifecycle is not null
            && lifecycle.CheckExecutionTerm(activation.ExecutionTerm)
                != ZLinkObjectExecutionStatus.Allowed
        )
            throw lifecycle.RuntimeOwnerAdmissionClosed();
        lifecycle?.EnsureSpotAvailable(activation.SpotId);
        AddActivationLocked(activation);
    }

    private void AddActivationLocked(ZLinkSpotActivation activation)
    {
        // Ready includes the Location Store commit. Until publication the existing
        // Spot ingress queue owns multicast payloads without running handlers.
        activation.AttachNativeDispatch();
        RegisterSpotLocked(activation.RuntimeSpotId, activation);
    }

    private void RegisterSpotLocked(
        ZLinkSpotId spotId,
        ZLinkSpotActivation activation,
        bool replace = false
    )
    {
        activation.IsolationCreationRenewal = long.MaxValue;
        if (replace)
            _spots[spotId] = activation;
        else
            _spots.Add(spotId, activation);
        Interlocked.MemoryBarrier();
        activation.IsolationCreationRenewal = lifecycle?.CurrentIsolationRenewalSequence() ?? 0;
    }

    /// <summary>A created User Spot claims its authority before it becomes
    /// addressable. A claim that cannot be stored fails creation because an
    /// unadvertised or doubly claimed Spot would break single activation.</summary>
    private async ValueTask ClaimSpotLocationAsync(
        ZLinkSpotActivation activation,
        Type spotType,
        CancellationToken cancellationToken
    )
    {
        await ClaimSpotLocationAsync(
                activation,
                spotType.FullName,
                activation.NativeSpot.LifecycleGeneration,
                authorityOwnerGeneration: 0,
                ZLinkSpotKind.User,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private async ValueTask ClaimSpotLocationAsync(
        ZLinkSpotActivation activation,
        string? spotType,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        ZLinkSpotKind spotKind,
        CancellationToken cancellationToken
    )
    {
        if (lifecycle is null)
            return;

        var spotId = activation.SpotId;
        var status = await lifecycle
            .SpotLocations.ClaimAsync(
                ZLinkMeshName.FromBoundary(_spotChannelName.Value, nameof(_spotChannelName)),
                activation.RuntimeSpotId,
                objectGeneration,
                spotType,
                node.RoutingId,
                node.MeshStatus().LifecycleGeneration,
                spotKind,
                authorityOwnerGeneration,
                deactivate: _ => runtime.DiscardLocationExecutionAsync(activation),
                cancellationToken
            )
            .ConfigureAwait(false);
        if (status == ZLinkLocationWriteStatus.Stored)
            return;

        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.InternalFailure,
            status == ZLinkLocationWriteStatus.RejectedConflict
                ? $"SPOT '{spotId}' location in mesh '{_spotChannelName}' is owned by another node."
                : $"SPOT '{spotId}' location claim failed because the location store is unavailable."
        );
    }

    internal ValueTask RecordAuthorityWriteAsync(
        ZLinkAuthorityKey key,
        ZLinkAuthoritySnapshot stored
    ) => lifecycle?.RecordAuthorityWriteAsync(key, stored) ?? ValueTask.CompletedTask;

    private async ValueTask ReleaseSpotLocationAsync(ZLinkSpotId spotId, bool hostShutdown = false)
    {
        if (lifecycle is not null)
            await lifecycle
                .SpotLocations.ReleaseAsync(
                    ZLinkMeshName.FromBoundary(_spotChannelName.Value, nameof(_spotChannelName)),
                    spotId,
                    hostShutdown: hostShutdown
                )
                .ConfigureAwait(false);
    }

    private ValueTask ForgetSpotLocationAsync(ZLinkSpotId spotId, ulong objectGeneration) =>
        lifecycle?.SpotLocations.ForgetTrackedAsync(spotId, objectGeneration)
        ?? ValueTask.CompletedTask;

    private ValueTask<IReadOnlyCollection<ZLinkSpotActivation>> SnapshotActivationsAsync() =>
        _lane.RunAsync<IReadOnlyCollection<ZLinkSpotActivation>>(() => _spots.Values.ToArray());

    // Operational cleanup (relocation drain, host shutdown and owner-lease
    // loss) quiesces and disposes the Spot without the Spot Close authority
    // transition of spec 06-spot-address-messaging §7. Idle eviction passes its
    // exact ObjectGeneration to CloseCoreAsync so it follows spec §7.
    private async ValueTask<bool> ExecuteCloseTransactionAsync(
        string spotId,
        ZLinkSpotActivation activation,
        TaskCompletionSource<bool> transaction,
        ZLinkSpotCloseReason reason,
        DateTimeOffset? deadline,
        bool releaseLocation = true,
        bool requireNoActors = true,
        ZLinkSpotClosingDeadline? closingDeadline = null,
        CancellationToken cancellationToken = default
    )
    {
        var drainCancelled = false;
        try
        {
            bool closed;
            try
            {
                closed = await activation
                    .TryCloseIfNoActorsAsync(
                        reason,
                        closingDeadline
                            ?? (
                                deadline is { } wallTime
                                    ? ZLinkSpotClosingDeadline.FromWallTime(
                                        wallTime,
                                        frameworkRegistration.TimeProvider
                                    )
                                    : ZLinkSpotClosingDeadline.After(
                                        activation.DefaultRequestTimeout,
                                        frameworkRegistration.TimeProvider
                                    )
                            ),
                        requireNoActors,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception exception)
                when (reason == ZLinkSpotCloseReason.HostShutdown
                    && cancellationToken.IsCancellationRequested
                    && exception is OperationCanceledException
                )
            {
                // The drain deadline cancelled this close. Leave the activation
                // tracked and its location claimed so forced-stop cleanup can
                // still find and close this Spot; only the close transaction
                // ends, with the cancellation.
                drainCancelled = true;
                CompleteClose(activation, transaction, exception: exception);
                throw;
            }
            catch (Exception exception) when (reason == ZLinkSpotCloseReason.HostShutdown)
            {
                var failures = new ZLinkFailureCollector(exception);
                await failures.CaptureAsync(activation.DisposeAsync).ConfigureAwait(false);
                if (releaseLocation)
                    await failures
                        .CaptureAsync(() =>
                            ReleaseSpotLocationAsync(
                                ZLinkSpotId.FromBoundary(spotId, nameof(spotId)),
                                hostShutdown: true
                            )
                        )
                        .ConfigureAwait(false);
                failures.ThrowIfAny();
                throw;
            }
            if (!closed)
            {
                CompleteClose(activation, transaction, result: false);
                return false;
            }

            await activation.DisposeAsync().ConfigureAwait(false);
            await RemoveActivationAsync(activation).ConfigureAwait(false);
            if (releaseLocation)
                await ReleaseSpotLocationAsync(
                        ZLinkSpotId.FromBoundary(spotId, nameof(spotId)),
                        hostShutdown: reason == ZLinkSpotCloseReason.HostShutdown
                    )
                    .ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            if (!drainCancelled)
                await RemoveActivationAsync(activation).ConfigureAwait(false);
            CompleteClose(activation, transaction, exception: exception);
            throw;
        }

        ZLinkRuntimeMetrics.RecordSpotClosed(registration.SpotNodeName, activation.KindName);
        CompleteClose(activation, transaction);
        return true;
    }

    private enum CloseAuthorityState
    {
        // Step 1 did not transition: Close ends with false and authority is unchanged.
        Kept,

        // No Store authority row (Instance Spot or no Store): step 4 releases the location.
        Local,

        // Authority is Closing for this owner and generation: step 4 deletes it.
        Closing,
    }

    private readonly record struct CloseAuthority(
        CloseAuthorityState State,
        ZLinkAuthorityKey Key = default,
        string? StoreVersion = null
    );

    // One Spot Close attempt (spec 06-spot-address-messaging §7) for a caller that
    // names the incarnation: manager SpotRef, command 48 fence or context
    // generation. The attempt is one item on the Spot lifecycle lane. Null means
    // the lane no longer admits work, so the attempt did not run.
    private Task<(
        bool Closed,
        ZLinkSpotActivation? Successor,
        ZLinkAuthoritySnapshot? Authority,
        ZLinkFrameworkException? IntentFailure
    )>? PostExplicitClose(
        ZLinkSpotActivation activation,
        UserSpotCloseFence? fence,
        DateTimeOffset? deadline,
        ZLinkSpotCloseReason reason = ZLinkSpotCloseReason.ExplicitClose
    ) =>
        activation.PostLifecycleOperation(
            async (current, ct) =>
            {
                await current.BeginCloseBoundaryAsync(ct).ConfigureAwait(false);
                return await CloseOnLifecycleLaneAsync(
                        current,
                        fence,
                        deadline,
                        reason == ZLinkSpotCloseReason.IdleEvicted ? "idle eviction"
                            : fence is null ? "local Spot manager"
                            : "remote Spot manager (command 48)",
                        ct,
                        reason
                    )
                    .ConfigureAwait(false);
            }
        );

    private async ValueTask<(
        bool Closed,
        ZLinkSpotActivation? Successor,
        ZLinkAuthoritySnapshot? Authority,
        ZLinkFrameworkException? IntentFailure
    )> CloseOnLifecycleLaneAsync(
        ZLinkSpotActivation activation,
        UserSpotCloseFence? fence,
        DateTimeOffset? deadline,
        string closeSource,
        CancellationToken cancellationToken,
        ZLinkSpotCloseReason reason = ZLinkSpotCloseReason.ExplicitClose
    )
    {
        var turn =
            ZLinkSerialTurn.Current
            ?? throw new InvalidOperationException("Spot Close runs on the Spot lifecycle lane.");

        // Step 1. Membership is read on this lane, after every Join and leave
        // accepted before this Close decided its membership result. Until
        // Closing is committed, every outcome leaves authority and admission as
        // they were and drops this Close registration.
        CloseAuthority authority;
        try
        {
            authority =
                activation.JoinedActorCount != 0
                || reason == ZLinkSpotCloseReason.IdleEvicted
                    && !IsIdleInstanceCandidateForClose(activation)
                    ? new CloseAuthority(CloseAuthorityState.Kept)
                    : await turn.YieldFrameworkCallAsync(
                            ct => BeginCloseAuthorityAsync(activation, fence, ct),
                            cancellationToken
                        )
                        .ConfigureAwait(false);
        }
        catch
        {
            activation.AbortCloseBoundary();
            throw;
        }
        if (authority.State == CloseAuthorityState.Kept)
        {
            activation.AbortCloseBoundary();
            return (false, null, null, null);
        }

        // Closing CAS 이후에는 원 incarnation을 Ready로 되돌리지 않는다.
        // CAS 전에 설정한 gate boundary를 유지하며 이미 시작한 호출만 완료한다.
        activation.BeginCommittedClose(closeSource);
        runtime.NotifyRelocationWorkChanged();
        try
        {
            await activation.AwaitStartedCloseCallsAsync(cancellationToken).ConfigureAwait(false);
            await activation
                .InvokeExplicitClosingAsync(
                    deadline is { } wallTime
                        ? ZLinkSpotClosingDeadline.FromWallTime(
                            wallTime,
                            frameworkRegistration.TimeProvider
                        )
                        : null,
                    reason
                )
                .ConfigureAwait(false);
            var releaseFailure = await turn.YieldFrameworkCallAsync(
                    _ => new ValueTask<AggregateException?>(
                        activation.ReleaseLocalResourcesAsync()
                    ),
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (releaseFailure is not null)
            {
                throw releaseFailure;
            }
            var released = await turn.YieldFrameworkCallAsync(
                    ct => ReleaseCloseAuthorityAsync(activation, authority, ct),
                    cancellationToken
                )
                .ConfigureAwait(false);
            return (true, released.Successor, released.Authority, released.IntentFailure);
        }
        catch (Exception error)
        {
            activation.SetSuccessorFailure(error);
            throw;
        }
    }

    private async ValueTask<bool> CompleteExplicitCloseAsync(
        ZLinkSpotActivation activation,
        TaskCompletionSource<bool> transaction,
        Task<(
            bool Closed,
            ZLinkSpotActivation? Successor,
            ZLinkAuthoritySnapshot? Authority,
            ZLinkFrameworkException? IntentFailure
        )>? attempt
    )
    {
        if (attempt is null)
        {
            var closedLane = new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ShuttingDown,
                $"Spot '{activation.SpotId}' no longer admits lifecycle work."
            );
            CompleteClose(activation, transaction, exception: closedLane);
            _ = transaction.Task.Exception;
            throw closedLane;
        }

        (
            bool Closed,
            ZLinkSpotActivation? Successor,
            ZLinkAuthoritySnapshot? Authority,
            ZLinkFrameworkException? IntentFailure
        ) outcome = default;
        try
        {
            outcome = await attempt.ConfigureAwait(false);
            if (outcome.Closed)
            {
                await activation
                    .SetSuccessorAsync(
                        outcome.Successor,
                        outcome.Authority,
                        outcome.IntentFailure,
                        completeSuccessor =>
                            _lane.RunAsync(async () =>
                            {
                                if (outcome.Successor is { } successor)
                                {
                                    lifecycle?.EnsureSpotAvailable(successor.SpotId);
                                    RegisterSpotLocked(
                                        activation.RuntimeSpotId,
                                        successor,
                                        replace: true
                                    );
                                }
                                await ZLinkRuntimeTaskRunner
                                    .WithoutExecutionContextFlow(completeSuccessor)
                                    .ConfigureAwait(false);
                                outcome.Successor?.AttachNativeDispatch();
                            })
                    )
                    .ConfigureAwait(false);
                if (outcome.Successor is { } publishedSuccessor)
                    await publishedSuccessor
                        ._serial.FinishActivationPreparation()
                        .ConfigureAwait(false);
            }
        }
        catch (Exception exception)
        {
            var failures = new ZLinkFailureCollector(exception);
            if (activation.HasCommittedClose)
            {
                activation.SetSuccessorFailure(exception);
                if (outcome.Successor is { } successor && outcome.Authority is { } authority)
                {
                    await failures.CaptureAsync(successor.DisposeAsync).ConfigureAwait(false);
                    await failures
                        .CaptureAsync(async () =>
                        {
                            var store =
                                runtime.Registration.Locations.ResolveStore()
                                ?? throw new InvalidOperationException(
                                    "Reincarnate authority store is unavailable."
                                );
                            var deleted = await store
                                .CompareExchangeAuthorityAsync(
                                    ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(
                                        activation.SpotId
                                    ),
                                    authority.StoreVersion,
                                    new ZLinkAuthorityMutation.Delete(),
                                    CancellationToken.None
                                )
                                .ConfigureAwait(false);
                            if (deleted is not ZLinkAuthorityCompareExchangeResult.Deleted)
                                throw new ZLinkFrameworkException(
                                    ZLinkFrameworkErrorKind.Unavailable,
                                    "Failed publication could not delete its exact new generation."
                                );
                            if (runtime.LocationLifecycle is { } lifecycle)
                                await lifecycle
                                    .SpotLocations.ForgetTrackedAsync(
                                        successor.RuntimeSpotId,
                                        successor.ObjectGeneration
                                    )
                                    .ConfigureAwait(false);
                        })
                        .ConfigureAwait(false);
                }
                await failures.CaptureAsync(async () =>
                    await activation.PendingApplicationCompletion.ConfigureAwait(false)
                );
                await failures.CaptureAsync(activation.DisposeAsync);
                await failures
                    .CaptureAsync(() =>
                        _lane.RunAsync(() =>
                        {
                            RemoveActivationLocked(activation);
                            RemoveActivationLocked(outcome.Successor);
                        })
                    )
                    .ConfigureAwait(false);
            }
            CompleteClose(activation, transaction, exception: failures.BuildException()!);
            _ = transaction.Task.Exception;
            failures.ThrowIfAny();
            throw;
        }
        if (!outcome.Closed)
        {
            CompleteClose(activation, transaction, result: false);
            return false;
        }

        // Close lifecycle 완료 뒤 record ownership과 native publication을 넘긴다.
        try
        {
            await activation.PendingApplicationCompletion.ConfigureAwait(false);
            await activation.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            runtime.ErrorSink.ReportRuntimeTaskException("spot-close-finalization", exception);
        }
        ZLinkRuntimeMetrics.RecordSpotClosed(registration.SpotNodeName, activation.KindName);
        await CloseRegistrationReleasedBeforeTerminal().ConfigureAwait(false);
        CompleteClose(activation, transaction);
        return true;
    }

    // The one decider for "another generation of the same Spot ID" (spec §7):
    // the caller's SpotRef generation against the incarnation observed for it,
    // which is the owner's local activation, otherwise the Store authority.
    internal static void ThrowIfOtherIncarnation(string spotId, ulong expected, ulong observed)
    {
        if (observed != expected)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"Spot '{spotId}' generation {expected} is not the current generation {observed}."
            )
            {
                FrameworkFailureCode = (int)Pb.FrameworkErrorCode.SpotGenerationStale,
            };
    }

    // No local activation or retained Close owns this incarnation (§7, §7.1).
    // Store absence ends Close with false; another generation is stale.
    // Closing without a local transaction cannot be classified as a relocation seal.
    private async ValueTask<bool> CloseWithoutActivationAsync(
        string spotId,
        ulong objectGeneration,
        CancellationToken cancellationToken
    )
    {
        if (frameworkRegistration.Locations.ResolveStore() is not { } store)
            return false;
        var read = await store
            .ReadAuthorityAsync(
                ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId),
                cancellationToken
            )
            .ConfigureAwait(false);
        if (read is not ZLinkAuthorityReadResult.Found found)
            return false;
        ThrowIfOtherIncarnation(spotId, objectGeneration, found.Snapshot.ObjectGeneration);
        if (ZLinkUserSpotAuthorityPayloadCodec.IsSpotClosing(found.Snapshot))
            return false;
        throw CloseMoving(
            $"User Spot '{spotId}' authority names an incarnation this owner does not host."
        );
    }

    private static ZLinkFrameworkException CloseMoving(string message) =>
        new(ZLinkFrameworkErrorKind.Unavailable, message, ZLinkRetryAdvice.RetryAfterBackoff)
        {
            FrameworkFailureCode = (int)Pb.FrameworkErrorCode.SpotMoving,
        };

    private async ValueTask<CloseAuthority> BeginCloseAuthorityAsync(
        ZLinkSpotActivation activation,
        UserSpotCloseFence? fence,
        CancellationToken cancellationToken
    )
    {
        var store = frameworkRegistration.Locations.ResolveStore();
        if (store is null)
            return new CloseAuthority(CloseAuthorityState.Local);
        var spotId = activation.SpotId;
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId);
        var read = await store.ReadAuthorityAsync(key, cancellationToken).ConfigureAwait(false);
        if (read is not ZLinkAuthorityReadResult.Found found)
            return new CloseAuthority(CloseAuthorityState.Kept);
        var snapshot = found.Snapshot;
        ThrowIfOtherIncarnation(spotId, activation.ObjectGeneration, snapshot.ObjectGeneration);
        var progress = snapshot.Relocation;
        var committed =
            progress is not null
            && ZLinkAuthorityRelocation.MatchesCommittedTarget(
                snapshot,
                progress.RelocationId,
                null
            );
        if (progress is { Phase: not Pb.RelocationPhase.Aborted } && !committed)
            throw CloseMoving($"Spot '{spotId}' authority is still relocating.");

        var userDecoded = ZLinkUserSpotAuthorityPayloadCodec.TryDecode(
            snapshot.Payload.Span,
            out var authority
        );
        if (
            activation.PlacementKind == ZLinkPlacementObjectKind.UserSpot
            && snapshot.Relocation is null
            && !userDecoded
            && ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(snapshot, out var canonical)
            && canonical.RuntimePhase < Pb.RelocationPhase.Aborted
        )
            throw CloseMoving($"User Spot '{spotId}' authority is moving.");
        var instanceDecoded = ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
            snapshot.Payload.Span,
            out var instance
        );
        var nodeRid =
            userDecoded ? authority.NodeRid
            : instanceDecoded ? instance.NodeRid
            : default;
        var nodeGeneration =
            userDecoded ? authority.NodeGeneration
            : instanceDecoded ? instance.NodeGeneration
            : 0;
        var ownerId =
            userDecoded ? authority.OwnerId
            : instanceDecoded ? instance.OwnerId
            : null;
        var ownerLeaseGeneration =
            userDecoded ? authority.OwnerLeaseGeneration
            : instanceDecoded ? instance.OwnerLeaseGeneration
            : 0;
        if (
            !(
                userDecoded && authority.SpotId == spotId
                || instanceDecoded && instance.SpotId == spotId
            )
            || nodeRid != node.RoutingId
            || nodeGeneration != node.MeshStatus().LifecycleGeneration
            || snapshot.Allocation.State != ZLinkPlacementAllocationState.Active
            || snapshot.Allocation.ObjectKind != activation.PlacementKind
            || !string.Equals(ownerId, snapshot.OwnerId, StringComparison.Ordinal)
            || ownerLeaseGeneration != checked((ulong)snapshot.OwnerLeaseGeneration)
            || lifecycle is not null
                && (
                    snapshot.OwnerId != lifecycle.OwnerToken.OwnerId
                    || snapshot.OwnerLeaseGeneration != lifecycle.OwnerToken.LeaseGeneration
                )
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Spot '{spotId}' authority no longer belongs to this activation."
            );
        if (
            fence is { } exact
            && (
                exact.AuthorityOwnerGeneration != snapshot.AuthorityOwnerGeneration
                || !string.Equals(
                    exact.ExpectedStoreVersion,
                    snapshot.StoreVersion,
                    StringComparison.Ordinal
                )
                || exact.TargetNodeRid != snapshot.Allocation.Descriptor.Rid
                || exact.TargetNodeGeneration != snapshot.Allocation.DescriptorLifecycleGeneration
            )
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Spot '{spotId}' close fence is stale."
            );
        if (
            userDecoded && authority.State == ZLinkUserSpotAuthorityState.Closing
            || instanceDecoded && instance.State == ZLinkInstanceSpotAuthorityState.Closing
        )
            return new CloseAuthority(CloseAuthorityState.Closing, key, snapshot.StoreVersion);
        if (
            !(
                userDecoded && authority.State == ZLinkUserSpotAuthorityState.Ready
                || instanceDecoded && instance.State == ZLinkInstanceSpotAuthorityState.Ready
            )
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Spot '{spotId}' authority is not Ready."
            );
        var payload = userDecoded
            ? ZLinkUserSpotAuthorityPayloadCodec.Encode(
                authority with
                {
                    State = ZLinkUserSpotAuthorityState.Closing,
                }
            )
            : ZLinkInstanceSpotAuthorityPayloadCodec.Encode(
                instance with
                {
                    State = ZLinkInstanceSpotAuthorityState.Closing,
                }
            );
        ZLinkAuthorityCompareExchangeResult exchanged;
        // Removing the participant marker and clearing progress each advance the version once.
        for (var attempt = 0; ; attempt++)
        {
            try
            {
                exchanged = await store
                    .CompareExchangeAuthorityAsync(
                        key,
                        snapshot.StoreVersion,
                        new ZLinkAuthorityMutation.Put(
                            payload,
                            ZLinkAuthorityGenerationTransition.Preserve,
                            null,
                            null
                        )
                        {
                            ClearRelocation = committed && snapshot.Relocation is not null,
                        },
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception failure)
                when (ZLinkLocationStoreFailure.IsIndeterminate(failure, cancellationToken))
            {
                var confirm = await store
                    .ReadAuthorityAsync(key, cancellationToken)
                    .ConfigureAwait(false);
                if (
                    confirm is not ZLinkAuthorityReadResult.Found confirmed
                    || !IsPublishedClosing(confirmed.Snapshot)
                )
                    throw;
                exchanged = new ZLinkAuthorityCompareExchangeResult.Stored(confirmed.Snapshot);
            }
            if (
                fence is not null
                || !committed
                || snapshot.Relocation is null
                || attempt >= 2
                || exchanged
                    is not ZLinkAuthorityCompareExchangeResult.Conflict
                    {
                        MembershipFailure: null,
                        Current: ZLinkAuthorityReadResult.Found current,
                    }
                || !IsSameTarget(current.Snapshot)
                || !current.Snapshot.Payload.Span.SequenceEqual(snapshot.Payload.Span)
                || current.Snapshot.Relocation is not null
                    && current.Snapshot.Relocation != progress
            )
                break;
            snapshot = current.Snapshot;
        }
        var closing = exchanged switch
        {
            ZLinkAuthorityCompareExchangeResult.Stored stored => stored.Snapshot,
            ZLinkAuthorityCompareExchangeResult.Conflict
            {
                MembershipFailure: ZLinkFrameworkErrorKind.Unavailable
            } when committed => throw CloseMoving(
                $"Spot '{spotId}' still has a participant marker."
            ),
            ZLinkAuthorityCompareExchangeResult.Conflict
            {
                Current: ZLinkAuthorityReadResult.Found conflictFound
            } when IsPublishedClosing(conflictFound.Snapshot) => conflictFound.Snapshot,
            _ => throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Spot '{spotId}' Ready-to-Closing authority exchange failed."
            ),
        };
        await RecordAuthorityWriteAsync(key, closing).ConfigureAwait(false);
        return new CloseAuthority(CloseAuthorityState.Closing, key, closing.StoreVersion);

        bool IsSameTarget(ZLinkAuthoritySnapshot observed) =>
            observed.StoreVersion != snapshot.StoreVersion
            && observed.HasSameOwnership(snapshot)
            && observed.OwnerLeaseGeneration == snapshot.OwnerLeaseGeneration
            && observed.Allocation == snapshot.Allocation;

        bool IsPublishedClosing(ZLinkAuthoritySnapshot observed) =>
            IsSameTarget(observed)
            && observed.Relocation is null
            && observed.Payload.Span.SequenceEqual(payload);
    }

    // Close step 4 releases authority with the owner·generation fence that step 1
    // committed.
    private async ValueTask<(
        ZLinkSpotActivation? Successor,
        ZLinkAuthoritySnapshot? Authority,
        ZLinkFrameworkException? IntentFailure
    )> ReleaseCloseAuthorityAsync(
        ZLinkSpotActivation activation,
        CloseAuthority authority,
        CancellationToken cancellationToken
    )
    {
        if (authority.State == CloseAuthorityState.Local)
        {
            await RemoveActivationAsync(activation).ConfigureAwait(false);
            await ReleaseSpotLocationAsync(activation.RuntimeSpotId).ConfigureAwait(false);
            return (null, null, null);
        }
        var store =
            frameworkRegistration.Locations.ResolveStore()
            ?? throw new InvalidOperationException("Spot authority store is unavailable.");
        var pendingIntent = await activation
            .HasPendingCreationIntentOrSealAdmissionAsync()
            .ConfigureAwait(false);
        var drainOwner = runtime.DrainAdmission.DrainOwner;
        var terminallySealed = drainOwner is ZLinkDrainOwner.Shutdown or ZLinkDrainOwner.Relocated;
        if (pendingIntent && drainOwner == ZLinkDrainOwner.None)
        {
            var descriptors = await store
                .ListAllMeshNodesAsync(_spotChannelName.Value, cancellationToken)
                .ConfigureAwait(false);
            var serving = descriptors.Any(descriptor =>
                descriptor.Rid == node.RoutingId
                && descriptor.LifecycleGeneration == node.MeshStatus().LifecycleGeneration
                && descriptor.State == ZLinkFrameworkRuntimeState.Serving
            );
            if (serving)
            {
                var read = await store
                    .ReadAuthorityAsync(authority.Key, cancellationToken)
                    .ConfigureAwait(false);
                if (
                    read is not ZLinkAuthorityReadResult.Found found
                    || found.Snapshot.StoreVersion != authority.StoreVersion
                )
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "Close authority changed before Reincarnate."
                    );
                byte[] payload;
                string stableType;
                if (
                    ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
                        found.Snapshot.Payload.Span,
                        out var instance
                    )
                )
                {
                    stableType = instance.StableType;
                    payload = ZLinkInstanceSpotAuthorityPayloadCodec.Encode(
                        instance with
                        {
                            State = ZLinkInstanceSpotAuthorityState.Ready,
                        }
                    );
                }
                else
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.ProtocolError,
                        "Close authority payload is invalid."
                    );
                var exchanged = await store
                    .CompareExchangeAuthorityAsync(
                        authority.Key,
                        authority.StoreVersion!,
                        new ZLinkAuthorityMutation.Put(
                            payload,
                            ZLinkAuthorityGenerationTransition.Reincarnate,
                            null,
                            null
                        ),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (exchanged is not ZLinkAuthorityCompareExchangeResult.Stored stored)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "Reincarnate authority exchange failed."
                    );
                ZLinkSpotActivation? successor = null;
                try
                {
                    var nativeSpot = node.GetOrCreateReservedSpot(
                        activation.SpotId,
                        stored.Snapshot.ObjectGeneration,
                        stored.Snapshot.AuthorityOwnerGeneration,
                        out var created
                    );
                    if (!created)
                        throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.Unavailable,
                            "Reincarnate backend incarnation already exists."
                        );
                    successor = await _activationFactory
                        .CreateInstanceAsync(
                            activation.Spot.GetType(),
                            nativeSpot,
                            activation.SpotId,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    if (lifecycle is not null)
                    {
                        await lifecycle
                            .SpotLocations.ForgetTrackedAsync(
                                activation.RuntimeSpotId,
                                activation.ObjectGeneration
                            )
                            .ConfigureAwait(false);
                        var tracking = await lifecycle
                            .SpotLocations.TrackRelocatedAsync(
                                ZLinkMeshName.FromBoundary(
                                    _spotChannelName.Value,
                                    nameof(_spotChannelName)
                                ),
                                successor.RuntimeSpotId,
                                stored.Snapshot.ObjectGeneration,
                                stored.Snapshot.AuthorityOwnerGeneration,
                                stableType,
                                node.RoutingId,
                                node.MeshStatus().LifecycleGeneration,
                                successor.SpotKind,
                                deactivate: _ => runtime.DiscardLocationExecutionAsync(successor),
                                cancellationToken
                            )
                            .ConfigureAwait(false);
                        if (tracking != ZLinkLocationWriteStatus.Stored)
                            throw new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.Unavailable,
                                "Reincarnate authority tracking failed."
                            );
                    }
                    return (successor, stored.Snapshot, null);
                }
                catch (Exception initializationFailure)
                {
                    var failures = new ZLinkFailureCollector(initializationFailure);
                    if (successor is not null)
                        await failures.CaptureAsync(successor.DisposeAsync).ConfigureAwait(false);
                    await failures
                        .CaptureAsync(async () =>
                        {
                            var deletedNew = await store
                                .CompareExchangeAuthorityAsync(
                                    authority.Key,
                                    stored.Snapshot.StoreVersion,
                                    new ZLinkAuthorityMutation.Delete(),
                                    CancellationToken.None
                                )
                                .ConfigureAwait(false);
                            if (deletedNew is not ZLinkAuthorityCompareExchangeResult.Deleted)
                                throw new ZLinkFrameworkException(
                                    ZLinkFrameworkErrorKind.Unavailable,
                                    "Failed Reincarnate incarnation could not be deleted."
                                );
                        })
                        .ConfigureAwait(false);
                    if (lifecycle is not null)
                        await failures
                            .CaptureAsync(() =>
                                lifecycle.SpotLocations.ForgetTrackedAsync(
                                    activation.RuntimeSpotId,
                                    stored.Snapshot.ObjectGeneration
                                )
                            )
                            .ConfigureAwait(false);
                    failures.ThrowIfAny();
                    throw;
                }
            }
        }
        await RemoveActivationAsync(activation).ConfigureAwait(false);
        var deleted = await store
            .CompareExchangeAuthorityAsync(
                authority.Key,
                authority.StoreVersion!,
                new ZLinkAuthorityMutation.Delete(),
                cancellationToken
            )
            .ConfigureAwait(false);
        if (deleted is not ZLinkAuthorityCompareExchangeResult.Deleted)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Spot '{activation.SpotId}' Closing-to-deleted authority exchange failed."
            );
        if (lifecycle is not null)
            await lifecycle
                .SpotLocations.ForgetTrackedAsync(
                    activation.RuntimeSpotId,
                    activation.ObjectGeneration
                )
                .ConfigureAwait(false);
        return (
            null,
            null,
            pendingIntent
                ? ZLinkDispatchErrorReporter.WithBoundary(
                    new ZLinkFrameworkException(
                        terminallySealed
                            ? ZLinkFrameworkErrorKind.ShuttingDown
                            : ZLinkFrameworkErrorKind.Unavailable,
                        "The Instance Spot Close released authority without Reincarnate."
                    ),
                    terminallySealed
                        ? Pb.FrameworkErrorCode.Unspecified
                        : Pb.FrameworkErrorCode.RouteNotConnected
                )
                : null
        );
    }

    internal static async ValueTask CloseBeforeReleaseAsync(
        Func<ValueTask> closeSpot,
        Func<ValueTask> releaseLocation
    )
    {
        await closeSpot().ConfigureAwait(false);
        await releaseLocation().ConfigureAwait(false);
    }

    private async ValueTask ForceCloseForShutdownAsync(
        ZLinkSpotActivation activation,
        ZLinkSpotClosingDeadline deadline,
        CancellationToken forceStopToken
    )
    {
        var failures = new ZLinkFailureCollector();
        await failures
            .CaptureAsync(() =>
                activation.CloseAsync(ZLinkSpotCloseReason.HostShutdown, deadline, forceStopToken)
            )
            .ConfigureAwait(false);
        await failures.CaptureAsync(activation.DisposeAsync).ConfigureAwait(false);
        await RemoveActivationAsync(activation).ConfigureAwait(false);
        await failures
            .CaptureAsync(() =>
                ForgetSpotLocationAsync(activation.RuntimeSpotId, activation.ObjectGeneration)
            )
            .ConfigureAwait(false);
        ZLinkRuntimeMetrics.RecordSpotClosed(registration.SpotNodeName, activation.KindName);
        failures.ThrowIfAny();
    }

    internal async ValueTask DiscardLocationExecutionAsync(
        ZLinkSpotActivation activation,
        Func<ValueTask> discardMembers,
        CancellationToken generationShutdown,
        Task? membersDetached = null
    )
    {
        var completion = activation
            .DiscardLocationExecutionAsync(discardMembers, generationShutdown)
            .AsTask();
        Exception? detachError = null;
        try
        {
            await _lane.RunAsync(() => RemoveActivationLocked(activation)).ConfigureAwait(false);
            if (membersDetached is not null)
            {
                var finished = await Task.WhenAny(membersDetached, completion)
                    .ConfigureAwait(false);
                await finished.ConfigureAwait(false);
            }
            await activation.DetachNativeSpotForDiscardAsync().ConfigureAwait(false);
        }
        catch (Exception error)
        {
            detachError = error;
        }
        finally
        {
            if (lifecycle is not null)
            {
                try
                {
                    await lifecycle
                        .MarkLocalDetachedAsync(activation, detachError)
                        .ConfigureAwait(false);
                }
                catch (Exception markError)
                {
                    detachError = detachError is null
                        ? markError
                        : new AggregateException(detachError, markError);
                }
            }
        }
        try
        {
            await completion.ConfigureAwait(false);
        }
        catch (Exception completionError)
        {
            if (detachError is null || ReferenceEquals(detachError, completionError))
                throw;
            throw new AggregateException(detachError, completionError);
        }
        if (detachError is not null)
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(detachError).Throw();
    }

    private async ValueTask RemoveActivationAsync(ZLinkSpotActivation? activation)
    {
        if (activation is null)
            return;

        await _lane
            .RunAsync(() =>
            {
                RemoveActivationLocked(activation);
            })
            .ConfigureAwait(false);
    }

    private void RemoveActivationLocked(ZLinkSpotActivation? activation)
    {
        if (
            activation is not null
            && _spots.TryGetValue(activation.SpotId, out var current)
            && ReferenceEquals(current, activation)
        )
        {
            _spots.Remove(activation.SpotId);
            _instanceSpotTypes.Remove(activation.SpotId);
            runtime.NotifyRelocationWorkChanged();
        }
    }

    private static async ValueTask DisposeFailedCreationAsync(ZLinkSpotActivation activation)
    {
        await activation.DisposeAsync();
    }

    private void ThrowIfClosingLocked(string spotId)
    {
        if (IsClosingLocked(spotId))
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"SPOT '{spotId}' is being closed.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
    }

    private void EnsureLocalSpotCapacityLocked(Type spotType)
    {
        var total = checked(
            _spots.Count
            + _pending.Count
            + _preparedSpots.Count
            + _generatedSpotCreations.Values.Sum()
        );
        if (registration.SpotLimit > 0 && total >= registration.SpotLimit)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"SPOT node '{registration.SpotNodeName}' reached its local spot limit.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );

        if (!TryGetStableTypeLimit(spotType, out var stableType, out var limit) || limit <= 0)
            return;

        var typeTotal = 0;
        foreach (var activation in _spots.Values)
        {
            if (
                TryGetStableTypeLimit(activation.Spot.GetType(), out var currentType, out _)
                && StringComparer.Ordinal.Equals(currentType, stableType)
            )
                typeTotal++;
        }
        foreach (var pending in _pending.Values)
        {
            if (
                TryGetStableTypeLimit(pending.SpotType, out var currentType, out _)
                && StringComparer.Ordinal.Equals(currentType, stableType)
            )
                typeTotal++;
        }
        foreach (var prepared in _preparedSpots.Values)
        {
            if (
                TryGetStableTypeLimit(prepared.Spot.GetType(), out var currentType, out _)
                && StringComparer.Ordinal.Equals(currentType, stableType)
            )
                typeTotal++;
        }
        foreach (var (creatingType, count) in _generatedSpotCreations)
        {
            if (
                TryGetStableTypeLimit(creatingType, out var currentType, out _)
                && StringComparer.Ordinal.Equals(currentType, stableType)
            )
                typeTotal = checked(typeTotal + count);
        }

        if (typeTotal >= limit)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"SPOT stable type '{stableType}' reached its local activation limit.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
    }

    private bool IsStableTypeLocked(Type spotType, string stableType)
    {
        return TryGetStableTypeLimit(spotType, out var currentType, out _)
            && StringComparer.Ordinal.Equals(currentType, stableType);
    }

    private void IncrementGeneratedSpotCreationLocked(Type spotType)
    {
        _generatedSpotCreations.TryGetValue(spotType, out var count);
        _generatedSpotCreations[spotType] = checked(count + 1);
    }

    private void DecrementGeneratedSpotCreationLocked(Type spotType)
    {
        if (!_generatedSpotCreations.TryGetValue(spotType, out var count) || count <= 0)
            throw new InvalidOperationException(
                "Generated SPOT creation accounting became inconsistent."
            );
        if (count == 1)
            _generatedSpotCreations.Remove(spotType);
        else
            _generatedSpotCreations[spotType] = count - 1;
    }

    private bool TryGetStableTypeLimit(Type spotType, out string stableType, out int limit)
    {
        foreach (var (registeredStableType, relocation) in registration.InstanceSpotRelocations)
        {
            if (relocation.InstanceType != spotType)
                continue;
            stableType = registeredStableType;
            limit = relocation.Placement.MaxActiveObjects ?? 0;
            return true;
        }
        foreach (var (registeredStableType, relocation) in registration.SpotRelocations)
        {
            if (relocation.InstanceType != spotType)
                continue;
            stableType = registeredStableType;
            limit = relocation.Placement.MaxActiveObjects ?? 0;
            return true;
        }

        stableType = string.Empty;
        limit = 0;
        return false;
    }

    private void EnsureSpotTypeRegisteredLocked(Type spotType)
    {
        if (!registration.SpotFactories.Contains(spotType))
            throw new ZLinkConfigurationException(
                $"SPOT factory '{spotType}' is not registered on node '{registration.SpotNodeName}'."
            );
    }

    private ZLinkActivationConcurrencyAdmission.Lease BeginCreationLocked()
    {
        EnsureCreationAdmissionOpenLocked();
        var admission = _activationAdmission.Acquire($"SPOT node '{registration.SpotNodeName}'");
        _activeCreations++;
        return admission;
    }

    private void EnsureCreationAdmissionOpenLocked()
    {
        ObjectDisposedException.ThrowIf(_closed, this);
    }

    private async ValueTask EndCreationAsync()
    {
        TaskCompletionSource? drained = null;
        await _lane
            .RunAsync(() =>
            {
                EndCreationLocked(out drained);
            })
            .ConfigureAwait(false);

        drained?.TrySetResult();
    }

    private void EndCreationLocked(out TaskCompletionSource? drained)
    {
        drained = null;
        if (--_activeCreations < 0)
            throw new InvalidOperationException("SPOT creation admission count became negative.");
        if (_closed && _activeCreations == 0)
        {
            drained = _creationsDrained;
            _creationsDrained = null;
        }
    }

    private static void ThrowIfSpotTypeMismatch(
        Type existingSpotType,
        Type requestedSpotType,
        string spotId
    )
    {
        if (existingSpotType == requestedSpotType)
            return;

        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.TypeMismatch,
            $"SPOT routing id '{spotId}' already belongs to '{existingSpotType}'."
        );
    }

    private static Exception WrapSpotCreateFailed(Type spotType, Exception error)
    {
        if (error is OperationCanceledException)
            return error;
        if (error is ZLinkFrameworkException frameworkError)
            return frameworkError;

        return new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.InternalFailure,
            $"SPOT '{spotType}' creation failed.",
            innerException: error
        );
    }

    private sealed class PendingSpotCreation(Type spotType)
    {
        private readonly TaskCompletionSource<ZLinkSpotCreateResult> _completion = new(
            TaskCreationOptions.RunContinuationsAsynchronously
        );

        public Type SpotType { get; } = spotType;

        public Task<ZLinkSpotCreateResult> Task => _completion.Task;

        public void Complete(ZLinkSpotCreateResult result)
        {
            _completion.TrySetResult(result);
        }

        public void Fail(Exception error)
        {
            _completion.TrySetException(error);
        }
    }
}

internal readonly record struct ZLinkSpotDrainResult(
    bool Completed,
    ulong CommittedUnitCount,
    //  `Completed=false`만으로는 "아직 남았으니 다시 부르라"와 "구성상 영원히
    //  완료될 수 없다"를 구분할 수 없다. 후자를 이유와 함께 올려보내지 않으면
    //  호출자의 재시도 loop가 deadline까지 돈다.
    ZLinkFrameworkRelocationReason? TerminalReason = null,
    ZLinkRelocationCommitKnowledge CommitKnowledge = ZLinkRelocationCommitKnowledge.NotCommitted,
    bool SourceTerminalized = false,
    bool AuthorityError = false,
    bool HasNonCancelUnknownCommit = false
)
{
    internal bool HasCommitted => CommittedUnitCount != 0;

    internal bool HasUnknownCommit => CommitKnowledge == ZLinkRelocationCommitKnowledge.Unknown;
}

internal sealed record PreparedReservedSpot(
    ZLinkSpotActivation Activation,
    bool Existing,
    ZLinkSpotCreateResponse? Response,
    string? InstanceStableType = null,
    ZLinkActivationConcurrencyAdmission.Lease? Admission = null
)
{
    internal Type SpotType => Activation.Spot.GetType();
}

internal enum ReservedSpotCloseReadiness
{
    Ready,
    HasActors,
    LocalMissing,
    Closing,
}
