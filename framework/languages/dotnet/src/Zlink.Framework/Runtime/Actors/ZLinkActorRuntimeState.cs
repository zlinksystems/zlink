using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Handlers;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Actors;

internal sealed class ZLinkActorRuntimeState(
    ZLinkActorId actorId,
    TimeProvider? timeProvider = null,
    Action<string>? handoffDiagnostic = null,
    ZLinkBoundedIngressAdmission? sourceIngressAdmission = null,
    TimeSpan? sessionBindingTombstoneRetention = null,
    int maxSessionBindingTombstones = 1_024,
    IServiceProvider? services = null,
    ZLinkActorSerialExecutor? dispatchMailbox = null
)
{
    private readonly ZLinkActorId _actorId = actorId;
    private static readonly IServiceProvider EmptyServices = new EmptyServiceProvider();
    private static readonly TimeSpan DefaultSessionBindingTombstoneRetention = TimeSpan.FromMinutes(
        2
    );
    private static readonly AsyncLocal<DispatchOwnership?> AmbientDispatch = new();
    internal readonly ZLinkActorSerialExecutor _dispatchMailbox = dispatchMailbox ?? new();
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly ZLinkStateLane _lane = new();
    private readonly TimeProvider _timeProvider = timeProvider ?? TimeProvider.System;
    private readonly TimeSpan _sessionBindingTombstoneRetention =
        sessionBindingTombstoneRetention is { } configured && configured > TimeSpan.Zero
            ? configured
            : DefaultSessionBindingTombstoneRetention;
    private readonly int _maxSessionBindingTombstones =
        maxSessionBindingTombstones > 0 ? maxSessionBindingTombstones : 1_024;
    private readonly Dictionary<
        string,
        ZLinkActorSessionBindingTombstone
    > _sessionBindingTombstones = new(StringComparer.Ordinal);
    private Task<IZLinkActor>? _actorCreationTask;
    private int _actorMetricActive;
    private string? _actorMetricMeshName;
    private ZLinkActorBoundSession? _boundSession;
    private ZLinkPendingActorSessionRoute? _pendingSessionRoute;
    private ZLinkSourceSessionRelocation? _sourceSessionRelocation;
    private TeardownAttempt? _teardownAttempt;
    private readonly IServiceProvider _services = services ?? EmptyServices;
    private ZLinkActorHandlerActivation? _handlerActivation;
    private bool _handlerActivationClosed;
    private Task? _terminalLifecycleCompletion;
    private int _contextInvalidated;

    internal ZLinkActorRuntimeState(
        string actorId,
        TimeProvider? timeProvider = null,
        Action<string>? handoffDiagnostic = null,
        ZLinkBoundedIngressAdmission? sourceIngressAdmission = null,
        TimeSpan? sessionBindingTombstoneRetention = null,
        int maxSessionBindingTombstones = 1_024,
        IServiceProvider? services = null,
        ZLinkActorSerialExecutor? dispatchMailbox = null
    )
        : this(
            ZLinkActorId.FromBoundary(actorId, nameof(actorId)),
            timeProvider,
            handoffDiagnostic,
            sourceIngressAdmission,
            sessionBindingTombstoneRetention,
            maxSessionBindingTombstones,
            services,
            dispatchMailbox
        ) { }

    public string ActorId => _actorId.Value;

    internal int PendingLifecycleCount => _dispatchMailbox.PendingLifecycleCount;

    internal ZLinkActorId RuntimeActorId => _actorId;

    private long _isolationCreationRenewal;

    internal long IsolationCreationRenewal
    {
        get => Volatile.Read(ref _isolationCreationRenewal);
        set => Volatile.Write(ref _isolationCreationRenewal, value);
    }

    public ZLinkActorHandoffState Handoff { get; } =
        new(
            actorId.Value,
            timeProvider ?? TimeProvider.System,
            handoffDiagnostic,
            sourceIngressAdmission
        );

    public string? ActorType { get; private set; }

    public string? SessionId { get; private set; }

    public IZLinkStream? Stream { get; private set; }

    public ZLinkBackendActorRef? NativeActorRef { get; private set; }

    public ZLinkBackendActorRef? RetiredLocalActorRef { get; private set; }

    public ZLinkSpotActivation? Activation { get; private set; }

    private volatile ZLinkActorContext? _context;

    public ZLinkActorContext? Context
    {
        get => _context;
        private set => _context = value;
    }

    public IZLinkActor? Actor { get; private set; }

    /// <summary>MeshNode that activated this Actor in the current process.</summary>
    internal string? MeshName => Activation?.MeshName ?? Context?.MeshName;

    private T RunState<T>(Func<T> operation) => AwaitStateLane(_lane.RunAsync(operation));

    private void RunState(Action operation) => AwaitStateLane(_lane.RunAsync(operation));

    internal ZLinkScopedHandlerInstanceOwner HandlerInstances
    {
        get
        {
            return RunState(() =>
            {
                if (_handlerActivationClosed)
                    throw new InvalidOperationException(
                        $"Actor '{ActorId}' handler activation is no longer available."
                    );
                return (
                    _handlerActivation ??= new ZLinkActorHandlerActivation(_services)
                ).Instances;
            });
        }
    }

    internal ValueTask DisposeHandlerActivationAsync()
    {
        ZLinkActorHandlerActivation? activation;
        activation = RunState(() =>
        {
            activation = _handlerActivation;
            _handlerActivation = null;
            return activation;
        });

        return activation?.DisposeAsync() ?? ValueTask.CompletedTask;
    }

    internal ZLinkActorHandlerTerminalCompletion<T> BeginHandlerActivationCompletion<T>(
        Func<T> terminalTransition
    )
    {
        ArgumentNullException.ThrowIfNull(terminalTransition);
        var requiresDispatchRelease = OwnsCurrentDispatch;
        return RunState(() =>
        {
            CloseHandlerActivationCore();
            var barrier = _dispatchMailbox.CloseAdmissionAndReserveLifecycleBarrier();
            Task<T> completion;
            using (ExecutionContext.SuppressFlow())
                completion = Task.Run(() =>
                    CompleteHandlerActivationCoreAsync(barrier, terminalTransition)
                );
            _terminalLifecycleCompletion = completion;
            return new ZLinkActorHandlerTerminalCompletion<T>(completion, requiresDispatchRelease);
        });
    }

    internal Task<T> BeginHandlerActivationAsyncCompletion<T>(
        Func<ValueTask<T>> terminalTransition
    ) => RunState(() => BeginHandlerActivationAsyncCompletionOnLane(terminalTransition));

    private Task<T> BeginHandlerActivationAsyncCompletionOnLane<T>(
        Func<ValueTask<T>> terminalTransition
    )
    {
        ArgumentNullException.ThrowIfNull(terminalTransition);
        CloseHandlerActivationCore();
        var previous = _terminalLifecycleCompletion;
        var barrier = previous is null
            ? _dispatchMailbox.CloseAdmissionAndReserveLifecycleBarrier()
            : null;
        Task<T> completion;
        using (ExecutionContext.SuppressFlow())
            completion = Task.Run(() =>
                CompleteHandlerActivationAsyncCoreAsync(barrier, previous, terminalTransition)
            );
        _terminalLifecycleCompletion = completion;
        return completion;
    }

    /// <summary>This Actor's own turn that the current call runs in.</summary>
    internal DispatchOwnership? CurrentDispatch =>
        AmbientDispatch.Value is { IsActive: true } ownership
        && ReferenceEquals(ownership.State, this)
            ? ownership
            : null;

    internal bool OwnsCurrentDispatch => CurrentDispatch is not null;

    private async Task<T> CompleteHandlerActivationCoreAsync<T>(
        ZLinkActorSerialExecutor.BarrierReservation barrier,
        Func<T> terminalTransition
    )
    {
        try
        {
            using (await barrier.ClaimAsync().ConfigureAwait(false))
            {
                var result = await ExecuteLockedAsync(terminalTransition, CancellationToken.None)
                    .ConfigureAwait(false);
                await DisposeHandlerActivationAsync().ConfigureAwait(false);
                return result;
            }
        }
        finally
        {
            try
            {
                await barrier.Completion.ConfigureAwait(false);
            }
            finally
            {
                await _dispatchMailbox.ReleaseExecutionPlacementAsync().ConfigureAwait(false);
            }
        }
    }

    private async Task<T> CompleteHandlerActivationAsyncCoreAsync<T>(
        ZLinkActorSerialExecutor.BarrierReservation? barrier,
        Task? previous,
        Func<ValueTask<T>> terminalTransition
    )
    {
        // The barrier is a drain fence for turns accepted before teardown.
        // Native terminal work may itself need Core lifecycle delivery, so it
        // must not run while the managed Actor mailbox turn remains claimed.
        try
        {
            if (barrier is not null)
            {
                using (await barrier.ClaimAsync().ConfigureAwait(false)) { }
                await barrier.Completion.ConfigureAwait(false);
            }
            else
                await previous!.ConfigureAwait(false);
            var result = await terminalTransition().ConfigureAwait(false);
            await DisposeHandlerActivationAsync().ConfigureAwait(false);
            return result;
        }
        finally
        {
            if (barrier is not null)
                await _dispatchMailbox.ReleaseExecutionPlacementAsync().ConfigureAwait(false);
        }
    }

    internal ValueTask InvalidateRuntimeGenerationAfterDispatchesAsync() =>
        InvalidateRuntimeGenerationAfterDispatchesAsync(expectedActivation: null);

    internal ValueTask InvalidateRuntimeGenerationAfterDispatchesAsync(
        ZLinkSpotActivation? expectedActivation,
        Func<ValueTask>? cleanup = null
    )
    {
        var completion = RunState(() =>
        {
            // The mailbox owns permanent disposal. Migration terminal completion
            // alone does not mean that this reusable Actor mailbox has ended.
            if (_dispatchMailbox.IsDisposed)
                return _terminalLifecycleCompletion!;
            if (expectedActivation is not null && !ReferenceEquals(Activation, expectedActivation))
                return Task.CompletedTask;

            FenceRuntimeGeneration(ZLinkObjectExecutionStatus.Stopped);
            CloseHandlerActivationCore();
            var previousTerminal = _terminalLifecycleCompletion;
            if (_teardownAttempt is { Closing.Task.IsCompleted: false } publishing)
                publishing.Stop(RuntimeGenerationStopped());
            var barrier = previousTerminal is null
                ? _dispatchMailbox.CloseAdmissionAndReserveLifecycleBarrier(discardPending: true)
                : null;
            var mailboxDisposal = _dispatchMailbox.DisposeAsync().AsTask();
            Task terminal;
            using (ExecutionContext.SuppressFlow())
                terminal = Task.Run(() =>
                    CompleteRuntimeInvalidationAsync(
                        previousTerminal,
                        barrier,
                        mailboxDisposal,
                        cleanup
                    )
                );
            _terminalLifecycleCompletion = terminal;
            return terminal;
        });
        return new ValueTask(completion);
    }

    private async Task CompleteRuntimeInvalidationAsync(
        Task? previousTerminal,
        ZLinkActorSerialExecutor.BarrierReservation? barrier,
        Task mailboxDisposal,
        Func<ValueTask>? cleanup
    )
    {
        // The terminal barrier waits for a turn whose Spot work can still be held.
        NotifyExecutionStatusChanged();
        var failures = new ZLinkFailureCollector();
        if (previousTerminal is not null)
            await failures
                .CaptureAsync(() => new ValueTask(previousTerminal))
                .ConfigureAwait(false);
        await failures
            .CaptureAsync(async () =>
            {
                using ZLinkActorSerialExecutor.Turn? turn = barrier is null
                    ? null
                    : await barrier.ClaimAsync().ConfigureAwait(false);
                await failures
                    .CaptureAsync(() =>
                        ExecuteLockedAsync(InvalidateRuntimeGenerationCore, CancellationToken.None)
                    )
                    .ConfigureAwait(false);
                await failures.CaptureAsync(DisposeHandlerActivationAsync).ConfigureAwait(false);
            })
            .ConfigureAwait(false);
        // Returning the barrier turn precedes joining the already closed mailbox.
        await failures.CaptureAsync(() => new ValueTask(mailboxDisposal)).ConfigureAwait(false);
        if (cleanup is not null)
            await failures.CaptureAsync(cleanup).ConfigureAwait(false);
        failures.ThrowIfAny();
    }

    private void CloseHandlerActivationCore()
    {
        _handlerActivationClosed = true;
    }

    public bool IsConfigured { get; private set; }

    private readonly ZLinkLocationRuntime? _locationRuntime =
        services?.GetService<ZLinkLocationRuntime>();
    internal const long NoExecutionTerm = -1;
    private long _executionTerm = NoExecutionTerm;
    private long _createdAttempt;

    internal long ExecutionTerm => Volatile.Read(ref _executionTerm);

    internal long CreatedAttempt => Volatile.Read(ref _createdAttempt);

    // Recorded when creation starts, not when this reusable state object is constructed.
    internal void BeginExecutionIncarnation(long term, long createdAttempt)
    {
        Volatile.Write(ref _executionTerm, term);
        Volatile.Write(ref _createdAttempt, createdAttempt);
    }

    internal void ClearExecutionIncarnation()
    {
        Volatile.Write(ref _executionTerm, NoExecutionTerm);
        Volatile.Write(ref _createdAttempt, 0);
    }

    internal ZLinkObjectExecutionStatus ExecutionStatus
    {
        get
        {
            var own = (ZLinkObjectExecutionStatus)Volatile.Read(ref _contextInvalidated);
            if (own == ZLinkObjectExecutionStatus.OwnershipLost)
                return own;
            if (_dispatchMailbox.IsDisposed)
                own = ZLinkObjectExecutionStatus.Stopped;
            var status = ZLinkObjectExecution.Combine(
                own,
                _locationRuntime?.GetExecutionStatus(this) ?? ZLinkObjectExecutionStatus.Allowed
            );
            // An ended parent Spot ends its member; an open one is part of the location status.
            return Activation is { IsDisposed: true } activation
                ? ZLinkObjectExecution.Combine(activation.ExecutionStatus, status)
                : status;
        }
    }

    public bool ContextInvalidated =>
        Volatile.Read(ref _contextInvalidated) != 0 || Activation?.IsDisposed == true;

    /// <summary>
    /// Location runtime §5.1: an Actor whose execution ownership was lost or whose local instance
    /// was retired must not invoke unstarted Join completion callbacks.
    /// </summary>
    internal bool CanDeliverJoinCompletion(IZLinkActor actor) =>
        ExecutionStatus != ZLinkObjectExecutionStatus.OwnershipLost
        && ReferenceEquals(Actor, actor);

    // The Spots whose Actor lane holds the work of the running application turn and lifecycle
    // turn. A Leave can commit while that work waits, so Activation may already name another
    // placement. In SpotWide a lifecycle turn can run while an application turn is yielded.
    private ZLinkSpotActivation? _dispatchSpot;
    private ZLinkSpotActivation? _lifecycleSpot;

    internal void SetDispatchSpot(ZLinkSpotActivation? activation) =>
        Volatile.Write(ref _dispatchSpot, activation);

    // Held work waits in this mailbox or, once its mailbox turn started, in a Spot's Actor
    // lane. All decide by ExecutionStatus, so its change wakes them together.
    internal void NotifyExecutionStatusChanged()
    {
        var joined = Activation;
        var dispatching = Volatile.Read(ref _dispatchSpot);
        var transitioning = Volatile.Read(ref _lifecycleSpot);
        _dispatchMailbox.NotifyReadiness();
        // Waking a lane twice is harmless, so equal placements need no comparison.
        joined?._serial.SchedulePendingActor(RuntimeActorId);
        dispatching?._serial.SchedulePendingActor(RuntimeActorId);
        transitioning?._serial.SchedulePendingActor(RuntimeActorId);
    }

    private int _discardedByExecutionRightLoss;

    internal bool IsDiscardedByExecutionRightLoss =>
        Volatile.Read(ref _discardedByExecutionRightLoss) != 0;

    internal void MarkDiscardedByExecutionRightLoss() =>
        Volatile.Write(ref _discardedByExecutionRightLoss, 1);

    internal void FenceRuntimeGeneration(
        ZLinkObjectExecutionStatus status = ZLinkObjectExecutionStatus.OwnershipLost
    )
    {
        if (status == ZLinkObjectExecutionStatus.OwnershipLost)
            Interlocked.Exchange(ref _contextInvalidated, (int)status);
        else
            Interlocked.CompareExchange(ref _contextInvalidated, (int)status, 0);
    }

    private volatile ZLinkActorDestroyPhase _destroyPhase;
    private volatile bool _reservedCreationPending;
    internal int _membershipTransitionPending;
    private JoinCompletionSeal? _joinCompletionSeal;

    internal void SealFailedJoinCompletion(Exception failure) =>
        Volatile.Write(ref _joinCompletionSeal, new JoinCompletionSeal(failure));

    internal void EnsureJoinCompletionAvailable()
    {
        if (Volatile.Read(ref _joinCompletionSeal) is { } seal)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{ActorId}' is sealed after Join completion failed.",
                innerException: seal
            )
            {
                Origin = ZLinkErrorOrigin.Framework,
            };
    }

    internal static bool IsJoinCompletionRefusal(ZLinkFrameworkException failure) =>
        failure.InnerException is JoinCompletionSeal;

    private sealed class JoinCompletionSeal(Exception cause)
        : Exception("Join completion failed.", cause);

    public bool IsDispatchBlocked => DispatchBlockKind() is not null;

    public bool IsTeardownPending => _destroyPhase != ZLinkActorDestroyPhase.None;

    public ZLinkActorSerialExecutor.BarrierReservation? ReserveDeferredJoinBarrier(
        string receiverMeshName,
        out Task? targetCompletion
    )
    {
        targetCompletion = null;
        ReserveMembershipTransition();

        try
        {
            targetCompletion = Handoff.BeginDeferredJoinCapture();
            if (targetCompletion is not null)
                return null;
            return _dispatchMailbox.ReserveBarrier();
        }
        catch
        {
            ReleaseDeferredJoinBarrier(receiverMeshName);
            throw;
        }
    }

    public ZLinkActorSerialExecutor.BarrierReservation ReserveDeferredJoinBarrierAfterTarget() =>
        _dispatchMailbox.ReserveBarrier();

    internal ZLinkActorSerialExecutor.BarrierReservation ReserveEntryJoinedBarrier() =>
        _dispatchMailbox.ReserveBarrier();

    internal ZLinkActorSerialExecutor.BarrierReservation ReserveHandoffRestoreBarrier() =>
        _dispatchMailbox.ReserveBarrier();

    internal IReadOnlyList<Task> AdmitDurablePrefix(
        IReadOnlyList<ZLinkActorDurableRecord> records
    ) => _dispatchMailbox.AdmitDurablePrefix(records);

    public void EnsureDeferredJoinIdentity(IZLinkActor actor, ulong objectGeneration)
    {
        if (
            ContextInvalidated
            || !ReferenceEquals(Actor, actor)
            || NativeActorRef is not { Generation: var currentGeneration }
            || currentGeneration != objectGeneration
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"Actor '{ActorId}' no longer matches the context that registered the Join."
            );
    }

    public void ReleaseDeferredJoinBarrier(string receiverMeshName)
    {
        try
        {
            Handoff.EndDeferredJoinCapture(
                (frame, start) =>
                    _services
                        .GetRequiredService<ZLinkFrameworkRuntime>()
                        .AdmitActorHandoffFrame(this, frame, start, receiverMeshName)
            );
        }
        finally
        {
            ReleaseMembershipTransition();
            _dispatchMailbox.NotifyReadiness();
        }
    }

    internal void ReserveMembershipTransition()
    {
        if (
            IsDispatchBlocked
            || Interlocked.CompareExchange(ref _membershipTransitionPending, 1, 0) != 0
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{ActorId}' already has an active lifecycle transition."
            );
    }

    internal void ReleaseMembershipTransition() =>
        Volatile.Write(ref _membershipTransitionPending, 0);

    public void BeginReservedCreation()
    {
        EnsureReusable();
        Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"actor_state_reserved_begin actor={ActorId} actor_present={Actor is not null} native_generation={Diagnostics.ZLinkFrameworkDebugLog.OrAbsent(NativeActorRef?.Generation)} retired_generation={Diagnostics.ZLinkFrameworkDebugLog.OrAbsent(RetiredLocalActorRef?.Generation)} creation_task={_actorCreationTask is not null} context_invalidated={ContextInvalidated}"
        );
        _reservedCreationPending = true;
    }

    public void PublishReservedCreation()
    {
        _reservedCreationPending = false;
        Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"actor_state_reserved_published actor={ActorId} actor_present={Actor is not null} native_generation={Diagnostics.ZLinkFrameworkDebugLog.OrAbsent(NativeActorRef?.Generation)}"
        );
    }

    public ZLinkSpotActivation? LiveActivation =>
        Activation is { IsDisposed: false } activation ? activation : null;

    public string? SpotId => LiveActivation?.SpotId;

    public void AttachStream(IZLinkStream stream)
    {
        SessionId = stream.SessionId;
        Stream = stream;
    }

    public bool DetachStreamIfCurrent(IZLinkStream stream)
    {
        if (!string.Equals(SessionId, stream.SessionId, StringComparison.Ordinal))
            return false;

        SessionId = null;
        Stream = null;
        return true;
    }

    public void JoinSpot(ZLinkSpotActivation activation)
    {
        Context?.UpdateSameNodeSpot(activation.SpotId);
        Activation = activation;
        if (activation.ExecutionMode == ZLinkUserSpotExecutionMode.SpotWide)
            _dispatchMailbox.BindExecutionOwner(() => Activation?._serial.ActorIngressOwner);
        EnsureActorMetric();
    }

    public void LeaveSpotIfCurrent(ZLinkSpotActivation activation)
    {
        if (!ReferenceEquals(Activation, activation))
            return;

        Context?.UpdateSameNodeSpot(null);
        Activation = null;
    }

    public void BindNativeActorRef(ZLinkBackendActorRef actorRef)
    {
        EnsureReusable();
        Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"actor_state_native_bound actor={ActorId} generation={actorRef.Generation} node={actorRef.NodeRid} previous_generation={Diagnostics.ZLinkFrameworkDebugLog.OrAbsent(NativeActorRef?.Generation)}"
        );
        NativeActorRef = actorRef;
        RetiredLocalActorRef = null;
    }

    public bool BindActorInstance(IZLinkActor actor)
    {
        EnsureReusable();
        if (Context is { } expectedContext && !ReferenceEquals(actor.Context, expectedContext))
            throw new InvalidOperationException(
                $"Actor '{ActorId}' must expose its framework-issued Context."
            );

        if (
            Actor is not null
            && !ReferenceEquals(Actor, actor)
            && (SessionId is not null || Activation is not null)
        )
            throw new InvalidOperationException(
                $"Actor id '{ActorId}' is already bound to another actor instance."
            );

        if (ReferenceEquals(Actor, actor))
            return false;

        Actor = actor;
        Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"actor_state_instance_bound actor={ActorId} native_generation={Diagnostics.ZLinkFrameworkDebugLog.OrAbsent(NativeActorRef?.Generation)} native_node={Diagnostics.ZLinkFrameworkDebugLog.OrAbsent(NativeActorRef?.NodeRid)}"
        );
        EnsureActorMetric();
        IsConfigured = false;
        return true;
    }

    public ZLinkActorContext GetOrCreateContext(Func<ZLinkActorContext> createContext)
    {
        EnsureReusable();
        if (Context is not null)
            return Context;

        Interlocked.Exchange(ref _contextInvalidated, 0);
        Volatile.Write(ref _joinCompletionSeal, null);
        Context = createContext();
        EnsureActorMetric();
        return Context;
    }

    public bool TryBeginActorConfiguration()
    {
        if (IsConfigured)
            return false;

        IsConfigured = true;
        return true;
    }

    public void RollBackActorConfiguration(bool clearAssignedActor)
    {
        IsConfigured = false;
        if (clearAssignedActor)
        {
            Actor = null;
            ClearActorMetric();
        }
    }

    public ZLinkActorBoundSession? BindSession(
        RoutingId? sessionNodeRid,
        RoutingId sessionRid,
        string bindingToken,
        ulong bindingGeneration = 1,
        ulong objectGeneration = 0,
        ulong authorityOwnerGeneration = 0,
        ZLinkMeshName meshName = default,
        ulong targetNodeGeneration = 1,
        ulong ownerLeaseGeneration = 0,
        ulong sessionOwnerNodeGeneration = 1,
        ulong acceptedHighWater = 0,
        string sessionOwnerId = "",
        ulong sessionOwnerLeaseGeneration = 0
    )
    {
        var replacement = CreateSessionBinding(
            sessionNodeRid,
            sessionRid,
            bindingToken,
            bindingGeneration,
            objectGeneration,
            authorityOwnerGeneration,
            meshName,
            targetNodeGeneration,
            ownerLeaseGeneration,
            sessionOwnerNodeGeneration,
            acceptedHighWater,
            sessionOwnerId,
            sessionOwnerLeaseGeneration
        );
        return RunState<ZLinkActorBoundSession?>(() =>
        {
            PurgeExpiredSessionBindingTombstones();
            EnsureBindingTokenCanBeUsed(replacement);
            if (_boundSession is { } current)
            {
                if (SameBindingToken(current, replacement))
                {
                    _boundSession = replacement with
                    {
                        AcceptedHighWater = Math.Max(
                            current.AcceptedHighWater,
                            replacement.AcceptedHighWater
                        ),
                    };
                    return current;
                }
                RememberRetiredSessionBinding(current);
            }
            _boundSession = replacement;
            return null;
        });
    }

    public ZLinkActorSessionBindingTransition ReplaceSessionBinding(
        RoutingId? sessionNodeRid,
        RoutingId sessionRid,
        string bindingToken,
        ulong bindingGeneration,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        ZLinkMeshName meshName,
        ulong targetNodeGeneration,
        ulong ownerLeaseGeneration,
        ulong sessionOwnerNodeGeneration,
        ulong acceptedHighWater,
        string sessionOwnerId = "",
        ulong sessionOwnerLeaseGeneration = 0,
        Action<ZLinkActorRuntimeState>? acceptAuthority = null,
        Action? beforePublish = null
    )
    {
        return RunState(() =>
        {
            acceptAuthority?.Invoke(this);
            var replacement = CreateSessionBinding(
                sessionNodeRid,
                sessionRid,
                bindingToken,
                bindingGeneration,
                objectGeneration,
                authorityOwnerGeneration,
                meshName,
                targetNodeGeneration,
                ownerLeaseGeneration,
                sessionOwnerNodeGeneration,
                acceptedHighWater,
                sessionOwnerId,
                sessionOwnerLeaseGeneration
            );

            PurgeExpiredSessionBindingTombstones();
            if (_boundSession is { } current)
            {
                if (
                    current.SessionNodeRid == replacement.SessionNodeRid
                    && current.SessionOwnerNodeGeneration == replacement.SessionOwnerNodeGeneration
                    && current.SessionRid == replacement.SessionRid
                    && current.BindingGeneration == replacement.BindingGeneration
                )
                {
                    beforePublish?.Invoke();
                    return new ZLinkActorSessionBindingTransition(current, null, Changed: false);
                }
            }
            if (
                _boundSession is { } registered
                && registered.SessionNodeRid == replacement.SessionNodeRid
                && registered.SessionOwnerNodeGeneration == replacement.SessionOwnerNodeGeneration
                && replacement.BindingGeneration <= registered.BindingGeneration
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"Actor '{ActorId}' session binding generation is stale.",
                    ZLinkRetryAdvice.DoNotRetry
                );
            EnsureBindingTokenCanBeUsed(replacement);
            var previous = _boundSession;
            if (previous is { } retired)
                RememberRetiredSessionBinding(retired, beforePublish);
            else
                beforePublish?.Invoke();
            _boundSession = replacement;
            return new ZLinkActorSessionBindingTransition(replacement, previous, Changed: true);
        });
    }

    internal int SessionBindingTombstoneCount
    {
        get
        {
            return RunState(() =>
            {
                PurgeExpiredSessionBindingTombstones();
                return _sessionBindingTombstones.Count;
            });
        }
    }

    private ZLinkActorBoundSession CreateSessionBinding(
        RoutingId? sessionNodeRid,
        RoutingId sessionRid,
        string bindingToken,
        ulong bindingGeneration,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        ZLinkMeshName meshName,
        ulong targetNodeGeneration,
        ulong ownerLeaseGeneration,
        ulong sessionOwnerNodeGeneration,
        ulong acceptedHighWater,
        string sessionOwnerId,
        ulong sessionOwnerLeaseGeneration
    )
    {
        EnsureReusable();
        if (string.IsNullOrWhiteSpace(sessionOwnerId))
            sessionOwnerId = (sessionNodeRid ?? sessionRid).ToHex();
        if (sessionOwnerLeaseGeneration == 0)
            sessionOwnerLeaseGeneration = sessionOwnerNodeGeneration;
        if (bindingToken.Length == 0)
            throw new InvalidOperationException("Actor session binding token must not be empty.");
        if (
            sessionRid.IsEmpty
            || bindingGeneration == 0
            || objectGeneration == 0
            || authorityOwnerGeneration == 0
            || string.IsNullOrWhiteSpace(meshName.Value)
            || targetNodeGeneration == 0
            || ownerLeaseGeneration == 0
            || sessionOwnerNodeGeneration == 0
            || string.IsNullOrWhiteSpace(sessionOwnerId)
            || sessionOwnerId.Contains('\0')
            || sessionOwnerLeaseGeneration == 0
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{ActorId}' session binding requires an exact Actor, Session, Mesh, node lifecycle, authority, and owner lease."
            );

        return new ZLinkActorBoundSession(
            sessionNodeRid,
            sessionRid,
            bindingToken,
            bindingGeneration,
            objectGeneration,
            authorityOwnerGeneration,
            meshName,
            targetNodeGeneration,
            ownerLeaseGeneration,
            sessionOwnerNodeGeneration,
            acceptedHighWater,
            sessionOwnerId,
            sessionOwnerLeaseGeneration
        );
    }

    private void EnsureBindingTokenCanBeUsed(ZLinkActorBoundSession replacement)
    {
        if (!_sessionBindingTombstones.TryGetValue(replacement.BindingToken, out var tombstone))
            return;
        EnsureExactBindingIdentity(tombstone.Binding, replacement);
        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.InvalidOperation,
            $"Actor '{ActorId}' session binding operation was already replaced.",
            ZLinkRetryAdvice.DoNotRetry
        );
    }

    private static bool SameBindingToken(
        ZLinkActorBoundSession left,
        ZLinkActorBoundSession right
    ) => string.Equals(left.BindingToken, right.BindingToken, StringComparison.Ordinal);

    private void EnsureExactBindingIdentity(
        ZLinkActorBoundSession expected,
        ZLinkActorBoundSession actual
    )
    {
        if (expected == actual)
            return;
        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.InvalidOperation,
            $"Actor '{ActorId}' received conflicting fields for one session binding token.",
            ZLinkRetryAdvice.DoNotRetry
        );
    }

    private void RememberRetiredSessionBinding(
        ZLinkActorBoundSession binding,
        Action? beforePublish = null
    )
    {
        PurgeExpiredSessionBindingTombstones();
        if (
            !_sessionBindingTombstones.ContainsKey(binding.BindingToken)
            && _sessionBindingTombstones.Count >= _maxSessionBindingTombstones
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{ActorId}' session binding tombstone capacity is exhausted.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        beforePublish?.Invoke();
        _sessionBindingTombstones[binding.BindingToken] = new ZLinkActorSessionBindingTombstone(
            binding,
            _timeProvider.GetElapsedTime(0, _timeProvider.GetTimestamp())
                + _sessionBindingTombstoneRetention
        );
    }

    private void PurgeExpiredSessionBindingTombstones()
    {
        if (_sessionBindingTombstones.Count == 0)
            return;
        var now = _timeProvider.GetElapsedTime(0, _timeProvider.GetTimestamp());
        foreach (
            var token in _sessionBindingTombstones
                .Where(entry => entry.Value.ExpiresAt <= now)
                .Select(static entry => entry.Key)
                .ToArray()
        )
            _sessionBindingTombstones.Remove(token);
    }

    public void RecordBoundSessionAccepted(string bindingToken)
    {
        RunState(() =>
        {
            if (
                _boundSession is not { } current
                || !string.Equals(current.BindingToken, bindingToken, StringComparison.Ordinal)
            )
                return;
            _boundSession = current with
            {
                AcceptedHighWater = checked(current.AcceptedHighWater + 1),
            };
        });
    }

    // A relayed frame carries the sequence assigned by the Session owner.
    // That value is authoritative across relay hops; incrementing it at
    // every hop counts one accepted frame more than once.
    // The binding can change after the frame was compared with it, so the token names the one
    // whose sequence advances.
    public bool RecordRelocatedSessionAccepted(string bindingToken, ulong acceptedHighWater)
    {
        if (acceptedHighWater == 0)
            return false;

        return RunState(() =>
        {
            if (
                _boundSession is not { } current
                || !string.Equals(current.BindingToken, bindingToken, StringComparison.Ordinal)
                || acceptedHighWater <= current.AcceptedHighWater
            )
                return false;
            _boundSession = current with { AcceptedHighWater = acceptedHighWater };
            return true;
        });
    }

    public void StageRelocationSessionRoute(
        string handoffId,
        ZLinkRemoteActorBoundSessionRoute route,
        ZLinkSessionRelocationContext wireContext = default
    )
    {
        RunState(() =>
        {
            if (!route.IsBound)
            {
                _pendingSessionRoute = null;
                return;
            }
            if (
                // A committed one only holds the route update of an earlier stay on this node.
                _pendingSessionRoute is { TargetActor: null } pending
                && !string.Equals(pending.HandoffId, handoffId, StringComparison.Ordinal)
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"Actor '{ActorId}' already stages another session route."
                );
            _pendingSessionRoute = new ZLinkPendingActorSessionRoute(
                handoffId,
                route,
                TargetActor: null,
                TargetAuthorityOwnerGeneration: 0,
                WireContext: wireContext
            );
        });
    }

    internal void RememberSourceSessionRelocation(
        string handoffId,
        ZLinkSessionRelocationContext context
    )
    {
        RunState(() =>
        {
            if (
                _sourceSessionRelocation is { } current
                && (
                    !string.Equals(current.HandoffId, handoffId, StringComparison.Ordinal)
                    || current.Context != context
                )
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InvalidOperation,
                    $"Actor '{ActorId}' already has another source session relocation.",
                    ZLinkRetryAdvice.DoNotRetry
                );
            _sourceSessionRelocation = new(handoffId, context);
        });
    }

    internal bool TryGetSourceSessionRelocation(
        string handoffId,
        out ZLinkSessionRelocationContext context
    )
    {
        var result = RunState(() =>
        {
            if (
                _sourceSessionRelocation is { } current
                && string.Equals(current.HandoffId, handoffId, StringComparison.Ordinal)
            )
            {
                return (true, current.Context);
            }
            return (false, default(ZLinkSessionRelocationContext));
        });
        context = result.Item2;
        return result.Item1;
    }

    internal void ForgetSourceSessionRelocation(string handoffId)
    {
        RunState(() =>
        {
            if (
                _sourceSessionRelocation is { } current
                && string.Equals(current.HandoffId, handoffId, StringComparison.Ordinal)
            )
                _sourceSessionRelocation = null;
        });
    }

    public void MarkRelocationSessionAuthorityCommitted(
        string handoffId,
        ZLinkBackendActorRef targetActor,
        ulong targetAuthorityOwnerGeneration,
        ZLinkMeshName targetMeshName,
        ulong targetNodeGeneration,
        ulong targetOwnerLeaseGeneration
    )
    {
        RunState(() =>
        {
            // From the commit on, the binding that relocated with the Actor is the bound Session,
            // and one left from an earlier stay on this node is not. The local authority of
            // the Actor opens after this, so no Session has bound here yet.
            if (_pendingSessionRoute is not { } pending)
            {
                _boundSession = null;
                return;
            }
            if (
                !string.Equals(pending.HandoffId, handoffId, StringComparison.Ordinal)
                || pending.Route.ObjectGeneration != targetActor.Generation
                || targetMeshName.Value.Length == 0
                || targetNodeGeneration == 0
                || targetOwnerLeaseGeneration == 0
                || targetAuthorityOwnerGeneration <= pending.Route.AuthorityOwnerGeneration
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InvalidOperation,
                    $"Actor '{ActorId}' staged session route does not match committed authority."
                );
            // A repeated commit must not take back the sequence of frames accepted since.
            if (pending.TargetActor is not null)
                return;
            var committed = pending with
            {
                TargetActor = targetActor,
                TargetAuthorityOwnerGeneration = targetAuthorityOwnerGeneration,
                TargetMeshName = targetMeshName,
                TargetNodeGeneration = targetNodeGeneration,
                TargetOwnerLeaseGeneration = targetOwnerLeaseGeneration,
            };
            _pendingSessionRoute = committed;
            _boundSession = CreateCommittedRelocationSession(committed);
        });
    }

    public bool TryGetCommittedRelocationSessionRoute(
        string handoffId,
        out ZLinkPendingActorSessionRoute route
    )
    {
        var result = RunState(() =>
        {
            if (
                _pendingSessionRoute
                    is { TargetActor: not null, TargetAuthorityOwnerGeneration: > 0 } pending
                && string.Equals(pending.HandoffId, handoffId, StringComparison.Ordinal)
            )
            {
                return (true, pending);
            }
            return (false, default(ZLinkPendingActorSessionRoute));
        });
        route = result.Item2;
        return result.Item1;
    }

    internal bool TryBeginRelocationSessionRouteSubmission(
        string handoffId,
        out ZLinkPendingActorSessionRoute route,
        out ZLinkServiceWireCodec.SessionRelocationRouteRecord command44
    )
    {
        var result = RunState(() =>
        {
            if (
                _pendingSessionRoute
                    is not {
                        TargetActor: not null,
                        TargetAuthorityOwnerGeneration: > 0,
                        SubmissionAttempted: false
                    } pending
                || !string.Equals(pending.HandoffId, handoffId, StringComparison.Ordinal)
            )
                return (
                    false,
                    default(ZLinkPendingActorSessionRoute),
                    default(ZLinkServiceWireCodec.SessionRelocationRouteRecord)
                );
            ZLinkServiceWireCodec.SessionRelocationRouteRecord record;
            try
            {
                record = ZLinkSessionRelocationWire.CreateCommit(ActorId, pending);
            }
            catch
            {
                _pendingSessionRoute = null;
                throw;
            }
            _pendingSessionRoute = pending with { SubmissionAttempted = true };
            return (true, pending, record);
        });
        route = result.Item2;
        command44 = result.Item3;
        return result.Item1;
    }

    internal ZLinkServiceWireCodec.SessionRelocationRouteRecord CreateRelocationSessionRoute(
        string handoffId
    )
    {
        return RunState(() =>
        {
            if (
                _pendingSessionRoute
                    is not { TargetActor: not null, TargetAuthorityOwnerGeneration: > 0 } pending
                || !string.Equals(pending.HandoffId, handoffId, StringComparison.Ordinal)
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InvalidOperation,
                    $"Actor '{ActorId}' has no committed session route for handoff '{handoffId}'.",
                    ZLinkRetryAdvice.DoNotRetry
                );
            return ZLinkSessionRelocationWire.CreateCommit(ActorId, pending);
        });
    }

    public bool TryGetStagedRelocationSessionRoute(
        string handoffId,
        out ZLinkRemoteActorBoundSessionRoute route
    )
    {
        var result = RunState(() =>
        {
            if (
                _pendingSessionRoute is { } pending
                && string.Equals(pending.HandoffId, handoffId, StringComparison.Ordinal)
            )
            {
                return (true, pending.Route);
            }
            return (false, default(ZLinkRemoteActorBoundSessionRoute));
        });
        route = result.Item2;
        return result.Item1;
    }

    public void CompleteRelocationSessionRoute(string handoffId)
    {
        RunState(() =>
        {
            if (
                _pendingSessionRoute is not { } pending
                || !string.Equals(pending.HandoffId, handoffId, StringComparison.Ordinal)
            )
                return;
            _pendingSessionRoute = null;
        });
    }

    public void AbortRelocationSessionRoute(string handoffId)
    {
        RunState(() =>
        {
            if (
                _pendingSessionRoute is { } pending
                && string.Equals(pending.HandoffId, handoffId, StringComparison.Ordinal)
            )
                _pendingSessionRoute = null;
        });
    }

    public void UnbindSession(string bindingToken)
    {
        if (bindingToken.Length == 0)
            return;

        RunState(() =>
        {
            if (
                _boundSession is { BindingToken: var current }
                && string.Equals(current, bindingToken, StringComparison.Ordinal)
            )
            {
                _boundSession = null;
            }
        });
    }

    public void TombstoneSession(
        ZLinkActorBoundSession expected,
        Action<ZLinkActorRuntimeState>? acceptAuthority = null,
        Action? reply = null
    )
    {
        RunState(() =>
        {
            acceptAuthority?.Invoke(this);
            PurgeExpiredSessionBindingTombstones();
            if (_sessionBindingTombstones.TryGetValue(expected.BindingToken, out var tombstone))
            {
                reply?.Invoke();
                return;
            }
            RememberRetiredSessionBinding(expected);
            if (_boundSession is { } current && SameBindingToken(current, expected))
                _boundSession = null;
            reply?.Invoke();
        });
    }

    public bool TryGetBoundSession(out ZLinkActorBoundSession session)
    {
        var result = RunState(() =>
        {
            if (_boundSession is { } current)
            {
                return (true, current);
            }
            return (false, default(ZLinkActorBoundSession));
        });
        session = result.Item2;
        return result.Item1;
    }

    internal (
        ZLinkActorBoundSession? Route,
        ZLinkFrameworkErrorKind Failure
    ) ResolveBoundSessionPush(bool close) =>
        RunState(() =>
        {
            var route = _boundSession;
            var failure = BoundSessionPushFailureOnLane(route.HasValue);
            return (failure.HasValue ? null : route, failure.GetValueOrDefault());
        });

    internal ZLinkFrameworkErrorKind? BoundSessionPushFailure() =>
        RunState(() => BoundSessionPushFailureOnLane(hasRoute: false));

    private ZLinkFrameworkErrorKind? BoundSessionPushFailureOnLane(bool hasRoute)
    {
        if (Handoff.IsSourceRetired)
            return ZLinkFrameworkErrorKind.Unavailable;
        if (hasRoute)
            return null;
        if (
            (ZLinkObjectExecutionStatus)Volatile.Read(ref _contextInvalidated)
            == ZLinkObjectExecutionStatus.OwnershipLost
        )
            return ZLinkFrameworkErrorKind.Unavailable;
        return
            NativeActorRef is not null
            || RetiredLocalActorRef is not null
            || Actor is not null
            || _boundSession is not null
            ? ZLinkFrameworkErrorKind.InvalidOperation
            : ZLinkFrameworkErrorKind.NotFound;
    }

    private static ZLinkActorBoundSession CreateCommittedRelocationSession(
        ZLinkPendingActorSessionRoute pending
    )
    {
        var target =
            pending.TargetActor
            ?? throw new InvalidOperationException(
                "A session route cannot complete before authority commit."
            );
        var route = pending.Route;
        return new ZLinkActorBoundSession(
            route.NodeRid,
            route.SessionRid!.Value,
            route.BindingToken!,
            route.BindingGeneration,
            target.Generation,
            pending.TargetAuthorityOwnerGeneration,
            pending.TargetMeshName
                ?? throw new InvalidOperationException(
                    "A committed session route must have a target mesh."
                ),
            pending.TargetNodeGeneration,
            pending.TargetOwnerLeaseGeneration,
            route.SessionOwnerNodeGeneration,
            route.AcceptedHighWater,
            route.SessionOwnerId ?? "",
            route.SessionOwnerLeaseGeneration
        );
    }

    public bool TryUseBoundSession(
        string expectedBindingToken,
        Func<ZLinkActorBoundSession, bool> operation
    )
    {
        ArgumentNullException.ThrowIfNull(operation);

        return RunState(() =>
        {
            if (
                _boundSession is not { } current
                || !string.Equals(
                    current.BindingToken,
                    expectedBindingToken,
                    StringComparison.Ordinal
                )
            )
                return true;

            return operation(current);
        });
    }

    public ZLinkActorBoundSession? ClearAfterDestroy() =>
        RunState(() => TransitionLocalInstanceCore(ZLinkActorTerminalTransition.Destroyed, null));

    internal ZLinkActorBoundSession? ClearAfterDestroyOnLane() =>
        TransitionLocalInstanceCore(ZLinkActorTerminalTransition.Destroyed, null);

    public void InvalidateRuntimeGeneration() => RunState(InvalidateRuntimeGenerationCore);

    private InvalidOperationException RuntimeGenerationStopped() =>
        new($"Actor '{ActorId}' belongs to a stopped framework runtime generation.");

    private void InvalidateRuntimeGenerationCore()
    {
        var failure = RuntimeGenerationStopped();
        var teardownAttempt = _teardownAttempt;
        Handoff.AbortRuntimeGeneration(failure);
        _ = TransitionLocalInstanceCore(ZLinkActorTerminalTransition.Destroyed, null);
        teardownAttempt?.Stop(failure);
    }

    public void RetireMigratedActorInstance(ZLinkBackendActorRef sourceActor) =>
        RunState(() => RetireMigratedActorInstanceCore(sourceActor));

    internal void RetireMigratedActorInstanceOnLane(ZLinkBackendActorRef sourceActor) =>
        RetireMigratedActorInstanceCore(sourceActor);

    private void RetireMigratedActorInstanceCore(ZLinkBackendActorRef sourceActor)
    {
        Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"actor_state_migrated actor={ActorId} source_generation={sourceActor.Generation} current_generation={Diagnostics.ZLinkFrameworkDebugLog.OrAbsent(NativeActorRef?.Generation)}"
        );
        _ = TransitionLocalInstanceCore(ZLinkActorTerminalTransition.Migrated, sourceActor);
    }

    private ZLinkActorBoundSession? TransitionLocalInstanceCore(
        ZLinkActorTerminalTransition transition,
        ZLinkBackendActorRef? retiredLocalActor
    )
    {
        CloseHandlerActivationCore();
        ZLinkActorBoundSession? releasedBoundSession = null;
        if (transition == ZLinkActorTerminalTransition.Destroyed)
        {
            releasedBoundSession = _boundSession;
            _boundSession = null;
            _sessionBindingTombstones.Clear();
        }
        SessionId = null;
        Stream = null;
        Activation = null;
        Context = null;
        Actor = null;
        ClearExecutionIncarnation();
        ClearActorMetric();
        ActorType = null;
        IsConfigured = false;
        FenceRuntimeGeneration(ZLinkObjectExecutionStatus.Stopped);
        _actorCreationTask = null;

        switch (transition)
        {
            case ZLinkActorTerminalTransition.Destroyed:
                NativeActorRef = null;
                RetiredLocalActorRef = null;
                _destroyPhase = ZLinkActorDestroyPhase.None;
                _teardownAttempt = null;
                Handoff.Reset();
                _pendingSessionRoute = null;
                break;
            case ZLinkActorTerminalTransition.Migrated:
                RetiredLocalActorRef =
                    retiredLocalActor ?? throw new ArgumentNullException(nameof(retiredLocalActor));
                // A source migration keeps the old native reference only in
                // RetiredLocalActorRef for delayed cleanup. If the current
                // binding is that source reference, it must not be reused by
                // the next reserved creation; a target reference that was
                // already staged remains the current binding.
                if (NativeActorRef == RetiredLocalActorRef)
                    NativeActorRef = null;
                Handoff.CompleteSourceMigration();
                break;
            default:
                throw new InvalidOperationException("Unknown actor terminal transition.");
        }

        return releasedBoundSession;
    }

    private void ClearActorMetric()
    {
        if (Interlocked.Exchange(ref _actorMetricActive, 0) != 0)
            ZLinkRuntimeMetrics.RecordActorClosed(
                Interlocked.Exchange(ref _actorMetricMeshName, null)!
            );
    }

    private void EnsureActorMetric()
    {
        if (Actor is null || Volatile.Read(ref _actorMetricActive) != 0)
            return;
        var meshName = MeshName;
        if (string.IsNullOrWhiteSpace(meshName))
            return;
        if (Interlocked.CompareExchange(ref _actorMetricActive, 1, 0) != 0)
            return;
        _actorMetricMeshName = meshName;
        ZLinkRuntimeMetrics.RecordActorCreated(meshName);
    }

    private enum ZLinkActorTerminalTransition
    {
        Destroyed,
        Migrated,
    }

    private sealed class EmptyServiceProvider : IServiceProvider
    {
        public object? GetService(Type serviceType) => null;
    }

    internal async ValueTask PrepareForTransferredActivationAsync(
        CancellationToken cancellationToken
    )
    {
        var terminal = await ExecuteLockedAsync(
                () => _terminalLifecycleCompletion,
                cancellationToken
            )
            .ConfigureAwait(false);
        if (terminal is not null)
            // Framework API §11: source retirement publishes its handoff result
            // before async handler disposal finishes. Reentry needs that existing
            // terminal fence; the source finalizer owns reporting disposal errors.
            await Task.WhenAny(terminal).WaitAsync(cancellationToken).ConfigureAwait(false);

        await ExecuteLockedAsync(PrepareForTransferredActivationCore, cancellationToken)
            .ConfigureAwait(false);
    }

    internal void CompleteRetiredNativeActorDestroy(ZLinkBackendActorRef actor)
    {
        if (RetiredLocalActorRef == actor)
            RetiredLocalActorRef = null;
    }

    private void PrepareForTransferredActivationCore()
    {
        if (Actor is not null || IsConfigured)
            throw new InvalidOperationException(
                $"Actor '{ActorId}' already has an active local instance."
            );

        Handoff.PrepareForTransferredActivation();
        NativeActorRef = null;
        Interlocked.Exchange(ref _contextInvalidated, 0);
        if (_terminalLifecycleCompletion is { IsCompleted: false })
            throw new InvalidOperationException(
                $"Actor '{ActorId}' still has a pending terminal lifecycle completion."
            );

        _dispatchMailbox.ReopenAdmission();
        _terminalLifecycleCompletion = null;
        _handlerActivationClosed = false;
    }

    internal async ValueTask WaitForPriorDestroyAsync(
        ulong generation,
        CancellationToken cancellationToken
    )
    {
        var terminal = await ExecuteLockedAsync(
                () =>
                    NativeActorRef is { } current && current.Generation != generation
                        ? _teardownAttempt?.Terminal.Task
                        : null,
                cancellationToken
            )
            .ConfigureAwait(false);
        if (
            terminal is not null
            && await terminal.WaitAsync(cancellationToken).ConfigureAwait(false) is { } failure
        )
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure).Throw();
    }

    internal ZLinkActorTeardownOperation BeginOrJoinTeardownAttemptOnLane(
        ZLinkBackendActorRef nativeActor,
        bool publishClosing = false,
        object[]? callerTurns = null
    )
    {
        // Actor model §6.8: an absent incarnation is idempotent; a replacement
        // must never be selected by a stale cleanup request.
        if (NativeActorRef is null)
            return new ZLinkActorTeardownOperation(Task.FromResult<Exception?>(null), false, false);
        if (NativeActorRef != nativeActor)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"Actor '{ActorId}' teardown does not match the current incarnation."
            );
        if (_teardownAttempt is { } existing)
        {
            if (!existing.Terminal.Task.IsCompleted)
                existing.CallerTurns.UnionWith(callerTurns ?? []);
            return new ZLinkActorTeardownOperation(
                existing.Terminal.Task,
                false,
                false,
                existing.Closing?.Task
            );
        }

        if (publishClosing && Handoff.IsSourceMigrationInProgress)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{ActorId}' is sealed for relocation."
            );
        if (publishClosing && _dispatchMailbox.IsDisposed)
            throw RuntimeGenerationStopped();

        var closingPending = publishClosing && _destroyPhase == ZLinkActorDestroyPhase.None;
        if (!closingPending)
            FenceTeardownExecution();
        var nativeAlreadyDestroyed = false;
        switch (_destroyPhase)
        {
            case ZLinkActorDestroyPhase.None:
            case ZLinkActorDestroyPhase.DestroyingNative:
                _destroyPhase = closingPending
                    ? ZLinkActorDestroyPhase.PublishingClosing
                    : ZLinkActorDestroyPhase.DestroyingNative;
                break;
            case ZLinkActorDestroyPhase.NativeDestroyed:
                _destroyPhase = ZLinkActorDestroyPhase.ReleasingOwnership;
                nativeAlreadyDestroyed = true;
                break;
            default:
                throw new InvalidOperationException(
                    $"Actor '{ActorId}' teardown phase has no owning operation."
                );
        }

        _teardownAttempt = new TeardownAttempt(closingPending);
        _teardownAttempt.CallerTurns.UnionWith(callerTurns ?? []);
        return new ZLinkActorTeardownOperation(
            _teardownAttempt.Terminal.Task,
            true,
            nativeAlreadyDestroyed,
            _teardownAttempt.Closing?.Task
        );
    }

    /// <summary>Registers the rest of destroy and settles acceptance (Actor model §6.8).</summary>
    internal Task<Exception?>? FinishClosingOnLane(
        ZLinkActorTeardownOperation operation,
        Exception? failure,
        Func<ValueTask<Exception?>> teardownSteps
    )
    {
        if (_dispatchMailbox.IsDisposed || !IsCurrentTeardownAttempt(operation))
            return null;
        var attempt = _teardownAttempt!;
        if (failure is not null)
        {
            _destroyPhase = ZLinkActorDestroyPhase.None;
            _teardownAttempt = null;
            attempt.Terminal.TrySetResult(failure);
            attempt.Closing!.TrySetResult(failure);
            return null;
        }

        if (attempt.Closing is not null)
        {
            FenceTeardownExecution();
            _destroyPhase = ZLinkActorDestroyPhase.DestroyingNative;
        }
        var teardown = BeginHandlerActivationAsyncCompletionOnLane(teardownSteps);
        attempt.Closing?.TrySetResult(null);
        return teardown;
    }

    internal ZLinkActorTeardownOperation? FindDestroyCalledFromOnLane(object[] turns) =>
        _teardownAttempt is { Terminal.Task.IsCompleted: false } attempt
        && attempt.CallerTurns.Overlaps(turns)
            ? new ZLinkActorTeardownOperation(
                attempt.Terminal.Task,
                false,
                false,
                attempt.Closing?.Task
            )
            : null;

    private void FenceTeardownExecution()
    {
        CloseHandlerActivationCore();
        FenceRuntimeGeneration(ZLinkObjectExecutionStatus.Stopped);
    }

    private sealed class TeardownAttempt(bool closingPending)
    {
        public TaskCompletionSource<Exception?> Terminal { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource<Exception?>? Closing { get; } =
            closingPending ? new(TaskCreationOptions.RunContinuationsAsynchronously) : null;

        public void Stop(Exception failure)
        {
            Closing?.TrySetResult(failure);
            Terminal.TrySetResult(failure);
        }

        /// <summary>The turns of Actor model §6.8 that started or joined this destroy.</summary>
        public HashSet<object> CallerTurns { get; } = new(ReferenceEqualityComparer.Instance);
    }

    public void MarkNativeDestroyed(ZLinkActorTeardownOperation operation)
    {
        EnsureCurrentTeardownAttempt(operation);
        if (_destroyPhase != ZLinkActorDestroyPhase.DestroyingNative)
            throw new InvalidOperationException($"Actor '{ActorId}' native destroy is not active.");
        _destroyPhase = ZLinkActorDestroyPhase.ReleasingOwnership;
    }

    public void FailTeardownAttempt(
        ZLinkActorTeardownOperation operation,
        bool nativeDestroyed,
        Exception failure,
        bool keepTerminal = false
    )
    {
        EnsureCurrentTeardownAttempt(operation);
        if (nativeDestroyed)
            _destroyPhase = ZLinkActorDestroyPhase.NativeDestroyed;
        else
            _destroyPhase = ZLinkActorDestroyPhase.DestroyingNative;
        var completion = _teardownAttempt!.Terminal;
        if (!keepTerminal)
            _teardownAttempt = null;
        completion.TrySetResult(failure);
    }

    internal ZLinkActorBoundSession? CompleteTeardownAttemptOnLane(
        ZLinkActorTeardownOperation operation
    ) => CompleteTeardownAttemptCore(operation);

    private ZLinkActorBoundSession? CompleteTeardownAttemptCore(
        ZLinkActorTeardownOperation operation
    )
    {
        EnsureCurrentTeardownAttempt(operation);
        var completion = _teardownAttempt!.Terminal;
        var boundSession = ClearAfterDestroyOnLane();
        completion.TrySetResult(null);
        return boundSession;
    }

    private bool IsCurrentTeardownAttempt(ZLinkActorTeardownOperation operation) =>
        _teardownAttempt is { } attempt
        && ReferenceEquals(attempt.Terminal.Task, operation.Completion);

    private void EnsureCurrentTeardownAttempt(ZLinkActorTeardownOperation operation)
    {
        if (!IsCurrentTeardownAttempt(operation))
            throw new InvalidOperationException(
                $"Actor '{ActorId}' teardown operation is no longer current."
            );
    }

    public void EnsureContextValid(IZLinkActorContext context)
    {
        if (ContextInvalidated || !ReferenceEquals(Context, context))
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor context for '{ActorId}' cannot start an operation after owner cutover."
            );
    }

    public void InvalidateContext()
    {
        FenceRuntimeGeneration(ZLinkObjectExecutionStatus.Stopped);
        Activation = null;
    }

    public ZLinkActorPlacementSelection SelectPlacementLocked(bool pruneWhenSessionless)
    {
        var currentActivation = Activation;
        var prune = false;
        if (currentActivation is not null && currentActivation.IsDisposed)
        {
            Activation = null;
            currentActivation = null;
            prune = pruneWhenSessionless && SessionId is null;
        }

        return new ZLinkActorPlacementSelection(currentActivation, prune);
    }

    public async ValueTask<ZLinkActorCreationOperation> GetOrStartActorCreationAsync(
        string actorType,
        bool failIfExists,
        Func<Task<IZLinkActor>> createActor,
        CancellationToken cancellationToken
    )
    {
        var created = false;
        var task = await ExecuteLockedAsync(
                () =>
                {
                    EnsureReusable();
                    if (
                        ActorType is not null
                        && !string.Equals(ActorType, actorType, StringComparison.Ordinal)
                    )
                        throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.TypeMismatch,
                            $"Actor '{ActorId}' already uses actor type '{ActorType}', not '{actorType}'."
                        );

                    if (Actor is not null && ContextInvalidated)
                    {
                        Actor = null;
                        Context = null;
                        NativeActorRef = null;
                        IsConfigured = false;
                        ClearExecutionIncarnation();
                        Interlocked.Exchange(ref _contextInvalidated, 0);
                    }
                    else if (Actor is null && ContextInvalidated && _actorCreationTask is null)
                    {
                        // A migrated source retains the target reference while
                        // Message Follow can still drain. Once a new local
                        // creation starts, that reference is no longer a local
                        // materialization and must not be reused as its native
                        // binding.
                        Context = null;
                        NativeActorRef = null;
                        IsConfigured = false;
                        ClearExecutionIncarnation();
                        Interlocked.Exchange(ref _contextInvalidated, 0);
                    }

                    if (Actor is not null)
                    {
                        if (failIfExists)
                            throw new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.AlreadyExists,
                                $"Actor '{ActorId}' already exists."
                            );

                        return Task.FromResult(Actor);
                    }

                    if (_actorCreationTask is null)
                    {
                        ActorType = actorType;
                        created = true;
                        using (ExecutionContext.SuppressFlow())
                            _actorCreationTask = Task.Run(createActor);
                        var creationTask = _actorCreationTask!;
                        using (ExecutionContext.SuppressFlow())
                            _ = Task.Run(() =>
                                ClearActorCreationTaskWhenCompletedAsync(creationTask)
                            );
                    }
                    else if (failIfExists)
                    {
                        throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.AlreadyExists,
                            $"Actor '{ActorId}' is already being created."
                        );
                    }

                    return _actorCreationTask;
                },
                cancellationToken
            )
            .ConfigureAwait(false);

        return new ZLinkActorCreationOperation(task, created);
    }

    /// <summary>
    /// Location runtime §5.1: detaches a discarded in-flight creation without waiting for its
    /// application callback to finish. Comparing the exact task ensures a late callback cannot
    /// touch a newer generation.
    /// </summary>
    public ValueTask<bool> DetachDiscardedCreationAsync(
        Task<IZLinkActor> creationTask,
        CancellationToken cancellationToken = default
    ) =>
        ExecuteLockedAsync(
            () =>
            {
                if (!ReferenceEquals(_actorCreationTask, creationTask))
                    return false;
                _actorCreationTask = null;
                if (Actor is null)
                    ActorType = null;
                return true;
            },
            cancellationToken
        );

    public async ValueTask ExecuteLockedAsync(Action operation, CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await _lane.RunAsync(operation).ConfigureAwait(false);
        }
        finally
        {
            _gate.Release();
        }
    }

    public async ValueTask<T> ExecuteLockedAsync<T>(
        Func<T> operation,
        CancellationToken cancellationToken
    )
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            return await _lane.RunAsync(operation).ConfigureAwait(false);
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>
    /// The one path that moves this Actor between Spots of a node: the Store decides, then memory
    /// follows. A null <paramref name="activation"/> is the Entry Spot.
    /// </summary>
    internal async ValueTask<ZLinkSpotActivation?> CommitSpotMembershipAsync(
        ZLinkSpotActivation? activation,
        Func<CancellationToken, ValueTask> commitAuthority,
        Action? publishTargetMembership,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(commitAuthority);
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var previousActivation = await _lane.RunAsync(() => Activation).ConfigureAwait(false);
            if (ReferenceEquals(previousActivation, activation))
                return previousActivation;
            await commitAuthority(cancellationToken).ConfigureAwait(false);
            await _lane
                .RunAsync(() =>
                {
                    if (activation is null)
                        LeaveSpotIfCurrent(previousActivation!);
                    else
                        JoinSpot(activation);
                    if (Actor is { } actor)
                        previousActivation?.RemoveDepartedActor(actor);
                    publishTargetMembership?.Invoke();
                })
                .ConfigureAwait(false);
            return previousActivation;
        }
        finally
        {
            _gate.Release();
        }
    }

    public async ValueTask<T> ExecuteHandoffTransitionAsync<T>(
        Func<T> transition,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(transition);
        //  An Actor that migrated away left this mailbox closed. Reopen before
        //  entering so a handoff bringing it back is not rejected by the state
        //  it left; EnsureReusable below still refuses a state in teardown.
        _dispatchMailbox.TryReopenAdmissionForIncomingHandoff();
        using var turn = await _dispatchMailbox.EnterAsync(cancellationToken).ConfigureAwait(false);
        return await ExecuteLockedAsync(
                () =>
                {
                    EnsureReusable();
                    return transition();
                },
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private ZLinkRelocationDecision GetRelocationDecisionOnLane(
        ZLinkAuthorityReadResult? authority = null
    )
    {
        if (IsDiscardedByExecutionRightLoss)
            return new(ZLinkRelocationEligibility.Discarded);
        if (Actor is null || NativeActorRef is null)
            return new(ZLinkRelocationEligibility.Skip);
        if (
            authority is ZLinkAuthorityReadResult.Found closingAuthority
            && ZLinkActorAuthorityPayloadCodec.IsClosing(closingAuthority.Snapshot)
        )
        {
            if (!IsLocalClosingAuthority(closingAuthority.Snapshot, Context, NativeActorRef))
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InvalidOperation,
                    $"Closing authority for Actor '{ActorId}' does not match local generation or owner."
                );
            return new(ZLinkRelocationEligibility.Skip);
        }
        if (authority is ZLinkAuthorityReadResult.Missing)
            return new(ZLinkRelocationEligibility.Skip);
        if (
            _destroyPhase == ZLinkActorDestroyPhase.PublishingClosing
            && _teardownAttempt?.Closing is { } closing
        )
            return new(ZLinkRelocationEligibility.PendingClosing, closing.Task);
        if (_destroyPhase != ZLinkActorDestroyPhase.None)
            return new(ZLinkRelocationEligibility.Skip);
        return new(ZLinkRelocationEligibility.Move);
    }

    private bool IsLocalClosingAuthority(
        ZLinkAuthoritySnapshot snapshot,
        ZLinkActorContext? sourceContext,
        ZLinkBackendActorRef? sourceActorRef
    )
    {
        if (
            sourceContext is not { } context
            || sourceActorRef is not { } actorRef
            || !ZLinkActorAuthorityPayloadCodec.TryDecode(snapshot.Payload.Span, out var authority)
            || authority.State != ZLinkActorAuthorityState.Closing
        )
            return false;

        var owner = context.SourceOwnerToken;
        var descriptor = snapshot.Allocation.Descriptor;
        var nodeGeneration = context.SourceNodeLifecycleGeneration(actorRef.NodeRid);
        return snapshot.Allocation.ObjectKind == ZLinkPlacementObjectKind.Actor
            && string.Equals(authority.ActorId, ActorId, StringComparison.Ordinal)
            && snapshot.ObjectGeneration == actorRef.Generation
            && owner is { } sourceOwner
            && sourceOwner.LeaseGeneration > 0
            && snapshot.OwnerLeaseGeneration > 0
            && string.Equals(snapshot.OwnerId, sourceOwner.OwnerId, StringComparison.Ordinal)
            && snapshot.OwnerLeaseGeneration == sourceOwner.LeaseGeneration
            && string.Equals(authority.OwnerId, snapshot.OwnerId, StringComparison.Ordinal)
            && authority.OwnerLeaseGeneration == (ulong)snapshot.OwnerLeaseGeneration
            && string.Equals(authority.MeshName, context.MeshName, StringComparison.Ordinal)
            && string.Equals(descriptor.MeshName, context.MeshName, StringComparison.Ordinal)
            && descriptor.Rid == actorRef.NodeRid
            && snapshot.Allocation.DescriptorLifecycleGeneration == nodeGeneration
            && authority.NodeRid == actorRef.NodeRid
            && authority.NodeGeneration == nodeGeneration;
    }

    internal ValueTask<ZLinkRelocationDecision> GetRelocationDecisionAsync(
        CancellationToken cancellationToken = default,
        ZLinkAuthorityReadResult? authority = null
    ) => ExecuteLockedAsync(() => GetRelocationDecisionOnLane(authority), cancellationToken);

    internal async ValueTask<ZLinkRelocationEligibility> WaitForRelocationDecisionAsync(
        CancellationToken cancellationToken,
        ZLinkAuthorityReadResult? authority = null
    )
    {
        while (true)
        {
            var decision = await GetRelocationDecisionAsync(cancellationToken, authority)
                .ConfigureAwait(false);
            if (decision.Eligibility != ZLinkRelocationEligibility.PendingClosing)
                return decision.Eligibility;
            await decision.PendingClosing!.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    internal async ValueTask<int?> TryBeginHandoffCaptureAsync(CancellationToken cancellationToken)
    {
        _locationRuntime?.EnsureRelocationAdmissionOpen();
        while (true)
        {
            var decision = await WaitForRelocationDecisionAsync(cancellationToken)
                .ConfigureAwait(false);
            if (decision == ZLinkRelocationEligibility.Skip)
                return null;
            using var turn = await _dispatchMailbox
                .EnterLifecycleAsync(cancellationToken)
                .ConfigureAwait(false);
            await Handoff.WithdrawDeferredSuffixAsync().ConfigureAwait(false);
            var attempt = await ExecuteLockedAsync(
                    () =>
                    {
                        var current = GetRelocationDecisionOnLane();
                        if (current.Eligibility != ZLinkRelocationEligibility.Move)
                            return (
                                PendingRequests: (int?)null,
                                PendingClosing: current.PendingClosing
                            );
                        EnsureReusable();
                        var pendingRequests = _dispatchMailbox.PendingRequestCount;
                        Handoff.BeginCapture();
                        return (
                            PendingRequests: (int?)pendingRequests,
                            PendingClosing: (Task?)null
                        );
                    },
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (attempt.PendingRequests is { } count)
                return count;
            if (attempt.PendingClosing is null)
                return null;
            await attempt.PendingClosing.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    internal async ValueTask<bool> TryBeginMemberHandoffCaptureAsync(
        CancellationToken cancellationToken
    )
    {
        while (true)
        {
            var attempt = await ExecuteLockedAsync(
                    () =>
                    {
                        var current = GetRelocationDecisionOnLane();
                        if (current.Eligibility != ZLinkRelocationEligibility.Move)
                            return (Started: false, PendingClosing: current.PendingClosing);
                        Handoff.BeginCapture();
                        return (Started: true, PendingClosing: (Task?)null);
                    },
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (attempt.Started)
                return true;
            if (attempt.PendingClosing is null)
                return false;
            await attempt.PendingClosing.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    public async ValueTask<int> BeginHandoffCaptureAsync(CancellationToken cancellationToken)
    {
        _locationRuntime?.EnsureRelocationAdmissionOpen();
        if (
            AmbientDispatch.Value is { IsActive: true } ownership
            && ReferenceEquals(ownership.State, this)
        )
        {
            await Handoff.WithdrawDeferredSuffixAsync().ConfigureAwait(false);
            return await ExecuteLockedAsync(
                    () =>
                    {
                        EnsureReusable();
                        var pendingRequests = _dispatchMailbox.PendingRequestCount;
                        Handoff.BeginCapture();
                        return pendingRequests;
                    },
                    cancellationToken
                )
                .ConfigureAwait(false);
        }

        using var turn = await _dispatchMailbox
            .EnterLifecycleAsync(cancellationToken)
            .ConfigureAwait(false);
        await Handoff.WithdrawDeferredSuffixAsync().ConfigureAwait(false);
        return await ExecuteLockedAsync(
                () =>
                {
                    EnsureReusable();
                    var pendingRequests = _dispatchMailbox.PendingRequestCount;
                    Handoff.BeginCapture();
                    return pendingRequests;
                },
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal ValueTask AdmitDispatchAsync(
        Func<CancellationToken, ValueTask> operation,
        Action<Exception?> release,
        CancellationToken cancellationToken
    )
    {
        EnsureDispatchNotBlocked();
        EnsureJoinCompletionAvailable();
        return _dispatchMailbox.AdmitDispatchAsync(
            async ct =>
            {
                EnsureDispatchAvailable();
                EnsureJoinCompletionAvailable();
                using var dispatch = EnterDispatch();
                await operation(ct).ConfigureAwait(false);
            },
            release,
            cancellationToken
        );
    }

    public async ValueTask ExecuteDispatchAsync(
        Func<CancellationToken, ValueTask> operation,
        CancellationToken cancellationToken
    )
    {
        EnsureDispatchNotBlocked();
        EnsureJoinCompletionAvailable();
        using var turn = await _dispatchMailbox.EnterAsync(cancellationToken).ConfigureAwait(false);
        EnsureDispatchAvailable();
        EnsureJoinCompletionAvailable();
        using var dispatch = EnterDispatch();
        await operation(cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask<T> ExecuteDispatchAsync<T>(
        Func<CancellationToken, ValueTask<T>> operation,
        bool countAsPendingRequest,
        CancellationToken cancellationToken,
        bool allowRelocationReplay = false,
        ZLinkSpotRelocationActorQueueReservation? replayReservation = null
    )
    {
        EnsureDispatchNotBlocked();
        EnsureJoinCompletionAvailable();
        if (replayReservation is not null)
        {
            T result = default!;
            await replayReservation
                .ExecuteAsync(
                    ActorId,
                    async ct =>
                    {
                        EnsureDispatchAvailable(allowRelocationReplay);
                        EnsureJoinCompletionAvailable();
                        using var dispatch = EnterDispatch();
                        result = await operation(ct).ConfigureAwait(false);
                    },
                    cancellationToken
                )
                .ConfigureAwait(false);
            return result;
        }
        using var turn = await _dispatchMailbox
            .EnterAsync(cancellationToken, countAsPendingRequest)
            .ConfigureAwait(false);
        EnsureDispatchAvailable(allowRelocationReplay);
        EnsureJoinCompletionAvailable();
        using var dispatch = EnterDispatch();
        return await operation(cancellationToken).ConfigureAwait(false);
    }

    internal async ValueTask ExecuteSessionDisconnectAsync(
        Func<CancellationToken, ValueTask> operation,
        CancellationToken cancellationToken
    )
    {
        // Session–Actor binding §7 orders the notification after accepted Actor work.
        using var turn = await _dispatchMailbox.EnterAsync(cancellationToken).ConfigureAwait(false);
        EnsureDispatchAvailable();
        await operation(cancellationToken).ConfigureAwait(false);
    }

    public async ValueTask ExecuteLifecycleAsync(
        Func<CancellationToken, ValueTask> operation,
        CancellationToken cancellationToken
    )
    {
        using var turn = await _dispatchMailbox
            .EnterLifecycleAsync(cancellationToken, runsCallback: true)
            .ConfigureAwait(false);
        EnsureDispatchAvailable();
        await operation(cancellationToken).ConfigureAwait(false);
    }

    internal async ValueTask<T> ExecuteLifecycleCallbackAsync<T>(
        Func<CancellationToken, ValueTask<T>> operation,
        CancellationToken cancellationToken
    )
    {
        using var turn = await _dispatchMailbox
            .EnterLifecycleAsync(cancellationToken, runsCallback: true)
            .ConfigureAwait(false);
        EnsureDispatchAvailable();
        if (Activation is not { } activation)
            return await InvokeCallbackAsync(cancellationToken).ConfigureAwait(false);
        Volatile.Write(ref _lifecycleSpot, activation);
        try
        {
            return await activation
                ._serial.ExecuteActorLifecycleAsync(
                    ActorId,
                    InvokeCallbackAsync,
                    cancellationToken,
                    _dispatchMailbox.ExecutionAllowed
                )
                .ConfigureAwait(false);
        }
        finally
        {
            Volatile.Write(ref _lifecycleSpot, null);
        }

        async ValueTask<T> InvokeCallbackAsync(CancellationToken ct)
        {
            using var dispatch = EnterDispatch();
            return await operation(ct).ConfigureAwait(false);
        }
    }

    public async ValueTask ExecuteRelocationCompletionAsync(
        ulong objectGeneration,
        Func<CancellationToken, ValueTask> operation,
        CancellationToken cancellationToken
    )
    {
        using var turn = await _dispatchMailbox
            .EnterLifecycleAsync(cancellationToken)
            .ConfigureAwait(false);
        if (
            ContextInvalidated
            || NativeActorRef is not { Generation: var currentGeneration }
            || currentGeneration != objectGeneration
            || Actor is null
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"Actor '{ActorId}' no longer matches its durable Join completion."
            );
        await operation(cancellationToken).ConfigureAwait(false);
    }

    // Only an admission boundary can mark a refusal. Handler and reply errors with the
    // same public kind must never make an executed frame eligible for capture again.
    internal sealed class RelocationAdmissionRefusal : Exception;

    private void EnsureDispatchAvailable(bool allowRelocationReplay = false)
    {
        EnsureDispatchNotBlocked();
        // The gate already started this turn. A pause that begins afterwards holds the
        // work it posts next; only a lost or stopped execution ends the turn here.
        var available =
            ExecutionStatus
            is ZLinkObjectExecutionStatus.Allowed
                or ZLinkObjectExecutionStatus.Paused;
        var held = !allowRelocationReplay && Handoff.BlocksLocalDispatch;
        if (available && !held)
            return;

        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.NotFound,
            $"Actor '{ActorId}' is not available while its lifecycle transition is active.",
            innerException: held ? new RelocationAdmissionRefusal() : null
        );
    }

    internal ZLinkFrameworkException? DispatchBlockFailure(ulong? requestedGeneration = null) =>
        DispatchBlockKind(requestedGeneration) is { } kind
            ? new ZLinkFrameworkException(kind, $"Actor '{ActorId}' is not accepting dispatch.")
            : null;

    private ZLinkFrameworkErrorKind? DispatchBlockKind(ulong? requestedGeneration = null)
    {
        var phase = _destroyPhase;
        if (phase == ZLinkActorDestroyPhase.None && !_reservedCreationPending)
            return null;

        return
            phase == ZLinkActorDestroyPhase.PublishingClosing
            && (requestedGeneration is null || NativeActorRef?.Generation == requestedGeneration)
            ? ZLinkFrameworkErrorKind.Unavailable
            : ZLinkFrameworkErrorKind.NotFound;
    }

    private void EnsureDispatchNotBlocked()
    {
        if (DispatchBlockFailure() is { } failure)
            throw failure;
    }

    private void EnsureReusable()
    {
        // Reserved creation deliberately blocks public dispatch until the
        // authority Ready commit, but the factory, context and native Actor
        // binding that prepare that reservation must still mutate this state.
        if (_destroyPhase == ZLinkActorDestroyPhase.None)
            return;

        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.NotFound,
            $"Actor '{ActorId}' cannot be reused while teardown is incomplete."
        );
    }

    /// <param name="turn">
    /// The Actor turn that this execution belongs to, when another queue runs it. That turn ends
    /// where it began, not with this scope.
    /// </param>
    public DispatchScope EnterDispatch(DispatchOwnership? turn = null)
    {
        var previousAmbient = AmbientDispatch.Value;
        var ownership = turn ?? new DispatchOwnership(this);
        AmbientDispatch.Value = ownership;
        return new DispatchScope(previousAmbient, ownership, endsTurn: turn is null);
    }

    public DispatchScope EnterDeferredJoinExecution(DispatchOwnership? turn = null) =>
        EnterDispatch(turn);

    public DispatchScope EnterForwardedDispatchExecution() => EnterDispatch();

    private async Task ClearActorCreationTaskWhenCompletedAsync(Task<IZLinkActor> creationTask)
    {
        var succeeded = true;
        try
        {
            await creationTask.ConfigureAwait(false);
        }
        catch
        {
            succeeded = false;
        }

        await ExecuteLockedAsync(
                () =>
                {
                    if (ReferenceEquals(_actorCreationTask, creationTask))
                    {
                        if (succeeded)
                            _actorCreationTask = null;
                        else
                            ClearFailedActorCreationLocked();
                    }
                },
                CancellationToken.None
            )
            .ConfigureAwait(false);
    }

    private void ClearFailedActorCreationLocked()
    {
        Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"actor_state_creation_failed_clear actor={ActorId} native_generation={Diagnostics.ZLinkFrameworkDebugLog.OrAbsent(NativeActorRef?.Generation)} actor_present={Actor is not null} teardown={IsTeardownPending}"
        );
        _actorCreationTask = null;
        if (IsTeardownPending)
            return;

        Actor = null;
        ActorType = null;
        Context = null;
        Activation = null;
        NativeActorRef = null;
        IsConfigured = false;
        FenceRuntimeGeneration(ZLinkObjectExecutionStatus.Stopped);
    }

    public readonly struct DispatchScope : IDisposable
    {
        private readonly DispatchOwnership? _previousAmbient;
        private readonly DispatchOwnership? _ownership;
        private readonly bool _endsTurn;

        internal DispatchScope(
            DispatchOwnership? previousAmbient,
            DispatchOwnership ownership,
            bool endsTurn
        )
        {
            _previousAmbient = previousAmbient;
            _ownership = ownership;
            _endsTurn = endsTurn;
        }

        public void Dispose()
        {
            if (_ownership is not null)
            {
                if (_endsTurn)
                    _ownership.Deactivate();
                AmbientDispatch.Value = _previousAmbient;
            }
        }
    }

    internal sealed class DispatchOwnership(ZLinkActorRuntimeState state)
    {
        private ZLinkSerialTurn? _joinedTurn;

        internal void BeginJoined() => _joinedTurn = ZLinkSerialTurn.Current;

        internal bool TryUseJoinedTurn() =>
            ZLinkSerialTurn.Current is { } turn
            && ReferenceEquals(Interlocked.CompareExchange(ref _joinedTurn, null, turn), turn);

        private int _active = 1;

        public ZLinkActorRuntimeState State { get; } = state;

        public bool IsActive => Volatile.Read(ref _active) != 0;

        public void Deactivate() => Interlocked.Exchange(ref _active, 0);
    }
}

internal enum ZLinkActorDestroyPhase
{
    None,
    PublishingClosing,
    DestroyingNative,
    NativeDestroyed,
    ReleasingOwnership,
}

internal readonly record struct ZLinkActorTeardownOperation(
    Task<Exception?> Completion,
    bool OwnsExecution,
    bool NativeAlreadyDestroyed,
    Task<Exception?>? Closing = null
);

internal readonly record struct ZLinkActorHandlerTerminalCompletion<T>(
    Task<T> Completion,
    bool RequiresDispatchRelease
);

// Actor-side delivery projection reconstructed from binding and relocation
// payloads. It does not publish or replace the Session owner's binding route.
internal readonly record struct ZLinkActorBoundSession(
    RoutingId? SessionNodeRid,
    RoutingId SessionRid,
    string BindingToken,
    ulong BindingGeneration = 1,
    ulong ObjectGeneration = 0,
    ulong AuthorityOwnerGeneration = 0,
    ZLinkMeshName MeshName = default,
    ulong TargetNodeGeneration = 1,
    ulong OwnerLeaseGeneration = 0,
    ulong SessionOwnerNodeGeneration = 1,
    ulong AcceptedHighWater = 0,
    string SessionOwnerId = "",
    ulong SessionOwnerLeaseGeneration = 0
)
{
    internal bool IsSamePhysicalSessionOwner(
        RoutingId sessionNodeRid,
        ulong sessionOwnerNodeGeneration,
        RoutingId sessionRid
    )
    {
        if (SessionNodeRid is not { } previousNodeRid)
            return false;
        return previousNodeRid == sessionNodeRid
            && SessionOwnerNodeGeneration == sessionOwnerNodeGeneration
            && SessionRid == sessionRid;
    }
}

internal readonly record struct ZLinkActorSessionBindingTransition(
    ZLinkActorBoundSession Replacement,
    ZLinkActorBoundSession? Previous,
    bool Changed
);

internal readonly record struct ZLinkActorSessionBindingTombstone(
    ZLinkActorBoundSession Binding,
    TimeSpan ExpiresAt
);

internal readonly record struct ZLinkPendingActorSessionRoute(
    string HandoffId,
    ZLinkRemoteActorBoundSessionRoute Route,
    ZLinkBackendActorRef? TargetActor,
    ulong TargetAuthorityOwnerGeneration,
    ZLinkMeshName? TargetMeshName = null,
    ulong TargetNodeGeneration = 0,
    ulong TargetOwnerLeaseGeneration = 0,
    ZLinkSessionRelocationContext WireContext = default,
    bool SubmissionAttempted = false
);

internal readonly record struct ZLinkSourceSessionRelocation(
    string HandoffId,
    ZLinkSessionRelocationContext Context
);

internal readonly record struct ZLinkActorCreationOperation(Task<IZLinkActor> Task, bool Created);

internal readonly record struct ZLinkActorPlacementSelection(
    ZLinkSpotActivation? Activation,
    bool Prune
);
