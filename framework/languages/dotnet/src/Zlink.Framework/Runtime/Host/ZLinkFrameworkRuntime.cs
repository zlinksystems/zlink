using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Messaging;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Host;

internal interface IZLinkRuntimeTerminalFailureSink
{
    void SealError(Exception error);
}

internal readonly record struct CreateActorResult(
    IZLinkActor Actor,
    bool Created,
    ZLinkMessage CreateRequest,
    ZLinkActorCreateResponse? Response = null
);

internal readonly record struct ZLinkDrainRemainderCounts(
    int Actors,
    int Spots,
    int Requests,
    int Sessions
);

internal readonly record struct ZLinkRuntimeOperationAdmissionSnapshot(long Epoch, int ActiveCount);

internal readonly record struct ZLinkRelocationAdmissionFence(long Generation);

internal readonly record struct ZLinkInboundOperationAdmission(
    bool Accepted,
    ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease Lease
)
{
    internal ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease? CaptureOperation() =>
        Lease.IsActive ? Lease : ZLinkFrameworkRuntime.CurrentOperation;
}

internal sealed partial class ZLinkFrameworkRuntime : IZLinkSpotManager
{
    // 진단에 350ms를 배정해 1초 안에 강제 종료를 검증할 때 정리 시간을 650ms 남긴다.
    private static readonly TimeSpan OwnerSnapshotTimeout = TimeSpan.FromMilliseconds(350);

    private static readonly AsyncLocal<ZLinkRuntimeOperationLease?> AmbientOperation = new();

    internal static ZLinkRuntimeOperationLease? CurrentOperation => AmbientOperation.Value;

    // Queue callbacks borrow the admitted operation. Dispatch retains its lease
    // through terminal completion; this scope restores the execution context.
    internal static ZLinkRuntimeOperationScope EnterAcceptedOperation(
        ZLinkRuntimeOperationLease? operation
    )
    {
        var scope = new ZLinkRuntimeOperationScope(AmbientOperation.Value);
        AmbientOperation.Value = operation;
        return scope;
    }

    internal readonly struct ZLinkRuntimeOperationScope(ZLinkRuntimeOperationLease? previous)
        : IDisposable
    {
        public void Dispose() => AmbientOperation.Value = previous;
    }

    private readonly ZLinkActorDrainCoordinator _actorDrainCoordinator;
    private readonly ZLinkStandaloneActorRelocationRuntime _standaloneActorRelocationRuntime;
    internal readonly ZLinkActorBoundSessionCoordinator _actorBoundSessionCoordinator;
    private readonly ZLinkFrameworkActorFacade _actors;
    internal readonly ZLinkActorSessionManager _actorSessionManager;
    private readonly ZLinkActorHandoffAdmissions _actorHandoffAdmissions;
    private readonly IZLinkBackendAdapterFactory _backendAdapterFactory;
    private readonly ZLinkLocationAutoConnectHost? _autoConnect;
    private readonly ZLinkChannelRuntimeManager _channels;
    private readonly ZLinkDrainAdmissionGate _drainAdmission;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private ZLinkRuntimeExecutionScope? _executionScope;

    // Drain waiters, worker-pool construction and remote-frame chain ownership are C2
    // state owned by this lane. Admission counters are C3 atomics; their zero signals
    // join this lane so waiter registration and completion cannot lose a wakeup.
    private readonly ZLinkStateLane _stateLane = new();
    private readonly ZLinkLocationLifecycle? _locationLifecycle;
    private readonly ZLinkLocationRuntime? _locationRuntime;
    internal ZLinkLocationRuntime? LocationRuntime => _locationRuntime;
    private readonly ZLinkRelocationInterruptionObserver _relocationInterruption;
    private readonly IZLinkAutoConnectTopologyQuery? _topologyQuery;
    private readonly ZLinkSpotRouteRouterDispatcher _spotRouteRouter;
    private readonly ZLinkSpotRuntimeManager _spots;
    private readonly ZLinkFrameworkComponentStateFactory _stateFactory;
    private ZLinkListenerRecords _listenerRecords = new();
    private readonly ZLinkStreamRuntimeManager _streams;
    private ZLinkMessageFlowTracer? _flow;
    private readonly ILogger? _actorHandoffLogger;
    private readonly ILogger? _timerLogger;
    private readonly ILogger? _shutdownLogger;
    private ZLinkRuntimeErrorSink? _generationErrorSink = new();
    private int _lifecyclePhase;
    private ZLinkFrameworkComponentState? _state;
    private ZLinkClientServerRuntimeService? _clientServerRuntime;
    private ZLinkAutoConnectLifecycleCoordinator? _autoConnectLifecycle;
    private ZLinkSpotRetireTargetRuntime? _spotRetireTargetRuntime;
    private ZLinkWorkerPool? _workerPool;
    private ZLinkWorkerPool? _logicalMulticastWorkerPool;
    private TaskCompletionSource? _operationsDrained;
    private TaskCompletionSource? _operationsAtZero;
    private int _inboundReservations;
    private TaskCompletionSource? _inboundDrained;
    private int _activeOperations;
    private long _operationEpoch;
    private int _activeRequests;
    private long _nextRelocationFenceGeneration;
    private long _relocationFenceGeneration;
    private long _nextInstanceActivationSelection;
    private ZLinkRelocationTargetSelection _relocationTargetSelection;

    /// <summary>RouteMesh channel and node requests, which no operation of this host covers.</summary>
    internal ZLinkSentRequests SentMeshRequests { get; } = new();

    public ZLinkFrameworkRuntime(
        IServiceProvider services,
        IZLinkBackendAdapterFactory backendAdapterFactory,
        ZLinkFrameworkRegistration registration,
        ZLinkHandlerRegistry handlerRegistry,
        ZLinkHandlerDispatcher dispatcher
    )
    {
        Services = services;
        TelemetrySubmission =
            services.GetService<ZLinkTelemetrySubmission>() ?? new ZLinkTelemetrySubmission();
        handlerRegistry.PrepareInstances(services, registration);
        ZLinkScopedHandlerInstanceOwner.Validate(services, registration.Filters);
        var loggerFactory = services.GetService<ILoggerFactory>();
        _actorHandoffLogger = loggerFactory?.CreateLogger("Zlink.Framework.ActorHandoff");
        _timerLogger = loggerFactory?.CreateLogger("Zlink.Framework.SpotTimer");
        _shutdownLogger = loggerFactory?.CreateLogger("Zlink.Framework.Shutdown");
        _actorHandoffAdmissions = new ZLinkActorHandoffAdmissions(
            registration.TimeProvider,
            LogActorHandoff,
            registration.DefaultRequestTimeout
        );
        _backendAdapterFactory = backendAdapterFactory;
        _autoConnect = services.GetService<ZLinkLocationAutoConnectHost>();
        Registration = registration;
        _drainAdmission =
            services.GetService<ZLinkDrainAdmissionGate>() ?? new ZLinkDrainAdmissionGate();
        _locationLifecycle = services.GetService<ZLinkLocationLifecycle>();
        _locationRuntime = services.GetService<ZLinkLocationRuntime>();
        _topologyQuery = services.GetService<IZLinkAutoConnectTopologyQuery>();
        _relocationInterruption = new ZLinkRelocationInterruptionObserver(
            loggerFactory,
            telemetrySubmission: TelemetrySubmission
        );
        var components = ZLinkFrameworkRuntimeComponentFactory.Create(
            this,
            services,
            backendAdapterFactory,
            registration,
            _locationLifecycle,
            handlerRegistry,
            dispatcher,
            GetOrStartState,
            GetActorSpotNode,
            actorType => GetActorSpotNodeRuntime(actorType)?.ActivationAdmission
        );
        _channels = components.Channels;
        _streams = components.Streams;
        _spots = components.Spots;
        _stateFactory = components.StateFactory;
        _actorSessionManager = components.ActorSessionManager;
        if (_locationRuntime is not null)
        {
            _locationRuntime.CaptureExecutions = SnapshotLocationExecutions;
            _locationRuntime.HasPendingIsolatedCreation = keys =>
                _state?.SpotNodes.Values.Any(node => node.HasPendingIsolatedCreation(keys)) == true;
            _locationRuntime.ExecutionsDiscarded += DiscardLocationExecutions;
            _locationRuntime.DiscardExecutionsAsync = DiscardLocationExecutionsAsync;
            _locationRuntime.DiscardExecutionFailed = error =>
                ErrorSink.ReportRuntimeTaskException("location-discard", error);
            _locationRuntime.ExecutionResumed += ResumeLocationExecution;
            _locationRuntime.ExecutionOpened += OnLocationExecutionOpened;
            _locationRuntime.SignalProbeConfirmation = SignalLocationProbeConfirmation;
        }
        _actors = components.Actors;
        _actorBoundSessionCoordinator = new ZLinkActorBoundSessionCoordinator(
            _actorSessionManager.GetOrCreateState,
            () => GetActorSpotNode() ?? GetRouterSpotNodeOrNull(),
            meshName => IsStarted ? GetMeshNodeRuntime(meshName).Node : null,
            registration,
            () => ShutdownToken,
            getShutdownStartedToken: () => _drainAdmission.ShutdownStartedToken,
            loggerFactory: loggerFactory,
            telemetrySubmission: TelemetrySubmission,
            flow: Flow
        )
        {
            RemoteBoundSessionPush = RelayRemoteBoundSessionPush,
            RemoteBoundSessionPushAsync = RelayRemoteBoundSessionPushAsync,
            RemoteFrameRelayAsync = RelayRemoteActorFrameAsync,
        };
        _standaloneActorRelocationRuntime = new ZLinkStandaloneActorRelocationRuntime(
            this,
            _actorSessionManager,
            registration
        );
        if (_locationRuntime is not null)
        {
            _locationRuntime.ExecutionOpened +=
                _standaloneActorRelocationRuntime.SchedulePublishedTargetsReconciliation;
            _locationRuntime.OwnerLeaseRenewed += OnLocationOwnerLeaseRenewed;
        }
        _actorDrainCoordinator = new ZLinkActorDrainCoordinator(
            _standaloneActorRelocationRuntime,
            _actorSessionManager,
            this
        );
        _actorMessageFollower = new ZLinkActorMessageFollower(this);
        _spotRouteRouter = new ZLinkSpotRouteRouterDispatcher(GetOrStartState);
    }

    public IZLinkBackendRuntimeContext? Context =>
        Volatile.Read(ref _lifecyclePhase) == (int)ZLinkRuntimeLifecyclePhase.Running
            ? _state?.Context
            : null;

    internal ZLinkHostCapacityStatus? GetHostCapacityStatus()
    {
        if (Volatile.Read(ref _lifecyclePhase) != (int)ZLinkRuntimeLifecyclePhase.Running)
            return null;
        var state = _state;
        if (state is null)
            return null;

        try
        {
            return state.Capacity.GetStatus();
        }
        catch (ObjectDisposedException) when (!ReferenceEquals(state, _state))
        {
            return null;
        }
    }

    internal void ResetCapacityMetrics()
    {
        var state =
            Volatile.Read(ref _lifecyclePhase) == (int)ZLinkRuntimeLifecyclePhase.Running
                ? _state
                : null;
        if (state is null)
            throw new InvalidOperationException("ZLink framework runtime is not started.");
        state.Capacity.ResetMetrics();
    }

    internal ZLinkTelemetrySubmission TelemetrySubmission { get; }

    public ZLinkFrameworkRegistration Registration { get; }

    internal ZLinkStandaloneActorRelocationRuntime StandaloneActorRelocationRuntime =>
        _standaloneActorRelocationRuntime;

    // Shared success-path tracer for outbound client calls (channel/route/spot/actor
    // send/request/publish), built once. Inbound surfaces use the reporter's Flow.
    internal ZLinkMessageFlowTracer Flow =>
        _flow ??= new ZLinkMessageFlowTracer(
            Registration.DispatchOptions,
            ZLinkMessageFlowTracer.GetLogger(Services),
            this
        );

    internal void LogActorHandoff(string marker)
    {
        if (_actorHandoffLogger is not null)
            TelemetrySubmission.LogDiagnostic(
                _actorHandoffLogger,
                LogLevel.Information,
                null,
                "{ActorHandoffMarker}",
                marker
            );
    }

    internal ZLinkRuntimeErrorSink ErrorSink =>
        Volatile.Read(ref _generationErrorSink)
        ?? throw new InvalidOperationException("The framework runtime error sink is not active.");

    internal ZLinkRuntimeErrorSink PrepareErrorSink()
    {
        var current = Volatile.Read(ref _generationErrorSink);
        if (current is not null)
            return current;
        var created = new ZLinkRuntimeErrorSink();
        return Interlocked.CompareExchange(ref _generationErrorSink, created, null) ?? created;
    }

    internal void DetachErrorSink(ZLinkRuntimeErrorSink errorSink) =>
        Interlocked.CompareExchange(ref _generationErrorSink, null, errorSink);

    internal void TryReportUnhandledCallbackException(Exception exception) =>
        Volatile.Read(ref _generationErrorSink)?.ReportUnhandledCallbackException(exception);

    internal void ReportTimerFailure(
        string sourceName,
        string spotId,
        bool isEntrySpot,
        string timerName,
        Type handlerType,
        ZLinkTimerTick tick,
        Exception exception,
        bool stopped
    )
    {
        TryReportUnhandledCallbackException(exception);
        if (_timerLogger is null)
            return;

        TelemetrySubmission.LogDiagnostic(
            _timerLogger,
            LogLevel.Error,
            exception,
            "Spot timer handler failed. source={SourceName} spot={SpotId} entry={IsEntrySpot} timer={TimerName} handler={HandlerType} delivery={DeliveryIndex} scheduled={ScheduledIndex} stopped={Stopped}",
            sourceName,
            spotId,
            isEntrySpot,
            timerName,
            handlerType.FullName ?? handlerType.Name,
            tick.DeliveryIndex,
            tick.ScheduledIndex,
            stopped
        );
    }

    internal IServiceProvider Services { get; }

    internal ZLinkTargetPreparationRegistry TargetPreparations { get; } = new();
    internal ZLinkDrainAdmissionGate DrainAdmission => _drainAdmission;

    internal ZLinkRelocationInterruptionObserver RelocationInterruption => _relocationInterruption;

    internal async ValueTask<bool> DrainStreamSessionsAsync(
        CancellationToken cancellationToken,
        TimeSpan closeDeadline
    )
    {
        var state = _state;
        if (state is null)
            return true;
        var drained = true;
        var streamNodes = AwaitStateLane(
            state.RunStateAsync(() => state.StreamNodes.Values.ToArray())
        );
        foreach (var streamNode in streamNodes)
            drained &= await streamNode
                .DrainSessionsAsync(cancellationToken, closeDeadline)
                .ConfigureAwait(false);
        return drained;
    }

    internal async ValueTask<ZLinkSpotDrainResult> TryDrainSpotsAsync(
        bool relocate,
        bool hostShutdown,
        DateTimeOffset absoluteDeadline,
        CancellationToken cancellationToken
    ) =>
        await TryDrainSpotsAsync(
                relocate,
                hostShutdown,
                ZLinkSpotRelocationPhase.Aggregates,
                absoluteDeadline,
                cancellationToken
            )
            .ConfigureAwait(false);

    private async ValueTask<ZLinkSpotDrainResult> TryDrainSpotsAsync(
        bool relocate,
        bool hostShutdown,
        ZLinkSpotRelocationPhase phase,
        DateTimeOffset absoluteDeadline,
        CancellationToken cancellationToken
    )
    {
        var state = _state;
        if (state is null)
            return new ZLinkSpotDrainResult(
                true,
                0,
                null,
                ZLinkRelocationCommitKnowledge.NotCommitted,
                true
            );
        var drained = true;
        ulong committedUnitCount = 0;
        ZLinkFrameworkRelocationReason? terminalReason = null;
        var commitKnowledge = ZLinkRelocationCommitKnowledge.NotCommitted;
        var sourceTerminalized = true;
        var authorityError = false;
        var hasNonCancelUnknownCommit = false;
        OperationCanceledException? cancellation = null;
        var spotNodes = AwaitStateLane(state.RunStateAsync(() => state.SpotNodes.Values.ToArray()));
        if (hostShutdown && !relocate)
        {
            // Forced shutdown rejoins the Entry turn and the catalog's close transactions.
            var closures = Task.WhenAll(
                spotNodes.Select(node =>
                    node.DrainShutdownAsync(absoluteDeadline, cancellationToken)
                )
            );
            var retry = false;
            try
            {
                var results = await closures.WaitAsync(cancellationToken).ConfigureAwait(false);
                retry = results.Any(static complete => !complete);
            }
            finally
            {
                // A callback failure does not cancel work submitted by its peers.
                if (!retry && !cancellationToken.IsCancellationRequested && _workerPool is { } pool)
                    await pool.DrainAsync().WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            return new ZLinkSpotDrainResult(!retry, 0, SourceTerminalized: true);
        }
        foreach (var spotNode in spotNodes)
        {
            ZLinkSpotDrainResult result;
            try
            {
                result = await spotNode
                    .TryDrainSpotsAsync(
                        relocate,
                        hostShutdown,
                        _relocationTargetSelection,
                        phase,
                        absoluteDeadline,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException error)
                when (cancellationToken.IsCancellationRequested)
            {
                cancellation ??= error;
                drained = false;
                terminalReason ??= ZLinkFrameworkRelocationReason.RelocationFailed;
                commitKnowledge = ZLinkRelocationCommitKnowledge.Unknown;
                sourceTerminalized = false;
                continue;
            }
            drained &= result.Completed;
            terminalReason ??= result.TerminalReason;
            committedUnitCount = checked(committedUnitCount + result.CommittedUnitCount);
            commitKnowledge = ZLinkRelocationDrainAggregation.CombineCommitKnowledge(
                commitKnowledge,
                result.CommitKnowledge,
                committedUnitCount
            );
            sourceTerminalized &= result.SourceTerminalized;
            authorityError |= result.AuthorityError;
            hasNonCancelUnknownCommit |= result.HasNonCancelUnknownCommit;
        }
        ZLinkRelocationDrainAggregation.ThrowIfCancellationOnly(
            cancellation,
            authorityError,
            committedUnitCount,
            hasNonCancelUnknownCommit
        );
        return new ZLinkSpotDrainResult(
            drained,
            committedUnitCount,
            terminalReason,
            commitKnowledge,
            sourceTerminalized,
            authorityError,
            hasNonCancelUnknownCommit
        );
    }

    internal async ValueTask<ZLinkRelocationWorkloadDrainResult> DrainRelocationWorkloadsAsync(
        ZLinkRelocationWorkloadDrainControl control
    )
    {
        using var discardTracking = _actorSessionManager.BeginRelocationDiscardTracking();
        return await new ZLinkRelocationWorkloadCoordinator(
            (phase, token) =>
                TryDrainSpotsAsync(
                    relocate: true,
                    hostShutdown: false,
                    phase,
                    control.AbsoluteDeadline,
                    token
                ),
            DrainActorsAsync
        )
            .DrainAsync(control)
            .ConfigureAwait(false);
    }

    internal async ValueTask<bool> QuiesceServingChannelsForDrainAsync(
        ZLinkLocationAutoConnectHost? autoConnect,
        CancellationToken cancellationToken
    )
    {
        var state = _state;
        if (state is null)
            return true;

        // Spec 28 §11 seals application admission first (step 1) and publishes the
        // Draining descriptor second (step 2), so a caller can still select this
        // node between the two. Zeroing the serving weight here narrows that
        // window and removes the node from peer load balancing before owner
        // cleanup can terminate the pipes, but it cannot close the window:
        // propagation is asynchronous. What closes it is caller-side
        // reselection on the `ShuttingDown` answer (spec 06 §13.1), in
        // ZLinkChannelRequestCall.
        var published = true;
        var spotNodes = AwaitStateLane(state.RunStateAsync(() => state.SpotNodes.ToArray()));
        foreach (var (name, spotNode) in spotNodes)
        {
            if (!Registration.SpotNodes.TryGetValue(name.Value, out var registration))
                continue;

            foreach (var membership in registration.ChannelMemberships)
            {
                // Client membership does not own a serving weight. Only a
                // RouteMesh Channel Server is removed from new selection
                // before drain seals application admission.
                if (membership.IsServer)
                    spotNode.Node.SetChannelWeight(membership.ChannelName, 0);
            }

            //  Spec 28 §11 step 2. Weight 0은 이 node를 선택에서 빼지만 peer가
            //  "왜"를 알지 못한다. Draining descriptor를 함께 게시해야 peer의
            //  status·monitoring이 draining을 관측하고 placement에서도 빠진다.
            spotNode.Node.PublishDraining();

            var meshName = registration.SpotMeshChannelName ?? registration.SpotNodeName;
            published &= await PublishWeightAsync(
                    autoConnect,
                    ZLinkLocationAutoConnectType.SpotMesh,
                    meshName,
                    ZLinkLocationRole.Spot,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }

        var clientServerServers = AwaitStateLane(
            state.RunStateAsync(() => state.ClientServerServerBundles.Values.ToArray())
        );
        foreach (var bundle in clientServerServers)
        {
            if (bundle.ClientServerServer is { } identity)
                await identity.MarkDrainingAsync().ConfigureAwait(false);
        }

        return published;
    }

    private static ValueTask<bool> PublishWeightAsync(
        ZLinkLocationAutoConnectHost? autoConnect,
        ZLinkLocationAutoConnectType type,
        string meshName,
        ZLinkLocationRole role,
        CancellationToken cancellationToken
    ) =>
        autoConnect is null
            ? ValueTask.FromResult(true)
            : autoConnect.SetLocalWeightAsync(type, meshName, role, 0, cancellationToken);

    //  Relocate도 이 node를 새 selection에서 빼야 한다. Shutdown 경로는
    //  QuiesceServingChannelsForDrainAsync가 weight 0과 함께 게시하지만,
    //  Relocate는 그 경로를 타지 않으므로 별도 진입점이 필요하다.
    internal void PublishDrainingToPeers()
    {
        var state = _state;
        if (state is null)
            return;
        var spotNodes = AwaitStateLane(state.RunStateAsync(() => state.SpotNodes.Values.ToArray()));
        foreach (var spotNode in spotNodes)
            spotNode.Node.PublishDraining();
    }

    internal void SealApplicationAdmissionsForDrain(
        CancellationToken cancellationToken,
        TimeSpan? replyDeadline = null
    )
    {
        if (_state is { } state && replyDeadline is { } deadline)
            _channels.LimitClientServerReplyDeadline(state, deadline);
        //  Shutdown claims the admission owner before taking the runtime lock.
        //  Relocation fence and shutdown therefore use the same drain-gate ->
        //  operation-gate order without allowing rollback to reopen shutdown.
        _drainAdmission.ClaimShutdown();
        _autoConnect?.WakeDiscoveryForShutdown();
        SealStreamSessionAdmissions(cancellationToken);
    }

    internal void SealApplicationAdmissionsForRelocation(CancellationToken cancellationToken)
    {
        _drainAdmission.ClaimRelocated();
        SealStreamSessionAdmissions(cancellationToken);
    }

    private void SealStreamSessionAdmissions(CancellationToken cancellationToken)
    {
        var streamNodes = AwaitStateLane(
            _stateLane.RunAsync(() =>
                _state?.StreamNodes.Values.ToArray() ?? Array.Empty<ZLinkStreamNodeRuntime>()
            )
        );
        foreach (var streamNode in streamNodes)
            AwaitStateLane(streamNode.SealSessionAdmissionAsync(cancellationToken));
    }

    internal bool TryReopenRetireAdmissionsAfterRollback()
    {
        var expectedGeneration = AwaitStateLane(
            _stateLane.RunAsync(() => _relocationFenceGeneration)
        );
        return expectedGeneration == 0
            ? false
            : TryReopenRetireAdmissionsAfterRollback(
                new ZLinkRelocationAdmissionFence(expectedGeneration)
            );
    }

    internal bool TryReopenRetireAdmissionsAfterRollback(
        ZLinkRelocationAdmissionFence expectedFence
    )
    {
        return _drainAdmission.TryReopenRelocationFence(() =>
        {
            return AwaitStateLane(
                _stateLane.RunAsync(() =>
                {
                    if (_relocationFenceGeneration != expectedFence.Generation)
                        return false;
                    if (!AwaitStateLane(_actorHandoffAdmissions.SnapshotDrainAsync()).IsSafe)
                        return false;
                    _relocationFenceGeneration = 0;
                    return true;
                })
            );
        });
    }

    internal async Task WaitForAcceptedOperationsForDrainAsync()
    {
        var operationsDrained = AwaitStateLane(
            _stateLane.RunAsync(() =>
                OperationsAreQuiescent
                    ? Task.CompletedTask
                    : (
                        _operationsAtZero ??= new TaskCompletionSource(
                            TaskCreationOptions.RunContinuationsAsynchronously
                        )
                    ).Task
            )
        );
        await operationsDrained.ConfigureAwait(false);
        if (_drainAdmission.IsTerminallySealed)
        {
            if (_state is { } currentState)
            {
                var clientServerServers = AwaitStateLane(
                    currentState.RunStateAsync(() =>
                        currentState.ClientServerServerBundles.Values.ToArray()
                    )
                );
                foreach (var bundle in clientServerServers)
                {
                    if (bundle.ClientServerServer is { } identity)
                        await identity.WaitForAcceptedWorkAsync().ConfigureAwait(false);
                    // A reply that waits for room is not final yet
                    // (client-server channel section 6, step 4).
                    if (bundle.ReplyGate.Replies is { } replies)
                        await replies.WhenEmpty().ConfigureAwait(false);
                }
            }
            await DrainAcceptedTargetAttemptsAsync(CancellationToken.None).ConfigureAwait(false);
            if (_state is { } state)
            {
                await state.WaitForDeferredActorJoinsAsync().ConfigureAwait(false);
                // Host relocation flow §14 step 3: requests this host already sent finish before
                // their clients close. This is the last wait, so nothing runs here after a
                // forced stop has ended them.
                var clientServerClients = AwaitStateLane(
                    state.RunStateAsync(() => state.ClientServerClientRuntimes.Values.ToArray())
                );
                foreach (var client in clientServerClients)
                    await client.WaitForSentRequestsAsync().ConfigureAwait(false);
                await SentMeshRequests.WaitAsync().ConfigureAwait(false);
            }
        }
    }

    internal async ValueTask DrainAcceptedTargetAttemptsAsync(CancellationToken cancellationToken)
    {
        var actorDrain = _standaloneActorRelocationRuntime
            .SealAndDrainTargetAttemptsAsync(CancellationToken.None)
            .AsTask();
        var spotDrain =
            _spotRetireTargetRuntime?.DrainTargetAttemptsAsync(ForceStopToken).AsTask()
            ?? Task.CompletedTask;
        await Task.WhenAll(actorDrain, spotDrain).ConfigureAwait(false);
    }

    internal ZLinkRuntimeOperationAdmissionSnapshot SnapshotOperationAdmissions()
    {
        return AwaitStateLane(
            _stateLane.RunAsync(() =>
                new ZLinkRuntimeOperationAdmissionSnapshot(
                    Volatile.Read(ref _operationEpoch),
                    Volatile.Read(ref _activeOperations)
                )
            )
        );
    }

    internal ZLinkRelocationAdmissionFence? CaptureRelocationAdmissionFence()
    {
        return AwaitStateLane(
            _stateLane.RunAsync<ZLinkRelocationAdmissionFence?>(() =>
            {
                return
                    _relocationFenceGeneration != 0
                    && _drainAdmission.DrainOwner == ZLinkDrainOwner.Relocation
                    ? new ZLinkRelocationAdmissionFence(_relocationFenceGeneration)
                    : null;
            })
        );
    }

    internal ZLinkRelocationRollbackLease? TryAcquireRelocationRollbackLease(
        ZLinkRelocationAdmissionFence expectedFence
    )
    {
        _drainAdmission.TryAcquireRelocationRollbackLease(
            () =>
            {
                return AwaitStateLane(
                    _stateLane.RunAsync(() =>
                    {
                        //  The drain gate requires no accepted new-owner admission
                        //  (actor join or relocation target staging); existing-owner
                        //  traffic keeps running under the fence (spec 30 §15) and
                        //  does not block rollback (§11, §13).
                        return _relocationFenceGeneration == expectedFence.Generation
                            && AwaitStateLane(_actorHandoffAdmissions.SnapshotDrainAsync()).IsSafe;
                    })
                );
            },
            out var lease
        );
        return lease;
    }

    internal bool TryReopenRetireAdmissionsAfterRollback(
        ZLinkRelocationAdmissionFence expectedFence,
        ZLinkRelocationRollbackLease lease
    )
    {
        return _drainAdmission.TryCompleteRelocationRollbackLease(
            lease,
            () =>
            {
                return AwaitStateLane(
                    _stateLane.RunAsync(() =>
                    {
                        if (
                            _relocationFenceGeneration != expectedFence.Generation
                            || !AwaitStateLane(_actorHandoffAdmissions.SnapshotDrainAsync()).IsSafe
                        )
                            return false;
                        _relocationFenceGeneration = 0;
                        return true;
                    })
                );
            }
        );
    }

    internal ValueTask<ZLinkRelocationAdmissionFence?> TryCommitRelocationAdmissionFenceAsync(
        ZLinkActorAdmissionSnapshot actorBaseline,
        ZLinkActorHandoffDrainSnapshot handoffBaseline,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        ZLinkRelocationAdmissionFence? fence = null;
        var committed = _drainAdmission.TryCommitRelocationAdmission(actorSnapshot =>
        {
            return AwaitStateLane(
                _stateLane.RunAsync(() =>
                {
                    var currentHandoff = AwaitStateLane(
                        _actorHandoffAdmissions.SnapshotDrainAsync()
                    );
                    if (
                        actorSnapshot.ActiveCount != 0
                        || actorSnapshot != actorBaseline
                        || currentHandoff != handoffBaseline
                        || !currentHandoff.IsSafe
                    )
                        return false;

                    if (!_drainAdmission.TrySealRelocationFence())
                        return false;
                    var generation = checked(++_nextRelocationFenceGeneration);
                    _relocationFenceGeneration = generation;
                    fence = new ZLinkRelocationAdmissionFence(generation);
                    return true;
                })
            );
        });
        if (!committed)
            return ValueTask.FromResult<ZLinkRelocationAdmissionFence?>(null);

        Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"relocation_admission_fence_committed active_actor_admissions={actorBaseline.ActiveCount}"
        );
        return ValueTask.FromResult(fence);
    }

    internal async Task WaitForShutdownActorHandoffsAsync(CancellationToken cancellationToken)
    {
        await _drainAdmission
            .WaitForAcceptedActorAdmissionsAsync(cancellationToken)
            .ConfigureAwait(false);
        var discardedHandoffs = await _actorHandoffAdmissions
            .DiscardUnclaimedForShutdownAsync()
            .ConfigureAwait(false);
        foreach (var handoffId in discardedHandoffs)
            ReleaseActorJoinPrewarm(handoffId);
        await _actorHandoffAdmissions
            .WaitUntilDrainSafeAsync(cancellationToken)
            .ConfigureAwait(false);
    }

    internal async Task WaitForAcceptedActorHandoffsAsync(CancellationToken cancellationToken)
    {
        await _drainAdmission
            .WaitForAcceptedActorAdmissionsAsync(cancellationToken)
            .ConfigureAwait(false);
        await _actorHandoffAdmissions
            .WaitUntilDrainSafeAsync(cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Actors activated on the named MeshNode in this process (runtime monitoring §5).
    /// Host-wide drain remainder counts stay in <see cref="GetDrainRemainderCounts"/>.
    /// </summary>
    internal int GetActiveActorCount(string meshName) =>
        _actorSessionManager.CountActiveActors(meshName);

    /// <summary>
    /// Location runtime §5: the host's single new-work decision (local admission deadline and
    /// host execution combination). A host without a Location Store has no such block.
    /// </summary>
    internal bool IsOwnerAdmissionOpen =>
        _locationRuntime is null || _locationRuntime.IsOwnerAdmissionOpen;

    internal ZLinkLocationRuntime? LocationRuntime => _locationRuntime;

    internal long CurrentLocationExecutionTerm => _locationRuntime?.CurrentTerm ?? 0;

    internal long CurrentLocationAttemptNumber => _locationRuntime?.CurrentAttemptNumber ?? 0;

    internal ZLinkObjectExecutionStatus CheckLocationExecutionTerm(long term) =>
        _locationRuntime?.CheckExecutionTerm(term) ?? ZLinkObjectExecutionStatus.Allowed;

    private void WireExecutionRightToMeshNodes(ZLinkFrameworkComponentState state)
    {
        if (_locationRuntime is not { } locations)
            return;
        var executionRight = locations.ExecutionRight;
        foreach (var spotNode in state.SpotNodes.Values)
            if (
                spotNode.Node
                is Zlink.Framework.Runtime.Backend.DotNet.Wrappers.ZLinkBackendSpotNodeWrapper wrapper
            )
            {
                var meshNode = wrapper.NativeNode;
                meshNode.PeerReadyCallback = executionRight.PeerReady;
                meshNode.PeerClosedCallback = executionRight.PeerClosed;
                meshNode.ReadDirectStoreNews = () => executionRight.DirectNews;
                meshNode.ReadPendingProbeConfirmation = () => executionRight.PendingConfirmation;
                meshNode.ProbeAcknowledgedCallback = executionRight.ProbeAcknowledged;
            }
    }

    private void OnLocationExecutionOpened()
    {
        if (Volatile.Read(ref _lifecyclePhase) != (int)ZLinkRuntimeLifecyclePhase.Running)
            return;
        if (Volatile.Read(ref _state) is { } state)
            StartStreamNodes(state, reportFailures: true);
    }

    private void StartStreamNodes(ZLinkFrameworkComponentState state, bool reportFailures = false)
    {
        // Serialize delayed STREAM startup with shutdown/relocated sealing on the existing
        // drain admission owner so StopAsync does not wait on a start callback holding _gate.
        foreach (var streamNode in state.StreamNodes.Values)
        {
            try
            {
                if (
                    !_drainAdmission.TryRunIfNotTerminallySealed(
                        () =>
                            Volatile.Read(ref _lifecyclePhase)
                                == (int)ZLinkRuntimeLifecyclePhase.Running
                            && ReferenceEquals(state, Volatile.Read(ref _state)),
                        streamNode.Start
                    )
                )
                    return;
            }
            catch (Exception error) when (reportFailures)
            {
                ErrorSink.ReportRuntimeTaskException($"stream-start:{streamNode.NodeName}", error);
            }
        }
    }

    private void SignalLocationProbeConfirmation()
    {
        if (_state is not { } state)
            return;
        // Dispatch off the execution-right notification stack so peer admission
        // holding one MeshNode's _socketGate cannot synchronously acquire another's.
        using (ExecutionContext.SuppressFlow())
        {
            ThreadPool.UnsafeQueueUserWorkItem(
                static nodes =>
                {
                    foreach (var spotNode in nodes.SpotNodes.Values)
                        if (
                            spotNode.Node
                            is Zlink.Framework.Runtime.Backend.DotNet.Wrappers.ZLinkBackendSpotNodeWrapper wrapper
                        )
                            wrapper.NativeNode.SignalProbeConfirmation();
                },
                state,
                preferLocal: false
            );
        }
    }

    internal bool ExpiredAtReopening(TimeSpan deadline) =>
        _locationRuntime?.ExpiredAtReopening(deadline, Registration.TimeProvider) == true;

    internal ZLinkObjectExecutionStatus GetLocationExecutionStatus(object execution) =>
        _locationRuntime?.GetExecutionStatus(execution) ?? ZLinkObjectExecutionStatus.Allowed;

    private IReadOnlySet<object> SnapshotLocationExecutions()
    {
        var executions = new HashSet<object>(_actorSessionManager.SnapshotStates());
        if (_state is { } state)
            foreach (var node in state.SpotNodes.Values)
            {
                foreach (var spot in node.Spots)
                    executions.Add(spot);
            }
        return executions;
    }

    private void OnLocationOwnerLeaseRenewed(ZLinkOwnerLeaseRenewal _) =>
        _standaloneActorRelocationRuntime.SchedulePublishedTargetsReconciliation();

    private void ResumeLocationExecution(object execution)
    {
        // Wake the queues that held work while the gate was paused. A member Actor's gate
        // also depends on its parent Spot, so the Spot's members are woken with it, wherever
        // their work waits.
        if (execution is ZLinkActorRuntimeState actor)
            actor.NotifyExecutionStatusChanged();
        else if (execution is ZLinkSpotActivation spot)
        {
            spot._serial.SchedulePendingApplications();
            foreach (var member in _actorSessionManager.SnapshotStates())
                if (ReferenceEquals(member.Activation, spot))
                    member.NotifyExecutionStatusChanged();
        }
    }

    private SpotDiscardScope? _spotDiscardScope;

    internal sealed class SpotDiscardScope(ZLinkFrameworkRuntime runtime) : IDisposable
    {
        private readonly ZLinkLocationOwnerToken? _owner =
            runtime.LocationRuntime?.TryGetLiveOwnerToken(out var owner) == true ? owner : null;
        private int _discarded;

        internal void Record() => Volatile.Write(ref _discarded, 1);

        internal bool HasDiscard => Volatile.Read(ref _discarded) != 0;

        internal bool LeaseLost =>
            runtime.LocationRuntime is { } locations
            && (
                _owner is { } expected
                    ? !locations.IsOwnerLeaseValid(expected)
                    : !locations.HasOwnerLease
            );

        public void Dispose() =>
            Interlocked.CompareExchange(ref runtime._spotDiscardScope, null, this);
    }

    internal SpotDiscardScope BeginSpotDiscardTracking()
    {
        var scope = new SpotDiscardScope(this);
        Volatile.Write(ref _spotDiscardScope, scope);
        return scope;
    }

    private void DiscardLocationExecutions(IReadOnlySet<object> executions)
    {
        // Publish terminal execution fences before handing resource cleanup to
        // the lifecycle owner. Neither fence enters an object's state lane.
        foreach (var execution in executions)
            if (execution is ZLinkActorRuntimeState actor)
            {
                actor.MarkDiscardedByExecutionRightLoss();
                actor.FenceRuntimeGeneration();
            }
            else if (execution is ZLinkSpotActivation spot)
            {
                if (
                    Volatile.Read(ref _spotDiscardScope) is { } tracking
                    && !spot.HasCommittedClose
                    && !spot._serial.IsRelocated
                )
                    tracking.Record();
                spot.FenceLocationExecution();
            }
    }

    internal IDisposable? BeginLocalDiscard(ZLinkAuthorityKey key) =>
        _locationRuntime?.BeginLocalDiscard(key);

    internal ValueTask AwaitLocalDiscardAsync(
        ZLinkAuthorityKey key,
        CancellationToken cancellationToken = default
    ) =>
        _locationRuntime is { } locations
            ? locations.AwaitLocalDiscardAsync(key, cancellationToken)
            : ValueTask.CompletedTask;

    internal ValueTask MarkLocalDetachedAsync(object execution, Exception? failure = null) =>
        _locationRuntime is { } locations
            ? locations.MarkLocalDetachedAsync(execution, failure)
            : ValueTask.CompletedTask;

    internal ValueTask DiscardLocationExecutionAsync(object execution) =>
        _locationRuntime is { } locations
            ? locations.DiscardExecutionsAndWaitAsync(new HashSet<object> { execution })
        : execution is ZLinkActorRuntimeState actor
            ? _actorSessionManager.DiscardLocationExecutionAsync(actor)
        : DiscardLocationExecutionsAsync(new HashSet<object> { execution });

    private async ValueTask DiscardLocationExecutionsAsync(IReadOnlySet<object> executions)
    {
        var generationShutdown = _state?.TaskRunner.ShutdownToken ?? CancellationToken.None;
        foreach (var spot in executions.OfType<ZLinkSpotActivation>())
        {
            await _actorHandoffAdmissions
                .DiscardLocationSpotAsync(spot.SpotId)
                .ConfigureAwait(false);
            await _standaloneActorRelocationRuntime
                .DiscardLocationSpotAsync(spot)
                .ConfigureAwait(false);
            // Target abort rollback clears Committing; the first pass skips entries
            // while that flag is set, so discard again after relocation cleanup.
            await _actorHandoffAdmissions
                .DiscardLocationSpotAsync(spot.SpotId)
                .ConfigureAwait(false);
        }
        var discarded = new HashSet<object>(executions);
        foreach (
            var member in await _actorSessionManager.SnapshotStatesAsync().ConfigureAwait(false)
        )
            if (member.Activation is { } parent && executions.Contains(parent))
                discarded.Add(member);
        var actors = discarded.OfType<ZLinkActorRuntimeState>().ToArray();
        var independent = actors
            .Where(actor => actor.Activation is null || !discarded.Contains(actor.Activation))
            .ToArray();
        var completions = new List<Task>();
        foreach (var spot in discarded.OfType<ZLinkSpotActivation>())
        {
            var membersDetached = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            async ValueTask DiscardMembers()
            {
                Task[]? memberTasks = null;
                Exception? detachFailure = null;
                try
                {
                    var members = (
                        await _actorSessionManager.SnapshotStatesAsync().ConfigureAwait(false)
                    )
                        .Where(actor => ReferenceEquals(actor.Activation, spot))
                        .ToArray();
                    if (_locationRuntime is { } locations)
                        await locations
                            .CaptureDiscardedMembersAsync(spot, members.Cast<object>().ToHashSet())
                            .ConfigureAwait(false);
                    var memberDetachSignals = new Task[members.Length];
                    memberTasks = new Task[members.Length];
                    for (var i = 0; i < members.Length; i++)
                    {
                        var member = members[i];
                        var detached = new TaskCompletionSource(
                            TaskCreationOptions.RunContinuationsAsynchronously
                        );
                        memberDetachSignals[i] = detached.Task;
                        memberTasks[i] = _actorSessionManager
                            .DiscardLocationExecutionAsync(
                                member,
                                error =>
                                {
                                    if (error is null)
                                        detached.TrySetResult();
                                    else
                                        detached.TrySetException(error);
                                }
                            )
                            .AsTask();
                    }
                    await Task.WhenAll(memberDetachSignals).ConfigureAwait(false);
                }
                catch (Exception error)
                {
                    detachFailure = error;
                }
                if (detachFailure is null)
                    membersDetached.TrySetResult();
                else if (membersDetached.TrySetException(detachFailure))
                    _ = membersDetached.Task.Exception;
                if (memberTasks is not null)
                {
                    try
                    {
                        await Task.WhenAll(memberTasks).ConfigureAwait(false);
                    }
                    catch (Exception memberError)
                    {
                        if (detachFailure is null || ReferenceEquals(detachFailure, memberError))
                            throw;
                        throw new AggregateException(detachFailure, memberError);
                    }
                }
                if (detachFailure is not null)
                    System
                        .Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(detachFailure)
                        .Throw();
            }
            var node = _state?.SpotNodes.GetValueOrDefault(
                ZLinkSpotNodeName.FromBoundary(spot.SpotNodeName, nameof(spot.SpotNodeName))
            );
            completions.Add(
                (
                    node is null
                        ? spot.DiscardLocationExecutionAsync(DiscardMembers, generationShutdown)
                        : node.DiscardLocationExecutionAsync(
                            spot,
                            DiscardMembers,
                            generationShutdown,
                            membersDetached.Task
                        )
                ).AsTask()
            );
        }
        foreach (var actor in independent)
            completions.Add(_actorSessionManager.DiscardLocationExecutionAsync(actor).AsTask());
        await Task.WhenAll(completions).ConfigureAwait(false);
    }

    internal void ForgetDiscardedActorMembership(
        IZLinkActor actor,
        ZLinkSpotActivation? parent,
        RoutingId nodeRid
    )
    {
        parent?.ForgetDiscardedActorMembership(actor);
        if (_state is { } state)
            foreach (var node in state.SpotNodes.Values)
                if (node.Node.RoutingId == nodeRid)
                    node.EntrySpotActivation?.ForgetDiscardedActorMembership(actor);
    }

    internal ZLinkDrainRemainderCounts GetDrainRemainderCounts()
    {
        var actors = _actorSessionManager
            .SnapshotStates()
            .Count(static actor => actor.Actor is not null);
        var state = _state;
        var (spots, sessions) = state is null
            ? (0, 0)
            : AwaitStateLane(
                state.RunStateAsync(() =>
                    (
                        state.SpotNodes.Values.Sum(static node => node.Spots.Count),
                        state.StreamNodes.Values.Sum(static node => node.SessionCount)
                    )
                )
            );
        var requests = AwaitStateLane(
            _stateLane.RunAsync(() => Volatile.Read(ref _activeRequests))
        );
        return new ZLinkDrainRemainderCounts(actors, spots, requests, sessions);
    }

    internal async ValueTask<
        IReadOnlyList<ZLinkUnfinishedOperation>
    > SnapshotUnfinishedOperationsAsync()
    {
        var unfinished = new List<ZLinkUnfinishedOperation>();
        using var timer = new CancellationTokenSource();
        var deadline = Task.Delay(OwnerSnapshotTimeout, timer.Token);
        try
        {
            var actorTask = StartSnapshot(_actorSessionManager.SnapshotStatesAsync());
            var requestTask = StartSnapshot(
                _stateLane.RunAsync(() => Volatile.Read(ref _activeRequests))
            );
            var state = _state;
            if (state is not null)
            {
                var nodes = await SnapshotOwnerAsync(
                        StartSnapshot(
                            state.RunStateAsync(() =>
                                (
                                    state.SpotNodes.Values.ToArray(),
                                    state.StreamNodes.Values.ToArray()
                                )
                            )
                        ),
                        (
                            Array.Empty<ZLinkSpotNodeRuntime>(),
                            Array.Empty<ZLinkStreamNodeRuntime>()
                        ),
                        "runtime-state-lane"
                    )
                    .ConfigureAwait(false);
                var catalogs = nodes
                    .Item1.Select(node =>
                        (
                            node.Name,
                            Snapshot: StartSnapshot(node.Catalog.SnapshotPendingCloseNamesAsync())
                        )
                    )
                    .ToArray();
                var streams = nodes
                    .Item2.Select(node =>
                        (
                            node.NodeName,
                            Snapshot: StartSnapshot(node.SnapshotPendingSessionsAsync())
                        )
                    )
                    .ToArray();
                foreach (var (name, snapshot) in catalogs)
                {
                    var closeNames = await SnapshotOwnerAsync(
                            snapshot,
                            Array.Empty<string>(),
                            $"spot-node-catalog:{name}"
                        )
                        .ConfigureAwait(false);
                    foreach (var spot in closeNames)
                        unfinished.Add(new($"close-transaction:{spot}", "spot-node-catalog"));
                }

                foreach (var (name, snapshot) in streams)
                {
                    var owner = $"stream-node:{name}";
                    var pending = await SnapshotOwnerAsync(
                            snapshot,
                            (TotalCount: 0, SampleIds: Array.Empty<string>()),
                            owner
                        )
                        .ConfigureAwait(false);
                    foreach (var sessionId in pending.SampleIds)
                        unfinished.Add(new($"stream-session:{sessionId}", owner));
                    if (pending.TotalCount > pending.SampleIds.Length)
                        unfinished.Add(
                            new(
                                $"stream-session-overflow count={pending.TotalCount - pending.SampleIds.Length}",
                                owner
                            )
                        );
                }
            }

            var actors = await SnapshotOwnerAsync(
                    actorTask,
                    Array.Empty<ZLinkActorRuntimeState>(),
                    "actor-session-manager"
                )
                .ConfigureAwait(false);
            foreach (var actor in actors)
            {
                var pending = actor.PendingLifecycleCount;
                if (pending != 0)
                    unfinished.Add(
                        new($"actor-lifecycle-barrier count={pending}", $"actor:{actor.ActorId}")
                    );
            }

            var activeRequests = await SnapshotOwnerAsync(
                    requestTask,
                    0,
                    "state-lane:active-requests"
                )
                .ConfigureAwait(false);
            if (activeRequests != 0)
                unfinished.Add(new($"pending-request count={activeRequests}", "framework-runtime"));

            var relocationUnits = _shutdownTracking.PendingCount;
            if (relocationUnits != 0)
                unfinished.Add(
                    new($"relocation-unit count={relocationUnits}", "framework-runtime")
                );
            foreach (var attempt in _standaloneActorRelocationRuntime.SnapshotPendingAttemptNames())
                unfinished.Add(new($"relocation-attempt:{attempt}", "standalone-actor-relocation"));

            return unfinished;
        }
        finally
        {
            timer.Cancel();
        }

        static Task<T> StartSnapshot<T>(ValueTask<T> snapshot)
        {
            var task = snapshot.AsTask();
            _ = task.ContinueWith(
                static failed =>
                {
                    _ = failed.Exception;
                },
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted
                    | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default
            );
            return task;
        }

        async ValueTask<T> SnapshotOwnerAsync<T>(Task<T> task, T timeoutValue, string owner)
        {
            if (!task.IsCompleted)
                await Task.WhenAny(task, deadline).ConfigureAwait(false);
            if (task.IsCompleted)
                return await task.ConfigureAwait(false);

            unfinished.Add(new("owner snapshot pending", owner));
            return timeoutValue;
        }
    }

    internal void TraceUnfinishedDrain(string message)
    {
        if (!Flow.DispatchErrorsEnabled)
            return;
        Flow.TraceDispatchError(
            new ZLinkDispatchFailure(
                ZLinkDispatchErrorSurface.Node,
                ZLinkDispatchMessageKind.Control,
                ZLinkDispatchErrorReason.Shutdown,
                ZLinkDispatchErrorAction.Drop,
                null,
                Exception: new InvalidOperationException(message)
            )
        );
    }

    internal object ExecutionOwner
    {
        get
        {
            var current = Volatile.Read(ref _executionScope);
            if (current is not null)
                return current;
            var created = new ZLinkRuntimeExecutionScope();
            return Interlocked.CompareExchange(ref _executionScope, created, null) ?? created;
        }
    }

    // Blocking compatibility surface. A framework execution context uses
    // AdmitOperationAsync and enters the admission in its own frame.
    internal ZLinkRuntimeOperationLease EnterOperation(
        bool countAsRequest = false,
        bool boundExecution = false
    ) => AwaitStateLane(AdmitOperationAsync(countAsRequest, boundExecution)).Enter();

    private TaskCompletionSource _relocationWorkChanged = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );

    internal Task RelocationWorkChanged => Volatile.Read(ref _relocationWorkChanged).Task;

    internal void NotifyRelocationWorkChanged()
    {
        var current = Interlocked.Exchange(
            ref _relocationWorkChanged,
            new(TaskCreationOptions.RunContinuationsAsynchronously)
        );
        current.TrySetResult();
    }

    /// <summary>
    /// Decides operation admission on the runtime state lane. The caller enters the result in
    /// its own frame: an async method cannot publish the ambient lease to its caller.
    /// </summary>
    internal ValueTask<ZLinkRuntimeOperationAdmission> AdmitOperationAsync(
        bool countAsRequest = false,
        bool boundExecution = false,
        bool allowDuringRelocation = false
    )
    {
        if (
            AmbientOperation.Value is { IsActive: true } current
            && ReferenceEquals(current.Runtime, this)
        )
        {
            EnsureAmbientOperationCurrent(current);
            var executionStatus = boundExecution
                ? _locationRuntime?.GetExecutionStatus(null) ?? ZLinkObjectExecutionStatus.Allowed
                : ZLinkObjectExecutionStatus.Allowed;
            if (executionStatus == ZLinkObjectExecutionStatus.Paused)
                return ValueTask.FromResult(ZLinkRuntimeOperationAdmission.Refused);
            if (
                !(
                    boundExecution
                        ? executionStatus == ZLinkObjectExecutionStatus.Allowed
                        : IsOwnerAdmissionOpen
                )
            )
                throw _locationRuntime!.OwnerAdmissionClosed();
            return countAsRequest
                ? AdmitNestedRequestAsync()
                : ValueTask.FromResult(default(ZLinkRuntimeOperationAdmission));
        }

        return AdmitUnnestedOperationAsync(countAsRequest, boundExecution, allowDuringRelocation);
    }

    private ValueTask<ZLinkRuntimeOperationAdmission> AdmitNestedRequestAsync()
    {
        Interlocked.Increment(ref _activeRequests);
        return ValueTask.FromResult(
            new ZLinkRuntimeOperationAdmission(this, null, countsRequest: true)
        );
    }

    private ZLinkRuntimeOperationAdmission? RefuseClosedApplicationAdmission(
        bool allowDuringRelocation = false
    ) =>
        _drainAdmission.IsSealed
        && (!allowDuringRelocation || _drainAdmission.DrainOwner == ZLinkDrainOwner.Shutdown)
            ? ZLinkRuntimeOperationAdmission.Refused
            : null;

    internal void EnsureChannelOperationAdmitted()
    {
        if (
            AmbientOperation.Value is { IsActive: true } current
            && ReferenceEquals(current.Runtime, this)
        )
        {
            EnsureAmbientOperationCurrent(current);
            return;
        }
        if (ZLinkApplicationJobQueueInvocation.IsActive)
            return;
        RefuseClosedApplicationAdmission()?.Enter();
    }

    private async ValueTask<ZLinkRuntimeOperationAdmission> AdmitUnnestedOperationAsync(
        bool countAsRequest,
        bool boundExecution,
        bool allowDuringRelocation
    )
    {
        var admitted = await _stateLane
            .RunAsync(() =>
            {
                //  New host work: any drain-gate seal (relocation fence or
                //  shutdown) refuses it unless the caller closes an existing object during relocation.
                if (RefuseClosedApplicationAdmission(allowDuringRelocation) is not null)
                    return null;
                var phase = (ZLinkRuntimeLifecyclePhase)Volatile.Read(ref _lifecyclePhase);
                if (phase != ZLinkRuntimeLifecyclePhase.Running || _state is null)
                    return AdmitOperationOnLane(countAsRequest, ownerAdmissionOpen: null);
                var executionStatus = boundExecution
                    ? _locationRuntime?.GetExecutionStatus(null)
                        ?? ZLinkObjectExecutionStatus.Allowed
                    : ZLinkObjectExecutionStatus.Allowed;
                if (executionStatus == ZLinkObjectExecutionStatus.Paused)
                    return null;
                return AdmitOperationOnLane(
                    countAsRequest,
                    boundExecution
                        ? executionStatus == ZLinkObjectExecutionStatus.Allowed
                        : IsOwnerAdmissionOpen
                );
            })
            .ConfigureAwait(false);
        return admitted is null
            ? ZLinkRuntimeOperationAdmission.Refused
            : new ZLinkRuntimeOperationAdmission(this, admitted, countAsRequest);
    }

    internal readonly struct ZLinkRuntimeOperationAdmission(
        ZLinkFrameworkRuntime? runtime,
        ZLinkFrameworkComponentState? state,
        bool countsRequest,
        bool refused = false,
        bool inbound = false
    )
    {
        internal static readonly ZLinkRuntimeOperationAdmission Refused = new(
            null,
            null,
            false,
            refused: true
        );

        /// <summary>Attaches the admitted lease as the caller's ambient operation.</summary>
        internal ZLinkRuntimeOperationLease Enter()
        {
            if (refused)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ShuttingDown,
                    "ZLink framework runtime is not accepting operations (application admission is sealed)."
                )
                {
                    Origin = ZLinkErrorOrigin.Framework,
                };
            return runtime is null ? ZLinkRuntimeOperationLease.None
                : state is null ? new ZLinkRuntimeOperationLease(runtime, countsRequest)
                : runtime.AttachOperation(state, countsRequest, inbound);
        }

        internal ZLinkInboundOperationAdmission EnterInbound() =>
            refused
                ? new ZLinkInboundOperationAdmission(false, ZLinkRuntimeOperationLease.None)
                : new ZLinkInboundOperationAdmission(true, Enter());
    }

    /// <summary>
    /// Entry for an operational read. Spec 28 §13 has individual blockers and
    /// relocation state checked through bounded diagnostic queries, so a
    /// location lookup still has to answer once the host stopped accepting
    /// work; the sibling reads on the operational surface take no gate at all.
    /// The lease still counts, so shutdown waits for a read in flight, and a
    /// runtime past Running still refuses.
    /// </summary>
    internal ZLinkRuntimeOperationLease EnterOperationalRead()
    {
        if (
            AmbientOperation.Value is { IsActive: true } current
            && ReferenceEquals(current.Runtime, this)
        )
        {
            EnsureAmbientOperationCurrent(current);
            return ZLinkRuntimeOperationLease.None;
        }

        ZLinkFrameworkComponentState admitted;
        admitted = AwaitStateLane(_stateLane.RunAsync(() => AdmitOperationOnLane(false)));

        return AttachOperation(admitted, countAsRequest: false);
    }

    internal ZLinkRuntimeOperationLease RetainOperationForBackgroundWork()
    {
        if (
            AmbientOperation.Value is not { IsActive: true } current
            || !ReferenceEquals(current.Runtime, this)
        )
            throw new InvalidOperationException(
                "Background work can retain only the current runtime operation."
            );
        EnsureAmbientOperationCurrent(current);

        CountOperation(countAsRequest: false);
        return new ZLinkRuntimeOperationLease(this, countsOperation: true, countsRequest: false);
    }

    /// <summary>
    /// <paramref name="ownsObjectWork"/>: false for dispatch that only invokes
    /// a registered handler - channel, node route and fanout records. Spec 21
    /// §4 blocks an expired owner from descriptor publishing, Actor, Spot and
    /// Instance message and timer starts, factory and restore commits, and
    /// relocation state, because "만료된 owner 자격으로 새 Store 변경을 만들지
    /// 않는다". Handler invocation makes no Store change, so a Location Store
    /// outage must not turn it away.
    /// Inbound reaches an owner this host already holds. Host relocation §15
    /// keeps its payload and timers running under the relocation fence until
    /// the unit seal, which then holds them (§12); only the shutdown seal
    /// refuses it. New-owner admission (join, relocation target staging) is
    /// the drain gate's actor admission, closed by any drain.
    /// </summary>
    internal ZLinkInboundOperationAdmission TryEnterInboundOperation(
        bool countAsRequest,
        bool ownsObjectWork = true
    ) =>
        AwaitStateLane(TryAdmitInboundOperationAsync(countAsRequest, ownsObjectWork))
            .EnterInbound();

    /// <summary>
    /// Decides inbound admission in the caller's turn. The caller enters the result in its
    /// own frame (<see cref="ZLinkRuntimeOperationAdmission.EnterInbound"/>).
    /// </summary>
    internal ValueTask<ZLinkRuntimeOperationAdmission> TryAdmitInboundOperationAsync(
        bool countAsRequest,
        bool ownsObjectWork = true
    )
    {
        if (
            AmbientOperation.Value is { IsActive: true } current
            && ReferenceEquals(current.Runtime, this)
        )
        {
            if (!IsAmbientOperationCurrent(current))
                return ValueTask.FromResult(ZLinkRuntimeOperationAdmission.Refused);
            return countAsRequest
                ? AdmitNestedRequestAsync()
                : ValueTask.FromResult(default(ZLinkRuntimeOperationAdmission));
        }

        return ValueTask.FromResult(AdmitUnnestedInboundOperation(countAsRequest, ownsObjectWork));
    }

    private ZLinkRuntimeOperationAdmission AdmitUnnestedInboundOperation(
        bool countAsRequest,
        bool ownsObjectWork
    )
    {
        var ownerAdmissionOpen =
            !ownsObjectWork || (_locationRuntime?.IsBoundExecutionOpen ?? true);
        // A closed owner cannot admit work, so it need not reserve shutdown lifetime.
        // Only a successful admission changes the relocation baseline's operation epoch.
        if (!ownerAdmissionOpen)
            return ZLinkRuntimeOperationAdmission.Refused;

        // Dekker ordering: reserve with a full fence before reading the seal; shutdown
        // publishes its seal with a full fence before reading reservations and active.
        var transferred = false;
        Interlocked.Increment(ref _inboundReservations);
        try
        {
            ZLinkStateLane.ObserveWork("inbound-reserved");
            var phase = (ZLinkRuntimeLifecyclePhase)Volatile.Read(ref _lifecyclePhase);
            if (_drainAdmission.IsTerminallySealed || phase == ZLinkRuntimeLifecyclePhase.Stopping)
                return ZLinkRuntimeOperationAdmission.Refused;
            // Before native startup no transport can deliver a record. A neutral lease
            // keeps dispatcher construction independent from startup without an operation.
            if (phase != ZLinkRuntimeLifecyclePhase.Running)
                return default;

            var state = Volatile.Read(ref _state);
            Debug.Assert(state is not null, "A running runtime must publish its component state.");
            CountOperation(countAsRequest);
            ZLinkStateLane.ObserveWork("inbound-operation-counted");
            // The inbound lease owns the reservation through reply submission.
            // An external API call only owns an operation, never this reservation.
            transferred = true;
            return new ZLinkRuntimeOperationAdmission(this, state, countAsRequest, inbound: true);
        }
        finally
        {
            if (
                !transferred
                && Interlocked.Decrement(ref _inboundReservations) == 0
                && (Volatile.Read(ref _inboundDrained) is not null || OperationsAreQuiescent)
            )
                _stateLane.TryPost(
                    static runtime => runtime.SignalOperationQuiescenceOnLane(),
                    this
                );
        }
    }

    internal async ValueTask ExecuteOperationAsync(
        Func<ValueTask> operation,
        bool boundExecution = false
    )
    {
        using var lease = (
            await AdmitOperationAsync(boundExecution: boundExecution).ConfigureAwait(false)
        ).Enter();
        await operation().ConfigureAwait(false);
    }

    internal async ValueTask<T> ExecuteOperationAsync<T>(
        Func<ValueTask<T>> operation,
        bool boundExecution = false
    )
    {
        using var lease = (
            await AdmitOperationAsync(boundExecution: boundExecution).ConfigureAwait(false)
        ).Enter();
        return await operation().ConfigureAwait(false);
    }

    internal T ExecuteOperation<T>(Func<T> operation)
    {
        using var lease = EnterOperation();
        return operation();
    }

    internal ZLinkWorkerPool WorkerPool
    {
        get
        {
            if (!IsStarted)
                throw new InvalidOperationException("ZLink framework runtime is not running.");
            return AwaitStateLane(
                _stateLane.RunAsync(() =>
                {
                    if (!IsStarted || _state is null)
                        throw new InvalidOperationException(
                            "ZLink framework runtime is not running."
                        );
                    return _workerPool ??= Registration.WorkerOptions.CreatePool(ErrorSink);
                })
            );
        }
    }

    // Logical Multicast admission is isolated from handler and activation work.
    // A remote target can remain unavailable after a node failure; that state
    // must not consume the worker capacity used by the rest of the runtime.
    internal ZLinkWorkerPool LogicalMulticastWorkerPool
    {
        get
        {
            if (!IsStarted)
                throw new InvalidOperationException("ZLink framework runtime is not running.");
            return AwaitStateLane(
                _stateLane.RunAsync(() =>
                {
                    if (!IsStarted || _state is null)
                        throw new InvalidOperationException(
                            "ZLink framework runtime is not running."
                        );
                    return _logicalMulticastWorkerPool ??= Registration.WorkerOptions.CreatePool(
                        ErrorSink
                    );
                })
            );
        }
    }

    internal IZLinkRouteClient RouteClient => Services.GetRequiredService<IZLinkRouteClient>();

    internal ZLinkSpotNodeRuntime GetSpotNodeRuntime(string meshName, RoutingId nodeRid)
    {
        var state =
            _state ?? throw new InvalidOperationException("The framework runtime is not started.");
        return state.FindSpotNodeByRoutingId(meshName, nodeRid)
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"MeshNode '{meshName}'/'{nodeRid}' is not hosted by this runtime."
            );
    }

    internal ZLinkSpotNodeRuntime? TryGetSpotNodeRuntime(string meshName, RoutingId nodeRid)
    {
        var state = _state;
        return state?.FindSpotNodeByRoutingId(meshName, nodeRid);
    }

    public bool IsStarted =>
        Volatile.Read(ref _lifecyclePhase) == (int)ZLinkRuntimeLifecyclePhase.Running;

    internal ZLinkPlacementCapacity? ConfirmedCapacity(
        ZLinkMeshNodeDescriptorKey key,
        ZLinkPlacementCapacity limits
    ) =>
        (_locationRuntime?.Store as ZLinkProviderLocationRepository)?.ConfirmedCapacity(
            key,
            limits
        );

    internal bool IsBoundSessionShutdownRequested =>
        Volatile.Read(ref _lifecyclePhase) == (int)ZLinkRuntimeLifecyclePhase.Stopping
        || _state?.BoundSessionStopTokenSource.IsCancellationRequested == true;

    internal CancellationToken BoundSessionShutdownToken =>
        _state?.BoundSessionStopTokenSource.Token ?? new CancellationToken(canceled: true);

    internal CancellationToken ShutdownToken =>
        _state?.StopTokenSource.Token ?? new CancellationToken(canceled: true);

    internal CancellationToken OutboundDrainingToken => _drainAdmission.OutboundDrainingToken;

    internal void RequireStartedForCall() => _ = GetOrStartState();

    internal CancellationToken GetSendCancellationToken()
    {
        var token = GetOrStartState().StopTokenSource.Token;
        if (token.IsCancellationRequested)
            ZLinkOneWaySubmitOutcome.EnsureAccepted(
                new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown),
                "Route send"
            );
        return token;
    }

    internal CancellationToken OutboundStopToken =>
        _state?.OutboundStop ?? new CancellationToken(canceled: true);

    internal CancellationToken ForceStopToken =>
        _state?.ForceStopTokenSource.Token ?? new CancellationToken(canceled: true);

    internal CancellationToken? ShutdownDeadlineToken =>
        Registration.Locations.ShutdownDeadline.Token;

    internal ZLinkSpotClosingDeadline? ShutdownClosingDeadline =>
        Registration.Locations.ShutdownClosingDeadline;

    internal CancellationTokenSource CreateSourceStopDeadline(
        CancellationToken stopping = default
    ) =>
        CancellationTokenSource.CreateLinkedTokenSource(
            Registration.Locations.ShutdownDeadline.Token,
            ForceStopToken,
            stopping
        );

    internal void RunDetached(string name, Func<CancellationToken, ValueTask> callback)
    {
        _ = TryRunDetached(name, callback);
    }

    internal bool TryRunDetached(
        string name,
        Func<CancellationToken, ValueTask> callback,
        object? tag = null
    )
    {
        var state =
            AmbientOperation.Value is { IsActive: true } operation
            && ReferenceEquals(operation.Runtime, this)
                ? operation.State
            : Volatile.Read(ref _executionScope) is { } executionScope
            && ZLinkRuntimeTaskRunner.IsCurrentExecutionFor(executionScope)
                ? _state
            : IsStarted ? _state
            : null;
        return state is not null && state.TaskRunner.TryRunDetached(name, callback, tag);
    }

    /// <summary>
    /// Follows a Ready commit of unknown outcome until the Store settles it, then concludes the
    /// prepared object once, with null when the host stops before it knows. This belongs to the
    /// host. A request that no longer waits does not end it.
    /// </summary>
    internal Task<ZLinkCreationSettlement> SettleCreationAsync(
        IZLinkLocationRepository store,
        ZLinkObjectReservation reservation,
        ZLinkCreationOperationId operation,
        Func<ZLinkCreationSettlement?, ValueTask> conclude
    )
    {
        var outcome = new TaskCompletionSource<ZLinkCreationSettlement>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        if (!TryRunDetached("creation-settlement", SettleAsync))
            _ = SettleStoppedAsync();
        return outcome.Task;

        // The task runner is gone, and with it the one that would report a failure.
        async Task SettleStoppedAsync()
        {
            try
            {
                await SettleAsync(new CancellationToken(canceled: true)).ConfigureAwait(false);
            }
            catch (OperationCanceledException) { }
            catch (Exception failure)
            {
                ErrorSink.ReportRuntimeTaskException("creation-settlement", failure);
            }
        }

        async ValueTask SettleAsync(CancellationToken stopping)
        {
            try
            {
                ZLinkCreationSettlement settled;
                try
                {
                    using var stop = CreateSourceStopDeadline(stopping);
                    settled = await reservation
                        .SettleCommitAsync(store, operation, stop.Token)
                        .ConfigureAwait(false);
                }
                catch
                {
                    await conclude(null).ConfigureAwait(false);
                    throw;
                }
                await conclude(settled).ConfigureAwait(false);
                outcome.TrySetResult(settled);
            }
            catch (Exception failure)
            {
                outcome.TrySetException(failure);
                // The request may have left already; the task runner reports the failure.
                _ = outcome.Task.Exception;
                throw;
            }
        }
    }

    internal ValueTask<ZLinkFrameworkComponentState> GetStartedStateForRoutingAsync(
        CancellationToken cancellationToken
    )
    {
        return GetStartedStateAsync(cancellationToken);
    }

    internal bool IsAcceptingApplicationWork
    {
        get
        {
            return Volatile.Read(ref _lifecyclePhase) == (int)ZLinkRuntimeLifecyclePhase.Running
                && !_drainAdmission.IsSealed;
        }
    }

    internal RoutingId PrepareLocationNodeRoutingId()
    {
        var registration = Registration.SpotNodes.Values.FirstOrDefault();
        return registration is null
            ? RoutingId.From(Guid.NewGuid().ToString("n"))
            : ZLinkSpotNodeInitializer.PrepareNodeRoutingId(registration);
    }

    public async ValueTask StartAsync(
        CancellationToken cancellationToken,
        bool deferTelemetryRetirement = false
    )
    {
        await _gate.WaitAsync(cancellationToken);
        try
        {
            _clientServerRuntime ??= Services.GetService<ZLinkClientServerRuntimeService>();
            _autoConnectLifecycle ??= Services.GetService<ZLinkAutoConnectLifecycleCoordinator>();
            _spotRetireTargetRuntime ??= Services.GetService<ZLinkSpotRetireTargetRuntime>();
            if (Volatile.Read(ref _lifecyclePhase) == (int)ZLinkRuntimeLifecyclePhase.Running)
                return;

            TelemetrySubmission.Renew();
            Registration.Codecs.Freeze();
            Volatile.Write(ref _lifecyclePhase, (int)ZLinkRuntimeLifecyclePhase.Starting);
            try
            {
                // Each start owns a new record store, published before any listener binds.
                var listenerRecords = new ZLinkListenerRecords();
                Volatile.Write(ref _listenerRecords, listenerRecords);
                _state = await _stateFactory.CreateAsync(listenerRecords).ConfigureAwait(false);
                WireExecutionRightToMeshNodes(_state);
                // A published relocation is not replayed during process startup.
                // Recovery remains an explicit same-process operation; a new
                // process must rediscover the current owner through the normal
                // location lifecycle instead of taking over a prior journal.
                //  A new runtime generation starts with an open drain gate.
                _drainAdmission.Reset();
                Volatile.Write(ref _lifecyclePhase, (int)ZLinkRuntimeLifecyclePhase.Running);
                _locationLifecycle?.ResumeBackgroundWork();
                // Location runtime §5 and host relocation §3: start STREAM loops only once Running
                // and owner admission is open. Dekker ordering with OnLocationExecutionOpened
                // guarantees neither side misses the other's transition.
                if (_locationRuntime is null || _locationRuntime.IsOwnerAdmissionOpen)
                    StartStreamNodes(_state);
            }
            catch (Exception startFailure)
            {
                ClearStreamLinger(_state);
                ClearMeshLinger(_state);
                Volatile.Write(ref _lifecyclePhase, (int)ZLinkRuntimeLifecyclePhase.Stopping);
                using var lease = deferTelemetryRetirement ? null : TelemetrySubmission.Current;
                await CloseBoundSessionEgressAsync(_state).ConfigureAwait(false);
                var operationsDrained = await StopAcceptingOperationsAsync().ConfigureAwait(false);
                await operationsDrained.ConfigureAwait(false);
                var failures = await CleanupRuntimeGenerationAsync(
                        _state,
                        Registration.TimeProvider.GetUtcNow()
                            + ZLinkFrameworkMaintenanceRuntime.DefaultDeadline,
                        MonotonicNow + ZLinkFrameworkMaintenanceRuntime.DefaultDeadline
                    )
                    .ConfigureAwait(false);
                _state = null;
                Interlocked.Exchange(ref _executionScope, null);
                Volatile.Write(ref _lifecyclePhase, (int)ZLinkRuntimeLifecyclePhase.Stopped);
                ThrowCleanupFailures(failures, startFailure);
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    internal static void ClearStreamLinger(ZLinkFrameworkComponentState? state)
    {
        if (state is null)
            return;
        foreach (var stream in state.StreamNodes.Values)
            stream.Socket.LimitLinger(TimeSpan.Zero);
    }

    internal static void ClearMeshLinger(ZLinkFrameworkComponentState? state)
    {
        if (state is null)
            return;
        foreach (var spotNode in state.SpotNodes.Values)
            spotNode.Node.DisableShutdownLinger();
    }

    internal void ClearStreamLinger() => ClearStreamLinger(_state);

    internal void ClearMeshLinger() => ClearMeshLinger(_state);

    public ValueTask StopAsync(
        CancellationToken cancellationToken,
        bool deferTelemetryRetirement = false
    ) =>
        StopAsync(
            Registration.TimeProvider.GetUtcNow()
                + ZLinkFrameworkMaintenanceRuntime.DefaultDeadline,
            MonotonicNow + ZLinkFrameworkMaintenanceRuntime.DefaultDeadline,
            cancellationToken,
            deferTelemetryRetirement
        );

    private TimeSpan MonotonicNow =>
        Registration.TimeProvider.GetElapsedTime(0, Registration.TimeProvider.GetTimestamp());

    // The deadline bounds the replies the ClientServer listeners still send after they
    // close (client-server channel section 6, step 4).
    internal async ValueTask StopAsync(
        DateTimeOffset deadline,
        TimeSpan monotonicDeadline,
        CancellationToken cancellationToken,
        bool deferTelemetryRetirement = false,
        CancellationToken? spotCloseSignal = null
    )
    {
        ThrowIfStopRequestedFromOwnedWork();
        if (_clientServerRuntime is { } clientServerRuntime)
            await clientServerRuntime.StopAsync().ConfigureAwait(false);
        await _gate.WaitAsync(cancellationToken);
        try
        {
            ThrowIfStopRequestedFromOwnedWork();
            using var lease = deferTelemetryRetirement ? null : TelemetrySubmission.Current;
            if (
                (ZLinkRuntimeLifecyclePhase)Volatile.Read(ref _lifecyclePhase)
                == ZLinkRuntimeLifecyclePhase.Stopped
            )
                return;
            var stateToDispose = _state;
            Volatile.Write(ref _lifecyclePhase, (int)ZLinkRuntimeLifecyclePhase.Stopping);
            try
            {
                SealApplicationAdmissionsForDrain(cancellationToken, monotonicDeadline);
                await CloseBoundSessionEgressAsync(stateToDispose).ConfigureAwait(false);
                var operationsDrained = await StopAcceptingOperationsAsync().ConfigureAwait(false);
                stateToDispose?.CancelActiveSpotOperations();
                await operationsDrained.ConfigureAwait(false);
                var failures = await CleanupRuntimeGenerationAsync(
                        stateToDispose,
                        deadline,
                        monotonicDeadline,
                        spotCloseSignal: spotCloseSignal
                    )
                    .ConfigureAwait(false);
                ThrowCleanupFailures(failures);
            }
            finally
            {
                _state = null;
                Interlocked.Exchange(ref _executionScope, null);
                Volatile.Write(ref _lifecyclePhase, (int)ZLinkRuntimeLifecyclePhase.Stopped);
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    internal ZLinkListenerRecords ListenerRecords => Volatile.Read(ref _listenerRecords);

    /// <summary>
    /// Cancels application waits and observes inbound work through reply submission.
    /// Transport teardown releases external API callers blocked inside Core.
    /// </summary>
    internal async ValueTask ForceStopAsync(
        CancellationToken cancellationToken,
        bool deferTelemetryRetirement = false
    )
    {
        ThrowIfStopRequestedFromOwnedWork();
        await _gate.WaitAsync().ConfigureAwait(false);
        try
        {
            ThrowIfStopRequestedFromOwnedWork();
            using var lease = deferTelemetryRetirement ? null : TelemetrySubmission.Current;
            if (
                (ZLinkRuntimeLifecyclePhase)Volatile.Read(ref _lifecyclePhase)
                == ZLinkRuntimeLifecyclePhase.Stopped
            )
                return;

            var stateToDispose = _state;
            Volatile.Write(ref _lifecyclePhase, (int)ZLinkRuntimeLifecyclePhase.Stopping);
            try
            {
                SealApplicationAdmissionsForDrain(cancellationToken, MonotonicNow);
                ClearMeshLinger(stateToDispose);
                await CloseBoundSessionEgressAsync(stateToDispose).ConfigureAwait(false);
                var applicationFailures = new ZLinkFailureCollector();
                if (stateToDispose is not null)
                {
                    var closingDeadline = new ZLinkSpotClosingDeadline(
                        Registration.TimeProvider.GetUtcNow(),
                        MonotonicNow,
                        cancellationToken
                    );
                    stateToDispose.FenceOperations();
                    stateToDispose.ForceStopTokenSource.Cancel();
                    stateToDispose.CancelActiveSpotOperations();
                    var workers = StopWorkersAsync(_workerPool).AsTask();
                    var nodes = await stateToDispose
                        .RunStateAsync(() => stateToDispose.SpotNodes.Values.ToArray())
                        .ConfigureAwait(false);
                    foreach (var node in nodes)
                        applicationFailures.Capture(node.Node.CancelApplicationWork);

                    var streams = await stateToDispose
                        .RunStateAsync(() => stateToDispose.StreamNodes.Values.ToArray())
                        .ConfigureAwait(false);
                    await using var observation = ZLinkShutdownObservation.Start(
                        Registration.TimeProvider,
                        items =>
                        {
                            ZLinkProcessExecutionPool.CollectRunning(
                                stateToDispose.ErrorSink,
                                items
                            );
                            _workerPool?.CollectRunning(items);
                            foreach (var stream in streams)
                                stream.CollectRunning(items);
                            foreach (var node in nodes)
                            {
                                if (node.EntrySpotActivation is { } entry)
                                    entry._serial.CollectRunning(items, entry.SpotId, "entry");
                                foreach (var spot in node.Spots)
                                    spot._serial.CollectRunning(items);
                            }
                        },
                        running =>
                            _shutdownLogger?.LogWarning("Shutdown pending {Running}", running)
                    );
                    foreach (var node in nodes)
                        await applicationFailures
                            .CaptureAsync(node.Catalog.CloseCreationAdmissionAsync)
                            .ConfigureAwait(false);
                    var closing = Task.WhenAll(
                        nodes.Select(node => node.CloseLifecycleAsync(closingDeadline))
                    );
                    var sessions = stateToDispose
                        .ForceStopStreamSessionsAsync(cancellationToken)
                        .AsTask();
                    // Outbound calls made outside the host are fenced above. Their sockets
                    // release blocked callers during teardown, after the last handler returns.
                    var dispatch = await _stateLane
                        .RunAsync(WaitForInboundOnLane)
                        .ConfigureAwait(false);
                    var handlers = stateToDispose.ClientServerServerBundles.Values.Select(bundle =>
                        bundle.ClientServerServer?.WaitForAcceptedWorkAsync() ?? Task.CompletedTask
                    );
                    await applicationFailures
                        .CaptureAsync(() =>
                            new ValueTask(
                                Task.WhenAll(
                                    handlers
                                        .Append(dispatch)
                                        .Append(sessions)
                                        .Append(closing)
                                        .Append(workers)
                                )
                            )
                        )
                        .ConfigureAwait(false);
                }
                Registration.Locations.StopRenewals();
                if (_clientServerRuntime is { } clientServerRuntime)
                    await clientServerRuntime.StopAsync().ConfigureAwait(false);
                // ForceStop must remain forceful even when the caller does not
                // supply an external cancellation deadline. The linked token
                // selects the component state's non-graceful disposal path.
                using var forceStop = CancellationTokenSource.CreateLinkedTokenSource(
                    cancellationToken
                );
                // A forced stop does not use the deadline time left: listeners close without linger.
                var failures = await CleanupRuntimeGenerationAsync(
                        stateToDispose,
                        Registration.TimeProvider.GetUtcNow(),
                        MonotonicNow,
                        forceStop.Token
                    )
                    .ConfigureAwait(false);
                if (applicationFailures.BuildException() is { } applicationFailure)
                    failures.Add(applicationFailure);
                if (cancellationToken.IsCancellationRequested && failures.Count > 0)
                    throw new OperationCanceledException(
                        "Framework force-stop exceeded its cleanup deadline.",
                        failures.Count == 1 ? failures[0] : new AggregateException(failures),
                        cancellationToken
                    );
                ThrowCleanupFailures(failures);
            }
            finally
            {
                _state = null;
                Interlocked.Exchange(ref _executionScope, null);
                Volatile.Write(ref _lifecyclePhase, (int)ZLinkRuntimeLifecyclePhase.Stopped);
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    private ValueTask CloseBoundSessionEgressAsync(ZLinkFrameworkComponentState? state)
    {
        // Bound Session operations must leave their transport waits before the
        // operation join. The generation transports stay open for discard cleanup.
        if (state is not null)
        {
            try
            {
                state.BoundSessionStopTokenSource.Cancel();
            }
            catch (AggregateException failure)
            {
                state.ErrorSink.ReportRuntimeTaskException(
                    nameof(CloseBoundSessionEgressAsync),
                    failure
                );
            }
        }
        return _actorBoundSessionCoordinator.FailPendingSessionEgressAsync();
    }

    private void ThrowIfStopRequestedFromOwnedWork()
    {
        if (
            Volatile.Read(ref _executionScope) is { } executionScope
            && ZLinkRuntimeTaskRunner.IsCurrentExecutionFor(executionScope)
        )
            throw new InvalidOperationException(
                "The framework runtime cannot stop from one of its own managed tasks. Request shutdown from an external lifecycle owner."
            );
        if (
            AmbientOperation.Value is { IsActive: true } operation
            && ReferenceEquals(operation.Runtime, this)
        )
            throw new InvalidOperationException(
                "The framework runtime cannot stop from one of its active operations. Request shutdown from an external lifecycle owner."
            );
    }

    private static ValueTask StopWorkersAsync(ZLinkWorkerPool? pool) =>
        pool?.DisposeAsync() ?? ValueTask.CompletedTask;

    private async ValueTask<List<Exception>> CleanupRuntimeGenerationAsync(
        ZLinkFrameworkComponentState? state,
        DateTimeOffset deadline,
        TimeSpan monotonicDeadline,
        CancellationToken forceStopToken = default,
        CancellationToken? spotCloseSignal = null
    )
    {
        var failures = new List<Exception>();
        ZLinkWorkerPool? workerPool = null;
        ZLinkWorkerPool? logicalMulticastWorkerPool = null;
        var logicalMulticastPoolDisposed = false;
        await _stateLane
            .RunAsync(() =>
            {
                workerPool = _workerPool;
                _workerPool = null;
                logicalMulticastWorkerPool = _logicalMulticastWorkerPool;
                _logicalMulticastWorkerPool = null;
                return true;
            })
            .ConfigureAwait(false);

        var stoppingWorkers = StopWorkersAsync(workerPool);
        if (logicalMulticastWorkerPool is not null)
            Capture(logicalMulticastWorkerPool.RequestStop);
        // ForceStop does not wait for the runtime operation drain. Stop the
        // logical multicast lane before disposing MeshNode/socket owners so a
        // committed worker cannot begin target processing against torn-down
        // state.
        if (forceStopToken.CanBeCanceled && logicalMulticastWorkerPool is not null)
        {
            await CaptureAsync(logicalMulticastWorkerPool.DisposeAsync).ConfigureAwait(false);
            logicalMulticastPoolDisposed = true;
        }
        if (_locationLifecycle is not null)
            await CaptureAsync(_locationLifecycle.PauseBackgroundWorkAsync).ConfigureAwait(false);
        if (_autoConnectLifecycle is { } autoConnectLifecycle)
            await CaptureAsync(() => autoConnectLifecycle.StopAsync(forceStopToken))
                .ConfigureAwait(false);
        if (_locationRuntime is { } locations)
            await CaptureAsync(() => locations.DrainDiscardedLocalExecutionsAsync(forceStopToken))
                .ConfigureAwait(false);
        var generationCleanupReporter = (
            state?.ErrorSink ?? Volatile.Read(ref _generationErrorSink)
        )?.CaptureGenerationReporter();
        if (!forceStopToken.CanBeCanceled)
            await CaptureAsync(() =>
                    ResetActorRuntimeGenerationAsync(
                        forceStopToken,
                        generationCleanupReporter,
                        state is null ? null : JoinActorsUntilShutdownAsync
                    )
                )
                .ConfigureAwait(false);
        if (state is not null)
            await CaptureAsync(
                    forceStopToken.CanBeCanceled
                        ? () => state.ForceStopAsync(forceStopToken, monotonicDeadline)
                        : () => state.DisposeAsync(deadline, monotonicDeadline, spotCloseSignal)
                )
                .ConfigureAwait(false);
        if (forceStopToken.CanBeCanceled)
            await CaptureAsync(() =>
                    ResetActorRuntimeGenerationAsync(forceStopToken, generationCleanupReporter)
                )
                .ConfigureAwait(false);
        if (state is not null)
            DetachErrorSink(state.ErrorSink);
        if (_locationLifecycle is not null)
        {
            await CaptureAsync(_locationLifecycle.PauseBackgroundWorkAsync).ConfigureAwait(false);
            Capture(_locationLifecycle.ResetGeneration);
        }

        await CaptureAsync(() => stoppingWorkers).ConfigureAwait(false);
        if (logicalMulticastWorkerPool is not null && !logicalMulticastPoolDisposed)
            await CaptureAsync(logicalMulticastWorkerPool.DisposeAsync).ConfigureAwait(false);
        await ListenerRecords.ClearAsync().ConfigureAwait(false);
        return failures;

        async ValueTask JoinActorsUntilShutdownAsync(Task terminal)
        {
            using var deadlineCancellation = new CancellationTokenSource();
            using var timer = ZLinkDeadlineDelay.ScheduleCancellation(
                monotonicDeadline,
                Registration.TimeProvider,
                deadlineCancellation
            );
            try
            {
                await terminal.WaitAsync(deadlineCancellation.Token).ConfigureAwait(false);
                return;
            }
            catch (OperationCanceledException error)
                when (error.CancellationToken == deadlineCancellation.Token)
            {
                // Expiry ends the drain wait. Signal shutdown before joining
                // the Actor turn that still owns its terminal cleanup.
                Capture(state!.StopTokenSource.Cancel);
            }
            await terminal.ConfigureAwait(false);
        }

        async ValueTask CaptureAsync(Func<ValueTask> cleanup)
        {
            try
            {
                await cleanup().ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                failures.Add(exception);
            }
        }

        void Capture(Action cleanup)
        {
            try
            {
                cleanup();
            }
            catch (Exception exception)
            {
                failures.Add(exception);
            }
        }
    }

    private static void ThrowCleanupFailures(
        IReadOnlyList<Exception> cleanupFailures,
        Exception? primaryFailure = null
    )
    {
        if (primaryFailure is null && cleanupFailures.Count == 0)
            return;
        if (primaryFailure is not null && cleanupFailures.Count == 0)
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(primaryFailure).Throw();
        if (primaryFailure is null && cleanupFailures.Count == 1)
            System
                .Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(cleanupFailures[0])
                .Throw();

        throw new AggregateException(
            primaryFailure is null
                ? cleanupFailures
                : new[] { primaryFailure }.Concat(cleanupFailures)
        );
    }

    private async ValueTask<ZLinkFrameworkComponentState> GetStartedStateAsync(
        CancellationToken cancellationToken
    )
    {
        var phase = (ZLinkRuntimeLifecyclePhase)Volatile.Read(ref _lifecyclePhase);
        if (phase == ZLinkRuntimeLifecyclePhase.Stopping && _drainAdmission.IsTerminallySealed)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ShuttingDown,
                "Host is stopping."
            );
        if (phase is ZLinkRuntimeLifecyclePhase.Stopping or ZLinkRuntimeLifecyclePhase.Starting)
            throw new InvalidOperationException(
                $"ZLink framework runtime is {phase.ToString().ToLowerInvariant()}."
            );
        if (phase == ZLinkRuntimeLifecyclePhase.Stopped)
            await StartAsync(cancellationToken);

        return IsStarted && _state is { } state
            ? state
            : throw new InvalidOperationException("ZLink framework runtime is not started.");
    }

    private ZLinkFrameworkComponentState GetOrStartState()
    {
        if (!IsStarted || _state is null)
        {
            // Consult the admission owner before reporting a missing generation:
            // shutdown refuses new work even after its runtime state is disposed.
            using var operation = EnterOperation();
        }

        return _state!;
    }

    private async Task<Task> StopAcceptingOperationsAsync()
    {
        return await _stateLane
            .RunAsync(() =>
            {
                if (OperationsAreQuiescent)
                    return Task.CompletedTask;
                return (
                    _operationsDrained ??= new TaskCompletionSource(
                        TaskCreationOptions.RunContinuationsAsynchronously
                    )
                ).Task;
            })
            .ConfigureAwait(false);
    }

    /// <summary>
    /// Counts an operation whose drain-gate seal the caller already applied
    /// for its kind (new host work or existing-owner inbound).
    /// </summary>
    private ZLinkFrameworkComponentState AdmitOperationOnLane(
        bool countAsRequest,
        bool? ownerAdmissionOpen = null
    )
    {
        var phase = (ZLinkRuntimeLifecyclePhase)Volatile.Read(ref _lifecyclePhase);
        // Spec 06 §7 and §13: a runtime that never started rejects with InvalidOperation; a
        // runtime that is stopping or has sealed admission rejects with ShuttingDown.
        if (phase != ZLinkRuntimeLifecyclePhase.Running || _state is not { } state)
            throw new ZLinkFrameworkException(
                IsBoundSessionShutdownRequested || _drainAdmission.IsSealed
                    ? ZLinkFrameworkErrorKind.ShuttingDown
                    : ZLinkFrameworkErrorKind.InvalidOperation,
                $"ZLink framework runtime is not accepting operations (lifecycle phase is {phase})."
            )
            {
                Origin = ZLinkErrorOrigin.Framework,
            };
        if (ownerAdmissionOpen == false)
            throw _locationRuntime!.OwnerAdmissionClosed();
        CountOperation(countAsRequest);
        return state;
    }

    private void CountOperation(bool countAsRequest)
    {
        Interlocked.Increment(ref _activeOperations);
        Interlocked.Increment(ref _operationEpoch);
        if (countAsRequest)
            Interlocked.Increment(ref _activeRequests);
    }

    // Runs outside the state lane: the ownership/lease allocation and the AsyncLocal
    // write (an execution-context copy) touch only caller-local state, and the
    // admission counters already keep drain from
    // completing before the lease is attached.
    private ZLinkRuntimeOperationLease AttachOperation(
        ZLinkFrameworkComponentState state,
        bool countAsRequest,
        bool inbound = false
    )
    {
        var previous = AmbientOperation.Value;
        var lease = new ZLinkRuntimeOperationLease(this, state, previous, countAsRequest, inbound);
        AmbientOperation.Value = lease;
        return lease;
    }

    private bool IsAmbientOperationCurrent(ZLinkRuntimeOperationLease ownership) =>
        ownership.State is { } state
        && !state.IsOperationFenced
        && ReferenceEquals(state, Volatile.Read(ref _state));

    private void EnsureAmbientOperationCurrent(ZLinkRuntimeOperationLease ownership)
    {
        if (
            ownership.State is { IsOperationFenced: true }
            && ReferenceEquals(ownership.State, _state)
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ShuttingDown,
                "The framework runtime is shutting down."
            );
        if (!IsAmbientOperationCurrent(ownership))
            throw new InvalidOperationException(
                "The framework runtime operation belongs to a stopped generation."
            );
    }

    // Leaving an operation releases a count; no caller depends on its completion.
    // The release joins the lane FIFO before Dispose returns, so every later
    // snapshot and drain turn observes the release.
    private void ExitOperation(bool countsOperation, bool countsRequest) =>
        _stateLane.TryPost(
            static state =>
                state.Runtime.ExitOperationOnLane(state.CountsOperation, state.CountsRequest),
            (Runtime: this, CountsOperation: countsOperation, CountsRequest: countsRequest)
        );

    private void ExitOperationOnLane(bool countsOperation, bool countsRequest)
    {
        if (countsRequest && Interlocked.Decrement(ref _activeRequests) < 0)
        {
            ErrorSink.ReportRuntimeTaskException(
                "runtime-operation-lease",
                new InvalidOperationException("Runtime request lease count became negative.")
            );
            return;
        }
        if (countsOperation && Interlocked.Decrement(ref _activeOperations) < 0)
        {
            ErrorSink.ReportRuntimeTaskException(
                "runtime-operation-lease",
                new InvalidOperationException("Runtime operation lease count became negative.")
            );
            return;
        }
        if (countsOperation)
            Interlocked.Increment(ref _operationEpoch);
        SignalOperationQuiescenceOnLane();
    }

    // Inbound reservations cover admission and remain held until the lease exits.
    private bool OperationsAreQuiescent =>
        Volatile.Read(ref _inboundReservations) == 0 && Volatile.Read(ref _activeOperations) == 0;

    private Task WaitForInboundOnLane()
    {
        var drained = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        // Publish before reading the count. A rejected admission can then skip the lane
        // if it sees neither this waiter nor a quiescent runtime.
        Interlocked.Exchange(ref _inboundDrained, drained);
        if (Volatile.Read(ref _inboundReservations) != 0)
            return drained.Task;
        _inboundDrained = null;
        return Task.CompletedTask;
    }

    private void SignalOperationQuiescenceOnLane()
    {
        if (_inboundDrained is not null && Volatile.Read(ref _inboundReservations) == 0)
        {
            _inboundDrained.TrySetResult();
            _inboundDrained = null;
        }
        if (!OperationsAreQuiescent)
            return;
        // Both signals run their continuations asynchronously (spec 06 §5).
        var drained = _operationsDrained;
        _operationsDrained = null;
        var atZero = _operationsAtZero;
        _operationsAtZero = null;
        drained?.TrySetResult();
        atZero?.TrySetResult();
    }

    internal sealed class ZLinkRuntimeOperationLease : IDisposable
    {
        internal static readonly ZLinkRuntimeOperationLease None = new();

        private readonly ZLinkFrameworkRuntime? _runtime;
        private readonly ZLinkRuntimeOperationLease? _previous;
        private readonly bool _inbound;
        private readonly bool _countsOperation;
        private readonly bool _countsRequest;
        private int _active;
        private int _disposed;

        private ZLinkRuntimeOperationLease() { }

        internal ZLinkRuntimeOperationLease(ZLinkFrameworkRuntime runtime, bool countsRequest)
            : this(runtime, countsOperation: false, countsRequest) { }

        internal ZLinkRuntimeOperationLease(
            ZLinkFrameworkRuntime runtime,
            bool countsOperation,
            bool countsRequest
        )
        {
            _runtime = runtime;
            _countsOperation = countsOperation;
            _countsRequest = countsRequest;
        }

        internal ZLinkRuntimeOperationLease(
            ZLinkFrameworkRuntime runtime,
            ZLinkFrameworkComponentState state,
            ZLinkRuntimeOperationLease? previous,
            bool countsRequest,
            bool inbound = false
        )
        {
            _inbound = inbound;
            _runtime = runtime;
            State = state;
            _previous = previous;
            _countsOperation = true;
            _countsRequest = countsRequest;
            _active = 1;
        }

        public ZLinkFrameworkRuntime Runtime =>
            _runtime ?? throw new InvalidOperationException("The operation lease has no runtime.");

        public ZLinkFrameworkComponentState? State { get; }

        public bool IsActive => Volatile.Read(ref _active) != 0;

        public void Deactivate() => Interlocked.Exchange(ref _active, 0);

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
                return;
            Deactivate();
            if (ReferenceEquals(AmbientOperation.Value, this))
                AmbientOperation.Value = _previous;
            if (_inbound)
                Interlocked.Decrement(ref _runtime!._inboundReservations);
            _runtime?.ExitOperation(_countsOperation, _countsRequest);
        }
    }
}

internal enum ZLinkRuntimeLifecyclePhase
{
    Stopped,
    Running,
    Stopping,
    Starting,
}
