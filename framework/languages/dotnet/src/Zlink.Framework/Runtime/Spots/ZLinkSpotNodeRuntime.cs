using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Timers;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Spots;

internal sealed class ZLinkSpotNodeRuntime : IAsyncDisposable
{
    private readonly ZLinkSpotNodeBundleRegistry _bundles;
    private readonly ZLinkActivationConcurrencyAdmission _activationAdmission;
    private readonly ZLinkFrameworkRegistration _frameworkRegistration;
    private readonly ZLinkSpotMonitoringSnapshotProvider _monitoringSnapshots;
    private readonly ZLinkSpotPeerConnectionSet _peerConnections = new();
    private readonly ZLinkSpotPeerConnector _peerConnector;
    private readonly ZLinkFrameworkRuntime _runtime;
    private readonly IServiceProvider _services;
    private readonly ZLinkSpotNodeCatalog _spots;
    private readonly CancellationTokenSource _stopSource = new();
    private readonly ZLinkRuntimeTaskRunner _taskRunner;
    private readonly ZLinkTimerScheduler _timerScheduler;
    private readonly ZLinkLocationLifecycle? _locationLifecycle;
    private readonly ZLinkStateLane _lane = new();
    private Task? _disposeTask;
    private IDisposable? _manualConnectionAttachment;
    private bool _stopSourceDisposed;
    private ZLinkPeerOwnerValues? _peerOwnerValues;
    private Action? _peerOwnerPlanRefresh;
    private ZLinkActorOperationTarget? _actorOperationTarget;
    private ZLinkInstanceSpotActivationTarget? _instanceSpotActivationTarget;
    private ZLinkUserSpotOperationTarget? _userSpotOperationTarget;
    private IRelocationReplyRelayTarget? _relocationReplyRelayTarget;
    private ZLinkCanonicalRelocationTargetOwner? _canonicalRelocationTargetOwner;
    private ZLinkSessionRelocationBarrierOwner? _sessionRelocationBarrierOwner;
    private readonly ZLinkOwnerLeaseTracker? _leaseTracker;

    // Installed by StartOwnerBoundAsync once the owner lease is held. Its
    // presence is the one fact that the owner-bound startup step completed.
    private System.Runtime.CompilerServices.StrongBox<ZLinkServiceWireCodec.RequestSourceFence>? _localRequestSource;
    private IZLinkBackendSpot? _entrySpot;
    private ZLinkEntrySpotDispatchPump? _entryDispatchPump;
    private ZLinkSpotOutboundTransport? _entryOutbound;
    private ZLinkEntrySpotActivation? _entrySpotActivation;
    private ZLinkMeshNodeRouteDispatcher? _nodeRouteDispatcher;
    private int _entrySpotMetricActive;

    public ZLinkSpotNodeRuntime(
        IServiceProvider services,
        ZLinkFrameworkRuntime runtime,
        ZLinkFrameworkRegistration frameworkRegistration,
        ZLinkSpotNodeRegistration registration,
        IZLinkBackendSpotNode node,
        ZLinkTimerScheduler timerScheduler,
        string spotChannelName,
        ZLinkLocationLifecycle? locationLifecycle,
        ZLinkMeshNodeStartupState? startupState = null,
        string? entrySpotId = null,
        ZLinkOwnerLeaseTracker? leaseTracker = null
    )
    {
        _services = services;
        _runtime = runtime;
        _frameworkRegistration = frameworkRegistration;
        Registration = registration;
        Node = node;
        _timerScheduler = timerScheduler;
        _locationLifecycle = locationLifecycle;
        _activationAdmission = new(
            registration.ActivationConcurrencyLimit,
            active => runtime.SetActivationConcurrency(spotChannelName, active)
        );
        if (node is IZLinkBackendActorMessageFollowIngress messageFollowIngress)
        {
            var receiverMeshName = ZLinkFrameworkRuntime.ResolveSpotNodeMeshName(this);
            messageFollowIngress.SetActorMessageFollowIngressAdmission(ingress =>
                ZLinkActorHandoffIngress.CanAdmitStaleManagedIngress(runtime, ingress)
            );
            messageFollowIngress.SetActorMessageFollowIngressHandler(
                (ingress, parts) =>
                    ZLinkActorHandoffIngress.TryCaptureOrFollowStaleManagedIngress(
                        runtime,
                        parts,
                        receiverMeshName,
                        ingress
                    )
            );
        }
        if (node is IZLinkBackendMessageFollowNotifications messageFollowNotifications)
        {
            messageFollowNotifications.SetMessageFollowNotificationHandler(
                (sourceNodeRid, record) =>
                {
                    if (sourceNodeRid != record.Source.TargetNodeRid)
                        return;
                    services
                        .GetService<ZLinkStoreLocationResolvers>()
                        ?.InvalidateMessageFollowRoute(record);
                }
            );
        }
        if (
            node
            is IZLinkBackendBoundSessionReplacementNotifications boundSessionReplacementNotifications
        )
        {
            boundSessionReplacementNotifications.SetBoundSessionReplacedNotificationHandler(
                (sourceNodeRid, record) =>
                    runtime.TryHandleBoundSessionReplacedNotification(
                        Node.RoutingId,
                        sourceNodeRid,
                        record
                    )
            );
        }
        if (node is IZLinkBackendBoundSessionBind boundSessionBind)
            boundSessionBind.SetBoundSessionBindHandler(
                (source, generation, request, reply, cancellationToken) =>
                    runtime.ApplyBoundSessionBindAsync(
                        node.RoutingId,
                        source,
                        generation,
                        request,
                        reply,
                        cancellationToken
                    )
            );
        if (node is IZLinkBackendBoundSessionSend boundSessionSend)
            boundSessionSend.SetBoundSessionSendHandler(
                (sourceNodeRid, record, frame) =>
                    runtime.AdmitBoundSessionSendAsync(sourceNodeRid, record, frame)
            );
        if (node is IZLinkBackendBoundSessionClose boundSessionClose)
            boundSessionClose.SetBoundSessionCloseHandler(
                (request, cancellationToken) =>
                    runtime.CloseSessionBindingAsync(LocalSessionOwner, request, cancellationToken)
            );
        if (locationLifecycle is not null)
        {
            if (node is not IZLinkBackendAuthorityObserver)
                throw new InvalidOperationException(
                    "The MeshNode backend does not support authority fencing."
                );
            if (node is not IZLinkBackendRequestSourceFenceObserver sources)
                throw new InvalidOperationException(
                    "The MeshNode backend does not preserve request-source fences."
                );
            if (
                (leaseTracker ?? services.GetService<ZLinkOwnerLeaseTracker>()) is { } leases
                && services.GetService<IZLinkMeshNodeLocationResolver>() is { } peers
            )
            {
                var resolver = new ZLinkRequestSourceFenceResolver(
                    peers,
                    leases,
                    spotChannelName,
                    runtime.Flow,
                    () => LocalSessionOwner
                );
                sources.SetRequestSourceAcceptance(resolver);
                if (
                    node
                    is Zlink.Framework.Runtime.Backend.DotNet.Wrappers.ZLinkBackendSpotNodeWrapper wrapper
                )
                {
                    wrapper.NativeNode.PeerOwnerValues = leases.PeerOwners;
                    wrapper.NativeNode.PeerOwnerPrefetchCallback = resolver.Prefetch;
                    _peerOwnerValues = leases.PeerOwners;
                    _peerOwnerPlanRefresh = wrapper.NativeNode.RefreshChannelSelectionPlans;
                    _peerOwnerValues.TargetEligibilityChanged += _peerOwnerPlanRefresh;
                }
            }
        }
        _leaseTracker = leaseTracker;
        StartupState = startupState;
        EntrySpotId = entrySpotId ?? startupState?.EntrySpotId ?? registration.EntrySpotId;
        _taskRunner = new ZLinkRuntimeTaskRunner(
            runtime.ErrorSink,
            _stopSource.Token,
            runtime.ExecutionOwner
        );
        _monitoringSnapshots = new ZLinkSpotMonitoringSnapshotProvider(node);
        _peerConnector = new ZLinkSpotPeerConnector(node, _peerConnections);
        _bundles = new ZLinkSpotNodeBundleRegistry(node);
        _spots = new ZLinkSpotNodeCatalog(
            services,
            runtime,
            frameworkRegistration,
            registration,
            node,
            spotChannelName,
            locationLifecycle,
            _timerScheduler,
            _activationAdmission
        );
        _spots.StartIdleEviction();
        if (node is IZLinkBackendSessionRelocationBarrier sessionBarrier)
        {
            _sessionRelocationBarrierOwner = new ZLinkSessionRelocationBarrierOwner(runtime);
            sessionBarrier.SetSessionRelocationBarrierTarget(_sessionRelocationBarrierOwner);
        }
        if (
            frameworkRegistration.Locations.ResolveStore() is not null
            && node is IZLinkBackendRelocationReplyRelay relayBackend
        )
        {
            _relocationReplyRelayTarget = new ZLinkRelocationReplyTarget(
                (relay, payload) =>
                    IsAuthenticatedRelocationReplyCoordinator(relay.Coordinator)
                        ? runtime.CompleteRelocationReply(this, relay, payload)
                        : default
            );
            relayBackend.SetRelocationReplyRelayTarget(_relocationReplyRelayTarget);
        }
        if (
            frameworkRegistration.Locations.ResolveStore() is not null
            && node is IZLinkBackendCanonicalRelocation canonicalBackend
            && startupState is { } canonicalStartup
            && (
                registration.SpotRelocations.Values.Any(static relocation =>
                    relocation.PolicyKind != 0
                )
                || registration.InstanceSpotRelocations.Values.Any(static relocation =>
                    relocation.PolicyKind != 0
                )
                || registration.ActorRelocations.Values.Any(static relocation =>
                    relocation.PolicyKind != 0
                )
            )
        )
        {
            var autoConnect = services.GetService<ZLinkLocationAutoConnectHost>();
            var sessions = runtime._actorSessionManager;
            _canonicalRelocationTargetOwner = new ZLinkCanonicalRelocationTargetOwner(
                node.RoutingId,
                canonicalStartup.Descriptor.LifecycleGeneration,
                runtime.DrainAdmission,
                runtime.TargetPreparations,
                targetRuntime: services.GetRequiredService<ZLinkSpotRetireTargetRuntime>(),
                standaloneActorRuntime: runtime.StandaloneActorRelocationRuntime,
                submitSourceMembershipLeave: sessions.SubmitSourceMembershipLeaveAsync,
                retireSourceMembershipNotices: sessions
                    ._actorSessions
                    .RetireSourceMembershipNotices,
                targetOwnerAdmissionOpen: () =>
                    autoConnect?.LocalSpotDescriptorState(spotChannelName)
                        == ZLinkFrameworkRuntimeState.Serving
                    && _locationLifecycle?.IsOwnerAdmissionOpen == true
                    && _locationLifecycle?.IsStoreReachable == true,
                awaitTargetReady: async (envelope, cancellationToken) =>
                {
                    foreach (
                        var owner in envelope
                            .Participants.Where(static participant =>
                                participant.SessionBinding is not null
                            )
                            .Select(static participant =>
                                (
                                    Rid: RoutingId.From(
                                        participant.SessionBinding!.SessionOwnerNodeRid.Span
                                    ),
                                    Generation: participant
                                        .SessionBinding
                                        .SessionOwnerNodeGeneration
                                )
                            )
                            .Distinct()
                    )
                    {
                        if (owner.Rid == node.RoutingId)
                            continue;
                        var route = node.ObservePeerRoute(owner.Rid, owner.Generation);
                        if (route.ReadyGeneration != 0)
                            continue;
                        if (services.GetService<ZLinkLocationAutoConnectHost>() is { } autoConnect)
                            await autoConnect
                                .ReconcilePeerAsync(spotChannelName, owner.Rid, cancellationToken)
                                .ConfigureAwait(false);
                        while (
                            (
                                route = node.ObservePeerRoute(owner.Rid, owner.Generation)
                            ).ReadyGeneration == 0
                        )
                            await route.Changed.WaitAsync(cancellationToken).ConfigureAwait(false);
                    }
                    cancellationToken.ThrowIfCancellationRequested();
                }
            );
            canonicalBackend.SetCanonicalRelocationTarget(_canonicalRelocationTargetOwner);
        }
        if (
            registration.SpotRelocations.Count > 0
            && frameworkRegistration.Locations.ResolveStore() is { } authorityStore
        )
        {
            _userSpotOperationTarget = new ZLinkUserSpotOperationTarget(
                authorityStore,
                _spots,
                node,
                registration,
                frameworkRegistration.Codecs,
                locationLifecycle
            );
            node.SetUserSpotOperationTarget(_userSpotOperationTarget);
            if (services.GetService<ZLinkLocationRuntime>() is { } userSpotLocations)
                userSpotLocations.OwnerLeaseRenewed += _userSpotOperationTarget.OnOwnerLeaseRenewed;
        }
        if (
            registration.ActorFactories.Count > 0
            && frameworkRegistration.Locations.ResolveStore() is { } actorAuthorityStore
        )
        {
            _actorOperationTarget = new ZLinkActorOperationTarget(
                actorAuthorityStore,
                runtime,
                node,
                spotChannelName,
                registration,
                frameworkRegistration.Codecs,
                locationLifecycle
            );
            node.SetActorCreateOperationTarget(_actorOperationTarget);
            node.SetActorDestroyOperationTarget(_actorOperationTarget);
            if (services.GetService<ZLinkLocationRuntime>() is { } actorLocations)
                actorLocations.OwnerLeaseRenewed += _actorOperationTarget.OnOwnerLeaseRenewed;
        }
        if (
            registration.InstanceSpotFactories.Count > 0
            && frameworkRegistration.Locations.ResolveStore() is { } instanceLocationStore
            && locationLifecycle is not null
        )
        {
            _instanceSpotActivationTarget = new ZLinkInstanceSpotActivationTarget(
                instanceLocationStore,
                _spots,
                node,
                registration,
                () => locationLifecycle.OwnerToken,
                _runtime.Flow,
                frameworkRegistration.TimeProvider,
                _stopSource.Token
            );
            node.SetInstanceSpotActivationTarget(_instanceSpotActivationTarget);
            if (services.GetService<ZLinkLocationRuntime>() is { } locations)
                locations.OwnerLeaseRenewed += _instanceSpotActivationTarget.OnOwnerLeaseRenewed;
        }
        WireNodeRouteDispatch();
    }

    internal ZLinkServiceWireCodec.RequestSourceFence LocalRequestSource =>
        LocalSessionOwner
        ?? throw new InvalidOperationException(
            "The MeshNode does not have a Location Store owner fence."
        );

    /// <summary>
    /// Session-Actor binding §4: this host's Session owner identity from its own
    /// MeshNode descriptor, or null while the node has no Location Store owner fence.
    /// </summary>
    internal ZLinkServiceWireCodec.RequestSourceFence? LocalSessionOwner =>
        Volatile.Read(ref _localRequestSource)?.Value;

    internal ZLinkMeshNodeStartupState? StartupState { get; private set; }

    internal void UpdateStartupState(ZLinkMeshNodeStartupState startupState)
    {
        ArgumentNullException.ThrowIfNull(startupState);
        if (
            StartupState is not { } current
            || current.RoutingId != startupState.RoutingId
            || !string.Equals(
                current.EntrySpotId,
                startupState.EntrySpotId,
                StringComparison.Ordinal
            )
        )
            throw new InvalidOperationException(
                "The finalized MeshNode startup state does not match its claim."
            );
        StartupState = startupState;
    }

    internal string EntrySpotId { get; }

    public string Name => Registration.SpotNodeName;

    internal ZLinkSpotNodeCatalog Catalog => _spots;

    public IReadOnlySet<Type> SpotFactories => Registration.SpotFactories;

    public IZLinkBackendSpotNode Node { get; }

    internal int PendingOperationCount => Node.RequestOperations.PendingOperationCount;

    internal ZLinkSpotNodeRegistration Registration { get; }

    internal ZLinkActivationConcurrencyAdmission ActivationAdmission => _activationAdmission;

    internal async ValueTask<(
        UserSpotCreateCompletion Completion,
        IReadOnlyList<Message> Reply
    )> CreateUserSpotLocalAsync(
        string spotId,
        string stableType,
        ulong targetNodeGeneration,
        ZLinkCreationOperationId creationOperation,
        string contentType,
        ReadOnlyMemory<byte> payload,
        ulong deadlineUnixMs,
        long acceptedCreationTerm,
        CancellationToken cancellationToken
    )
    {
        var target =
            _userSpotOperationTarget
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"MeshNode '{Name}' does not host User Spot factories."
            );
        var correlation = Node.AllocateOperationId().Low;
        // The caller's token carries the one deadline of the creation.
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            _stopSource.Token
        );
        var terminal = await target
            .CreateAsync(
                new UserSpotCreateOperation(
                    correlation,
                    new MeshOperationId(
                        creationOperation.OperationIdHigh,
                        creationOperation.OperationIdLow
                    ),
                    creationOperation.SourceNodeRid,
                    creationOperation.SourceNodeGeneration,
                    spotId,
                    stableType,
                    deadlineUnixMs,
                    Node.RoutingId,
                    targetNodeGeneration,
                    contentType,
                    payload
                ),
                stop.Token,
                preserveApplicationException: true,
                acceptedCreationTerm: acceptedCreationTerm
            )
            .ConfigureAwait(false);
        if (
            terminal.Result != RequestResult.Ok
            || terminal.Completion is not UserSpotCreateCompletion completion
        )
            throw new ZLinkFrameworkException(
                ZLinkBackendSpotNodeWrapper.MapLifecycleFailure(
                    (int)terminal.Result,
                    (int)terminal.FailureCode
                ),
                "Local User Spot create failed."
            )
            {
                FrameworkFailureCode = (int)terminal.FailureCode,
            };

        var reply = terminal.ReplyParts is null
            ? Array.Empty<Message>()
            : ZLinkRawRouterServicePort.CreateMessages(terminal.ReplyParts);
        return (completion, reply);
    }

    internal ValueTask<InstanceSpotActivationTerminal> ActivateInstanceSpotLocalAsync(
        InstanceSpotActivationTarget target,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        MeshOperationId operationId,
        string sourceSpotId,
        IReadOnlyList<ReadOnlyMemory<byte>> payload,
        bool request,
        ulong deadlineUnixMs,
        Pb.MetadataFrame? metadata,
        CancellationToken cancellationToken,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        var activationTarget =
            _instanceSpotActivationTarget
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"MeshNode '{Name}' does not host Instance Spot factories."
            );
        var operation = new InstanceSpotActivationOperation(
            target,
            sourceNodeRid,
            sourceNodeGeneration,
            sourceSpotId,
            operationId,
            request,
            request ? operationId.Low : 0,
            deadlineUnixMs
        );
        cancellationToken.ThrowIfCancellationRequested();
        using var admission = _runtime.EnterOperation();
        var backgroundOperation = _runtime.RetainOperationForBackgroundWork();
        var reply = request
            ? new TaskCompletionSource<InstanceSpotActivationTerminal>(
                TaskCreationOptions.RunContinuationsAsynchronously
            )
            : null;
        // Local relay acceptance precedes target activation and first dispatch.
        var turn = activationTarget.Enter(target.TargetSpotId);
        try
        {
            if (
                !_taskRunner.TryRunDetached(
                    "local-instance-spot-activation",
                    async shutdownToken =>
                    {
                        using var ownership = backgroundOperation;
                        using var place = turn;
                        try
                        {
                            var terminal =
                                await activationTarget
                                    .ActivateAsync(
                                        operation,
                                        metadata,
                                        payload,
                                        request ? cancellationToken : shutdownToken,
                                        turn
                                    )
                                    .ConfigureAwait(false)
                                ?? throw new InvalidOperationException(
                                    "A local operation ID was used twice."
                                );
                            if (reply is not null)
                                reply.TrySetResult(terminal);
                            else if (terminal.Result != RequestResult.Ok)
                                throw ZLinkRequestFailureMapper.CreateCompletionException(
                                    terminal.Result,
                                    (int)terminal.FailureCode,
                                    "Local Instance Spot activation"
                                );
                        }
                        catch (Exception error) when (reply is not null)
                        {
                            reply.TrySetException(error);
                        }
                    }
                )
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ShuttingDown,
                    "Local Instance Spot activation admission is closed."
                );
        }
        catch
        {
            turn?.Dispose();
            backgroundOperation.Dispose();
            throw;
        }
        requestAdmission?.Complete();
        return reply is not null
            ? new ValueTask<InstanceSpotActivationTerminal>(reply.Task)
            : ValueTask.FromResult(
                new InstanceSpotActivationTerminal(
                    RequestResult.Ok,
                    Pb.FrameworkErrorCode.Unspecified,
                    Array.Empty<ReadOnlyMemory<byte>>()
                )
            );
    }

    internal async ValueTask<(
        ActorCreateCompletion Completion,
        ZLinkMessage? Reply
    )> CreateActorLocalAsync(
        string actorId,
        string stableType,
        ulong targetNodeGeneration,
        ZLinkCreationOperationId creationOperation,
        string contentType,
        ReadOnlyMemory<byte> payload,
        ulong deadlineUnixMs,
        long acceptedCreationTerm,
        CancellationToken cancellationToken
    )
    {
        var target =
            _actorOperationTarget
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"MeshNode '{Name}' does not host Actor factories."
            );
        var status = Node.MeshStatus();
        if (
            creationOperation.SourceNodeRid != Node.RoutingId
            || creationOperation.SourceNodeGeneration != status.LifecycleGeneration
            || creationOperation.OperationIdHigh == 0 && creationOperation.OperationIdLow == 0
        )
            throw new ArgumentException(
                "The creation operation identity must belong to this source node.",
                nameof(creationOperation)
            );
        var correlation = Node.AllocateOperationId().Low;
        // The caller's token carries the one deadline of the creation.
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            _stopSource.Token
        );
        var terminal = await target
            .CreateAcceptedAsync(
                new ActorCreateOperation(
                    correlation,
                    new MeshOperationId(
                        creationOperation.OperationIdHigh,
                        creationOperation.OperationIdLow
                    ),
                    creationOperation.SourceNodeRid,
                    creationOperation.SourceNodeGeneration,
                    actorId,
                    stableType,
                    deadlineUnixMs,
                    Node.RoutingId,
                    targetNodeGeneration,
                    contentType,
                    payload
                ),
                acceptedCreationTerm,
                stop.Token
            )
            .ConfigureAwait(false);
        if (terminal.Result != RequestResult.Ok || terminal.Completion is null)
            throw new ZLinkFrameworkException(
                ZLinkBackendSpotNodeWrapper.MapLifecycleFailure(
                    (int)terminal.Result,
                    (int)terminal.FailureCode
                ),
                $"Local Actor create failed with '{terminal.Result}'/"
                    + $"'{terminal.FailureCode}'."
            )
            {
                FrameworkFailureCode = (int)terminal.FailureCode,
            };

        var reply = terminal.Reply is { } retained
            ? ZLinkMessage.FromEncoded(
                retained.Descriptor.ContentType,
                retained.Bytes.Memory,
                _runtime.Registration.Codecs
            )
            : null;
        return (terminal.Completion, reply);
    }

    internal ValueTask<bool> DestroyActorLocalAsync(
        ActorDestroyOperation operation,
        ZLinkAuthoritySnapshot snapshot,
        CancellationToken cancellationToken
    )
    {
        var target =
            _actorOperationTarget
            ?? throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"MeshNode '{Name}' does not host Actor factories."
            );
        return target.DestroyObservedAsync(operation, snapshot, cancellationToken);
    }

    internal bool UsesManualRouterAcquisition =>
        Registration.Router?.AcquisitionMode == ZLinkPeerAcquisitionMode.Manual;

    internal bool IsExplicitManualRouterRouteDisconnected(RoutingId targetNodeRid)
    {
        if (Registration.Router is not { AcquisitionMode: ZLinkPeerAcquisitionMode.Manual } router)
            return false;

        var targetEndpoints = router
            .PeerRoutingIds.Where(pair => pair.Value == targetNodeRid)
            .Select(pair => pair.Key)
            .ToArray();
        if (targetEndpoints.Length == 0)
            return false;

        var configuredEndpoints = router.ManualConnections.ListConnections();
        return targetEndpoints.All(endpoint =>
            !configuredEndpoints.Contains(endpoint, StringComparer.Ordinal)
        );
    }

    internal ZLinkRouteMeshTargetClassification ClassifyManualRouterTarget(RoutingId targetNodeRid)
    {
        if (Registration.Router is not { AcquisitionMode: ZLinkPeerAcquisitionMode.Manual } router)
            return ZLinkRouteMeshTargetClassification.Unknown;

        var livePeer = ClassifyLiveRouterTarget(targetNodeRid);
        if (livePeer != ZLinkRouteMeshTargetClassification.Unknown)
            return livePeer;

        var matchingEndpoints = router
            .PeerRoutingIds.Where(pair => pair.Value == targetNodeRid)
            .Select(pair => pair.Key)
            .ToArray();
        if (matchingEndpoints.Length == 0)
        {
            return _peerConnections.HasRetainedManualPeer(targetNodeRid)
                ? ZLinkRouteMeshTargetClassification.RequiredNotConnected
                : ZLinkRouteMeshTargetClassification.Unknown;
        }

        return router
            .ManualConnections.ListConnections()
            .Any(endpoint => matchingEndpoints.Contains(endpoint, StringComparer.Ordinal))
            ? ZLinkRouteMeshTargetClassification.RequiredNotConnected
            : ZLinkRouteMeshTargetClassification.Unknown;
    }

    internal ZLinkRouteMeshTargetClassification ClassifyLiveRouterTarget(RoutingId targetNodeRid) =>
        Node.ClassifyLiveRouterTarget(targetNodeRid);

    public IReadOnlyCollection<ZLinkSpotActivation> Spots => _spots.Spots;

    internal bool HasPendingIsolatedCreation(IReadOnlySet<ZLinkAuthorityKey> keys) =>
        _spots.HasPendingIsolatedCreation(keys);

    internal int ActiveSpotCount => _spots.ActiveSpotCount;

    internal ZLinkEntrySpotActivation? EntrySpotActivation => _entrySpotActivation;

    internal ZLinkSpotOutboundTransport EntryOutbound =>
        _entryOutbound
        ?? throw new InvalidOperationException(
            $"SPOT node '{Name}' entry outbound transport is not initialized."
        );

    internal async ValueTask<ZLinkOneWaySubmitResult> SendToNodeAsync(
        RoutingId targetNodeRid,
        IReadOnlyList<Message> parts,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default
    )
    {
        if (targetNodeRid == Node.RoutingId)
            return await SubmitToLocalNodeAsync(parts, cancellationToken, metadata)
                .ConfigureAwait(false);

        try
        {
            await Node.SendToNodeAsync(
                    targetNodeRid,
                    parts,
                    SendFlags.None,
                    cancellationToken,
                    metadata
                )
                .ConfigureAwait(false);
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Submitted);
        }
        catch (ZlinkSubmitException failure)
        {
            return ZLinkSubmitFailureMapper.ToOneWayResult(failure, "Direct MeshNode send");
        }
        catch (ObjectDisposedException)
        {
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown);
        }
        finally
        {
            // The backend borrows these parts to build its wire frame. This
            // transport owns the originals, including rejected/cancelled sends.
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    private ValueTask<ZLinkOneWaySubmitResult> SubmitToLocalNodeAsync(
        IReadOnlyList<Message> parts,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata
    )
    {
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (_stopSource.IsCancellationRequested)
            {
                ZLinkMessageParts.DisposeAll(parts);
                return ValueTask.FromResult(
                    new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown)
                );
            }
            if (_nodeRouteDispatcher is null)
            {
                ZLinkMessageParts.DisposeAll(parts);
                return ValueTask.FromResult(
                    new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.TargetNotFound)
                );
            }
            ZLinkMeshMetadataCodec.ValidateWireMetadata(metadata);

            var received = new ZLinkBackendRouteReceived(
                parts,
                Node.RoutingId,
                spotId: null,
                requestSeq: null,
                reply: null,
                wireMetadata: metadata
            );
            if (_nodeRouteDispatcher.TryDispatch(received))
                return ValueTask.FromResult(
                    new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Submitted)
                );

            received.Dispose();
            return ValueTask.FromResult(
                new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown)
            );
        }
        catch
        {
            ZLinkMessageParts.DisposeAll(parts);
            throw;
        }
    }

    internal async ValueTask<ZLinkOneWaySubmitResult> SendToActorAsync(
        ZLinkBackendActorRef actor,
        IReadOnlyList<Message> parts,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await Node.SendToActorAsync(actor, parts, SendFlags.None, cancellationToken)
                .ConfigureAwait(false);
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Submitted);
        }
        catch (ZlinkSubmitException failure)
        {
            return ZLinkSubmitFailureMapper.ToOneWayResult(failure, "Direct MeshNode send");
        }
        catch (ObjectDisposedException)
        {
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown);
        }
    }

    internal void ObserveActorAuthority(
        ZLinkBackendActorRef actor,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration
    )
    {
        if (Node is not IZLinkBackendAuthorityObserver observer)
            throw new InvalidOperationException(
                "The MeshNode backend does not support authority fencing."
            );
        observer.ObserveActorAuthority(
            actor,
            targetNodeGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration
        );
    }

    internal async ValueTask<ZLinkBackendRouteReceived> RequestToOwnerNodeAsync(
        RoutingId targetNodeRid,
        IReadOnlyList<Message> parts,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        try
        {
            return await Node.RequestToOwnerNodeAsync(
                    targetNodeRid,
                    parts,
                    timeout,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (Exception failure)
        {
            throw CreateNodeRequestFailure(targetNodeRid, failure);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    private static Exception CreateNodeRequestFailure(RoutingId targetNodeRid, Exception failure) =>
        ZLinkRequestFailureMapper.CreateSubmitException(
            failure,
            $"Node request to '{targetNodeRid}'"
        );

    internal ValueTask<TReply> RequestToNodeDirectAsync<TReply>(
        RoutingId targetNodeRid,
        IReadOnlyList<Message> parts,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        Func<ZLinkBackendRouteReceived, TReply> decodeReply,
        Func<Exception?, Exception?> receive,
        Pb.MetadataFrame? metadata = default,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        try
        {
            return Node.RequestToNodeDirectAsync(
                targetNodeRid,
                parts,
                SendFlags.None,
                timeout,
                cancellationToken,
                decodeReply,
                Complete,
                metadata,
                requestAdmission
            );
        }
        catch (Exception failure)
        {
            var completion =
                System.Runtime.CompilerServices.AsyncValueTaskMethodBuilder<TReply>.Create();
            completion.SetException(Complete(failure)!);
            return completion.Task;
        }

        Exception? Complete(Exception? failure)
        {
            try
            {
                return receive(
                    failure is null ? null : CreateNodeRequestFailure(targetNodeRid, failure)
                );
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(parts);
            }
        }
    }

    internal ValueTask<ZLinkServiceWireCodec.ReplyRelayAckRecord> RelayRelocationReplyAsync(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.ReplyRelayRecord relay,
        ZLinkServiceWireCodec.RequestSourceFence expectedSource,
        IReadOnlyList<Message> payload,
        TimeSpan timeout,
        CancellationToken cancellationToken
    ) =>
        Node is IZLinkBackendRelocationReplyRelay backend
            ? backend.RelayRelocationReplyAsync(
                targetNodeRid,
                relay,
                expectedSource,
                payload,
                timeout,
                cancellationToken
            )
            : ValueTask.FromException<ZLinkServiceWireCodec.ReplyRelayAckRecord>(
                new NotSupportedException(
                    "The MeshNode backend does not support relocation reply relay."
                )
            );

    internal void RequestStop()
    {
        AwaitStateLane(_lane.RunAsync(RequestStopOnLane));
        _entryDispatchPump?.RequestStop();
    }

    internal void CancelActiveOperations() => AwaitStateLane(CancelActiveOperationsAsync());

    private async ValueTask CancelActiveOperationsAsync()
    {
        try
        {
            await _spots.CancelActiveOperationsAsync().ConfigureAwait(false);
        }
        finally
        {
            _entrySpotActivation?.CancelActiveOperations();
        }
    }

    private async ValueTask CloseLifecycleAsync(
        ZLinkSpotClosingDeadline deadline,
        CancellationToken forceStopToken
    )
    {
        var failures = new ZLinkFailureCollector();
        await failures
            .CaptureAsync(() => _spots.CloseLifecycleAsync(deadline, forceStopToken))
            .ConfigureAwait(false);
        if (_entrySpotActivation is { } activation)
            await failures
                .CaptureAsync(() => activation.CloseAsync(deadline, forceStopToken))
                .ConfigureAwait(false);
        failures.ThrowIfAny();
    }

    internal void DisableShutdownLinger() => Node.DisableShutdownLinger();

    public ValueTask DisposeAsync() => DisposeWithDefaultDeadlineAsync(CancellationToken.None);

    internal ValueTask ForceStopAsync(CancellationToken cancellationToken) =>
        DisposeWithDefaultDeadlineAsync(cancellationToken);

    private ValueTask DisposeWithDefaultDeadlineAsync(CancellationToken forceStopToken) =>
        DisposeAsync(
            ZLinkSpotClosingDeadline.After(
                ZLinkFrameworkMaintenanceRuntime.DefaultDeadline,
                _frameworkRegistration.TimeProvider
            ),
            forceStopToken
        );

    internal ValueTask DisposeAsync(
        ZLinkSpotClosingDeadline deadline,
        CancellationToken forceStopToken
    ) =>
        new(
            ZLinkRuntimeTaskRunner.RunDisposal(
                ref _disposeTask,
                () => DisposeCoreAsync(deadline, forceStopToken)
            )
        );

    private async Task DisposeCoreAsync(
        ZLinkSpotClosingDeadline deadline,
        CancellationToken forceStopToken
    )
    {
        var failures = new ZLinkFailureCollector();
        var reportTaskFailure = _runtime.ErrorSink.CaptureRuntimeTaskReporter();
        var deferSpotCleanup = false;
        if (_peerOwnerValues is { } peerOwnerValues && _peerOwnerPlanRefresh is { } refreshPlans)
        {
            peerOwnerValues.TargetEligibilityChanged -= refreshPlans;
            _peerOwnerValues = null;
            _peerOwnerPlanRefresh = null;
        }
        failures.Capture(DetachManualConnections);
        if (_services.GetService<ZLinkLocationRuntime>() is { } locations)
        {
            if (_userSpotOperationTarget is not null)
                locations.OwnerLeaseRenewed -= _userSpotOperationTarget.OnOwnerLeaseRenewed;
            if (_actorOperationTarget is not null)
                locations.OwnerLeaseRenewed -= _actorOperationTarget.OnOwnerLeaseRenewed;
            if (_instanceSpotActivationTarget is not null)
                locations.OwnerLeaseRenewed -= _instanceSpotActivationTarget.OnOwnerLeaseRenewed;
        }
        async Task CloseAndStopAsync()
        {
            try
            {
                await CloseLifecycleAsync(deadline, forceStopToken).ConfigureAwait(false);
            }
            finally
            {
                try
                {
                    await _spots.RequestStopAsync().ConfigureAwait(false);
                }
                finally
                {
                    _entrySpotActivation?.RequestStop();
                }
            }
        }

        var lifecycleTask = CloseAndStopAsync();
        await failures
            .CaptureAsync(async () =>
            {
                try
                {
                    await lifecycleTask.WaitAsync(forceStopToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (forceStopToken.IsCancellationRequested)
                {
                    deferSpotCleanup = true;
                    await _spots.CloseCreationAdmissionAsync().ConfigureAwait(false);
                    _ = CompleteDeferredSpotCleanupAsync(
                        lifecycleTask,
                        deadline,
                        forceStopToken,
                        reportTaskFailure
                    );
                    throw;
                }
                finally
                {
                    RequestStop();
                    if (deferSpotCleanup)
                        await CancelActiveOperationsAsync().ConfigureAwait(false);
                }
            })
            .ConfigureAwait(false);
        if (_entryDispatchPump is { } entryDispatchPump)
            await CaptureAsync(entryDispatchPump.DisposeAsync).ConfigureAwait(false);
        await CaptureAsync(_taskRunner.StopAsync).ConfigureAwait(false);
        if (!deferSpotCleanup)
            await CaptureAsync(() => _spots.DisposeAsync(deadline, forceStopToken))
                .ConfigureAwait(false);
        await CaptureAsync(_bundles.DisposeAsync).ConfigureAwait(false);
        if (!deferSpotCleanup)
            await CaptureAsync(DisposeEntrySpotAsync).ConfigureAwait(false);
        // The node owns terminal completion drain. An expired host deadline
        // must not detach that infrastructure cleanup with application work.
        await failures
            .CaptureAsync(
                forceStopToken.CanBeCanceled
                    ? () => Node.ForceStopAsync(forceStopToken)
                    : () =>
                        Node.DisposeAsync(() =>
                            deadline.MonotonicTime
                            - _frameworkRegistration.TimeProvider.GetElapsedTime(
                                0,
                                _frameworkRegistration.TimeProvider.GetTimestamp()
                            )
                        )
            )
            .ConfigureAwait(false);
        failures.ThrowIfAny();
        AwaitStateLane(_lane.RunAsync(DisposeStopSourceOnLane));
        return;

        async Task CompleteDeferredSpotCleanupAsync(
            Task closeTask,
            ZLinkSpotClosingDeadline closeDeadline,
            CancellationToken cancellationToken,
            Action<string, Exception> reportFailure
        )
        {
            try
            {
                await closeTask.ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                reportFailure("spot-node-dispose", exception);
            }

            try
            {
                await _spots.DisposeAsync(closeDeadline, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                reportFailure("spot-node-dispose", exception);
            }

            try
            {
                await DisposeEntrySpotAsync().ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                reportFailure("spot-node-dispose", exception);
            }
        }

        ValueTask CaptureAsync(Func<ValueTask> cleanup) =>
            failures.CaptureAsync(async () =>
            {
                var task = cleanup().AsTask();
                try
                {
                    await task.WaitAsync(forceStopToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (forceStopToken.IsCancellationRequested)
                {
                    _ = task.ContinueWith(
                        completed =>
                        {
                            if (completed.Exception is { } exception)
                                reportTaskFailure("spot-node-dispose", exception);
                        },
                        CancellationToken.None,
                        TaskContinuationOptions.OnlyOnFaulted
                            | TaskContinuationOptions.ExecuteSynchronously,
                        TaskScheduler.Default
                    );
                    throw;
                }
            });
    }

    internal void OwnManualConnectionAttachment(IDisposable attachment)
    {
        ArgumentNullException.ThrowIfNull(attachment);
        var (previous, dispose) = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_disposeTask is not null)
                    return ((IDisposable?)null, true);

                var previous = _manualConnectionAttachment;
                _manualConnectionAttachment = attachment;
                return (previous, false);
            })
        );
        previous?.Dispose();
        if (!dispose)
            return;
        attachment.Dispose();
        throw new ObjectDisposedException(nameof(ZLinkSpotNodeRuntime));
    }

    private void DetachManualConnections()
    {
        var attachment = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                var attachment = _manualConnectionAttachment;
                _manualConnectionAttachment = null;
                return attachment;
            })
        );
        attachment?.Dispose();
    }

    private void RequestStopOnLane()
    {
        if (_stopSourceDisposed)
            return;
        _stopSource.Cancel();
    }

    private void DisposeStopSourceOnLane()
    {
        if (_stopSourceDisposed)
            return;
        _stopSource.Dispose();
        _stopSourceDisposed = true;
    }

    /// <summary>
    /// Runs the MeshNode startup steps that act for this host's owner lease:
    /// the owner fence on the backend, the descriptor claim, the Entry Spot
    /// location and recovery, manual peer resolution and ingress activation.
    /// Location runtime §5: a host that finished startup without a lease runs
    /// these steps only after its heartbeat claims the lease. Publishing
    /// <see cref="LocalRequestSource"/> marks the step complete; a failed
    /// attempt is retried by the next one, and a claimed descriptor is not
    /// claimed again.
    /// </summary>
    internal async ValueTask<bool> StartOwnerBoundAsync()
    {
        if (Volatile.Read(ref _localRequestSource) is not null)
            return true;
        var lifecycle = _locationLifecycle;
        ZLinkServiceWireCodec.RequestSourceFence? localRequestSource = null;
        if (lifecycle is not null)
        {
            var owner = lifecycle.OwnerToken;
            var fence = InstallOwnerFence(owner);
            localRequestSource = fence;

            if (StartupState is { StoreGeneration: 0 } unclaimed)
            {
                var claim = await lifecycle
                    .WriteMeshNodeDescriptorAsync(
                        unclaimed.Descriptor,
                        Registration.RoutingId.Size > 0
                            ? ZLinkLocationWriteIntent.FixedRidNewClaim
                            : ZLinkLocationWriteIntent.NewClaim
                    )
                    .ConfigureAwait(false);
                if (claim.Status != ZLinkLocationWriteStatus.Stored)
                {
                    if (claim.Status == ZLinkLocationWriteStatus.RejectedConflict)
                        throw new ZLinkConfigurationException(
                            $"MeshNode '{Registration.SpotNodeName}' could not "
                                + $"claim its descriptor: {claim.Status}."
                        );
                    return false;
                }
                UpdateStartupState(unclaimed with { StoreGeneration = claim.Generation });
            }
        }

        await InitializeEntrySpotAsync().ConfigureAwait(false);
        await ZLinkSpotNodeInitializer
            .ResolveManualPeerRoutingIdsAsync(
                Registration,
                Registration.SpotMeshChannelName ?? Registration.SpotNodeName,
                Node.RoutingId,
                _frameworkRegistration,
                lifecycle,
                _leaseTracker
            )
            .ConfigureAwait(false);
        ZLinkSpotNodeInitializer.ConnectManualPeers(Registration, this);
        if (localRequestSource is { } installed)
            Volatile.Write(ref _localRequestSource, new(installed));
        Node.ActivateIngress();
        return true;
    }

    internal void RefreshOwnerFence(ZLinkLocationOwnerToken owner)
    {
        if (Volatile.Read(ref _localRequestSource) is not null)
            Volatile.Write(ref _localRequestSource, new(InstallOwnerFence(owner)));
    }

    private ZLinkServiceWireCodec.RequestSourceFence InstallOwnerFence(
        ZLinkLocationOwnerToken owner
    )
    {
        ((IZLinkBackendAuthorityObserver)Node).SetLocalOwnerLeaseGeneration(
            checked((ulong)owner.LeaseGeneration)
        );
        var fence = new ZLinkServiceWireCodec.RequestSourceFence(
            owner.OwnerId,
            checked((ulong)owner.LeaseGeneration),
            Node.RoutingId,
            Node.MeshStatus().LifecycleGeneration
        );
        var observer = (IZLinkBackendRequestSourceFenceObserver)Node;
        observer.SetLocalRequestSourceFence(fence);
        observer.ObserveRequestSourceFence(fence);
        return fence;
    }

    public async ValueTask InitializeEntrySpotAsync()
    {
        _entrySpot ??= Node.EntrySpot();
        if (!string.IsNullOrEmpty(EntrySpotId))
            _entrySpot.SetRoutingId(ZLinkSpotId.ToNativeRoutingId(EntrySpotId));
        await TrackEntrySpotLocationAsync().ConfigureAwait(false);
        if (_instanceSpotActivationTarget is not null)
            await _instanceSpotActivationTarget
                .ReleaseEndedCreationsAsync(_stopSource.Token)
                .ConfigureAwait(false);
        _entryOutbound ??= new ZLinkSpotOutboundTransport(_entrySpot, _stopSource.Token);
        if (Registration.EntrySpotType is null)
        {
            if (ShouldAttachActorDispatchPump())
            {
                _entryDispatchPump = new ZLinkEntrySpotDispatchPump(
                    _runtime,
                    null,
                    _taskRunner,
                    ZLinkFrameworkRuntime.ResolveSpotNodeMeshName(this)
                );
                _entryDispatchPump.Attach(_entrySpot);
                if (Interlocked.Exchange(ref _entrySpotMetricActive, 1) == 0)
                    ZLinkRuntimeMetrics.RecordSpotCreated(Registration.SpotNodeName, "entry");
            }

            return;
        }

        var entrySpot = _entrySpot;

        var activation = await CreateEntrySpotActivationAsync(entrySpot).ConfigureAwait(false);
        if (activation is not null)
        {
            if (_entrySpotActivation is not null)
                throw new InvalidOperationException(
                    $"SPOT node '{Registration.SpotNodeName}' already has an Entry Spot activation."
                );

            _entrySpotActivation = activation;
        }

        _entryDispatchPump = new ZLinkEntrySpotDispatchPump(
            _runtime,
            activation,
            _taskRunner,
            ZLinkFrameworkRuntime.ResolveSpotNodeMeshName(this)
        );
        _entryDispatchPump.Attach(entrySpot);
        if (Interlocked.Exchange(ref _entrySpotMetricActive, 1) == 0)
            ZLinkRuntimeMetrics.RecordSpotCreated(Registration.SpotNodeName, "entry");
    }

    public ZLinkSpotMonitoringSnapshot GetMonitoringSnapshot()
    {
        return _monitoringSnapshots.MonitorStatus();
    }

    internal IReadOnlyList<ZLinkInstanceSpotTypeSnapshot> GetInstanceSpotMonitoringSnapshots()
    {
        if (Registration.InstanceSpotFactories.Count == 0)
            return Array.Empty<ZLinkInstanceSpotTypeSnapshot>();

        var activationTarget =
            _instanceSpotActivationTarget
            ?? throw new InvalidOperationException(
                $"MeshNode '{Name}' has Instance Spot factories without an activation target."
            );
        return Registration
            .InstanceSpotFactories.Keys.Order(StringComparer.Ordinal)
            .Select(stableType =>
            {
                var catalog = _spots.InstanceSpotSnapshot(stableType);
                var operations = activationTarget.MonitoringSnapshot(stableType);
                return new ZLinkInstanceSpotTypeSnapshot(
                    stableType,
                    catalog.ActiveCount,
                    catalog.ActivatingCount,
                    catalog.ClosingCount,
                    operations.PendingMessageCount,
                    operations.PendingByteCount,
                    operations.LastActivationOutcome
                );
            })
            .ToArray();
    }

    public ZLinkSpotPublisherBundle GetOrCreatePublisherBundle(string channelName)
    {
        return AwaitStateLane(_bundles.GetOrCreatePublisherBundleAsync(channelName));
    }

    public async ValueTask<ZLinkSpotCreateResult> CreateAsync(
        Type spotType,
        ZLinkMessage request,
        CancellationToken cancellationToken
    )
    {
        return await _spots.CreateAsync(spotType, request, cancellationToken);
    }

    public async ValueTask<ZLinkSpotCreateResult> GetOrCreateAsync(
        Type spotType,
        string requestedSpotId,
        ZLinkMessage request,
        CancellationToken cancellationToken
    )
    {
        return await _spots.GetOrCreateAsync(spotType, requestedSpotId, request, cancellationToken);
    }

    internal ValueTask DiscardLocationExecutionAsync(
        ZLinkSpotActivation activation,
        Func<ValueTask> discardMembers,
        CancellationToken generationShutdown
    ) => _spots.DiscardLocationExecutionAsync(activation, discardMembers, generationShutdown);

    public ValueTask<ZLinkSpotInfo?> GetAsync(string spotId, CancellationToken cancellationToken)
    {
        return _spots.GetAsync(spotId, cancellationToken);
    }

    public ValueTask<IReadOnlyList<ZLinkSpotInfo>> ListAsync(CancellationToken cancellationToken)
    {
        return _spots.ListAsync(cancellationToken);
    }

    public async ValueTask<bool> CloseAsync(string spotId, CancellationToken cancellationToken)
    {
        return await _spots.CloseAsync(spotId, cancellationToken);
    }

    internal ValueTask<bool> CloseAsync(
        string spotId,
        ulong objectGeneration,
        CancellationToken cancellationToken
    ) => _spots.CloseAsync(spotId, objectGeneration, cancellationToken);

    internal async ValueTask<ZLinkSpotDrainResult> TryDrainSpotsAsync(
        bool relocate,
        bool hostShutdown,
        ZLinkRelocationTargetSelection selection,
        ZLinkSpotRelocationPhase phase,
        DateTimeOffset absoluteDeadline,
        CancellationToken cancellationToken
    )
    {
        if (relocate)
            return await _spots
                .TryRelocateForRetireAsync(selection, phase, cancellationToken, absoluteDeadline)
                .ConfigureAwait(false);
        return new ZLinkSpotDrainResult(
            await _spots
                .TryDrainAsync(hostShutdown, absoluteDeadline, cancellationToken)
                .ConfigureAwait(false),
            0,
            null,
            ZLinkRelocationCommitKnowledge.NotCommitted,
            true
        );
    }

    public ValueTask<bool> ConnectPeerAsync(string endpoint, CancellationToken cancellationToken)
    {
        return _peerConnector.ConnectPeerAsync(endpoint, cancellationToken);
    }

    public ValueTask<bool> ConnectPeerAsync(
        RoutingId peerRid,
        string endpoint,
        CancellationToken cancellationToken
    )
    {
        _peerConnections.RetainManualPeerRid(endpoint, peerRid);
        return _peerConnector.ConnectPeerAsync(peerRid, endpoint, cancellationToken);
    }

    public void DisconnectPeer(string endpoint)
    {
        _peerConnector.Disconnect(endpoint);
    }

    public void DisconnectPeerManual(string endpoint) =>
        _peerConnector.DisconnectPeerManual(endpoint);

    public void DisconnectPeerManual(string endpoint, RoutingId peerRid)
    {
        _peerConnections.RetainManualPeerRid(endpoint, peerRid);
        _peerConnector.DisconnectPeerManual(endpoint);
    }

    public bool ConnectPeerAuto(
        RoutingId? peerRid,
        string endpoint,
        string expectedSecurityIdentity,
        ulong expectedLifecycleGeneration
    ) =>
        _peerConnector.ConnectPeerAuto(
            peerRid,
            endpoint,
            expectedSecurityIdentity,
            expectedLifecycleGeneration
        );

    internal void ObservePeerExpectation(ZLinkAutoConnectTarget target)
    {
        if (target.NodeRid.IsEmpty)
            return;
        Node.SetPeerExpectation(
            target.NodeRid,
            target.Endpoint,
            ZLinkTransportSecurityIdentity.ToAdmissionIdentity(target.SecurityIdentity),
            target.LifecycleGeneration
        );
    }

    internal void ForgetPeerExpectation(ZLinkAutoConnectTarget target)
    {
        if (target.NodeRid.IsEmpty)
            return;
        Node.RemovePeerExpectation(target.NodeRid, target.Endpoint);
    }

    internal void ObserveRequestSourceFence(ZLinkAutoConnectTarget target)
    {
        if (
            target.NodeRid.IsEmpty
            || target.LifecycleGeneration == 0
            || string.IsNullOrWhiteSpace(target.OwnerId)
            || target.OwnerLeaseGeneration <= 0
        )
            return;
        if (Node is IZLinkBackendRequestSourceFenceObserver observer)
            observer.ObserveRequestSourceFence(
                new ZLinkServiceWireCodec.RequestSourceFence(
                    target.OwnerId,
                    checked((ulong)target.OwnerLeaseGeneration),
                    target.NodeRid,
                    target.LifecycleGeneration
                )
            );
    }

    internal void PruneMissingOwners()
    {
        if (
            Node
            is Zlink.Framework.Runtime.Backend.DotNet.Wrappers.ZLinkBackendSpotNodeWrapper wrapper
        )
            wrapper.NativeNode.PruneMissingOwners();
    }

    private bool IsAuthenticatedRelocationReplyCoordinator(
        ZLinkServiceWireCodec.RelocationCoordinatorFence coordinator
    )
    {
        var observed =
            coordinator.NodeRid == Node.RoutingId
                ? LocalSessionOwner
                : (Node as IZLinkBackendRequestSourceFenceObserver)?.ResolveRequestSourceFence(
                    coordinator.NodeRid,
                    coordinator.NodeGeneration
                );
        return observed
            == new ZLinkServiceWireCodec.RequestSourceFence(
                coordinator.OwnerId,
                coordinator.LeaseGeneration,
                coordinator.NodeRid,
                coordinator.NodeGeneration
            );
    }

    public void DisconnectPeerLifetime(
        RoutingId peerRid,
        string endpoint,
        ulong lifecycleGeneration
    ) => Node.DisconnectPeerLifetime(peerRid, endpoint, lifecycleGeneration);

    public bool DisconnectPeerAuto(string endpoint) => _peerConnector.DisconnectPeerAuto(endpoint);

    internal bool DisconnectPeerAuto(RoutingId peerRid, string endpoint) =>
        _peerConnector.DisconnectPeerAuto(peerRid, endpoint);

    internal bool DisconnectPeerBeforeAdmission(ZLinkAutoConnectTarget target) =>
        _peerConnector.DisconnectPeerBeforeAdmission(
            target.NodeRid,
            target.Endpoint,
            target.LifecycleGeneration
        );

    private async ValueTask<ZLinkEntrySpotActivation?> CreateEntrySpotActivationAsync(
        IZLinkBackendSpot entrySpot
    )
    {
        if (Registration.EntrySpotType is null)
            return null;

        var scope = _services.CreateAsyncScope();
        ZLinkEntrySpotActivation? activation = null;
        try
        {
            activation = new ZLinkEntrySpotActivation(
                _runtime,
                _services,
                scope,
                entrySpot,
                EntrySpotId,
                Registration.EntrySpotType,
                Node.RoutingId,
                Registration.SpotNodeName,
                Registration.SpotMeshChannelName ?? Registration.SpotNodeName,
                _frameworkRegistration.DefaultRequestTimeout,
                EntryOutbound,
                _timerScheduler
            );
            activation.InitializeRuntimeResources();
            foreach (var handler in _frameworkRegistration.ScannedHandlerCatalog.SpotHandlers)
                await activation
                    .ApplyScannedHandlerAsync(handler, _stopSource.Token)
                    .ConfigureAwait(false);

            activation.Configure();
            await activation.InitializeAsync(_stopSource.Token).ConfigureAwait(false);
            return activation;
        }
        catch (Exception initializationFailure)
        {
            try
            {
                if (activation is null)
                    await scope.DisposeAsync().ConfigureAwait(false);
                else
                    await activation.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception cleanupFailure)
            {
                throw new AggregateException(initializationFailure, cleanupFailure);
            }

            throw;
        }
    }

    // Wires inbound node-route (NodeSend/NodeRequest) and channel-membership
    // (ChannelSend/ChannelRequest) dispatch to the MeshNode builder's registered
    // handlers. Idempotent; a node with no such handlers registers no sink and its
    // node/channel records are released by the pump.
    private void WireNodeRouteDispatch()
    {
        if (_nodeRouteDispatcher is not null)
            return;

        _nodeRouteDispatcher = ZLinkMeshNodeRouteDispatcher.Create(
            _services,
            _frameworkRegistration,
            Registration,
            _runtime,
            _taskRunner
        );
        if (_nodeRouteDispatcher is not null)
            Node.OnNodeRoute(_nodeRouteDispatcher.DispatchBatchAsync, _taskRunner);
    }

    private bool ShouldAttachActorDispatchPump()
    {
        return Registration.Router is not null && Registration.ActorFactories.Count > 0;
    }

    private async ValueTask DisposeEntrySpotAsync()
    {
        if (_entrySpot is null)
            return;

        var failures = new List<Exception>();
        if (_entrySpotActivation is { } activation)
        {
            await CaptureAsync(activation.DisposeAsync).ConfigureAwait(false);
        }

        if (_entryOutbound is { } outbound)
        {
            await CaptureAsync(outbound.DisposeAsync).ConfigureAwait(false);
            _entryOutbound = null;
        }

        await CaptureAsync(_entrySpot.DisposeAsync).ConfigureAwait(false);
        if (Interlocked.Exchange(ref _entrySpotMetricActive, 0) != 0)
            ZLinkRuntimeMetrics.RecordSpotClosed(Registration.SpotNodeName, "entry");
        if (failures.Count == 1)
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failures[0]).Throw();
        if (failures.Count > 1)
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
                failures.Add(exception);
            }
        }
    }

    private async ValueTask TrackEntrySpotLocationAsync()
    {
        if (_locationLifecycle is null || string.IsNullOrWhiteSpace(EntrySpotId))
            return;

        var nodeGeneration = Node.MeshStatus().LifecycleGeneration;
        var status = await _locationLifecycle
            .SpotLocations.ClaimAsync(
                ZLinkMeshName.FromBoundary(
                    Registration.SpotMeshChannelName ?? Registration.SpotNodeName,
                    nameof(Registration.SpotMeshChannelName)
                ),
                ZLinkSpotId.FromBoundary(EntrySpotId, nameof(EntrySpotId)),
                _entrySpot!.LifecycleGeneration,
                Registration.EntrySpotType?.FullName,
                Node.RoutingId,
                nodeGeneration,
                ZLinkSpotKind.Entry,
                _entrySpot.LifecycleGeneration,
                deactivate: null,
                _stopSource.Token
            )
            .ConfigureAwait(false);
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"entry_spot_location_tracked node={Node.RoutingId} spot={EntrySpotId} spot_gen={_entrySpot.LifecycleGeneration} node_gen={nodeGeneration} authority_gen={_entrySpot.LifecycleGeneration} status={status}"
        );
        if (status != ZLinkLocationWriteStatus.Stored)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InternalFailure,
                $"Entry Spot '{EntrySpotId}' could not be tracked in the location lifecycle: {status}."
            );
    }
}

internal sealed record ZLinkSpotMonitoringSnapshot(
    ZLinkSpotNodeStatus Status,
    IReadOnlyList<ZLinkSpotNodePeerEntry> Peers,
    IReadOnlyList<ZLinkSpotNodeSubjectEntry> Subjects
);
