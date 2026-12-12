using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.Logging;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Streams;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;
using MailboxKey = Zlink.Framework.Runtime.Service.MeshMailboxKey;
using OwnedMailbox = Zlink.Framework.Runtime.Service.ZLinkMeshNodeOwnedMailbox;
using Peer = Zlink.Framework.Runtime.Service.ZLinkMeshPeer;
using QueuedRecord = Zlink.Framework.Runtime.Service.ZLinkMeshQueuedRecord;

namespace Zlink.Framework.Runtime.Service;

internal sealed class ZLinkManagedMeshNode : IMeshNode
{
    internal ZLinkMeshCompletionTable Completions { get; } = new();
    private Func<
        ZLinkBackendRouteReceived,
        ZLinkEnvelopeHeader,
        CancellationToken,
        ValueTask
    >? _dispatchOrderedNodeRelay;
    private const int ReceiveBatchSize = 64;
    private const int MaxInfrastructureControlParts = 64;
    private const long MaxInfrastructureControlBytes = 256 * 1024;
    private const long MaxInfrastructurePayloadBytes = 4_294_966_774L;
    private static readonly TimeSpan DefaultInboundOperationShutdownTimeout = TimeSpan.FromSeconds(
        2
    );
    private static readonly TimeSpan RelocationStateAssemblyTimeout = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan DefaultRemoteUserSpotTerminalRetention = TimeSpan.FromMinutes(
        5
    );
    private const PollEventFlags InfrastructurePollEvents =
        PollEventFlags.PollErr
        | PollEventFlags.PollOut
        | PollEventFlags.PollCompletion
        | PollEventFlags.PollRoute
        | PollEventFlags.PollConnect;
    private const nuint RawSocketPollerSlot = 1;
    private const nuint NativeMonitorPollerSlot = 3;
    private const int ReceivePollSourceCount = 2;

    private readonly IContext _context;
    private readonly string _meshName;
    private readonly TimeSpan _remoteUserSpotTerminalRetention;
    private readonly TimeSpan _inboundOperationShutdownTimeout;
    private readonly ZLinkDeadlineClock _deadlineClock;
    private readonly ILogger<ZLinkManagedMeshNode>? _logger;
    private readonly ZLinkTelemetrySubmission _telemetrySubmission;
    private readonly TimeProvider _deadlineTimeProvider;
    private readonly ZLinkApplicationJobQueue? _applicationJobQueue;
    internal Func<
        ReplySubmitOperation,
        ServiceWireConstants.Command?,
        SubmitResult?
    >? NativeTerminalReplySubmitOverride { get; set; }
    internal readonly ZLinkStateLane _lane = new();
    private readonly ZLinkStateLane _operationLane;
    internal readonly ZLinkStateLane _inboundOperationLane = new();
    private readonly ZLinkStateLane _remoteUserSpotLane = new();
    private readonly ZLinkStateLane _remoteActorCreateLane = new();
    private readonly object _socketGate = new();
    internal readonly ConcurrentExclusiveSchedulerPair _routedSubmitScheduler;

    // Accessed only in exclusive routed scheduler turns.
    private readonly Dictionary<ServiceWireCodec.Text8, Task> _boundSessionSendTails = new();
    private readonly Func<ISocketMonitor, ISocketMonitor>? _decorateSocketMonitor;
    private readonly Func<IPoller> _receivePollerFactory;
    private readonly Dictionary<ZLinkChannelName, uint> _channels = new();
    private readonly Dictionary<ulong, ZLinkMeshConnectionIntent> _peersByIntent = new();
    internal readonly Dictionary<RoutingId, Peer> _peersByRid;
    private readonly Dictionary<RoutingId, ZLinkMeshPeerExpectation> _peerExpectations = new();
    private readonly Dictionary<RoutingId, EndedAdmission> _endedAdmissions = new();

    internal event Func<RoutingId, Action?>? PeerConnectionIntentRemoved;
    internal readonly ZLinkMeshSelectedRoutes _selectedRoutes = new();
    private IReadOnlyList<ConnectionAttempt> _connectionAttempts = Array.Empty<ConnectionAttempt>();
    internal ConcurrentDictionary<MailboxKey, OwnedMailbox> _ownedMailboxes = new();

    // True means ready; false reserves that owner until its claim is released.
    // Enqueue only adds absent owners, so it cannot release an existing reservation.
    internal ConcurrentDictionary<MailboxKey, bool> _readyMailboxes = new();
    internal readonly ConcurrentDictionary<ulong, PendingOperation> _operations = new();
    private readonly ZLinkDeadlineIndex<PendingOperation> _operationDeadlines = new(
        ZLinkRequestDeadlineIndex.DefaultRotation.Ticks
    );
    private long _nextDeadlineVisitTicks = long.MaxValue;
    private readonly Func<TimeSpan> _expireOperations;

    // Start of the receive owner's current deadline management turn.
    private TimeSpan _deadlineVisitStartedAt;
    private readonly ConcurrentDictionary<ZLinkSpotId, ZLinkManagedSpot> _spots = new();
    private readonly ConcurrentDictionary<ZLinkActorId, ManagedActor> _actors = new();
    private readonly ConcurrentDictionary<
        RemoteUserSpotOperationKey,
        RemoteUserSpotInvocation
    > _remoteUserSpotOperations = new();
    private readonly ConcurrentDictionary<
        RemoteActorCreateOperationKey,
        RemoteActorCreateInvocation
    > _remoteActorCreateOperations = new();
    private readonly ConcurrentDictionary<
        PendingReplyRelayKey,
        PendingReplyRelay
    > _pendingReplyRelays = new();
    private readonly ConcurrentDictionary<
        PendingRelocationPrepareKey,
        PendingRelocationPrepare
    > _pendingRelocationPrepares = new();

    //  Inbound direct-transfer assemblies (spec 28 §4.3), keyed by the exact
    //  relocation and attempt; their owner validates the declared identity.
    //  Registered synchronously when command 40 arrives so command 52 chunks on the same
    //  ordered connection always find their assembly.
    private readonly ConcurrentDictionary<
        (ZLinkServiceWireCodec.RelocationWireId RelocationId, ulong TargetAttemptGeneration),
        InboundRelocationPreparation
    > _inboundRelocationAssemblies = new();

    //  Per-peer and node-wide in-flight relocation chunk budgets
    //  (spec 28 §5.3). Lazily built from the configured budget values.
    private readonly ConcurrentDictionary<
        RoutingId,
        ZLinkRelocationTransferBudget
    > _relocationPeerBudgets = new();
    private ZLinkRelocationTransferBudget? _relocationNodeBudget;
    internal readonly ConcurrentDictionary<
        PendingSessionRelocationKey,
        PendingSessionRelocationSeal
    > _pendingSessionRelocationSeals = new();
    internal readonly ConcurrentDictionary<
        PendingSessionRelocationKey,
        PendingSessionRelocationSeal
    > _sessionRelocationSealReplyTerminals = new();
    private readonly ConcurrentDictionary<
        ObservedSpotAuthorityKey,
        ObservedAuthority
    > _observedSpotAuthorities = new();
    private readonly ConcurrentDictionary<
        ObservedActorAuthorityKey,
        ObservedAuthority
    > _observedActorAuthorities = new();

    // This is the sole storage for node state and monitor membership. The lane
    // replaces the immutable pair; event publication only observes that pair.
    private Tuple<RawMeshMonitor[], MeshNodeState> _monitorState = new([], MeshNodeState.Created);
    internal readonly HashSet<Task> _inboundOperations = [];
    private readonly Dictionary<ControlSendKey, ControlSendState> _controlSends = [];

    // Written on the inbound-operation lane; the deadline owner only observes it.
    private const long NoAdmissionActivityTicks = -1;
    internal long _admissionActivityTicks = NoAdmissionActivityTicks;
    private readonly ulong _lifecycleGeneration = NewNonZeroToken();

    // Observation-only tracer (spec 26/27). Wired by the framework
    // host through the backend seam; a gate-less standalone node keeps the
    // historical always-on behavior.
    private volatile ZLinkMessageFlowTracer? _flow;

    private volatile ZLinkDispatchErrorReporter? _logicalMulticastDispatchErrors;
    private string? _logicalMulticastMeshName;

    // Spec 30 §14 step 1: the host's shutdown admission seal, consulted before
    // this node starts or accepts peer admission (Hello). The host drain gate owns the
    // seal; a gate-less standalone node keeps admitting peers.
    private volatile Func<bool>? _peerAdmissionSealed;

    internal IRouterSocket? _socket;
    private IAsyncDisposable? _receiveFlowRegistration;
    private ISocketMonitor? _socketMonitor;
    internal ZLinkProcessExecutionPool.ReceiveSource? _poller;
    private CancellationTokenSource? _stop;
    private Task? _receiveLoop;
    private Task? _disposeTask;
    private Func<MeshReadyDomains, MeshReadyDomains>? _readyHandler;
    private Func<MeshReceiveRecord, IReadOnlyList<Message>, bool>? _completionHandler;
    private IUserSpotOperationTarget? _userSpotOperationTarget;
    private IActorCreateOperationTarget? _actorCreateOperationTarget;
    private IActorDestroyOperationTarget? _actorDestroyOperationTarget;
    private IActorMessageFollowIngressTarget? _actorMessageFollowIngressTarget;
    private Action<
        RoutingId,
        ZLinkServiceWireCodec.MessageFollowRecord
    >? _messageFollowNotificationHandler;
    private Action<
        RoutingId,
        ZLinkServiceWireCodec.BoundSessionReplacedRecord
    >? _boundSessionReplacedNotificationHandler;
    private Func<
        RoutingId,
        ServiceWireCodec.BoundSessionSend36,
        byte[],
        ValueTask
    >? _boundSessionSendHandler;
    private IInstanceSpotActivationTarget? _instanceSpotActivationTarget;
    private IRelocationReplyRelayTarget? _relocationReplyRelayTarget;
    private volatile ICanonicalRelocationTarget? _canonicalRelocationTarget;
    private ISessionRelocationBarrierTarget? _sessionRelocationBarrierTarget;
    private RoutingId _routingId;
    private ZLinkManagedSpot? _entrySpot;
    private ZLinkMeshNodeObjectRole _objectRole;
    private string _bindEndpoint = string.Empty;
    private string _advertisedEndpoint = string.Empty;
    private MeshNodeState _state
    {
        get => Volatile.Read(ref _monitorState).Item2;
        set => Volatile.Write(ref _monitorState, new(_monitorState.Item1, value));
    }
    private ulong _descriptorRevision = 1;
    private ulong _nextIntent;
    private ulong _nextOperation;
    private ulong _nextActorGeneration;
    private ulong _nextSpotGeneration;
    private ulong _nextAuthorityOwnerGeneration;
    private long _localOwnerLeaseGeneration = 1;
    private ZLinkServiceWireCodec.RequestSourceFence _localRequestSourceFence;
    internal readonly ZLinkMeshChannelSelection _channelSelection = new();

    // Completed by the receive loop whenever an admission/descriptor change
    // rebuilds the channel target snapshot. Direct channel requests wait on
    // this edge instead of racing the initial Hello/Admit exchange.
    private TaskCompletionSource _channelSelectionChanged = new(
        TaskCreationOptions.RunContinuationsAsynchronously
    );
    private long _queuedMessages;
    private long _queuedBytes;
    internal ZLinkApplicationJobQueueLease? _reservedRawApplicationAdmission;
    internal RawMulticastFanout? _pendingRawMulticast;
    private int _readyPosted;
    private bool IsDisposing => Volatile.Read(ref _disposeTask) is not null;
    private bool _inboundOperationAdmissionClosed;
    private ulong _activeSocketGeneration;

    internal ZLinkManagedMeshNode(
        IContext context,
        string meshName,
        TimeSpan? remoteUserSpotTerminalRetention = null,
        TimeSpan? inboundOperationShutdownTimeout = null,
        TimeProvider? deadlineTimeProvider = null,
        ZLinkApplicationJobQueue? applicationJobQueue = null,
        Func<ReplySubmitOperation, SubmitResult>? nativeTerminalReplySubmitOverride = null,
        TaskScheduler? routedSubmitScheduler = null,
        Func<ISocketMonitor, ISocketMonitor>? decorateSocketMonitor = null,
        ILogger<ZLinkManagedMeshNode>? logger = null,
        Func<IPoller>? receivePollerFactory = null,
        IRouterSocket? directRequestSocket = null,
        ZLinkStateLane? operationLane = null,
        Dictionary<RoutingId, Peer>? peersByRid = null,
        ZLinkTelemetrySubmission? telemetrySubmission = null
    )
    {
        _context = context ?? throw new ArgumentNullException(nameof(context));
        _peersByRid = peersByRid ?? new();
        ArgumentException.ThrowIfNullOrWhiteSpace(meshName);
        if (remoteUserSpotTerminalRetention is { } retention && retention < TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(remoteUserSpotTerminalRetention));
        if (
            inboundOperationShutdownTimeout is { } shutdownTimeout
            && shutdownTimeout <= TimeSpan.Zero
        )
            throw new ArgumentOutOfRangeException(nameof(inboundOperationShutdownTimeout));
        _meshName = meshName;
        _remoteUserSpotTerminalRetention =
            remoteUserSpotTerminalRetention ?? DefaultRemoteUserSpotTerminalRetention;
        _inboundOperationShutdownTimeout =
            inboundOperationShutdownTimeout ?? DefaultInboundOperationShutdownTimeout;
        _deadlineTimeProvider = deadlineTimeProvider ?? TimeProvider.System;
        _deadlineClock = new ZLinkDeadlineClock(_deadlineTimeProvider);
        _expireOperations = ExpireOperationsUnderOwner;
        _applicationJobQueue = applicationJobQueue;
        NativeTerminalReplySubmitOverride = nativeTerminalReplySubmitOverride is null
            ? null
            : (reply, _) => nativeTerminalReplySubmitOverride(reply);
        _routedSubmitScheduler = new ConcurrentExclusiveSchedulerPair(
            routedSubmitScheduler ?? TaskScheduler.Default,
            maxConcurrencyLevel: 1
        );
        _decorateSocketMonitor = decorateSocketMonitor;
        _receivePollerFactory = receivePollerFactory ?? Systems.Zlink.Zlink.CreatePoller;
        _logger = logger;
        _telemetrySubmission = telemetrySubmission ?? new ZLinkTelemetrySubmission();
        _operationLane = operationLane ?? new();
        _socket = directRequestSocket;
        _activeSocketGeneration = directRequestSocket is null ? 0 : _lifecycleGeneration;
    }

    public RoutingId RoutingId => _routingId;
    internal int PendingOperationCount => _operations.Count;
    internal string MeshName => _meshName;
    internal CancellationToken ReceiveStopToken => _stop?.Token ?? CancellationToken.None;
    internal bool HasReservedRawApplicationAdmission =>
        Volatile.Read(ref _reservedRawApplicationAdmission) is not null;
    internal ZLinkSocketConfig RouterSocketConfig { get; set; } = new();
    public ulong RouterHighWaterMark
    {
        get => RouterSocketConfig.SendHighWaterMark;
        set => RouterSocketConfig.SendHighWaterMark = value;
    }
    public ulong RouterReceiveHighWaterMark
    {
        get => RouterSocketConfig.ReceiveHighWaterMark;
        set => RouterSocketConfig.ReceiveHighWaterMark = value;
    }

    //  Direct-transfer relocation options (spec 28 §4.2/§5.3), snapshotted
    //  from ZLinkLocationOptions at host startup.
    public long RelocationPayloadChunkLimit { get; set; } = 256 * 1024;
    public long RelocationInFlightPayloadBudget { get; set; } = 16 * 1024 * 1024;
    public long RelocationNodeInFlightPayloadBudget { get; set; }
    public TimeSpan? ReceiveTimeout { get; set; }

    public void SetRoutingId(RoutingId routingId)
    {
        ThrowIfStarted();
        if (routingId.IsEmpty)
            throw new ArgumentException("Routing id is required.", nameof(routingId));
        _routingId = routingId;
    }

    internal void SetFlowTracer(ZLinkMessageFlowTracer flow)
    {
        ArgumentNullException.ThrowIfNull(flow);
        _flow = flow;
    }

    internal void SetLogicalMulticastDispatchErrors(
        ZLinkDispatchErrorReporter reporter,
        string meshName
    )
    {
        ArgumentNullException.ThrowIfNull(reporter);
        ArgumentException.ThrowIfNullOrWhiteSpace(meshName);
        _logicalMulticastDispatchErrors = reporter;
        _logicalMulticastMeshName = meshName;
    }

    internal void SetPeerAdmissionSealGate(Func<bool> sealedForShutdown)
    {
        ArgumentNullException.ThrowIfNull(sealedForShutdown);
        _peerAdmissionSealed = sealedForShutdown;
    }

    public void SetObjectRole(ZLinkMeshNodeObjectRole objectRole)
    {
        ThrowIfStarted();
        if (!Enum.IsDefined(objectRole))
            throw new ArgumentOutOfRangeException(nameof(objectRole));
        _objectRole = objectRole;
    }

    public void SetBind(string endpoint)
    {
        ThrowIfStarted();
        ArgumentException.ThrowIfNullOrWhiteSpace(endpoint);
        _bindEndpoint = endpoint;
        _advertisedEndpoint = endpoint;
    }

    public void SetAdvertisedEndpoint(string endpoint)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpoint);
        RunState(() =>
        {
            ThrowIfDisposed();
            _advertisedEndpoint = endpoint;
        });
    }

    public void Start()
    {
        Func<ValueTask>? cleanupFailure = null;
        RunState(() =>
        {
            ThrowIfDisposed();
            if (_state != MeshNodeState.Created)
                return;
            if (_routingId.IsEmpty)
                throw new InvalidOperationException(
                    "A MeshNode routing id is required before Start."
                );
            if (_bindEndpoint.Length == 0)
            {
                _bindEndpoint = $"inproc://zlink-framework-{Guid.NewGuid():N}";
                if (_advertisedEndpoint.Length == 0)
                    _advertisedEndpoint = _bindEndpoint;
            }

            var socket = _context.CreateRouterSocket();
            ISocketMonitor? socketMonitor = null;
            ZLinkProcessExecutionPool.ReceiveSource? poller = null;
            IAsyncDisposable? receiveFlowRegistration = null;
            try
            {
                socket.Options.Mandatory = true;
                socket.Options.Handover = true;
                socket.Options.Linger = TimeSpan.Zero;
                // RouteMesh has no Framework message-size contract. Explicitly
                // disable the native inbound cap instead of relying on the
                // binding or Core default.
                socket.Options.MaxMessageSize = -1;
                ZLinkBackendSocketOptionsMapper.ApplyHighWaterMarks(
                    socket.Options,
                    RouterSocketConfig
                );
                if (ReceiveTimeout is { } receiveTimeout)
                    socket.Options.ReceiveTimeout = receiveTimeout;
                socket.SetRoutingId(_routingId);
                if (_applicationJobQueue is not null)
                {
                    receiveFlowRegistration =
                        _applicationJobQueue.RegisterReceiveFlowSocketUnapplied(
                            socket,
                            socket.SetReceiveFlowState
                        );
                    _applicationJobQueue.ApplyReceiveFlowRegistration(
                        socket,
                        receiveFlowRegistration
                    );
                }
                var configuredBindEndpoint = _bindEndpoint;
                socket.Bind(configuredBindEndpoint);
                _bindEndpoint = socket.Options.LastEndpoint;
                if (
                    string.Equals(
                        _advertisedEndpoint,
                        configuredBindEndpoint,
                        StringComparison.Ordinal
                    )
                )
                    _advertisedEndpoint = _bindEndpoint;

                var nativeMonitor = socket.MonitorOpen(
                    SocketEvent.ConnectionReady | SocketEvent.Disconnected
                );
                socketMonitor = _decorateSocketMonitor?.Invoke(nativeMonitor) ?? nativeMonitor;

                poller = ZLinkProcessExecutionPool.CreateReceiveSource(_receivePollerFactory);
                poller.Add(
                    socket,
                    PollEventFlags.PollIn | InfrastructurePollEvents,
                    RawSocketPollerSlot
                );
                poller.Add(nativeMonitor, PollEventFlags.PollIn, NativeMonitorPollerSlot);
                _socket = socket;
                _receiveFlowRegistration = receiveFlowRegistration;
                receiveFlowRegistration = null;
                _socketMonitor = socketMonitor;
                _activeSocketGeneration = _lifecycleGeneration;
                _poller = poller;
                socketMonitor = null;
                poller = null;
                _stop = new CancellationTokenSource();
                TryTransitionStateUnderLock(MeshNodeState.Started);
                Publish(MeshMonitorEventKind.StateChanged);
                foreach (var intent in _peersByIntent.Values)
                    ConnectPeerCore(intent);
                using (ExecutionContext.SuppressFlow())
                {
                    var stopToken = _stop.Token;
                    _receiveLoop = ReceiveLoopAsync(stopToken);
                }
            }
            catch (Exception error)
            {
                _socket = socket;
                _poller ??= poller;
                _receiveFlowRegistration ??= receiveFlowRegistration;
                _socketMonitor ??= socketMonitor;
                _activeSocketGeneration = 0;
                TryTransitionStateUnderLock(MeshNodeState.Error);
                cleanupFailure = async () =>
                {
                    var failures = new ZLinkFailureCollector(error);
                    await failures
                        .CaptureAsync(() => _poller?.DisposeAsync() ?? ValueTask.CompletedTask)
                        .ConfigureAwait(false);
                    await failures
                        .CaptureAsync(() =>
                            ZLinkReceiveFlowController.DisposeRegistrationAsync(
                                _receiveFlowRegistration
                            )
                        )
                        .ConfigureAwait(false);
                    failures.Capture(() => _socketMonitor?.Dispose());
                    failures.Capture(socket.Dispose);
                    failures.ThrowIfAny();
                };
            }
        });

        if (cleanupFailure is null)
            return;
        // Startup cleanup runs on the caller thread after the state lane turn ends.
        cleanupFailure!().AsTask().GetAwaiter().GetResult();
    }

    public ulong ConnectPeer(
        string endpoint,
        RoutingId? expectedRid = null,
        string expectedSecurityIdentity = ZLinkServiceSecurityIdentity.Plaintext
    ) => ConnectPeer(endpoint, expectedRid, expectedSecurityIdentity, automatic: false);

    internal bool TryConnectPeerAuto(
        RoutingId? expectedRid,
        string endpoint,
        string expectedSecurityIdentity,
        ulong? expectedLifecycleGeneration = null
    ) =>
        ConnectPeer(
            endpoint,
            expectedRid,
            expectedSecurityIdentity,
            automatic: true,
            expectedLifecycleGeneration
        ) != 0;

    private ulong ConnectPeer(
        string endpoint,
        RoutingId? expectedRid,
        string expectedSecurityIdentity,
        bool automatic,
        ulong? expectedLifecycleGeneration = null
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpoint);
        ArgumentException.ThrowIfNullOrWhiteSpace(expectedSecurityIdentity);
        Action? notify = null;
        try
        {
            return RunState(() =>
            {
                ThrowIfDisposed();
                // Channel topology §8: discovery adds an intent only when the
                // current Core route and local manual intents leave no route owner.
                if (
                    automatic
                    && (
                        (expectedRid is { } target && _selectedRoutes.GenerationOf(target) != 0)
                        || _peersByIntent.Values.Any(intent =>
                            !intent.Automatic
                            && (
                                string.Equals(intent.Endpoint, endpoint, StringComparison.Ordinal)
                                || (
                                    expectedRid is { } rid
                                    && (intent.ExpectedRid == rid || intent.ResolvedRid == rid)
                                )
                            )
                        )
                    )
                )
                    return 0UL;

                // Repeated configuration of the same target owns one intent and
                // one endpoint registration throughout admission and reconnect.
                var existingIntent = _peersByIntent.Values.FirstOrDefault(intent =>
                    intent.ExpectedRid == expectedRid
                    && string.Equals(intent.Endpoint, endpoint, StringComparison.Ordinal)
                    && string.Equals(
                        intent.ExpectedSecurityIdentity,
                        expectedSecurityIdentity,
                        StringComparison.Ordinal
                    )
                );
                if (existingIntent is not null)
                    return existingIntent.Id;

                // Binding has one registration per endpoint. Release the old
                // registration before a different RID or security expectation
                // uses the endpoint.
                var replaced = _peersByIntent
                    .Values.Where(intent =>
                        string.Equals(intent.Endpoint, endpoint, StringComparison.Ordinal)
                    )
                    .ToArray();
                foreach (var previous in replaced)
                    _peersByIntent.Remove(previous.Id);
                foreach (var previous in replaced)
                    RetirePeerConnectionIntent(
                        previous.ExpectedRid ?? previous.ResolvedRid,
                        ref notify
                    );
                if (replaced.Length != 0)
                    DisconnectTransport(replaced[0]);
                var id = checked(++_nextIntent);
                var intent = new ZLinkMeshConnectionIntent(
                    id,
                    endpoint,
                    expectedRid,
                    expectedSecurityIdentity,
                    automatic
                );
                var admitted = expectedRid is { } rid
                    ? _peersByRid.GetValueOrDefault(rid)
                    : _peersByRid.Values.FirstOrDefault(peer =>
                        peer.Admitted
                        && string.Equals(
                            peer.Admission?.AdvertisedEndpoint,
                            endpoint,
                            StringComparison.Ordinal
                        )
                    );
                if (
                    admitted is { Admission: { } currentAdmission }
                    && ZLinkServiceAdmissionGuard.MatchesExpectedTransportRoute(
                        endpoint,
                        expectedSecurityIdentity,
                        ZLinkServiceSecurityIdentity.Plaintext,
                        _peerExpectations.TryGetValue(admitted.RoutingId, out var expectation)
                            ? expectation.LifecycleGeneration
                            : 0,
                        currentAdmission
                    )
                )
                    intent.ResolvedRid = admitted.RoutingId;
                _peersByIntent.Add(id, intent);
                if (_state != MeshNodeState.Created)
                    ConnectPeerCore(intent);
                return id;
            });
        }
        finally
        {
            notify?.Invoke();
        }
    }

    public void SetPeerExpectation(
        RoutingId peerRid,
        string endpoint,
        string expectedSecurityIdentity,
        ulong expectedLifecycleGeneration
    )
    {
        if (peerRid.IsEmpty)
            throw new ArgumentException("Peer routing id is required.", nameof(peerRid));
        ArgumentException.ThrowIfNullOrWhiteSpace(endpoint);
        ArgumentException.ThrowIfNullOrWhiteSpace(expectedSecurityIdentity);
        RunState(() =>
            SetPeerExpectationOnLane(
                peerRid,
                endpoint,
                expectedSecurityIdentity,
                expectedLifecycleGeneration
            )
        );
    }

    private void SetPeerExpectationOnLane(
        RoutingId peerRid,
        string endpoint,
        string expectedSecurityIdentity,
        ulong expectedLifecycleGeneration
    )
    {
        _peerExpectations[peerRid] = new ZLinkMeshPeerExpectation(
            endpoint,
            expectedSecurityIdentity,
            expectedLifecycleGeneration
        );
        DiscardEndedAdmissionFromPreviousLifecycle(peerRid, expectedLifecycleGeneration);
        SignalChannelSelectionChangedUnderLock();
    }

    private void DiscardEndedAdmissionFromPreviousLifecycle(RoutingId peerRid, ulong lifecycle)
    {
        if (
            lifecycle != 0
            && _endedAdmissions.TryGetValue(peerRid, out var ended)
            && ended.LifecycleGeneration != lifecycle
        )
        {
            _endedAdmissions.Remove(peerRid);
            RetireSourceMembershipNotices(peerRid, ended.LifecycleGeneration);
        }
    }

    public void RemovePeerExpectation(RoutingId peerRid, string endpoint)
    {
        Action? notify = null;
        try
        {
            RunState(() =>
            {
                var expectedEndpoint = _peerExpectations.TryGetValue(peerRid, out var expected)
                    ? expected.Endpoint
                    : _endedAdmissions.GetValueOrDefault(peerRid).Endpoint;
                if (!string.Equals(expectedEndpoint, endpoint, StringComparison.Ordinal))
                    return;
                if (_peerExpectations.Remove(peerRid))
                {
                    SignalChannelSelectionChangedUnderLock();
                    RetirePeerConnectionIntent(peerRid, ref notify);
                }
                _endedAdmissions.Remove(peerRid);
            });
        }
        finally
        {
            notify?.Invoke();
        }
    }

    public void RemovePeerConnection(ulong connectionIntentId)
    {
        Action? notify = null;
        try
        {
            RunState(() =>
            {
                if (!_peersByIntent.Remove(connectionIntentId, out var intent))
                    return;
                RetirePeerConnectionIntent(intent.ExpectedRid ?? intent.ResolvedRid, ref notify);
                DisconnectTransport(intent);
            });
        }
        finally
        {
            notify?.Invoke();
        }
    }

    private void RetirePeerConnectionIntent(RoutingId target, ref Action? cleanup)
    {
        // A removed unresolved endpoint can own a HELLO before any descriptor
        // identifies its RID. Registered inbound peers retain their own exchange.
        var unregisteredTargets = RunInboundOperationState(() =>
            _controlSends
                .Keys.Where(key => key.Command == ServiceWireConstants.Command.Hello)
                .Select(key => key.Target)
                .Distinct()
                .ToArray()
        );
        foreach (var routingId in unregisteredTargets)
            if (
                !_peersByRid.ContainsKey(routingId)
                && !_peerExpectations.ContainsKey(routingId)
                && !_peersByIntent.Values.Any(intent =>
                    IsHelloOwnedByIntentUnderLock(intent, routingId)
                )
            )
                RetireHelloSubmissions(routingId);
        var hasOwner =
            _peerExpectations.ContainsKey(target)
            || _peersByIntent.Values.Any(intent =>
                intent.ResolvedRid == target || intent.ExpectedRid == target
            );
        if (hasOwner || target.IsEmpty)
            return;
        RetireHelloSubmissions(target);
        // The logical owner retires the admitted route in the same decision
        // as its last intent. Physical route loss never calls this method.
        // Observe retirement in this turn. Observers publish their existing
        // lifetime signal without running cancellation cleanup on this lane.
        // Record cleanup before transport teardown so the caller's finally
        // delivers the taken terminal even when that teardown throws.
        cleanup += RunOperation(() =>
        {
            Action? deliver = null;
            foreach (var operation in _operations.Values)
                if (operation.LogicalTarget == target)
                    deliver += TakeEndedNativeRequest(
                        operation,
                        default,
                        new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.Unavailable,
                            "Durable request target lifecycle ended."
                        )
                    );
            return deliver;
        });
        if (PeerConnectionIntentRemoved is { } listeners)
            foreach (Func<RoutingId, Action?> listener in listeners.GetInvocationList())
                cleanup += listener(target);
        DisconnectAdmittedPeer(target);
    }

    private void DisconnectAdmittedPeer(RoutingId target)
    {
        _endedAdmissions.Remove(target, out var ended);
        _peersByRid.TryGetValue(target, out var peer);
        RetireSourceMembershipNotices(
            target,
            peer?.LifecycleGeneration ?? ended.LifecycleGeneration
        );
        if (peer is null)
            return;
        if (_socket is not null)
            DisconnectTransport(peer, peer.PhysicalRoutingId);
        RemovePeer(peer);
    }

    public bool RemovePeerConnectionIfNotAdmitted(ulong connectionIntentId)
    {
        Action? notify = null;
        try
        {
            return RunState(() =>
            {
                if (!_peersByIntent.TryGetValue(connectionIntentId, out var intent))
                    return true;
                var target = intent.ResolvedRid.IsEmpty
                    ? intent.ExpectedRid ?? default
                    : intent.ResolvedRid;
                if (_peersByRid.TryGetValue(target, out var peer) && intent.IsAdmitted(peer))
                    return false;
                _peersByIntent.Remove(connectionIntentId);
                RetirePeerConnectionIntent(target, ref notify);
                DisconnectTransport(intent);
                return true;
            });
        }
        finally
        {
            notify?.Invoke();
        }
    }

    public void DisconnectPeer(
        RoutingId peerRid,
        ulong lifecycleGeneration = 0,
        string? endpoint = null
    )
    {
        Action? notify = null;
        try
        {
            RunState(() =>
            {
                // An owner-wide disconnect removes its outbound registration.
                // A specified lifecycle retires only its matching endpoint;
                // another intent for the RID may already own a new endpoint.
                _peersByRid.TryGetValue(peerRid, out var peer);
                if (lifecycleGeneration != 0)
                {
                    if (peer is not null && lifecycleGeneration != peer.LifecycleGeneration)
                        return;
                    if (
                        peer is null
                        && _endedAdmissions.TryGetValue(peerRid, out var ended)
                        && (
                            ended.LifecycleGeneration != lifecycleGeneration
                            || (
                                endpoint is not null
                                && !string.Equals(
                                    ended.Endpoint,
                                    endpoint,
                                    StringComparison.Ordinal
                                )
                            )
                        )
                    )
                        return;
                }
                var intents = _peersByIntent
                    .Values.Where(intent =>
                        lifecycleGeneration == 0
                            ? intent.ResolvedRid == peerRid || intent.ExpectedRid == peerRid
                            : endpoint is not null
                                && string.Equals(
                                    intent.Endpoint,
                                    endpoint,
                                    StringComparison.Ordinal
                                )
                                && intent.IsBoundTo(peer)
                    )
                    .ToArray();
                foreach (var intent in intents)
                    _peersByIntent.Remove(intent.Id);
                RetirePeerConnectionIntent(peerRid, ref notify);
                foreach (var intent in intents)
                    DisconnectTransport(intent);
                DisconnectAdmittedPeer(peerRid);
            });
        }
        finally
        {
            notify?.Invoke();
        }
    }

    public void AddChannel(string channelName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(channelName);
        if (Encoding.UTF8.GetByteCount(channelName) > byte.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(channelName));
        var channelKey = ZLinkChannelName.FromBoundary(channelName, nameof(channelName));
        var update = RunState(() =>
        {
            ThrowIfDisposed();
            if (!_channels.TryAdd(channelKey, 100))
                return (Added: false, Peers: Array.Empty<Peer>());
            _descriptorRevision = checked(_descriptorRevision + 1);
            RebuildChannelSelectionPlansUnderLock();
            var peers = _peersByRid.Values.ToArray();
            return (Added: true, Peers: peers);
        });
        if (!update.Added)
            return;
        foreach (var peer in update.Peers)
            SendAdmission(peer, ServiceWireConstants.Command.Update);
        Publish(MeshMonitorEventKind.ChannelChanged, channelName: channelName);
    }

    public void SetChannelWeight(string channelName, uint weight)
    {
        if (weight > ZLinkSocketConfig.MaximumPeerWeight)
            throw new ArgumentOutOfRangeException(nameof(weight));
        var channelKey = ZLinkChannelName.FromBoundary(channelName, nameof(channelName));
        var peers = RunState(() =>
        {
            if (!_channels.ContainsKey(channelKey))
                throw new InvalidOperationException($"Channel '{channelName}' is not registered.");
            _channels[channelKey] = weight;
            _descriptorRevision = checked(_descriptorRevision + 1);
            RebuildChannelSelectionPlansUnderLock();
            return _peersByRid.Values.ToArray();
        });
        foreach (var peer in peers)
            SendAdmission(peer, ServiceWireConstants.Command.Update);
        Publish(MeshMonitorEventKind.ChannelChanged, channelName: channelName);
    }

    //  Spec 28 §11 step 2: host를 Draining으로 바꾼 뒤 그 descriptor를 게시해
    //  peer의 새 selection과 placement에서 빠진다. Descriptor revision을 올려
    //  같은 lifecycle generation의 reader가 최신 snapshot만 적용하게 한다
    //  (SetChannelWeight와 같은 방식).
    public void PublishDraining()
    {
        var peers = RunState(() =>
        {
            if (!TryTransitionStateUnderLock(MeshNodeState.Draining))
                return null;
            _descriptorRevision = checked(_descriptorRevision + 1);
            RebuildChannelSelectionPlansUnderLock();
            return _peersByRid.Values.ToArray();
        });
        if (peers is null)
            return;
        foreach (var peer in peers)
            SendAdmission(peer, ServiceWireConstants.Command.Update);
        Publish(MeshMonitorEventKind.StateChanged);
    }

    public void SetUserSpotOperationTarget(IUserSpotOperationTarget target)
    {
        ArgumentNullException.ThrowIfNull(target);
        RunState(() =>
        {
            ThrowIfDisposed();
            if (
                _userSpotOperationTarget is not null
                && !ReferenceEquals(_userSpotOperationTarget, target)
            )
                throw new InvalidOperationException(
                    "A User Spot operation target is already registered."
                );
            _userSpotOperationTarget = target;
        });
    }

    public void SetActorCreateOperationTarget(IActorCreateOperationTarget target)
    {
        ArgumentNullException.ThrowIfNull(target);
        RunState(() =>
        {
            ThrowIfDisposed();
            if (
                _actorCreateOperationTarget is not null
                && !ReferenceEquals(_actorCreateOperationTarget, target)
            )
                throw new InvalidOperationException(
                    "An Actor create operation target is already registered."
                );
            _actorCreateOperationTarget = target;
        });
    }

    public void SetActorDestroyOperationTarget(IActorDestroyOperationTarget target)
    {
        ArgumentNullException.ThrowIfNull(target);
        RunState(() =>
        {
            ThrowIfDisposed();
            if (
                _actorDestroyOperationTarget is not null
                && !ReferenceEquals(_actorDestroyOperationTarget, target)
            )
                throw new InvalidOperationException(
                    "An Actor destroy operation target is already registered."
                );
            _actorDestroyOperationTarget = target;
        });
    }

    public void SetActorMessageFollowIngressTarget(IActorMessageFollowIngressTarget target)
    {
        ArgumentNullException.ThrowIfNull(target);
        RunState(() =>
        {
            ThrowIfDisposed();
            if (
                _actorMessageFollowIngressTarget is not null
                && !ReferenceEquals(_actorMessageFollowIngressTarget, target)
            )
                throw new InvalidOperationException(
                    "An Actor Message Follow ingress target is already registered."
                );
            _actorMessageFollowIngressTarget = target;
        });
    }

    internal void SetMessageFollowNotificationHandler(
        Action<RoutingId, ZLinkServiceWireCodec.MessageFollowRecord> handler
    )
    {
        ArgumentNullException.ThrowIfNull(handler);
        RunState(() =>
        {
            ThrowIfDisposed();
            if (
                _messageFollowNotificationHandler is not null
                && !ReferenceEquals(_messageFollowNotificationHandler, handler)
            )
                throw new InvalidOperationException(
                    "A Message Follow notification handler is already registered."
                );
            _messageFollowNotificationHandler = handler;
        });
    }

    internal bool TrySendMessageFollowNotification(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.MessageFollowRecord record
    )
    {
        var encoded = ZLinkServiceWireCodec.EncodeMessageFollow(record);
        if (targetNodeRid == _routingId)
        {
            Action<RoutingId, ZLinkServiceWireCodec.MessageFollowRecord>? handler;
            handler = RunState(() => _messageFollowNotificationHandler);
            handler?.Invoke(_routingId, record);
            return handler is not null;
        }

        Peer? peer;
        peer = RunState(() =>
        {
            _peersByRid.TryGetValue(targetNodeRid, out var value);
            return value;
        });
        if (peer is null || !peer.Admitted)
            return false;
        return TryScheduleRoutedSend(peer.PhysicalRoutingId, [encoded]);
    }

    private Func<
        ServiceWireCodec.BoundSessionClose54,
        CancellationToken,
        ValueTask
    >? _boundSessionCloseHandler;

    private Func<
        RoutingId,
        ulong,
        ServiceWireCodec.BoundSessionBind38,
        Action<RequestResult, uint, string?>,
        CancellationToken,
        ValueTask
    >? _boundSessionBindHandler;

    internal void SetBoundSessionBindHandler(
        Func<
            RoutingId,
            ulong,
            ServiceWireCodec.BoundSessionBind38,
            Action<RequestResult, uint, string?>,
            CancellationToken,
            ValueTask
        > handler
    ) => RunState(() => _boundSessionBindHandler = handler);

    internal async ValueTask<ServiceWireCodec.RequestSpecificTailCase2?> BindBoundSessionAsync(
        ServiceWireCodec.BoundSessionBind38 request,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        var correlation = request.Correlation.Value;
        var encoded = ServiceWireCodec.EncodeBoundSessionBind38(
            request,
            ServiceWireCodec.DecodeContext.Empty
        );
        var target = RoutingId.From(request.Actor.TargetNodeRid.Value);
        if (target == _routingId)
        {
            RequestResult? localResult = null;
            string? localRejectionMessage = null;
            try
            {
                await AcceptBoundSessionBindAsync(
                        ServiceWireCodec.DecodeBoundSessionBind38(
                            encoded,
                            ServiceWireCodec.DecodeContext.Empty
                        ),
                        _routingId,
                        _lifecycleGeneration,
                        (result, _, rejectionMessage) =>
                        {
                            localResult = result;
                            localRejectionMessage = rejectionMessage;
                        },
                        cancellationToken
                    )
                    .AsTask()
                    .WaitAsync(timeout, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (TimeoutException error)
            {
                throw ZLinkRequestFailureMapper.CreateTimedOutRequestException(
                    "Bound-session bind timed out.",
                    error
                );
            }
            catch (Exception error) when (error is not OperationCanceledException)
            {
                var failure = ZLinkRequestFailureMapper.TargetFailureReply(error);
                throw ZLinkRequestFailureMapper.CreateCompletionException(
                    failure.Result,
                    (int)failure.FailureCode,
                    "Bound-session bind"
                );
            }
            if (localResult is { } terminal && terminal != RequestResult.Ok)
            {
                if (terminal == RequestResult.Rejected && localRejectionMessage is not null)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Rejected,
                        localRejectionMessage,
                        ZLinkRetryAdvice.DoNotRetry
                    );
                throw ZLinkRequestFailureMapper.CreateCompletionException(
                    terminal,
                    "Bound-session bind"
                );
            }
            return request.Binding is ServiceWireCodec.BoundSessionBindingTransitionCase0 active
                ? new(active.BindingGeneration, request.Actor.ExpectedAuthorityOwnerGeneration)
                : null;
        }
        var replyParts = await RequestNativeDurableWireAsync(
                target,
                request.Actor.TargetNodeGeneration.Value,
                ZLinkRawRouterServicePort.CreateMessages(
                    encoded,
                    static frame => Message.From(frame)
                ),
                _deadlineTimeProvider.GetTimestamp(),
                timeout,
                cancellationToken,
                static (reply, _) => reply,
                0,
                static failure =>
                    failure is null
                        ? null
                        : ZLinkRequestFailureMapper.CreateSubmitException(
                            failure,
                            "Bound-session bind"
                        )
            )
            .ConfigureAwait(false);
        try
        {
            var context = ServiceWireCodec.DecodeContext.Empty with
            {
                OriginalOperationKind =
                    request.Binding is ServiceWireCodec.BoundSessionBindingTransitionCase0
                        ? ServiceWireCodec.MeshOperationKind.StreamBind
                        : ServiceWireCodec.MeshOperationKind.StreamUnbind,
            };
            var reply = ServiceWireCodec.DecodeReply20(
                replyParts.Select(part => part.ToArray()).ToArray(),
                context
            );
            if (reply.Correlation.Value != correlation)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ProtocolError,
                    "Invalid bound-session bind reply correlation."
                );
            if (reply.TerminalResult == ServiceWireCodec.RequestTerminalResult.Rejected)
            {
                if (reply.Tail is ServiceWireCodec.RequestSpecificTailCase3 rejected)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Rejected,
                        rejected.RejectionMessage.Value,
                        ZLinkRetryAdvice.DoNotRetry
                    );
            }
            if (reply.TerminalResult != ServiceWireCodec.RequestTerminalResult.Ok)
                throw ZLinkRequestFailureMapper.CreateCompletionException(
                    (RequestResult)reply.TerminalResult,
                    checked((int)reply.FailureCode),
                    "Bound-session bind"
                );
            return reply.Tail as ServiceWireCodec.RequestSpecificTailCase2;
        }
        catch (Exception error)
            when (error is System.IO.InvalidDataException or System.IO.EndOfStreamException)
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ProtocolError,
                "Invalid bound-session bind reply.",
                innerException: error
            );
        }
        finally
        {
            DisposeParts(replyParts);
        }
    }

    private ValueTask AcceptBoundSessionBindAsync(
        ServiceWireCodec.BoundSessionBind38 request,
        RoutingId source,
        ulong sourceGeneration,
        Action<RequestResult, uint, string?> reply,
        CancellationToken cancellationToken
    )
    {
        var handler = RunState(() => _boundSessionBindHandler);
        if (handler is null)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "Actor binding owner is unavailable."
            );
        return handler(source, sourceGeneration, request, reply, cancellationToken);
    }

    private void ProcessBoundSessionBind(
        RoutingId sourceRid,
        ulong sourceGeneration,
        ReplyOperation nativeReply,
        ServiceWireCodec.BoundSessionBind38 request
    )
    {
        var flowContext = _flow?.CaptureEnabled == true ? ZLinkFlowContext.Current : null;
        RunInboundOperation(async () =>
        {
            try
            {
                await AcceptBoundSessionBindAsync(
                        request,
                        sourceRid,
                        sourceGeneration,
                        (result, failure, rejectionMessage) =>
                            SendTerminal(result, failure, rejectionMessage),
                        _stop?.Token ?? CancellationToken.None
                    )
                    .ConfigureAwait(false);
            }
            catch (ZlinkSubmitException error)
            {
                ZLinkFrameworkDebugLog.TaskFailure("bound-session-bind-terminal", error);
                Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
            }
            catch (Exception error)
            {
                if (
                    _flow is { } flow
                    && flow.Enabled(ZLinkMessageFlowOutcome.Replied, ZLinkMessageFlowResult.Failed)
                )
                {
                    var details = ZLinkTraceFormat.DispatchErrorDetails(error);
                    flow.Trace(
                        new ZLinkMessageFlowEvent(
                            ZLinkMessageFlowOutcome.Replied,
                            ZLinkDispatchErrorSurface.StreamSession,
                            ZLinkDispatchMessageKind.Control,
                            PacketName: nameof(ServiceWireConstants.Command.BoundSessionBind),
                            CorrelationId: request.Correlation.Value.ToString(
                                System.Globalization.CultureInfo.InvariantCulture
                            ),
                            SourceRid: sourceRid.ToHex(),
                            TargetRid: _routingId.ToHex(),
                            ActorId: request.Actor.Actor.ActorId.Value,
                            SourceMeshGeneration: sourceGeneration,
                            Result: ZLinkMessageFlowResult.Failed
                        )
                        {
                            FlowId = flowContext?.FlowId ?? string.Empty,
                            FlowOrigin = flowContext?.Origin,
                            ErrorType = details.Type,
                            ErrorMessage = details.Message,
                        }
                    );
                }
                var failure = ZLinkRequestFailureMapper.TargetFailureReply(error);
                SendTerminal(failure.Result, (uint)failure.FailureCode, null);
            }
        });
        void SendTerminal(RequestResult result, uint failure, string? rejectionMessage)
        {
            var submitted = SendNativeInfrastructureTerminal(
                sourceRid,
                nativeReply,
                new ReadOnlyMemory<byte>[]
                {
                    ServiceWireCodec.EncodeReply20(
                        new(
                            0,
                            request.Correlation,
                            (ServiceWireCodec.RequestTerminalResult)result,
                            (ServiceWireCodec.FrameworkErrorCode)failure,
                            result == RequestResult.Ok
                                && request.Binding
                                    is ServiceWireCodec.BoundSessionBindingTransitionCase0 active
                                    ? new ServiceWireCodec.RequestSpecificTailCase2(
                                        active.BindingGeneration,
                                        request.Actor.ExpectedAuthorityOwnerGeneration
                                    )
                                : result == RequestResult.Rejected && rejectionMessage is not null
                                    ? new ServiceWireCodec.RequestSpecificTailCase3(
                                        new ServiceWireCodec.NonemptyText16(rejectionMessage)
                                    )
                                : new ServiceWireCodec.RequestSpecificTailOtherwise(),
                            null
                        ),
                        ServiceWireCodec.DecodeContext.Empty with
                        {
                            OriginalOperationKind =
                                request.Binding
                                is ServiceWireCodec.BoundSessionBindingTransitionCase0
                                    ? ServiceWireCodec.MeshOperationKind.StreamBind
                                    : ServiceWireCodec.MeshOperationKind.StreamUnbind,
                        }
                    )[0],
                }
            );
            if (submitted != SubmitResult.Ok)
                throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)submitted);
        }
    }

    internal void SetBoundSessionCloseHandler(
        Func<ServiceWireCodec.BoundSessionClose54, CancellationToken, ValueTask> handler
    ) => RunState(() => _boundSessionCloseHandler = handler);

    internal async ValueTask CloseBoundSessionAsync(
        ServiceWireCodec.BoundSessionClose54 request,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        var correlation = request.Correlation.Value;
        var encoded = ServiceWireCodec.EncodeBoundSessionClose54(
            request,
            ServiceWireCodec.DecodeContext.Empty
        );
        var target = RoutingId.From(request.Session.SessionOwnerNodeRid.Value);
        if (target == _routingId)
        {
            // The existing command deadline also cancels a close queued behind egress.
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            deadline.CancelAfter(timeout);
            try
            {
                await AcceptBoundSessionCloseAsync(
                        ServiceWireCodec.DecodeBoundSessionClose54(
                            encoded,
                            ServiceWireCodec.DecodeContext.Empty
                        ),
                        deadline.Token
                    )
                    .AsTask()
                    .WaitAsync(deadline.Token)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException error)
                when (!cancellationToken.IsCancellationRequested && deadline.IsCancellationRequested
                )
            {
                throw ZLinkRequestFailureMapper.CreateTimedOutRequestException(
                    "Bound-session close timed out.",
                    error
                );
            }
            catch (Exception error) when (error is not OperationCanceledException)
            {
                var failure = ZLinkRequestFailureMapper.TargetFailureReply(error);
                throw ZLinkRequestFailureMapper.CreateCompletionException(
                    failure.Result,
                    (int)failure.FailureCode,
                    "Bound-session close"
                );
            }
            return;
        }
        var replyParts = await RequestNativeDurableWireAsync(
                target,
                0,
                ZLinkRawRouterServicePort.CreateMessages(
                    encoded,
                    static frame => Message.From(frame)
                ),
                _deadlineTimeProvider.GetTimestamp(),
                timeout,
                cancellationToken
            )
            .ConfigureAwait(false);
        try
        {
            if (
                replyParts.Count != 1
                || !ZLinkServiceWireCodec.TryDecodeReply(
                    replyParts[0].AsReadOnlySpan(),
                    out var reply,
                    out _
                )
                || reply.Correlation != correlation
                || reply.Tail.Length != 0
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ProtocolError,
                    "Invalid bound-session close reply."
                );
            if (reply.TerminalResult != (int)RequestResult.Ok)
                throw ZLinkRequestFailureMapper.CreateCompletionException(
                    (RequestResult)reply.TerminalResult,
                    checked((int)reply.FailureCode),
                    "Bound-session close"
                );
        }
        finally
        {
            DisposeParts(replyParts);
        }
    }

    private ValueTask AcceptBoundSessionCloseAsync(
        ServiceWireCodec.BoundSessionClose54 request,
        CancellationToken cancellationToken
    )
    {
        var handler = RunState(() => _boundSessionCloseHandler);
        if (handler is null)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "Session binding owner is unavailable."
            );
        return handler(request, cancellationToken);
    }

    private void ProcessBoundSessionClose(
        RoutingId sourceRid,
        ReplyOperation nativeReply,
        ServiceWireCodec.BoundSessionClose54 request
    )
    {
        RunInboundOperation(async () =>
        {
            RequestResult result = RequestResult.Ok;
            uint failureCode = 0;
            try
            {
                await AcceptBoundSessionCloseAsync(request, _stop?.Token ?? CancellationToken.None)
                    .ConfigureAwait(false);
            }
            catch (Exception error)
            {
                var failure = ZLinkRequestFailureMapper.TargetFailureReply(error);
                result = failure.Result;
                failureCode = (uint)failure.FailureCode;
            }
            SendNativeInfrastructureTerminal(
                sourceRid,
                nativeReply,
                new ReadOnlyMemory<byte>[]
                {
                    ZLinkServiceWireCodec.EncodeReply(
                        request.Correlation.Value,
                        (int)result,
                        failureCode
                    ),
                }
            );
        });
    }

    internal void SetBoundSessionReplacedNotificationHandler(
        Action<RoutingId, ZLinkServiceWireCodec.BoundSessionReplacedRecord> handler
    )
    {
        ArgumentNullException.ThrowIfNull(handler);
        RunState(() =>
        {
            ThrowIfDisposed();
            if (
                _boundSessionReplacedNotificationHandler is not null
                && !ReferenceEquals(_boundSessionReplacedNotificationHandler, handler)
            )
                throw new InvalidOperationException(
                    "A bound-session replacement notification handler is already registered."
                );
            _boundSessionReplacedNotificationHandler = handler;
        });
    }

    internal bool TrySendBoundSessionReplacedNotification(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.BoundSessionReplacedRecord record
    )
    {
        var encoded = ZLinkServiceWireCodec.EncodeBoundSessionReplaced(record);
        if (targetNodeRid == _routingId)
        {
            Action<RoutingId, ZLinkServiceWireCodec.BoundSessionReplacedRecord>? handler;
            handler = RunState(() => _boundSessionReplacedNotificationHandler);
            handler?.Invoke(_routingId, record);
            return handler is not null;
        }

        Peer? peer;
        peer = RunState(() =>
        {
            _peersByRid.TryGetValue(targetNodeRid, out var value);
            return value;
        });
        if (peer is null || !peer.Admitted)
            return false;
        return TryScheduleRoutedSend(peer.PhysicalRoutingId, [encoded]);
    }

    internal void SetBoundSessionSendHandler(
        Func<RoutingId, ServiceWireCodec.BoundSessionSend36, byte[], ValueTask> handler
    )
    {
        ArgumentNullException.ThrowIfNull(handler);
        RunState(() =>
        {
            ThrowIfDisposed();
            if (
                _boundSessionSendHandler is not null
                && !ReferenceEquals(_boundSessionSendHandler, handler)
            )
                throw new InvalidOperationException(
                    "A bound-session send handler is already registered."
                );
            _boundSessionSendHandler = handler;
        });
    }

    // 04-session/02-session-actor-binding §5: the push is boundSessionSend(36)
    // with the generated head frame and one framework multipart payload frame.
    private static IReadOnlyList<ReadOnlyMemory<byte>> CreateBoundSessionSendWire(
        ServiceWireCodec.BoundSessionSend36 record,
        byte[] frame
    ) =>
        [
            ServiceWireCodec.EncodeBoundSessionSend36Header(
                record,
                ServiceWireCodec.DecodeContext.Empty
            ),
            ZLinkApplicationPayloadEnvelopeCodec.EncodeFrameworkMultipart(
                new ReadOnlyMemory<byte>[] { frame }
            ),
        ];

    internal SubmitResult SendBoundSession(
        RoutingId sessionNodeRid,
        ServiceWireCodec.BoundSessionSend36 record,
        byte[] frame,
        CancellationToken cancellationToken = default
    )
    {
        if (BoundSessionSubmissionClosed || cancellationToken.IsCancellationRequested)
            return SubmitResult.Terminated;
        if (_channelSelection.DirectPeer(sessionNodeRid) is not { Admitted: true } peer)
            return SubmitResult.NotConnected;
        var wire = CreateBoundSessionSendWire(record, frame);
        if (!RunRoutedOperation(SubmitBestEffortAsync))
            return SubmitResult.Terminated;
        Publish(MeshMonitorEventKind.MessageSubmitted, peerRid: sessionNodeRid);
        return SubmitResult.Ok;

        async Task SubmitBestEffortAsync()
        {
            try
            {
                await SubmitOrderedBoundSessionAsync(
                        peer.PhysicalRoutingId,
                        record.Actor.Actor.ActorId,
                        wire,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception failure)
            {
                var reason = failure
                    is OperationCanceledException
                        or ObjectDisposedException
                        or ZlinkSubmitException
                        {
                            Result: ZlinkSubmitException.ErrorCode.Terminated
                        }
                    ? ZLinkDispatchErrorReason.Shutdown
                    : ZLinkDispatchErrorReporter.ReasonFrom(failure);
                RecordBoundSessionSendDrop(_routingId, sessionNodeRid, record, reason, failure);
            }
        }
    }

    internal async ValueTask SendBoundSessionDirectAsync(
        RoutingId sessionNodeRid,
        ServiceWireCodec.BoundSessionSend36 record,
        byte[] frame,
        CancellationToken cancellationToken
    )
    {
        var stopping = ReceiveStopToken;
        if (BoundSessionSubmissionClosed || stopping.IsCancellationRequested)
            throw BoundSessionSubmissionsClosed();
        cancellationToken.ThrowIfCancellationRequested();
        var peer = RequireDirectPeer(sessionNodeRid);
        var wire = CreateBoundSessionSendWire(record, frame);
        var submission = ScheduleRoutedOperation(() =>
            SubmitOrderedBoundSessionAsync(
                peer.PhysicalRoutingId,
                record.Actor.Actor.ActorId,
                wire,
                cancellationToken
            )
        );
        if (submission is null)
            throw BoundSessionSubmissionsClosed();
        ZLinkStateLane.ObserveWork("bound-session-send-queued");

        try
        {
            await submission.ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stopping.IsCancellationRequested)
        {
            throw BoundSessionSubmissionsClosed();
        }
        Publish(MeshMonitorEventKind.MessageSubmitted, peerRid: sessionNodeRid);
    }

    private bool BoundSessionSubmissionClosed => _state == MeshNodeState.Stopped || IsDisposing;

    private static ZLinkFrameworkException BoundSessionSubmissionsClosed() =>
        new(
            ZLinkFrameworkErrorKind.ShuttingDown,
            "The mesh node is closed for bound Session submissions."
        );

    // Routed scheduler turns establish source order. Keep the actor's tail until
    // Core admission completes, including any wait for a writable route.
    private async Task SubmitOrderedBoundSessionAsync(
        RoutingId target,
        ServiceWireCodec.Text8 actorId,
        IReadOnlyList<ReadOnlyMemory<byte>> wire,
        CancellationToken cancellationToken
    )
    {
        var stopping = ReceiveStopToken;
        using var terminal =
            cancellationToken.CanBeCanceled && stopping.CanBeCanceled
                ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, stopping)
                : null;
        var token =
            terminal?.Token ?? (cancellationToken.CanBeCanceled ? cancellationToken : stopping);
        var send = SendAfterAsync(_boundSessionSendTails.GetValueOrDefault(actorId));
        if (send.IsCompleted)
        {
            await send;
            return;
        }
        _boundSessionSendTails[actorId] = send;
        try
        {
            await send;
        }
        finally
        {
            if (ReferenceEquals(_boundSessionSendTails.GetValueOrDefault(actorId), send))
                _boundSessionSendTails.Remove(actorId);
        }

        async Task SendAfterAsync(Task? previous)
        {
            if (previous is not null)
                await previous.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            token.ThrowIfCancellationRequested();
            await SendDirectWireAsync(target, wire, token).ConfigureAwait(false);
        }
    }

    // 04-session/02-session-actor-binding §5 and §8.1: ingress only decodes and
    // orders the record; the Session owner's binding lane decides admission.
    // 04-session/02-session-actor-binding.en.md:331-336: the one part of an unreliable (0x10)
    // push must be a STREAM frame whose header does not set the payload compressed flag.
    // A part that is not a decodable STREAM frame is not that one frame, so it is the same
    // protocol error; decode failures are answered here and never leave the ingress path.
    private static bool IsUncompressedStreamFrame(Message part)
    {
        if (!ZLinkStreamFrameCodec.TryDecode(part.AsReadOnlySpan(), out var header, out _))
            return false;
        try
        {
            return !ZLinkStreamHeaderCodec
                .Decode(header.ToArray())
                .Flags.HasFlag(ZlinkStreamHeaderFlags.PayloadCompressed);
        }
        catch (ZlinkStreamException)
        {
            return false;
        }
    }

    private bool ProcessBoundSessionSend(
        RoutingId sourceRid,
        ReadOnlySpan<byte> head,
        Received received,
        ref RawIngressOwnership ownership
    )
    {
        ServiceWireCodec.BoundSessionSend36 record;
        try
        {
            record = ServiceWireCodec.DecodeBoundSessionSend36Header(
                head,
                ServiceWireCodec.DecodeContext.Empty
            );
        }
        catch (Exception failure) when (failure is InvalidDataException or EndOfStreamException)
        {
            RejectProtocolRecord(received, sourceRid);
            return false;
        }
        if (
            received.MessageType == ReceivedMessageType.Request
            || received.Parts.Count != 2
            || !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeFrameworkMultipart(
                received.Parts[1],
                out var payloadParts
            )
        )
        {
            RejectProtocolRecord(received, sourceRid);
            return false;
        }
        // One application part is one STREAM frame. The unreliable record also
        // requires a decodable, uncompressed frame.
        if (
            payloadParts.Length != 1
            || (
                (record.Flags & (byte)ServiceWireConstants.Flag.Unreliable) != 0
                && !IsUncompressedStreamFrame(payloadParts[0])
            )
        )
        {
            ZLinkMessageParts.DisposeAll(payloadParts);
            RejectProtocolRecord(received, sourceRid);
            return false;
        }
        var handler = RunState(() => _boundSessionSendHandler);
        if (handler is null)
        {
            ZLinkMessageParts.DisposeAll(payloadParts);
            RecordBoundSessionSendDrop(
                sourceRid,
                _routingId,
                record,
                ZLinkDispatchErrorReason.StaleTarget
            );
            return false;
        }

        byte[] frame;
        try
        {
            frame = payloadParts[0].ToArray();
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(payloadParts);
        }
        // The routed scheduler is the ordered one-way ingress lane: pushes from
        // one node reach the Session owner's binding lane in ingress order. A push
        // has no application turn on this node, so the ingress admission lease is
        // held until the routed operation starts (the bound that keeps the routed
        // queue from growing without limit) and released there.
        var permit = ownership.TakeAdmission();
        if (
            !RunRoutedOperation(async () =>
            {
                permit?.Dispose();
                try
                {
                    await handler(sourceRid, record, frame).ConfigureAwait(false);
                }
                catch (Exception failure) when (_logicalMulticastDispatchErrors is { } reporter)
                {
                    reporter.ReportRuntimeTaskException(nameof(ProcessBoundSessionSend), failure);
                }
            })
        )
        {
            permit?.Dispose();
            RecordBoundSessionSendDrop(
                sourceRid,
                _routingId,
                record,
                ZLinkDispatchErrorReason.Shutdown
            );
        }
        return false;
    }

    // Mesh owns drops before handing a record to the Session owner.
    private void RecordBoundSessionSendDrop(
        RoutingId sourceRid,
        RoutingId targetRid,
        ServiceWireCodec.BoundSessionSend36 record,
        ZLinkDispatchErrorReason reason,
        Exception? failure = null
    )
    {
        const ZLinkDispatchErrorSurface surface = ZLinkDispatchErrorSurface.StreamSession;
        const ZLinkDispatchMessageKind kind = ZLinkDispatchMessageKind.Send;
        ZLinkRuntimeMetrics.RecordMessageDropped(
            _meshName,
            ZLinkTraceFormat.SurfaceKey(surface),
            ZLinkTraceFormat.MessageKindKey(kind),
            ZLinkTraceFormat.DispatchReasonKey(reason)
        );
        if (_flow is { DispatchErrorsEnabled: true } flow)
            flow.TraceDispatchError(
                new ZLinkDispatchFailure(
                    surface,
                    kind,
                    reason,
                    ZLinkDispatchErrorAction.Drop,
                    PacketName: null,
                    ActorId: record.Actor.Actor.ActorId.Value,
                    SourceRid: sourceRid.ToHex(),
                    TargetRid: targetRid.ToHex(),
                    Exception: failure,
                    MeshName: _meshName
                )
            );
    }

    public void SetInstanceSpotActivationTarget(IInstanceSpotActivationTarget target)
    {
        ArgumentNullException.ThrowIfNull(target);
        RunState(() =>
        {
            ThrowIfDisposed();
            if (
                _instanceSpotActivationTarget is not null
                && !ReferenceEquals(_instanceSpotActivationTarget, target)
            )
                throw new InvalidOperationException(
                    "An Instance Spot activation target is already registered."
                );
            _instanceSpotActivationTarget = target;
        });
    }

    public void SetRelocationReplyRelayTarget(IRelocationReplyRelayTarget target)
    {
        ArgumentNullException.ThrowIfNull(target);
        RunState(() =>
        {
            if (
                _relocationReplyRelayTarget is not null
                && !ReferenceEquals(_relocationReplyRelayTarget, target)
            )
                throw new InvalidOperationException(
                    "A relocation reply relay target is already registered."
                );
            _relocationReplyRelayTarget = target;
        });
    }

    public void SetCanonicalRelocationTarget(ICanonicalRelocationTarget target)
    {
        ArgumentNullException.ThrowIfNull(target);
        RunState(() =>
        {
            if (
                _canonicalRelocationTarget is not null
                && !ReferenceEquals(_canonicalRelocationTarget, target)
            )
                throw new InvalidOperationException(
                    "A canonical relocation target is already registered."
                );
            _canonicalRelocationTarget = target;
        });
    }

    public void SetSessionRelocationBarrierTarget(ISessionRelocationBarrierTarget target)
    {
        ArgumentNullException.ThrowIfNull(target);
        RunState(() =>
        {
            if (
                _sessionRelocationBarrierTarget is not null
                && !ReferenceEquals(_sessionRelocationBarrierTarget, target)
            )
                throw new InvalidOperationException(
                    "A session relocation barrier target is already registered."
                );
            _sessionRelocationBarrierTarget = target;
        });
    }

    public async ValueTask<ZLinkServiceWireCodec.ReplyRelayAckRecord> RelayRelocationReplyAsync(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.ReplyRelayRecord relay,
        ZLinkServiceWireCodec.RequestSourceFence expectedSource,
        IReadOnlyList<Message> payload,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(payload);
        if (expectedSource.NodeRid != targetNodeRid)
            throw new ArgumentException(
                "The expected request source must identify the ACK target.",
                nameof(expectedSource)
            );
        // All application parts are packed into one wire payload frame.
        if (!IsReplyRelayPayloadAllowed(relay.TerminalResult, payload.Count == 0 ? 0 : 1))
            throw new ArgumentException(
                "A failed relocation reply cannot carry application payload.",
                nameof(payload)
            );
        var key = PendingReplyRelayKey.Create(targetNodeRid, relay);
        var pending = new PendingReplyRelay(expectedSource, relay);
        if (!_pendingReplyRelays.TryAdd(key, pending))
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "The relocation reply is already awaiting an acknowledgement.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        try
        {
            if (targetNodeRid == _routingId)
            {
                var localTarget =
                    RunState(() => _relocationReplyRelayTarget)
                    ?? throw new InvalidOperationException(
                        "Local relocation reply relay is unavailable."
                    );
                var acknowledgement = await localTarget
                    .RelayAsync(
                        relay,
                        _routingId,
                        _lifecycleGeneration,
                        payload.Select(Message.From).ToArray(),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (acknowledgement is { } accepted)
                    ProcessReplyRelayAck(_routingId, _lifecycleGeneration, accepted);
            }
            else
            {
                var peer = await _lane
                    .RunAsync(() =>
                    {
                        _peersByRid.TryGetValue(targetNodeRid, out var value);
                        return value;
                    })
                    .ConfigureAwait(false);
                if (peer is null || !peer.Admitted)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        $"MeshNode '{targetNodeRid}' is not connected.",
                        ZLinkRetryAdvice.RetryAfterBackoff
                    );
                var wire = new List<ReadOnlyMemory<byte>>(payload.Count == 0 ? 1 : 2)
                {
                    ZLinkServiceWireCodec.EncodeReplyRelay(relay),
                };
                if (payload.Count != 0)
                    wire.Add(
                        ZLinkApplicationPayloadEnvelopeCodec.EncodeFrameworkMultipart(payload)
                    );
                try
                {
                    await SendRoutedAsync(peer.PhysicalRoutingId, wire, cancellationToken)
                        .ConfigureAwait(false);
                }
                catch (ZlinkException exception)
                {
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Rejected,
                        "The relocation reply relay could not be submitted.",
                        ZLinkRetryAdvice.RetryAfterBackoff,
                        exception
                    );
                }
            }
            var effectiveTimeout =
                timeout <= TimeSpan.Zero ? DefaultServiceRequestTimeout : timeout;
            return await pending
                .Completion.Task.WaitAsync(effectiveTimeout, cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            _pendingReplyRelays.TryRemove(
                new KeyValuePair<PendingReplyRelayKey, PendingReplyRelay>(key, pending)
            );
        }
    }

    public async ValueTask<ZLinkServiceWireCodec.RelocationReadyRecord> PrepareCanonicalRelocationAsync(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        ZLinkRelocationTransferPayload payload,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(payload);
        if (
            prepare.PayloadTotalLength != (ulong)payload.TotalLength
            || prepare.PayloadChunkCount != (uint)payload.ChunkCount
            || prepare.PayloadChecksumCrc32c != payload.ChecksumCrc32c
        )
            throw new ArgumentException(
                "Command 40 manifest does not match the transfer payload.",
                nameof(payload)
            );
        var effectiveTimeout = timeout > TimeSpan.Zero ? timeout : DefaultServiceRequestTimeout;
        var originalDeadline = _deadlineClock.Elapsed + effectiveTimeout;
        var key = new PendingRelocationPrepareKey(
            targetNodeRid,
            prepare.RelocationId,
            prepare.TargetAttemptGeneration,
            prepare.Coordinator
        );
        var fingerprint = SHA256.HashData(ZLinkServiceWireCodec.EncodeRelocationPrepare(prepare));
        var created = new PendingRelocationPrepare(prepare, fingerprint);
        PendingRelocationPrepare pending;
        while (true)
        {
            if (_pendingRelocationPrepares.TryAdd(key, created))
            {
                pending = created;
                break;
            }
            if (!_pendingRelocationPrepares.TryGetValue(key, out pending!))
                continue;
            if (!pending.Fingerprint.AsSpan().SequenceEqual(fingerprint))
                throw new InvalidDataException(
                    "A canonical relocation retry changed command 40 fields."
                );
            if (pending.TryAcquireWaiter())
                break;
            _pendingRelocationPrepares.TryRemove(
                new KeyValuePair<PendingRelocationPrepareKey, PendingRelocationPrepare>(
                    key,
                    pending
                )
            );
        }
        var requestAdmission = new ZLinkRequestAdmission();
        Func<ManagedRequestCompletion, ZLinkServiceWireCodec.RelocationReadyRecord> decode;
        {
            var receiverTarget = targetNodeRid;
            var receiverPrepare = prepare;
            decode = completion =>
                DecodeCanonicalRelocationPrepareReply(
                    receiverTarget,
                    receiverPrepare,
                    DecodeDeadlineReply(completion)
                );
        }
        Action<ZLinkServiceWireCodec.RelocationReadyRecord> publishReady;
        {
            var sharedReady = pending.Ready;
            publishReady = ready =>
            {
                if (sharedReady.TrySetResult(ready))
                    TraceRelocationStage(
                        prepare,
                        ZLinkMessageFlowOutcome.ReplyReceived,
                        "relay_ready_received"
                    );
                else if (
                    !sharedReady.Task.IsCompletedSuccessfully
                    || sharedReady.Task.Result != ready
                )
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.ProtocolError,
                        "The canonical relocation prepare received conflicting replies.",
                        ZLinkRetryAdvice.DoNotRetry
                    );
            };
        }
        try
        {
            return await RunDeadlineRequestAsync(
                    effectiveTimeout,
                    cancellationToken,
                    decode,
                    async (operation, terminal) =>
                    {
                        using var lifetime = await _lane
                            .RunAsync(() => new NativeDurableRequestLifetime(this, targetNodeRid))
                            .ConfigureAwait(false);
                        lifetime.Bind(() =>
                            TakeEndedNativeRequest(
                                operation,
                                default,
                                lifetime.CreateEndedFailure()
                            )
                        );
                        using var shutdown = (_stop?.Token ?? default).Register(() =>
                            CompleteManagedOperation(
                                operation,
                                RequestResult.Terminated,
                                0,
                                Array.Empty<Message>()
                            )
                        );
                        var ready = await ZLinkDurableRequest
                            .RequestAsync(
                                [],
                                operation.DeadlineStartTimestamp,
                                operation.DeadlineTimeout,
                                async (wire, remaining, attemptToken) =>
                                {
                                    TraceRelocationStage(
                                        prepare,
                                        ZLinkMessageFlowOutcome.Dispatched,
                                        "prepare_submit"
                                    );
                                    var chunkPeer =
                                        await _lane
                                            .RunAsync(() =>
                                                _peersByRid.GetValueOrDefault(targetNodeRid)
                                            )
                                            .ConfigureAwait(false)
                                        ?? throw new ZlinkSubmitException(
                                            ZlinkSubmitException.ErrorCode.NotConnected
                                        );
                                    var physicalRoutingId = chunkPeer.PhysicalRoutingId;
                                    if (
                                        RequireDirectPeer(
                                            targetNodeRid,
                                            prepare.Target.NodeGeneration
                                        ).PhysicalRoutingId != physicalRoutingId
                                    )
                                        throw new ZlinkSubmitException(
                                            ZlinkSubmitException.ErrorCode.NotConnected
                                        );
                                    TraceRelocationStage(
                                        prepare,
                                        ZLinkMessageFlowOutcome.Admitted,
                                        "prepare_peer_ready"
                                    );
                                    // Capture the physical receiver before submission; caller cleanup may retire its entry.
                                    attemptToken.ThrowIfCancellationRequested();
                                    var replyAdmission = _channelSelection
                                        .DirectPeer(physicalRoutingId)
                                        ?.Liveness;
                                    var physical = SubmitNativeWireAsync(
                                            physicalRoutingId,
                                            [
                                                Message.From(
                                                    ZLinkServiceWireCodec.EncodeRelocationPrepare(
                                                        prepare
                                                    )
                                                ),
                                            ],
                                            operation.Deadline - _deadlineClock.Elapsed,
                                            out var nativeAdmission,
                                            CancellationToken.None,
                                            admission: replyAdmission,
                                            requestAdmission: requestAdmission
                                        )
                                        .AsTask();
                                    var chunks = SubmitChunksAsync();
                                    _ = ObserveNativeDeadlineReplyAsync(
                                        operation,
                                        physical,
                                        decode,
                                        chunks,
                                        publishReady,
                                        receiveAdmission: replyAdmission
                                    );

                                    async Task SubmitChunksAsync()
                                    {
                                        await nativeAdmission
                                            .WaitAsync(attemptToken)
                                            .ConfigureAwait(false);
                                        TraceRelocationStage(
                                            prepare,
                                            ZLinkMessageFlowOutcome.Sent,
                                            "prepare_submitted"
                                        );
                                        // Command 40 and all chunks use this same ordered connection.
                                        await SendRelocationStateChunksAsync(
                                                chunkPeer,
                                                prepare,
                                                payload,
                                                attemptToken
                                            )
                                            .ConfigureAwait(false);
                                    }
                                    await chunks.ConfigureAwait(false);
                                    TraceRelocationStage(
                                        prepare,
                                        ZLinkMessageFlowOutcome.Sent,
                                        "chunks_sent"
                                    );
                                    var relayReady = await pending
                                        .Ready.Task.WaitAsync(attemptToken)
                                        .ConfigureAwait(false);
                                    return relayReady;
                                },
                                operation.Token,
                                () =>
                                    ObservePeerRoute(targetNodeRid, prepare.Target.NodeGeneration),
                                _deadlineTimeProvider,
                                terminal
                            )
                            .ConfigureAwait(false);
                        CompleteManagedOperation(operation, ready);
                    },
                    absoluteDeadline: originalDeadline,
                    mapFailure: error =>
                        error switch
                        {
                            ZlinkSubmitException submit =>
                                ZLinkRequestFailureMapper.CreateSubmitException(
                                    submit,
                                    "The canonical relocation prepare",
                                    completionFailure: false
                                ),
                            ZlinkRequestException completion =>
                                ZLinkRequestFailureMapper.CreateCompletionException(
                                    (RequestResult)(int)completion.Result,
                                    "The canonical relocation prepare",
                                    completion
                                ),
                            ZLinkRequestTerminalException terminal =>
                                ZLinkRequestFailureMapper.CreateCompletionException(
                                    terminal.Result,
                                    terminal.FailureErrno,
                                    "The canonical relocation prepare"
                                ),
                            _ => error,
                        },
                    requestAdmission: requestAdmission
                )
                .ConfigureAwait(false);
        }
        catch (ZLinkFrameworkException exception)
        {
            TraceRelocationStage(
                prepare,
                ZLinkMessageFlowOutcome.Completed,
                "prepare_failed",
                exception
            );
            throw;
        }
        finally
        {
            if (pending.ReleaseWaiter())
                _pendingRelocationPrepares.TryRemove(
                    new KeyValuePair<PendingRelocationPrepareKey, PendingRelocationPrepare>(
                        key,
                        pending
                    )
                );
        }
    }

    private void TraceRelocationStage(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        ZLinkMessageFlowOutcome outcome,
        string detail,
        Exception? error = null
    )
    {
        var result = error is null
            ? ZLinkMessageFlowResult.Succeeded
            : ZLinkMessageFlowResult.Failed;
        // Spec 26 Cost Rule: formatting, error normalization and the event
        // allocation belong behind the existing live diagnostics gate.
        if (_flow is not { } flow || !flow.Enabled(outcome, result))
            return;
        var errorDetails = ZLinkTraceFormat.DispatchErrorDetails(error);
        flow.Trace(
            new ZLinkMessageFlowEvent(
                outcome,
                ZLinkDispatchErrorSurface.ActorRelocation,
                ZLinkDispatchMessageKind.Control,
                PacketName: nameof(ServiceWireConstants.Command.RelocationPrepare),
                CorrelationId: $"{prepare.RelocationId.High:x16}{prepare.RelocationId.Low:x16}:{prepare.TargetAttemptGeneration}",
                SourceRid: prepare.SourceNodeRid.ToHex(),
                TargetRid: prepare.Target.NodeRid.ToHex(),
                ServerRid: _routingId.ToHex(),
                SpotId: prepare.Object.Kind == (byte)ServiceWireCodec.StatefulObjectKind.Actor
                    ? null
                    : prepare.Object.ObjectId,
                ActorId: prepare.Object.Kind == (byte)ServiceWireCodec.StatefulObjectKind.Actor
                    ? prepare.Object.ObjectId
                    : null,
                Result: result
            )
            {
                Detail = detail,
                ErrorType = errorDetails.Type,
                ErrorMessage = errorDetails.Message,
            }
        );
    }

    public async ValueTask SendCanonicalActorLeftAsync(
        RoutingId targetNodeRid,
        ServiceWireCodec.ActorLeft29 command,
        CancellationToken cancellationToken
    )
    {
        var peer = await _lane
            .RunAsync(() => _peersByRid.GetValueOrDefault(targetNodeRid))
            .ConfigureAwait(false);
        if (peer is null)
            throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected);
        await SendCanonicalRelocationRecordAsync(
                peer,
                ServiceWireCodec.EncodeActorLeft29Header(
                    command,
                    ServiceWireCodec.DecodeContext.Empty
                ),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    public async ValueTask SendCanonicalRelocationDataAsync(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.RelocationDataRecord data,
        CancellationToken cancellationToken
    )
    {
        var peer = await _lane
            .RunAsync(() =>
            {
                _peersByRid.TryGetValue(targetNodeRid, out var value);
                return value;
            })
            .ConfigureAwait(false);
        if (peer is null || !peer.Admitted)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "The canonical relocation target is not connected.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        await SendCanonicalRelocationRecordAsync(
                peer,
                ZLinkServiceWireCodec.EncodeRelocationData(data),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    public async ValueTask SendCanonicalRelocationCutoverAsync(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.RelocationCutoverRecord cutover,
        CancellationToken cancellationToken
    )
    {
        var peer = await _lane
            .RunAsync(() =>
            {
                _peersByRid.TryGetValue(targetNodeRid, out var value);
                return value;
            })
            .ConfigureAwait(false);
        if (peer is null || !peer.Admitted)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "The canonical relocation target is not connected.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        await SendCanonicalRelocationRecordAsync(
                peer,
                ZLinkServiceWireCodec.EncodeRelocationCutover(cutover),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private async ValueTask SendRelocationStateChunksAsync(
        Peer peer,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        ZLinkRelocationTransferPayload payload,
        CancellationToken cancellationToken
    )
    {
        var peerBudget = _relocationPeerBudgets.GetOrAdd(
            peer.RoutingId,
            _ => new ZLinkRelocationTransferBudget(RelocationInFlightPayloadBudget)
        );
        var nodeBudget = _relocationNodeBudget ??= new ZLinkRelocationTransferBudget(
            RelocationNodeInFlightPayloadBudget
        );
        for (var ordinal = 0; ordinal < payload.ChunkCount; ordinal++)
        {
            var encoded = ZLinkServiceWireCodec.EncodeRelocationState(
                new ZLinkServiceWireCodec.RelocationStateRecord(
                    prepare.RelocationId,
                    prepare.TargetAttemptGeneration,
                    prepare.Coordinator,
                    1,
                    prepare.Object,
                    checked((uint)ordinal),
                    payload.Chunk(ordinal)
                )
            );
            //  Phase 1 budget accounting: the encoded frame bytes are charged
            //  for the submit-to-terminal window of each chunk.
            await peerBudget
                .ChargeAsync(encoded.LongLength, cancellationToken)
                .ConfigureAwait(false);
            try
            {
                await nodeBudget
                    .ChargeAsync(encoded.LongLength, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch
            {
                peerBudget.Release(encoded.LongLength);
                throw;
            }
            try
            {
                await SendCanonicalRelocationRecordAsync(peer, encoded, cancellationToken)
                    .ConfigureAwait(false);
            }
            finally
            {
                nodeBudget.Release(encoded.LongLength);
                peerBudget.Release(encoded.LongLength);
            }
        }
    }

    public ValueTask<ZLinkServiceWireCodec.SessionRelocationSealedRecord> SealSessionRelocationAsync(
        RoutingId sessionOwnerNodeRid,
        ZLinkServiceWireCodec.SessionRelocationSealRecord seal,
        TimeSpan timeout,
        CancellationToken cancellationToken
    ) => RunSessionRelocationSealAsync(sessionOwnerNodeRid, seal, timeout, cancellationToken);

    private async ValueTask<ZLinkServiceWireCodec.SessionRelocationSealedRecord> RunSessionRelocationSealAsync(
        RoutingId sessionOwnerNodeRid,
        ZLinkServiceWireCodec.SessionRelocationSealRecord seal,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        var key = PendingSessionRelocationKey.Create(sessionOwnerNodeRid, seal);
        var encoded = ZLinkServiceWireCodec.EncodeSessionRelocationSeal(seal);
        var fingerprint = SHA256.HashData(encoded);
        if (_sessionRelocationSealReplyTerminals.TryGetValue(key, out var terminal))
        {
            if (!CryptographicOperations.FixedTimeEquals(terminal.Fingerprint, fingerprint))
                throw new InvalidDataException("A command 42 retry changed fields.");
            return await terminal.Completion.Task.ConfigureAwait(false);
        }
        Peer peer = RequireSessionRelocationPeer(sessionOwnerNodeRid);
        var pending = new PendingSessionRelocationSeal(fingerprint, seal);
        if (!_pendingSessionRelocationSeals.TryAdd(key, pending))
        {
            if (
                !_pendingSessionRelocationSeals.TryGetValue(key, out pending!)
                || !CryptographicOperations.FixedTimeEquals(pending.Fingerprint, fingerprint)
            )
                throw new InvalidDataException("A command 42 retry changed fields.");
        }
        try
        {
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(
                cancellationToken,
                _stop?.Token ?? CancellationToken.None
            );
            deadline.CancelAfter(timeout > TimeSpan.Zero ? timeout : DefaultServiceRequestTimeout);
            await SendCanonicalRelocationRecordAsync(peer, encoded, deadline.Token)
                .ConfigureAwait(false);
            var response = await pending
                .Completion.Task.WaitAsync(deadline.Token)
                .ConfigureAwait(false);
            _sessionRelocationSealReplyTerminals.TryAdd(key, pending);
            return response;
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                "The session relocation seal was not acknowledged.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        }
        finally
        {
            _pendingSessionRelocationSeals.TryRemove(
                new KeyValuePair<PendingSessionRelocationKey, PendingSessionRelocationSeal>(
                    key,
                    pending
                )
            );
        }
    }

    public async ValueTask RouteSessionRelocationAsync(
        RoutingId sessionOwnerNodeRid,
        ZLinkServiceWireCodec.SessionRelocationRouteRecord route,
        CancellationToken cancellationToken
    )
    {
        var peer = RequireSessionRelocationPeer(sessionOwnerNodeRid);
        var encoded = ZLinkServiceWireCodec.EncodeSessionRelocationRoute(route);
        await SendCanonicalRelocationRecordAsync(peer, encoded, cancellationToken)
            .ConfigureAwait(false);
    }

    private Peer RequireSessionRelocationPeer(RoutingId targetNodeRid)
    {
        var peer = RunState(() =>
        {
            _peersByRid.TryGetValue(targetNodeRid, out var value);
            return value;
        });
        // Admission succeeds only after framework-service-v12 is decoded, so
        // this is also the capability preflight for commands 42-45.
        if (peer is null || !peer.Admitted || peer.Admission is null)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                "The session relocation owner lacks framework-service-v12 capability evidence.",
                ZLinkRetryAdvice.DoNotRetry
            );
        return peer;
    }

    private async ValueTask SendCanonicalRelocationRecordAsync(
        Peer expectedPeer,
        byte[] encoded,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var current = await _lane
            .RunAsync(() =>
            {
                _peersByRid.TryGetValue(expectedPeer.RoutingId, out var value);
                return value;
            })
            .ConfigureAwait(false);
        if (!ReferenceEquals(current, expectedPeer) || !expectedPeer.Admitted)
            throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected);

        await SendRoutedAsync(expectedPeer.PhysicalRoutingId, [encoded], cancellationToken)
            .ConfigureAwait(false);
    }

    public SubmitResult ActivateInstanceSpot(
        InstanceSpotActivationTarget target,
        string sourceSpotId,
        IReadOnlyList<Message> parts,
        bool request,
        out MeshOperationId operationId,
        ulong deadlineUnixMs,
        TimeSpan timeout = default,
        SendFlags flags = SendFlags.None,
        ReadOnlyMemory<byte> metadata = default
    ) =>
        SubmitInstanceSpotActivation(
            target,
            sourceSpotId,
            parts,
            request,
            null,
            out operationId,
            deadlineUnixMs,
            timeout,
            metadata
        );

    internal SubmitResult ActivateInstanceSpot(
        InstanceSpotActivationTarget target,
        string sourceSpotId,
        IReadOnlyList<Message> parts,
        MeshOperationId correlationId,
        ulong deadlineUnixMs,
        TimeSpan timeout = default,
        SendFlags flags = SendFlags.None,
        ReadOnlyMemory<byte> metadata = default,
        ZLinkRequestAdmission? requestAdmission = null
    ) =>
        SubmitInstanceSpotActivation(
            target,
            sourceSpotId,
            parts,
            true,
            correlationId,
            out _,
            deadlineUnixMs,
            timeout,
            metadata,
            requestAdmission: requestAdmission
        );

    private static readonly TimeSpan DefaultServiceRequestTimeout = TimeSpan.FromSeconds(30);

    private SubmitResult SubmitInstanceSpotActivation(
        InstanceSpotActivationTarget target,
        string sourceSpotId,
        IReadOnlyList<Message> parts,
        bool request,
        MeshOperationId? requestedOperationId,
        out MeshOperationId operationId,
        ulong deadlineUnixMs,
        TimeSpan timeout,
        ReadOnlyMemory<byte> metadata,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        ArgumentNullException.ThrowIfNull(parts);
        if (parts.Count == 0)
            throw new ArgumentException(
                "The first Instance Spot message is required.",
                nameof(parts)
            );
        if (target.TargetNodeRid == _routingId)
            throw new ArgumentException(
                "Command 39 cold activation is reserved for a remote target.",
                nameof(target)
            );
        var peer = RunState(() => _peersByRid.GetValueOrDefault(target.TargetNodeRid));
        if (
            !request
            && (
                peer is not { Admitted: true }
                || peer.LifecycleGeneration != target.TargetNodeGeneration
            )
        )
        {
            operationId = default;
            return SubmitResult.NotConnected;
        }
        operationId = requestedOperationId ?? NextStandaloneOperationId();
        var correlation = request ? operationId.Low : 0;
        var effectiveTimeout = timeout <= TimeSpan.Zero ? DefaultServiceRequestTimeout : timeout;
        if (request)
        {
            deadlineUnixMs = Math.Min(
                deadlineUnixMs,
                checked((ulong)DateTimeOffset.UtcNow.Add(effectiveTimeout).ToUnixTimeMilliseconds())
            );
        }
        var operation = new InstanceSpotActivationOperation(
            target,
            _routingId,
            _lifecycleGeneration,
            sourceSpotId,
            operationId,
            request,
            correlation,
            deadlineUnixMs
        );
        // Validate and encode before publishing the source pending operation.
        var head = ZLinkServiceWireCodec.EncodeInstanceSpotActivation(operation, !metadata.IsEmpty);
        var requestWire = request
            ? CreateApplicationWire(Message.From(head), parts, metadata)
            : null;
        var sendWire = request ? null : CreateStatefulWire(head, parts, metadata);
        PendingOperation? pending = null;
        if (request)
        {
            try
            {
                CreateOperation(
                    MeshOperationKind.InstanceSpotRequest,
                    operationId,
                    out correlation,
                    out pending,
                    managedTimeout: effectiveTimeout,
                    requestAdmission: requestAdmission,
                    originalDeadlineUnixMs: deadlineUnixMs
                );
            }
            catch
            {
                DisposeParts(requestWire!);
                throw;
            }
        }
        var submit = pending is null
            ? SubmitRoutedApplicationSend(peer!, sendWire!)
            : SubmitNativeDurableRequest(
                target.TargetNodeRid,
                target.TargetNodeGeneration,
                pending,
                requestWire!,
                requestAdmission,
                (operation, result, replies) =>
                    CompleteNativeApplicationRequest(operation, result, replies)
            );
        if (submit != SubmitResult.Ok)
        {
            if (pending is not null)
            {
                if (TryRemoveOperation(correlation, out _))
                    pending.Cancel();
            }
            operationId = default;
            return submit;
        }
        return SubmitResult.Ok;
    }

    private SubmitResult SubmitRoutedApplicationSend(
        Peer peer,
        IReadOnlyList<ReadOnlyMemory<byte>> wire
    )
    {
        if (!TryScheduleRoutedSend(peer.PhysicalRoutingId, wire))
        {
            Publish(MeshMonitorEventKind.Backpressured, peerRid: peer.RoutingId);
            return SubmitResult.Backpressured;
        }
        Publish(MeshMonitorEventKind.MessageSubmitted, peerRid: peer.RoutingId);
        return SubmitResult.Ok;
    }

    public SubmitResult CreateUserSpot(
        RoutingId targetNodeRid,
        string spotId,
        string stableType,
        ObjectReservationFence reservation,
        ulong deadlineUnixMs,
        out MeshOperationId operationId,
        TimeSpan timeout = default
    )
    {
        if (targetNodeRid == _routingId)
            throw new ArgumentException(
                "Command 47 is reserved for a remote User Spot target.",
                nameof(targetNodeRid)
            );
        if (reservation.TargetNodeRid != targetNodeRid)
            throw new ArgumentException(
                "The reservation target must match the command target.",
                nameof(reservation)
            );
        return SubmitInfrastructureOperation(
            targetNodeRid,
            reservation.TargetNodeGeneration,
            MeshOperationKind.UserSpotCreate,
            (correlation, operation) =>
                ZLinkServiceWireCodec.EncodeUserSpotCreate(
                    new UserSpotCreateOperation(
                        correlation,
                        operation,
                        _routingId,
                        _lifecycleGeneration,
                        spotId,
                        stableType,
                        reservation,
                        deadlineUnixMs
                    )
                ),
            out operationId,
            timeout
        );
    }

    internal SubmitResult CreateUserSpot(
        RoutingId targetNodeRid,
        string spotId,
        string stableType,
        ObjectReservationFence reservation,
        ulong deadlineUnixMs,
        MeshOperationId correlationId,
        TimeSpan timeout = default
    )
    {
        if (targetNodeRid == _routingId)
            throw new ArgumentException(
                "Command 47 is reserved for a remote User Spot target.",
                nameof(targetNodeRid)
            );
        if (reservation.TargetNodeRid != targetNodeRid)
            throw new ArgumentException(
                "The reservation target must match the command target.",
                nameof(reservation)
            );
        var result = SubmitInfrastructureOperation(
            targetNodeRid,
            reservation.TargetNodeGeneration,
            MeshOperationKind.UserSpotCreate,
            (correlation, operation) =>
                ZLinkServiceWireCodec.EncodeUserSpotCreate(
                    new UserSpotCreateOperation(
                        correlation,
                        operation,
                        _routingId,
                        _lifecycleGeneration,
                        spotId,
                        stableType,
                        reservation,
                        deadlineUnixMs
                    )
                ),
            out _,
            timeout,
            correlationId
        );
        return result;
    }

    public SubmitResult CloseUserSpot(
        RoutingId targetNodeRid,
        UserSpotCloseFence target,
        ulong deadlineUnixMs,
        out MeshOperationId operationId,
        TimeSpan timeout = default
    )
    {
        if (targetNodeRid == _routingId)
            throw new ArgumentException(
                "Command 48 is reserved for a remote User Spot owner.",
                nameof(targetNodeRid)
            );
        if (target.TargetNodeRid != targetNodeRid)
            throw new ArgumentException(
                "The close fence target must match the command target.",
                nameof(target)
            );
        return SubmitInfrastructureOperation(
            targetNodeRid,
            target.TargetNodeGeneration,
            MeshOperationKind.UserSpotClose,
            (correlation, operation) =>
                ZLinkServiceWireCodec.EncodeUserSpotClose(
                    new UserSpotCloseOperation(
                        correlation,
                        operation,
                        _routingId,
                        _lifecycleGeneration,
                        target,
                        deadlineUnixMs
                    )
                ),
            out operationId,
            timeout
        );
    }

    internal SubmitResult CloseUserSpot(
        RoutingId targetNodeRid,
        UserSpotCloseFence target,
        ulong deadlineUnixMs,
        MeshOperationId correlationId,
        TimeSpan timeout = default
    )
    {
        if (targetNodeRid == _routingId)
            throw new ArgumentException(
                "Command 48 is reserved for a remote User Spot owner.",
                nameof(targetNodeRid)
            );
        if (target.TargetNodeRid != targetNodeRid)
            throw new ArgumentException(
                "The close fence target must match the command target.",
                nameof(target)
            );
        return SubmitInfrastructureOperation(
            targetNodeRid,
            target.TargetNodeGeneration,
            MeshOperationKind.UserSpotClose,
            (correlation, operation) =>
                ZLinkServiceWireCodec.EncodeUserSpotClose(
                    new UserSpotCloseOperation(
                        correlation,
                        operation,
                        _routingId,
                        _lifecycleGeneration,
                        target,
                        deadlineUnixMs
                    )
                ),
            out _,
            timeout,
            correlationId
        );
    }

    public SubmitResult CreateActorRemote(
        RoutingId targetNodeRid,
        string actorId,
        string stableType,
        ObjectReservationFence reservation,
        ulong deadlineUnixMs,
        out MeshOperationId operationId,
        TimeSpan timeout = default
    )
    {
        if (targetNodeRid == _routingId)
            throw new ArgumentException(
                "Command 49 is reserved for a remote Actor target.",
                nameof(targetNodeRid)
            );
        if (reservation.TargetNodeRid != targetNodeRid)
            throw new ArgumentException(
                "The reservation target must match the command target.",
                nameof(reservation)
            );
        return SubmitInfrastructureOperation(
            targetNodeRid,
            reservation.TargetNodeGeneration,
            MeshOperationKind.ActorCreate,
            (correlation, operation) =>
                ZLinkServiceWireCodec.EncodeActorCreate(
                    new ActorCreateOperation(
                        correlation,
                        operation,
                        _routingId,
                        _lifecycleGeneration,
                        actorId,
                        stableType,
                        reservation,
                        deadlineUnixMs
                    )
                ),
            out operationId,
            timeout
        );
    }

    internal SubmitResult CreateActorRemote(
        RoutingId targetNodeRid,
        string actorId,
        string stableType,
        ObjectReservationFence reservation,
        ZLinkCreationOperationId creationOperation,
        ulong deadlineUnixMs,
        MeshOperationId correlationId,
        TimeSpan timeout = default
    )
    {
        if (targetNodeRid == _routingId)
            throw new ArgumentException(
                "Command 49 is reserved for a remote Actor target.",
                nameof(targetNodeRid)
            );
        if (reservation.TargetNodeRid != targetNodeRid)
            throw new ArgumentException(
                "The reservation target must match the command target.",
                nameof(reservation)
            );
        if (
            creationOperation.SourceNodeRid != _routingId
            || creationOperation.SourceNodeGeneration != _lifecycleGeneration
            || creationOperation.OperationIdHigh == 0 && creationOperation.OperationIdLow == 0
        )
            throw new ArgumentException(
                "The creation operation identity must belong to this source node.",
                nameof(creationOperation)
            );
        return SubmitInfrastructureOperation(
            targetNodeRid,
            reservation.TargetNodeGeneration,
            MeshOperationKind.ActorCreate,
            (correlation, _) =>
                ZLinkServiceWireCodec.EncodeActorCreate(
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
                        reservation,
                        deadlineUnixMs
                    )
                ),
            out _,
            timeout,
            correlationId
        );
    }

    public async ValueTask SendActorDestroyAsync(
        ActorRef actor,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        CancellationToken cancellationToken
    )
    {
        var peer = RequireDirectPeer(actor.NodeRid, targetNodeGeneration);
        var operation = new ActorDestroyOperation(
            NextStandaloneOperationId().Low,
            actor,
            actor.NodeRid,
            targetNodeGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration
        );
        await SendDirectWireAsync(
                peer.PhysicalRoutingId,
                [ZLinkServiceWireCodec.EncodeActorDestroy(operation)],
                cancellationToken
            )
            .ConfigureAwait(false);
        Publish(MeshMonitorEventKind.MessageSubmitted, peerRid: actor.NodeRid);
    }

    internal SubmitResult ResubmitUserSpotOperation(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.UserSpotOperationRecord operation
    )
    {
        var sourceNodeRid =
            operation.Command == ServiceWireConstants.Command.UserSpotCreate
                ? operation.Create.SourceNodeRid
                : operation.Close.SourceNodeRid;
        var sourceNodeGeneration =
            operation.Command == ServiceWireConstants.Command.UserSpotCreate
                ? operation.Create.SourceNodeGeneration
                : operation.Close.SourceNodeGeneration;
        if (sourceNodeRid != _routingId || sourceNodeGeneration != _lifecycleGeneration)
            throw new ArgumentException(
                "The operation source must match this MeshNode.",
                nameof(operation)
            );
        var peer = RunState(() =>
        {
            _peersByRid.TryGetValue(targetNodeRid, out var value);
            return value;
        });
        if (peer is null || !peer.Admitted)
            return SubmitResult.NotConnected;
        var head =
            operation.Command == ServiceWireConstants.Command.UserSpotCreate
                ? ZLinkServiceWireCodec.EncodeUserSpotCreate(operation.Create)
                : ZLinkServiceWireCodec.EncodeUserSpotClose(operation.Close);
        return TryScheduleRoutedSend(peer.PhysicalRoutingId, [head])
            ? SubmitResult.Ok
            : SubmitResult.Backpressured;
    }

    internal int RetainedUserSpotOperationCount =>
        AwaitStateLane(_remoteUserSpotLane.RunAsync(() => _remoteUserSpotOperations.Count));

    internal SubmitResult ResubmitActorCreateOperation(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.ActorCreateOperationRecord record
    )
    {
        var operation = record.Operation;
        if (
            operation.SourceNodeRid != _routingId
            || operation.SourceNodeGeneration != _lifecycleGeneration
        )
            throw new ArgumentException(
                "The operation source must match this MeshNode.",
                nameof(record)
            );
        var peer = RunState(() =>
        {
            _peersByRid.TryGetValue(targetNodeRid, out var value);
            return value;
        });
        if (peer is null || !peer.Admitted)
            return SubmitResult.NotConnected;
        var head = ZLinkServiceWireCodec.EncodeActorCreate(operation);
        return TryScheduleRoutedSend(peer.PhysicalRoutingId, [head])
            ? SubmitResult.Ok
            : SubmitResult.Backpressured;
    }

    internal int PendingCanonicalRelocationPrepareCount =>
        RunOperation(() => _pendingRelocationPrepares.Count);

    public MeshNodeStatus Status()
    {
        return RunState(() =>
        {
            var admitted = 0;
            var draining = 0;
            foreach (var peer in _peersByRid.Values)
            {
                if (peer.Admitted)
                    admitted++;
                if (peer.State == MeshPeerState.Draining)
                    draining++;
            }
            var pendingApplication = 0;
            var pendingInfrastructure = 0;
            foreach (var entry in _ownedMailboxes)
            {
                if (entry.Key.Domain == MeshReadyDomains.Application)
                    pendingApplication = checked(pendingApplication + entry.Value.Count);
                if (entry.Key.Domain == MeshReadyDomains.Infrastructure)
                    pendingInfrastructure = checked(pendingInfrastructure + entry.Value.Count);
            }
            var pendingBytes = checked((ulong)Math.Max(0, Volatile.Read(ref _queuedBytes)));
            return new MeshNodeStatus(
                _state,
                _routingId,
                _meshName,
                _bindEndpoint,
                _lifecycleGeneration,
                _descriptorRevision,
                checked((uint)_channels.Count),
                checked((uint)(_peersByIntent.Count + VisibleInboundPeersUnderLock().Count())),
                checked((uint)admitted),
                checked((uint)draining),
                checked((ulong)pendingApplication),
                checked((ulong)pendingInfrastructure),
                pendingBytes,
                0,
                checked((ulong)Environment.TickCount64)
            );
        });
    }

    internal ZLinkRouteMeshTargetClassification ClassifyLiveRouterTarget(RoutingId targetRid) =>
        _channelSelection.ClassifyRouterTarget(targetRid);

    internal ulong LifecycleGeneration => _lifecycleGeneration;

    // The peer and channel inputs are valid only within the callback's node turn.
    internal T ReadTopology<TState, T>(
        Func<TState, MeshNodeState, RoutingId, TopologyPeers, T> read,
        TState state
    ) =>
        AwaitStateLane(
            _lane.RunAsync(
                static args =>
                    args.Read(args.State, args.Node._state, args.Node._routingId, new(args.Node)),
                (Read: read, Node: this, State: state)
            )
        );

    internal readonly struct TopologyPeers(ZLinkManagedMeshNode node, RoutingId? filter = null)
    {
        internal TopologyPeers WithRid(RoutingId rid) => new(node, rid);

        public Enumerator GetEnumerator() => new(node, filter);

        internal struct Enumerator(ZLinkManagedMeshNode node, RoutingId? filter)
        {
            private Dictionary<
                ulong,
                ZLinkMeshConnectionIntent
            >.ValueCollection.Enumerator _intents = node._peersByIntent.Values.GetEnumerator();
            private Dictionary<RoutingId, Peer>.ValueCollection.Enumerator _inbound =
                node._peersByRid.Values.GetEnumerator();
            private bool _checkedInboundRid;

            public TopologyPeer Current { get; private set; }

            public bool MoveNext()
            {
                while (_intents.MoveNext())
                {
                    var intent = _intents.Current;
                    var rid = IntentRoutingId(intent);
                    if (filter is not null && rid != filter)
                        continue;
                    var peer = node._peersByRid.GetValueOrDefault(rid);
                    var bound = intent.IsBoundTo(peer);
                    var state = bound ? peer!.State : MeshPeerState.Connecting;
                    var generation = bound ? peer!.LifecycleGeneration : 0;
                    Current = Input(rid, state, generation, peer);
                    return true;
                }

                if (filter is { } inboundRid)
                {
                    if (_checkedInboundRid)
                        return false;
                    _checkedInboundRid = true;
                    if (
                        !node._peersByRid.TryGetValue(inboundRid, out var peer)
                        || !node.IsVisibleInboundPeer(peer)
                    )
                        return false;
                    Current = Input(peer.RoutingId, peer.State, peer.LifecycleGeneration, peer);
                    return true;
                }

                while (_inbound.MoveNext())
                {
                    var peer = _inbound.Current;
                    if (!node.IsVisibleInboundPeer(peer))
                        continue;
                    Current = Input(peer.RoutingId, peer.State, peer.LifecycleGeneration, peer);
                    return true;
                }
                return false;
            }

            private static TopologyPeer Input(
                RoutingId rid,
                MeshPeerState state,
                ulong generation,
                Peer? peer
            ) =>
                new(
                    rid,
                    state,
                    state == MeshPeerState.Closed || rid.IsEmpty
                        ? null
                        : ChannelsForGeneration(peer, generation)
                );
        }
    }

    internal readonly record struct TopologyPeer(
        RoutingId Rid,
        MeshPeerState State,
        IReadOnlyDictionary<string, uint>? Channels
    );

    private static RoutingId IntentRoutingId(ZLinkMeshConnectionIntent intent) =>
        intent.ResolvedRid.IsEmpty ? intent.ExpectedRid ?? default : intent.ResolvedRid;

    internal (
        MeshNodeState State,
        RoutingId RoutingId,
        IReadOnlyList<MeshNodePeer> Peers,
        IReadOnlyList<MeshPeerChannel>[] PeerChannels
    ) MeshTopology() =>
        RunState(() =>
        {
            var peers = PeersOnLane();
            var channels =
                peers.Length == 0
                    ? Array.Empty<IReadOnlyList<MeshPeerChannel>>()
                    : new IReadOnlyList<MeshPeerChannel>[peers.Length];
            for (var index = 0; index < peers.Length; index++)
                channels[index] =
                    peers[index].State == MeshPeerState.Closed || peers[index].RoutingId.IsEmpty
                        ? []
                        : PeerChannelsOnLane(
                            peers[index].RoutingId,
                            peers[index].LifecycleGeneration
                        );
            return (_state, _routingId, (IReadOnlyList<MeshNodePeer>)peers, channels);
        });

    public MeshNodePeer[] Peers() => RunState(PeersOnLane);

    private MeshNodePeer[] PeersOnLane()
    {
        if (_peersByIntent.Count == 0 && _peersByRid.Count == 0)
            return Array.Empty<MeshNodePeer>();
        var peers = new List<MeshNodePeer>(_peersByIntent.Count + _peersByRid.Count);
        foreach (var intent in _peersByIntent.Values)
            peers.Add(intent.Snapshot(_peersByRid.GetValueOrDefault(IntentRoutingId(intent))));
        foreach (var peer in VisibleInboundPeersUnderLock())
            peers.Add(peer.Snapshot());
        return peers.ToArray();
    }

    private IEnumerable<Peer> VisibleInboundPeersUnderLock()
    {
        foreach (var peer in _peersByRid.Values)
            if (IsVisibleInboundPeer(peer))
                yield return peer;
    }

    private bool IsVisibleInboundPeer(Peer peer)
    {
        foreach (var intent in _peersByIntent.Values)
            if (
                intent.IsBoundTo(peer)
                || peer.RouteGeneration == 0
                    && (
                        intent.ResolvedRid == peer.RoutingId || intent.ExpectedRid == peer.RoutingId
                    )
            )
                return false;
        return true;
    }

    public MeshPeerChannel[] PeerChannels(RoutingId peerRid, ulong lifecycleGeneration) =>
        RunState(() => PeerChannelsOnLane(peerRid, lifecycleGeneration));

    private MeshPeerChannel[] PeerChannelsOnLane(RoutingId peerRid, ulong lifecycleGeneration)
    {
        return ChannelsForGeneration(_peersByRid.GetValueOrDefault(peerRid), lifecycleGeneration)
                ?.Select(static channel => new MeshPeerChannel(channel.Key, channel.Value))
                .ToArray()
            ?? [];
    }

    private static IReadOnlyDictionary<string, uint>? ChannelsForGeneration(
        Peer? peer,
        ulong generation
    ) => peer is not null && peer.LifecycleGeneration == generation ? peer.Channels : null;

    public IMeshNodeMonitor OpenMonitor(MeshMonitorEventMask events = MeshMonitorEventMask.All)
    {
        var monitor = new RawMeshMonitor(events);
        RunState(() =>
            Volatile.Write(
                ref _monitorState,
                new([.. _monitorState.Item1, monitor], _monitorState.Item2)
            )
        );
        return monitor;
    }

    public void SetReadyHandler(Func<MeshReadyDomains, MeshReadyDomains> handler)
    {
        _readyHandler = handler ?? throw new ArgumentNullException(nameof(handler));
        // Records may be queued while the node starts, before the framework
        // installs its pull-dispatch pump. Such an enqueue marks ready as
        // posted even though no callback existed. Re-arm the edge when the
        // handler is installed so those records and all later completions can
        // be drained.
        Volatile.Write(ref _readyPosted, 0);
        SignalReadyIfNeeded();
    }

    void IMeshNode.SetCompletionHandler(
        Func<MeshReceiveRecord, IReadOnlyList<Message>, bool> handler
    ) => SetCompletionHandlerCore(handler);

    internal void SetCompletionHandlerCore(
        Func<MeshReceiveRecord, IReadOnlyList<Message>, bool> handler
    )
    {
        ArgumentNullException.ThrowIfNull(handler);
        Volatile.Write(ref _completionHandler, handler);
    }

    // Blocking compatibility surface for callers outside a framework execution context.
    public bool DrainReady(
        MeshReadyDomains domains,
        MeshReadyBatch batch,
        RecvFlags flags = RecvFlags.None
    ) => AwaitStateLane(DrainReadyAsync(domains, batch, flags));

    // The ready registry reserves a take once. The mailbox owns its claim policy
    // and restores readiness when the take leaves more independent records.
    public ValueTask<bool> DrainReadyAsync(
        MeshReadyDomains domains,
        MeshReadyBatch batch,
        RecvFlags flags = RecvFlags.None
    )
    {
        ArgumentNullException.ThrowIfNull(batch);
        if ((domains & MeshReadyDomains.All) == 0)
            return ValueTask.FromResult(false);

        Volatile.Write(ref _readyPosted, 0);
        var first = batch.Count;
        var count = first;
        try
        {
            foreach (var entry in _readyMailboxes)
                if (entry.Value && (entry.Key.Domain & domains) != 0)
                    batch.AddCandidate(entry.Key);

            // Reuse the caller's batch for candidates. Keep the original ordinal
            // as the final key so the in-place sort preserves equal-key order.
            var entries = batch.Entries;
            entries[first..].Sort();
            for (var index = first; index < entries.Length; index++)
            {
                if (count >= batch.MaximumRecords)
                    return ValueTask.FromResult(true);
                var key = entries[index].Key;
                if (!_readyMailboxes.TryUpdate(key, false, true))
                    continue;
                if (!_ownedMailboxes.TryGetValue(key, out var mailbox))
                    continue;
                entries[count++] = new(key, mailbox.CreateClaim(key.OwnerKind), index);
            }
            return ValueTask.FromResult(false);
        }
        finally
        {
            batch.Truncate(count);
        }
    }

    public ISpot CreateSpot()
    {
        var spotId = Guid.NewGuid().ToString("D");
        var spotKey = ZLinkSpotId.FromBoundary(spotId, nameof(spotId));
        return _spots.GetOrAdd(
            spotKey,
            value => new ZLinkManagedSpot(
                this,
                value.Value,
                Interlocked.Increment(ref _nextSpotGeneration),
                NextAuthorityOwnerGeneration()
            )
        );
    }

    public ISpot EntrySpot()
    {
        if (_routingId.IsEmpty)
            throw new InvalidOperationException(
                "The MeshNode routing id must be configured before its Entry Spot is used."
            );
        return RunState(() =>
        {
            // The backend assigns the public Entry Spot id by rekeying this
            // object after the node-rid placeholder has been created. Keep the
            // object reference so later actor creation and lookup use the same
            // logical owner instead of recreating the placeholder under the
            // node routing id.
            var entrySpotId = _routingId.ToString();
            var entrySpotKey = ZLinkSpotId.FromBoundary(entrySpotId, nameof(entrySpotId));
            return _entrySpot ??= _spots.GetOrAdd(
                entrySpotKey,
                value => new ZLinkManagedSpot(
                    this,
                    value.Value,
                    _lifecycleGeneration,
                    _lifecycleGeneration
                )
            );
        });
    }

    public ISpot GetOrCreateSpot(string spotId, out bool created)
    {
        var spotKey = ZLinkSpotId.FromBoundary(spotId, nameof(spotId));
        if (_spots.TryGetValue(spotKey, out var existing))
        {
            created = false;
            return existing;
        }

        var candidate = new ZLinkManagedSpot(
            this,
            spotId,
            Interlocked.Increment(ref _nextSpotGeneration),
            NextAuthorityOwnerGeneration()
        );
        var spot = _spots.GetOrAdd(spotKey, candidate);
        created = ReferenceEquals(spot, candidate);
        if (!created)
            candidate.Dispose();
        return spot;
    }

    public ISpot GetOrCreateReservedSpot(
        string spotId,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        out bool created
    )
    {
        var spotKey = ZLinkSpotId.FromBoundary(spotId, nameof(spotId));
        if (objectGeneration == 0 || objectGeneration > long.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(objectGeneration));
        if (authorityOwnerGeneration == 0 || authorityOwnerGeneration > long.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(authorityOwnerGeneration));
        if (_spots.TryGetValue(spotKey, out var existing))
        {
            created = false;
            return existing;
        }

        ulong observed;
        do
        {
            observed = Volatile.Read(ref _nextSpotGeneration);
            if (observed >= objectGeneration)
                break;
        } while (
            Interlocked.CompareExchange(ref _nextSpotGeneration, objectGeneration, observed)
            != observed
        );

        var candidate = new ZLinkManagedSpot(
            this,
            spotId,
            objectGeneration,
            authorityOwnerGeneration
        );
        var spot = _spots.GetOrAdd(spotKey, candidate);
        created = ReferenceEquals(spot, candidate);
        if (!created)
            candidate.Dispose();
        return spot;
    }

    public ActorRef CreateActor(
        string actorId,
        IReadOnlyList<Message>? creationParts = null,
        TimeSpan timeout = default
    )
    {
        var generation = Interlocked.Increment(ref _nextActorGeneration);
        return CreateActorCore(actorId, checked((ulong)generation), creationParts, timeout);
    }

    public ActorRef CreateReservedActor(
        string actorId,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        IReadOnlyList<Message>? creationParts = null,
        TimeSpan timeout = default
    )
    {
        if (objectGeneration == 0 || objectGeneration > long.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(objectGeneration));
        if (authorityOwnerGeneration == 0 || authorityOwnerGeneration > long.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(authorityOwnerGeneration));
        ulong observed;
        do
        {
            observed = Volatile.Read(ref _nextActorGeneration);
            if (observed >= objectGeneration)
                break;
        } while (
            Interlocked.CompareExchange(ref _nextActorGeneration, objectGeneration, observed)
            != observed
        );
        return CreateActorCore(
            actorId,
            objectGeneration,
            creationParts,
            timeout,
            authorityOwnerGeneration
        );
    }

    private ActorRef CreateActorCore(
        string actorId,
        ulong generation,
        IReadOnlyList<Message>? creationParts,
        TimeSpan timeout,
        ulong? reservedAuthorityOwnerGeneration = null
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(actorId);
        if (Encoding.UTF8.GetByteCount(actorId) > byte.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(actorId));
        ThrowIfDisposed();

        var entry = (ZLinkManagedSpot)EntrySpot();
        if (generation == 0 || generation > long.MaxValue)
            throw new InvalidOperationException("The Actor generation space was exhausted.");
        var actorRef = new ActorRef(actorId, generation, _meshName, _routingId);
        var actor = new ManagedActor(
            actorRef,
            entry.SpotId,
            entry.LifecycleGeneration,
            membershipEpoch: 1,
            reservedAuthorityOwnerGeneration ?? NextAuthorityOwnerGeneration()
        );
        var actorKey = ZLinkActorId.FromBoundary(actorId, nameof(actorId));
        if (!_actors.TryAdd(actorKey, actor))
            throw new InvalidOperationException($"Actor '{actorId}' already exists.");
        entry.AddActor();
        EnqueueActorLifecycle(
            entry,
            ActorLifecycleKind.Created,
            actor,
            actor,
            creationParts ?? Array.Empty<Message>()
        );
        return actorRef;
    }

    public void SetActorAuthority(ActorRef actor, ulong authorityOwnerGeneration)
    {
        if (authorityOwnerGeneration == 0 || !TryGetActor(actor, out var current))
            throw new InvalidOperationException(
                $"Actor '{actor.ActorId}' does not match the local authority update."
            );
        current.SetAuthorityOwnerGeneration(authorityOwnerGeneration);
    }

    public bool ActorLookup(string actorId, out ActorLocation location)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(actorId);
        var actorKey = ZLinkActorId.FromBoundary(actorId, nameof(actorId));
        if (_actors.TryGetValue(actorKey, out var actor) && !actor.Draining)
        {
            location = actor.Location;
            return true;
        }
        location = default!;
        return false;
    }

    internal void ObserveSpotAuthority(
        RoutingId targetNodeRid,
        string targetSpotId,
        ulong objectGeneration,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration
    )
    {
        ValidateObservedAuthority(
            targetNodeRid,
            objectGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration
        );
        if (targetNodeGeneration == 0)
            throw new ArgumentOutOfRangeException(
                nameof(targetNodeGeneration),
                "The target node lifecycle generation must be non-zero."
            );
        if (string.IsNullOrEmpty(targetSpotId))
            throw new ArgumentException(
                "The observed Spot routing id is required.",
                nameof(targetSpotId)
            );
        _observedSpotAuthorities[new ObservedSpotAuthorityKey(targetNodeRid, targetSpotId)] =
            new ObservedAuthority(
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration
            );
    }

    internal void ObserveActorAuthority(
        ActorRef actor,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration
    )
    {
        ValidateObservedAuthority(
            actor.NodeRid,
            actor.ObjectGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration
        );
        ArgumentException.ThrowIfNullOrWhiteSpace(actor.ActorId);
        if (targetNodeGeneration == 0)
            throw new ArgumentOutOfRangeException(
                nameof(targetNodeGeneration),
                "The target node lifecycle generation must be non-zero."
            );
        _observedActorAuthorities[new ObservedActorAuthorityKey(actor.NodeRid, actor.ActorId)] =
            new ObservedAuthority(
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration
            );
    }

    internal bool CanRequestCanonicalActorJoin(ZLinkBackendCanonicalActorJoinRequest request) =>
        RunState(() => CanRequestCanonicalActorJoinCore(request));

    private bool CanRequestCanonicalActorJoinCore(ZLinkBackendCanonicalActorJoinRequest request)
    {
        // Lifecycle generations are opaque equality tokens; only zero means
        // absent.  The remaining generation fields are bounded counters, but
        // this is a selection gate rather than a second admission validator.
        if (
            request.Actor.NodeRid != _routingId
            || request.Actor.Generation == 0
            || request.ActorNodeGeneration == 0
            || request.ActorAuthorityOwnerGeneration == 0
            || request.ActorOwnerLeaseGeneration == 0
            || request.TargetNodeRid == _routingId
            || string.IsNullOrWhiteSpace(request.TargetSpotId)
            || request.TargetSpotGeneration == 0
            || request.TargetNodeGeneration == 0
            || request.TargetAuthorityOwnerGeneration == 0
            || request.TargetOwnerLeaseGeneration == 0
            || string.IsNullOrWhiteSpace(request.PacketName)
            || string.IsNullOrWhiteSpace(request.ContentType)
        )
            return false;

        if (
            !_observedSpotAuthorities.TryGetValue(
                new ObservedSpotAuthorityKey(request.TargetNodeRid, request.TargetSpotId),
                out var observed
            )
            || observed.TargetNodeGeneration != request.TargetNodeGeneration
            || observed.AuthorityOwnerGeneration != request.TargetAuthorityOwnerGeneration
            || observed.OwnerLeaseGeneration != request.TargetOwnerLeaseGeneration
        )
            return false;

        return true;
    }

    internal SubmitResult TryRequestCanonicalActorJoin(
        ZLinkBackendCanonicalActorJoinRequest request,
        MeshOperationId correlationId,
        TimeSpan timeout
    )
    {
        if (!CanRequestCanonicalActorJoin(request))
            return SubmitResult.NotConnected;
        if (
            !TryBeginOperation(
                MeshOperationKind.ActorJoin,
                correlationId,
                timeout,
                out var operation
            )
        )
            return SubmitResult.Backpressured;

        var actor = new ActorRef(
            request.Actor.ActorId,
            request.Actor.Generation,
            _meshName,
            request.Actor.NodeRid
        );
        operation.ActorJoinOrigin = new ActorJoinOrigin(
            actor,
            request.TargetNodeRid,
            request.TargetNodeGeneration,
            request.TargetSpotId,
            request.TargetSpotGeneration,
            request.ContentType
        );
        var head = ZLinkMeshRecordAdapters.EncodeCanonicalActorJoinHead(
            new ActorJoinRequest(
                operation.OperationId.Low,
                actor,
                request.ActorNodeGeneration,
                request.ActorAuthorityOwnerGeneration,
                request.ActorOwnerLeaseGeneration,
                request.Entry,
                request.TargetSpotId,
                request.TargetSpotGeneration,
                request.TargetNodeRid,
                request.TargetNodeGeneration,
                request.TargetAuthorityOwnerGeneration,
                request.TargetOwnerLeaseGeneration
            )
        );
        var payload = ZLinkApplicationPayloadEnvelopeCodec.Encode(
            request.PacketName,
            request.ContentType,
            request.ApplicationPayload.Span
        );
        var submit = SubmitNativeDurableRequest(
            request.TargetNodeRid,
            request.TargetNodeGeneration,
            operation,
            [Message.From(head), Message.From(payload)]
        );
        if (submit != SubmitResult.Ok)
            CompleteManagedOperation(
                operation,
                ZLinkSubmitFailureMapper.ToRequestResult(submit, completionFailure: false),
                0,
                Array.Empty<Message>()
            );
        return SubmitResult.Ok;
    }

    internal void SetLocalOwnerLeaseGeneration(ulong ownerLeaseGeneration)
    {
        if (ownerLeaseGeneration is 0 or > long.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(ownerLeaseGeneration));
        Volatile.Write(ref _localOwnerLeaseGeneration, checked((long)ownerLeaseGeneration));
    }

    internal void SetLocalRequestSourceFence(ZLinkServiceWireCodec.RequestSourceFence source)
    {
        if (
            source.NodeRid != _routingId
            || source.NodeGeneration != _lifecycleGeneration
            || string.IsNullOrWhiteSpace(source.OwnerId)
            || source.LeaseGeneration == 0
        )
            throw new ArgumentOutOfRangeException(nameof(source));
        RunState(() => _localRequestSourceFence = source);
    }

    internal bool TryGetActorAuthority(
        ActorRef actor,
        out ulong authorityOwnerGeneration,
        out ulong ownerLeaseGeneration
    )
    {
        if (TryGetActor(actor, out var current))
        {
            authorityOwnerGeneration = current.AuthorityOwnerGeneration;
            ownerLeaseGeneration = checked((ulong)Volatile.Read(ref _localOwnerLeaseGeneration));
            return true;
        }
        authorityOwnerGeneration = 0;
        ownerLeaseGeneration = 0;
        return false;
    }

    public MeshOperationId DestroyActor(ActorRef actor, TimeSpan timeout = default)
    {
        var operationId = AllocateOperationId();
        DestroyActor(actor, operationId, timeout);
        return operationId;
    }

    internal void DestroyActor(
        ActorRef actor,
        MeshOperationId correlationId,
        TimeSpan timeout = default
    )
    {
        if (
            !TryBeginOperation(
                MeshOperationKind.ActorDestroy,
                correlationId,
                timeout,
                out var operation
            )
        )
            throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.Backpressured);
        var actorKey = ZLinkActorId.FromBoundary(actor.ActorId, nameof(actor.ActorId));
        if (
            !_actors.TryGetValue(actorKey, out var current)
            || current.Ref.ObjectGeneration != actor.ObjectGeneration
            || current.Ref.NodeRid != actor.NodeRid
            || !current.TryDrain()
        )
        {
            CompleteManagedOperation(
                operation,
                RequestResult.Conflict,
                current is null ? 2 : 1,
                Array.Empty<Message>()
            );
            return;
        }

        _actors.TryRemove(new KeyValuePair<ZLinkActorId, ManagedActor>(actorKey, current));
        if (
            _spots.TryGetValue(
                ZLinkSpotId.FromBoundary(current.SpotId, nameof(current.SpotId)),
                out var spot
            )
        )
        {
            spot.RemoveActor();
            EnqueueActorLifecycle(
                spot,
                ActorLifecycleKind.Destroyed,
                current,
                current,
                Array.Empty<Message>()
            );
        }
        CompleteManagedOperation(operation, RequestResult.Ok, 0, Array.Empty<Message>());
    }

    public MeshOperationId JoinSpot(
        ActorRef actor,
        RoutingId targetNodeRid,
        string targetSpotId,
        ulong targetSpotGeneration,
        IReadOnlyList<Message>? creationParts = null,
        TimeSpan timeout = default
    ) =>
        BeginJoin(
            actor,
            targetNodeRid,
            targetSpotId,
            targetSpotGeneration,
            entry: false,
            creationParts,
            timeout
        );

    internal void JoinSpot(
        ActorRef actor,
        RoutingId targetNodeRid,
        string targetSpotId,
        ulong targetSpotGeneration,
        IReadOnlyList<Message>? creationParts,
        MeshOperationId correlationId,
        TimeSpan timeout
    ) =>
        BeginJoin(
            actor,
            targetNodeRid,
            targetSpotId,
            targetSpotGeneration,
            entry: false,
            creationParts,
            timeout,
            correlationId
        );

    public MeshOperationId JoinEntrySpot(
        ActorRef actor,
        RoutingId targetNodeRid,
        IReadOnlyList<Message>? creationParts = null,
        TimeSpan timeout = default
    ) =>
        BeginJoin(
            actor,
            targetNodeRid,
            targetNodeRid == _routingId
                ? ((ZLinkManagedSpot)EntrySpot()).SpotId
                : throw new InvalidOperationException(
                    "Remote Entry Spot joins require the descriptor EntrySpotId mapping."
                ),
            0,
            entry: true,
            creationParts,
            timeout
        );

    internal void JoinEntrySpot(
        ActorRef actor,
        RoutingId targetNodeRid,
        IReadOnlyList<Message>? creationParts,
        MeshOperationId correlationId,
        TimeSpan timeout
    ) =>
        BeginJoin(
            actor,
            targetNodeRid,
            targetNodeRid == _routingId
                ? ((ZLinkManagedSpot)EntrySpot()).SpotId
                : throw new InvalidOperationException(
                    "Remote Entry Spot joins require the descriptor EntrySpotId mapping."
                ),
            0,
            entry: true,
            creationParts,
            timeout,
            correlationId
        );

    public SubmitResult SendToNode(
        RoutingId targetRid,
        IReadOnlyList<Message> parts,
        SendFlags flags = SendFlags.None,
        ReadOnlyMemory<byte> metadata = default
    ) => SendToNode(targetRid, parts, flags, metadata, null);

    internal SubmitResult SendToNode(
        RoutingId targetRid,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata,
        Action<Exception>? failureObserver
    ) =>
        SubmitApplication(
            targetRid,
            ServiceWireConstants.Command.NodeSend,
            0,
            null,
            parts,
            flags,
            metadata,
            failureObserver
        );

    public SubmitResult RequestToNode(
        RoutingId targetRid,
        IReadOnlyList<Message> parts,
        out MeshOperationId operationId,
        TimeSpan timeout = default,
        SendFlags flags = SendFlags.None,
        ReadOnlyMemory<byte> metadata = default
    ) =>
        SubmitRequest(
            targetRid,
            ServiceWireConstants.Command.NodeRequest,
            null,
            parts,
            timeout,
            flags,
            metadata,
            out operationId
        );

    public SubmitResult RequestToNode(
        RoutingId targetRid,
        IReadOnlyList<Message> parts,
        ZLinkBackendRequestCallback callback,
        TimeSpan timeout = default,
        SendFlags flags = SendFlags.None,
        ReadOnlyMemory<byte> metadata = default
    )
    {
        ArgumentNullException.ThrowIfNull(callback);
        var submit = SubmitRequest(
            targetRid,
            ServiceWireConstants.Command.NodeRequest,
            null,
            parts,
            timeout,
            flags,
            metadata,
            out _,
            awaitCompletion: true,
            out var completion
        );
        if (submit == SubmitResult.Ok)
            StartDetached(() => DeliverRequestCompletionAsync(completion!, callback));
        return submit;
    }

    internal SubmitResult SendToChannel(
        string channelName,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata
    )
    {
        var selection = TrySelectChannelTarget(channelName);
        if (!selection.Selected)
        {
            return RecordChannelSelectionFailure(
                channelName,
                selection.Failure,
                selection.FailureReason
            );
        }
        return SubmitApplication(
            selection.TargetRid,
            ServiceWireConstants.Command.ChannelSend,
            0,
            channelName,
            parts,
            flags,
            metadata
        );
    }

    internal SubmitResult RequestToChannel(
        string channelName,
        IReadOnlyList<Message> parts,
        out MeshOperationId operationId,
        TimeSpan timeout,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata
    )
    {
        var selection = TrySelectChannelTarget(channelName);
        if (!selection.Selected)
        {
            operationId = default;
            return RecordChannelSelectionFailure(
                channelName,
                selection.Failure,
                selection.FailureReason
            );
        }
        return SubmitRequest(
            selection.TargetRid,
            ServiceWireConstants.Command.ChannelRequest,
            channelName,
            parts,
            timeout,
            flags,
            metadata,
            out operationId
        );
    }

    internal SubmitResult RequestToChannel(
        string channelName,
        IReadOnlyList<Message> parts,
        ZLinkBackendRequestCallback callback,
        TimeSpan timeout,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata
    )
    {
        ArgumentNullException.ThrowIfNull(callback);
        var selection = TrySelectChannelTarget(channelName);
        if (!selection.Selected)
        {
            return RecordChannelSelectionFailure(
                channelName,
                selection.Failure,
                selection.FailureReason
            );
        }
        var submit = SubmitRequest(
            selection.TargetRid,
            ServiceWireConstants.Command.ChannelRequest,
            channelName,
            parts,
            timeout,
            flags,
            metadata,
            out _,
            awaitCompletion: true,
            out var completion
        );
        if (submit == SubmitResult.Ok)
            StartDetached(() => DeliverRequestCompletionAsync(completion!, callback));
        return submit;
    }

    internal void Publish(
        string sourceSpotId,
        string channelName,
        string topic,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata
    )
    {
        var localTargets = _spots
            .Values.Where(spot => spot.Matches(channelName, topic))
            .OrderBy(static spot => spot.RoutingId, ZLinkRoutingIdOrder.Instance)
            .ToArray();
        foreach (var spot in localTargets)
        {
            var retained = CloneParts(parts);
            var record = new MeshReceiveRecord(
                MeshRecordKind.SpotMulticast,
                MeshReadyDomains.Application,
                _routingId,
                sourceSpotId,
                _lifecycleGeneration,
                default,
                default,
                default,
                channelName,
                topic,
                metadata.IsEmpty ? null : metadata.ToArray(),
                0,
                retained.Count,
                0,
                0,
                null
            );
            record.ApplicationPayloadBytes = SumParts(retained, 1);
            EnqueueOwned(MailboxKey.ForSpot(spot, MeshReadyDomains.Application), record, retained);
        }

        var targets = RunState(() => _channelSelection.Candidates(channelName));
        foreach (var target in targets)
        {
            if (target.RoutingId == _routingId)
                continue;
            var peer = RunState(() =>
            {
                _peersByRid.TryGetValue(target.RoutingId, out var value);
                return value;
            });
            if (peer is null || !peer.Admitted)
            {
                ObserveLogicalMulticastFailure(
                    channelName,
                    topic,
                    target.RoutingId,
                    ZLinkDispatchErrorReason.StaleTarget
                );
                continue;
            }

            var head = ZLinkServiceWireCodec.EncodeLogicalMulticast(
                channelName,
                topic,
                sourceSpotId,
                !metadata.IsEmpty
            );
            var wireParts = new List<ReadOnlyMemory<byte>>(3) { head };
            if (!metadata.IsEmpty)
                wireParts.Add(metadata);
            wireParts.Add(ZLinkApplicationPayloadEnvelopeCodec.EncodeFrameworkMultipart(parts));
            var reporter = _logicalMulticastDispatchErrors;
            var scheduled =
                reporter?.Enabled == true
                    ? TryScheduleRoutedSend(
                        peer.PhysicalRoutingId,
                        wireParts,
                        error =>
                            ObserveLogicalMulticastFailure(
                                channelName,
                                topic,
                                target.RoutingId,
                                ClassifyLogicalMulticastFailure(error)
                            )
                    )
                    : TryScheduleRoutedSend(peer.PhysicalRoutingId, wireParts);
            if (!scheduled)
            {
                ObserveLogicalMulticastFailure(
                    channelName,
                    topic,
                    target.RoutingId,
                    _stop?.IsCancellationRequested == true
                        ? ZLinkDispatchErrorReason.Shutdown
                        : ZLinkDispatchErrorReason.Backpressure
                );
            }
        }
    }

    private void ObserveLogicalMulticastFailure(
        string channelName,
        string topic,
        RoutingId targetRid,
        ZLinkDispatchErrorReason reason
    )
    {
        var reporter = _logicalMulticastDispatchErrors;
        if (reporter?.Enabled != true)
            return;
        reporter.Report(
            new ZLinkDispatchFailure(
                ZLinkDispatchErrorSurface.SpotRoute,
                ZLinkDispatchMessageKind.Send,
                reason,
                ZLinkDispatchErrorAction.Drop,
                PacketName: null,
                ChannelName: channelName,
                Topic: topic,
                MeshName: _logicalMulticastMeshName,
                TargetRid: targetRid.ToString()
            )
        );
    }

    private static ZLinkDispatchErrorReason ClassifyLogicalMulticastFailure(Exception error) =>
        error switch
        {
            OperationCanceledException => ZLinkDispatchErrorReason.Shutdown,
            ObjectDisposedException => ZLinkDispatchErrorReason.StaleTarget,
            ZlinkSubmitException submit
                when submit.Result is ZlinkSubmitException.ErrorCode.Terminated =>
                ZLinkDispatchErrorReason.Shutdown,
            ZlinkSubmitException submit
                when submit.Result is ZlinkSubmitException.ErrorCode.Backpressured =>
                ZLinkDispatchErrorReason.Backpressure,
            ZlinkSubmitException => ZLinkDispatchErrorReason.StaleTarget,
            _ => ZLinkDispatchErrorReason.Backpressure,
        };

    public SubmitResult SendToActor(
        ActorRef actor,
        IReadOnlyList<Message> parts,
        SendFlags flags = SendFlags.None
    ) => SubmitActor(actor, parts, request: false, default, flags, out _);

    public SubmitResult RequestToActor(
        ActorRef actor,
        IReadOnlyList<Message> parts,
        out MeshOperationId operationId,
        TimeSpan timeout = default
    )
    {
        if (!TryBeginOperation(MeshOperationKind.ActorRequest, timeout, out var operation))
        {
            operationId = default;
            Publish(MeshMonitorEventKind.Backpressured);
            return SubmitResult.Backpressured;
        }
        operationId = operation.OperationId;
        var result = SubmitActor(actor, parts, request: true, operation, SendFlags.None, out _);
        if (result != SubmitResult.Ok)
        {
            RemoveManagedOperation(operation);
            operationId = default;
        }
        return result;
    }

    internal SubmitResult RequestToActor(
        ActorRef actor,
        IReadOnlyList<Message> parts,
        MeshOperationId correlationId,
        TimeSpan timeout = default,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        TryBeginOperation(
            MeshOperationKind.ActorRequest,
            correlationId,
            timeout,
            out var operation,
            requestAdmission
        );
        var result = SubmitActor(
            actor,
            parts,
            request: true,
            operation,
            SendFlags.None,
            out _,
            requestAdmission: requestAdmission
        );
        if (result != SubmitResult.Ok)
            RemoveManagedOperation(operation);
        return result;
    }

    internal ValueTask BindActorRequestSourceAsync(
        PendingOperation operation,
        ZLinkManagedMeshNode source
    )
    {
        if (ReferenceEquals(this, source))
            return ValueTask.CompletedTask;
        return _operationLane.RunAsync(() =>
        {
            operation.Token.ThrowIfCancellationRequested();
            operation.RequestSource = source._localRequestSourceFence;
        });
    }

    internal TimeSpan RemainingTimeout(PendingOperation operation)
    {
        var remaining = operation.Deadline - _deadlineClock.Elapsed;
        if (remaining <= TimeSpan.Zero)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                "Actor request deadline elapsed before submission."
            );
        return remaining;
    }

    internal Task<TReply> RequestToActorAsync<TReply>(
        ActorRef actor,
        IReadOnlyList<Message> parts,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        Func<IReadOnlyList<Message>, TReply> decodeReply,
        Func<Exception, Exception> mapFailure,
        ZLinkRequestAdmission? requestAdmission,
        Action<Exception>? physicalFailure = null,
        PendingOperation<TReply>? existingOperation = null,
        ZLinkManagedMeshNode? operationOwner = null
    )
    {
        void ReportPhysicalFailure(Exception error)
        {
            try
            {
                physicalFailure?.Invoke(error);
            }
            catch (Exception callbackFailure)
            {
                ZLinkFrameworkDebugLog.TaskFailure(
                    "actor-request-physical-failure",
                    callbackFailure
                );
            }
        }

        TReply Decode(ManagedRequestCompletion completion)
        {
            var reply = DecodeDeadlineReply(completion);
            try
            {
                return decodeReply(reply);
            }
            finally
            {
                DisposeParts(reply);
            }
        }

        var owner = operationOwner ?? this;
        if (existingOperation is not null)
        {
            var completion = existingOperation.Completion;
            Submit(existingOperation);
            return completion;
        }
        return RunDeadlineRequestAsync<TReply>(
            timeout <= TimeSpan.Zero ? DefaultServiceRequestTimeout : timeout,
            cancellationToken,
            Decode,
            null,
            kind: MeshOperationKind.ActorRequest,
            submit: pending => Submit((PendingOperation<TReply>)pending),
            mapFailure: mapFailure,
            requestAdmission: requestAdmission
        );
        void Submit(PendingOperation<TReply> operation)
        {
            if (existingOperation is not null)
            {
                operation.Token.ThrowIfCancellationRequested();
                _ = owner.RemainingTimeout(operation);
            }
            void CompletePhysical(ManagedRequestCompletion completion)
            {
                try
                {
                    owner.CompleteManagedOperation(operation, Decode(completion));
                }
                catch (Exception error)
                {
                    ReportPhysicalFailure(error);
                    owner.FailNativeDeadline(operation, error);
                }
            }
            try
            {
                var result = SubmitActor(
                    actor,
                    parts,
                    request: true,
                    operation,
                    SendFlags.None,
                    out _,
                    requestAdmission: requestAdmission,
                    physicalCompletion: CompletePhysical,
                    logicalOperation: existingOperation,
                    operationOwner: owner
                );
                if (result != SubmitResult.Ok)
                    throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)result);
            }
            catch (Exception error)
            {
                ReportPhysicalFailure(error);
                throw;
            }
        }
    }

    public SubmitResult SendBoundSession(ActorRef actor, IReadOnlyList<Message> parts)
    {
        if (!TryGetActor(actor, out var current))
            return SubmitResult.NotFound;
        var binding = current.Binding;
        if (binding is null)
            return SubmitResult.NotConnected;
        try
        {
            _ = binding.Service.SendToSessionAsync(binding.SessionRid, parts);
            return SubmitResult.Ok;
        }
        catch (ZlinkException)
        {
            return SubmitResult.NotConnected;
        }
    }

    internal ValueTask SendBoundSessionAsync(
        ActorRef actor,
        ulong expectedBindingGeneration,
        IReadOnlyList<Message> parts,
        CancellationToken cancellationToken
    )
    {
        if (!TryGetActor(actor, out var current))
            return ValueTask.FromException(
                new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotFound)
            );
        var binding = current.Binding;
        if (binding is null)
            return ValueTask.FromException(
                new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.InvalidState)
            );
        if (binding.Generation != expectedBindingGeneration)
            return ValueTask.FromException(
                new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected)
            );
        return new ValueTask(
            binding.Service.SendToSessionAsync(binding.SessionRid, parts, cancellationToken)
        );
    }

    public MeshOperationId CloseBoundSession(
        ActorRef actor,
        ulong expectedBindingGeneration,
        TimeSpan timeout = default
    )
    {
        var operation = BeginOperation(MeshOperationKind.StreamUnbind, timeout);
        if (
            !TryGetActor(actor, out var current)
            || !current.TryClearBinding(expectedBindingGeneration)
        )
        {
            CompleteManagedOperation(operation, RequestResult.NotFound, 0, Array.Empty<Message>());
            return operation.OperationId;
        }
        CompleteManagedOperation(operation, RequestResult.Ok, 0, Array.Empty<Message>());
        return operation.OperationId;
    }

    public IStreamSessionService CreateStreamSessionService(IStreamSocket stream) =>
        new ZLinkManagedStreamSessionService(this, stream);

    public void Dispose()
    {
        DisposeAsync().AsTask().GetAwaiter().GetResult();
    }

    public void CloseSubmissions()
    {
        RunState(() =>
        {
            lock (_socketGate)
                TryTransitionStateUnderLock(MeshNodeState.Stopped);
        });
        CloseOperations();
    }

    private void CloseOperations()
    {
        var pendingOperations = RunOperation(() =>
        {
            var pendingOperations = _operations.Values.ToArray();
            var taken = pendingOperations
                .Where(pending =>
                    _operations.TryRemove(
                        new KeyValuePair<ulong, PendingOperation>(pending.OperationId.Low, pending)
                    )
                )
                .ToArray();
            while (_operationDeadlines.Head is { } current)
                UnlinkOperationDeadline(current);
            Volatile.Write(ref _nextDeadlineVisitTicks, long.MaxValue);
            return taken;
        });
        foreach (var pending in pendingOperations)
            pending.Cancel();
    }

    public ValueTask DisposeAsync() =>
        new(ZLinkRuntimeTaskRunner.RunDisposal(ref _disposeTask, DisposeWithDefaultBoundAsync));

    public ValueTask ForceStopAsync(CancellationToken cancellationToken) =>
        new(
            ZLinkRuntimeTaskRunner.RunDisposal(
                ref _disposeTask,
                () =>
                    cancellationToken.CanBeCanceled
                        ? DisposeCoreAsync(cancellationToken)
                        : DisposeWithDefaultBoundAsync()
            )
        );

    private async Task DisposeWithDefaultBoundAsync()
    {
        using var shutdownBound = new CancellationTokenSource(_inboundOperationShutdownTimeout);
        await DisposeCoreAsync(shutdownBound.Token).ConfigureAwait(false);
    }

    private async Task DisposeCoreAsync(CancellationToken shutdownToken)
    {
        var failures = new ZLinkFailureCollector();
        CloseSubmissions();
        var receiveLoop = RunState(() =>
        {
            _stop?.Cancel();
            SignalReceiveOwner();
            return _receiveLoop;
        });
        // The explicit wake above releases the receive wait. The router,
        // poller and monitor close only after the receive loop has
        // returned: a close while the loop is inside a Core call is refused with
        // ZLINK_CLOSE_BUSY. The shutdown token bounds the inbound operations
        // below, not this wait.
        if (receiveLoop is not null)
            await failures.CaptureAsync(() => new ValueTask(receiveLoop)).ConfigureAwait(false);

        await CloseInboundOperationAdmissionAsync(shutdownToken).ConfigureAwait(false);

        IRouterSocket? socket;
        IAsyncDisposable? receiveFlowRegistration;
        ISocketMonitor? socketMonitor;
        ZLinkProcessExecutionPool.ReceiveSource? poller;
        lock (_socketGate)
        {
            _activeSocketGeneration = 0;
            socket = _socket;
            receiveFlowRegistration = _receiveFlowRegistration;
            socketMonitor = _socketMonitor;
            poller = _poller;
        }

        RunRemoteUserSpotState(_remoteUserSpotOperations.Clear);
        RunRemoteActorCreateState(_remoteActorCreateOperations.Clear);
        foreach (var mailbox in _ownedMailboxes.Values)
            mailbox.Dispose();
        _ownedMailboxes.Clear();
        _readyMailboxes.Clear();
        Interlocked.Exchange(ref _reservedRawApplicationAdmission, null)?.Dispose();
        // The receive loop has stopped, so its unposted fanout children end here.
        _pendingRawMulticast?.Dispose();
        _pendingRawMulticast = null;
        RunState(() =>
        {
            _selectedRoutes.Clear();
            _endedAdmissions.Clear();
            _connectionAttempts = Array.Empty<ConnectionAttempt>();
        });
        RunInboundOperationState(() =>
        {
            _controlSends.Clear();
            Volatile.Write(ref _admissionActivityTicks, NoAdmissionActivityTicks);
        });
        foreach (var spot in _spots.Values)
            await spot.DisposeAsync().ConfigureAwait(false);
        _spots.Clear();

        await failures
            .CaptureAsync(async () =>
            {
                await ZLinkReceiveFlowController
                    .DisposeRegistrationAsync(receiveFlowRegistration)
                    .ConfigureAwait(false);
                lock (_socketGate)
                    _receiveFlowRegistration = null;
            })
            .ConfigureAwait(false);
        if (poller is not null)
            await failures
                .CaptureAsync(async () =>
                {
                    await poller.DisposeAsync().ConfigureAwait(false);
                    lock (_socketGate)
                        _poller = null;
                })
                .ConfigureAwait(false);
        failures.Capture(() =>
        {
            socketMonitor?.Dispose();
            lock (_socketGate)
                _socketMonitor = null;
        });
        failures.Capture(() =>
        {
            socket?.Dispose();
            lock (_socketGate)
                _socket = null;
        });
        failures.ThrowIfAny();
        _stop?.Dispose();
        Publish(MeshMonitorEventKind.StateChanged);
        RunState(() =>
        {
            foreach (var monitor in _monitorState.Item1)
                monitor.Dispose();
            Volatile.Write(ref _monitorState, new([], _monitorState.Item2));
        });
    }

    private bool RunInboundOperation(Func<Task> operation)
    {
        ArgumentNullException.ThrowIfNull(operation);
        var task = RunInboundOperationState(() =>
        {
            if (_inboundOperationAdmissionClosed)
                return (Task?)null;
            Task task;
            using (ExecutionContext.SuppressFlow())
                task = Task.Run(operation);
            _inboundOperations.Add(task);
            return task;
        });
        if (task is null)
            return false;

        _ = task.ContinueWith(
            static (completed, state) =>
            {
                var owner = (ZLinkManagedMeshNode)state!;
                owner.RunInboundOperationState(() => owner._inboundOperations.Remove(completed));
            },
            this,
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default
        );
        return true;
    }

    private bool RunRoutedOperation(Func<Task> operation) =>
        ScheduleRoutedOperation(operation) is not null;

    private Task? ScheduleRoutedOperation(Func<Task> operation)
    {
        ArgumentNullException.ThrowIfNull(operation);
        var task = RunInboundOperationState(() =>
        {
            if (_inboundOperationAdmissionClosed)
                return (Task?)null;
            Task task;
            using (ExecutionContext.SuppressFlow())
                task = Task
                    .Factory.StartNew(
                        operation,
                        CancellationToken.None,
                        TaskCreationOptions.DenyChildAttach,
                        _routedSubmitScheduler.ExclusiveScheduler
                    )
                    .Unwrap();
            _inboundOperations.Add(task);
            return task;
        });
        if (task is null)
            return null;

        _ = task.ContinueWith(
            static (completed, state) =>
            {
                var owner = (ZLinkManagedMeshNode)state!;
                owner.RunInboundOperationState(() => owner._inboundOperations.Remove(completed));
            },
            this,
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default
        );
        return task;
    }

    private async Task CloseInboundOperationAdmissionAsync(CancellationToken shutdownToken)
    {
        Task[] active;
        active = RunInboundOperationState(() =>
        {
            _inboundOperationAdmissionClosed = true;
            return _inboundOperations.ToArray();
        });
        if (active.Length == 0)
            return;

        try
        {
            await Task.WhenAll(active).WaitAsync(shutdownToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (shutdownToken.IsCancellationRequested) { }
        catch
        {
            // Inbound handlers report protocol failures themselves. Disposal
            // still has to release the node-owned socket and targets after all
            // callbacks have terminated.
        }
    }

    internal SubmitResult SendToSpot(
        string sourceSpotId,
        RoutingId targetRid,
        string spotId,
        ulong spotGeneration,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata
    ) =>
        SubmitSpot(
            targetRid,
            sourceSpotId,
            spotId,
            spotGeneration,
            parts,
            request: false,
            default,
            flags,
            metadata
        );

    internal SubmitResult RequestToSpot(
        string sourceSpotId,
        RoutingId targetRid,
        string spotId,
        ulong spotGeneration,
        IReadOnlyList<Message> parts,
        out MeshOperationId operationId,
        TimeSpan timeout,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata
    )
    {
        if (!TryBeginOperation(MeshOperationKind.SpotRequest, timeout, out var operation))
        {
            operationId = default;
            Publish(MeshMonitorEventKind.Backpressured);
            return SubmitResult.Backpressured;
        }
        operationId = operation.OperationId;
        var result = SubmitSpot(
            targetRid,
            sourceSpotId,
            spotId,
            spotGeneration,
            parts,
            request: true,
            operation,
            flags,
            metadata
        );
        if (result != SubmitResult.Ok)
        {
            RemoveManagedOperation(operation);
            operationId = default;
        }
        return result;
    }

    internal SubmitResult RequestToSpot(
        string sourceSpotId,
        RoutingId targetRid,
        string spotId,
        ulong spotGeneration,
        IReadOnlyList<Message> parts,
        MeshOperationId correlationId,
        TimeSpan timeout,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata
    )
    {
        if (
            !TryBeginOperation(
                MeshOperationKind.SpotRequest,
                correlationId,
                timeout,
                out var operation
            )
        )
        {
            Publish(MeshMonitorEventKind.Backpressured);
            return SubmitResult.Backpressured;
        }
        var result = SubmitSpot(
            targetRid,
            sourceSpotId,
            spotId,
            spotGeneration,
            parts,
            request: true,
            operation,
            flags,
            metadata
        );
        if (result != SubmitResult.Ok)
            RemoveManagedOperation(operation);
        return result;
    }

    internal async ValueTask MessageFollowSendToSpotAsync(
        string sourceSpotId,
        RoutingId targetRid,
        string spotId,
        ulong spotGeneration,
        MeshOperationId operationId,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        byte messageFollowHopCount,
        IReadOnlyList<Message> parts,
        ReadOnlyMemory<byte> metadata,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(parts);
        if (parts.Count == 0)
            throw new ArgumentException("Application payload is required.", nameof(parts));

        var route = new SpotMessageFollowRoute(
            operationId,
            targetNodeGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration,
            messageFollowHopCount,
            0
        );
        if (targetRid == _routingId)
        {
            var localResult = SubmitSpot(
                targetRid,
                sourceSpotId,
                spotId,
                spotGeneration,
                parts,
                request: false,
                operation: null,
                SendFlags.None,
                metadata,
                route
            );
            if (localResult != SubmitResult.Ok)
                throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)localResult);
            return;
        }

        var preparation = TryPrepareRemoteSpotWire(
            targetRid,
            sourceSpotId,
            spotId,
            spotGeneration,
            operationId,
            request: false,
            operation: null,
            metadata,
            route,
            out var peer,
            out var head,
            out _
        );
        if (preparation != SubmitResult.Ok)
            throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)preparation);
        await SendDirectWireAsync(
                peer.PhysicalRoutingId,
                CreateStatefulWire(head, parts, metadata),
                cancellationToken
            )
            .ConfigureAwait(false);
        Publish(MeshMonitorEventKind.MessageSubmitted, peerRid: targetRid);
    }

    internal SubmitResult MessageFollowRequestToSpot(
        string sourceSpotId,
        RoutingId targetRid,
        string spotId,
        ulong spotGeneration,
        MeshOperationId operationId,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        byte messageFollowHopCount,
        ulong deadlineUnixMs,
        IReadOnlyList<Message> parts,
        out MeshOperationId transportOperationId,
        TimeSpan timeout,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata
    )
    {
        if (!TryBeginOperation(MeshOperationKind.SpotRequest, timeout, out var operation))
        {
            transportOperationId = default;
            Publish(MeshMonitorEventKind.Backpressured);
            return SubmitResult.Backpressured;
        }
        transportOperationId = operation.OperationId;
        var result = SubmitSpot(
            targetRid,
            sourceSpotId,
            spotId,
            spotGeneration,
            parts,
            request: true,
            operation,
            flags,
            metadata,
            new SpotMessageFollowRoute(
                operationId,
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration,
                messageFollowHopCount,
                deadlineUnixMs
            )
        );
        if (result != SubmitResult.Ok)
        {
            RemoveManagedOperation(operation);
            transportOperationId = default;
        }
        return result;
    }

    internal SubmitResult MessageFollowRequestToSpot(
        string sourceSpotId,
        RoutingId targetRid,
        string spotId,
        ulong spotGeneration,
        MeshOperationId operationId,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        byte messageFollowHopCount,
        ulong deadlineUnixMs,
        IReadOnlyList<Message> parts,
        MeshOperationId correlationId,
        TimeSpan timeout,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata
    )
    {
        if (
            !TryBeginOperation(
                MeshOperationKind.SpotRequest,
                correlationId,
                timeout,
                out var operation
            )
        )
        {
            Publish(MeshMonitorEventKind.Backpressured);
            return SubmitResult.Backpressured;
        }
        var result = SubmitSpot(
            targetRid,
            sourceSpotId,
            spotId,
            spotGeneration,
            parts,
            request: true,
            operation,
            flags,
            metadata,
            new SpotMessageFollowRoute(
                operationId,
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration,
                messageFollowHopCount,
                deadlineUnixMs
            )
        );
        if (result != SubmitResult.Ok)
            RemoveManagedOperation(operation);
        return result;
    }

    internal void ReleaseSpot(ZLinkManagedSpot spot)
    {
        if (spot.ActorCount != 0)
            return;
        _spots.TryRemove(
            new KeyValuePair<ZLinkSpotId, ZLinkManagedSpot>(
                ZLinkSpotId.FromBoundary(spot.SpotId, nameof(spot.SpotId)),
                spot
            )
        );
    }

    internal void RekeySpot(ZLinkManagedSpot spot, string previousSpotId, string currentSpotId)
    {
        var previousKey = ZLinkSpotId.FromBoundary(previousSpotId, nameof(previousSpotId));
        var currentKey = ZLinkSpotId.FromBoundary(currentSpotId, nameof(currentSpotId));
        if (previousKey == currentKey)
            return;
        if (
            !_spots.TryRemove(new KeyValuePair<ZLinkSpotId, ZLinkManagedSpot>(previousKey, spot))
            || !_spots.TryAdd(currentKey, spot)
        )
            throw new InvalidOperationException(
                $"Managed Spot ID '{currentSpotId}' is already registered."
            );
    }

    private MeshOperationId BeginJoin(
        ActorRef actorRef,
        RoutingId targetNodeRid,
        string targetSpotId,
        ulong targetSpotGeneration,
        bool entry,
        IReadOnlyList<Message>? requestParts,
        TimeSpan timeout,
        MeshOperationId correlationId = default
    )
    {
        if (
            !TryBeginOperation(
                MeshOperationKind.ActorJoin,
                correlationId == default ? AllocateOperationId() : correlationId,
                timeout,
                out var operation
            )
        )
            throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.Backpressured);
        if (targetNodeRid != _routingId)
        {
            // The hosted Framework path still originates its JSON admission
            // envelope.  This lower-level path chooses service-wire only for
            // a peer whose Spot authority fence was explicitly observed.
            if (
                !TryGetActor(actorRef, out var remoteActor)
                || !_observedSpotAuthorities.TryGetValue(
                    new ObservedSpotAuthorityKey(targetNodeRid, targetSpotId),
                    out var targetAuthority
                )
            )
            {
                CompleteManagedOperation(
                    operation,
                    RequestResult.NotFound,
                    0,
                    Array.Empty<Message>()
                );
                return operation.OperationId;
            }
            var actorLease = checked((ulong)Volatile.Read(ref _localOwnerLeaseGeneration));
            operation.ActorJoinOrigin = new ActorJoinOrigin(
                actorRef,
                targetNodeRid,
                targetAuthority.TargetNodeGeneration,
                targetSpotId,
                targetSpotGeneration,
                ZLinkEnvelopeCodec.DefaultContentType
            );
            var head = ZLinkMeshRecordAdapters.EncodeCanonicalActorJoinHead(
                new ActorJoinRequest(
                    operation.OperationId.Low,
                    actorRef,
                    _lifecycleGeneration,
                    remoteActor.AuthorityOwnerGeneration,
                    actorLease,
                    entry,
                    targetSpotId,
                    targetSpotGeneration,
                    targetNodeRid,
                    targetAuthority.TargetNodeGeneration,
                    targetAuthority.AuthorityOwnerGeneration,
                    targetAuthority.OwnerLeaseGeneration
                )
            );
            IReadOnlyList<Message> wire = requestParts is { Count: > 0 }
                ? CreateApplicationWire(Message.From(head), requestParts, default)
                : [Message.From(head)];
            var submit = SubmitNativeDurableRequest(
                targetNodeRid,
                targetAuthority.TargetNodeGeneration,
                operation,
                wire
            );
            if (submit != SubmitResult.Ok)
                CompleteManagedOperation(
                    operation,
                    ZLinkSubmitFailureMapper.ToRequestResult(submit, completionFailure: false),
                    0,
                    Array.Empty<Message>()
                );
            return operation.OperationId;
        }

        if (
            !TryGetActor(actorRef, out var actor)
            || !_spots.TryGetValue(
                ZLinkSpotId.FromBoundary(targetSpotId, nameof(targetSpotId)),
                out var targetSpot
            )
            || (targetSpotGeneration != 0 && targetSpot.LifecycleGeneration != targetSpotGeneration)
        )
        {
            CompleteManagedOperation(
                operation,
                targetNodeRid == _routingId ? RequestResult.NotFound : RequestResult.NotConnected,
                0,
                Array.Empty<Message>()
            );
            return operation.OperationId;
        }

        var previous = actor.Snapshot();
        var parts = CloneParts(requestParts ?? Array.Empty<Message>());
        var control = new ActorControlRecord(
            ActorLifecycleKind.Joined,
            previous.Ref,
            previous.Ref,
            previous.SpotId,
            targetSpot.SpotId,
            previous.SpotGeneration,
            targetSpot.LifecycleGeneration,
            previous.MembershipEpoch,
            checked(previous.MembershipEpoch + 1),
            0
        );
        var record = new MeshReceiveRecord(
            MeshRecordKind.SpotControl,
            MeshReadyDomains.Application,
            _routingId,
            previous.SpotId,
            _lifecycleGeneration,
            previous.Ref,
            operation.OperationId,
            MeshOperationKind.ActorJoin,
            null,
            null,
            null,
            0,
            parts.Count,
            0,
            0,
            control,
            joinReply: (result, reply, _) =>
                CompleteJoin(operation, actor, previous, targetSpot, result, reply, entry)
        );
        record.ApplicationPayloadBytes = SumParts(parts, 1);
        EnqueueOwned(MailboxKey.ForSpot(targetSpot, MeshReadyDomains.Application), record, parts);
        return operation.OperationId;
    }

    internal SubmitResult BindSessionActor(
        ZLinkManagedStreamSessionService service,
        RoutingId sessionRid,
        ActorRef actorRef,
        out MeshOperationId operationId,
        TimeSpan timeout
    )
    {
        var operation = BeginOperation(MeshOperationKind.StreamBind, timeout);
        operationId = operation.OperationId;
        if (!TryGetActor(actorRef, out var actor))
        {
            CompleteManagedOperation(operation, RequestResult.NotFound, 0, Array.Empty<Message>());
            return SubmitResult.Ok;
        }
        var bindingGeneration = actor.Bind(service, sessionRid);
        service.RecordBinding(
            sessionRid,
            new StreamSessionBinding(
                sessionRid,
                actor.Ref,
                bindingGeneration,
                actor.MembershipEpoch
            )
        );
        CompleteManagedOperation(operation, RequestResult.Ok, 0, Array.Empty<Message>());
        return SubmitResult.Ok;
    }

    internal SubmitResult BindSessionActor(
        ZLinkManagedStreamSessionService service,
        RoutingId sessionRid,
        ActorRef actorRef,
        MeshOperationId correlationId,
        TimeSpan timeout
    )
    {
        if (
            !TryBeginOperation(
                MeshOperationKind.StreamBind,
                correlationId,
                timeout,
                out var operation
            )
        )
            return SubmitResult.Backpressured;
        if (!TryGetActor(actorRef, out var actor))
        {
            CompleteManagedOperation(operation, RequestResult.NotFound, 0, Array.Empty<Message>());
            return SubmitResult.Ok;
        }
        var bindingGeneration = actor.Bind(service, sessionRid);
        service.RecordBinding(
            sessionRid,
            new StreamSessionBinding(
                sessionRid,
                actor.Ref,
                bindingGeneration,
                actor.MembershipEpoch
            )
        );
        CompleteManagedOperation(operation, RequestResult.Ok, 0, Array.Empty<Message>());
        return SubmitResult.Ok;
    }

    internal SubmitResult UnbindSessionActor(
        ZLinkManagedStreamSessionService service,
        RoutingId sessionRid,
        ActorRef actorRef,
        ulong expectedBindingGeneration,
        out MeshOperationId operationId,
        TimeSpan timeout
    )
    {
        var operation = BeginOperation(MeshOperationKind.StreamUnbind, timeout);
        operationId = operation.OperationId;
        if (
            !TryGetActor(actorRef, out var actor)
            || !actor.TryClearBinding(expectedBindingGeneration)
        )
        {
            CompleteManagedOperation(operation, RequestResult.NotFound, 0, Array.Empty<Message>());
            return SubmitResult.Ok;
        }
        service.RemoveBinding(sessionRid, actorRef.ActorId, expectedBindingGeneration);
        CompleteManagedOperation(operation, RequestResult.Ok, 0, Array.Empty<Message>());
        return SubmitResult.Ok;
    }

    internal SubmitResult UnbindSessionActor(
        ZLinkManagedStreamSessionService service,
        RoutingId sessionRid,
        ActorRef actorRef,
        ulong expectedBindingGeneration,
        MeshOperationId correlationId,
        TimeSpan timeout
    )
    {
        if (
            !TryBeginOperation(
                MeshOperationKind.StreamUnbind,
                correlationId,
                timeout,
                out var operation
            )
        )
            return SubmitResult.Backpressured;
        if (
            !TryGetActor(actorRef, out var actor)
            || !actor.TryClearBinding(expectedBindingGeneration)
        )
        {
            CompleteManagedOperation(operation, RequestResult.NotFound, 0, Array.Empty<Message>());
            return SubmitResult.Ok;
        }
        service.RemoveBinding(sessionRid, actorRef.ActorId, expectedBindingGeneration);
        CompleteManagedOperation(operation, RequestResult.Ok, 0, Array.Empty<Message>());
        return SubmitResult.Ok;
    }

    internal SubmitResult RelaySessionToActor(
        ZLinkManagedStreamSessionService service,
        RoutingId sessionRid,
        ActorRef actorRef,
        IReadOnlyList<Message> parts,
        SendFlags flags
    )
    {
        if (
            !TryGetActor(actorRef, out var actor)
            || actor.Binding is not { } binding
            || !ReferenceEquals(binding.Service, service)
            || binding.SessionRid != sessionRid
        )
            return SubmitResult.NotFound;
        return SubmitActor(actorRef, parts, request: false, default, flags, out _);
    }

    private SubmitResult CompleteJoin(
        PendingOperation operation,
        ManagedActor actor,
        ActorSnapshot previous,
        ZLinkManagedSpot targetSpot,
        ActorJoinResult result,
        IReadOnlyList<Message> reply,
        bool entry
    )
    {
        if (
            !_operations.TryGetValue(operation.OperationId.Low, out var active)
            || !ReferenceEquals(active, operation)
        )
            return SubmitResult.Terminated;

        if (result == ActorJoinResult.Rejected)
        {
            CompleteManagedOperation(
                operation,
                RequestResult.Rejected,
                0,
                CloneParts(reply),
                new ActorJoinCompletion(result, actor.Ref, actor.Location)
            );
            return SubmitResult.Ok;
        }

        if (!actor.TryMove(previous, targetSpot.SpotId, targetSpot.LifecycleGeneration))
        {
            CompleteManagedOperation(operation, RequestResult.Conflict, 1, Array.Empty<Message>());
            return SubmitResult.Ok;
        }

        if (
            _spots.TryGetValue(
                ZLinkSpotId.FromBoundary(previous.SpotId, nameof(previous.SpotId)),
                out var oldSpot
            ) && !ReferenceEquals(oldSpot, targetSpot)
        )
        {
            oldSpot.RemoveActor();
            EnqueueActorLifecycle(
                oldSpot,
                ActorLifecycleKind.Left,
                previous,
                actor,
                Array.Empty<Message>()
            );
        }
        if (!string.Equals(previous.SpotId, targetSpot.SpotId, StringComparison.Ordinal))
            targetSpot.AddActor();
        EnqueueActorLifecycle(
            targetSpot,
            entry ? ActorLifecycleKind.Joined : ActorLifecycleKind.Joined,
            previous,
            actor,
            Array.Empty<Message>()
        );
        CompleteManagedOperation(
            operation,
            RequestResult.Ok,
            0,
            CloneParts(reply),
            new ActorJoinCompletion(result, actor.Ref, actor.Location)
        );
        return SubmitResult.Ok;
    }

    internal async ValueTask SendToSpotDirectAsync(
        string sourceSpotId,
        RoutingId targetRid,
        string spotId,
        ulong spotGeneration,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata,
        CancellationToken cancellationToken,
        ServiceWireCodec.InstanceRouteV1Case0? readyRoute = null
    )
    {
        if (IsLocalTarget(targetRid))
        {
            var result = SubmitSpot(
                targetRid,
                sourceSpotId,
                spotId,
                spotGeneration,
                parts,
                request: false,
                operation: null,
                flags,
                metadata,
                readyRoute: readyRoute
            );
            if (result != SubmitResult.Ok)
                throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)result);
            return;
        }
        var (peer, authority) = await RequireDirectSpotPeerAsync(targetRid, spotId, spotGeneration)
            .ConfigureAwait(false);
        var head = readyRoute is not null
            ? ZLinkServiceWireCodec.EncodeInstanceSpotReady(
                readyRoute,
                _lifecycleGeneration,
                _routingId,
                sourceSpotId,
                default,
                false,
                !metadata.IsEmpty
            )
            : ZLinkServiceWireCodec.EncodeSpot(
                ServiceWireConstants.Command.SpotSend,
                0,
                NextStandaloneOperationId(),
                sourceSpotId,
                spotId,
                spotGeneration,
                targetRid,
                authority.TargetNodeGeneration,
                authority.AuthorityOwnerGeneration,
                authority.OwnerLeaseGeneration,
                !metadata.IsEmpty,
                0
            );
        await SendDirectWireAsync(
                peer.PhysicalRoutingId,
                CreateStatefulWire(head, parts, metadata),
                cancellationToken
            )
            .ConfigureAwait(false);
        Publish(MeshMonitorEventKind.MessageSubmitted, peerRid: targetRid);
    }

    internal async ValueTask<ZLinkBackendRouteReceived> RequestToSpotDirectAsync(
        string sourceSpotId,
        RoutingId targetRid,
        string spotId,
        ulong spotGeneration,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        ServiceWireCodec.InstanceRouteV1Case0? readyRoute = null,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        var requestStarted = _deadlineTimeProvider.GetTimestamp();
        var requestDeadline =
            _deadlineClock.Elapsed
            + (timeout <= TimeSpan.Zero ? DefaultServiceRequestTimeout : timeout);
        var requestKind = readyRoute is null
            ? MeshOperationKind.SpotRequest
            : MeshOperationKind.InstanceSpotRequest;
        if (targetRid == _routingId)
        {
            var effectiveTimeout =
                timeout <= TimeSpan.Zero ? DefaultServiceRequestTimeout : timeout;
            var (correlation, operation, completionTask) = await CreateOperationAsync(
                    requestKind,
                    NextStandaloneOperationId(),
                    awaitCompletion: true,
                    managedTimeout: effectiveTimeout,
                    absoluteDeadline: requestDeadline,
                    requestAdmission: requestAdmission
                )
                .ConfigureAwait(false);
            // Caller cancellation competes for the operation like every other
            // completion path; only the path that removes it completes the caller.
            using var cancellation = cancellationToken.Register(() =>
            {
                if (
                    TryRemoveOperation(
                        new KeyValuePair<ulong, PendingOperation>(correlation, operation)
                    )
                )
                    operation.Cancel(cancellationToken);
            });
            if (
                _operations.TryGetValue(correlation, out var currentOperation)
                && ReferenceEquals(currentOperation, operation)
                && operation.Deadline > _deadlineClock.Elapsed
            )
            {
                var result = SubmitSpot(
                    targetRid,
                    sourceSpotId,
                    spotId,
                    spotGeneration,
                    parts,
                    request: true,
                    operation,
                    flags,
                    metadata,
                    readyRoute: readyRoute,
                    requestAdmission: requestAdmission
                );
                if (result != SubmitResult.Ok)
                {
                    if (
                        TryRemoveOperation(
                            new KeyValuePair<ulong, PendingOperation>(correlation, operation)
                        )
                    )
                        operation.Cancel();
                    throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)result);
                }
            }
            var completion = await completionTask!.ConfigureAwait(false);
            if (completion.Result != RequestResult.Ok)
            {
                DisposeParts(completion.Parts);
                //  Application terminal from a spot completion — carry the fine
                //  failure code so the source-side classifier can refine it
                //  (spec 32-framework-error-model:81-118).
                throw new ZLinkRequestTerminalException(completion.Result, completion.FailureErrno);
            }
            return new ZLinkBackendRouteReceived(completion.Parts, null, null, null, null);
        }
        if (
            spotGeneration == 0
            || !_observedSpotAuthorities.TryGetValue(
                new ObservedSpotAuthorityKey(targetRid, spotId),
                out var authority
            )
        )
            throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotFound);
        var operationId = NextStandaloneOperationId();
        var head = readyRoute is not null
            ? ZLinkServiceWireCodec.EncodeInstanceSpotReady(
                readyRoute,
                _lifecycleGeneration,
                _routingId,
                sourceSpotId,
                operationId,
                true,
                !metadata.IsEmpty
            )
            : ZLinkServiceWireCodec.EncodeSpot(
                ServiceWireConstants.Command.SpotRequest,
                operationId.Low,
                operationId,
                sourceSpotId,
                spotId,
                spotGeneration,
                targetRid,
                authority.TargetNodeGeneration,
                authority.AuthorityOwnerGeneration,
                authority.OwnerLeaseGeneration,
                !metadata.IsEmpty,
                0
            );
        var pendingRequest = new PendingOperation<ZLinkBackendRouteReceived>(
            operationId,
            requestKind,
            _localRequestSourceFence,
            static completion => new(DecodeDeadlineReply(completion), null, null, null, null)
        )
        {
            LogicalTarget = targetRid,
        };
        return await RequestNativeDurableWireAsync(
                targetRid,
                authority.TargetNodeGeneration,
                CreateApplicationWire(Message.From(head), parts, metadata),
                requestStarted,
                timeout,
                cancellationToken,
                static (reply, state) =>
                {
                    state.Node.Publish(
                        MeshMonitorEventKind.MessageSubmitted,
                        peerRid: state.Target
                    );
                    return DecodeDirectApplicationReply(state.Correlation, reply);
                },
                (Node: this, Target: targetRid, Correlation: operationId.Low),
                static failure => failure,
                requestAdmission: requestAdmission,
                absoluteDeadline: requestDeadline,
                originalRequest: pendingRequest
            )
            .ConfigureAwait(false);
    }

    private async ValueTask<(
        ZLinkMeshDirectPeer Peer,
        ObservedAuthority Authority
    )> RequireDirectSpotPeerAsync(RoutingId targetRid, string spotId, ulong spotGeneration)
    {
        if (
            spotGeneration == 0
            || !_observedSpotAuthorities.TryGetValue(
                new ObservedSpotAuthorityKey(targetRid, spotId),
                out var authority
            )
        )
            throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotFound);
        var peer = RequireDirectPeer(targetRid, authority.TargetNodeGeneration);
        return (peer, authority);
    }

    private static IReadOnlyList<ReadOnlyMemory<byte>> CreateStatefulWire(
        byte[] head,
        IReadOnlyList<Message> parts,
        ReadOnlyMemory<byte> metadata
    )
    {
        ArgumentNullException.ThrowIfNull(parts);
        if (parts.Count == 0)
            throw new ArgumentException("Application payload is required.", nameof(parts));
        ZLinkApplicationPayloadEnvelopeCodec.ObserveEncoding("wire-list");
        var wire = new ReadOnlyMemory<byte>[metadata.IsEmpty ? 2 : 3];
        wire[0] = head;
        var payloadIndex = 1;
        if (!metadata.IsEmpty)
            wire[payloadIndex++] = metadata;
        wire[payloadIndex] = ZLinkApplicationPayloadEnvelopeCodec.EncodeFrameworkMultipart(parts);
        return wire;
    }

    private SubmitResult SubmitSpot(
        RoutingId targetNodeRid,
        string sourceSpotId,
        string targetSpotId,
        ulong targetSpotGeneration,
        IReadOnlyList<Message> parts,
        bool request,
        PendingOperation? operation,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata,
        SpotMessageFollowRoute? messageFollowRoute = null,
        ServiceWireCodec.InstanceRouteV1Case0? readyRoute = null,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        ArgumentNullException.ThrowIfNull(parts);
        if (parts.Count == 0)
            throw new ArgumentException("Application payload is required.", nameof(parts));
        var routedOperationId =
            readyRoute is not null && !request
                ? default
                : messageFollowRoute?.OperationId
                    ?? operation?.OperationId
                    ?? NextStandaloneOperationId();
        if (targetNodeRid != _routingId)
        {
            var preparation = TryPrepareRemoteSpotWire(
                targetNodeRid,
                sourceSpotId,
                targetSpotId,
                targetSpotGeneration,
                routedOperationId,
                request,
                operation,
                metadata,
                messageFollowRoute,
                out var peer,
                out var head,
                out var authority
            );
            if (preparation != SubmitResult.Ok)
                return preparation;
            if (request && operation is not null)
                return SubmitNativeDurableRequest(
                    targetNodeRid,
                    authority.TargetNodeGeneration,
                    operation,
                    CreateApplicationWire(Message.From(head), parts, metadata),
                    requestAdmission,
                    (pending, result, replies) =>
                        CompleteNativeApplicationRequest(pending, result, replies)
                );
            return SubmitRoutedApplicationSend(peer, CreateStatefulWire(head, parts, metadata));
        }
        var hasLocalAuthority = _observedSpotAuthorities.TryGetValue(
            new ObservedSpotAuthorityKey(targetNodeRid, targetSpotId),
            out var localAuthority
        );
        Func<Task<bool>>? targetAdmission = null;
        if (
            !TryAcceptDirectSpot(
                targetSpotId,
                targetSpotGeneration,
                hasLocalAuthority ? localAuthority : null,
                readyRoute?.Authority.OwnerId.Value,
                out var spot
            )
        )
        {
            if (
                !request
                || operation is null
                || !hasLocalAuthority
                || spot is null
                || messageFollowRoute is not null
                || readyRoute is not null
            )
                return SubmitResult.NotFound;
            targetAdmission = ConfirmSpotTargetIngress(
                targetSpotId,
                targetSpotGeneration,
                localAuthority,
                operation.Token
            );
            if (targetAdmission is null)
                return SubmitResult.NotFound;
        }
        // Message Follow retains the original incarnation's authority fence.
        if (
            messageFollowRoute is not null
            && hasLocalAuthority
            && localAuthority.AuthorityOwnerGeneration != spot.AuthorityOwnerGeneration
        )
            return SubmitResult.NotFound;
        if (!hasLocalAuthority)
            localAuthority = new ObservedAuthority(
                _lifecycleGeneration,
                spot.AuthorityOwnerGeneration,
                checked((ulong)Volatile.Read(ref _localOwnerLeaseGeneration))
            );

        Func<IReadOnlyList<Message>, SubmitResult>? reply = null;
        if (request && operation is not null)
            reply = replyParts =>
            {
                // The replier observes no completion result; the requester
                // observes it through the operation it awaits.
                _ = CompleteManagedOperationAsync(
                    operation,
                    RequestResult.Ok,
                    0,
                    CloneParts(replyParts)
                );
                return SubmitResult.Ok;
            };
        SpotTargetAdmission? spotTargetAdmission = null;
        if (targetAdmission is not null)
        {
            var pending = operation!;
            spotTargetAdmission = new SpotTargetAdmission(
                targetAdmission,
                () => _ = CompleteManagedOperationAsync(pending, RequestResult.NotFound, 0, []),
                requestAdmission
            );
        }
        var retained = CloneParts(parts);
        var record = new MeshReceiveRecord(
            request ? MeshRecordKind.SpotRequest : MeshRecordKind.SpotSend,
            MeshReadyDomains.Application,
            _routingId,
            string.Empty,
            _lifecycleGeneration,
            default,
            routedOperationId,
            request ? MeshOperationKind.SpotRequest : default,
            null,
            null,
            metadata.IsEmpty ? null : metadata.ToArray(),
            0,
            retained.Count,
            0,
            0,
            spotTargetAdmission,
            reply,
            targetNodeGeneration: localAuthority.TargetNodeGeneration,
            authorityOwnerGeneration: localAuthority.AuthorityOwnerGeneration,
            ownerLeaseGeneration: localAuthority.OwnerLeaseGeneration,
            replyRouteId: request ? operation?.OperationId.Low ?? 0 : 0,
            deadlineUnixMs: request
                ? messageFollowRoute?.DeadlineUnixMs
                    ?? operation?.DeadlineUnixMs
                    ?? throw new InvalidOperationException(
                        "Spot requests require an absolute deadline."
                    )
                : 0,
            readyInstanceRoute: readyRoute
        );
        record.ApplicationPayloadBytes = SumParts(retained, 1);
        EnqueueOwned(
            MailboxKey.ForSpot(spot, MeshReadyDomains.Application),
            record,
            retained,
            requestAdmission: targetAdmission is null ? requestAdmission : null
        );
        return SubmitResult.Ok;
    }

    private Func<Task<bool>>? ConfirmSpotTargetIngress(
        string spotId,
        ulong spotGeneration,
        ObservedAuthority authority,
        CancellationToken cancellationToken,
        ZLinkPlacementObjectKind objectKind = ZLinkPlacementObjectKind.UserSpot
    ) =>
        RunState(() => _canonicalRelocationTarget)
            ?.ConfirmSpotIngress(
                new SpotRelocationIngress(
                    objectKind,
                    spotId,
                    spotGeneration,
                    authority.TargetNodeGeneration,
                    authority.AuthorityOwnerGeneration,
                    authority.OwnerLeaseGeneration
                ),
                cancellationToken
            );

    private bool TryAcceptStagedInstanceSpotSend(
        ZLinkManagedSpot spot,
        ZLinkServiceWireCodec.StatefulRecord stateful,
        RoutingId sourceRid,
        ObservedAuthority authority,
        string? instanceOwnerId,
        out SpotTargetAdmission? admission
    )
    {
        var confirm = ConfirmSpotTargetIngress(
            stateful.TargetSpotId,
            stateful.TargetSpotGeneration,
            authority,
            _stop?.Token ?? CancellationToken.None,
            ZLinkPlacementObjectKind.InstanceSpot
        );
        if (confirm is null)
        {
            admission = null;
            return IsPublishedTarget();
        }

        admission = new SpotTargetAdmission(
            async () => await confirm().ConfigureAwait(false) || IsPublishedTarget(),
            () =>
                ReportReadyInstanceSpotRejection(
                    stateful.TargetSpotId,
                    sourceRid,
                    request: false,
                    ServiceWireConstants.FrameworkErrorCode.SpotMoving
                ),
            ReadyInstanceRoute: stateful.ReadyInstanceRoute
        );
        return true;

        // Publication can advance while ingress resolves staging or reads the Store.
        bool IsPublishedTarget() =>
            TryAcceptDirectSpot(
                stateful.TargetSpotId,
                stateful.TargetSpotGeneration,
                authority,
                instanceOwnerId,
                out var current,
                exactGeneration: true
            ) && ReferenceEquals(current, spot);
    }

    private bool MatchesInstanceSpotOwner(string? ownerId) =>
        ownerId is null || ownerId == _localRequestSourceFence.OwnerId;

    private bool TryAcceptDirectSpot(
        string spotId,
        ulong objectGeneration,
        ObservedAuthority? authority,
        string? instanceOwnerId,
        out ZLinkManagedSpot spot,
        bool exactGeneration = false
    )
    {
        if (!_spots.TryGetValue(ZLinkSpotId.FromBoundary(spotId, nameof(spotId)), out spot!))
            return false;
        // Direct messages address the logical ID. An owner fence belongs only
        // to its own incarnation; the current Ready queue owns admission.
        return spot.IsActive
            && (!exactGeneration || spot.LifecycleGeneration == objectGeneration)
            && (
                instanceOwnerId is null
                || spot.LifecycleGeneration >= objectGeneration
                    && MatchesInstanceSpotOwner(instanceOwnerId)
            )
            && (
                authority is not { } observed
                || observed.TargetNodeGeneration == _lifecycleGeneration
                    && observed.OwnerLeaseGeneration
                        == checked((ulong)Volatile.Read(ref _localOwnerLeaseGeneration))
                    && (
                        spot.LifecycleGeneration != objectGeneration
                        || spot.AuthorityOwnerGeneration == observed.AuthorityOwnerGeneration
                    )
            );
    }

    private SubmitResult TryPrepareRemoteSpotWire(
        RoutingId targetNodeRid,
        string sourceSpotId,
        string targetSpotId,
        ulong targetSpotGeneration,
        MeshOperationId routedOperationId,
        bool request,
        PendingOperation? operation,
        ReadOnlyMemory<byte> metadata,
        SpotMessageFollowRoute? messageFollowRoute,
        out Peer peer,
        out byte[] head,
        out ObservedAuthority authority
    )
    {
        authority = default;
        head = [];
        peer = null!;
        if (messageFollowRoute is { } messageFollowRouteValue)
        {
            if (
                messageFollowRouteValue.OperationId == default
                || messageFollowRouteValue.TargetNodeGeneration == 0
                || messageFollowRouteValue.AuthorityOwnerGeneration == 0
                || messageFollowRouteValue.OwnerLeaseGeneration == 0
                || messageFollowRouteValue.MessageFollowHopCount is 0 or > 8
            )
                return SubmitResult.InvalidState;
            authority = new ObservedAuthority(
                messageFollowRouteValue.TargetNodeGeneration,
                messageFollowRouteValue.AuthorityOwnerGeneration,
                messageFollowRouteValue.OwnerLeaseGeneration
            );
        }
        else if (
            !_observedSpotAuthorities.TryGetValue(
                new ObservedSpotAuthorityKey(targetNodeRid, targetSpotId),
                out authority
            )
        )
        {
            return SubmitResult.NotFound;
        }

        if (targetSpotGeneration == 0)
            return SubmitResult.NotFound;
        peer = RunState(() =>
        {
            _peersByRid.TryGetValue(targetNodeRid, out var resolvedPeer);
            return resolvedPeer;
        })!;
        if (
            !request
            && (
                peer is not { Admitted: true }
                || peer.LifecycleGeneration != authority.TargetNodeGeneration
            )
        )
            return SubmitResult.NotConnected;
        head = ZLinkServiceWireCodec.EncodeSpot(
            request
                ? ServiceWireConstants.Command.SpotRequest
                : ServiceWireConstants.Command.SpotSend,
            operation?.OperationId.Low ?? 0,
            routedOperationId,
            sourceSpotId,
            targetSpotId,
            targetSpotGeneration,
            targetNodeRid,
            authority.TargetNodeGeneration,
            authority.AuthorityOwnerGeneration,
            authority.OwnerLeaseGeneration,
            !metadata.IsEmpty,
            messageFollowRoute?.MessageFollowHopCount ?? 0
        );
        return SubmitResult.Ok;
    }

    private readonly record struct SpotMessageFollowRoute(
        MeshOperationId OperationId,
        ulong TargetNodeGeneration,
        ulong AuthorityOwnerGeneration,
        ulong OwnerLeaseGeneration,
        byte MessageFollowHopCount,
        ulong DeadlineUnixMs
    );

    private bool IsLocalTarget(RoutingId targetRid) => targetRid == _routingId;

    internal async ValueTask SendToActorDirectAsync(
        ActorRef actorRef,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        CancellationToken cancellationToken,
        bool ownsParts = false
    )
    {
        if (IsLocalTarget(actorRef.NodeRid))
        {
            var result = SubmitActor(
                actorRef,
                parts,
                request: false,
                operation: null,
                flags,
                out _,
                ownsParts
            );
            if (result != SubmitResult.Ok)
                throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)result);
            return;
        }
        try
        {
            if (
                !_observedActorAuthorities.TryGetValue(
                    new ObservedActorAuthorityKey(actorRef.NodeRid, actorRef.ActorId),
                    out var authority
                )
            )
                throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotFound);
            var peer = RequireDirectPeer(actorRef.NodeRid, authority.TargetNodeGeneration);
            var operationId = NextStandaloneOperationId();
            var head = ZLinkServiceWireCodec.EncodeActor(
                ServiceWireConstants.Command.ActorSend,
                0,
                operationId,
                actorRef,
                actorRef.NodeRid,
                authority.TargetNodeGeneration,
                authority.AuthorityOwnerGeneration,
                authority.OwnerLeaseGeneration,
                hasMetadata: false
            );
            await SendDirectWireAsync(
                    peer.PhysicalRoutingId,
                    CreateStatefulWire(head, parts, default),
                    cancellationToken
                )
                .ConfigureAwait(false);
            Publish(MeshMonitorEventKind.MessageSubmitted, peerRid: actorRef.NodeRid);
        }
        finally
        {
            if (ownsParts)
                DisposeParts(parts);
        }
    }

    private SubmitResult SubmitActor(
        ActorRef actorRef,
        IReadOnlyList<Message> parts,
        bool request,
        PendingOperation? operation,
        SendFlags flags,
        out ulong acceptedSequence,
        bool ownsParts = false,
        ZLinkRequestAdmission? requestAdmission = null,
        Action<ManagedRequestCompletion>? physicalCompletion = null,
        PendingOperation? logicalOperation = null,
        ZLinkManagedMeshNode? operationOwner = null
    )
    {
        try
        {
            ArgumentNullException.ThrowIfNull(parts);
            if (parts.Count == 0)
                throw new ArgumentException("Application payload is required.", nameof(parts));
            var routedOperationId = operation?.OperationId ?? NextStandaloneOperationId();
            acceptedSequence = 0;
            if (actorRef.NodeRid != _routingId)
            {
                if (
                    !_observedActorAuthorities.TryGetValue(
                        new ObservedActorAuthorityKey(actorRef.NodeRid, actorRef.ActorId),
                        out var authority
                    )
                )
                    return SubmitResult.NotFound;
                var peer = RunState(() =>
                {
                    _peersByRid.TryGetValue(actorRef.NodeRid, out var value);
                    return value;
                });
                if (
                    !request
                    && (
                        peer is not { Admitted: true }
                        || peer.LifecycleGeneration != authority.TargetNodeGeneration
                    )
                )
                    return SubmitResult.NotConnected;
                var head = ZLinkServiceWireCodec.EncodeActor(
                    request
                        ? ServiceWireConstants.Command.ActorRequest
                        : ServiceWireConstants.Command.ActorSend,
                    operation?.OperationId.Low ?? 0,
                    routedOperationId,
                    actorRef,
                    actorRef.NodeRid,
                    authority.TargetNodeGeneration,
                    authority.AuthorityOwnerGeneration,
                    authority.OwnerLeaseGeneration,
                    hasMetadata: false
                );
                if (request && operation is not null)
                    return SubmitNativeDurableRequest(
                        actorRef.NodeRid,
                        authority.TargetNodeGeneration,
                        operation,
                        CreateApplicationWire(Message.From(head), parts, default),
                        requestAdmission,
                        (pending, result, replies) =>
                            CompleteNativeApplicationRequest(
                                pending,
                                result,
                                replies,
                                physicalCompletion
                            ),
                        operationOwner
                    );
                return SubmitRoutedApplicationSend(peer!, CreateStatefulWire(head, parts, default));
            }
            if (
                !_actors.TryGetValue(
                    ZLinkActorId.FromBoundary(actorRef.ActorId, nameof(actorRef)),
                    out var actor
                )
                || actor.Ref.NodeRid != actorRef.NodeRid
                || actor.Draining
            )
                return SubmitResult.NotFound;
            var hasLocalAuthority = _observedActorAuthorities.TryGetValue(
                new ObservedActorAuthorityKey(actorRef.NodeRid, actorRef.ActorId),
                out var localAuthority
            );
            if (hasLocalAuthority && !MatchesActorAuthority(actor, localAuthority))
            {
                if (request && operation is not null)
                {
                    var replyRoute = new LocalActorReplyRoute(this, operation, physicalCompletion);
                    var ingress = new ActorMessageFollowIngress(
                        _routingId,
                        _lifecycleGeneration,
                        string.Empty,
                        actorRef,
                        routedOperationId,
                        operation.OperationId.Low,
                        localAuthority.TargetNodeGeneration,
                        localAuthority.AuthorityOwnerGeneration,
                        localAuthority.OwnerLeaseGeneration,
                        0,
                        operation.DeadlineUnixMs,
                        default,
                        parts,
                        replyRoute.Reply
                    )
                    {
                        EarlyAdmission = new EarlyActorRequestAdmission(
                            () => TryGetCurrentActorRequestRoute(actorRef, localAuthority, out _),
                            replyRoute.RejectNotFound,
                            requestAdmission is null ? null : requestAdmission.Complete,
                            operation.Token
                        ),
                    };
                    if (TryRouteStaleActorIngress(ingress))
                        return SubmitResult.Ok;
                    // Publication can install the backend fence between the
                    // initial read and the stage lookup.
                }
                if (
                    !request || !TryGetCurrentActorRequestRoute(actorRef, localAuthority, out actor)
                )
                    return SubmitResult.NotFound;
            }
            if (!hasLocalAuthority)
                localAuthority = new ObservedAuthority(
                    _lifecycleGeneration,
                    actor.AuthorityOwnerGeneration,
                    checked((ulong)Volatile.Read(ref _localOwnerLeaseGeneration))
                );
            acceptedSequence = actor.NextSequence();
            Func<IReadOnlyList<Message>, SubmitResult>? reply = null;
            if (request && operation is not null)
                reply = new LocalActorReplyRoute(this, operation, physicalCompletion).Reply;
            var retained = ownsParts ? parts : CloneParts(parts);
            if (ownsParts)
                parts = Array.Empty<Message>();
            var record = new MeshReceiveRecord(
                request ? MeshRecordKind.ActorRequest : MeshRecordKind.ActorSend,
                MeshReadyDomains.Application,
                _routingId,
                string.Empty,
                _lifecycleGeneration,
                default,
                routedOperationId,
                request ? MeshOperationKind.ActorRequest : default,
                null,
                null,
                null,
                0,
                retained.Count,
                0,
                0,
                null,
                reply,
                targetNodeGeneration: localAuthority.TargetNodeGeneration,
                authorityOwnerGeneration: localAuthority.AuthorityOwnerGeneration,
                ownerLeaseGeneration: localAuthority.OwnerLeaseGeneration,
                replyRouteId: request ? operation?.OperationId.Low ?? 0 : 0,
                deadlineUnixMs: request
                    ? operation?.DeadlineUnixMs
                        ?? throw new InvalidOperationException(
                            "Actor requests require an absolute deadline."
                        )
                    : 0
            );
            record.ApplicationPayloadBytes = SumParts(retained, 1);
            EnqueueOwned(
                MailboxKey.ForActor(actor.Ref, MeshReadyDomains.Application),
                record,
                retained,
                requestAdmission: requestAdmission,
                sourceOperation: logicalOperation
            );
            return SubmitResult.Ok;
        }
        finally
        {
            if (ownsParts)
                DisposeParts(parts);
        }
    }

    private bool MatchesActorAuthority(ManagedActor actor, ObservedAuthority authority) =>
        authority.TargetNodeGeneration == _lifecycleGeneration
        && authority.AuthorityOwnerGeneration == actor.AuthorityOwnerGeneration
        && authority.OwnerLeaseGeneration
            == checked((ulong)Volatile.Read(ref _localOwnerLeaseGeneration));

    private bool TryGetCurrentActorRequestRoute(
        ActorRef actorRef,
        ObservedAuthority authority,
        out ManagedActor actor
    ) => TryGetActor(actorRef, out actor) && MatchesActorAuthority(actor, authority);

    private bool TryRouteStaleActorIngress(ActorMessageFollowIngress ingress) =>
        RunState(() => _actorMessageFollowIngressTarget)?.TryFollow(ingress) == true;

    private SubmitResult SubmitNativeDurableRequest(
        RoutingId targetRid,
        ulong targetNodeGeneration,
        PendingOperation pending,
        IReadOnlyList<Message> wire,
        ZLinkRequestAdmission? requestAdmission = null,
        Action<PendingOperation, RequestResult, IReadOnlyList<Message>>? complete = null,
        ZLinkManagedMeshNode? operationOwner = null
    )
    {
        complete ??=
            pending.Kind == MeshOperationKind.ActorJoin
                ? CompleteNativeActorJoinRequest
                : CompleteNativeInfrastructureRequest;
        NativeDurableRequestLifetime? lifetime = null;
        var scheduled = false;
        try
        {
            var pendingToken = pending.Token;
            lifetime = RunState(() => new NativeDurableRequestLifetime(this, targetRid));
            scheduled = RunInboundOperation(async () =>
            {
                using (lifetime)
                    await CompleteNativeDurableRequestAsync(
                            targetRid,
                            targetNodeGeneration,
                            pending,
                            wire,
                            complete,
                            pendingToken,
                            lifetime,
                            requestAdmission,
                            operationOwner
                        )
                        .ConfigureAwait(false);
            });
            if (!scheduled)
                return SubmitResult.Terminated;
        }
        finally
        {
            if (!scheduled)
            {
                lifetime?.Dispose();
                DisposeParts(wire);
            }
        }

        Publish(MeshMonitorEventKind.MessageSubmitted, peerRid: targetRid);
        return SubmitResult.Ok;
    }

    private PendingOperation BeginOperation(MeshOperationKind kind, TimeSpan timeout)
    {
        if (!TryBeginOperation(kind, timeout, out var operation))
            throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.Backpressured);
        return operation;
    }

    internal bool TryBeginOperation(
        MeshOperationKind kind,
        TimeSpan timeout,
        out PendingOperation operation
    )
    {
        var operationId = NextStandaloneOperationId();
        return TryBeginOperation(kind, operationId, timeout, out operation);
    }

    private bool TryBeginOperation(
        MeshOperationKind kind,
        MeshOperationId operationId,
        TimeSpan timeout,
        out PendingOperation operation,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        var effectiveTimeout = timeout <= TimeSpan.Zero ? DefaultServiceRequestTimeout : timeout;
        CreateOperation(
            kind,
            operationId,
            out _,
            out operation,
            managedTimeout: effectiveTimeout,
            requestAdmission: requestAdmission
        );
        return true;
    }

    private Task<ManagedRequestCompletion>? CreateOperation(
        MeshOperationKind kind,
        out ulong correlation,
        out PendingOperation operation,
        bool awaitCompletion = false,
        TimeSpan? managedTimeout = null,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        var operationId = NextStandaloneOperationId();
        return CreateOperation(
            kind,
            operationId,
            out correlation,
            out operation,
            awaitCompletion,
            managedTimeout,
            requestAdmission: requestAdmission
        );
    }

    internal Task<ManagedRequestCompletion>? CreateOperation(
        MeshOperationKind kind,
        MeshOperationId operationId,
        out ulong correlation,
        out PendingOperation operation,
        bool awaitCompletion = false,
        TimeSpan? managedTimeout = null,
        TimeSpan? absoluteDeadline = null,
        ZLinkRequestAdmission? requestAdmission = null,
        ulong? originalDeadlineUnixMs = null
    )
    {
        var result = AwaitStateLane(
            CreateOperationAsync(
                kind,
                operationId,
                awaitCompletion,
                managedTimeout,
                absoluteDeadline,
                requestAdmission: requestAdmission,
                originalDeadlineUnixMs: originalDeadlineUnixMs
            )
        );
        correlation = result.Correlation;
        operation = result.Operation;
        return result.Completion;
    }

    private ValueTask<(
        ulong Correlation,
        PendingOperation Operation,
        Task<ManagedRequestCompletion>? Completion
    )> CreateOperationAsync(
        MeshOperationKind kind,
        MeshOperationId operationId,
        bool awaitCompletion = false,
        TimeSpan? managedTimeout = null,
        TimeSpan? absoluteDeadline = null,
        PendingOperation? preparedOperation = null,
        CancellationToken callerCancellation = default,
        ZLinkRequestAdmission? requestAdmission = null,
        ulong? originalDeadlineUnixMs = null,
        Action<PendingOperation>? start = null
    )
    {
        var operation =
            preparedOperation
            ?? (
                awaitCompletion
                    ? new PendingOperation<ManagedRequestCompletion>(
                        operationId,
                        kind,
                        _localRequestSourceFence,
                        static result => result
                    )
                    : new PendingOperation(operationId, kind, _localRequestSourceFence)
            );
        var completion = (operation as PendingOperation<ManagedRequestCompletion>)?.Completion;
        var pair = new KeyValuePair<ulong, PendingOperation>(operationId.Low, operation);
        void CancelCaller()
        {
            if (TryRemoveOperation(pair))
                operation.Cancel(callerCancellation);
        }
        ValueTask<(
            ulong Correlation,
            PendingOperation Operation,
            Task<ManagedRequestCompletion>? Completion
        )> registering;
        try
        {
            var startedAt = _deadlineTimeProvider.GetTimestamp();
            var started = _deadlineClock.Elapsed;
            registering = _operationLane.RunAsync(() =>
            {
                var deadline =
                    absoluteDeadline
                    ?? (managedTimeout is { } budget ? started + budget : TimeSpan.MaxValue);
                var deadlineUnixMs = managedTimeout is not null
                    ? checked(
                        (ulong)(
                            _deadlineClock.GetUnixTimeMilliseconds()
                            + Math.Ceiling((deadline - _deadlineClock.Elapsed).TotalMilliseconds)
                        )
                    )
                    : 0;
                operation.DeadlineStartTimestamp = startedAt;
                operation.DeadlineTimeout = managedTimeout is not null
                    ? deadline - started
                    : default;
                operation.DeadlineUnixMs = originalDeadlineUnixMs ?? deadlineUnixMs;

                if (IsDisposing || _state == MeshNodeState.Stopped)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.ShuttingDown,
                        "The mesh operation registry is closed."
                    );
                if (operationId.High != _lifecycleGeneration || operationId.Low == 0)
                    throw new ArgumentException(
                        "The operation id must be allocated by this MeshNode lifecycle.",
                        nameof(operationId)
                    );
                operation.Deadline = deadline;
                operation.RequestAdmission = requestAdmission;
                if (awaitCompletion)
                {
                    Completions.ReserveDispatcher();
                    operation.DispatcherOwner = Completions;
                    operation.CallerCancellationRegistration = callerCancellation.Register(
                        CancelCaller
                    );
                }
                if (!_operations.TryAdd(operationId.Low, operation))
                    throw new InvalidOperationException("The operation id was reused.");
                bool wakeReceiveOwner;
                try
                {
                    wakeReceiveOwner = IndexOperationDeadline(operation);
                }
                catch (Exception error)
                {
                    UnlinkOperationDeadline(operation);
                    if (awaitCompletion)
                        FailNativeDeadline(operation, error);
                    else
                    {
                        TryRemoveOperation(pair);
                        throw;
                    }
                    return (
                        Correlation: operationId.Low,
                        Operation: operation,
                        Completion: completion
                    );
                }
                ZLinkStateLane.ObserveWork("registered");
                try
                {
                    if (callerCancellation.IsCancellationRequested)
                        CancelCaller();
                    if (wakeReceiveOwner)
                        SignalReceiveOwner();
                    if (
                        start is not null
                        && _operations.TryGetValue(operationId.Low, out var current)
                        && ReferenceEquals(current, operation)
                        && operation.Deadline > _deadlineClock.Elapsed
                    )
                        start(operation);
                }
                catch (Exception error)
                {
                    if (awaitCompletion)
                        FailNativeDeadline(operation, error);
                    else
                    {
                        TryRemoveOperation(pair);
                        UnlinkOperationDeadline(operation);
                        throw;
                    }
                }
                return (Correlation: operationId.Low, Operation: operation, Completion: completion);
            });
        }
        catch (Exception error)
        {
            return new(FailOperationRegistration(operation, completion, awaitCompletion, error));
        }
        // An uncontended lane completes synchronously; only a contended one pays for
        // an async state machine.
        return registering.IsCompletedSuccessfully
            ? new(registering.Result)
            : AwaitOperationRegistrationAsync(registering, operation, completion, awaitCompletion);
    }

    private async ValueTask<(
        ulong Correlation,
        PendingOperation Operation,
        Task<ManagedRequestCompletion>? Completion
    )> AwaitOperationRegistrationAsync(
        ValueTask<(
            ulong Correlation,
            PendingOperation Operation,
            Task<ManagedRequestCompletion>? Completion
        )> registering,
        PendingOperation operation,
        Task<ManagedRequestCompletion>? completion,
        bool awaitCompletion
    )
    {
        (
            ulong Correlation,
            PendingOperation Operation,
            Task<ManagedRequestCompletion>? Completion
        ) registered;
        try
        {
            registered = await registering.ConfigureAwait(false);
        }
        catch (Exception error)
        {
            return FailOperationRegistration(operation, completion, awaitCompletion, error);
        }
        return registered;
    }

    private (
        ulong Correlation,
        PendingOperation Operation,
        Task<ManagedRequestCompletion>? Completion
    ) FailOperationRegistration(
        PendingOperation operation,
        Task<ManagedRequestCompletion>? completion,
        bool awaitCompletion,
        Exception error
    )
    {
        operation.Complete();
        if (awaitCompletion)
            operation.DispatchCompletion(default, error);
        else
        {
            operation.Completed(null);
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(error).Throw();
        }
        return (operation.OperationId.Low, operation, completion);
    }

    public MeshOperationId AllocateOperationId() => NextStandaloneOperationId();

    internal bool TryRemoveOperation(ulong correlation, out PendingOperation operation)
    {
        return _operations.TryRemove(correlation, out operation!);
    }

    private bool TryRemoveOperation(KeyValuePair<ulong, PendingOperation> operation) =>
        _operations.TryRemove(operation);

    private ValueTask<bool> TryRemoveOperationAsync(
        KeyValuePair<ulong, PendingOperation> operation
    ) => new(_operations.TryRemove(operation));

    internal void RemoveManagedOperation(PendingOperation operation)
    {
        if (
            TryRemoveOperation(
                new KeyValuePair<ulong, PendingOperation>(operation.OperationId.Low, operation)
            )
        )
            operation.Cancel();
    }

    private void CompleteManagedOperation(
        PendingOperation operation,
        RequestResult result,
        int failure,
        IReadOnlyList<Message> parts,
        MeshRecordPayload? kindData = null,
        ZlinkSubmitException? submitFailure = null
    ) =>
        AwaitStateLane(
            new ValueTask(
                CompleteManagedOperationAsync(
                    operation,
                    result,
                    failure,
                    parts,
                    kindData,
                    submitFailure
                )
            )
        );

    private async Task CompleteManagedOperationAsync(
        PendingOperation operation,
        RequestResult result,
        int failure,
        IReadOnlyList<Message> parts,
        MeshRecordPayload? kindData = null,
        ZlinkSubmitException? submitFailure = null
    )
    {
        if (
            !await TryRemoveOperationAsync(
                    new KeyValuePair<ulong, PendingOperation>(operation.OperationId.Low, operation)
                )
                .ConfigureAwait(false)
        )
        {
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"managed_operation_completion_rejected operation={operation.OperationId.High:x16}{operation.OperationId.Low:x16} reply_route={operation.OperationId.Low:x16} kind={operation.Kind}"
            );
            DisposeParts(parts);
            return;
        }
        DispatchTakenManagedOperation(
            operation,
            new ManagedRequestCompletion(result, parts, failure),
            kindData,
            submitFailure
        );
    }

    private void DispatchTakenManagedOperation(
        PendingOperation operation,
        ManagedRequestCompletion completion,
        MeshRecordPayload? kindData = null,
        Exception? cause = null
    )
    {
        operation.Complete();
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"managed_operation_completed operation={operation.OperationId.High:x16}{operation.OperationId.Low:x16} reply_route={operation.OperationId.Low:x16} kind={operation.Kind}"
        );
        if (operation.DispatchCompletion(completion, cause))
            return;
        EnqueueCompletion(
            operation.OperationId,
            operation.Kind,
            (int)completion.Result,
            completion.FailureErrno,
            completion.Parts,
            kindData,
            publishEvent: false,
            submitFailure: cause as ZlinkSubmitException
        );
    }

    internal async Task DeliverRequestCompletionAsync(
        Task<ManagedRequestCompletion> completionTask,
        ZLinkBackendRequestCallback callback
    )
    {
        ManagedRequestCompletion completion;
        try
        {
            completion = await completionTask!.ConfigureAwait(false);
        }
        catch (ZlinkSubmitException error)
        {
            // The legacy backend callback accepts only a coarse terminal.
            // Async application requests retain the typed failure instead.
            completion = new ManagedRequestCompletion(
                ZLinkSubmitFailureMapper.ToRequestResult(
                    (SubmitResult)(int)error.Result,
                    completionFailure: false
                ),
                Array.Empty<Message>()
            );
        }
        try
        {
            callback(completion.Result, completion.Parts);
        }
        catch (Exception exception)
        {
            DisposeParts(completion.Parts);
            var reporter = _logicalMulticastDispatchErrors;
            if (reporter is null)
                throw;
            reporter.ReportRuntimeTaskException(nameof(DeliverRequestCompletionAsync), exception);
        }
    }

    internal ZLinkRelocationReplyCompletion TryCompleteRelocationReply(
        ZLinkServiceWireCodec.ReplyRelayRecord relay,
        IReadOnlyList<Message> payload,
        ZLinkServiceWireCodec.RequestSourceFence? expectedSource = null
    )
    {
        ArgumentNullException.ThrowIfNull(payload);
        var physicalSource = expectedSource ?? _localRequestSourceFence;
        var matchesLocalLifecycle = relay.OperationId.High == _lifecycleGeneration;
        if (
            physicalSource == default
            || relay.ReplyRouteId != relay.OperationId.Low
            || relay.OperationId.Low == 0
            || (expectedSource.HasValue && !matchesLocalLifecycle)
            || (matchesLocalLifecycle && relay.OperationId.Low > Volatile.Read(ref _nextOperation))
        )
            return default;

        PendingOperation? pending = null;
        if (matchesLocalLifecycle)
            _operations.TryGetValue(relay.OperationId.Low, out pending);
        if (
            pending is not null
            && (!IsRelocatableRequest(pending.Kind) || pending.RequestSource != physicalSource)
        )
            return default;
        if (
            pending is null
            || !TryRemoveOperation(
                new KeyValuePair<ulong, PendingOperation>(relay.ReplyRouteId, pending)
            )
        )
        {
            ZLinkMessageParts.DisposeAll(payload);
            return new ZLinkRelocationReplyCompletion(
                ZLinkRelocationReplyCompletionState.AlreadyTerminal,
                physicalSource
            );
        }

        var completionTask = pending.CompletionTask;
        pending.Complete();
        if (
            !pending.DispatchCompletion(
                new ManagedRequestCompletion(
                    (RequestResult)relay.TerminalResult,
                    payload,
                    checked((int)relay.FailureCode)
                )
            )
        )
        {
            EnqueueCompletion(
                pending.OperationId,
                pending.Kind,
                checked((int)relay.TerminalResult),
                checked((int)relay.FailureCode),
                payload
            );
        }
        return new ZLinkRelocationReplyCompletion(
            ZLinkRelocationReplyCompletionState.TerminalReceived,
            physicalSource,
            completionTask
        );
    }

    private static bool IsRelocatableRequest(MeshOperationKind kind) =>
        kind
            is MeshOperationKind.ActorRequest
                or MeshOperationKind.SpotRequest
                or MeshOperationKind.InstanceSpotRequest;

    private bool TryGetActor(ActorRef actorRef, out ManagedActor actor) =>
        _actors.TryGetValue(
            ZLinkActorId.FromBoundary(actorRef.ActorId, nameof(actorRef)),
            out actor!
        )
        && actor.Ref.ObjectGeneration == actorRef.ObjectGeneration
        && actor.Ref.NodeRid == actorRef.NodeRid
        && !actor.Draining;

    private void EnqueueActorLifecycle(
        ZLinkManagedSpot spot,
        ActorLifecycleKind kind,
        ManagedActor previous,
        ManagedActor current,
        IReadOnlyList<Message> parts
    ) => EnqueueActorLifecycle(spot, kind, previous.Snapshot(), current, parts);

    private void EnqueueActorLifecycle(
        ZLinkManagedSpot spot,
        ActorLifecycleKind kind,
        ActorSnapshot previous,
        ManagedActor current,
        IReadOnlyList<Message> parts
    )
    {
        var control = new ActorControlRecord(
            kind,
            previous.Ref,
            current.Ref,
            previous.SpotId,
            current.SpotId,
            previous.SpotGeneration,
            current.SpotGeneration,
            previous.MembershipEpoch,
            current.MembershipEpoch,
            0
        );
        var retained = CloneParts(parts);
        var record = new MeshReceiveRecord(
            MeshRecordKind.SpotControl,
            MeshReadyDomains.Application,
            _routingId,
            previous.SpotId,
            _lifecycleGeneration,
            previous.Ref,
            default,
            default,
            null,
            null,
            null,
            0,
            retained.Count,
            0,
            0,
            control
        );
        record.ApplicationPayloadBytes = SumParts(retained, 0);
        EnqueueOwned(MailboxKey.ForSpot(spot, MeshReadyDomains.Application), record, retained);
    }

    private static IReadOnlyList<Message> CloneParts(IReadOnlyList<Message> parts) =>
        ZLinkMessageParts.CopyAll(parts);

    private static void DisposeParts(IReadOnlyList<Message> parts) =>
        ZLinkMessageParts.DisposeAll(parts);

    // One logical source consumes this node's router/monitor and owns its
    // deadlines and permits. The process receiver resumes each finite source
    // turn independently of application workers.
    private async Task ReceiveLoopAsync(CancellationToken cancellationToken)
    {
        var events = new ZLinkProcessExecutionPool.ReceiveEvent[ReceivePollSourceCount];
        // §10.1: each rotation checks the index's published next visit.
        // Only a due visit enters the operation owner. The first wait does not block.
        var waitBound = TimeSpan.Zero;
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    var count = await _poller!.WaitAsync(events, waitBound).ConfigureAwait(false);
                    var receiveReady =
                        Volatile.Read(ref _reservedRawApplicationAdmission) is not null;
                    var now = Stopwatch.GetTimestamp();
                    DrainSocketMonitorEvents();
                    // This loop is the socket's single route observer (Core ROUTER
                    // §10.1). Apply selected-route changes before dispatching the
                    // records that the same wait reported.
                    for (var index = 0; index < count; index++)
                    {
                        var ready = events[index];
                        if (
                            ready.SourceKind == PollSourceKind.Socket
                            && ready.Slot == RawSocketPollerSlot
                        )
                        {
                            if ((ready.Revents & PollEventFlags.PollConnect) != 0)
                                ObserveConnectionAttempts();
                            if ((ready.Revents & PollEventFlags.PollRoute) != 0)
                                ObserveSelectedRoutes();
                            receiveReady |= (ready.Revents & PollEventFlags.PollIn) != 0;
                        }
                    }
                    if (cancellationToken.IsCancellationRequested)
                        return;
                    if (receiveReady)
                        DrainRawSocket(cancellationToken);
                    var livenessDeadline = await ProcessInfrastructureAsync(now)
                        .ConfigureAwait(false);
                    waitBound = await ExpireOperationsAsync().ConfigureAwait(false);
                    if (livenessDeadline != TimeSpan.MaxValue)
                    {
                        var remaining = livenessDeadline - Stopwatch.GetElapsedTime(0);
                        if (remaining < TimeSpan.Zero)
                            remaining = TimeSpan.Zero;
                        if (waitBound == Timeout.InfiniteTimeSpan || remaining < waitBound)
                            waitBound = remaining;
                    }
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    return;
                }
                catch (ObjectDisposedException) when (cancellationToken.IsCancellationRequested)
                {
                    return;
                }
                catch (ZlinkException) when (cancellationToken.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception)
                {
                    RunState(() => TryTransitionStateUnderLock(MeshNodeState.Error));
                    Publish(MeshMonitorEventKind.ProtocolError);
                    if (_poller!.IsTerminated)
                        return;
                }
            }
        }
        finally
        {
            if (_poller is { } source)
                await source.DisposeAsync().ConfigureAwait(false);
        }
    }

    internal void SignalReceiveOwner()
    {
        lock (_socketGate)
            SignalReceiveOwnerUnderLock();
    }

    internal Action? ReceiveWakeObserver { get; set; }

    private void SignalReceiveOwnerUnderLock()
    {
        ReceiveWakeObserver?.Invoke();
        _poller?.Wake();
    }

    internal void DrainRawSocket(CancellationToken cancellationToken)
    {
        var queue = _applicationJobQueue;
        if (queue is null)
        {
            var unbounded = new ZLinkApplicationJobQueueReservation(
                null,
                ZLinkApplicationJobOrigin.Remote,
                null,
                ReceiveBatchSize
            );
            ReceiveRawBatch(ref unbounded);
            return;
        }
        var reservation = new ZLinkApplicationJobQueueReservation(
            queue,
            ZLinkApplicationJobOrigin.Remote,
            Interlocked.Exchange(ref _reservedRawApplicationAdmission, null)
        );
        var count = 0;
        try
        {
            if (reservation.Count != 0)
                _poller!.Modify(_socket!, PollEventFlags.PollIn | InfrastructurePollEvents);
            reservation.ReserveAvailable(ReceiveBatchSize);
            count = reservation.Count;
            ReceiveRawBatch(ref reservation);
        }
        finally
        {
            reservation.Dispose();
        }

        if (count == 0 || _pendingRawMulticast is not null)
        {
            // This source needs a permit before it receives again: for the next
            // record, or for the next child of a fanout it already received. A
            // full host leaves arrived records in Core. Keep this socket's
            // completion and route observer active while its one waiter
            // obtains the next permit.
            _poller!.Modify(_socket!, InfrastructurePollEvents);
            using (ExecutionContext.SuppressFlow())
                _ = WaitForRawApplicationAdmissionAsync(queue, cancellationToken);
        }
    }

    // Each reserved permit admits one claimed record, or the next child of a
    // fanout this source received before; its lease is created at that claim.
    private void ReceiveRawBatch(ref ZLinkApplicationJobQueueReservation reservation)
    {
        var startedAt = Stopwatch.GetTimestamp();
        long bytes = 0;
        for (var index = 0; reservation.Count != 0; index++)
        {
            if (ZLinkReceiveBatchBudget.IsExhausted(index, bytes, startedAt))
                return;
            if (_pendingRawMulticast is { } fanout)
            {
                ContinueRawMulticast(fanout, reservation.Claim());
                continue;
            }
            Received? received = Received.Create();
            ZLinkApplicationJobQueueLease? admission = null;
            try
            {
                if (!_socket!.Recv(received, RecvFlags.DontWait))
                    return;
                admission = reservation.Claim();
                bytes = checked(bytes + ZLinkReceiveBatchBudget.MeasureParts(received.Parts));
                var ownership = new RawIngressOwnership(received, admission);
                received = null;
                admission = null;
                try
                {
                    ProcessReceived(ref ownership);
                }
                finally
                {
                    ownership.Dispose();
                }
            }
            finally
            {
                received?.Dispose();
                admission?.Dispose();
            }
        }
    }

    // Spec 04 application job queue: a 1:N fanout posts no more children than
    // the permits it holds. With an application queue the given permit admits
    // one child, and the rest stay with this source until its next permits.
    private bool ContinueRawMulticast(
        RawMulticastFanout fanout,
        ZLinkApplicationJobQueueLease? admission
    )
    {
        var delivered = false;
        try
        {
            while (fanout.HasNext)
            {
                var spot = fanout.TakeNext();
                IDisposable? childRecordOwner = null;
                try
                {
                    childRecordOwner = AttachApplicationAdmission(
                        fanout.Envelope.Retain(),
                        admission
                    );
                    admission = null;
                    var parts = CloneParts(fanout.Parts);
                    if (
                        EnqueueOwned(
                            MailboxKey.ForSpot(spot, MeshReadyDomains.Application),
                            fanout.Record,
                            parts,
                            true,
                            childRecordOwner
                        )
                    )
                    {
                        delivered = true;
                        childRecordOwner = null;
                    }
                }
                finally
                {
                    childRecordOwner?.Dispose();
                }
                if (_applicationJobQueue is not null)
                    break;
            }
        }
        finally
        {
            admission?.Dispose();
            if (fanout.HasNext)
                _pendingRawMulticast = fanout;
            else
            {
                _pendingRawMulticast = null;
                fanout.Dispose();
            }
        }
        return delivered;
    }

    internal async Task WaitForRawApplicationAdmissionAsync(
        ZLinkApplicationJobQueue queue,
        CancellationToken cancellationToken
    )
    {
        ZLinkApplicationJobQueueLease? admission = null;
        try
        {
            admission = await queue
                .AcquireAsync(cancellationToken, ZLinkApplicationJobOrigin.Remote)
                .ConfigureAwait(false);
            lock (_socketGate)
            {
                if (cancellationToken.IsCancellationRequested)
                    return;
                Interlocked.Exchange(ref _reservedRawApplicationAdmission, admission)?.Dispose();
                admission = null;
                SignalReceiveOwnerUnderLock();
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
        catch (ObjectDisposedException) { }
        finally
        {
            admission?.Dispose();
        }
    }

    // A received Logical Multicast whose children are not all posted yet. The
    // receive loop owns it; the envelope and decoded parts live until the last
    // child is posted or the node stops.
    internal sealed class RawMulticastFanout(
        ZLinkManagedSpot[] spots,
        MeshReceiveRecord record,
        IReadOnlyList<Message> parts,
        ZLinkSharedEnvelopeOwner envelope
    ) : IDisposable
    {
        private int _next;

        internal MeshReceiveRecord Record => record;

        internal IReadOnlyList<Message> Parts => parts;

        internal ZLinkSharedEnvelopeOwner Envelope => envelope;

        internal bool HasNext => _next < spots.Length;

        internal ZLinkManagedSpot TakeNext() => spots[_next++];

        public void Dispose()
        {
            try
            {
                envelope.Dispose();
            }
            finally
            {
                DisposeParts(parts);
            }
        }
    }

    // Only this synchronous receive stack owns the temporary receipt and permit.
    // A transferred owner outlives the stack through the existing record owner.
    private ref struct RawIngressOwnership(
        Received received,
        ZLinkApplicationJobQueueLease? admission
    )
    {
        private Received? _received = received;
        private ZLinkApplicationJobQueueLease? _admission = admission;

        internal readonly Received Receipt =>
            _received ?? throw new ObjectDisposedException(nameof(RawIngressOwnership));

        internal ZLinkSharedEnvelopeOwner ShareEnvelope()
        {
            var envelopeOwner = Receipt;
            _received = null;
            return new ZLinkSharedEnvelopeOwner(envelopeOwner);
        }

        internal ZLinkApplicationJobQueueLease? TakeAdmission()
        {
            var admission = _admission;
            _admission = null;
            return admission;
        }

        internal IDisposable TakeApplicationOwner()
        {
            var envelopeOwner = Receipt;
            _received = null;
            return AttachApplicationAdmission(envelopeOwner, TakeAdmission());
        }

        public void Dispose()
        {
            var received = _received;
            _received = null;
            try
            {
                received?.Dispose();
            }
            finally
            {
                TakeAdmission()?.Dispose();
            }
        }
    }

    internal bool TryClaimIngressSource(
        RoutingId sourceRid,
        ulong routeGeneration,
        ServiceWireConstants.Command command,
        out ulong sourceGeneration
    )
    {
        var handshake =
            command
            is ServiceWireConstants.Command.Hello
                or ServiceWireConstants.Command.Admit
                or ServiceWireConstants.Command.Reject;
        // Core can select a route after the pump's last POLLROUTE observation.
        if (handshake)
            ObserveSelectedRoutes();
        (bool Accepted, ulong Generation) source = AwaitStateLane(
            _lane.RunAsync(
                static state =>
                {
                    var (node, rid, generation, isHandshake, application) = state;
                    if (
                        generation == 0
                        || (isHandshake && node._selectedRoutes.GenerationOf(rid) != generation)
                    )
                        return (false, 0UL);
                    if (
                        node._peersByRid.TryGetValue(rid, out var peer)
                        && peer is { Admission: not null, State: not MeshPeerState.NotRequired }
                        && peer.RouteGeneration == generation
                    )
                    {
                        if (peer.Admitted)
                            peer.Liveness?.RecordReceived(Stopwatch.GetTimestamp());
                        return (true, peer.LifecycleGeneration);
                    }
                    if (
                        application
                        && node._endedAdmissions.TryGetValue(rid, out var ended)
                        && ended.RouteGeneration == generation
                    )
                        return (true, ended.LifecycleGeneration);
                    return (isHandshake, 0UL);
                },
                (this, sourceRid, routeGeneration, handshake, IsApplicationIngressCommand(command))
            )
        );
        sourceGeneration = source.Generation;
        return source.Accepted;
    }

    private static bool IsApplicationIngressCommand(ServiceWireConstants.Command command) =>
        command
            is ServiceWireConstants.Command.NodeSend
                or ServiceWireConstants.Command.NodeRequest
                or ServiceWireConstants.Command.ChannelSend
                or ServiceWireConstants.Command.ChannelRequest
                or ServiceWireConstants.Command.SpotSend
                or ServiceWireConstants.Command.SpotRequest
                or ServiceWireConstants.Command.ActorSend
                or ServiceWireConstants.Command.ActorRequest
                or ServiceWireConstants.Command.LogicalMulticast
                or ServiceWireConstants.Command.BoundSessionSend
                or ServiceWireConstants.Command.InstanceSpot;

    internal static bool IsAllowedInfrastructureControl(
        IReadOnlyList<Message> parts,
        out ServiceWireConstants.Command command
    )
    {
        command = default;
        return parts.Count is > 0 and <= MaxInfrastructureControlParts
            && ZLinkServiceWireCodec.TryDecodePrefix(
                parts[0].AsReadOnlySpan(),
                out command,
                out _,
                out _
            )
            && IsAllowedInfrastructureControlCommand(command)
            && IsAllowedInfrastructureControl(parts, command);
    }

    private static bool IsAllowedInfrastructureControl(
        IReadOnlyList<Message> parts,
        ServiceWireConstants.Command command
    ) =>
        parts.Count <= MaxInfrastructureControlParts
        && IsInfrastructureControlFrameShape(command, parts.Count)
        && IsWithinInfrastructureControlBounds(parts, command)
        && IsValidOptionalApplicationPayload(parts, command);

    private static bool IsAllowedInfrastructureControlCommand(
        ServiceWireConstants.Command command
    ) =>
        command
            is ServiceWireConstants.Command.Hello
                or ServiceWireConstants.Command.Admit
                or ServiceWireConstants.Command.Reject
                or ServiceWireConstants.Command.Update
                or ServiceWireConstants.Command.LivenessProbe
                or ServiceWireConstants.Command.LivenessAck
                or ServiceWireConstants.Command.Reply
                or ServiceWireConstants.Command.ActorLeft
                or ServiceWireConstants.Command.RelocationReady
                or ServiceWireConstants.Command.RelocationFailed
                or ServiceWireConstants.Command.ReplyRelay
                or ServiceWireConstants.Command.RelocationData
                or ServiceWireConstants.Command.RelocationState
                or ServiceWireConstants.Command.RelocationCutover
                or ServiceWireConstants.Command.RelocationPrepare
                or ServiceWireConstants.Command.ReplyRelayAck
                or ServiceWireConstants.Command.MessageFollow
                or ServiceWireConstants.Command.BoundSessionReplaced
                or ServiceWireConstants.Command.BoundSessionClose
                or ServiceWireConstants.Command.BoundSessionBind
                or ServiceWireConstants.Command.SessionRelocationSeal
                or ServiceWireConstants.Command.SessionRelocationSealed
                or ServiceWireConstants.Command.SessionRelocationRoute;

    private static bool TryGetInfrastructureControlCommand(
        IReadOnlyList<ReadOnlyMemory<byte>> parts,
        out ServiceWireConstants.Command command
    )
    {
        command = default;
        if (parts.Count == 0)
            return false;
        var head = parts[0].Span;
        if (
            head.Length < 5
            || head[0] != ServiceWireConstants.Magic0
            || head[1] != ServiceWireConstants.Magic1
            || head[2] != ServiceWireConstants.WireMajor
        )
            return false;
        command = (ServiceWireConstants.Command)head[3];
        return IsAllowedInfrastructureControlCommand(command);
    }

    private static bool IsWithinInfrastructureControlBounds(
        IReadOnlyList<ReadOnlyMemory<byte>> parts,
        ServiceWireConstants.Command command
    )
    {
        var maximumBytes = IsPayloadBearingInfrastructureCommand(command)
            ? MaxInfrastructurePayloadBytes
            : MaxInfrastructureControlBytes;
        long totalBytes = 0;
        foreach (var part in parts)
        {
            totalBytes = checked(totalBytes + part.Length);
            if (totalBytes > maximumBytes)
                return false;
        }
        return true;
    }

    private static bool IsWithinInfrastructureControlBounds(
        IReadOnlyList<Message> parts,
        ServiceWireConstants.Command command
    )
    {
        var maximumBytes = IsPayloadBearingInfrastructureCommand(command)
            ? MaxInfrastructurePayloadBytes
            : MaxInfrastructureControlBytes;
        long totalBytes = 0;
        foreach (var part in parts)
        {
            totalBytes = checked(totalBytes + part.Size);
            if (totalBytes > maximumBytes)
                return false;
        }
        return true;
    }

    private static bool IsPayloadBearingInfrastructureCommand(
        ServiceWireConstants.Command command
    ) =>
        command
            is ServiceWireConstants.Command.Reply
                or ServiceWireConstants.Command.ReplyRelay
                // RelocationData carries a frozen application payload and uses
                // the structural envelope limit rather than the small
                // infrastructure-control limit. RelocationState carries a direct
                // transfer payload chunk with the same envelope-scale bound.
                or ServiceWireConstants.Command.RelocationData
                or ServiceWireConstants.Command.RelocationState;

    private static bool IsInfrastructureControlFrameShape(
        ServiceWireConstants.Command command,
        int partCount
    ) =>
        partCount > 0
        && command switch
        {
            ServiceWireConstants.Command.Reply => partCount is 1 or 2,
            ServiceWireConstants.Command.ReplyRelay => partCount is 1 or 2,
            _ => partCount == 1,
        };

    private static bool IsValidOptionalApplicationPayload(
        IReadOnlyList<Message> parts,
        ServiceWireConstants.Command command
    )
    {
        if (
            parts.Count != 2
            || command
                is not (
                    ServiceWireConstants.Command.Reply
                    or ServiceWireConstants.Command.ReplyRelay
                )
        )
            return true;
        return ZLinkApplicationPayloadEnvelopeCodec.TryDecode(parts[1].AsReadOnlyMemory(), out _);
    }

    private static bool IsValidOptionalApplicationPayload(
        IReadOnlyList<ReadOnlyMemory<byte>> parts,
        ServiceWireConstants.Command command
    )
    {
        if (
            parts.Count != 2
            || command
                is not (
                    ServiceWireConstants.Command.Reply
                    or ServiceWireConstants.Command.ReplyRelay
                )
        )
            return true;
        return ZLinkApplicationPayloadEnvelopeCodec.TryDecode(parts[1], out _);
    }

    internal bool ProcessInfrastructureControl(
        RoutingId sourceRid,
        ulong routeGeneration,
        ulong sourceGeneration,
        ReplyToken? replyToken,
        IReadOnlyList<Message> parts,
        byte[] head,
        Func<ReplyOperation> captureNativeReply,
        Func<SendOperation> captureSourceSend
    )
    {
        if (head[3] == (byte)ServiceWireConstants.Command.Reject)
        {
            if (parts.Count != 1)
                return false;
            try
            {
                _ = ServiceWireCodec.DecodeReject3(head, ServiceWireCodec.DecodeContext.Empty);
            }
            catch (Exception error)
                when (error is System.IO.InvalidDataException or System.IO.EndOfStreamException)
            {
                return false;
            }
            RunState(() =>
            {
                if (
                    !_peersByRid.TryGetValue(sourceRid, out var peer)
                    || peer.RouteGeneration != routeGeneration
                )
                    return;
                // MeshNode §7.1: keep the route and intent; the existing
                // unanswered-HELLO exchange owns admission retries.
                peer.Admitted = false;
                peer.Liveness = null;
                peer.State = MeshPeerState.Connecting;
                peer.LastChangedMs = checked((ulong)Environment.TickCount64);
                RebuildChannelSelectionPlansUnderLock();
                SetPeerLossStateUnderLock();
                Publish(MeshMonitorEventKind.PeerRejected, peerRid: sourceRid);
                SignalReceiveOwner();
            });
            return true;
        }
        if (head[3] == (byte)ServiceWireConstants.Command.ActorLeft)
        {
            if (replyToken is not null || parts.Count != 1)
                return false;
            ServiceWireCodec.ActorLeft29 left;
            try
            {
                left = ServiceWireCodec.DecodeActorLeft29Header(
                    head,
                    ServiceWireCodec.DecodeContext.Empty
                );
            }
            catch (Exception failure) when (failure is InvalidDataException or EndOfStreamException)
            {
                return false;
            }
            // Registration publishes a single target for the lifetime of this node.
            var target = _canonicalRelocationTarget;
            if (
                target is null
                || !target.TrySubmitSourceMembershipLeave(sourceRid, sourceGeneration, left)
            )
                Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
            return true;
        }
        if (head[3] == (byte)ServiceWireConstants.Command.BoundSessionBind)
        {
            if (replyToken is null)
                return false;
            ServiceWireCodec.BoundSessionBind38 request;
            try
            {
                request = ServiceWireCodec.DecodeBoundSessionBind38(
                    head,
                    ServiceWireCodec.DecodeContext.Empty
                );
            }
            catch (System.IO.InvalidDataException)
            {
                return false;
            }
            ProcessBoundSessionBind(sourceRid, sourceGeneration, captureNativeReply(), request);
            return true;
        }
        if (head[3] == (byte)ServiceWireConstants.Command.BoundSessionClose)
        {
            if (replyToken is null)
                return false;
            ServiceWireCodec.BoundSessionClose54 request;
            try
            {
                request = ServiceWireCodec.DecodeBoundSessionClose54(
                    head,
                    ServiceWireCodec.DecodeContext.Empty
                );
            }
            catch (System.IO.InvalidDataException)
            {
                return false;
            }
            ProcessBoundSessionClose(sourceRid, captureNativeReply(), request);
            return true;
        }
        if (
            ZLinkServiceWireCodec.TryDecodeBoundSessionReplaced(
                head,
                out var boundSessionReplaced,
                out _
            )
        )
        {
            if (
                parts.Count != 1
                || !IsValidBoundSessionReplacedSource(
                    sourceRid,
                    sourceGeneration,
                    boundSessionReplaced
                )
            )
            {
                Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
                return true;
            }

            Action<RoutingId, ZLinkServiceWireCodec.BoundSessionReplacedRecord>? handler;
            handler = RunState(() => _boundSessionReplacedNotificationHandler);
            handler?.Invoke(sourceRid, boundSessionReplaced);
            return true;
        }
        if (ZLinkServiceWireCodec.TryDecodeMessageFollow(head, out var messageFollow, out _))
        {
            if (
                parts.Count != 1
                || !IsValidMessageFollowSource(sourceRid, sourceGeneration, messageFollow)
            )
            {
                Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
                return true;
            }

            Action<RoutingId, ZLinkServiceWireCodec.MessageFollowRecord>? handler;
            handler = RunState(() => _messageFollowNotificationHandler);
            handler?.Invoke(sourceRid, messageFollow);
            return true;
        }
        if (ZLinkServiceWireCodec.TryDecodeLiveness(head, out var liveness, out _))
        {
            ProcessLiveness(sourceRid, replyToken, liveness);
            return true;
        }
        if (
            ZLinkServiceWireCodec.TryDecodeRouteAdmission(
                head,
                out var admissionCommand,
                out var admission,
                out _
            )
        )
        {
            ProcessAdmission(
                sourceRid,
                routeGeneration,
                admissionCommand,
                admission,
                admissionCommand == ServiceWireConstants.Command.Hello ? captureSourceSend() : null
            );
            return true;
        }
        if (ZLinkServiceWireCodec.TryDecodeReply(head, out var reply, out _))
        {
            if (IsNativeRequestReplyTerminal(reply.Correlation))
            {
                // These operations own a Core request window. A one-way
                // command-20 must not bypass its peer epoch and request
                // sequence fences; the native reply leg completes it instead.
                Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
                return true;
            }
            if (_operations.TryGetValue(reply.Correlation, out var pending))
                CompleteOperation(pending, reply, parts);
            return true;
        }
        if (ZLinkServiceWireCodec.TryDecodeReplyIntegrityViolation(head, out var violatedReply))
        {
            //  Schema terminal-failure-integrity (spec 51:43-47): a Reply
            //  whose terminal/failure pair violates the generated table
            //  completes an independently routed pending operation as
            //  ProtocolError instead of falling through the command chain and
            //  being dropped. Native request-window terminals are rejected.
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
            if (
                !IsNativeRequestReplyTerminal(violatedReply.Correlation)
                && _operations.TryGetValue(violatedReply.Correlation, out var pending)
            )
                CompleteOperation(pending, violatedReply, Array.Empty<Message>());
            return true;
        }
        if (ZLinkServiceWireCodec.TryDecodeReplyRelayAck(head, out var relayAck, out _))
        {
            ProcessReplyRelayAck(sourceRid, sourceGeneration, relayAck);
            return true;
        }
        if (ZLinkServiceWireCodec.TryDecodeReplyRelay(head, out var relay, out _))
        {
            if (!IsReplyRelayPayloadAllowed(relay.TerminalResult, parts.Count - 1))
            {
                Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
                return true;
            }
            ProcessReplyRelay(sourceRid, sourceGeneration, relay, parts);
            return true;
        }
        if (
            ZLinkServiceWireCodec.TryDecodeRelocationPrepare(head, out var relocationPrepare, out _)
        )
        {
            if (replyToken is null)
            {
                Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
                return true;
            }
            ProcessRelocationPrepare(
                sourceRid,
                sourceGeneration,
                captureNativeReply(),
                relocationPrepare
            );
            return true;
        }
        if (
            ZLinkServiceWireCodec.TryDecodeRelocationReady(
                head,
                out var relocationReady,
                out var relocationReadyError
            )
        )
        {
            ProcessRelocationReady(sourceRid, relocationReady);
            return true;
        }
        if (ZLinkServiceWireCodec.TryDecodeRelocationFailed(head, out var relocationFailed, out _))
        {
            ProcessRelocationFailed(sourceRid, relocationFailed);
            return true;
        }
        if (!_pendingRelocationPrepares.IsEmpty)
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"canonical_ready_decode_skipped source={sourceRid} error={relocationReadyError}"
            );
        if (ZLinkServiceWireCodec.TryDecodeRelocationData(head, out var relocationData, out _))
        {
            if (parts.Count != 1)
            {
                Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
                return true;
            }
            ProcessRelocationData(sourceRid, sourceGeneration, relocationData);
            return true;
        }
        if (ZLinkServiceWireCodec.TryDecodeRelocationState(head, out var relocationState, out _))
        {
            if (parts.Count != 1)
            {
                Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
                return true;
            }
            ProcessRelocationState(sourceRid, sourceGeneration, relocationState);
            return true;
        }
        if (
            ZLinkServiceWireCodec.TryDecodeRelocationCutover(head, out var relocationCutover, out _)
        )
        {
            ProcessRelocationCutover(sourceRid, sourceGeneration, relocationCutover);
            return true;
        }
        if (
            ZLinkServiceWireCodec.TryDecodeSessionRelocationSeal(
                head,
                out var sessionRelocationSeal,
                out var sessionRelocationSealDecodeError
            )
        )
        {
            ProcessSessionRelocationSeal(sourceRid, sourceGeneration, sessionRelocationSeal);
            return true;
        }
        if (
            head.Length > 3
            && head[3] == (byte)ServiceWireConstants.Command.SessionRelocationSeal
            && sessionRelocationSealDecodeError
                is not ZLinkServiceWireCodec.DecodeError.None
                    and not ZLinkServiceWireCodec.DecodeError.UnknownCommand
            && _flow is { DispatchErrorsEnabled: true } flow
        )
        {
            flow.TraceDispatchError(
                new ZLinkDispatchFailure(
                    ZLinkDispatchErrorSurface.StreamSession,
                    ZLinkDispatchMessageKind.Control,
                    ZLinkDispatchErrorReason.InvalidFrame,
                    ZLinkDispatchErrorAction.Drop,
                    "sessionRelocationSeal",
                    SourceRid: sourceRid.ToHex()
                )
            );
        }
        if (
            ZLinkServiceWireCodec.TryDecodeSessionRelocationSealed(
                head,
                out var sessionRelocationSealed,
                out _
            )
        )
        {
            ProcessSessionRelocationSealed(sourceRid, sessionRelocationSealed);
            return true;
        }
        if (
            ZLinkServiceWireCodec.TryDecodeSessionRelocationRoute(
                head,
                out var sessionRelocationRoute,
                out _
            )
        )
        {
            ProcessSessionRelocationRoute(sourceRid, sourceGeneration, sessionRelocationRoute);
            return true;
        }
        return false;
    }

    internal bool IsValidMessageFollowSource(
        RoutingId sourceRid,
        ulong sourceGeneration,
        ZLinkServiceWireCodec.MessageFollowRecord record
    )
    {
        if (
            record.Source.TargetNodeRid != sourceRid
            || record.Source.TargetNodeGeneration != sourceGeneration
        )
            return false;

        return RunState(() =>
        {
            if (record.Target.TargetNodeRid == _routingId)
                return record.Target.TargetNodeGeneration == _lifecycleGeneration;
            return _peersByRid.TryGetValue(record.Target.TargetNodeRid, out var targetPeer)
                && targetPeer.Admitted
                && targetPeer.LifecycleGeneration == record.Target.TargetNodeGeneration;
        });
    }

    internal bool IsValidBoundSessionReplacedSource(
        RoutingId sourceRid,
        ulong sourceGeneration,
        ZLinkServiceWireCodec.BoundSessionReplacedRecord record
    )
    {
        if (
            sourceRid != record.ActorAuthority.TargetNodeRid
            || sourceGeneration != record.ActorAuthority.TargetNodeGeneration
            || record.RetiredSession.SessionOwnerNodeRid != _routingId
            || record.RetiredSession.SessionOwnerNodeGeneration != _lifecycleGeneration
        )
            return false;

        return true;
    }

    internal void SetOrderedNodeRelayDispatch(
        Func<ZLinkBackendRouteReceived, ZLinkEnvelopeHeader, CancellationToken, ValueTask> handler
    ) => Volatile.Write(ref _dispatchOrderedNodeRelay, handler);

    private bool ProcessReceived(ref RawIngressOwnership ownership)
    {
        var received = ownership.Receipt;
        if (received.RoutingId is not { } sourceRid || received.Parts.Count == 0)
        {
            Publish(MeshMonitorEventKind.ProtocolError);
            return false;
        }
        var head = received.Parts[0].AsReadOnlySpan();
        var validPrefix = ZLinkServiceWireCodec.TryDecodePrefix(
            head,
            out var recordCommand,
            out var recordFlags,
            out _
        );
        if (
            !TryClaimIngressSource(
                sourceRid,
                received.RouteGeneration,
                recordCommand,
                out var sourceGeneration
            )
        )
            return false;
        if (!validPrefix)
        {
            RejectProtocolRecord(received, sourceRid);
            return false;
        }
        if (IsAllowedInfrastructureControlCommand(recordCommand))
        {
            var processed =
                IsAllowedInfrastructureControl(received.Parts, recordCommand)
                && ProcessInfrastructureControl(
                    sourceRid,
                    received.RouteGeneration,
                    sourceGeneration,
                    received.ReplyToken,
                    received.Parts,
                    head.ToArray(),
                    received.Reply,
                    received.Send
                );
            if (!processed)
                RejectProtocolRecord(received, sourceRid);
            return false;
        }
        switch (recordCommand)
        {
            case ServiceWireConstants.Command.SpotSend:
            case ServiceWireConstants.Command.SpotRequest:
            case ServiceWireConstants.Command.ActorSend:
            case ServiceWireConstants.Command.ActorRequest:
            {
                if (
                    !ZLinkServiceWireCodec.TryDecodeStateful(
                        head,
                        recordCommand,
                        recordFlags,
                        _meshName,
                        out var stateful,
                        out _
                    )
                )
                    break;
                return ProcessStateful(sourceRid, sourceGeneration, stateful, ref ownership);
            }
            case ServiceWireConstants.Command.BoundSessionSend:
                return ProcessBoundSessionSend(sourceRid, head, received, ref ownership);
            case ServiceWireConstants.Command.ActorJoin:
            {
                if (
                    received.MessageType != ReceivedMessageType.Request
                    || received.ReplyToken is null
                )
                {
                    // Command 28 owns a Core request window. A one-way ingress has
                    // no opaque reply capability on which command 20 can terminate it.
                    RejectProtocolRecord(received, sourceRid);
                    return false;
                }
                var canonical = ZLinkMeshRecordAdapters.TryDecodeCanonicalActorJoin(
                    received.Parts,
                    _meshName
                );
                if (canonical is null)
                {
                    RejectProtocolRecord(received, sourceRid);
                    return false;
                }
                return ProcessCanonicalActorJoin(
                    sourceRid,
                    sourceGeneration,
                    received.Reply(),
                    canonical.Request,
                    ref ownership
                );
            }
            case ServiceWireConstants.Command.InstanceSpot:
            {
                if (
                    ZLinkServiceWireCodec.TryDecodeInstanceSpotReady(
                        head,
                        out var ready,
                        out var readySource
                    )
                )
                {
                    if (readySource != sourceRid || ready.SourceNodeGeneration != sourceGeneration)
                        break;
                    return ProcessStateful(sourceRid, sourceGeneration, ready, ref ownership);
                }
                if (
                    !ZLinkServiceWireCodec.TryDecodeInstanceSpotActivation(
                        head,
                        recordCommand,
                        recordFlags,
                        out var instanceActivation,
                        out _
                    )
                )
                    break;
                ProcessInstanceSpotActivation(
                    sourceRid,
                    sourceGeneration,
                    instanceActivation,
                    received
                );
                return false;
            }
            case ServiceWireConstants.Command.InstanceSpotFollow:
            {
                if (
                    received.MessageType != ReceivedMessageType.Raw
                    || !ZLinkServiceWireCodec.TryDecodeInstanceSpotFollow(
                        head,
                        out var follow,
                        out var originalSource
                    )
                    || received.Parts.Count != (follow.HasMetadata ? 3 : 2)
                )
                    break;
                return ProcessStateful(
                    originalSource,
                    follow.SourceNodeGeneration,
                    follow,
                    ref ownership,
                    instanceFollow: true
                );
            }
            case ServiceWireConstants.Command.UserSpotCreate:
            case ServiceWireConstants.Command.UserSpotClose:
            {
                if (
                    !ZLinkServiceWireCodec.TryDecodeUserSpotOperation(
                        head,
                        recordCommand,
                        recordFlags,
                        out var userSpotOperation,
                        out _
                    )
                )
                    break;
                if (
                    received.MessageType != ReceivedMessageType.Request
                    || received.ReplyToken is null
                )
                {
                    RejectProtocolRecord(received, sourceRid);
                    return false;
                }
                ProcessUserSpotOperation(
                    sourceRid,
                    sourceGeneration,
                    received.Reply(),
                    ownership.TakeApplicationOwner(),
                    userSpotOperation
                );
                return true;
            }
            case ServiceWireConstants.Command.ActorCreate:
            {
                if (
                    !ZLinkServiceWireCodec.TryDecodeActorCreateOperation(
                        head,
                        recordCommand,
                        recordFlags,
                        out var actorCreateOperation,
                        out _
                    )
                )
                    break;
                if (
                    received.MessageType != ReceivedMessageType.Request
                    || received.ReplyToken is null
                )
                {
                    RejectProtocolRecord(received, sourceRid);
                    return false;
                }
                ProcessActorCreateOperation(
                    sourceRid,
                    sourceGeneration,
                    received.Reply(),
                    ownership.TakeApplicationOwner(),
                    actorCreateOperation
                );
                return true;
            }
            case ServiceWireConstants.Command.ActorDestroy:
            {
                if (
                    !ZLinkServiceWireCodec.TryDecodeActorDestroy(
                        head,
                        recordCommand,
                        recordFlags,
                        _meshName,
                        out var actorDestroyOperation,
                        out _
                    )
                )
                    break;
                ProcessActorDestroyOperation(sourceRid, actorDestroyOperation, received);
                return false;
            }
            case ServiceWireConstants.Command.LogicalMulticast:
            {
                if (
                    !ZLinkServiceWireCodec.TryDecodeLogicalMulticast(
                        head,
                        recordCommand,
                        recordFlags,
                        out var logicalMulticast,
                        out _
                    )
                )
                    break;
                var multicastPayloadOffset = logicalMulticast.HasMetadata ? 2 : 1;
                if (
                    received.Parts.Count != multicastPayloadOffset + 1
                    || !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeFrameworkMultipart(
                        received.Parts[multicastPayloadOffset],
                        out var decodedMulticastParts
                    )
                )
                {
                    RejectProtocolRecord(received, sourceRid);
                    return false;
                }
                var multicastMetadata = logicalMulticast.HasMetadata
                    ? received.Parts[1].ToArray()
                    : null;
                var matchingSpots = _spots
                    .Values.Where(spot =>
                        spot.Matches(logicalMulticast.ChannelName, logicalMulticast.Topic)
                    )
                    .OrderBy(static spot => spot.RoutingId.ToHex(), StringComparer.Ordinal)
                    .ToArray();
                var multicastRecord = new MeshReceiveRecord(
                    MeshRecordKind.SpotMulticast,
                    MeshReadyDomains.Application,
                    sourceRid,
                    logicalMulticast.SourceSpotId,
                    sourceGeneration,
                    default,
                    default,
                    default,
                    logicalMulticast.ChannelName,
                    logicalMulticast.Topic,
                    multicastMetadata,
                    0,
                    decodedMulticastParts.Length,
                    0,
                    0,
                    null
                );
                multicastRecord.ApplicationPayloadBytes = SumParts(decodedMulticastParts, 1);
                var fanout = new RawMulticastFanout(
                    matchingSpots,
                    multicastRecord,
                    decodedMulticastParts,
                    ownership.ShareEnvelope()
                );
                // The record's receive permit admits the first child.
                return ContinueRawMulticast(fanout, ownership.TakeAdmission());
            }
        }
        if (
            !ZLinkServiceWireCodec.TryDecodeApplication(
                head,
                recordCommand,
                recordFlags,
                out var application,
                out _
            )
        )
        {
            RejectProtocolRecord(received, sourceRid);
            return false;
        }

        var payloadOffset = application.HasMetadata ? 2 : 1;
        if (
            received.Parts.Count != payloadOffset + 1
            || !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeFrameworkMultipartView(
                received.Parts[payloadOffset],
                out var parts
            )
        )
        {
            RejectProtocolRecord(received, sourceRid);
            return false;
        }
        var metadata = application.HasMetadata ? received.Parts[1].ToArray() : null;
        if (
            application.Command == ServiceWireConstants.Command.NodeSend
            && Volatile.Read(ref _dispatchOrderedNodeRelay) is { } dispatchRelay
            && ZLinkOrderedNodeRelayProtocol.DecodeHeader(parts, _flow?.CaptureEnabled == true)
                is { } relayHeader
        )
            return DispatchOrderedNodeRelay(
                ref ownership,
                sourceRid,
                sourceGeneration,
                parts,
                metadata,
                relayHeader,
                dispatchRelay
            );

        var request =
            application.Command
            is ServiceWireConstants.Command.NodeRequest
                or ServiceWireConstants.Command.ChannelRequest;
        if (
            request
            && (received.MessageType != ReceivedMessageType.Request || received.ReplyToken is null)
        )
        {
            // RouteMesh 11 requests use Core's request window. Accepting the old
            // raw request envelope would put its reply back on the Application
            // connection and reintroduce the ingress/completion dependency.
            RejectProtocolRecord(received, sourceRid);
            return false;
        }
        var kind = application.Command switch
        {
            ServiceWireConstants.Command.NodeSend => MeshRecordKind.NodeSend,
            ServiceWireConstants.Command.NodeRequest => MeshRecordKind.NodeRequest,
            ServiceWireConstants.Command.ChannelSend => MeshRecordKind.ChannelSend,
            ServiceWireConstants.Command.ChannelRequest => MeshRecordKind.ChannelRequest,
            _ => throw new InvalidOperationException(),
        };
        var replyHandler = request
            ? new NativeApplicationReply(this, received.Reply(), application.Correlation)
            : null;
        var applicationRecord = new MeshReceiveRecord(
            kind,
            MeshReadyDomains.Application,
            sourceRid,
            string.Empty,
            sourceGeneration,
            default,
            request ? new MeshOperationId(0, application.Correlation) : default,
            application.Command == ServiceWireConstants.Command.NodeRequest
                    ? MeshOperationKind.NodeRequest
                : application.Command == ServiceWireConstants.Command.ChannelRequest
                    ? MeshOperationKind.ChannelRequest
                : default,
            application.ChannelName,
            null,
            metadata,
            0,
            parts.Count,
            0,
            0,
            null,
            applicationPayloadView: parts,
            nativeApplicationReply: replyHandler
        );
        applicationRecord.ApplicationPayloadBytes = SumParts(parts, 1);
        return EnqueueOwned(
            MailboxKey.ForNode(MeshReadyDomains.Application, application.ChannelName),
            applicationRecord,
            Array.Empty<Message>(),
            true,
            ownership.TakeApplicationOwner()
        );
    }

    private bool DispatchOrderedNodeRelay(
        ref RawIngressOwnership ownership,
        RoutingId sourceRid,
        ulong sourceGeneration,
        ZLinkMultipartPayloadView parts,
        byte[]? metadata,
        ZLinkEnvelopeHeader header,
        Func<ZLinkBackendRouteReceived, ZLinkEnvelopeHeader, CancellationToken, ValueTask> dispatch
    )
    {
        if (!ZLinkMeshMetadataCodec.TryDecode(metadata ?? [], out var relayMetadata))
            return false;

        // The receive loop submits to the existing ordered scheduler before
        // a Node mailbox can publish a second claim for this source.
        // Actor relays transfer the inbound permit to their existing Actor
        // admission path.
        var relay = new ZLinkBackendRouteReceived(
            [],
            sourceRid,
            string.Empty,
            null,
            null,
            metadata: relayMetadata,
            sourceNodeGeneration: sourceGeneration,
            payloadOwner: ownership.TakeApplicationOwner(),
            applicationPayloadView: parts
        );
        relay.ApplicationJobAdmission?.MarkQueued();
        if (
            !RunRoutedOperation(() =>
            {
                return dispatch(relay, header, _stop?.Token ?? CancellationToken.None).AsTask();
            })
        )
        {
            relay.Dispose();
        }
        return true;
    }

    internal sealed class NativeApplicationReply(
        ZLinkManagedMeshNode node,
        ReplyOperation reply,
        ulong correlation
    )
    {
        private int _replied;

        internal SubmitResult SubmitParts(IReadOnlyList<Message> parts) => Submit(parts, null);

        internal SubmitResult SubmitFrame(Message frame) => Submit(null, frame);

        private SubmitResult Submit(IReadOnlyList<Message>? parts, Message? frame)
        {
            if (Interlocked.CompareExchange(ref _replied, 1, 0) != 0)
                return SubmitResult.InvalidState;

            using var packed = parts is { Count: > 0 }
                ? ZLinkApplicationPayloadEnvelopeCodec.EncodeFrameworkMultipartMessage(parts)
                : null;
            frame ??= packed;
            using var head = ZLinkServiceWireCodec.EncodeReplyMessage(
                correlation,
                (int)RequestResult.Ok,
                0
            );
            return node.SubmitNativeTerminalReply(
                frame is null ? reply.Message(head) : reply.Messages(new[] { head, frame })
            );
        }
    }

    private bool ProcessCanonicalActorJoin(
        RoutingId sourceRid,
        ulong sourceGeneration,
        ReplyOperation nativeReply,
        ZLinkServiceWireCodec.ActorJoinRequestRecord actorJoin,
        ref RawIngressOwnership ownership
    )
    {
        ZLinkSpotId targetSpotId;
        try
        {
            _ = ZLinkActorId.FromBoundary(actorJoin.Request.Actor.ActorId, nameof(actorJoin));
            targetSpotId = ZLinkSpotId.FromBoundary(
                actorJoin.Request.TargetSpotId,
                nameof(actorJoin)
            );
        }
        catch (ArgumentException)
        {
            SendCanonicalActorJoinTerminal(
                sourceRid,
                nativeReply,
                actorJoin.Request.Correlation,
                RequestResult.ProtocolError,
                (uint)ServiceWireConstants.FrameworkErrorCode.RequestProtocolError
            );
            return false;
        }

        var current = RunState(() =>
        {
            Peer? peer;
            _peersByRid.TryGetValue(sourceRid, out peer);
            var targetSpot =
                actorJoin.Request.Entry ? _entrySpot
                : _spots.TryGetValue(targetSpotId, out var userSpot) ? userSpot
                : null;
            return (Peer: peer, TargetSpot: targetSpot);
        });
        var peer = current.Peer;
        var targetSpot = current.TargetSpot;

        // Transport owns only authenticated-peer and node-execution checks.
        // Actor/Spot/owner fences intentionally remain in target admission.
        if (
            peer is null
            || actorJoin.Request.ActorNodeGeneration != sourceGeneration
            || actorJoin.Request.TargetNodeRid != _routingId
            || actorJoin.Request.TargetNodeGeneration != _lifecycleGeneration
        )
        {
            SendCanonicalActorJoinTerminal(
                sourceRid,
                nativeReply,
                actorJoin.Request.Correlation,
                RequestResult.ProtocolError,
                (uint)ServiceWireConstants.FrameworkErrorCode.RequestProtocolError
            );
            return false;
        }

        if (targetSpot is null || !targetSpot.IsActive)
        {
            SendCanonicalActorJoinTerminal(
                sourceRid,
                nativeReply,
                actorJoin.Request.Correlation,
                RequestResult.InternalError,
                (uint)ServiceWireConstants.FrameworkErrorCode.RouteNotConnected
            );
            return false;
        }

        // 0 = open, 1 = a terminal owns the preserved native reply token,
        // 2 = that terminal reached a final submit result. Framework consumes
        // the terminal determined by peer topology and socket SNDTIMEO without
        // adding another reply budget or queue.
        var replied = 0;
        SubmitResult SubmitReply(IReadOnlyList<ReadOnlyMemory<byte>> wire)
        {
            if (Interlocked.CompareExchange(ref replied, 1, 0) != 0)
                return SubmitResult.InvalidState;
            var pending = PrepareNativeReply(
                sourceRid,
                nativeReply,
                wire,
                _ => Volatile.Write(ref replied, 2)
            );
            return SubmitPreparedNativeReply(pending);
        }

        SubmitResult ReplyTerminal(RequestResult result, uint failureCode) =>
            SubmitReply([
                ZLinkServiceWireCodec.EncodeReply(
                    actorJoin.Request.Correlation,
                    (int)result,
                    failureCode
                ),
            ]);

        SubmitResult ReplyJoin(ActorJoinResult result, IReadOnlyList<Message> reply, SendFlags _)
        {
            var completion =
                result == ActorJoinResult.Accepted
                    ? new ActorJoinReplyCompletion(
                        result,
                        new ActorJoinReplySpot(
                            actorJoin.Request.TargetSpotId,
                            actorJoin.Request.TargetSpotGeneration
                        ),
                        1,
                        checked(
                            (uint)ZLinkRemoteActorJoinPackets.ConservativeReceiveChunkLimitBytes
                        )
                    )
                    : new ActorJoinReplyCompletion(result, null, 0, 0);
            var wire = new List<ReadOnlyMemory<byte>>(reply.Count == 0 ? 1 : 2)
            {
                ZLinkServiceWireCodec.EncodeActorJoinReply(
                    actorJoin.Request.Correlation,
                    RequestResult.Ok,
                    ServiceWireConstants.FrameworkErrorCode.None,
                    completion
                ),
            };
            if (reply.Count != 0)
                wire.Add(ZLinkApplicationPayloadEnvelopeCodec.EncodeFrameworkMultipart(reply));
            return SubmitReply(wire);
        }

        var parts = CloneParts(ownership.Receipt.Parts);
        var record = new MeshReceiveRecord(
            MeshRecordKind.SpotControl,
            MeshReadyDomains.Application,
            sourceRid,
            actorJoin.Request.TargetSpotId,
            sourceGeneration,
            actorJoin.Request.Actor,
            new MeshOperationId(0, actorJoin.Request.Correlation),
            MeshOperationKind.ActorJoin,
            null,
            null,
            null,
            0,
            parts.Count,
            0,
            0,
            new ActorControlRecord(
                ActorLifecycleKind.Joined,
                actorJoin.Request.Actor,
                actorJoin.Request.Actor,
                string.Empty,
                actorJoin.Request.TargetSpotId,
                0,
                actorJoin.Request.TargetSpotGeneration,
                0,
                0,
                0
            ),
            joinReply: ReplyJoin,
            terminalReply: ReplyTerminal
        );
        record.ApplicationPayloadBytes = SumParts(parts, 1);
        if (
            EnqueueOwned(
                MailboxKey.ForSpot(targetSpot, MeshReadyDomains.Application),
                record,
                parts,
                true,
                ownership.TakeApplicationOwner()
            )
        )
            return true;

        // A full target mailbox is an observable request terminal, never a
        // silent drop.  Admission is not entered in this case.
        ReplyTerminal(
            RequestResult.Backpressured,
            (uint)ServiceWireConstants.FrameworkErrorCode.None
        );
        return false;
    }

    private void RejectProtocolRecord(Received received, RoutingId sourceRid)
    {
        Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
        if (
            received.MessageType != ReceivedMessageType.Request
            || received.ReplyToken is null
            || received.Parts.Count == 0
            || !ServiceWireConstants.TryRecoverRequestCorrelation(
                received.Parts[0].AsReadOnlySpan(),
                out var correlation
            )
        )
            return;
        SubmitPreparedNativeReply(
            PrepareNativeReply(
                sourceRid,
                received.Reply(),
                [
                    ZLinkServiceWireCodec.EncodeReply(
                        correlation,
                        (int)RequestResult.ProtocolError,
                        (uint)ServiceWireConstants.FrameworkErrorCode.RequestProtocolError
                    ),
                ]
            )
        );
    }

    private SubmitResult SendCanonicalActorJoinTerminal(
        RoutingId sourceRid,
        ReplyOperation nativeReply,
        ulong correlation,
        RequestResult result,
        uint failureCode
    ) =>
        SubmitPreparedNativeReply(
            PrepareNativeReply(
                sourceRid,
                nativeReply,
                [ZLinkServiceWireCodec.EncodeReply(correlation, (int)result, failureCode)]
            )
        );

    private SubmitResult SendNativeInfrastructureTerminal(
        RoutingId sourceRid,
        ReplyOperation nativeReply,
        IReadOnlyList<ReadOnlyMemory<byte>> wire
    ) => SubmitPreparedNativeReply(PrepareNativeReply(sourceRid, nativeReply, wire));

    private void ProcessRelocationPrepare(
        RoutingId sourceNodeRid,
        ulong sourceGeneration,
        ReplyOperation nativeReply,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare
    )
    {
        TraceRelocationStage(prepare, ZLinkMessageFlowOutcome.Received, "prepare_received");
        var target = _canonicalRelocationTarget;
        if (target is null || sourceGeneration != prepare.SourceNodeGeneration)
        {
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceNodeRid);
            return;
        }
        //  The assembly must exist before the inbound loop dispatches the
        //  command 52 chunks that follow on this ordered connection, so it is
        //  registered synchronously here. A prepare with the same exact
        //  identity but a different manifest is a conflict failure
        //  (spec 28 §4.3) and never reuses or replaces the existing assembly.
        var assemblyKey = (prepare.RelocationId, prepare.TargetAttemptGeneration);
        InboundRelocationPreparation preparation;
        try
        {
            var assembler = new ZLinkRelocationChunkAssembler(
                prepare.PayloadTotalLength,
                prepare.PayloadChunkCount,
                prepare.PayloadChecksumCrc32c
            );
            var lease = new ZLinkCanonicalRelocationPreparationLease();
            var candidate = new InboundRelocationPreparation(
                sourceNodeRid,
                prepare,
                assembler,
                lease,
                new Lazy<Task<ZLinkServiceWireCodec.RelocationReadyRecord>>(() =>
                    PrepareRelocationTargetAsync(target, sourceNodeRid, prepare, assembler, lease)
                )
            );
            if (
                !candidate.MatchesIdentity(
                    sourceNodeRid,
                    prepare.SourceNodeRid,
                    prepare.SourceNodeGeneration,
                    prepare.Coordinator,
                    prepare.Target,
                    prepare.Object
                )
            )
                return;
            preparation = _inboundRelocationAssemblies.GetOrAdd(assemblyKey, candidate);
            if (
                !preparation.MatchesIdentity(
                    sourceNodeRid,
                    prepare.SourceNodeRid,
                    prepare.SourceNodeGeneration,
                    prepare.Coordinator,
                    prepare.Target,
                    prepare.Object
                )
            )
                return;
            if (preparation.Prepare != prepare)
                throw new ZLinkRelocationDataLostException(
                    "A relocation prepare retry changed its declaration."
                );
        }
        catch (ZLinkRelocationDataLostException exception)
        {
            ZLinkFrameworkDebugLog.TaskFailure("canonical-relocation-prepare-manifest", exception);
            TraceRelocationStage(
                prepare,
                ZLinkMessageFlowOutcome.Completed,
                "prepare_manifest_failed",
                exception
            );
            RunInboundOperation(() =>
                SendRelocationPrepareFailureAsync(nativeReply, prepare, exception)
            );
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceNodeRid);
            return;
        }
        // Same-identity requests share assembly and target preparation (spec
        // 28 §4.3), but each native request retains its own READY reply leg.
        // Submit the receipt to the admission lane before scheduling the reply leg
        // or processing chunks. The shared task makes exact retries join the same work.
        _ = preparation.Ready.Value;
        TraceRelocationStage(prepare, ZLinkMessageFlowOutcome.Admitted, "prepare_accepted");
        RunInboundOperation(() =>
            ProcessRelocationPrepareAsync(
                target,
                sourceNodeRid,
                nativeReply,
                prepare,
                assemblyKey,
                preparation
            )
        );
    }

    // Error model §2.1 applies equally to relocation failures.
    private static ServiceWireConstants.FrameworkErrorCode ResolveRelocationFailedWireCode(
        Exception exception
    ) => ZLinkRequestFailureMapper.TargetFailureCode(exception);

    private async Task<ZLinkServiceWireCodec.RelocationReadyRecord> PrepareRelocationTargetAsync(
        ICanonicalRelocationTarget target,
        RoutingId sourceNodeRid,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        ZLinkRelocationChunkAssembler assembler,
        ZLinkCanonicalRelocationPreparationLease lease
    )
    {
        var stop = _stop?.Token ?? CancellationToken.None;
        var releasePreparation = await target
            .ClaimJoinPreparationAsync(
                prepare,
                sourceNodeRid,
                static clock => clock.GetElapsedTime(0, clock.GetTimestamp())
            )
            .ConfigureAwait(false);
        try
        {
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(stop);
            var remaining = releasePreparation is null
                ? RelocationStateAssemblyTimeout
                : DateTimeOffset.FromUnixTimeMilliseconds(checked((long)prepare.DeadlineUnixMs))
                    - DateTimeOffset.UtcNow;
            if (remaining <= TimeSpan.Zero)
                deadline.Cancel();
            else
                deadline.CancelAfter(remaining);
            try
            {
                await assembler.Completed.WaitAsync(deadline.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException exception)
                when (releasePreparation is not null
                    && exception.CancellationToken == deadline.Token
                    && !stop.IsCancellationRequested
                )
            {
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DeadlineExceeded,
                    "The relocation source operation deadline elapsed during payload assembly.",
                    innerException: exception
                );
            }
            var envelope = assembler.VerifyAndDecode();
            TraceRelocationStage(prepare, ZLinkMessageFlowOutcome.Received, "chunks_assembled");
            TraceRelocationStage(
                prepare,
                ZLinkMessageFlowOutcome.Dispatched,
                "target_restore_begin"
            );
            var ready = await target
                .PrepareAsync(
                    prepare,
                    envelope,
                    sourceNodeRid,
                    lease,
                    releasePreparation is null ? stop : deadline.Token
                )
                .ConfigureAwait(false);
            TraceRelocationStage(prepare, ZLinkMessageFlowOutcome.Admitted, "target_restore_end");
            return ready;
        }
        catch
        {
            if (releasePreparation is not null && !lease.IsPrepared)
                await releasePreparation().ConfigureAwait(false);
            throw;
        }
    }

    private async Task ProcessRelocationPrepareAsync(
        ICanonicalRelocationTarget target,
        RoutingId sourceNodeRid,
        ReplyOperation nativeReply,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        (
            ZLinkServiceWireCodec.RelocationWireId RelocationId,
            ulong TargetAttemptGeneration
        ) assemblyKey,
        InboundRelocationPreparation preparation
    )
    {
        var lease = preparation.Lease;
        try
        {
            var ready = await preparation.Ready.Value.ConfigureAwait(false);
            try
            {
                await SendRelocationPrepareTerminalAsync(
                        nativeReply,
                        ZLinkServiceWireCodec.EncodeRelocationReady(ready),
                        ServiceWireConstants.Command.RelocationReady,
                        CancellationToken.None
                    )
                    .ConfigureAwait(false);
                TraceRelocationStage(
                    prepare,
                    ZLinkMessageFlowOutcome.Replied,
                    "relay_ready_submitted"
                );
            }
            catch (Exception submitFailure)
            {
                TraceRelocationStage(
                    prepare,
                    ZLinkMessageFlowOutcome.Completed,
                    "relay_ready_submit_failed",
                    submitFailure
                );
                // The command-40 terminal submission failed.  That does not
                // invalidate the verified target stage: a same-identity
                // Prepare retries its reply leg (or the legacy notification),
                // while stage retention and the source deadline own eventual
                // expiry. In contrast, a restore/prepare failure below remains
                // an explicit terminal.
                target.ReadySubmissionFailed(prepare, sourceNodeRid);
                _inboundRelocationAssemblies.TryRemove(
                    new KeyValuePair<
                        (ZLinkServiceWireCodec.RelocationWireId, ulong),
                        InboundRelocationPreparation
                    >(assemblyKey, preparation)
                );
                ZLinkFrameworkDebugLog.TaskFailure(
                    "canonical-relocation-ready-submit",
                    submitFailure
                );
                return;
            }
            target.ReadySubmitted(prepare, sourceNodeRid);
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"canonical_ready_sent relocation={ready.RelocationId.High:x16}{ready.RelocationId.Low:x16} attempt={ready.TargetAttemptGeneration} kind={ready.Object.Kind}"
            );
            _inboundRelocationAssemblies.TryRemove(
                new KeyValuePair<
                    (ZLinkServiceWireCodec.RelocationWireId, ulong),
                    InboundRelocationPreparation
                >(assemblyKey, preparation)
            );
        }
        catch (Exception readySubmissionFailure) when (lease.IsPrepared)
        {
            TraceRelocationStage(
                prepare,
                ZLinkMessageFlowOutcome.Completed,
                "relay_ready_submit_failed",
                readySubmissionFailure
            );
            // A prepared lease proves that restore/staging completed. Any
            // subsequent READY handoff failure is retryable submission state,
            // not a relocation failure: keep the exact stage and let a
            // retransmitted Prepare submit READY again.
            target.ReadySubmissionFailed(prepare, sourceNodeRid);
            _inboundRelocationAssemblies.TryRemove(
                new KeyValuePair<
                    (ZLinkServiceWireCodec.RelocationWireId, ulong),
                    InboundRelocationPreparation
                >(assemblyKey, preparation)
            );
            ZLinkFrameworkDebugLog.TaskFailure(
                "canonical-relocation-ready-submit",
                readySubmissionFailure
            );
        }
        catch (Exception exception)
        {
            _inboundRelocationAssemblies.TryRemove(
                new KeyValuePair<
                    (ZLinkServiceWireCodec.RelocationWireId, ulong),
                    InboundRelocationPreparation
                >(assemblyKey, preparation)
            );
            await SendRelocationPrepareFailureAsync(nativeReply, prepare, exception)
                .ConfigureAwait(false);
            TraceRelocationStage(
                prepare,
                ZLinkMessageFlowOutcome.Completed,
                "target_prepare_failed",
                exception
            );
            ZLinkFrameworkDebugLog.TaskFailure("canonical-relocation-prepare", exception);
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceNodeRid);
        }
    }

    private async Task SendRelocationPrepareFailureAsync(
        ReplyOperation nativeReply,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        Exception exception
    )
    {
        try
        {
            await SendRelocationPrepareTerminalAsync(
                    nativeReply,
                    ZLinkServiceWireCodec.EncodeRelocationFailed(
                        new ZLinkServiceWireCodec.RelocationFailedRecord(
                            prepare.RelocationId,
                            prepare.TargetAttemptGeneration,
                            prepare.Coordinator,
                            prepare.Target,
                            prepare.Object,
                            2,
                            ResolveRelocationFailedWireCode(exception)
                        )
                    ),
                    ServiceWireConstants.Command.RelocationFailed,
                    CancellationToken.None
                )
                .ConfigureAwait(false);
        }
        catch (Exception replyFailure)
        {
            ZLinkFrameworkDebugLog.TaskFailure("canonical-relocation-failure-reply", replyFailure);
        }
    }

    private ValueTask SendRelocationPrepareTerminalAsync(
        ReplyOperation nativeReply,
        byte[] terminal,
        ServiceWireConstants.Command command,
        CancellationToken cancellationToken
    )
    {
        // Command 40 can arrive on a physical connection different from the
        // one currently selected for its logical RID. Reconstructing a reply
        // from RID/request-sequence therefore sent READY outside the native
        // request window that the source is awaiting. Preserve that window.
        cancellationToken.ThrowIfCancellationRequested();
        Message? message = null;
        try
        {
            message = Message.From(terminal);
            var submitted = SubmitNativeTerminalReply(nativeReply.Message(message), command);
            if (submitted != SubmitResult.Ok)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    "The command 40 relocation terminal could not be submitted on its reply leg.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                );
        }
        catch (ZlinkException exception)
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "The command 40 relocation terminal could not be submitted on its reply leg.",
                ZLinkRetryAdvice.RetryAfterBackoff,
                exception
            );
        }
        finally
        {
            message?.Dispose();
        }
        return ValueTask.CompletedTask;
    }

    private void ProcessRelocationReady(
        RoutingId sourceNodeRid,
        ZLinkServiceWireCodec.RelocationReadyRecord ready
    )
    {
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"canonical_ready_received relocation={ready.RelocationId.High:x16}{ready.RelocationId.Low:x16} attempt={ready.TargetAttemptGeneration} role={ready.SenderRole} kind={ready.Object.Kind}"
        );
        var key = new PendingRelocationPrepareKey(
            sourceNodeRid,
            ready.RelocationId,
            ready.TargetAttemptGeneration,
            ready.Coordinator
        );
        if (
            ready.SenderRole == 2
            && _pendingRelocationPrepares.TryGetValue(key, out var pending)
            && pending.Matches(ready)
        )
            pending.Ready.TrySetResult(ready);
        else
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceNodeRid);
    }

    private void ProcessRelocationFailed(
        RoutingId sourceNodeRid,
        ZLinkServiceWireCodec.RelocationFailedRecord failure
    )
    {
        var key = new PendingRelocationPrepareKey(
            sourceNodeRid,
            failure.RelocationId,
            failure.TargetAttemptGeneration,
            failure.Coordinator
        );
        if (
            failure.SenderRole == 2
            && _pendingRelocationPrepares.TryGetValue(key, out var pending)
            && pending.Matches(failure)
        )
        {
            pending.Ready.TrySetException(
                new ZLinkFrameworkException(
                    ZLinkRequestFailureMapper.RelocationFailureKind(failure.FailureCode),
                    $"The target rejected canonical relocation ({failure.FailureCode}).",
                    ZLinkRetryAdvice.DoNotRetry
                )
                {
                    FrameworkFailureCode = (int)failure.FailureCode,
                }
            );
        }
        else
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceNodeRid);
    }

    private void ProcessRelocationData(
        RoutingId sourceNodeRid,
        ulong sourceGeneration,
        ZLinkServiceWireCodec.RelocationDataRecord data
    )
    {
        var current = RunState(() =>
        {
            _peersByRid.TryGetValue(sourceNodeRid, out var peer);
            return (Target: _canonicalRelocationTarget, Peer: peer);
        });
        var target = current.Target;
        var peer = current.Peer;
        if (
            target is null
            || peer is null
            || data.SenderRole != 1
            || data.Coordinator.NodeRid != sourceNodeRid
            || data.Coordinator.NodeGeneration != sourceGeneration
        )
        {
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceNodeRid);
            return;
        }
        //  Relocation flow §4.4: the relay records and the cutover of one
        //  attempt apply in the receive order of the ordered connection. The
        //  stage call enters the attempt's state lane here, on the receive
        //  path, so a cutover received later from the same connection is
        //  always validated after this record.
        var staged = ProcessRelocationDataAsync(target, peer, sourceNodeRid, data);
        RunInboundOperation(() => staged);
    }

    private async Task ProcessRelocationDataAsync(
        ICanonicalRelocationTarget target,
        Peer peer,
        RoutingId sourceNodeRid,
        ZLinkServiceWireCodec.RelocationDataRecord data
    )
    {
        try
        {
            await target
                .StageDataAsync(data, sourceNodeRid, _stop?.Token ?? CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch
        {
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceNodeRid);
        }
    }

    private void ProcessRelocationState(
        RoutingId sourceNodeRid,
        ulong sourceGeneration,
        ZLinkServiceWireCodec.RelocationStateRecord state
    )
    {
        if (
            state.SenderRole != 1
            || state.Coordinator.NodeRid != sourceNodeRid
            || state.Coordinator.NodeGeneration != sourceGeneration
        )
        {
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceNodeRid);
            return;
        }
        var key = (state.RelocationId, state.TargetAttemptGeneration);
        if (
            !_inboundRelocationAssemblies.TryGetValue(key, out var preparation)
            || !preparation.MatchesIdentity(
                sourceNodeRid,
                sourceNodeRid,
                sourceGeneration,
                state.Coordinator,
                preparation.Prepare.Target,
                state.Object
            )
        )
        {
            //  Spec 28 §4.3: a chunk whose exact identity has no in-progress
            //  assembly is discarded and never attached to another assembly.
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"relocation_state_chunk_discarded reason=no_matching_prepare"
            );
            return;
        }
        try
        {
            //  Spec 33: the chunk is copied into the framework-owned assembly
            //  buffer synchronously and the transport buffer returns
            //  immediately — chunk bytes never transfer into a backlog lease.
            preparation.Assembler.Append(state.ChunkOrdinal, state.ChunkData.Span);
        }
        catch (ZLinkRelocationDataLostException exception)
        {
            _inboundRelocationAssemblies.TryRemove(
                new KeyValuePair<
                    (ZLinkServiceWireCodec.RelocationWireId, ulong),
                    InboundRelocationPreparation
                >(key, preparation)
            );
            preparation.Assembler.Fail(exception);
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceNodeRid);
        }
    }

    private void ProcessRelocationCutover(
        RoutingId sourceNodeRid,
        ulong sourceGeneration,
        ZLinkServiceWireCodec.RelocationCutoverRecord cutover
    )
    {
        var target = RunState(() => _canonicalRelocationTarget);
        if (
            target is null
            || cutover.SenderRole != 1
            || cutover.Coordinator.NodeRid != sourceNodeRid
            || cutover.Coordinator.NodeGeneration != sourceGeneration
        )
        {
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceNodeRid);
            return;
        }
        RunInboundOperation(() => ProcessRelocationCutoverAsync(target, sourceNodeRid, cutover));
    }

    private async Task ProcessRelocationCutoverAsync(
        ICanonicalRelocationTarget target,
        RoutingId sourceNodeRid,
        ZLinkServiceWireCodec.RelocationCutoverRecord cutover
    )
    {
        try
        {
            await target
                .CutoverAsync(cutover, sourceNodeRid, _stop?.Token ?? CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            //  A failed cutover ends the relocation for this object; it must
            //  be loud, not only visible behind ZLINK_DEBUG_FRAMEWORK_TASKS=1
            //  (regression f859696dc7). Always-on error trace with the object
            //  identity, mirroring ZLinkRuntimeErrorSink's process-failure
            //  convention, in addition to the debug task trace and the
            //  protocol-error monitor count.
            System.Diagnostics.Trace.TraceError(
                "ZLink relocation cutover failed for object '{0}' (kind {1},"
                    + " relocation {2}, source node {3}): {4}",
                cutover.Object.ObjectId,
                cutover.Object.Kind,
                cutover.RelocationId,
                sourceNodeRid,
                exception
            );
            ZLinkFrameworkDebugLog.TaskFailure("canonical-relocation-cutover", exception);
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceNodeRid);
        }
    }

    internal void ProcessSessionRelocationSeal(
        RoutingId sourceNodeRid,
        ulong sourceGeneration,
        ZLinkServiceWireCodec.SessionRelocationSealRecord seal
    )
    {
        var current = RunState(() =>
        {
            var target = _sessionRelocationBarrierTarget;
            _peersByRid.TryGetValue(sourceNodeRid, out var peer);
            return (Target: target, Peer: peer, SessionOwner: _localRequestSourceFence);
        });
        var target = current.Target;
        var peer = current.Peer;
        if (current.SessionOwner == default)
        {
            _flow?.TraceSessionBindingControlDrop(
                sourceNodeRid,
                seal.Actor.Actor.ActorId,
                "sessionRelocationSeal",
                ZLinkMessageFlowReason.LocationUnavailable
            );
            return;
        }
        if (
            target is null
            || peer is null
            || seal.SenderRole != 1
            || seal.Coordinator.NodeRid != sourceNodeRid
            || seal.Coordinator.NodeGeneration != sourceGeneration
            || !current.SessionOwner.IdentifiesSessionOwner(
                seal.Session.SessionOwnerNodeRid,
                seal.Session.SessionOwnerNodeGeneration,
                seal.Session.SessionOwnerId,
                seal.Session.SessionOwnerLeaseGeneration
            )
        )
        {
            _flow?.TraceSessionBindingControlDrop(
                sourceNodeRid,
                seal.Actor.Actor.ActorId,
                "sessionRelocationSeal",
                ZLinkMessageFlowReason.StaleTarget
            );
            return;
        }
        RunInboundOperation(async () =>
        {
            try
            {
                var response = await target
                    .SealAsync(seal, sourceNodeRid, _stop?.Token ?? CancellationToken.None)
                    .ConfigureAwait(false);
                if (response is null)
                {
                    _flow?.TraceSessionBindingControlDrop(
                        sourceNodeRid,
                        seal.Actor.Actor.ActorId,
                        "sessionRelocationSeal",
                        ZLinkMessageFlowReason.StaleTarget
                    );
                    return;
                }
                await SendCanonicalRelocationRecordAsync(
                        peer,
                        ZLinkServiceWireCodec.EncodeSessionRelocationSealed(response.Value),
                        _stop?.Token ?? CancellationToken.None
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                ZLinkFrameworkDebugLog.TaskFailure("session-relocation-seal", exception);
                _flow?.TraceSessionBindingControlDrop(
                    sourceNodeRid,
                    seal.Actor.Actor.ActorId,
                    "sessionRelocationSeal",
                    exception is ZLinkFrameworkException failure
                    && failure.Kind == ZLinkFrameworkErrorKind.Unavailable
                        ? ZLinkMessageFlowReason.LocationUnavailable
                        : ZLinkMessageFlowReason.StaleTarget,
                    exception
                );
            }
        });
    }

    internal void ProcessSessionRelocationSealed(
        RoutingId sourceNodeRid,
        ZLinkServiceWireCodec.SessionRelocationSealedRecord sealedRecord
    )
    {
        var key = PendingSessionRelocationKey.Create(sourceNodeRid, sealedRecord);
        if (
            (
                _pendingSessionRelocationSeals.TryGetValue(key, out var pending)
                || _sessionRelocationSealReplyTerminals.TryGetValue(key, out pending)
            ) && pending.TryComplete(sealedRecord)
        )
            return;
        Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceNodeRid);
    }

    private void ProcessSessionRelocationRoute(
        RoutingId sourceNodeRid,
        ulong sourceGeneration,
        ZLinkServiceWireCodec.SessionRelocationRouteRecord route
    )
    {
        var target = RunState(() => _sessionRelocationBarrierTarget);
        var expectedNodeGeneration =
            route.Route.Action == ZLinkServiceWireCodec.SessionRelocationRouteAction.Commit
                ? route.Route.TargetNodeGeneration
                : route.Coordinator.NodeGeneration;
        var expectedAuthorityOwnerGeneration =
            route.Route.Action == ZLinkServiceWireCodec.SessionRelocationRouteAction.Commit
                ? route.Route.TargetAuthorityOwnerGeneration
                : route.Route.CurrentAuthorityOwnerGeneration;
        var authenticated =
            target is not null
            && route.Session.SessionOwnerNodeRid == _routingId
            && route.Session.SessionOwnerNodeGeneration == _lifecycleGeneration
            && (
                route.Route.Action == ZLinkServiceWireCodec.SessionRelocationRouteAction.Commit
                    ? route.SenderRole == 2
                        && route.Route.TargetNodeRid == sourceNodeRid
                        && route.Route.TargetNodeGeneration == sourceGeneration
                    : route.SenderRole == 1
                        && route.Coordinator.NodeRid == sourceNodeRid
                        && route.Coordinator.NodeGeneration == sourceGeneration
            );
        if (!authenticated)
        {
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceNodeRid);
            return;
        }
        RunInboundOperation(async () =>
        {
            try
            {
                await target!
                    .RouteAsync(
                        route,
                        new ZLinkSessionRelocationAuthenticatedRoute(
                            sourceNodeRid,
                            expectedNodeGeneration,
                            _meshName,
                            expectedAuthorityOwnerGeneration,
                            route.Route.TargetOwnerLeaseGeneration
                        ),
                        _stop?.Token ?? CancellationToken.None
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                ZLinkFrameworkDebugLog.TaskFailure("session-relocation-route", exception);
                Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceNodeRid);
            }
        });
    }

    private void ProcessInstanceSpotActivation(
        RoutingId sourceRid,
        ulong sourceGeneration,
        ZLinkServiceWireCodec.InstanceSpotActivationRecord record,
        Received received
    )
    {
        var target = RunState(() => _instanceSpotActivationTarget);

        var operation = record.Operation;
        var request = operation.IsRequest;
        if (
            request
            && (received.MessageType != ReceivedMessageType.Request || received.ReplyToken is null)
        )
        {
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
            return;
        }
        var nativeReply = request ? received.Reply() : null;
        SubmitResult Reply(
            RequestResult result,
            uint failureCode,
            IReadOnlyList<Message> replyParts
        )
        {
            var terminal = new InstanceSpotActivationTerminal(
                result,
                (ServiceWireConstants.FrameworkErrorCode)failureCode,
                replyParts.Select(static part => (ReadOnlyMemory<byte>)part.ToArray()).ToArray()
            );
            return RunInboundOperation(() =>
                ReplyInstanceSpotActivationAsync(
                        operation,
                        terminal,
                        _stop?.Token ?? CancellationToken.None,
                        nativeReply
                    )
                    .AsTask()
            )
                ? SubmitResult.Ok
                : SubmitResult.Terminated;
        }
        if (
            (
                operation.SourceNodeRid == sourceRid
                && operation.SourceNodeGeneration != sourceGeneration
            )
            || operation.Target.TargetNodeRid != _routingId
            || operation.Target.TargetNodeGeneration != _lifecycleGeneration
        )
        {
            if (request)
                Reply(
                    RequestResult.Conflict,
                    (uint)ServiceWireConstants.FrameworkErrorCode.SpotGenerationStale,
                    Array.Empty<Message>()
                );
            return;
        }

        var payloadOffset = record.HasMetadata ? 2 : 1;
        if (received.Parts.Count != payloadOffset + 1 || target is null)
        {
            if (request)
                //  Schema terminal-failure-integrity: requestFailed(17) pairs
                //  only with internalError(105); a boundary terminal cannot
                //  carry a fine code.
                Reply(
                    target is null ? RequestResult.InternalError : RequestResult.ProtocolError,
                    (uint)(
                        target is null
                            ? ServiceWireConstants.FrameworkErrorCode.RequestFailed
                            : ServiceWireConstants.FrameworkErrorCode.RequestProtocolError
                    ),
                    Array.Empty<Message>()
                );
            return;
        }

        if (
            (
                record.HasMetadata
                && !ZLinkMeshMetadataCodec.TryValidate(received.Parts[1].AsReadOnlySpan())
            )
            || !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeFrameworkMultipart(
                received.Parts[payloadOffset],
                out var decodedPayload
            )
        )
        {
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
            if (request)
                Reply(
                    RequestResult.ProtocolError,
                    (uint)ServiceWireConstants.FrameworkErrorCode.RequestProtocolError,
                    Array.Empty<Message>()
                );
            return;
        }
        var metadata = record.HasMetadata
            ? received.Parts[1].ToArray()
            : (ReadOnlyMemory<byte>?)null;
        var payload = decodedPayload
            .Select(static part => (ReadOnlyMemory<byte>)part.ToArray())
            .ToArray();
        DisposeParts(decodedPayload);
        RunRoutedOperation(() =>
            CompleteInstanceSpotActivationAsync(operation, target, metadata, payload, nativeReply)
        );
    }

    private async Task CompleteInstanceSpotActivationAsync(
        InstanceSpotActivationOperation operation,
        IInstanceSpotActivationTarget target,
        ReadOnlyMemory<byte>? metadata,
        IReadOnlyList<ReadOnlyMemory<byte>> payload,
        ReplyOperation? nativeReply
    )
    {
        InstanceSpotActivationTerminal terminal;
        try
        {
            terminal = await target
                .ActivateAsync(operation, metadata, payload, _stop?.Token ?? CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch (Exception error)
        {
            var failure = ZLinkRequestFailureMapper.TargetFailureReply(error);
            terminal = new InstanceSpotActivationTerminal(
                failure.Result,
                failure.FailureCode,
                Array.Empty<ReadOnlyMemory<byte>>()
            );
            if (
                operation.IsRequest && _logicalMulticastDispatchErrors is { Enabled: true } reporter
            )
            {
                reporter.Report(
                    new ZLinkDispatchFailure(
                        ZLinkDispatchErrorSurface.InstanceSpot,
                        ZLinkDispatchMessageKind.Request,
                        ZLinkDispatchErrorReporter.ReasonFrom(error, failure.FailureCode),
                        ZLinkDispatchErrorAction.ReplyError,
                        null,
                        SpotId: operation.Target.TargetSpotId,
                        Exception: error,
                        MeshName: operation.Target.MeshName,
                        TargetRid: operation.Target.TargetNodeRid.ToString()
                    )
                );
            }
        }

        await ReplyInstanceSpotActivationAsync(
                operation,
                terminal,
                _stop?.Token ?? CancellationToken.None,
                nativeReply
            )
            .ConfigureAwait(false);
    }

    private ValueTask ReplyInstanceSpotActivationAsync(
        InstanceSpotActivationOperation operation,
        InstanceSpotActivationTerminal terminal,
        CancellationToken cancellationToken,
        ReplyOperation? nativeReply
    )
    {
        if (!operation.IsRequest)
            return ValueTask.CompletedTask;
        ArgumentNullException.ThrowIfNull(nativeReply);
        var wire = new List<ReadOnlyMemory<byte>>(2)
        {
            ZLinkServiceWireCodec.EncodeReply(
                operation.ReplyRouteId,
                (int)terminal.Result,
                (uint)terminal.FailureCode
            ),
        };
        if (terminal.Result == RequestResult.Ok && terminal.ReplyParts.Count > 0)
            wire.Add(
                ZLinkApplicationPayloadEnvelopeCodec.EncodeFrameworkMultipart(terminal.ReplyParts)
            );
        cancellationToken.ThrowIfCancellationRequested();
        var prepared = PrepareNativeReply(operation.SourceNodeRid, nativeReply, wire);
        var submitted = SubmitPreparedNativeReply(prepared);
        if (submitted != SubmitResult.Ok)
            throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)submitted);
        return ValueTask.CompletedTask;
    }

    private bool ProcessStateful(
        RoutingId sourceRid,
        ulong sourceGeneration,
        ZLinkServiceWireCodec.StatefulRecord stateful,
        ref RawIngressOwnership ownership,
        bool instanceFollow = false
    )
    {
        var instanceReadyRoute = instanceFollow || stateful.ReadyInstanceRoute is not null;
        var received = ownership.Receipt;
        var ingressRid = received.RoutingId!.Value;
        var admitted = RunState(() =>
        {
            if (!_peersByRid.ContainsKey(ingressRid))
            {
                //  A request dropped here never reaches any staleness check and
                //  simply times out at the caller.
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"stateful_dropped reason=peer_not_admitted actor={stateful.TargetActor}"
                );
                return false;
            }
            return true;
        });
        if (!admitted)
            return false;
        var request =
            stateful.Command
            is ServiceWireConstants.Command.SpotRequest
                or ServiceWireConstants.Command.ActorRequest;
        if (
            request
            && (received.MessageType != ReceivedMessageType.Request || received.ReplyToken is null)
        )
        {
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
            return false;
        }
        var nativeReply = request ? received.Reply() : null;
        var replied = 0;
        SubmitResult Reply(
            RequestResult result,
            uint failureCode,
            IReadOnlyList<Message> replyParts
        )
        {
            if (!request || Interlocked.CompareExchange(ref replied, 1, 0) != 0)
                return SubmitResult.InvalidState;
            var wire = new List<ReadOnlyMemory<byte>>(replyParts.Count == 0 ? 1 : 2)
            {
                ZLinkServiceWireCodec.EncodeReply(stateful.Correlation, (int)result, failureCode),
            };
            if (replyParts.Count != 0)
                wire.Add(ZLinkApplicationPayloadEnvelopeCodec.EncodeFrameworkMultipart(replyParts));
            PendingNativeTerminalReply pending;
            try
            {
                pending = PrepareNativeReply(
                    sourceRid,
                    nativeReply!,
                    wire,
                    _ => Volatile.Write(ref replied, 2)
                );
            }
            catch (Exception)
            {
                // Preserve the previous direct-reply contract: native message
                // preparation/allocation failure is a terminal submit result,
                // not an exception escaping the application reply callback.
                Volatile.Write(ref replied, 2);
                return SubmitResult.Terminated;
            }
            return SubmitPreparedNativeReply(pending);
        }
        if (
            stateful.TargetNodeRid != _routingId
            || stateful.TargetNodeGeneration != _lifecycleGeneration
        )
        {
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"stateful_route_rejected reason=node_generation source={sourceRid} target={stateful.TargetNodeRid} wire_node_gen={stateful.TargetNodeGeneration} local_node_gen={_lifecycleGeneration}"
            );
            if (request)
                Reply(
                    RequestResult.Conflict,
                    (uint)ServiceWireConstants.FrameworkErrorCode.ActorLocationStale,
                    Array.Empty<Message>()
                );
            else if (instanceReadyRoute)
                ReportReadyInstanceSpotRejection(
                    stateful.TargetSpotId,
                    sourceRid,
                    request,
                    ServiceWireConstants.FrameworkErrorCode.SpotGenerationStale
                );
            return false;
        }
        var payloadOffset = stateful.HasMetadata ? 2 : 1;
        if (
            received.Parts.Count != payloadOffset + 1
            || (
                stateful.HasMetadata
                && !ZLinkMeshMetadataCodec.TryValidate(received.Parts[1].AsReadOnlySpan())
            )
        )
        {
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
            if (request)
                Reply(
                    RequestResult.ProtocolError,
                    (uint)ServiceWireConstants.FrameworkErrorCode.RequestProtocolError,
                    Array.Empty<Message>()
                );
            return false;
        }
        MailboxKey owner;
        MeshRecordKind kind;
        MeshOperationKind operationKind;
        ActorRef sourceActor = stateful.SourceActor is { } sourceActorIdentity
            ? new(sourceActorIdentity.ActorId, sourceActorIdentity.Generation, _meshName, sourceRid)
            : default;
        string sourceSpotId = stateful.SourceSpotId;
        ManagedActor? admittedActor = null;
        SpotTargetAdmission? spotTargetAdmission = null;
        if (
            stateful.Command
            is ServiceWireConstants.Command.SpotSend
                or ServiceWireConstants.Command.SpotRequest
        )
        {
            var authority = new ObservedAuthority(
                stateful.TargetNodeGeneration,
                stateful.AuthorityOwnerGeneration,
                stateful.OwnerLeaseGeneration
            );
            var instanceOwnerId =
                stateful.MessageFollowHopCount == 0
                    ? stateful.ReadyInstanceRoute?.Authority.OwnerId.Value
                    : null;
            var accepted = TryAcceptDirectSpot(
                stateful.TargetSpotId,
                stateful.TargetSpotGeneration,
                authority,
                instanceOwnerId,
                out var spot,
                exactGeneration: instanceReadyRoute && stateful.MessageFollowHopCount != 0
            );
            // A committed source retains this Spot until its Follow admissions drain.
            if (instanceReadyRoute && !request && spot?.InstanceSpotFollowRoute is { } lookup)
            {
                if (
                    lookup(stateful) is { } route
                    && TryForwardInstanceSpot(
                        sourceRid,
                        sourceGeneration,
                        stateful.SourceSpotId,
                        stateful.TargetSpotId,
                        stateful.MessageFollowHopCount,
                        stateful.HasMetadata ? received.Parts[1].AsReadOnlySpan() : default,
                        received.Parts[payloadOffset].AsReadOnlySpan(),
                        route
                    )
                )
                    return false;
                accepted = false;
            }
            else if (
                !accepted
                && instanceReadyRoute
                && !request
                && spot is { IsActive: true }
                && spot.LifecycleGeneration == stateful.TargetSpotGeneration
                && MatchesInstanceSpotOwner(instanceOwnerId)
            )
                accepted = TryAcceptStagedInstanceSpotSend(
                    spot,
                    stateful,
                    sourceRid,
                    authority,
                    instanceOwnerId,
                    out spotTargetAdmission
                );

            var hasTargetSpot = spot is not null;
            var localOwnerLeaseGeneration = checked(
                (ulong)Volatile.Read(ref _localOwnerLeaseGeneration)
            );
            if (
                !accepted
                && request
                && hasTargetSpot
                && !instanceReadyRoute
                && stateful.MessageFollowHopCount == 0
                && ConfirmSpotTargetIngress(
                    stateful.TargetSpotId,
                    stateful.TargetSpotGeneration,
                    authority,
                    _stop?.Token ?? CancellationToken.None
                )
                    is { } confirmation
            )
            {
                spotTargetAdmission = new SpotTargetAdmission(
                    confirmation,
                    () =>
                        Reply(
                            RequestResult.Conflict,
                            (uint)ServiceWireConstants.FrameworkErrorCode.SpotGenerationStale,
                            Array.Empty<Message>()
                        )
                );
                accepted = true;
            }

            if (!accepted)
            {
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"stateful_spot_rejected source={sourceRid} target_node={stateful.TargetNodeRid} spot={stateful.TargetSpotId} wire_spot_gen={stateful.TargetSpotGeneration} wire_authority_gen={stateful.AuthorityOwnerGeneration} wire_lease_gen={stateful.OwnerLeaseGeneration} has_spot={hasTargetSpot} local_spot_gen={(hasTargetSpot ? spot!.LifecycleGeneration : 0)} local_authority_gen={(hasTargetSpot ? spot!.AuthorityOwnerGeneration : 0)} local_lease_gen={localOwnerLeaseGeneration}"
                );
                if (instanceReadyRoute)
                {
                    var failureCode =
                        hasTargetSpot && spot!.LifecycleGeneration < stateful.TargetSpotGeneration
                            ? ServiceWireConstants.FrameworkErrorCode.SpotGenerationStale
                            : ServiceWireConstants.FrameworkErrorCode.SpotMoving;
                    ReportReadyInstanceSpotRejection(
                        stateful.TargetSpotId,
                        sourceRid,
                        request,
                        failureCode
                    );
                    if (request)
                        Reply(RequestResult.Conflict, (uint)failureCode, Array.Empty<Message>());
                    return false;
                }
                if (request)
                {
                    //  Schema terminal-failure-integrity: a genuinely missing
                    //  Spot is spotRouteNotFound(6) which pairs with
                    //  notFound(102); a present-but-stale Spot (generation or
                    //  lease mismatch) is spotGenerationStale(33) which pairs
                    //  with conflict(107).
                    if (hasTargetSpot)
                        Reply(
                            RequestResult.Conflict,
                            (uint)ServiceWireConstants.FrameworkErrorCode.SpotGenerationStale,
                            Array.Empty<Message>()
                        );
                    else
                        Reply(
                            RequestResult.NotFound,
                            (uint)ServiceWireConstants.FrameworkErrorCode.SpotRouteNotFound,
                            Array.Empty<Message>()
                        );
                }
                return false;
            }
            owner = MailboxKey.ForSpot(spot!, MeshReadyDomains.Application);
            kind = request ? MeshRecordKind.SpotRequest : MeshRecordKind.SpotSend;
            operationKind = MeshOperationKind.SpotRequest;
        }
        else
        {
            var actorPresent =
                _actors.TryGetValue(
                    ZLinkActorId.FromBoundary(
                        stateful.TargetActor.ActorId,
                        nameof(stateful.TargetActor)
                    ),
                    out var actor
                )
                && actor!.Ref.NodeRid == stateful.TargetActor.NodeRid
                && !actor.Draining;
            if (
                !actorPresent
                || (
                    actor!.Ref.ObjectGeneration == stateful.TargetActor.ObjectGeneration
                    && actor.AuthorityOwnerGeneration != stateful.AuthorityOwnerGeneration
                )
                || stateful.OwnerLeaseGeneration
                    != checked((ulong)Volatile.Read(ref _localOwnerLeaseGeneration))
            )
            {
                Func<IReadOnlyList<Message>, SubmitResult>? messageFollowReply = request
                    ? replyParts => Reply(RequestResult.Ok, 0, replyParts)
                    : null;
                var rejectedResult = actorPresent ? RequestResult.Conflict : RequestResult.NotFound;
                var rejectedCode = actorPresent
                    ? ServiceWireConstants.FrameworkErrorCode.ActorLocationStale
                    : ServiceWireConstants.FrameworkErrorCode.ActorRouteNotFound;
                var requestAuthority = new ObservedAuthority(
                    stateful.TargetNodeGeneration,
                    stateful.AuthorityOwnerGeneration,
                    stateful.OwnerLeaseGeneration
                );
                var followed = TryRouteStaleActorIngress(
                    new ActorMessageFollowIngress(
                        sourceRid,
                        sourceGeneration,
                        sourceSpotId,
                        stateful.TargetActor,
                        stateful.OperationId,
                        stateful.Correlation,
                        stateful.TargetNodeGeneration,
                        stateful.AuthorityOwnerGeneration,
                        stateful.OwnerLeaseGeneration,
                        stateful.MessageFollowHopCount,
                        0,
                        ReadOnlyMemory<byte>.Empty,
                        Array.Empty<Message>(),
                        messageFollowReply
                    )
                    {
                        EncodedPayload = received.Parts[payloadOffset].AsReadOnlyMemory(),
                        ApplicationMetadataSource = stateful.HasMetadata ? received.Parts[1] : null,
                        EarlyAdmission = request
                            ? new EarlyActorRequestAdmission(
                                () =>
                                    TryGetCurrentActorRequestRoute(
                                        stateful.TargetActor,
                                        requestAuthority,
                                        out _
                                    ),
                                () =>
                                    Reply(
                                        rejectedResult,
                                        (uint)rejectedCode,
                                        Array.Empty<Message>()
                                    ),
                                null,
                                _stop?.Token ?? CancellationToken.None
                            )
                            : null,
                    }
                );
                //  Follow taking responsibility without replying and the stale
                //  reply below are indistinguishable from the caller's side.
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"actor_stale_path actor={stateful.TargetActor} followed={followed} request={request}"
                );
                if (followed)
                    return false;
                //  Spec 06 §13.1 separates two outcomes. No Actor incarnation
                //  under this reference means the authority is gone, which is
                //  `NotFound`. An incarnation that is here under a different
                //  authority or owner lease generation is a stale reference the
                //  caller can re-resolve, which stays `ActorLocationStale`. A
                //  relocation in flight is carried by the follow target above,
                //  so reaching here with no Actor is a real absence.
                if (
                    !request
                    || !TryGetCurrentActorRequestRoute(
                        stateful.TargetActor,
                        requestAuthority,
                        out actor
                    )
                )
                {
                    if (request)
                        Reply(rejectedResult, (uint)rejectedCode, Array.Empty<Message>());
                    return false;
                }
            }
            admittedActor = actor;
            owner = MailboxKey.ForActor(actor.Ref, MeshReadyDomains.Application);
            kind = request ? MeshRecordKind.ActorRequest : MeshRecordKind.ActorSend;
            operationKind = MeshOperationKind.ActorRequest;
        }

        var metadata = stateful.HasMetadata ? received.Parts[1].ToArray() : null;
        if (
            !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeFrameworkMultipart(
                received.Parts[payloadOffset],
                out var parts
            )
        )
        {
            if (request)
                Reply(
                    RequestResult.ProtocolError,
                    (uint)ServiceWireConstants.FrameworkErrorCode.RequestProtocolError,
                    Array.Empty<Message>()
                );
            return false;
        }
        if (
            stateful.Command
            is not (
                ServiceWireConstants.Command.SpotSend
                or ServiceWireConstants.Command.SpotRequest
            )
        )
            admittedActor!.NextSequence();

        Func<IReadOnlyList<Message>, SubmitResult>? reply = null;
        if (request)
            reply = replyParts => Reply(RequestResult.Ok, 0, replyParts);
        var record = new MeshReceiveRecord(
            kind,
            MeshReadyDomains.Application,
            sourceRid,
            sourceSpotId,
            sourceGeneration,
            sourceActor,
            stateful.OperationId,
            request ? operationKind : default,
            null,
            null,
            metadata,
            0,
            parts.Length,
            0,
            0,
            spotTargetAdmission,
            reply,
            targetNodeGeneration: stateful.TargetNodeGeneration,
            authorityOwnerGeneration: stateful.AuthorityOwnerGeneration,
            ownerLeaseGeneration: stateful.OwnerLeaseGeneration,
            messageFollowHopCount: stateful.MessageFollowHopCount,
            replyRouteId: stateful.Correlation,
            instanceIntent: instanceFollow,
            readyInstanceRoute: spotTargetAdmission is null ? stateful.ReadyInstanceRoute : null
        );
        record.ApplicationPayloadBytes = SumParts(parts, 1);
        return EnqueueOwned(owner, record, parts, true, ownership.TakeApplicationOwner());
    }

    internal bool TryForwardInstanceSpot(
        RoutingId sourceRid,
        ulong sourceGeneration,
        string? sourceSpotId,
        string targetSpotId,
        byte previousHop,
        ReadOnlySpan<byte> metadata,
        ReadOnlySpan<byte> payload,
        ZLinkSpotMessageFollow route
    )
    {
        ZLinkMeshDirectPeer peer;
        try
        {
            peer = RequireDirectPeer(route.TargetNodeRid, route.TargetNodeGeneration);
        }
        catch (ZlinkSubmitException error)
            when (error.Result == ZlinkSubmitException.ErrorCode.NotConnected)
        {
            return false;
        }
        var head = ZLinkServiceWireCodec.EncodeInstanceSpotFollow(
            sourceRid,
            sourceGeneration,
            sourceSpotId,
            targetSpotId,
            previousHop,
            !metadata.IsEmpty,
            route
        );
        var bytes = head.LongLength + metadata.Length + payload.Length;
        if (!route.TryAcquire(bytes, out var admission))
            return false;

        var scheduled = false;
        try
        {
            ReadOnlyMemory<byte>[] wire = metadata.IsEmpty
                ? [head, payload.ToArray()]
                : [head, metadata.ToArray(), payload.ToArray()];
            scheduled = RunRoutedOperation(async () =>
            {
                using (admission!)
                    await SendRoutedBestEffortAsync(
                            peer.PhysicalRoutingId,
                            wire,
                            _stop?.Token ?? CancellationToken.None,
                            _ =>
                                ReportReadyInstanceSpotRejection(
                                    targetSpotId,
                                    sourceRid,
                                    request: false,
                                    ServiceWireConstants.FrameworkErrorCode.SpotMoving
                                )
                        )
                        .ConfigureAwait(false);
            });
            return scheduled;
        }
        finally
        {
            if (!scheduled)
                admission!.Dispose();
        }
    }

    private void ReportReadyInstanceSpotRejection(
        string targetSpotId,
        RoutingId sourceRid,
        bool request,
        ServiceWireConstants.FrameworkErrorCode failureCode
    )
    {
        if (_logicalMulticastDispatchErrors is { Enabled: true } reporter)
            reporter.Report(
                new ZLinkDispatchFailure(
                    ZLinkDispatchErrorSurface.InstanceSpot,
                    request ? ZLinkDispatchMessageKind.Request : ZLinkDispatchMessageKind.Send,
                    ZLinkDispatchErrorReason.StaleTarget,
                    request ? ZLinkDispatchErrorAction.ReplyError : ZLinkDispatchErrorAction.Drop,
                    PacketName: null,
                    SpotId: targetSpotId,
                    SourceRid: sourceRid.ToString(),
                    Exception: ZLinkRequestFailureMapper.CreateCompletionException(
                        RequestResult.Conflict,
                        (int)failureCode,
                        "Ready Instance Spot owner fence"
                    ),
                    MeshName: _logicalMulticastMeshName
                )
            );
    }

    private void ProcessUserSpotOperation(
        RoutingId sourceRid,
        ulong sourceGeneration,
        ReplyOperation nativeReply,
        IDisposable ingressOwner,
        ZLinkServiceWireCodec.UserSpotOperationRecord record
    )
    {
        var replyOwnershipTransferred = false;
        try
        {
            var target = RunState(() => _userSpotOperationTarget);

            var operation =
                record.Command == ServiceWireConstants.Command.UserSpotCreate
                    ? record.Create.OperationId
                    : record.Close.OperationId;
            var correlation =
                record.Command == ServiceWireConstants.Command.UserSpotCreate
                    ? record.Create.Correlation
                    : record.Close.Correlation;
            var sourceNodeRid =
                record.Command == ServiceWireConstants.Command.UserSpotCreate
                    ? record.Create.SourceNodeRid
                    : record.Close.SourceNodeRid;
            var sourceNodeGeneration =
                record.Command == ServiceWireConstants.Command.UserSpotCreate
                    ? record.Create.SourceNodeGeneration
                    : record.Close.SourceNodeGeneration;
            var deadlineUnixMs =
                record.Command == ServiceWireConstants.Command.UserSpotCreate
                    ? record.Create.DeadlineUnixMs
                    : record.Close.DeadlineUnixMs;
            var targetNodeRid =
                record.Command == ServiceWireConstants.Command.UserSpotCreate
                    ? record.Create.Reservation.TargetNodeRid
                    : record.Close.Target.TargetNodeRid;
            var targetNodeGeneration =
                record.Command == ServiceWireConstants.Command.UserSpotCreate
                    ? record.Create.Reservation.TargetNodeGeneration
                    : record.Close.Target.TargetNodeGeneration;

            if (sourceNodeRid != sourceRid || sourceNodeGeneration != sourceGeneration)
            {
                SendUserSpotFailure(
                    sourceRid,
                    nativeReply,
                    correlation,
                    record.Command,
                    RequestResult.ProtocolError,
                    ServiceWireConstants.FrameworkErrorCode.RequestProtocolError
                );
                return;
            }
            if (targetNodeRid != _routingId || targetNodeGeneration != _lifecycleGeneration)
            {
                SendUserSpotFailure(
                    sourceRid,
                    nativeReply,
                    correlation,
                    record.Command,
                    RequestResult.Conflict,
                    ServiceWireConstants.FrameworkErrorCode.SpotGenerationStale
                );
                return;
            }
            var key = new RemoteUserSpotOperationKey(sourceRid, sourceNodeGeneration, operation);
            if (_remoteUserSpotOperations.TryGetValue(key, out var retained))
            {
                if (!SameUserSpotOperation(retained.Record, record))
                {
                    SendUserSpotFailure(
                        sourceRid,
                        nativeReply,
                        correlation,
                        record.Command,
                        RequestResult.ProtocolError,
                        ServiceWireConstants.FrameworkErrorCode.RequestProtocolError
                    );
                    return;
                }
                replyOwnershipTransferred = true;
                if (
                    !RunInboundOperation(() =>
                        ReplyUserSpotOperationAsync(
                            sourceNodeRid,
                            nativeReply,
                            ingressOwner,
                            correlation,
                            record.Command,
                            key,
                            retained
                        )
                    )
                )
                    ingressOwner.Dispose();
                return;
            }
            var localDeadline = RunOperation(() =>
                _deadlineClock.FromUnixTimeMilliseconds(checked((long)deadlineUnixMs))
            );
            if (localDeadline <= _deadlineClock.Elapsed)
            {
                SendUserSpotFailure(
                    sourceRid,
                    nativeReply,
                    correlation,
                    record.Command,
                    RequestResult.InternalError,
                    ServiceWireConstants.FrameworkErrorCode.WorkerTimedOut
                );
                return;
            }
            if (target is null)
            {
                SendUserSpotFailure(
                    sourceRid,
                    nativeReply,
                    correlation,
                    record.Command,
                    RequestResult.InternalError,
                    ServiceWireConstants.FrameworkErrorCode.RequestFailed
                );
                return;
            }

            RemoteUserSpotInvocation invocation;
            var candidate = new RemoteUserSpotInvocation(
                record,
                localDeadline,
                () => ExecuteUserSpotOperationAsync(target, record, localDeadline)
            );
            RegisterRemoteUserSpotOperation(key, candidate, out invocation);
            if (!ReferenceEquals(invocation, candidate))
            {
                if (!SameUserSpotOperation(invocation.Record, record))
                {
                    SendUserSpotFailure(
                        sourceRid,
                        nativeReply,
                        correlation,
                        record.Command,
                        RequestResult.ProtocolError,
                        ServiceWireConstants.FrameworkErrorCode.RequestProtocolError
                    );
                    return;
                }
            }

            replyOwnershipTransferred = true;
            if (
                !RunInboundOperation(() =>
                    ReplyUserSpotOperationAsync(
                        sourceNodeRid,
                        nativeReply,
                        ingressOwner,
                        correlation,
                        record.Command,
                        key,
                        invocation
                    )
                )
            )
                ingressOwner.Dispose();
        }
        finally
        {
            if (!replyOwnershipTransferred)
                ingressOwner.Dispose();
        }
    }

    private async Task<UserSpotOperationTerminal> ExecuteUserSpotOperationAsync(
        IUserSpotOperationTarget target,
        ZLinkServiceWireCodec.UserSpotOperationRecord record,
        TimeSpan localDeadline
    )
    {
        var remaining = (localDeadline - _deadlineClock.Elapsed).TotalMilliseconds;

        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(
            _stop?.Token ?? CancellationToken.None
        );
        deadline.CancelAfter(TimeSpan.FromMilliseconds(Math.Max(0, remaining)));
        try
        {
            var terminal =
                record.Command == ServiceWireConstants.Command.UserSpotCreate
                    ? await target.CreateAsync(record.Create, deadline.Token).ConfigureAwait(false)
                    : await target.CloseAsync(record.Close, deadline.Token).ConfigureAwait(false);
            return ValidateUserSpotTerminal(record, terminal);
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested)
        {
            return new UserSpotOperationTerminal(
                RequestResult.InternalError,
                ServiceWireConstants.FrameworkErrorCode.WorkerTimedOut
            );
        }
        catch (ZLinkFrameworkException exception)
        {
            return MapUserSpotException(exception);
        }
        catch
        {
            return new UserSpotOperationTerminal(
                RequestResult.InternalError,
                ServiceWireConstants.FrameworkErrorCode.RequestFailed
            );
        }
    }

    private static bool SameUserSpotOperation(
        ZLinkServiceWireCodec.UserSpotOperationRecord left,
        ZLinkServiceWireCodec.UserSpotOperationRecord right
    )
    {
        if (left.Command != right.Command)
            return false;
        return left.Command == ServiceWireConstants.Command.UserSpotCreate
            ? left.Create with { Correlation = 0 } == right.Create with { Correlation = 0 }
            : left.Close with { Correlation = 0 } == right.Close with { Correlation = 0 };
    }

    private static UserSpotOperationTerminal ValidateUserSpotTerminal(
        ZLinkServiceWireCodec.UserSpotOperationRecord operation,
        UserSpotOperationTerminal terminal
    )
    {
        if (terminal.Result != RequestResult.Ok)
        {
            if (
                terminal.Completion is not null
                || (
                    terminal.FailureCode == ServiceWireConstants.FrameworkErrorCode.None
                    && terminal.Result != RequestResult.Backpressured
                )
            )
                throw new InvalidOperationException(
                    "A failed User Spot operation requires one failure code (or the "
                        + "Backpressured admission terminal) and no success completion."
                );
            if (
                terminal.FailureCode
                    is ServiceWireConstants.FrameworkErrorCode.SpotGenerationStale
                        or ServiceWireConstants.FrameworkErrorCode.SpotMoving
                && terminal.Result != RequestResult.Conflict
            )
                throw new InvalidOperationException(
                    "Stale-generation and moving failures map to conflict."
                );
            return terminal;
        }
        if (terminal.FailureCode != ServiceWireConstants.FrameworkErrorCode.None)
            throw new InvalidOperationException(
                "A successful User Spot operation cannot carry a failure code."
            );

        if (operation.Command == ServiceWireConstants.Command.UserSpotCreate)
        {
            if (
                terminal.Completion is not UserSpotCreateCompletion create
                || create.SpotId != operation.Create.SpotId
                || create.ObjectGeneration != operation.Create.Reservation.ObjectGeneration
            )
                throw new InvalidOperationException(
                    "The User Spot create completion does not match its reservation."
                );
        }
        else if (terminal.Completion is not UserSpotCloseCompletion)
        {
            throw new InvalidOperationException("The User Spot close completion is missing.");
        }
        return terminal;
    }

    private async Task ReplyUserSpotOperationAsync(
        RoutingId sourceRid,
        ReplyOperation nativeReply,
        IDisposable ingressOwner,
        ulong correlation,
        ServiceWireConstants.Command command,
        RemoteUserSpotOperationKey key,
        RemoteUserSpotInvocation invocation
    )
    {
        try
        {
            var terminal = await invocation.Task.ConfigureAwait(false);
            var head =
                command == ServiceWireConstants.Command.UserSpotCreate
                    ? ZLinkServiceWireCodec.EncodeUserSpotCreateReply(
                        correlation,
                        terminal.Result,
                        terminal.FailureCode,
                        terminal.Completion as UserSpotCreateCompletion
                    )
                    : ZLinkServiceWireCodec.EncodeUserSpotCloseReply(
                        correlation,
                        terminal.Result,
                        terminal.FailureCode,
                        terminal.Completion as UserSpotCloseCompletion
                    );
            var replyParts = ReencodeActorCreateReply(
                terminal.ReplyParts,
                correlation,
                _flow?.CaptureEnabled ?? true
            );
            var wire = new List<ReadOnlyMemory<byte>>(replyParts.Count == 0 ? 1 : 2) { head };
            if (replyParts.Count != 0)
                wire.Add(ZLinkApplicationPayloadEnvelopeCodec.EncodeFrameworkMultipart(replyParts));
            if (SendNativeInfrastructureTerminal(sourceRid, nativeReply, wire) != SubmitResult.Ok)
                Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
            StartDetached(() => ExpireRemoteUserSpotOperationAsync(key, invocation));
        }
        finally
        {
            ingressOwner.Dispose();
        }
    }

    private static IReadOnlyList<ReadOnlyMemory<byte>> ReencodeActorCreateReply(
        IReadOnlyList<ReadOnlyMemory<byte>>? replyParts,
        ulong correlation,
        bool captureFlow
    )
    {
        if (replyParts is not { Count: > 0 })
            return Array.Empty<ReadOnlyMemory<byte>>();
        var messages = ZLinkRawRouterServicePort.CreateMessages(replyParts);
        try
        {
            ZLinkEnvelopeHeader header;
            try
            {
                // Spec 27 §4/§5: when tracing is on, the relay preserves the
                // origin's flow pair onto the re-encoded terminal reply; at
                // Off the decode strips it so no inbound flow is copied to
                // the next outbound message.
                header = ZLinkEnvelopeCodec.DecodeHeader(messages, captureFlow);
            }
            catch (ZLinkEnvelopeProtocolException)
            {
                // Raw terminal payloads carry no envelope header, so there is no
                // correlation to rewrite. They travel unchanged.
                return replyParts;
            }
            using var encodedHeader = ZLinkEnvelopeCodec.EncodeHeader(
                header with
                {
                    CorrelationId = correlation.ToString(
                        System.Globalization.CultureInfo.InvariantCulture
                    ),
                }
            );
            var result = new ReadOnlyMemory<byte>[replyParts.Count];
            result[0] = encodedHeader.AsReadOnlyMemory().ToArray();
            for (var i = 1; i < replyParts.Count; i++)
                result[i] = replyParts[i];
            return result;
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(messages);
        }
    }

    private async Task<bool> SendServiceTerminalAsync(
        RoutingId sourceRid,
        IReadOnlyList<ReadOnlyMemory<byte>> wire
    )
    {
        var stopToken = _stop?.Token ?? CancellationToken.None;
        var target = RunState(() =>
            _peersByRid.TryGetValue(sourceRid, out var peer) ? peer.PhysicalRoutingId : sourceRid
        );

        try
        {
            await SendRoutedAsync(target, wire, stopToken).ConfigureAwait(false);
            return true;
        }
        catch (OperationCanceledException) when (stopToken.IsCancellationRequested)
        {
            return false;
        }
        catch (ObjectDisposedException)
        {
            return false;
        }
        catch (ZlinkException exception)
        {
            var reporter = _logicalMulticastDispatchErrors;
            if (reporter is null)
                throw;
            reporter.ReportRuntimeTaskException(nameof(SendServiceTerminalAsync), exception);
            return false;
        }
    }

    private async Task ExpireRemoteUserSpotOperationAsync(
        RemoteUserSpotOperationKey key,
        RemoteUserSpotInvocation invocation
    )
    {
        try
        {
            var retentionDeadline = invocation.Deadline + _remoteUserSpotTerminalRetention;
            await DelayUntilRemoteOperationExpiryAsync(
                    retentionDeadline,
                    _stop?.Token ?? CancellationToken.None
                )
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            return;
        }
        RunRemoteUserSpotState(() =>
            _remoteUserSpotOperations.TryRemove(
                new KeyValuePair<RemoteUserSpotOperationKey, RemoteUserSpotInvocation>(
                    key,
                    invocation
                )
            )
        );
    }

    private void SendUserSpotFailure(
        RoutingId sourceRid,
        ReplyOperation nativeReply,
        ulong correlation,
        ServiceWireConstants.Command command,
        RequestResult result,
        ServiceWireConstants.FrameworkErrorCode failureCode
    )
    {
        var head =
            command == ServiceWireConstants.Command.UserSpotCreate
                ? ZLinkServiceWireCodec.EncodeUserSpotCreateReply(
                    correlation,
                    result,
                    failureCode,
                    null
                )
                : ZLinkServiceWireCodec.EncodeUserSpotCloseReply(
                    correlation,
                    result,
                    failureCode,
                    null
                );
        if (SendNativeInfrastructureTerminal(sourceRid, nativeReply, [head]) != SubmitResult.Ok)
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
    }

    private static UserSpotOperationTerminal MapUserSpotException(ZLinkFrameworkException exception)
    {
        var terminal = ZLinkRequestFailureMapper.TargetFailureReply(exception);
        return new UserSpotOperationTerminal(terminal.Result, terminal.FailureCode);
    }

    private void ProcessActorCreateOperation(
        RoutingId sourceRid,
        ulong sourceGeneration,
        ReplyOperation nativeReply,
        IDisposable ingressOwner,
        ZLinkServiceWireCodec.ActorCreateOperationRecord record
    )
    {
        var replyOwnershipTransferred = false;
        try
        {
            var target = RunState(() => _actorCreateOperationTarget);

            var operation = record.Operation;
            if (
                operation.SourceNodeRid != sourceRid
                || operation.SourceNodeGeneration != sourceGeneration
            )
            {
                SendActorCreateFailure(
                    sourceRid,
                    nativeReply,
                    operation.Correlation,
                    RequestResult.ProtocolError,
                    ServiceWireConstants.FrameworkErrorCode.RequestProtocolError
                );
                return;
            }
            if (
                operation.Reservation.TargetNodeRid != _routingId
                || operation.Reservation.TargetNodeGeneration != _lifecycleGeneration
            )
            {
                SendActorCreateFailure(
                    sourceRid,
                    nativeReply,
                    operation.Correlation,
                    RequestResult.Conflict,
                    ServiceWireConstants.FrameworkErrorCode.ActorLocationStale
                );
                return;
            }

            var key = new RemoteActorCreateOperationKey(
                sourceRid,
                operation.SourceNodeGeneration,
                operation.OperationId
            );
            if (_remoteActorCreateOperations.TryGetValue(key, out var retained))
            {
                if (!SameActorCreateOperation(retained.Record, record))
                {
                    SendActorCreateFailure(
                        sourceRid,
                        nativeReply,
                        operation.Correlation,
                        RequestResult.ProtocolError,
                        ServiceWireConstants.FrameworkErrorCode.RequestProtocolError
                    );
                    return;
                }
                replyOwnershipTransferred = true;
                if (
                    !RunInboundOperation(() =>
                        ReplyActorCreateOperationAsync(
                            operation.SourceNodeRid,
                            nativeReply,
                            ingressOwner,
                            operation.Correlation,
                            key,
                            retained
                        )
                    )
                )
                    ingressOwner.Dispose();
                return;
            }
            var localDeadline = RunOperation(() =>
                _deadlineClock.FromUnixTimeMilliseconds(checked((long)operation.DeadlineUnixMs))
            );
            if (localDeadline <= _deadlineClock.Elapsed)
            {
                SendActorCreateFailure(
                    sourceRid,
                    nativeReply,
                    operation.Correlation,
                    RequestResult.InternalError,
                    ServiceWireConstants.FrameworkErrorCode.WorkerTimedOut
                );
                return;
            }
            if (target is null)
            {
                SendActorCreateFailure(
                    sourceRid,
                    nativeReply,
                    operation.Correlation,
                    RequestResult.InternalError,
                    ServiceWireConstants.FrameworkErrorCode.RequestFailed
                );
                return;
            }

            RemoteActorCreateInvocation invocation;
            var candidate = new RemoteActorCreateInvocation(
                record,
                localDeadline,
                () => ExecuteActorCreateOperationAsync(target, operation, localDeadline)
            );
            RegisterRemoteActorCreateOperation(key, candidate, out invocation);
            if (
                !ReferenceEquals(invocation, candidate)
                && !SameActorCreateOperation(invocation.Record, record)
            )
            {
                SendActorCreateFailure(
                    sourceRid,
                    nativeReply,
                    operation.Correlation,
                    RequestResult.ProtocolError,
                    ServiceWireConstants.FrameworkErrorCode.RequestProtocolError
                );
                return;
            }

            replyOwnershipTransferred = true;
            if (
                !RunInboundOperation(() =>
                    ReplyActorCreateOperationAsync(
                        operation.SourceNodeRid,
                        nativeReply,
                        ingressOwner,
                        operation.Correlation,
                        key,
                        invocation
                    )
                )
            )
                ingressOwner.Dispose();
        }
        finally
        {
            if (!replyOwnershipTransferred)
                ingressOwner.Dispose();
        }
    }

    private void ProcessActorDestroyOperation(
        RoutingId sourceRid,
        ZLinkServiceWireCodec.ActorDestroyOperationRecord record,
        Received received
    )
    {
        if (received.Parts.Count != 1 || received.MessageType == ReceivedMessageType.Request)
        {
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
            return;
        }

        var operation = record.Operation;
        if (
            operation.TargetNodeRid != _routingId
            || operation.TargetNodeGeneration != _lifecycleGeneration
            || RunState(() => _actorDestroyOperationTarget) is not { } target
        )
            return;

        RunInboundOperation(async () =>
        {
            var stop = _stop?.Token ?? CancellationToken.None;
            try
            {
                await target.DestroyAsync(operation, stop).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested)
            {
                // Node shutdown canceled the inbound operation.
            }
            catch (Exception failure) when (_logicalMulticastDispatchErrors is { } reporter)
            {
                reporter.ReportRuntimeTaskException(nameof(ProcessActorDestroyOperation), failure);
            }
        });
    }

    private async Task<ActorCreateOperationTerminal> ExecuteActorCreateOperationAsync(
        IActorCreateOperationTarget target,
        ActorCreateOperation operation,
        TimeSpan localDeadline
    )
    {
        var remaining = (localDeadline - _deadlineClock.Elapsed).TotalMilliseconds;

        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(
            _stop?.Token ?? CancellationToken.None
        );
        deadline.CancelAfter(TimeSpan.FromMilliseconds(Math.Max(0, remaining)));
        try
        {
            var terminal = await target
                .CreateAsync(operation, deadline.Token)
                .ConfigureAwait(false);
            return ValidateActorCreateTerminal(operation, terminal);
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested)
        {
            return new ActorCreateOperationTerminal(
                RequestResult.InternalError,
                ServiceWireConstants.FrameworkErrorCode.WorkerTimedOut
            );
        }
        catch (ZLinkFrameworkException exception)
        {
            return MapActorCreateException(exception);
        }
        catch
        {
            return new ActorCreateOperationTerminal(
                RequestResult.InternalError,
                ServiceWireConstants.FrameworkErrorCode.ActorCreateFailed
            );
        }
    }

    private static bool SameActorCreateOperation(
        ZLinkServiceWireCodec.ActorCreateOperationRecord left,
        ZLinkServiceWireCodec.ActorCreateOperationRecord right
    ) => left.Operation with { Correlation = 0 } == right.Operation with { Correlation = 0 };

    private ActorCreateOperationTerminal ValidateActorCreateTerminal(
        ActorCreateOperation operation,
        ActorCreateOperationTerminal terminal
    )
    {
        if (terminal.Result != RequestResult.Ok)
        {
            if (
                terminal.Completion is not null
                || (
                    terminal.FailureCode == ServiceWireConstants.FrameworkErrorCode.None
                    && terminal.Result != RequestResult.Backpressured
                )
            )
                throw new InvalidOperationException(
                    "A failed Actor create operation requires one failure code (or the "
                        + "Backpressured admission terminal) and no success completion."
                );
            return terminal;
        }
        if (
            terminal.FailureCode != ServiceWireConstants.FrameworkErrorCode.None
            || terminal.Completion is not { } completion
        )
            throw new InvalidOperationException(
                "A successful Actor create operation requires one completion and no failure code."
            );

        if (completion.Result is ActorCreateResult.Existing or ActorCreateResult.Created)
        {
            if (
                completion.Actor.ActorId != operation.ActorId
                || completion.Actor.ObjectGeneration != operation.Reservation.ObjectGeneration
                || !string.Equals(completion.Actor.MeshName, _meshName, StringComparison.Ordinal)
                || completion.Actor.NodeRid != operation.Reservation.TargetNodeRid
            )
                throw new InvalidOperationException(
                    "The Actor create completion does not match its reservation."
                );
        }
        else if (
            !string.IsNullOrEmpty(completion.Actor.ActorId)
            || completion.Actor.ObjectGeneration != 0
            || !string.IsNullOrEmpty(completion.Actor.MeshName)
            || !completion.Actor.NodeRid.IsEmpty
        )
        {
            throw new InvalidOperationException(
                "A rejected Actor create completion cannot select an Actor."
            );
        }
        return terminal;
    }

    private async Task ReplyActorCreateOperationAsync(
        RoutingId sourceRid,
        ReplyOperation nativeReply,
        IDisposable ingressOwner,
        ulong correlation,
        RemoteActorCreateOperationKey key,
        RemoteActorCreateInvocation invocation
    )
    {
        try
        {
            var terminal = await invocation.Task.ConfigureAwait(false);
            var head = ZLinkServiceWireCodec.EncodeActorCreateReply(
                correlation,
                terminal.Result,
                terminal.FailureCode,
                terminal.Completion
            );
            var replyParts = terminal.ReplyParts ?? Array.Empty<ReadOnlyMemory<byte>>();
            var wire = new List<ReadOnlyMemory<byte>>(replyParts.Count == 0 ? 1 : 2) { head };
            if (replyParts.Count != 0)
                wire.Add(ZLinkApplicationPayloadEnvelopeCodec.EncodeFrameworkMultipart(replyParts));
            if (SendNativeInfrastructureTerminal(sourceRid, nativeReply, wire) != SubmitResult.Ok)
                Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
            StartDetached(() => ExpireRemoteActorCreateOperationAsync(key, invocation));
        }
        finally
        {
            ingressOwner.Dispose();
        }
    }

    private async Task ExpireRemoteActorCreateOperationAsync(
        RemoteActorCreateOperationKey key,
        RemoteActorCreateInvocation invocation
    )
    {
        try
        {
            var retentionDeadline = invocation.Deadline + _remoteUserSpotTerminalRetention;
            await DelayUntilRemoteOperationExpiryAsync(
                    retentionDeadline,
                    _stop?.Token ?? CancellationToken.None
                )
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            return;
        }
        RunRemoteActorCreateState(() =>
            _remoteActorCreateOperations.TryRemove(
                new KeyValuePair<RemoteActorCreateOperationKey, RemoteActorCreateInvocation>(
                    key,
                    invocation
                )
            )
        );
    }

    private async Task DelayUntilRemoteOperationExpiryAsync(
        TimeSpan retentionDeadline,
        CancellationToken cancellationToken
    )
    {
        while (true)
        {
            var now = _deadlineClock.Elapsed;
            if (now >= retentionDeadline)
                return;

            var remaining = (retentionDeadline - now).TotalMilliseconds;
            await Task.Delay(
                    TimeSpan.FromMilliseconds(Math.Min(remaining, int.MaxValue)),
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
    }

    private void SendActorCreateFailure(
        RoutingId sourceRid,
        ReplyOperation nativeReply,
        ulong correlation,
        RequestResult result,
        ServiceWireConstants.FrameworkErrorCode failureCode
    )
    {
        var head = ZLinkServiceWireCodec.EncodeActorCreateReply(
            correlation,
            result,
            failureCode,
            null
        );
        if (SendNativeInfrastructureTerminal(sourceRid, nativeReply, [head]) != SubmitResult.Ok)
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
    }

    private static ActorCreateOperationTerminal MapActorCreateException(
        ZLinkFrameworkException exception
    )
    {
        var terminal = ZLinkRequestFailureMapper.TargetFailureReply(exception);
        return new ActorCreateOperationTerminal(terminal.Result, terminal.FailureCode);
    }

    internal void ProcessAdmission(
        RoutingId sourceRid,
        ulong routeGeneration,
        ServiceWireConstants.Command command,
        ZLinkServiceWireCodec.AdmissionRecord admission,
        SendOperation? admissionResponse
    ) =>
        RunState(() =>
            ProcessAdmissionCore(sourceRid, routeGeneration, command, admission, admissionResponse)
        );

    internal void ProcessAdmissionCore(
        RoutingId sourceRid,
        ulong routeGeneration,
        ServiceWireConstants.Command command,
        ZLinkServiceWireCodec.AdmissionRecord admission,
        SendOperation? admissionResponse
    )
    {
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"mesh_peer_admission_received local={_routingId} peer={sourceRid} command={command} endpoint={admission.AdvertisedEndpoint} lifecycle={admission.LifecycleGeneration} revision={admission.DescriptorRevision}"
        );
        if (command == ServiceWireConstants.Command.Hello && _peerAdmissionSealed?.Invoke() == true)
            return;
        if (!string.Equals(admission.MeshName, _meshName, StringComparison.Ordinal))
        {
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"mesh_peer_admission_rejected local={_routingId} peer={sourceRid} reason=mesh_mismatch expected={_meshName} actual={admission.MeshName}"
            );
            Publish(MeshMonitorEventKind.PeerRejected, peerRid: sourceRid);
            return;
        }

        Peer peer;
        ZLinkServiceAdmissionDecision decision;
        var admissionCompleted = false;
        {
            // A RID has one logical peer object. The record names it by RID,
            // or an intent without a RID by the endpoint it advertises.
            var matchedIntent = _peersByIntent
                .Values.Where(intent =>
                    string.Equals(
                        intent.Endpoint,
                        admission.AdvertisedEndpoint,
                        StringComparison.Ordinal
                    ) && (intent.ExpectedRid == sourceRid || intent.ExpectedRid is null)
                )
                .OrderByDescending(intent =>
                    ZLinkServiceAdmissionGuard.MatchesExpectedTransportRoute(
                        intent.Endpoint,
                        intent.ExpectedSecurityIdentity,
                        ZLinkServiceSecurityIdentity.Plaintext,
                        0,
                        admission
                    )
                )
                .FirstOrDefault();
            _peersByRid.TryGetValue(sourceRid, out var matchedPeer);
            if (
                matchedPeer is null
                && matchedIntent is null
                && command != ServiceWireConstants.Command.Hello
            )
            {
                // An Admit/Update arriving after its intent was removed is a
                // stale transport message. It must not create a new inbound
                // peer, otherwise a retired connection can re-enter the
                // public mesh status during a same-endpoint handover.
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"mesh_peer_admission_rejected local={_routingId} peer={sourceRid} reason=stale_{command.ToString().ToLowerInvariant()} endpoint={admission.AdvertisedEndpoint}"
                );
                Publish(MeshMonitorEventKind.PeerRejected, peerRid: sourceRid);
                return;
            }

            peer = matchedPeer ?? new Peer(checked(++_nextIntent));
            var hasExpectedRoute = _peerExpectations.TryGetValue(sourceRid, out var expectedRoute);
            if (
                !ZLinkServiceAdmissionGuard.MatchesExpectedTransportRoute(
                    hasExpectedRoute
                        ? expectedRoute.Endpoint
                        : matchedIntent?.Endpoint
                            ?? peer.Admission?.AdvertisedEndpoint
                            ?? admission.AdvertisedEndpoint,
                    hasExpectedRoute
                        ? expectedRoute.SecurityIdentity
                        : matchedIntent?.ExpectedSecurityIdentity
                            ?? ZLinkServiceSecurityIdentity.Plaintext,
                    // MeshNode currently uses the plaintext ROUTER transport;
                    // the binding exposes no authenticated TLS peer identity
                    // for this socket, so a non-plaintext expectation cannot
                    // be admitted by trusting the descriptor field.
                    ZLinkServiceSecurityIdentity.Plaintext,
                    hasExpectedRoute ? expectedRoute.LifecycleGeneration : 0,
                    admission
                )
            )
            {
                RejectPeerAdmissionUnderLock(peer);
                if (_logger is not null)
                    _telemetrySubmission.LogDiagnostic(
                        _logger,
                        LogLevel.Warning,
                        null,
                        "Mesh peer admission rejected: reason={Reason} local={LocalRid} peer={PeerRid} intent_endpoint={IntentEndpoint} advertised_endpoint={AdvertisedEndpoint}",
                        "route_mismatch",
                        _routingId,
                        sourceRid,
                        hasExpectedRoute
                            ? expectedRoute.Endpoint
                            : matchedIntent?.Endpoint
                                ?? peer.Admission?.AdvertisedEndpoint
                                ?? admission.AdvertisedEndpoint,
                        admission.AdvertisedEndpoint
                    );
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"mesh_peer_admission_rejected local={_routingId} peer={sourceRid} reason=route_mismatch expected_endpoint={(hasExpectedRoute ? expectedRoute.Endpoint : matchedIntent?.Endpoint ?? peer.Admission?.AdvertisedEndpoint ?? admission.AdvertisedEndpoint)} actual_endpoint={admission.AdvertisedEndpoint} expected_lifecycle={(hasExpectedRoute ? expectedRoute.LifecycleGeneration : 0)} actual_lifecycle={admission.LifecycleGeneration}"
                );
                Publish(MeshMonitorEventKind.PeerRejected, peerRid: sourceRid);
                return;
            }
            // The handshake belongs to the Core route that delivered this
            // record (Core ROUTER §10.1); its generation is the epoch of the
            // admission and of every control sent for it.
            if (
                matchedIntent is { ExpectedRid: null } unknownRidIntent
                && !unknownRidIntent.ResolvedRid.IsEmpty
                && unknownRidIntent.ResolvedRid != sourceRid
                && _peersByRid.TryGetValue(unknownRidIntent.ResolvedRid, out var previousPeer)
                && previousPeer.RouteGeneration == 0
            )
            {
                _endedAdmissions.Remove(previousPeer.RoutingId);
                RetireSourceMembershipNotices(
                    previousPeer.RoutingId,
                    previousPeer.LifecycleGeneration
                );
                RemovePeer(previousPeer);
            }
            peer.RouteGeneration = routeGeneration;
            if (matchedIntent is not null)
            {
                matchedIntent.ResolvedRid = sourceRid;
                matchedIntent.LastChangedMs = checked((ulong)Environment.TickCount64);
            }
            if (
                ZLinkRouteMeshConnectionPolicy.IsNotRequired(
                    _objectRole,
                    _channels.Count != 0,
                    (ZLinkMeshNodeObjectRole)admission.ObjectRole,
                    admission.Channels.Count != 0
                )
            )
            {
                var publishNotRequired = peer.State != MeshPeerState.NotRequired;
                _endedAdmissions.Remove(sourceRid);
                peer.RoutingId = sourceRid;
                peer.PhysicalRoutingId = sourceRid;
                peer.LifecycleGeneration = admission.LifecycleGeneration;
                peer.DescriptorRevision = admission.DescriptorRevision;
                peer.Admission = admission;
                if (command == ServiceWireConstants.Command.Admit)
                    RetireHelloSubmissions(sourceRid, routeGeneration);
                peer.Admitted = false;
                peer.Liveness = null;
                peer.State = MeshPeerState.NotRequired;
                peer.LastChangedMs = checked((ulong)Environment.TickCount64);
                _peersByRid[sourceRid] = peer;
                if (command == ServiceWireConstants.Command.Hello)
                    SubmitAdmissionResponseUnderLock(peer, admissionResponse);
                if (
                    command == ServiceWireConstants.Command.Admit
                    && matchedIntent is not null
                    && _socket is not null
                )
                    try
                    {
                        lock (_socketGate)
                            _socket.Disconnect(matchedIntent.Endpoint);
                    }
                    catch (ZlinkException) { }
                if (publishNotRequired)
                {
                    RebuildChannelSelectionPlansUnderLock();
                    Publish(MeshMonitorEventKind.PeerNotRequired, peerRid: sourceRid);
                }
                else
                    _channelSelection.PrepareRouterTargets(_peersByRid);
                return;
            }

            decision = ZLinkServiceAdmissionGuard.Evaluate(peer.Admission, command, admission);
            if (decision == ZLinkServiceAdmissionDecision.Reject)
            {
                RejectPeerAdmissionUnderLock(peer);
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"mesh_peer_admission_rejected local={_routingId} peer={sourceRid} reason=guard decision={decision} command={command}"
                );
                Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
                Publish(MeshMonitorEventKind.PeerRejected, peerRid: sourceRid);
                return;
            }
            // Repeated descriptors preserve their connection and liveness
            // epoch (service-wire §5). An idempotent Admit can finish a pending
            // handshake; an idempotent Hello still needs its Admit accepted.
            if (decision == ZLinkServiceAdmissionDecision.Accept)
            {
                DiscardEndedAdmissionFromPreviousLifecycle(
                    sourceRid,
                    admission.LifecycleGeneration
                );
                if (
                    peer.Admission is { } previousAdmission
                    && previousAdmission.LifecycleGeneration != admission.LifecycleGeneration
                )
                {
                    // A new lifecycle restarts liveness when admission
                    // completes. The connection epoch stays the Core route
                    // generation; only a new selected route changes it.
                    RetireSourceMembershipNotices(sourceRid, previousAdmission.LifecycleGeneration);
                    peer.Liveness = null;
                }
                // Descriptor updates preserve the current liveness epoch.
                peer.RoutingId = sourceRid;
                peer.PhysicalRoutingId = sourceRid;
                peer.LifecycleGeneration = admission.LifecycleGeneration;
                peer.DescriptorRevision = admission.DescriptorRevision;
                peer.Channels = admission.Channels;
                peer.Admission = admission;
                peer.LastChangedMs = checked((ulong)Environment.TickCount64);
                _peersByRid[sourceRid] = peer;
            }
            // Local admission permits ingress (Mesh Node §7). Remote ADMIT
            // makes this selected route ready for senders (Transport Liveness §5).
            if (
                command == ServiceWireConstants.Command.Admit
                || peer.Admitted
                    && command
                        is ServiceWireConstants.Command.Hello
                            or ServiceWireConstants.Command.Update
            )
            {
                if (decision == ZLinkServiceAdmissionDecision.Accept || !peer.Admitted)
                    CompletePeerAdmissionUnderLock(peer);
            }
            else if (!peer.Admitted)
            {
                peer.State = MeshPeerState.Connecting;
                // Expiring a pending replacement also retires the admission retained for its RID.
                if (peer.Liveness is null && _endedAdmissions.ContainsKey(sourceRid))
                    peer.Liveness = new ZLinkServiceLiveness(Stopwatch.GetTimestamp());
                RebuildChannelSelectionPlansUnderLock();
            }
            admissionCompleted = peer.Admitted;
        }

        if (command == ServiceWireConstants.Command.Hello)
            SubmitAdmissionResponseUnderLock(peer, admissionResponse);
        if (admissionCompleted && command == ServiceWireConstants.Command.Admit)
        {
            var helloRevision = RunInboundOperationState(() =>
                _controlSends.TryGetValue(
                    new ControlSendKey(
                        peer.PhysicalRoutingId,
                        peer.RouteGeneration,
                        ServiceWireConstants.Command.Hello
                    ),
                    out var hello
                )
                    ? AdmissionDescriptor(hello).DescriptorRevision
                    : 0
            );
            RetireHelloSubmissions(peer.PhysicalRoutingId, peer.RouteGeneration);
            if (helloRevision != 0 && _descriptorRevision > helloRevision)
                SendAdmissionCore(peer, ServiceWireConstants.Command.Update);
        }
        if (admissionCompleted)
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"mesh_peer_admission_accepted local={_routingId} peer={sourceRid} command={command} endpoint={admission.AdvertisedEndpoint} lifecycle={admission.LifecycleGeneration} revision={admission.DescriptorRevision}"
            );
    }

    private void RejectPeerAdmissionUnderLock(Peer peer)
    {
        peer.State = MeshPeerState.Error;
        peer.Admitted = false;
        // Retain the descriptor revision fence on a protocol rejection. Only
        // termination of the physical epoch permits a fresh descriptor.
        peer.Liveness = null;
        if (
            _peersByRid.TryGetValue(peer.RoutingId, out var current)
            && ReferenceEquals(current, peer)
        )
            _peersByRid.Remove(peer.RoutingId);
        RebuildChannelSelectionPlansUnderLock();
    }

    private void CompletePeerAdmissionUnderLock(Peer peer)
    {
        // A draining descriptor remains admitted but is excluded from route
        // selection.
        peer.State = peer.Admission is { RuntimeState: 2 }
            ? MeshPeerState.Draining
            : MeshPeerState.Admitted;
        _endedAdmissions.Remove(peer.RoutingId);
        // Admission enables probes; descriptor updates retain that liveness epoch.
        var startLiveness = !peer.Admitted || peer.Liveness is null;
        peer.Admitted = true;
        if (startLiveness)
        {
            peer.Liveness = new ZLinkServiceLiveness(Stopwatch.GetTimestamp());
            SignalReceiveOwner();
        }
        peer.LastChangedMs = checked((ulong)Environment.TickCount64);
        TryTransitionStateUnderLock(MeshNodeState.Ready);
        RebuildChannelSelectionPlansUnderLock();
        Publish(MeshMonitorEventKind.PeerAdmitted, peerRid: peer.RoutingId);
        Publish(MeshMonitorEventKind.StateChanged);
    }

    // The node lane owns every state transition. Stopped is terminal; peer
    // traffic cannot undo Draining (host relocation §14). Receive failures
    // and terminal close retain their existing transitions out of Draining.
    private bool TryTransitionStateUnderLock(MeshNodeState next)
    {
        if (
            _state == MeshNodeState.Stopped
            || _state == MeshNodeState.Draining
                && next is not (MeshNodeState.Error or MeshNodeState.Stopped)
        )
            return false;
        _state = next;
        return true;
    }

    private void SetPeerLossStateUnderLock() =>
        TryTransitionStateUnderLock(
            _peersByRid.Values.Any(static peer => peer.Admitted)
                ? MeshNodeState.PartialReady
                : MeshNodeState.Started
        );

    private void ProcessLiveness(
        RoutingId sourceRid,
        ReplyToken? replyToken,
        ZLinkServiceWireCodec.LivenessRecord record
    )
    {
        if (record.Command == ServiceWireConstants.Command.LivenessProbe)
        {
            var (peer, routeGeneration) = RunState(() =>
                _peersByRid.TryGetValue(sourceRid, out var current)
                    ? (current, current.RouteGeneration)
                    : ((Peer?)null, 0UL)
            );
            if (peer is null)
            {
                Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
                return;
            }
            var acknowledgement = ZLinkServiceWireCodec.EncodeLiveness(
                ServiceWireConstants.Command.LivenessAck,
                record.ProbeId
            );
            if (replyToken is { } token)
                SendInfrastructureReply(sourceRid, token, acknowledgement);
            else
                SendControl(
                    peer.PhysicalRoutingId,
                    routeGeneration,
                    ServiceWireConstants.Command.LivenessAck,
                    acknowledgement
                );
            return;
        }

        RunState(() =>
        {
            if (_peersByRid.TryGetValue(sourceRid, out var peer) && peer.Admitted)
                _ = peer.Liveness?.Acknowledge(record.ProbeId, Stopwatch.GetTimestamp()) == true;
        });
    }

    private bool SendInfrastructureReply(RoutingId target, ReplyToken replyToken, byte[] head)
    {
        Message? message = null;
        try
        {
            message = Message.From(head);
            lock (_socketGate)
            {
                var socket = _socket;
                if (socket is null || _activeSocketGeneration != _lifecycleGeneration)
                    return false;
                socket.Reply(target, replyToken).Message(message).Submit();
            }
            return true;
        }
        catch (ZlinkException)
        {
            return false;
        }
        finally
        {
            message?.Dispose();
        }
    }

    internal TimeSpan ProcessInfrastructure(long now) =>
        AwaitStateLane(ProcessInfrastructureAsync(now));

    internal async ValueTask<TimeSpan> ProcessInfrastructureAsync(long now)
    {
        async ValueTask<(ControlSendKey Key, byte[] Head)[]> CollectDueHelloRetries()
        {
            var activity = Volatile.Read(ref _admissionActivityTicks);
            if (
                activity == NoAdmissionActivityTicks
                || _deadlineClock.Elapsed.Ticks - activity
                    < ZLinkServiceLiveness.ProbeInterval.Ticks
            )
                return [];
            return await _inboundOperationLane
                .RunAsync(() =>
                {
                    // Admission or another management turn may have changed activity.
                    var activity = _admissionActivityTicks;
                    var elapsed = _deadlineClock.Elapsed.Ticks;
                    if (
                        activity == NoAdmissionActivityTicks
                        || elapsed - activity < ZLinkServiceLiveness.ProbeInterval.Ticks
                    )
                        return Array.Empty<(ControlSendKey Key, byte[] Head)>();
                    Volatile.Write(ref _admissionActivityTicks, elapsed);
                    return _controlSends
                        .Where(entry =>
                            entry.Key.Command == ServiceWireConstants.Command.Hello
                            && entry.Value.Pending is not null
                        )
                        .Select(entry => (entry.Key, entry.Value.Pending!))
                        .ToArray();
                })
                .ConfigureAwait(false);
        }
        var retries = await CollectDueHelloRetries().ConfigureAwait(false);
        // Spec 08 §4.2: the management work of a receive rotation reads the
        // node state in one node turn — the routes that still need a Hello and
        // the liveness activity of every admitted peer.
        var (helloRoutes, activities, nextLiveness, failure) = await _lane
            .RunAsync(
                static state => state.Node.CollectInfrastructureUnderLock(state.Now),
                (Node: this, Now: now)
            )
            .ConfigureAwait(false);
        if (
            (retries.Length != 0 || helloRoutes is { Count: > 0 })
            && _peerAdmissionSealed?.Invoke() != true
        )
        {
            foreach (var (key, head) in retries)
                SendControl(key.Target, key.RouteGeneration, key.Command, head);

            foreach (var (target, generation) in helloRoutes ?? [])
                SendControl(target, generation, ServiceWireConstants.Command.Hello, null);
        }

        if (activities is not null)
            foreach (var activity in activities)
            {
                if (activity.Closed is { } closedRid)
                    Publish(MeshMonitorEventKind.PeerClosed, peerRid: closedRid);
                if (activity.ProbeId != 0)
                {
                    SendControl(
                        activity.Target,
                        activity.Generation,
                        ServiceWireConstants.Command.LivenessProbe,
                        ZLinkServiceWireCodec.EncodeLiveness(
                            ServiceWireConstants.Command.LivenessProbe,
                            activity.ProbeId
                        )
                    );
                }
            }
        if (failure is not null)
        {
            var reporter = _logicalMulticastDispatchErrors;
            if (reporter is null)
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure).Throw();
            reporter.ReportRuntimeTaskException(nameof(ProcessInfrastructure), failure);
        }
        return nextLiveness == Timeout.InfiniteTimeSpan
            ? TimeSpan.MaxValue
            : Stopwatch.GetElapsedTime(0, now) + nextLiveness;
    }

    private (
        List<(RoutingId Target, ulong Generation)>? HelloRoutes,
        List<(RoutingId? Closed, RoutingId Target, ulong Generation, ulong ProbeId)>? Activities,
        TimeSpan NextLiveness,
        Exception? Failure
    ) CollectInfrastructureUnderLock(long now)
    {
        List<(RoutingId Target, ulong Generation)>? helloRoutes = null;
        foreach (var target in _selectedRoutes.RoutingIds)
        {
            var generation = _selectedRoutes.GenerationOf(target);
            if (NeedsHelloUnderLock(target, generation))
                (helloRoutes ??= []).Add((target, generation));
        }

        List<(RoutingId? Closed, RoutingId Target, ulong Generation, ulong ProbeId)>? activities =
            null;
        List<Peer>? expired = null;
        ZLinkFailureCollector? failures = null;
        var nextLiveness = Timeout.InfiniteTimeSpan;
        foreach (var peer in _peersByRid.Values)
        {
            if (peer.Liveness is not { } liveness)
                continue;
            if (liveness.IsExpired(now))
                (expired ??= []).Add(peer);
            else
            {
                if (peer.Admitted && liveness.TryGetProbe(now, out var probeId))
                    (activities ??= []).Add(
                        (null, peer.PhysicalRoutingId, peer.RouteGeneration, probeId)
                    );
                var remaining = peer.Admitted
                    ? liveness.TimeUntilNextActivity(now)
                    : Stopwatch.GetElapsedTime(now, liveness.DeadlineTimestamp);
                if (nextLiveness == Timeout.InfiniteTimeSpan || remaining < nextLiveness)
                    nextLiveness = remaining;
            }
        }
        if (expired is not null)
            foreach (var peer in expired)
            {
                if (
                    !_peersByRid.TryGetValue(peer.RoutingId, out var current)
                    || !ReferenceEquals(current, peer)
                )
                    continue;
                var physicalRid = peer.PhysicalRoutingId;
                var closed = EndRouteAdmissionUnderLock(
                    new RouterRoute(peer.RoutingId, peer.RouteGeneration),
                    retainAdmission: false
                );
                (failures ??= new()).Capture(() => DisconnectTransport(peer, physicalRid));
                (activities ??= []).Add((closed, default, 0, 0));
            }
        return (helloRoutes, activities, nextLiveness, failures?.BuildException());
    }

    private bool NeedsHelloUnderLock(RoutingId target, ulong routeGeneration)
    {
        if (routeGeneration == 0 || _selectedRoutes.GenerationOf(target) != routeGeneration)
            return false;
        if (
            _peersByRid.TryGetValue(target, out var peer)
            && peer.RouteGeneration == routeGeneration
        )
            return !peer.Admitted && peer.State != MeshPeerState.NotRequired;
        return _peersByIntent.Values.Any(intent => IsHelloOwnedByIntentUnderLock(intent, target));
    }

    // Monitor events are transport observations, not the selected route
    // (Core ROUTER §10.1). They remain diagnostics only.
    private void OnSocketMonitorEvent(MonitorEvent value) =>
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"mesh_transport_event local={_routingId} event={value.Event} peer={ZLinkFrameworkDebugLog.OrAbsent(value.RoutingId)} remote={value.RemoteAddr} connection={value.ConnectionId}"
        );

    private void DrainSocketMonitorEvents()
    {
        var monitor = _socketMonitor;
        if (monitor is null)
            return;

        for (var index = 0; index < ReceiveBatchSize; index++)
        {
            var value = monitor.Recv(RecvFlags.DontWait);
            if (value is null)
                return;
            OnSocketMonitorEvent(value);
        }
    }

    // Reads Core's selected-route snapshot and ends the logical admission of
    // every RID whose observed route disappeared or was replaced. Only the
    // receive loop calls this, so the socket has one route observer.
    private void ObserveSelectedRoutes()
    {
        var socket = _socket;
        if (socket is null)
            return;
        ApplySelectedRoutes(socket.RoutesSnapshot());
    }

    internal void ApplySelectedRoutes(IReadOnlyList<RouterRoute> routes)
    {
        var closed = RunState(() =>
        {
            var closedRids = new List<RoutingId>();
            foreach (var ended in _selectedRoutes.Apply(routes))
                if (EndRouteAdmissionUnderLock(ended) is { } peerRid)
                    closedRids.Add(peerRid);
            SignalChannelSelectionChangedUnderLock();
            return closedRids;
        });
        foreach (var peerRid in closed)
            Publish(MeshMonitorEventKind.PeerClosed, peerRid: peerRid);
    }

    private void ObserveConnectionAttempts()
    {
        var attempts = _socket!.ConnectionAttemptsSnapshot();
        RunState(() =>
        {
            _connectionAttempts = attempts;
            SignalChannelSelectionChangedUnderLock();
        });
    }

    internal ZLinkPeerRouteObservation ObservePeerRoute(
        RoutingId target,
        ulong lifecycleGeneration = 0
    ) => RunState(() => ObservePeerRouteUnderOwner(target, lifecycleGeneration, out _));

    private ZLinkPeerRouteObservation ObservePeerRouteUnderOwner(
        RoutingId target,
        ulong lifecycleGeneration,
        out ZLinkMeshDirectPeer? directPeer
    )
    {
        var generation = _selectedRoutes.GenerationOf(target);
        ZLinkMeshPeerExpectation? targetExpectation =
            _peerExpectations.TryGetValue(target, out var expected)
            && (
                lifecycleGeneration == 0
                || expected.LifecycleGeneration == 0
                || expected.LifecycleGeneration == lifecycleGeneration
            )
                ? expected
                : null;
        var ready =
            generation != 0
            && _peersByRid.TryGetValue(target, out var peer)
            && peer.Admitted
            && peer.RouteGeneration == generation
            && (lifecycleGeneration == 0 || peer.LifecycleGeneration == lifecycleGeneration);
        directPeer = ready ? _channelSelection.DirectPeer(target) : null;
        ConnectionAttempt? attempt = null;
        string? endpoint = null;
        if (!ready)
        {
            if (_peerExpectations.TryGetValue(target, out var expectation))
                endpoint = expectation.Endpoint;
            foreach (var intent in _peersByIntent.Values)
                if (intent.ExpectedRid == target || intent.ResolvedRid == target)
                {
                    endpoint = intent.Endpoint;
                    break;
                }
            if (endpoint is not null)
                foreach (var row in _connectionAttempts)
                    if (string.Equals(row.Endpoint, endpoint, StringComparison.Ordinal))
                    {
                        attempt = row;
                        break;
                    }
        }
        return new ZLinkPeerRouteObservation(
            generation,
            ready ? generation : 0,
            _channelSelectionChanged.Task,
            attempt,
            endpoint,
            _connectionAttempts,
            targetExpectation
        );
    }

    private readonly record struct EndedAdmission(
        ulong RouteGeneration,
        ulong LifecycleGeneration,
        string Endpoint
    );

    internal RoutingId? EndRouteAdmissionUnderLock(RouterRoute ended, bool retainAdmission = true)
    {
        var routingId = ended.RoutingId;
        RetireHelloSubmissions(routingId, ended.RouteGeneration);
        _peersByRid.TryGetValue(routingId, out var peer);
        if (peer is null || peer.RouteGeneration != ended.RouteGeneration)
            return null;
        if (!retainAdmission)
            _endedAdmissions.Remove(routingId);
        else if (peer.Admitted && peer.Admission is { } admission)
        {
            _endedAdmissions[routingId] = new EndedAdmission(
                ended.RouteGeneration,
                peer.LifecycleGeneration,
                admission.AdvertisedEndpoint
            );
            if (_peerExpectations.TryGetValue(routingId, out var expected))
                DiscardEndedAdmissionFromPreviousLifecycle(routingId, expected.LifecycleGeneration);
        }
        peer.RouteGeneration = 0;
        if (
            !_peersByIntent.Values.Any(intent =>
                intent.ResolvedRid == routingId || intent.ExpectedRid == routingId
            )
        )
        {
            // An inbound peer has no local connect intent. Once its route
            // ends, remove the peer instead of converting it into a locally
            // reconnecting candidate.
            RemovePeer(peer);
            SetPeerLossStateUnderLock();
            return null;
        }

        // NotRequired is the result of the peer-role policy. Closing its
        // outbound transport does not turn that logical result into a
        // reconnect candidate while its intent remains configured.
        if (peer.State == MeshPeerState.NotRequired)
            return null;

        // The configured intent stays; Core reconnects the endpoint. The next
        // selected route needs a new handshake, and an intent without an
        // expected RID learns its RID again from that handshake.
        peer.Admitted = false;
        peer.State = MeshPeerState.Connecting;
        peer.Admission = null;
        peer.Liveness = null;
        var endedRid = peer.RoutingId;
        RebuildChannelSelectionPlansUnderLock();
        SetPeerLossStateUnderLock();
        return endedRid;
    }

    private SubmitResult SubmitRequest(
        RoutingId targetRid,
        ServiceWireConstants.Command command,
        string? channelName,
        IReadOnlyList<Message> parts,
        TimeSpan timeout,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata,
        out MeshOperationId operationId
    ) =>
        SubmitRequest(
            targetRid,
            command,
            channelName,
            parts,
            timeout,
            flags,
            metadata,
            out operationId,
            awaitCompletion: false,
            out _
        );

    private SubmitResult SubmitRequest(
        RoutingId targetRid,
        ServiceWireConstants.Command command,
        string? channelName,
        IReadOnlyList<Message> parts,
        TimeSpan timeout,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata,
        out MeshOperationId operationId,
        bool awaitCompletion,
        out Task<ManagedRequestCompletion>? completion
    )
    {
        ArgumentNullException.ThrowIfNull(parts);
        if (parts.Count == 0)
            throw new ArgumentException("Application payload is required.", nameof(parts));
        var effectiveTimeout = timeout <= TimeSpan.Zero ? DefaultServiceRequestTimeout : timeout;
        var kind =
            command == ServiceWireConstants.Command.NodeRequest
                ? MeshOperationKind.NodeRequest
                : MeshOperationKind.ChannelRequest;
        completion = CreateOperation(
            kind,
            out var correlation,
            out var pending,
            awaitCompletion,
            managedTimeout: effectiveTimeout
        );
        operationId = pending.OperationId;

        var result =
            targetRid == _routingId
                ? SubmitApplication(
                    targetRid,
                    command,
                    correlation,
                    channelName,
                    parts,
                    flags,
                    metadata
                )
                : SubmitNativeApplicationRequest(
                    targetRid,
                    command,
                    channelName,
                    parts,
                    effectiveTimeout,
                    flags,
                    metadata,
                    pending
                );
        if (result != SubmitResult.Ok)
        {
            if (TryRemoveOperation(correlation, out _))
                pending.Cancel();
            operationId = default;
            completion = null;
            return result;
        }

        return SubmitResult.Ok;
    }

    private SubmitResult SubmitNativeApplicationRequest(
        RoutingId targetRid,
        ServiceWireConstants.Command command,
        string? channelName,
        IReadOnlyList<Message> parts,
        TimeSpan timeout,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata,
        PendingOperation pending
    )
    {
        if (
            !RunState(() =>
                _peersByRid.ContainsKey(targetRid)
                || _peerExpectations.ContainsKey(targetRid)
                || _peersByIntent.Values.Any(intent =>
                    intent.ExpectedRid == targetRid || intent.ResolvedRid == targetRid
                )
            )
        )
            return SubmitResult.NotFound;
        return SubmitNativeDurableRequest(
            targetRid,
            0,
            pending,
            CreateApplicationWire(command, pending.OperationId.Low, channelName, parts, metadata),
            complete: (operation, result, replies) =>
                CompleteNativeApplicationRequest(operation, result, replies)
        );
    }

    internal async ValueTask SendToNodeDirectAsync(
        RoutingId targetRid,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata,
        CancellationToken cancellationToken
    )
    {
        var peer = RequireDirectPeer(targetRid);
        await SendDirectWireAsync(
                peer.PhysicalRoutingId,
                CreateApplicationWire(
                    ServiceWireConstants.Command.NodeSend,
                    0,
                    null,
                    parts,
                    metadata
                ),
                cancellationToken
            )
            .ConfigureAwait(false);
        Publish(MeshMonitorEventKind.MessageSubmitted, peerRid: targetRid);
    }

    internal ValueTask<ZLinkBackendRouteReceived> RequestToNodeDirectAsync(
        RoutingId targetRid,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        ZLinkRequestAdmission? requestAdmission = null
    ) =>
        RequestToNodeDirectAsync(
            targetRid,
            parts,
            flags,
            metadata,
            timeout,
            cancellationToken,
            static reply => reply,
            static failure => failure,
            requestAdmission
        );

    internal ValueTask<ZLinkBackendRouteReceived> RequestToOwnerNodeAsync(
        RoutingId targetRid,
        IReadOnlyList<Message> parts,
        TimeSpan timeout,
        CancellationToken cancellationToken
    ) =>
        RequestNodeAsync(
            targetRid,
            parts,
            default,
            timeout,
            cancellationToken,
            static reply => reply,
            static failure => failure,
            null
        );

    internal ValueTask<TReply> RequestToNodeDirectAsync<TReply>(
        RoutingId targetRid,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        Func<ZLinkBackendRouteReceived, TReply> decodeReply,
        Func<Exception?, Exception?> receive,
        ZLinkRequestAdmission? requestAdmission = null
    ) =>
        RequestNodeAsync(
            targetRid,
            parts,
            metadata,
            timeout,
            cancellationToken,
            decodeReply,
            receive,
            requestAdmission,
            static (id, fence, target, decode) =>
                new NodeDirectRequest<TReply>(id, fence, decode) { LogicalTarget = target }
        );

    private ValueTask<TReply> RequestNodeAsync<TReply>(
        RoutingId targetRid,
        IReadOnlyList<Message> parts,
        ReadOnlyMemory<byte> metadata,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        Func<ZLinkBackendRouteReceived, TReply> decodeReply,
        Func<Exception?, Exception?> receive,
        ZLinkRequestAdmission? requestAdmission,
        Func<
            MeshOperationId,
            ZLinkServiceWireCodec.RequestSourceFence,
            RoutingId,
            Func<ManagedRequestCompletion, TReply>,
            PendingOperation<TReply>
        >? prepareOperation = null
    )
    {
        try
        {
            var requestDeadline = _deadlineClock.Elapsed + timeout;
            var started = _deadlineTimeProvider.GetTimestamp();
            var operationId = NextStandaloneOperationId();
            var operation = prepareOperation?.Invoke(
                NextStandaloneOperationId(),
                _localRequestSourceFence,
                targetRid,
                completion => Decode(DecodeDeadlineReply(completion))
            );
            var wire = CreateApplicationWire(
                ServiceWireConstants.Command.NodeRequest,
                operationId.Low,
                null,
                parts,
                metadata
            );
            return RequestNativeDurableWireAsync(
                targetRid,
                0,
                wire,
                started,
                timeout,
                cancellationToken,
                (reply, _) => Decode(reply),
                0,
                receive,
                requestAdmission: requestAdmission,
                absoluteDeadline: requestDeadline,
                originalRequest: operation
            );

            TReply Decode(IReadOnlyList<Message> reply)
            {
                Publish(MeshMonitorEventKind.MessageSubmitted, peerRid: targetRid);
                return decodeReply(DecodeDirectApplicationReply(operationId.Low, reply));
            }
        }
        catch (Exception failure)
        {
            var completion = AsyncValueTaskMethodBuilder<TReply>.Create();
            completion.SetException(receive(failure)!);
            return completion.Task;
        }
    }

    internal async ValueTask SendToChannelDirectAsync(
        string sourceSpotId,
        string channelName,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata,
        CancellationToken cancellationToken
    )
    {
        var selection = await TrySelectChannelTargetAsync(channelName).ConfigureAwait(false);
        if (!selection.Selected)
            //  Spec 07-channel-topology:414-415 — when no admitted remote
            //  Server has positive weight the call "ends with no target", and
            //  spec 32:87 classifies a target that doesn't exist as NotFound.
            //  Reuse the sync path's three-way selection-failure classification
            //  (draining -> Terminated, known-but-not-ready -> NotConnected,
            //  no target/member -> NotFound) instead of collapsing every
            //  selection failure to NotConnected/Unavailable.
            throw new ZlinkSubmitException(
                RecordChannelSelectionFailure(
                    channelName,
                    selection.Failure,
                    selection.FailureReason
                ) switch
                {
                    SubmitResult.Terminated => ZlinkSubmitException.ErrorCode.Terminated,
                    SubmitResult.NotConnected => ZlinkSubmitException.ErrorCode.NotConnected,
                    _ => ZlinkSubmitException.ErrorCode.NotFound,
                }
            );
        await SendDirectWireAsync(
                selection.PhysicalRid,
                CreateApplicationWire(
                    ServiceWireConstants.Command.ChannelSend,
                    0,
                    channelName,
                    parts,
                    metadata
                ),
                cancellationToken
            )
            .ConfigureAwait(false);
        Publish(
            MeshMonitorEventKind.MessageSubmitted,
            peerRid: selection.TargetRid,
            channelName: channelName
        );
    }

    internal async ValueTask<ZLinkBackendRouteReceived> RequestToChannelDirectAsync(
        string sourceSpotId,
        string channelName,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        RoutingId selectedTarget = default;
        ZLinkServiceLiveness? replyAdmission = null;
        var operationId = NextStandaloneOperationId();
        var reply = await RunDeadlineRequestAsync(
                timeout,
                cancellationToken,
                DecodeChannelReply,
                produce: null,
                submit: operation =>
                {
                    var pending = (PendingOperation<IReadOnlyList<Message>>)operation;
                    _ = ObserveNativeDeadlineReplyAsync(
                        pending,
                        ProduceAsync(pending, pending.Completion),
                        DecodeChannelReply
                    );
                },
                requestAdmission: requestAdmission
            )
            .ConfigureAwait(false);
        Publish(
            MeshMonitorEventKind.MessageSubmitted,
            peerRid: selectedTarget,
            channelName: channelName
        );
        return DecodeDirectApplicationReply(operationId.Low, reply);

        IReadOnlyList<Message> DecodeChannelReply(ManagedRequestCompletion completion)
        {
            var parts = DecodeDeadlineReply(completion);
            replyAdmission?.RecordReceived(Stopwatch.GetTimestamp());
            return parts;
        }

        async Task<IReadOnlyList<Message>> ProduceAsync(
            PendingOperation<IReadOnlyList<Message>> pending,
            Task<IReadOnlyList<Message>> terminal
        )
        {
            var target = await WaitForChannelTargetAsync(channelName, terminal, cancellationToken)
                .ConfigureAwait(false);
            selectedTarget = target.TargetRid;
            replyAdmission = _channelSelection.DirectPeer(target.PhysicalRid)?.Liveness;
            if (
                !_operations.ContainsKey(pending.OperationId.Low)
                || pending.Deadline <= _deadlineClock.Elapsed
            )
                return await terminal.ConfigureAwait(false);
            return await SubmitNativeWireAsync(
                    target.PhysicalRid,
                    CreateApplicationWire(
                        ServiceWireConstants.Command.ChannelRequest,
                        operationId.Low,
                        channelName,
                        parts,
                        metadata
                    ),
                    pending.Deadline - _deadlineClock.Elapsed,
                    out _,
                    cancellationToken,
                    admission: replyAdmission,
                    requestAdmission: requestAdmission
                )
                .ConfigureAwait(false);
        }
    }

    internal ZLinkMeshDirectPeer RequireDirectPeer(
        RoutingId targetRid,
        ulong lifecycleGeneration = 0
    ) =>
        _channelSelection.DirectPeer(targetRid) is { Admitted: true } peer
        && (lifecycleGeneration == 0 || peer.LifecycleGeneration == lifecycleGeneration)
            ? peer
            : throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected);

    internal static IReadOnlyList<Message> CreateApplicationWire(
        ServiceWireConstants.Command command,
        ulong correlation,
        string? channelName,
        IReadOnlyList<Message> parts,
        ReadOnlyMemory<byte> metadata
    ) =>
        CreateApplicationWire(
            ZLinkServiceWireCodec.EncodeApplicationMessage(
                command,
                correlation,
                channelName,
                !metadata.IsEmpty
            ),
            parts,
            metadata
        );

    private static IReadOnlyList<Message> CreateApplicationWire(
        Message head,
        IReadOnlyList<Message> parts,
        ReadOnlyMemory<byte> metadata
    )
    {
        var created = 0;
        Message[]? wire = null;
        try
        {
            ArgumentNullException.ThrowIfNull(parts);
            if (parts.Count == 0)
                throw new ArgumentException("Application payload is required.", nameof(parts));
            ZLinkApplicationPayloadEnvelopeCodec.ObserveEncoding("wire-list");
            wire = new Message[metadata.IsEmpty ? 2 : 3];
            wire[created++] = head;
            if (!metadata.IsEmpty)
            {
                wire[created] = Message.From(metadata);
                created++;
            }
            wire[created] = ZLinkApplicationPayloadEnvelopeCodec.EncodeFrameworkMultipartMessage(
                parts
            );
            created++;
            return wire;
        }
        catch
        {
            if (created == 0)
                head.Dispose();
            else
                for (var index = 0; index < created; index++)
                    wire![index].Dispose();
            throw;
        }
    }

    private async ValueTask SendDirectWireAsync(
        RoutingId target,
        IReadOnlyList<Message> messages,
        CancellationToken cancellationToken
    )
    {
        try
        {
            Task admission;
            lock (_socketGate)
            {
                var socket = _socket;
                if (
                    _state == MeshNodeState.Stopped
                    || socket is null
                    || _activeSocketGeneration != _lifecycleGeneration
                )
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.ShuttingDown,
                        "The mesh node is closed for submissions."
                    );
                admission = socket
                    .Send(target)
                    .Messages(messages)
                    .Async(cancellationToken)
                    .EnsureAcceptedAsync();
            }
            // Spec 01 §10, 08 §3 E3: a send whose admission is decided by the
            // submit result completes from it without a completion-table entry.
            // Only an admission that arrives later registers before it is observed.
            if (admission.IsCompleted)
            {
                await admission.ConfigureAwait(false);
                return;
            }
            var pending = Completions.RegisterSend(NextStandaloneOperationId());
            pending.Observe(admission);
            await pending.Completion.ConfigureAwait(false);
        }
        finally
        {
            DisposeParts(messages);
        }
    }

    private ValueTask SendDirectWireAsync(
        RoutingId target,
        IReadOnlyList<ReadOnlyMemory<byte>> wire,
        CancellationToken cancellationToken
    )
    {
        var messages = ZLinkRawRouterServicePort.CreateMessages(wire);
        return SendDirectWireAsync(target, messages, cancellationToken);
    }

    internal ValueTask<IReadOnlyList<Message>> RequestDirectWireAsync(
        RoutingId target,
        IReadOnlyList<Message> messages,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        ZLinkServiceLiveness? admission = null,
        ZLinkRequestAdmission? requestAdmission = null,
        TimeSpan? absoluteDeadline = null,
        MeshOperationId operationId = default
    )
    {
        try
        {
            // This overload only forwards the reply observation owned below.
            // Keep submission failures on the returned asynchronous result.
            return RequestDirectWireAsync(
                target,
                messages,
                timeout,
                out _,
                cancellationToken,
                admission,
                requestAdmission,
                absoluteDeadline,
                operationId
            );
        }
        catch (Exception failure)
        {
            // Use the same exception conversion as the former async method,
            // including cancellation status and the original cancellation token.
            var completion = AsyncValueTaskMethodBuilder<IReadOnlyList<Message>>.Create();
            completion.SetException(failure);
            return completion.Task;
        }
    }

    private ValueTask<IReadOnlyList<Message>> RequestDirectWireAsync(
        RoutingId target,
        IReadOnlyList<Message> messages,
        TimeSpan timeout,
        out Task nativeAdmission,
        CancellationToken cancellationToken,
        ZLinkServiceLiveness? admission = null,
        ZLinkRequestAdmission? requestAdmission = null,
        TimeSpan? absoluteDeadline = null,
        MeshOperationId operationId = default
    )
    {
        var operation = new PendingOperation<IReadOnlyList<Message>>(
            operationId == default ? NextStandaloneOperationId() : operationId,
            MeshOperationKind.NodeRequest,
            _localRequestSourceFence,
            DecodeDeadlineReply
        );
        var completion = operation.Completion;
        var decode = operation.Decode;
        AwaitStateLane(
            CreateOperationAsync(
                operation.Kind,
                operation.OperationId,
                awaitCompletion: true,
                managedTimeout: timeout,
                absoluteDeadline: absoluteDeadline,
                preparedOperation: operation,
                callerCancellation: cancellationToken,
                requestAdmission: requestAdmission
            )
        );
        try
        {
            if (
                _operations.TryGetValue(operation.OperationId.Low, out var currentOperation)
                && ReferenceEquals(currentOperation, operation)
                && operation.Deadline > _deadlineClock.Elapsed
            )
            {
                admission ??= _channelSelection.DirectPeer(target)?.Liveness;
                _ = ObserveNativeDeadlineReplyAsync(
                    operation,
                    SubmitNativeWireAsync(
                            target,
                            messages,
                            operation.Deadline - _deadlineClock.Elapsed,
                            out nativeAdmission,
                            cancellationToken,
                            admission,
                            requestAdmission
                        )
                        .AsTask(),
                    decode,
                    receiveAdmission: admission
                );
            }
            else
            {
                DisposeParts(messages);
                nativeAdmission = Task.CompletedTask;
            }
        }
        catch (Exception error)
        {
            nativeAdmission = Task.CompletedTask;
            FailNativeDeadline(operation, error);
        }
        return new(completion);
    }

    internal void FailNativeDeadline(PendingOperation operation, Exception error)
    {
        if (
            !TryRemoveOperation(
                new KeyValuePair<ulong, PendingOperation>(operation.OperationId.Low, operation)
            )
        )
            return;
        DispatchTakenManagedOperation(operation, default, cause: error);
    }

    private Action? TakeEndedNativeRequest(
        PendingOperation operation,
        ManagedRequestCompletion completion,
        Exception? cause = null
    )
    {
        if (
            !TryRemoveOperation(
                new KeyValuePair<ulong, PendingOperation>(operation.OperationId.Low, operation)
            )
        )
            return null;
        return () => DispatchTakenManagedOperation(operation, completion, cause: cause);
    }

    internal bool CompleteManagedOperation<TReply>(PendingOperation<TReply> operation, TReply reply)
    {
        if (
            !TryRemoveOperation(
                new KeyValuePair<ulong, PendingOperation>(operation.OperationId.Low, operation)
            )
        )
            return false;
        operation.Complete();
        operation.DispatchReply(reply);
        return true;
    }

    internal async Task ObserveNativeDeadlineReplyAsync<TReply>(
        PendingOperation<TReply> operation,
        Task<IReadOnlyList<Message>> physical,
        Func<ManagedRequestCompletion, TReply> decode,
        Task? progress = null,
        Action<TReply>? publish = null,
        ZLinkServiceLiveness? receiveAdmission = null
    )
    {
        TReply reply = default!;
        IReadOnlyList<Message> replyParts = Array.Empty<Message>();
        Exception? physicalFailure = null;
        try
        {
            // The physical receiver owns its codec independently of the retired C1 entry.
            replyParts = await physical.ConfigureAwait(false);
            receiveAdmission?.RecordReceived(Stopwatch.GetTimestamp());
            reply = decode(new ManagedRequestCompletion(RequestResult.Ok, replyParts));
        }
        catch (Exception error)
        {
            physicalFailure = error;
        }
        try
        {
            if (progress is not null)
                await progress.ConfigureAwait(false);
            if (physicalFailure is not null)
                FailNativeDeadline(operation, physicalFailure);
            else
            {
                publish?.Invoke(reply);
                if (CompleteManagedOperation(operation, reply))
                    return;
            }
        }
        catch (Exception error)
        {
            FailNativeDeadline(operation, error);
        }
        DisposeParts(replyParts);
        ZLinkStateLane.ObserveWork("late-reply-cleanup");
    }

    private static IReadOnlyList<Message> DecodeDeadlineReply(ManagedRequestCompletion result)
    {
        if (result.Result == RequestResult.Ok)
            return result.Parts;
        DisposeParts(result.Parts);
        if (result.Result == RequestResult.TimedOut)
            throw new ZlinkRequestException(ZlinkRequestException.ErrorCode.TimedOut);
        throw new ZLinkRequestTerminalException(result.Result, result.FailureErrno);
    }

    private Task<IReadOnlyList<Message>> RunDeadlineRequestAsync(
        TimeSpan timeout,
        CancellationToken cancellationToken,
        Func<PendingOperation, Task<IReadOnlyList<Message>>, Task<IReadOnlyList<Message>>>? produce,
        TimeSpan? absoluteDeadline = null,
        MeshOperationKind kind = MeshOperationKind.NodeRequest,
        Action<PendingOperation>? submit = null,
        ZLinkRequestAdmission? requestAdmission = null
    ) =>
        RunDeadlineRequestAsync(
            timeout,
            cancellationToken,
            DecodeDeadlineReply,
            produce is null
                ? null
                : (operation, terminal) =>
                {
                    return ObserveNativeDeadlineReplyAsync(
                        operation,
                        produce(operation, terminal),
                        DecodeDeadlineReply
                    );
                },
            absoluteDeadline,
            kind,
            submit,
            requestAdmission: requestAdmission
        );

    internal Task<TReply> RunDeadlineRequestAsync<TReply>(
        TimeSpan timeout,
        CancellationToken cancellationToken,
        Func<ManagedRequestCompletion, TReply> decode,
        Func<PendingOperation<TReply>, Task<TReply>, Task>? produce,
        TimeSpan? absoluteDeadline = null,
        MeshOperationKind kind = MeshOperationKind.NodeRequest,
        Action<PendingOperation>? submit = null,
        Func<Exception, Exception>? mapFailure = null,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        var operation = new PendingOperation<TReply>(
            NextStandaloneOperationId(),
            kind,
            _localRequestSourceFence,
            decode,
            mapFailure
        );
        var completion = operation.Completion;
        _ = RegisterAndStartAsync();
        return completion;

        async Task RegisterAndStartAsync()
        {
            await CreateOperationAsync(
                    kind,
                    operation.OperationId,
                    awaitCompletion: true,
                    managedTimeout: timeout,
                    absoluteDeadline: absoluteDeadline,
                    preparedOperation: operation,
                    callerCancellation: cancellationToken,
                    requestAdmission: requestAdmission
                )
                .ConfigureAwait(false);
            try
            {
                if (
                    (
                        !_operations.TryGetValue(
                            operation.OperationId.Low,
                            out var currentOperation
                        ) || !ReferenceEquals(currentOperation, operation)
                    )
                    || operation.Deadline <= _deadlineClock.Elapsed
                )
                    return;
                if (submit is not null)
                    submit(operation);
                else
                    _ = ObserveProgressAsync(operation, produce!(operation, completion));
            }
            catch (Exception error)
            {
                FailNativeDeadline(operation, error);
            }
        }
    }

    private async Task ObserveProgressAsync(PendingOperation operation, Task progress)
    {
        try
        {
            await progress.ConfigureAwait(false);
        }
        catch (Exception error)
        {
            FailNativeDeadline(operation, error);
        }
    }

    private ValueTask<IReadOnlyList<Message>> SubmitNativeWireAsync(
        RoutingId target,
        IReadOnlyList<Message> wire,
        TimeSpan timeout,
        CancellationToken token,
        ZLinkServiceLiveness? admission = null,
        ZLinkRequestAdmission? requestAdmission = null
    ) => SubmitNativeWireAsync(target, wire, timeout, out _, token, admission, requestAdmission);

    internal ValueTask<IReadOnlyList<Message>> SubmitNativeWireAsync(
        RoutingId target,
        IReadOnlyList<Message> messages,
        TimeSpan timeout,
        out Task nativeAdmission,
        CancellationToken cancellationToken,
        ZLinkServiceLiveness? admission = null,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        try
        {
            admission ??= _channelSelection.DirectPeer(target)?.Liveness;
            Task<IReadOnlyList<Message>> request;
            lock (_socketGate)
            {
                var socket = _socket;
                if (socket is null || _activeSocketGeneration != _lifecycleGeneration)
                    throw new ObjectDisposedException(nameof(ZLinkManagedMeshNode));
                ZLinkStateLane.ObserveWork("native-submit");
                request = ZLinkRequestSubmissionOutcome.SubmitAndAwaitReplyAsync(
                    socket.Request(target).Messages(messages).Timeout(timeout),
                    out nativeAdmission,
                    cancellationToken,
                    requestAdmission: requestAdmission
                );
            }
            return new ValueTask<IReadOnlyList<Message>>(request);
        }
        finally
        {
            DisposeParts(messages);
        }
    }

    private static ZLinkServiceWireCodec.RelocationReadyRecord DecodeCanonicalRelocationPrepareReply(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        IReadOnlyList<Message> replyParts
    )
    {
        try
        {
            if (replyParts.Count != 1)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ProtocolError,
                    "Command 40 must receive exactly one relocation terminal reply.",
                    ZLinkRetryAdvice.DoNotRetry
                );

            var head = replyParts[0].ToArray();
            if (ZLinkServiceWireCodec.TryDecodeRelocationReady(head, out var ready, out _))
            {
                if (
                    ready.SenderRole != 2
                    || ready.RelocationId != prepare.RelocationId
                    || ready.TargetAttemptGeneration != prepare.TargetAttemptGeneration
                    || ready.Coordinator != prepare.Coordinator
                    || ready.Target != prepare.Target
                    || ready.Object != prepare.Object
                )
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.ProtocolError,
                        "Command 40 received a relocation ready for another attempt.",
                        ZLinkRetryAdvice.DoNotRetry
                    );
                return ready;
            }
            if (
                ZLinkServiceWireCodec.TryDecodeRelocationFailed(head, out var failure, out _)
                && failure.SenderRole == 2
                && failure.RelocationId == prepare.RelocationId
                && failure.TargetAttemptGeneration == prepare.TargetAttemptGeneration
                && failure.Coordinator == prepare.Coordinator
                && failure.Target == prepare.Target
                && failure.Object == prepare.Object
                && failure.FailureCode != ServiceWireConstants.FrameworkErrorCode.None
            )
                throw new ZLinkFrameworkException(
                    ZLinkRequestFailureMapper.RelocationFailureKind(failure.FailureCode),
                    $"The target rejected canonical relocation ({failure.FailureCode}).",
                    ZLinkRetryAdvice.DoNotRetry
                )
                {
                    FrameworkFailureCode = (int)failure.FailureCode,
                };

            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ProtocolError,
                $"Command 40 received an invalid relocation reply from '{targetNodeRid}'.",
                ZLinkRetryAdvice.DoNotRetry
            );
        }
        finally
        {
            DisposeParts(replyParts);
        }
    }

    internal static ZLinkBackendRouteReceived DecodeDirectApplicationReply(
        ulong correlation,
        IReadOnlyList<Message> replyParts
    )
    {
        try
        {
            if (
                replyParts.Count == 0
                || !ZLinkServiceWireCodec.TryDecodeReply(
                    replyParts[0].AsReadOnlySpan(),
                    out var reply,
                    out _
                )
                || reply.Correlation != correlation
            )
                throw new ZlinkRequestException(ZlinkRequestException.ErrorCode.ProtocolError);
            if (reply.TerminalResult != (int)RequestResult.Ok)
            {
                //  Spec 51-internal-service-wire-protocol:97 — an unexpected
                //  conditional tail is rejected as a protocol error: a failed
                //  reply carries exactly the header frame, so an attached
                //  payload makes the reply unprocessable (spec 32:91-92)
                //  rather than a carrier of its semantic terminal.
                if (replyParts.Count != 1)
                    throw new ZlinkRequestException(ZlinkRequestException.ErrorCode.ProtocolError);
                //  Application terminal from a node/channel reply header — carry the
                //  fine failure code for ownership-aware refinement. (The
                //  ProtocolError throws in this method are local decode failures
                //  with no fine code and stay plain ZlinkRequestExceptions.)
                throw new ZLinkRequestTerminalException(
                    (RequestResult)reply.TerminalResult,
                    checked((int)reply.FailureCode)
                );
            }
            if (
                replyParts.Count != 2
                || !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeFrameworkMultipartView(
                    replyParts[1],
                    out var decoded
                )
            )
                throw new ZlinkRequestException(ZlinkRequestException.ErrorCode.ProtocolError);
            return new ZLinkBackendRouteReceived(
                replyParts,
                null,
                null,
                null,
                null,
                applicationPayloadView: decoded
            );
        }
        catch
        {
            DisposeParts(replyParts);
            throw;
        }
    }

    internal sealed class NativeDurableRequestLifetime : IDisposable
    {
        private readonly ZLinkManagedMeshNode _node;
        private readonly CancellationTokenSource _lifecycle = new();
        private readonly Func<RoutingId, Action?> _onIntentRemoved;
        private Func<Action?>? _receiver;

        public NativeDurableRequestLifetime(ZLinkManagedMeshNode node, RoutingId target)
        {
            _node = node;
            _onIntentRemoved = removed =>
            {
                if (removed != target)
                    return null;
                // Publish the lifecycle end and claim its original terminal
                // before transport retirement. Delivery runs outside this turn.
                var canceled = _lifecycle.CancelAsync();
                var deliver = Volatile.Read(ref _receiver)?.Invoke();
                return () =>
                {
                    deliver?.Invoke();
                    canceled.GetAwaiter().GetResult();
                };
            };
            // Every constructor caller enters this node's state lane once.
            ZLinkStateLane.ObserveWork("intent-observer");
            node.PeerConnectionIntentRemoved += _onIntentRemoved;
        }

        public void Bind(Func<Action?> receiver)
        {
            Interlocked.Exchange(ref _receiver, receiver);
            if (Ended)
                receiver()?.Invoke();
        }

        public bool Ended => _lifecycle.IsCancellationRequested;

        public ZLinkFrameworkException CreateEndedFailure() =>
            new(ZLinkFrameworkErrorKind.Unavailable, "Durable request target lifecycle ended.");

        public void Dispose()
        {
            Interlocked.Exchange(ref _receiver, null);
            _node.RunState(() => _node.PeerConnectionIntentRemoved -= _onIntentRemoved);
            // A listener may still hold the source after unsubscription.
            // It has no timer or wait handle; keep Ended readable for that listener.
        }
    }

    private ValueTask<IReadOnlyList<Message>> RequestNativeDurableWireAsync(
        RoutingId target,
        ulong targetNodeGeneration,
        IReadOnlyList<Message> wire,
        long started,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        CancellationToken pendingToken = default,
        ZLinkRequestAdmission? requestAdmission = null,
        PendingOperation? ownerOperation = null,
        TimeSpan? absoluteDeadline = null,
        NativeDurableRequestLifetime? suppliedLifetime = null
    ) =>
        RequestNativeDurableWireAsync(
            target,
            targetNodeGeneration,
            wire,
            started,
            timeout,
            cancellationToken,
            static (reply, _) => reply,
            0,
            static failure => failure,
            pendingToken,
            requestAdmission,
            ownerOperation,
            absoluteDeadline,
            suppliedLifetime
        );

    private async ValueTask<TReply> RequestNativeDurableWireAsync<TReply, TState>(
        RoutingId target,
        ulong targetNodeGeneration,
        IReadOnlyList<Message> wire,
        long started,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        Func<IReadOnlyList<Message>, TState, TReply> decodeReply,
        TState decodeState,
        Func<Exception?, Exception?> receive,
        CancellationToken pendingToken = default,
        ZLinkRequestAdmission? requestAdmission = null,
        PendingOperation? ownerOperation = null,
        TimeSpan? absoluteDeadline = null,
        NativeDurableRequestLifetime? suppliedLifetime = null,
        PendingOperation<TReply>? originalRequest = null
    )
    {
        IReadOnlyList<Message>? ownedWire = wire;
        TReply reply = default!;
        ZLinkServiceLiveness? replyAdmission = null;
        Exception? failure = null;
        try
        {
            if (ownerOperation is null && suppliedLifetime is null)
            {
                requestAdmission ??= new ZLinkRequestAdmission();
                var operation =
                    originalRequest
                    ?? new PendingOperation<TReply>(
                        NextStandaloneOperationId(),
                        MeshOperationKind.NodeRequest,
                        _localRequestSourceFence,
                        Decode
                    )
                    {
                        LogicalTarget = target,
                    };
                var completion = operation.Completion;
                // Hand registration to its owner before releasing selection. An intent
                // retirement queues behind it; this turn never waits for that owner.
                var registering = await _lane
                    .RunAsync(() =>
                    {
                        var route = ObservePeerRouteUnderOwner(
                            target,
                            targetNodeGeneration,
                            out var peer
                        );
                        // A Node direct request names its RID itself, so a RID with no selected
                        // route and no known endpoint is NotFound (Channel messaging Node direct).
                        // Owner-resolved requests wait for the descriptor instead (Submit §5).
                        if (
                            operation is NodeDirectRequest<TReply>
                            && target != _routingId
                            && route.SelectedGeneration == 0
                            && route.Endpoint is null
                        )
                            throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotFound);
                        var initial = true;
                        return CreateOperationAsync(
                            operation.Kind,
                            operation.OperationId,
                            awaitCompletion: true,
                            managedTimeout: timeout - _deadlineTimeProvider.GetElapsedTime(started),
                            absoluteDeadline: absoluteDeadline,
                            preparedOperation: operation,
                            callerCancellation: cancellationToken,
                            requestAdmission: requestAdmission,
                            start: pending =>
                            {
                                var frames = Interlocked.Exchange(ref ownedWire, null)!;
                                _ = ObserveProgressAsync(
                                    pending,
                                    ZLinkDurableRequest
                                        .AdmitAsync(
                                            frames,
                                            pending.DeadlineStartTimestamp,
                                            pending.DeadlineTimeout,
                                            (parts, remaining, token) =>
                                            {
                                                var physical = SubmitNativeWireAsync(
                                                        peer!.PhysicalRoutingId,
                                                        parts,
                                                        pending.DeadlineTimeout
                                                            - _deadlineTimeProvider.GetElapsedTime(
                                                                pending.DeadlineStartTimestamp
                                                            ),
                                                        token,
                                                        peer.Liveness,
                                                        requestAdmission
                                                    )
                                                    .AsTask();
                                                _ = ObserveNativeDeadlineReplyAsync(
                                                    (PendingOperation<TReply>)pending,
                                                    physical,
                                                    Decode,
                                                    receiveAdmission: peer.Liveness
                                                );
                                                return true;
                                            },
                                            cancellationToken,
                                            () =>
                                            {
                                                if (initial)
                                                {
                                                    initial = false;
                                                    return route;
                                                }
                                                return RunState(() =>
                                                    ObservePeerRouteUnderOwner(
                                                        target,
                                                        targetNodeGeneration,
                                                        out peer
                                                    )
                                                );
                                            },
                                            _deadlineTimeProvider,
                                            completion
                                        )
                                        .AsTask()
                                );
                            }
                        );
                    })
                    .ConfigureAwait(false);
                await registering.ConfigureAwait(false);
                reply = await completion.ConfigureAwait(false);
            }
            else
            {
                using var ownedLifetime =
                    suppliedLifetime is null
                    && timeout > _deadlineTimeProvider.GetElapsedTime(started)
                        ? await _lane
                            .RunAsync(() => new NativeDurableRequestLifetime(this, target))
                            .ConfigureAwait(false)
                        : null;
                var lifetime = suppliedLifetime ?? ownedLifetime;
                requestAdmission ??= new ZLinkRequestAdmission();
                if (ownerOperation is not null)
                    reply = DecodePhysicalReply(
                        await ProduceAsync(ownerOperation, null, pendingToken).ConfigureAwait(false)
                    );
                else
                    reply = await RunDeadlineRequestAsync(
                            timeout - _deadlineTimeProvider.GetElapsedTime(started),
                            cancellationToken,
                            Decode,
                            (pending, terminal) =>
                                ObserveNativeDeadlineReplyAsync(
                                    pending,
                                    ProduceAsync(pending, terminal, cancellationToken),
                                    Decode
                                ),
                            absoluteDeadline,
                            requestAdmission: requestAdmission
                        )
                        .ConfigureAwait(false);

                async Task<IReadOnlyList<Message>> ProduceAsync(
                    PendingOperation pending,
                    Task? terminal,
                    CancellationToken token
                )
                {
                    lifetime?.Bind(() =>
                        ownerOperation is null
                            ? TakeEndedNativeRequest(
                                pending,
                                default,
                                lifetime.CreateEndedFailure()
                            )
                            : TakeEndedNativeRequest(
                                pending,
                                new ManagedRequestCompletion(
                                    RequestResult.NotConnected,
                                    Array.Empty<Message>(),
                                    0
                                )
                            )
                    );
                    using var shutdown = (_stop?.Token ?? default).Register(() =>
                        CompleteManagedOperation(
                            pending,
                            RequestResult.Terminated,
                            0,
                            Array.Empty<Message>()
                        )
                    );
                    var frames =
                        Interlocked.Exchange(ref ownedWire, null)
                        ?? throw new OperationCanceledException(token);
                    return await ZLinkDurableRequest
                        .RequestAsync(
                            frames,
                            pending.DeadlineStartTimestamp,
                            pending.DeadlineTimeout,
                            (frames, remaining, attemptToken) =>
                            {
                                ZLinkMeshDirectPeer peer;
                                try
                                {
                                    peer = RequireDirectPeer(target, targetNodeGeneration);
                                }
                                catch
                                {
                                    DisposeParts(frames);
                                    throw;
                                }
                                replyAdmission = peer.Liveness;
                                return SubmitNativeWireAsync(
                                    peer.PhysicalRoutingId,
                                    frames,
                                    pending.DeadlineTimeout
                                        - _deadlineTimeProvider.GetElapsedTime(
                                            pending.DeadlineStartTimestamp
                                        ),
                                    attemptToken,
                                    peer.Liveness,
                                    requestAdmission
                                );
                            },
                            token,
                            () => ObservePeerRoute(target, targetNodeGeneration),
                            _deadlineTimeProvider,
                            terminal
                        )
                        .ConfigureAwait(false);
                }
            }
        }
        catch (Exception error)
        {
            failure = error;
        }
        finally
        {
            if (Interlocked.Exchange(ref ownedWire, null) is { } unsubmitted)
                DisposeParts(unsubmitted);
        }
        failure = receive(failure);
        if (failure is not null)
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure).Throw();
        return reply;

        TReply Decode(ManagedRequestCompletion completion) =>
            DecodePhysicalReply(DecodeDeadlineReply(completion));

        TReply DecodePhysicalReply(IReadOnlyList<Message> parts)
        {
            replyAdmission?.RecordReceived(Stopwatch.GetTimestamp());
            return decodeReply(parts, decodeState);
        }
    }

    internal async Task CompleteNativeDurableRequestAsync(
        RoutingId target,
        ulong targetNodeGeneration,
        PendingOperation pending,
        IReadOnlyList<Message> wire,
        Action<PendingOperation, RequestResult, IReadOnlyList<Message>> complete,
        CancellationToken pendingToken,
        NativeDurableRequestLifetime? lifetime,
        ZLinkRequestAdmission? requestAdmission,
        ZLinkManagedMeshNode? operationOwner = null
    )
    {
        try
        {
            var replies = await RequestNativeDurableWireAsync(
                    target,
                    targetNodeGeneration,
                    wire,
                    pending.DeadlineStartTimestamp,
                    pending.DeadlineTimeout,
                    CancellationToken.None,
                    pendingToken,
                    requestAdmission: requestAdmission,
                    ownerOperation: pending,
                    suppliedLifetime: lifetime
                )
                .ConfigureAwait(false);
            complete(pending, RequestResult.Ok, replies);
        }
        catch (ZLinkFrameworkException error)
            when (error.Kind
                    is ZLinkFrameworkErrorKind.Unavailable
                        or ZLinkFrameworkErrorKind.DeadlineExceeded
            )
        {
            complete(
                pending,
                error.Kind == ZLinkFrameworkErrorKind.Unavailable
                    ? RequestResult.NotConnected
                    : RequestResult.TimedOut,
                Array.Empty<Message>()
            );
        }
        catch (ZlinkRequestException error)
        {
            complete(
                pending,
                NormalizeNativeRequestFailure(error.Result, AcceptsApplicationOperations),
                Array.Empty<Message>()
            );
        }
        catch (ZlinkSubmitException error)
        {
            (operationOwner ?? this).CompleteManagedOperation(
                pending,
                ZLinkSubmitFailureMapper.ToRequestResult(
                    (SubmitResult)(int)error.Result,
                    completionFailure: false
                ),
                0,
                Array.Empty<Message>(),
                submitFailure: error
            );
        }
        catch (OperationCanceledException)
        {
            complete(pending, RequestResult.Terminated, Array.Empty<Message>());
        }
        catch (ObjectDisposedException)
        {
            complete(pending, RequestResult.Terminated, Array.Empty<Message>());
        }
    }

    internal static SubmitResult NormalizeNativeSubmitFailure(
        ZlinkSubmitException.ErrorCode result,
        bool sourceAcceptsApplicationOperations
    )
    {
        if (
            result == ZlinkSubmitException.ErrorCode.Terminated
            && sourceAcceptsApplicationOperations
        )
            return SubmitResult.NotConnected;

        return (SubmitResult)(int)result;
    }

    internal static RequestResult NormalizeNativeRequestFailure(
        ZlinkRequestException.ErrorCode result,
        bool sourceAcceptsApplicationOperations
    )
    {
        if (
            result == ZlinkRequestException.ErrorCode.Terminated
            && sourceAcceptsApplicationOperations
        )
            return RequestResult.NotConnected;

        return (RequestResult)(int)result;
    }

    private bool AcceptsApplicationOperations
    {
        get
        {
            return RunState(() =>
                _state is MeshNodeState.Started or MeshNodeState.PartialReady or MeshNodeState.Ready
            );
        }
    }

    internal void CompleteNativeApplicationRequest(
        PendingOperation pending,
        RequestResult result,
        IReadOnlyList<Message> replyParts,
        Action<ManagedRequestCompletion>? physicalCompletion = null
    )
    {
        void CompleteTerminal(
            RequestResult terminalResult,
            int failureCode,
            IReadOnlyList<Message> terminalParts
        )
        {
            if (physicalCompletion is not null)
                physicalCompletion(
                    new ManagedRequestCompletion(terminalResult, terminalParts, failureCode)
                );
            else
                CompleteManagedOperation(pending, terminalResult, failureCode, terminalParts);
        }

        try
        {
            if (result != RequestResult.Ok)
            {
                CompleteTerminal(result, 0, Array.Empty<Message>());
                return;
            }

            if (
                replyParts.Count == 0
                || !ZLinkServiceWireCodec.TryDecodeReply(
                    replyParts[0].ToArray(),
                    out var reply,
                    out _
                )
                || reply.Correlation != pending.OperationId.Low
            )
            {
                CompleteTerminal(
                    RequestResult.ProtocolError,
                    (int)ServiceWireConstants.FrameworkErrorCode.RequestProtocolError,
                    Array.Empty<Message>()
                );
                return;
            }

            if (reply.TerminalResult == (int)RequestResult.Ok)
            {
                if (
                    replyParts.Count != 2
                    || !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeFrameworkMultipart(
                        replyParts[1],
                        out var decodedReplyParts
                    )
                )
                {
                    CompleteTerminal(
                        RequestResult.ProtocolError,
                        (int)ServiceWireConstants.FrameworkErrorCode.RequestProtocolError,
                        Array.Empty<Message>()
                    );
                    return;
                }

                if (physicalCompletion is not null)
                    physicalCompletion(
                        new ManagedRequestCompletion(
                            (RequestResult)reply.TerminalResult,
                            decodedReplyParts,
                            checked((int)reply.FailureCode)
                        )
                    );
                else
                    CompleteManagedOperation(
                        pending,
                        (RequestResult)reply.TerminalResult,
                        checked((int)reply.FailureCode),
                        decodedReplyParts
                    );
                return;
            }

            if (replyParts.Count != 1)
            {
                CompleteManagedOperation(
                    pending,
                    RequestResult.ProtocolError,
                    (int)ServiceWireConstants.FrameworkErrorCode.RequestProtocolError,
                    Array.Empty<Message>()
                );
                return;
            }

            CompleteTerminal(
                (RequestResult)reply.TerminalResult,
                checked((int)reply.FailureCode),
                Array.Empty<Message>()
            );
        }
        finally
        {
            DisposeParts(replyParts);
        }
    }

    private void CompleteNativeInfrastructureRequest(
        PendingOperation pending,
        RequestResult result,
        IReadOnlyList<Message> replyParts
    )
    {
        try
        {
            if (result != RequestResult.Ok)
            {
                CompleteManagedOperation(pending, result, 0, Array.Empty<Message>());
                return;
            }

            if (
                replyParts.Count == 0
                || !ZLinkServiceWireCodec.TryDecodeReply(
                    replyParts[0].ToArray(),
                    out var reply,
                    out _
                )
                || reply.Correlation != pending.OperationId.Low
            )
            {
                CompleteManagedOperation(
                    pending,
                    RequestResult.ProtocolError,
                    (int)ServiceWireConstants.FrameworkErrorCode.RequestProtocolError,
                    Array.Empty<Message>()
                );
                return;
            }

            // Keep the reply grammar and typed completion ownership identical
            // to the former routed command-20 path; only Core owns delivery.
            CompleteOperation(pending, reply, replyParts);
        }
        finally
        {
            DisposeParts(replyParts);
        }
    }

    private void CompleteNativeActorJoinRequest(
        PendingOperation pending,
        RequestResult result,
        IReadOnlyList<Message> replyParts
    )
    {
        try
        {
            if (result != RequestResult.Ok)
            {
                CompleteManagedOperation(pending, result, 0, Array.Empty<Message>());
                return;
            }

            if (
                replyParts.Count == 0
                || !ZLinkServiceWireCodec.TryDecodeReply(
                    replyParts[0].ToArray(),
                    out var reply,
                    out _
                )
                || reply.Correlation != pending.OperationId.Low
                || !ZLinkServiceWireCodec.TryDecodeActorJoinReply(
                    reply,
                    out var actorJoinCompletion,
                    out _
                )
            )
            {
                CompleteManagedOperation(
                    pending,
                    RequestResult.ProtocolError,
                    (int)ServiceWireConstants.FrameworkErrorCode.RequestProtocolError,
                    Array.Empty<Message>()
                );
                return;
            }

            if (reply.TerminalResult != (int)RequestResult.Ok)
            {
                if (replyParts.Count != 1)
                {
                    CompleteManagedOperation(
                        pending,
                        RequestResult.ProtocolError,
                        (int)ServiceWireConstants.FrameworkErrorCode.RequestProtocolError,
                        Array.Empty<Message>()
                    );
                    return;
                }

                CompleteManagedOperation(
                    pending,
                    (RequestResult)reply.TerminalResult,
                    checked((int)reply.FailureCode),
                    Array.Empty<Message>()
                );
                return;
            }

            if (
                actorJoinCompletion is null
                || pending.ActorJoinOrigin is not { } origin
                || replyParts.Count > 2
            )
            {
                CompleteManagedOperation(
                    pending,
                    RequestResult.ProtocolError,
                    (int)ServiceWireConstants.FrameworkErrorCode.RequestProtocolError,
                    Array.Empty<Message>()
                );
                return;
            }

            Message[] applicationParts = [];
            if (
                replyParts.Count == 2
                && !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeFrameworkMultipart(
                    replyParts[1],
                    out applicationParts
                )
            )
            {
                CompleteManagedOperation(
                    pending,
                    RequestResult.ProtocolError,
                    (int)ServiceWireConstants.FrameworkErrorCode.RequestProtocolError,
                    Array.Empty<Message>()
                );
                return;
            }

            var spot = actorJoinCompletion.Spot;
            var remoteActor = new ActorRef(
                origin.Actor.ActorId,
                origin.Actor.ObjectGeneration,
                _meshName,
                origin.TargetNodeRid
            );
            var completion = new ActorJoinCompletion(
                actorJoinCompletion.JoinResult,
                remoteActor,
                new ActorLocation(
                    remoteActor,
                    spot?.SpotId ?? origin.TargetSpotId,
                    spot?.SpotGeneration ?? origin.TargetSpotGeneration,
                    actorJoinCompletion.MembershipEpoch
                ),
                actorJoinCompletion.ReceiveChunkLimitBytes,
                origin.ReplyContentType
            );
            CompleteManagedOperation(
                pending,
                RequestResult.Ok,
                checked((int)reply.FailureCode),
                applicationParts,
                completion
            );
        }
        finally
        {
            DisposeParts(replyParts);
        }
    }

    private SubmitResult SubmitInfrastructureOperation(
        RoutingId targetRid,
        ulong targetNodeGeneration,
        MeshOperationKind kind,
        Func<ulong, MeshOperationId, byte[]> encode,
        out MeshOperationId operationId,
        TimeSpan timeout,
        MeshOperationId correlationId = default
    )
    {
        if (
            kind
            is not (
                MeshOperationKind.UserSpotCreate
                or MeshOperationKind.UserSpotClose
                or MeshOperationKind.ActorCreate
            )
        )
            throw new ArgumentOutOfRangeException(nameof(kind));

        var effectiveTimeout = timeout <= TimeSpan.Zero ? DefaultServiceRequestTimeout : timeout;
        ulong correlation;
        PendingOperation pending;
        if (correlationId == default)
            CreateOperation(kind, out correlation, out pending, managedTimeout: effectiveTimeout);
        else
            CreateOperation(
                kind,
                correlationId,
                out correlation,
                out pending,
                managedTimeout: effectiveTimeout
            );
        operationId = pending.OperationId;
        // Registration captured this request's deadline before the owner wait.
        // Native attempts and wire metadata retain that same budget.

        byte[] head;
        try
        {
            head = encode(correlation, operationId);
        }
        catch
        {
            if (TryRemoveOperation(correlation, out _))
                pending.Cancel();
            operationId = default;
            throw;
        }

        var submit = SubmitNativeDurableRequest(
            targetRid,
            targetNodeGeneration,
            pending,
            [Message.From(head)]
        );
        if (submit != SubmitResult.Ok)
        {
            if (TryRemoveOperation(correlation, out _))
                pending.Cancel();
            operationId = default;
            return submit;
        }

        Publish(MeshMonitorEventKind.MessageSubmitted, peerRid: targetRid);
        return SubmitResult.Ok;
    }

    private SubmitResult SubmitApplication(
        RoutingId targetRid,
        ServiceWireConstants.Command command,
        ulong correlation,
        string? channelName,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        ReadOnlyMemory<byte> metadata,
        Action<Exception>? failureObserver = null
    )
    {
        ArgumentNullException.ThrowIfNull(parts);
        if (parts.Count == 0)
            throw new ArgumentException("Application payload is required.", nameof(parts));

        var head = ZLinkServiceWireCodec.EncodeApplication(
            command,
            correlation,
            channelName,
            !metadata.IsEmpty
        );
        if (targetRid == _routingId)
        {
            var recordKind = command switch
            {
                ServiceWireConstants.Command.NodeSend => MeshRecordKind.NodeSend,
                ServiceWireConstants.Command.NodeRequest => MeshRecordKind.NodeRequest,
                ServiceWireConstants.Command.ChannelSend => MeshRecordKind.ChannelSend,
                ServiceWireConstants.Command.ChannelRequest => MeshRecordKind.ChannelRequest,
                _ => throw new ArgumentOutOfRangeException(nameof(command)),
            };
            var retained = CloneParts(parts);
            Func<IReadOnlyList<Message>, SubmitResult>? reply = null;
            if (correlation != 0)
                reply = replyParts =>
                {
                    CompleteLocalOperation(correlation, replyParts);
                    return SubmitResult.Ok;
                };
            var record = new MeshReceiveRecord(
                recordKind,
                MeshReadyDomains.Application,
                _routingId,
                string.Empty,
                _lifecycleGeneration,
                default,
                correlation == 0 ? default : new MeshOperationId(0, correlation),
                command == ServiceWireConstants.Command.NodeRequest ? MeshOperationKind.NodeRequest
                    : command == ServiceWireConstants.Command.ChannelRequest
                        ? MeshOperationKind.ChannelRequest
                    : default,
                channelName,
                null,
                metadata.IsEmpty ? null : metadata.ToArray(),
                0,
                retained.Count,
                0,
                0,
                null,
                reply
            );
            record.ApplicationPayloadBytes = SumParts(retained, 1);
            EnqueueOwned(
                MailboxKey.ForNode(MeshReadyDomains.Application, channelName),
                record,
                retained
            );
            return SubmitResult.Ok;
        }

        var peer = RunState(() =>
        {
            _peersByRid.TryGetValue(targetRid, out var current);
            return current;
        });
        if (peer is null || !peer.Admitted)
            return SubmitResult.NotConnected;

        var wireParts = new List<ReadOnlyMemory<byte>>(3) { head };
        if (!metadata.IsEmpty)
            wireParts.Add(metadata);
        wireParts.Add(ZLinkApplicationPayloadEnvelopeCodec.EncodeFrameworkMultipart(parts));
        var sent = TryScheduleRoutedSend(peer.PhysicalRoutingId, wireParts, failureObserver);
        if (!sent)
        {
            Publish(MeshMonitorEventKind.Backpressured, peerRid: targetRid);
            return SubmitResult.Backpressured;
        }
        Publish(
            MeshMonitorEventKind.MessageSubmitted,
            peerRid: targetRid,
            channelName: channelName ?? string.Empty
        );
        return SubmitResult.Ok;
    }

    private PendingNativeTerminalReply PrepareNativeReply(
        RoutingId targetRid,
        ReplyOperation reply,
        IReadOnlyList<ReadOnlyMemory<byte>> parts,
        Action<SubmitResult>? onCompleted = null
    )
    {
        var wire = new Message[parts.Count];
        var created = 0;
        try
        {
            for (; created < parts.Count; created++)
                wire[created] = Message.From(parts[created]);
            return new PendingNativeTerminalReply(
                targetRid,
                reply.Messages(wire),
                wire,
                onCompleted
            );
        }
        catch
        {
            for (var index = 0; index < created; index++)
                wire[index].Dispose();
            throw;
        }
    }

    private SubmitResult SubmitNativeTerminalReply(
        ReplySubmitOperation reply,
        ServiceWireConstants.Command? command = null
    )
    {
        if (NativeTerminalReplySubmitOverride?.Invoke(reply, command) is { } submitted)
            return submitted;
        try
        {
            SubmitCapturedNativeReply(reply);
            return SubmitResult.Ok;
        }
        catch (ObjectDisposedException)
        {
            return SubmitResult.Terminated;
        }
        catch (ZlinkConfigException exception)
            when (exception.Result == ZlinkConfigException.ErrorCode.InvalidState)
        {
            return SubmitResult.InvalidState;
        }
        catch (ZlinkSubmitException exception)
        {
            return (SubmitResult)(int)exception.Result;
        }
    }

    private void SubmitCapturedNativeReply(ReplySubmitOperation reply)
    {
        lock (_socketGate)
            reply.Submit();
    }

    private SubmitResult SubmitPreparedNativeReply(PendingNativeTerminalReply pending)
    {
        try
        {
            var submit = SubmitNativeTerminalReply(pending.Submit);
            pending.Complete(submit);
            if (submit != SubmitResult.Ok)
                Publish(MeshMonitorEventKind.ProtocolError, peerRid: pending.TargetRid);
            return submit;
        }
        finally
        {
            pending.Dispose();
        }
    }

    private void CompleteOperation(
        PendingOperation pending,
        ZLinkServiceWireCodec.ReplyRecord reply,
        IReadOnlyList<Message> receivedParts
    )
    {
        MeshRecordPayload? completion = null;
        bool decoded;
        if (pending.Kind == MeshOperationKind.ActorCreate)
        {
            decoded = ZLinkServiceWireCodec.TryDecodeActorCreateReply(
                reply,
                _meshName,
                out var actorCreateCompletion,
                out _
            );
            completion = actorCreateCompletion;
        }
        else if (pending.Kind == MeshOperationKind.ActorJoin)
        {
            // Canonical command 28 owns a Core request window. Its command-20
            // terminal is consumed only by that native request's reply leg,
            // never as an independently routed service-wire message.
            decoded = false;
        }
        else
        {
            decoded = ZLinkServiceWireCodec.TryDecodeUserSpotReply(
                reply,
                pending.Kind,
                out completion,
                out _
            );
        }
        var result = (RequestResult)reply.TerminalResult;
        var failure = checked((int)reply.FailureCode);
        Message[] parts = Array.Empty<Message>();
        if (decoded)
        {
            if (result == RequestResult.Ok && receivedParts.Count == 2)
                decoded = ZLinkApplicationPayloadEnvelopeCodec.TryDecodeFrameworkMultipart(
                    receivedParts[1],
                    out parts
                );
            else
                decoded = receivedParts.Count == 1;
        }
        if (!decoded)
        {
            result = RequestResult.ProtocolError;
            failure = (int)ServiceWireConstants.FrameworkErrorCode.RequestProtocolError;
            completion = null;
        }

        if (
            !TryRemoveOperation(
                new KeyValuePair<ulong, PendingOperation>(pending.OperationId.Low, pending)
            )
        )
        {
            DisposeParts(parts);
            return;
        }
        pending.Complete();
        EnqueueCompletion(
            pending.OperationId,
            pending.Kind,
            (int)result,
            failure,
            parts,
            completion
        );
    }

    private bool IsNativeRequestReplyTerminal(ulong correlation) =>
        _operations.TryGetValue(correlation, out var pending)
        && pending.Kind
            is MeshOperationKind.ActorJoin
                or MeshOperationKind.UserSpotCreate
                or MeshOperationKind.UserSpotClose
                or MeshOperationKind.ActorCreate
                or MeshOperationKind.InstanceSpotRequest;

    private void ProcessReplyRelayAck(
        RoutingId sourceNodeRid,
        ulong sourceGeneration,
        ZLinkServiceWireCodec.ReplyRelayAckRecord ack
    )
    {
        var key = PendingReplyRelayKey.Create(sourceNodeRid, ack);
        if (!_pendingReplyRelays.TryGetValue(key, out var pending))
            return;
        if (
            !IsExactReplyRelayAckSource(
                sourceNodeRid,
                sourceGeneration,
                pending.ExpectedSource,
                ack.RequestSource
            )
        )
            return;
        pending.Completion.TrySetResult(ack);
    }

    internal static bool IsExactReplyRelayAckSource(
        RoutingId authenticatedSourceRid,
        ulong authenticatedSourceGeneration,
        ZLinkServiceWireCodec.RequestSourceFence expectedSource,
        ZLinkServiceWireCodec.RequestSourceFence acknowledgedSource
    ) =>
        acknowledgedSource == expectedSource
        && acknowledgedSource.NodeRid == authenticatedSourceRid
        && acknowledgedSource.NodeGeneration == authenticatedSourceGeneration;

    internal static bool IsReplyRelayPayloadAllowed(uint terminalResult, int payloadPartCount) =>
        payloadPartCount is 0 or 1 && (terminalResult == 0 || payloadPartCount == 0);

    private void ProcessReplyRelay(
        RoutingId sourceNodeRid,
        ulong sourceGeneration,
        ZLinkServiceWireCodec.ReplyRelayRecord relay,
        IReadOnlyList<Message> receivedParts
    )
    {
        var target = RunState(() => _relocationReplyRelayTarget);
        Message[] payload;
        if (receivedParts.Count == 1)
            payload = [];
        else if (
            !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeFrameworkMultipart(
                receivedParts[1],
                out payload
            )
        )
        {
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceNodeRid);
            return;
        }
        if (target is null || sourceGeneration == 0)
        {
            DisposeParts(payload);
            return;
        }
        if (
            !RunInboundOperation(() =>
                ProcessReplyRelayAsync(target, sourceNodeRid, sourceGeneration, relay, payload)
            )
        )
            DisposeParts(payload);
    }

    private async Task ProcessReplyRelayAsync(
        IRelocationReplyRelayTarget target,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        ZLinkServiceWireCodec.ReplyRelayRecord relay,
        IReadOnlyList<Message> payload
    )
    {
        try
        {
            var ack = await target
                .RelayAsync(
                    relay,
                    sourceNodeRid,
                    sourceNodeGeneration,
                    payload,
                    _stop?.Token ?? CancellationToken.None
                )
                .ConfigureAwait(false);
            if (ack is { } accepted)
            {
                var delivered = await SendServiceTerminalAsync(
                        sourceNodeRid,
                        [ZLinkServiceWireCodec.EncodeReplyRelayAck(accepted)]
                    )
                    .ConfigureAwait(false);
                if (!delivered)
                    Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceNodeRid);
            }
        }
        catch (OperationCanceledException) when (_stop?.IsCancellationRequested == true) { }
        catch
        {
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceNodeRid);
        }
    }

    private void CompleteLocalOperation(ulong correlation, IReadOnlyList<Message> replyParts)
    {
        if (!_operations.TryGetValue(correlation, out var pending))
            return;
        CompleteManagedOperation(
            pending,
            RequestResult.Ok,
            0,
            ZLinkRawRouterServicePort.CreateMessages(replyParts, static part => Message.From(part))
        );
    }

    private bool IndexOperationDeadline(PendingOperation operation)
    {
        var previousWaitDeadline = ReadOperationWaitDeadline();
        _operationDeadlines.Register(operation, _deadlineClock.Elapsed.Ticks);
        Volatile.Write(ref _nextDeadlineVisitTicks, _operationDeadlines.NextVisit);
        return TimeSpan.FromTicks(_operationDeadlines.NextVisit) < previousWaitDeadline;
    }

    private void UnlinkOperationDeadline(PendingOperation operation) =>
        _operationDeadlines.Remove(operation);

    internal TimeSpan ReadOperationWaitDeadline()
    {
        var pollDeadline = TimeSpan.MaxValue;
        var activity = Volatile.Read(ref _admissionActivityTicks);
        if (activity != NoAdmissionActivityTicks)
        {
            var admissionDeadline =
                TimeSpan.FromTicks(activity) + ZLinkServiceLiveness.ProbeInterval;
            if (admissionDeadline < pollDeadline)
                pollDeadline = admissionDeadline;
        }
        var deadline = TimeSpan.FromTicks(Volatile.Read(ref _nextDeadlineVisitTicks));
        return deadline < pollDeadline ? deadline : pollDeadline;
    }

    private bool VisitOperationDeadline(PendingOperation current, long now)
    {
        if (
            !_operations.TryGetValue(current.OperationId.Low, out var active)
            || !ReferenceEquals(current, active)
        )
        {
            UnlinkOperationDeadline(current);
            return false;
        }
        if (current.Deadline.Ticks > now)
            return true;
        if (
            !_operations.TryRemove(
                new KeyValuePair<ulong, PendingOperation>(current.OperationId.Low, current)
            )
        )
            return false;
        UnlinkOperationDeadline(current);
        current.Complete();
        if (
            !current.DispatchCompletion(
                new ManagedRequestCompletion(RequestResult.TimedOut, Array.Empty<Message>())
            )
        )
            EnqueueCompletion(
                current.OperationId,
                current.Kind,
                (int)RequestResult.TimedOut,
                0,
                Array.Empty<Message>()
            );
        return false;
    }

    private bool DeadlineBudgetSpent() =>
        (_deadlineClock.Elapsed - _deadlineVisitStartedAt).TotalMilliseconds
        >= ZLinkReceiveBatchBudget.MaximumMilliseconds;

    // Index visits and terminal publication share one owner turn and time budget.
    internal TimeSpan ExpireOperations() => AwaitStateLane(ExpireOperationsAsync());

    internal ValueTask<TimeSpan> ExpireOperationsAsync()
    {
        var now = _deadlineClock.Elapsed;
        if (now.Ticks >= Volatile.Read(ref _nextDeadlineVisitTicks))
            return _operationLane.RunAsync(_expireOperations);
        var waitUntil = TimeSpan.FromTicks(Volatile.Read(ref _nextDeadlineVisitTicks));
        var activity = Volatile.Read(ref _admissionActivityTicks);
        if (activity != NoAdmissionActivityTicks)
        {
            var admissionDeadline =
                TimeSpan.FromTicks(activity) + ZLinkServiceLiveness.ProbeInterval;
            if (admissionDeadline < waitUntil)
                waitUntil = admissionDeadline;
        }
        if (waitUntil == TimeSpan.MaxValue)
            return new(Timeout.InfiniteTimeSpan);
        var remaining = waitUntil - now;
        return new(remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero);
    }

    private TimeSpan ExpireOperationsUnderOwner()
    {
        _deadlineVisitStartedAt = _deadlineClock.Elapsed;
        _operationDeadlines.Visit(
            _deadlineVisitStartedAt.Ticks,
            VisitOperationDeadline,
            DeadlineBudgetSpent
        );
        Volatile.Write(ref _nextDeadlineVisitTicks, _operationDeadlines.NextVisit);
        var waitUntil = ReadOperationWaitDeadline();
        if (waitUntil == TimeSpan.MaxValue)
            return Timeout.InfiniteTimeSpan;
        var remaining = waitUntil - _deadlineClock.Elapsed;
        return remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero;
    }

    private void EnqueueCompletion(
        MeshOperationId operationId,
        MeshOperationKind operationKind,
        int result,
        int failure,
        IReadOnlyList<Message> parts,
        MeshRecordPayload? kindData = null,
        bool publishEvent = true,
        ZlinkSubmitException? submitFailure = null
    )
    {
        var completionRecord = new MeshReceiveRecord(
            MeshRecordKind.Completion,
            MeshReadyDomains.Infrastructure,
            default,
            string.Empty,
            0,
            default,
            operationId,
            operationKind,
            null,
            null,
            null,
            0,
            parts.Count,
            result,
            failure,
            kindData,
            submitFailure: submitFailure
        );
        completionRecord.ApplicationPayloadBytes = SumParts(parts, 1);
        var terminal = Volatile.Read(ref _completionHandler);
        if (terminal is null || !terminal(completionRecord, parts))
        {
            // Registered Framework operations transfer directly from this
            // context to their reserved dispatcher slot. Raw-service operations
            // have no table entry and keep the diagnostic pull contract.
            var queued = new QueuedRecord(
                completionRecord,
                parts,
                GetApplicationPayloadBytes(completionRecord)
            );
            if (!TryEnqueueInfrastructureCompletion(queued))
                queued.Dispose();
        }
        if (publishEvent)
            Publish(
                MeshMonitorEventKind.OperationCompleted,
                operationId: operationId,
                resultCode: result,
                failureErrno: failure
            );
    }

    private bool TryEnqueueInfrastructureCompletion(QueuedRecord queued)
    {
        var mailbox = _ownedMailboxes.GetOrAdd(
            MailboxKey.ForNode(MeshReadyDomains.Infrastructure),
            static (key, node) => node.CreateOwnedMailbox(key),
            this
        );
        return mailbox.TryEnqueue(queued);
    }

    private static IDisposable AttachApplicationAdmission(
        IDisposable payloadOwner,
        ZLinkApplicationJobQueueLease? admission
    ) =>
        admission is null
            ? payloadOwner
            : new ZLinkApplicationJobQueueRecordOwner(payloadOwner, admission);

    private void EnqueueLocalApplication(
        MailboxKey key,
        MeshReceiveRecord record,
        IReadOnlyList<Message> parts,
        PendingOperation? operation,
        IDisposable? payloadOwner,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        var terminal = operation?.Token ?? CancellationToken.None;
        CancellationToken shutdown;
        try
        {
            shutdown = _stop?.Token ?? CancellationToken.None;
        }
        catch (ObjectDisposedException)
        {
            DisposeParts(parts);
            payloadOwner?.Dispose();
            throw;
        }
        var cancellation = operation is null
            ? null
            : CancellationTokenSource.CreateLinkedTokenSource(terminal, shutdown);
        var cancellationToken = cancellation?.Token ?? shutdown;
        var transferred = false;
        // Register on the submitting turn; the queue posts publications in
        // grant order without waiting for the destination lane.
        var acquisition = _applicationJobQueue!.AcquireAndPostAsync(
            cancellationToken,
            _operationLane,
            admission =>
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    admission.Dispose();
                    return;
                }
                var owner = new ZLinkApplicationJobQueueRecordOwner(payloadOwner, admission);
                transferred = true;
                EnqueueOwned(
                    key,
                    record,
                    parts,
                    admitApplication: true,
                    payloadOwner: owner,
                    requestAdmission: requestAdmission
                );
            },
            ZLinkApplicationJobOrigin.Local,
            terminal
        );
        _ = FinishAdmissionAsync();

        async Task FinishAdmissionAsync()
        {
            try
            {
                await acquisition.ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
            catch (ObjectDisposedException) when (shutdown.IsCancellationRequested) { }
            finally
            {
                if (!transferred)
                {
                    DisposeParts(parts);
                    payloadOwner?.Dispose();
                }
                cancellation?.Dispose();
            }
        }
    }

    private bool EnqueueOwned(
        MailboxKey key,
        MeshReceiveRecord record,
        IReadOnlyList<Message> parts,
        bool admitApplication = false,
        IDisposable? payloadOwner = null,
        ZLinkRequestAdmission? requestAdmission = null,
        PendingOperation? sourceOperation = null
    )
    {
        if (
            record.Domain == MeshReadyDomains.Application
            && !admitApplication
            && _applicationJobQueue is not null
        )
        {
            var operation = sourceOperation;
            if (operation is null)
                _operations.TryGetValue(record.OperationId.Low, out operation);
            if (
                operation is null
                && record.OperationId.Low != 0
                && record.Kind
                    is MeshRecordKind.SpotRequest
                        or MeshRecordKind.ActorRequest
                        or MeshRecordKind.SpotControl
            )
            {
                DisposeParts(parts);
                payloadOwner?.Dispose();
                return true;
            }
            EnqueueLocalApplication(key, record, parts, operation, payloadOwner, requestAdmission);
            return true;
        }
        var payloadBytes = GetApplicationPayloadBytes(record);
        record.ApplicationPayloadBytes = payloadBytes;
        var queued = new QueuedRecord(record, parts, payloadBytes, payloadOwner);
        try
        {
            var mailbox = _ownedMailboxes.GetOrAdd(
                key,
                static (key, node) => node.CreateOwnedMailbox(key),
                this
            );
            if (
                admitApplication
                && payloadOwner
                    is ZLinkApplicationJobQueueRecordOwner { Admission: { } applicationAdmission }
            )
                applicationAdmission.MarkQueued();
            if (!mailbox.TryEnqueue(queued))
            {
                RecordInboundBackpressureDrop(record.Kind);
                queued.Dispose();
                Publish(MeshMonitorEventKind.Backpressured);
                return false;
            }
            requestAdmission?.Complete();
            return true;
        }
        catch
        {
            queued.Dispose();
            throw;
        }
    }

    private static ulong GetApplicationPayloadBytes(MeshReceiveRecord record) =>
        record.ApplicationPayloadBytes
        ?? throw new InvalidOperationException(
            "Queued mesh records must carry application payload bytes."
        );

    private static ulong SumParts(IReadOnlyList<Message> parts, int firstPart)
    {
        var total = 0UL;
        for (var index = Math.Min(firstPart, parts.Count); index < parts.Count; index++)
        {
            var size = (ulong)Math.Max(parts[index].Size, 0);
            if (size > ulong.MaxValue - total)
                return ulong.MaxValue;
            total += size;
        }
        return total;
    }

    private static ulong SumParts(ZLinkMultipartPayloadView parts, int firstPart)
    {
        var total = 0UL;
        for (var index = Math.Min(firstPart, parts.Count); index < parts.Count; index++)
        {
            var size = checked((ulong)parts.GetSpan(index).Length);
            if (size > ulong.MaxValue - total)
                return ulong.MaxValue;
            total += size;
        }
        return total;
    }

    private OwnedMailbox CreateOwnedMailbox(MailboxKey key) =>
        new(
            RecordOwnedRecordEnqueued,
            RecordOwnedRecordDequeued,
            () =>
            {
                if (_readyMailboxes.TryAdd(key, true))
                    SignalReadyIfNeeded();
            },
            recordsRemain =>
            {
                if (recordsRemain)
                    _readyMailboxes[key] = true;
                else
                    _readyMailboxes.TryRemove(key, out _);
            },
            SignalReadyIfNeeded
        );

    private void RecordOwnedRecordEnqueued(ulong pendingBytes)
    {
        Interlocked.Increment(ref _queuedMessages);
        Interlocked.Add(ref _queuedBytes, checked((long)pendingBytes));
    }

    private void RecordOwnedRecordDequeued(ulong pendingBytes)
    {
        Interlocked.Decrement(ref _queuedMessages);
        Interlocked.Add(ref _queuedBytes, -checked((long)pendingBytes));
    }

    private void RecordInboundBackpressureDrop(MeshRecordKind kind)
    {
        var classification = kind switch
        {
            MeshRecordKind.NodeSend => ("node", "send"),
            MeshRecordKind.ChannelSend => ("channel", "send"),
            MeshRecordKind.SpotSend => ("spot", "send"),
            MeshRecordKind.ActorSend => ("actor", "send"),
            _ => default,
        };
        if (classification == default)
            return;
        ZLinkRuntimeMetrics.RecordMessageDropped(
            _meshName,
            classification.Item1,
            classification.Item2,
            "backpressure"
        );
    }

    private void SignalReadyIfNeeded()
    {
        if (
            Volatile.Read(ref _queuedMessages) == 0
            || Interlocked.CompareExchange(ref _readyPosted, 1, 0) != 0
        )
            return;
        _readyHandler?.Invoke(MeshReadyDomains.All);
    }

    internal (
        bool Selected,
        RoutingId TargetRid,
        RoutingId PhysicalRid,
        SubmitResult Failure,
        string FailureReason,
        bool Wait,
        Task Changed
    ) TrySelectChannelTarget(string channelName) =>
        AwaitStateLane(TrySelectChannelTargetAsync(channelName));

    private ValueTask<(
        bool Selected,
        RoutingId TargetRid,
        RoutingId PhysicalRid,
        SubmitResult Failure,
        string FailureReason,
        bool Wait,
        Task Changed
    )> TrySelectChannelTargetAsync(string channelName) =>
        _lane.RunAsync(() =>
        {
            if (_channelSelection.TrySelect(channelName, out var targetRid))
                return (
                    Selected: true,
                    TargetRid: targetRid,
                    PhysicalRid: RequireDirectPeer(targetRid).PhysicalRoutingId,
                    Failure: default(SubmitResult),
                    FailureReason: string.Empty,
                    Wait: false,
                    Changed: Task.CompletedTask
                );
            var failure = ChannelSelectionFailureResultUnderLock(channelName);
            var failureReason = ChannelSelectionFailureReasonUnderLock(channelName);
            // Only a first admission epoch can make this request selectable.
            // A known peer that lost its route is already Unavailable.
            var wait = CanChannelTargetStillMaterializeUnderLock(channelName);
            return (
                Selected: false,
                TargetRid: default(RoutingId),
                PhysicalRid: default(RoutingId),
                Failure: failure,
                FailureReason: failureReason,
                Wait: wait,
                Changed: wait ? _channelSelectionChanged.Task : Task.CompletedTask
            );
        });

    internal async ValueTask<(
        RoutingId TargetRid,
        RoutingId PhysicalRid
    )> WaitForChannelTargetAsync(
        string channelName,
        Task terminal,
        CancellationToken cancellationToken
    )
    {
        while (true)
        {
            var selected = await TrySelectChannelTargetAsync(channelName).ConfigureAwait(false);
            if (selected.Selected)
                return (selected.TargetRid, selected.PhysicalRid);
            cancellationToken.ThrowIfCancellationRequested();
            if (terminal.IsCompleted)
            {
                await terminal.ConfigureAwait(false);
                return default;
            }
            if (!selected.Wait)
                throw new ZlinkSubmitException(
                    RecordChannelSelectionFailure(
                        channelName,
                        selected.Failure,
                        selected.FailureReason
                    ) switch
                    {
                        SubmitResult.Terminated => ZlinkSubmitException.ErrorCode.Terminated,
                        SubmitResult.NotConnected => ZlinkSubmitException.ErrorCode.NotConnected,
                        _ => ZlinkSubmitException.ErrorCode.NotFound,
                    }
                );
            await Task.WhenAny(selected.Changed, terminal).ConfigureAwait(false);
        }
    }

    //  Spec 08 §7 treats a ChannelName with no selectable target as NotFound.
    //  A weight-zero or draining member is excluded before submission, so it
    //  is not a transport connection failure. The declaration check is kept
    //  separately for monitoring and failure metrics.
    // The selection turn already decided the failure and its reason.
    private SubmitResult RecordChannelSelectionFailure(
        string channelName,
        SubmitResult failure,
        string reason
    )
    {
        ZLinkRuntimeMetrics.RecordChannelSelectionFailure(_meshName, channelName, reason);
        return failure;
    }

    private SubmitResult ChannelSelectionFailureResultUnderLock(string channelName) =>
        ChannelSelectionFailureReasonUnderLock(channelName) switch
        {
            "draining" => SubmitResult.Terminated,
            "not_ready" => SubmitResult.NotConnected,
            _ => SubmitResult.NotFound,
        };

    private bool CanChannelTargetStillMaterializeUnderLock(string channelName) =>
        _peersByIntent.Values.Any(intent =>
            intent.ResolvedRid.IsEmpty
            && (intent.ExpectedRid is null || !_peersByRid.ContainsKey(intent.ExpectedRid.Value))
        );

    private string ChannelSelectionFailureReasonUnderLock(string channelName)
    {
        if (_state == MeshNodeState.Draining)
            return "draining";
        //  Spec 08 §3.2 step 4 removes a weight-zero target from selection,
        //  but the target remains a declared member for monitoring and
        //  connection intent reconciliation. A previously admitted peer
        //  that is now connecting is a known target whose route is not
        //  ready, so it maps to Unavailable instead of NotFound.
        if (!_channelSelection.IsDeclared(channelName))
            return "no_member";
        return _peersByRid.Values.Any(peer =>
            !peer.Admitted && peer.Channels.ContainsKey(channelName)
        )
            ? "not_ready"
            : "no_target";
    }

    internal void RebuildChannelSelectionPlansUnderLock()
    {
        _channelSelection.PrepareRouterTargets(_peersByRid);
        var channelNames = new HashSet<string>(StringComparer.Ordinal);
        // RouteMesh selects an admitted remote Server. The local Server role
        // advertises membership but is never a candidate for its own route.
        // Keep peer declarations, including the last admitted declaration on
        // a connection that is currently being re-established. This preserves
        // the known-target distinction for Unavailable while still keeping
        // only admitted peers as actual selection candidates.
        foreach (var peer in _peersByRid.Values)
            channelNames.UnionWith(peer.Channels.Keys);
        _channelSelection.Rebuild(channelNames, BuildChannelTargetsUnderLock);
        SignalChannelSelectionChangedUnderLock();
    }

    private void SignalChannelSelectionChangedUnderLock()
    {
        var previous = _channelSelectionChanged;
        _channelSelectionChanged = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        previous.TrySetResult();
    }

    private ZLinkMeshChannelTarget[] BuildChannelTargetsUnderLock(string channelName)
    {
        var targets = new List<ZLinkMeshChannelTarget>();
        foreach (var peer in _peersByRid.Values)
        {
            if (
                !peer.Admitted
                || peer.State == MeshPeerState.Draining
                || !peer.Channels.TryGetValue(channelName, out var weight)
                || weight == 0
            )
                continue;
            targets.Add(new ZLinkMeshChannelTarget(peer.RoutingId, checked((int)weight)));
        }
        return targets
            .OrderBy(static target => target.SelectionKey, StringComparer.Ordinal)
            .ToArray();
    }

    private void ConnectPeerCore(ZLinkMeshConnectionIntent intent)
    {
        ConnectPeerTransport(intent);
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"mesh_peer_connect local={_routingId} peer={ZLinkFrameworkDebugLog.OrAbsent(intent.ExpectedRid)} endpoint={intent.Endpoint} intent={intent.Id}"
        );
        Publish(MeshMonitorEventKind.PeerConnecting, peerRid: intent.ExpectedRid ?? default);
    }

    private void ConnectPeerTransport(ZLinkMeshConnectionIntent intent)
    {
        lock (_socketGate)
        {
            var socket = _socket!;
            if (intent.ExpectedRid is { } expectedRid)
                socket.Options.SetConnectRoutingId(expectedRid);
            socket.Connect(intent.Endpoint);
        }
    }

    private void SendAdmission(Peer peer, ServiceWireConstants.Command command)
    {
        if (_lane.IsOnLane)
        {
            SendAdmissionCore(peer, command);
            return;
        }
        RunState(() => SendAdmissionCore(peer, command));
    }

    // The Admit answers the Hello on the physical source pair that delivered it, in the
    // admission turn of that route. A failed submit leaves the next attempt to the source's
    // Hello retry.
    private void SubmitAdmissionResponseUnderLock(Peer peer, SendOperation? response)
    {
        if (response is null || _socket is null)
            return;
        var hello = RunInboundOperationState(() =>
            AdmissionDescriptor(
                AdmissionExchangeUnderLock(peer.PhysicalRoutingId, peer.RouteGeneration)
            )
        );
        // Crossed HELLOs describe the same admission exchange. A newer local
        // descriptor is published by the existing UPDATE path after ADMIT.
        var descriptor = ZLinkServiceWireCodec.EncodeRouteAdmission(
            ServiceWireConstants.Command.Admit,
            hello
        );
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"mesh_peer_admission_sent local={_routingId} target={peer.RoutingId} command={ServiceWireConstants.Command.Admit} endpoint={_advertisedEndpoint} lifecycle={_lifecycleGeneration} revision={hello.DescriptorRevision}"
        );
        _ = TrySendExactControlAsync(response, descriptor, _stop?.Token ?? CancellationToken.None);
    }

    private void SendAdmissionCore(Peer peer, ServiceWireConstants.Command command)
    {
        if (_socket is null)
            return;
        var target = peer.PhysicalRoutingId;
        if (target.IsEmpty)
            return;
        if (
            command == ServiceWireConstants.Command.Update
            && RunInboundOperationState(() =>
                _controlSends.ContainsKey(
                    new ControlSendKey(
                        target,
                        peer.RouteGeneration,
                        ServiceWireConstants.Command.Hello
                    )
                )
            )
        )
            return;
        var descriptor = EncodeLocalAdmission(command);
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"mesh_peer_admission_sent local={_routingId} target={peer.RoutingId} command={command} endpoint={_advertisedEndpoint} lifecycle={_lifecycleGeneration} revision={_descriptorRevision}"
        );
        SendControl(target, peer.RouteGeneration, command, descriptor);
    }

    // The existing exchange owns the first outbound snapshot, including an ADMIT-first route.
    private ControlSendState AdmissionExchangeUnderLock(RoutingId target, ulong generation)
    {
        var key = new ControlSendKey(target, generation, ServiceWireConstants.Command.Hello);
        if (!_controlSends.TryGetValue(key, out var exchange))
        {
            exchange = new ControlSendState
            {
                Pending = EncodeLocalAdmission(ServiceWireConstants.Command.Hello),
            };
            if (NeedsHelloUnderLock(target, generation))
                _controlSends.Add(key, exchange);
        }
        return exchange;
    }

    private static ZLinkServiceWireCodec.AdmissionRecord AdmissionDescriptor(
        ControlSendState exchange
    )
    {
        if (exchange.HelloDescriptor is { } submitted)
            return submitted;
        if (
            !ZLinkServiceWireCodec.TryDecodeRouteAdmission(
                exchange.Pending!,
                out _,
                out var descriptor,
                out _
            )
        )
            throw new InvalidOperationException("The local admission descriptor is invalid.");
        return descriptor;
    }

    private byte[] EncodeLocalAdmission(ServiceWireConstants.Command command) =>
        ZLinkServiceWireCodec.EncodeRouteAdmission(
            command,
            _meshName,
            _advertisedEndpoint,
            _lifecycleGeneration,
            _descriptorRevision,
            _channels.ToDictionary(
                static entry => entry.Key.Value,
                static entry => entry.Value,
                StringComparer.Ordinal
            ),
            (byte)_objectRole,
            //  Spec 28 §567: draining node는 그 사실을 descriptor로 알려 새
            //  selection과 placement에서 빠진다. runtime-state.draining = 2.
            _state == MeshNodeState.Draining
                ? (byte)2
                : (byte)1,
            ZLinkServiceSecurityIdentity.Plaintext
        );

    private bool IsHelloOwnedByIntentUnderLock(
        ZLinkMeshConnectionIntent intent,
        RoutingId target
    ) =>
        intent.ExpectedRid == target
        || intent.ResolvedRid == target
        || intent.ExpectedRid is null
            && _selectedRoutes.GenerationOf(intent.ResolvedRid) == 0
            && _selectedRoutes.GenerationOf(target) != 0
            && !_peersByRid.ContainsKey(target);

    private static bool IsValidControlHead(ServiceWireConstants.Command command, byte[] head) =>
        TryGetInfrastructureControlCommand([head], out var encodedCommand)
        && encodedCommand == command
        && IsInfrastructureControlFrameShape(command, 1)
        && IsWithinInfrastructureControlBounds([head], command);

    private void RetireHelloSubmissions(RoutingId target, ulong? routeGeneration = null) =>
        RunInboundOperationState(() =>
        {
            foreach (
                var key in _controlSends
                    .Keys.Where(key =>
                        key.Command == ServiceWireConstants.Command.Hello
                        && key.Target == target
                        && (routeGeneration is null || key.RouteGeneration == routeGeneration)
                    )
                    .ToArray()
            )
                RemoveControlSendUnderLock(key);
        });

    private void RemoveControlSendUnderLock(ControlSendKey key)
    {
        _controlSends.Remove(key);
        if (
            key.Command == ServiceWireConstants.Command.Hello
            && !_controlSends.Keys.Any(key => key.Command == ServiceWireConstants.Command.Hello)
        )
            Volatile.Write(ref _admissionActivityTicks, NoAdmissionActivityTicks);
    }

    private bool SendControl(
        RoutingId target,
        ulong routeGeneration,
        ServiceWireConstants.Command command,
        byte[]? head
    )
    {
        if (
            head is null && routeGeneration == 0
            || head is not null && !IsValidControlHead(command, head)
        )
            return false;

        var key = new ControlSendKey(target, routeGeneration, command);
        ControlSendState? state;
        bool start;
        try
        {
            (ControlSendState? State, bool Start) PrepareSubmission() =>
                RunInboundOperationState(() =>
                {
                    if (_inboundOperationAdmissionClosed)
                        return ((ControlSendState?)null, false);
                    _controlSends.TryGetValue(key, out var current);
                    if (command == ServiceWireConstants.Command.Hello)
                    {
                        // ADMIT or route termination may have retired a due snapshot.
                        if (head is not null && current is null)
                            return ((ControlSendState?)null, false);
                        current ??= AdmissionExchangeUnderLock(target, routeGeneration);
                        if (current.HelloDescriptor is null)
                        {
                            current.HelloDescriptor = AdmissionDescriptor(current);
                            if (_admissionActivityTicks == NoAdmissionActivityTicks)
                            {
                                Volatile.Write(
                                    ref _admissionActivityTicks,
                                    _deadlineClock.Elapsed.Ticks
                                );
                                SignalReceiveOwner();
                            }
                        }
                        else if (head is null || current.Pending is null)
                            // Only a due management turn resubmits a completed HELLO.
                            return (current, false);
                        head = current.Pending;
                        current.Pending = null;
                        return (current, true);
                    }
                    if (current is not null)
                    {
                        // Core owns the outstanding submission; retain the newest signal.
                        current.Pending = head!;
                        return (current, false);
                    }
                    var created = new ControlSendState();
                    _controlSends.Add(key, created);
                    return (created, true);
                });
            (state, start) =
                command == ServiceWireConstants.Command.Hello && head is null
                    ? RunState(() =>
                    {
                        // The first HELLO and remote admission share the node turn.
                        if (!NeedsHelloUnderLock(target, routeGeneration))
                            return ((ControlSendState?)null, false);
                        return PrepareSubmission();
                    })
                    : PrepareSubmission();
        }
        catch (ObjectDisposedException)
        {
            return false;
        }

        if (state is null)
            return false;
        if (!start)
            return true;

        try
        {
            if (
                RunRoutedOperation(() =>
                    DrainControlSendAsync(key, state, head, _stop?.Token ?? CancellationToken.None)
                )
            )
            {
                start = false;
                return true;
            }
            return false;
        }
        finally
        {
            if (start)
                RunInboundOperationState(() =>
                {
                    if (
                        _controlSends.TryGetValue(key, out var current)
                        && ReferenceEquals(current, state)
                    )
                        RemoveControlSendUnderLock(key);
                });
        }
    }

    private async Task DrainControlSendAsync(
        ControlSendKey key,
        ControlSendState state,
        byte[] head,
        CancellationToken cancellationToken
    )
    {
        try
        {
            while (true)
            {
                await SendControlAttemptAsync(
                        key.Target,
                        key.RouteGeneration,
                        key.Command,
                        head,
                        cancellationToken
                    )
                    .ConfigureAwait(false);

                var next = RunInboundOperationState(() =>
                {
                    if (
                        !_controlSends.TryGetValue(key, out var current)
                        || !ReferenceEquals(current, state)
                    )
                        return null;
                    if (key.Command == ServiceWireConstants.Command.Hello)
                        return null;
                    var pending = state.Pending;
                    state.Pending = null;
                    if (pending is null)
                        RemoveControlSendUnderLock(key);
                    return pending;
                });
                if (next is null)
                    return;
                head = next;
            }
        }
        finally
        {
            RunInboundOperationState(() =>
            {
                if (
                    _controlSends.TryGetValue(key, out var current)
                    && ReferenceEquals(current, state)
                )
                {
                    if (key.Command == ServiceWireConstants.Command.Hello)
                        // Core completion returns the original bytes to the management owner.
                        state.Pending = head;
                    else
                        RemoveControlSendUnderLock(key);
                }
            });
        }
    }

    private async Task<bool> TrySendExactControlAsync(
        SendOperation exactSend,
        byte[] head,
        CancellationToken cancellationToken
    )
    {
        Message? message = null;
        try
        {
            message = Message.From(head);
            var admission = exactSend
                .Message(message)
                .Async(cancellationToken)
                .EnsureAcceptedAsync();
            if (admission.IsCanceled)
                return false;
            await admission.ConfigureAwait(false);
            return true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
        catch (ObjectDisposedException) { }
        catch (ZlinkSubmitException submit)
            when (submit.Result
                    is ZlinkSubmitException.ErrorCode.NotConnected
                        or ZlinkSubmitException.ErrorCode.NotFound
                        or ZlinkSubmitException.ErrorCode.Terminated
            ) { }
        catch (ZlinkException)
        {
            // Backpressure, NotAdmitted and local allocation/configuration
            // failures are not evidence that this exact route terminated.
            // Leave the response on the source pair; the remote Hello retry
            // owns another attempt.
        }
        finally
        {
            message?.Dispose();
        }
        return false;
    }

    internal bool HasCurrentControlTarget(
        RoutingId target,
        ulong routeGeneration,
        ServiceWireConstants.Command command
    ) =>
        RunState(() =>
            command == ServiceWireConstants.Command.Hello
                ? NeedsHelloUnderLock(target, routeGeneration)
                : _peersByRid.TryGetValue(target, out var peer)
                    && peer.RouteGeneration == routeGeneration
        );

    private async Task<bool> SendControlAttemptAsync(
        RoutingId target,
        ulong routeGeneration,
        ServiceWireConstants.Command command,
        byte[] head,
        CancellationToken cancellationToken
    )
    {
        var current = HasCurrentControlTarget(target, routeGeneration, command);
        if (!current)
            return false;

        try
        {
            await SendRoutedAsync(target, [head], cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
        catch (ObjectDisposedException) { }
        catch (ZlinkException) { }
        return false;
    }

    private readonly record struct ControlSendKey(
        RoutingId Target,
        ulong RouteGeneration,
        ServiceWireConstants.Command Command
    );

    private sealed class ControlSendState
    {
        internal ZLinkServiceWireCodec.AdmissionRecord? HelloDescriptor { get; set; }
        internal byte[]? Pending { get; set; }
    }

    private bool TryScheduleRoutedSend(
        RoutingId target,
        IReadOnlyList<ReadOnlyMemory<byte>> parts,
        Action<Exception>? failureObserver = null
    )
    {
        try
        {
            var scheduled = RunRoutedOperation(async () =>
            {
                await SendRoutedBestEffortAsync(
                        target,
                        parts,
                        _stop?.Token ?? CancellationToken.None,
                        failureObserver
                    )
                    .ConfigureAwait(false);
            });
            return scheduled;
        }
        catch (ObjectDisposedException)
        {
            return false;
        }
        catch (ZlinkException)
        {
            return false;
        }
        catch
        {
            throw;
        }
    }

    private async Task SendRoutedBestEffortAsync(
        RoutingId target,
        IReadOnlyList<ReadOnlyMemory<byte>> parts,
        CancellationToken cancellationToken,
        Action<Exception>? failureObserver = null
    )
    {
        try
        {
            await SendRoutedAsync(target, parts, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException error) when (cancellationToken.IsCancellationRequested)
        {
            failureObserver?.Invoke(error);
        }
        catch (ObjectDisposedException error)
        {
            failureObserver?.Invoke(error);
        }
        catch (ZlinkException error)
        {
            failureObserver?.Invoke(error);
        }
    }

    private async Task SendRoutedAsync(
        RoutingId target,
        IReadOnlyList<ReadOnlyMemory<byte>> parts,
        CancellationToken cancellationToken
    )
    {
        if (parts.Count == 0)
            throw new ArgumentException("A routed send requires at least one part.", nameof(parts));
        if (
            TryGetInfrastructureControlCommand(parts, out var command)
            && (
                parts.Count > MaxInfrastructureControlParts
                || !IsInfrastructureControlFrameShape(command, parts.Count)
                || !IsWithinInfrastructureControlBounds(parts, command)
                || !IsValidOptionalApplicationPayload(parts, command)
            )
        )
            throw new ArgumentException(
                "The infrastructure control record is invalid.",
                nameof(parts)
            );

        var messages = ZLinkRawRouterServicePort.CreateMessages(parts);
        try
        {
            Task admission;
            lock (_socketGate)
            {
                var socket = _socket;
                if (socket is null || _activeSocketGeneration != _lifecycleGeneration)
                    throw new ObjectDisposedException(nameof(ZLinkManagedMeshNode));
                var operation = socket.Send(target).Messages(messages);
                admission = operation.Async(cancellationToken).EnsureAcceptedAsync();
            }
            await admission.ConfigureAwait(false);
        }
        finally
        {
            DisposeParts(messages);
        }
    }

    private void RetireSourceMembershipNotices(RoutingId peerRid, ulong generation)
    {
        // Command 29 survives a Core route replacement within the same peer lifecycle.
        if (generation != 0)
            _canonicalRelocationTarget?.RetireSourceMembershipNotices(peerRid, generation);
    }

    private void RemovePeer(Peer peer)
    {
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"mesh_peer_remove local={_routingId} peer={peer.RoutingId} endpoint={ZLinkFrameworkDebugLog.OrAbsent(peer.Admission?.AdvertisedEndpoint)} state={peer.State}"
        );
        if (
            !peer.RoutingId.IsEmpty
            && _peersByRid.TryGetValue(peer.RoutingId, out var indexed)
            && ReferenceEquals(indexed, peer)
        )
            _peersByRid.Remove(peer.RoutingId);
        peer.Admitted = false;
        peer.State = MeshPeerState.Closed;
        RebuildChannelSelectionPlansUnderLock();
        Publish(MeshMonitorEventKind.PeerClosed, peerRid: peer.RoutingId);
    }

    private void DisconnectTransport(Peer peer, RoutingId physicalRoutingId)
    {
        lock (_socketGate)
        {
            if (!physicalRoutingId.IsEmpty)
                DisconnectPhysicalPeer(_socket!, physicalRoutingId);
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"mesh_peer_transport_disconnect local={_routingId} peer={peer.RoutingId} mode=rid physical={physicalRoutingId}"
            );
        }
    }

    internal static void DisconnectPhysicalPeer(IRouterSocket socket, RoutingId physicalRoutingId)
    {
        try
        {
            socket.DisconnectRid(physicalRoutingId);
        }
        catch (ZlinkConnectException error)
            when (error.Result == ZlinkConnectException.ErrorCode.NotFound) { }
    }

    private void DisconnectTransport(ZLinkMeshConnectionIntent intent)
    {
        if (_socket is null)
            return;
        try
        {
            lock (_socketGate)
                _socket.Disconnect(intent.Endpoint);
        }
        catch (ZlinkConnectException error)
            when (error.Result == ZlinkConnectException.ErrorCode.NotFound) { }
    }

    internal void Publish(
        MeshMonitorEventKind kind,
        RoutingId peerRid = default,
        string channelName = "",
        MeshOperationId operationId = default,
        int resultCode = 0,
        int failureErrno = 0
    )
    {
        var snapshot = Volatile.Read(ref _monitorState);
        var (monitors, state) = (snapshot.Item1, snapshot.Item2);
        foreach (var monitor in monitors)
            monitor.Publish(
                kind,
                state,
                peerRid,
                channelName,
                operationId,
                resultCode,
                failureErrno
            );
    }

    private void ThrowIfStarted()
    {
        RunState(() =>
        {
            ThrowIfDisposed();
            if (_state != MeshNodeState.Created)
                throw new InvalidOperationException("The MeshNode has already started.");
        });
    }

    private void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(IsDisposing, this);

    private T RunState<T>(Func<T> operation) => AwaitStateLane(_lane.RunAsync(operation));

    private void RunState(Action operation) => AwaitStateLane(_lane.RunAsync(operation));

    private T RunOperation<T>(Func<T> operation) =>
        AwaitStateLane(_operationLane.RunAsync(operation));

    private void RunOperation(Action operation) =>
        AwaitStateLane(_operationLane.RunAsync(operation));

    private T RunInboundOperationState<T>(Func<T> operation) =>
        AwaitStateLane(_inboundOperationLane.RunAsync(operation));

    private void RunInboundOperationState(Action operation) =>
        AwaitStateLane(_inboundOperationLane.RunAsync(operation));

    private void RunRemoteUserSpotState(Action operation) =>
        AwaitStateLane(_remoteUserSpotLane.RunAsync(operation));

    private void RunRemoteActorCreateState(Action operation) =>
        AwaitStateLane(_remoteActorCreateLane.RunAsync(operation));

    private void RegisterRemoteUserSpotOperation(
        RemoteUserSpotOperationKey key,
        RemoteUserSpotInvocation candidate,
        out RemoteUserSpotInvocation invocation
    )
    {
        var result = AwaitStateLane(
            _remoteUserSpotLane.RunAsync(() =>
            {
                if (_remoteUserSpotOperations.TryGetValue(key, out var current))
                    return current;
                _remoteUserSpotOperations[key] = candidate;
                return candidate;
            })
        );
        invocation = result;
    }

    private void RegisterRemoteActorCreateOperation(
        RemoteActorCreateOperationKey key,
        RemoteActorCreateInvocation candidate,
        out RemoteActorCreateInvocation invocation
    )
    {
        var result = AwaitStateLane(
            _remoteActorCreateLane.RunAsync(() =>
            {
                if (_remoteActorCreateOperations.TryGetValue(key, out var current))
                    return current;
                _remoteActorCreateOperations[key] = candidate;
                return candidate;
            })
        );
        invocation = result;
    }

    private static void StartDetached(Func<Task> operation)
    {
        using (ExecutionContext.SuppressFlow())
            _ = Task.Run(operation);
    }

    private static ulong NewNonZeroToken()
    {
        // Bounded to [1, long.MaxValue] to satisfy the wire schema's
        // nonzero-u64 range (frozen at 2^63-1 for signed-language interop).
        Span<byte> bytes = stackalloc byte[sizeof(ulong)];
        ulong value;
        do
        {
            RandomNumberGenerator.Fill(bytes);
            value = BinaryPrimitives.ReadUInt64BigEndian(bytes);
        } while (value is 0 or > long.MaxValue);
        return value;
    }

    private ulong NextAuthorityOwnerGeneration()
    {
        var generation = Interlocked.Increment(ref _nextAuthorityOwnerGeneration);
        if (generation == 0 || generation > long.MaxValue)
            throw new InvalidOperationException(
                "The authority owner generation space was exhausted."
            );
        return generation;
    }

    // The operation id is a counter only (spec 06 §4 C3): no other lane state
    // takes part in its allocation.
    private MeshOperationId NextStandaloneOperationId()
    {
        var low = Interlocked.Increment(ref _nextOperation);
        if (low == 0)
            throw new InvalidOperationException("The operation id space was exhausted.");
        return new MeshOperationId(_lifecycleGeneration, low);
    }

    private static void ValidateObservedAuthority(
        RoutingId targetNodeRid,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration
    )
    {
        if (targetNodeRid.IsEmpty)
            throw new ArgumentException(
                "The observed owner node routing id is required.",
                nameof(targetNodeRid)
            );
        // Internal route fences carry the native ulong generation space.
        // Local issuance (see NewNonZeroToken) is bounded to
        // [1, long.MaxValue] to satisfy the wire schema's nonzero-u64
        // range. Acceptance here stays permissive across the full ulong
        // range to tolerate values issued before this bound existed, or by
        // a peer whose own issuance is not bounded the same way.
        if (objectGeneration == 0)
            throw new ArgumentOutOfRangeException(nameof(objectGeneration));
        if (authorityOwnerGeneration == 0)
            throw new ArgumentOutOfRangeException(nameof(authorityOwnerGeneration));
        if (ownerLeaseGeneration == 0)
            throw new ArgumentOutOfRangeException(nameof(ownerLeaseGeneration));
    }

    private static long Add(long timestamp, TimeSpan duration)
    {
        var delta = (long)Math.Ceiling(duration.TotalSeconds * Stopwatch.Frequency);
        return checked(timestamp + delta);
    }

    private readonly record struct ObservedSpotAuthorityKey(RoutingId NodeRid, string SpotId);

    private readonly record struct ObservedActorAuthorityKey(RoutingId NodeRid, string ActorId);

    private readonly record struct ObservedAuthority(
        ulong TargetNodeGeneration,
        ulong AuthorityOwnerGeneration,
        ulong OwnerLeaseGeneration
    );

    private readonly record struct ActorSnapshot(
        ActorRef Ref,
        string SpotId,
        ulong SpotGeneration,
        ulong MembershipEpoch
    );

    private sealed class ManagedActor(
        ActorRef actorRef,
        string spotId,
        ulong spotGeneration,
        ulong membershipEpoch,
        ulong authorityOwnerGeneration
    )
    {
        private readonly ZLinkStateLane _lane = new();
        private long _sequence;
        private bool _draining;
        private ActorBinding? _binding;
        private string _spotId = spotId;
        private ulong _spotGeneration = spotGeneration;
        private ulong _membershipEpoch = membershipEpoch;
        private ulong _authorityOwnerGeneration = authorityOwnerGeneration;

        internal ActorRef Ref { get; } = actorRef;
        internal string SpotId => AwaitStateLane(_lane.RunAsync(() => _spotId));
        internal ulong SpotGeneration => AwaitStateLane(_lane.RunAsync(() => _spotGeneration));
        internal ulong MembershipEpoch => AwaitStateLane(_lane.RunAsync(() => _membershipEpoch));
        internal ulong AuthorityOwnerGeneration =>
            AwaitStateLane(_lane.RunAsync(() => _authorityOwnerGeneration));
        internal bool Draining
        {
            get { return AwaitStateLane(_lane.RunAsync(() => _draining)); }
        }
        internal ActorBinding? Binding
        {
            get { return AwaitStateLane(_lane.RunAsync(() => _binding)); }
        }

        internal void SetAuthorityOwnerGeneration(ulong value)
        {
            if (value == 0)
                throw new ArgumentOutOfRangeException(nameof(value));
            AwaitStateLane(_lane.RunAsync(() => _authorityOwnerGeneration = value));
        }

        internal ActorLocation Location =>
            AwaitStateLane(
                _lane.RunAsync(() =>
                    new ActorLocation(Ref, _spotId, _spotGeneration, _membershipEpoch)
                )
            );

        internal ActorSnapshot Snapshot()
        {
            return AwaitStateLane(
                _lane.RunAsync(() =>
                    new ActorSnapshot(Ref, _spotId, _spotGeneration, _membershipEpoch)
                )
            );
        }

        internal ulong NextSequence() => checked((ulong)Interlocked.Increment(ref _sequence));

        internal bool TryDrain()
        {
            return AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    if (_draining)
                        return false;
                    _draining = true;
                    _binding = null;
                    return true;
                })
            );
        }

        internal bool TryMove(
            ActorSnapshot expected,
            string targetSpotId,
            ulong targetSpotGeneration
        )
        {
            return AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    if (
                        _draining
                        || _spotId != expected.SpotId
                        || _spotGeneration != expected.SpotGeneration
                        || _membershipEpoch != expected.MembershipEpoch
                    )
                        return false;
                    _spotId = targetSpotId;
                    _spotGeneration = targetSpotGeneration;
                    _membershipEpoch = checked(_membershipEpoch + 1);
                    return true;
                })
            );
        }

        internal ulong Bind(ZLinkManagedStreamSessionService service, RoutingId sessionRid)
        {
            return AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    var generation = checked((_binding?.Generation ?? 0) + 1);
                    _binding = new ActorBinding(service, sessionRid, generation);
                    return generation;
                })
            );
        }

        internal bool TryClearBinding(ulong expectedGeneration)
        {
            return AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    if (
                        _binding is null
                        || (expectedGeneration != 0 && _binding.Generation != expectedGeneration)
                    )
                        return false;
                    _binding = null;
                    return true;
                })
            );
        }
    }

    private sealed record ActorBinding(
        ZLinkManagedStreamSessionService Service,
        RoutingId SessionRid,
        ulong Generation
    );

    internal sealed class LocalActorReplyRoute(
        ZLinkManagedMeshNode owner,
        PendingOperation operation,
        Action<ManagedRequestCompletion>? physicalCompletion
    )
    {
        internal Action<ManagedRequestCompletion>? PhysicalCompletion { get; } = physicalCompletion;

        internal void RejectNotFound()
        {
            if (PhysicalCompletion is not null)
                PhysicalCompletion(new ManagedRequestCompletion(RequestResult.NotFound, []));
            else
                _ = owner.CompleteManagedOperationAsync(operation, RequestResult.NotFound, 0, []);
        }

        internal SubmitResult Reply(IReadOnlyList<Message> replyParts)
        {
            // The replier observes no completion result; the requester
            // observes it through the operation it awaits.
            var retainedReply = ZLinkManagedMeshNode.CloneParts(replyParts);
            if (PhysicalCompletion is not null)
                PhysicalCompletion(new ManagedRequestCompletion(RequestResult.Ok, retainedReply));
            else
                _ = owner.CompleteManagedOperationAsync(
                    operation,
                    RequestResult.Ok,
                    0,
                    retainedReply
                );
            return SubmitResult.Ok;
        }
    }

    internal class PendingOperation
        : ZLinkCompletionDispatcher.WorkItem,
            IZLinkDeadlineEntry<PendingOperation>
    {
        private CancellationTokenSource? _lifetime;

        internal PendingOperation(
            MeshOperationId operationId,
            MeshOperationKind kind,
            ZLinkServiceWireCodec.RequestSourceFence requestSource
        )
        {
            OperationId = operationId;
            Kind = kind;
            RequestSource = requestSource;
        }

        internal RoutingId LogicalTarget { get; set; }
        internal MeshOperationId OperationId { get; }
        internal MeshOperationKind Kind { get; }
        internal ZLinkServiceWireCodec.RequestSourceFence RequestSource { get; set; }
        internal TimeSpan Deadline { get; set; }
        internal ZLinkMeshCompletionTable? DispatcherOwner { private get; set; }
        internal CancellationTokenRegistration CallerCancellationRegistration { private get; set; }

        internal virtual bool DispatchCompletion(
            ManagedRequestCompletion result,
            Exception? failure = null
        ) => false;

        internal virtual Task CompletionTask => Task.CompletedTask;

        internal override void Execute() { }

        internal override void Completed(Exception? failure)
        {
            var owner = DispatcherOwner;
            DispatcherOwner = null;
            var registration = CallerCancellationRegistration;
            CallerCancellationRegistration = default;
            try
            {
                registration.Unregister();
            }
            finally
            {
                RequestAdmission = null;
                owner?.ReleaseReservation(failure);
            }
        }

        internal long DeadlineStartTimestamp { get; set; }
        internal TimeSpan DeadlineTimeout { get; set; }
        long IZLinkDeadlineEntry<PendingOperation>.AbsoluteDeadline => Deadline.Ticks;
        public PendingOperation? DeadlinePrevious { get; set; }
        public PendingOperation? DeadlineNext { get; set; }
        internal ulong DeadlineUnixMs { get; set; }
        internal ZLinkRequestAdmission? RequestAdmission { get; set; }
        internal ActorJoinOrigin? ActorJoinOrigin { get; set; }
        private static readonly CancellationTokenSource EndedLifetime = CreateEndedLifetime();

        private static CancellationTokenSource CreateEndedLifetime()
        {
            var source = new CancellationTokenSource();
            source.Cancel();
            return source;
        }

        internal CancellationToken Token => LazyInitializer.EnsureInitialized(ref _lifetime)!.Token;

        internal void Complete()
        {
            var lifetime = Interlocked.Exchange(ref _lifetime, EndedLifetime);
            if (lifetime is not null && !ReferenceEquals(lifetime, EndedLifetime))
            {
                try
                {
                    lifetime.Cancel();
                }
                finally
                {
                    lifetime.Dispose();
                }
            }
            RequestAdmission = null;
        }

        // The token cancellation ends this operation's Framework queue wait
        // before the caller observes its result. A caller cancellation completes
        // the caller as cancelled; every other path completes it as Terminated.
        internal void Cancel(CancellationToken callerCancellation = default)
        {
            Complete();
            if (callerCancellation.IsCancellationRequested)
                DispatchCompletion(default, new OperationCanceledException(callerCancellation));
            else
                DispatchCompletion(
                    new ManagedRequestCompletion(RequestResult.Terminated, Array.Empty<Message>())
                );
        }
    }

    private sealed class NodeDirectRequest<TReply>(
        MeshOperationId operationId,
        ZLinkServiceWireCodec.RequestSourceFence requestSource,
        Func<ManagedRequestCompletion, TReply> decode
    ) : PendingOperation<TReply>(operationId, MeshOperationKind.NodeRequest, requestSource, decode);

    internal class PendingOperation<TReply> : PendingOperation
    {
        private TaskCompletionSource<TReply>? _caller = new();
        private Func<ManagedRequestCompletion, TReply>? _decode;
        private Func<Exception, Exception>? _mapFailure;
        private TReply? _completionResult;
        private Exception? _completionFailure;

        internal PendingOperation(
            MeshOperationId operationId,
            MeshOperationKind kind,
            ZLinkServiceWireCodec.RequestSourceFence requestSource,
            Func<ManagedRequestCompletion, TReply> decode,
            Func<Exception, Exception>? mapFailure = null
        )
            : base(operationId, kind, requestSource)
        {
            _decode = decode;
            _mapFailure = mapFailure;
        }

        internal Task<TReply> Completion => _caller!.Task;
        internal override Task CompletionTask => _caller!.Task;
        internal Func<ManagedRequestCompletion, TReply> Decode => _decode!;

        internal void DispatchReply(TReply value)
        {
            _completionResult = value;
            ZLinkCompletionDispatcher.Post(this);
        }

        internal override bool DispatchCompletion(
            ManagedRequestCompletion result,
            Exception? failure = null
        )
        {
            if (failure is null)
            {
                try
                {
                    _completionResult = _decode!(result);
                }
                catch (Exception error)
                {
                    failure = error;
                }
            }
            _completionFailure = failure;
            ZLinkCompletionDispatcher.Post(this);
            return true;
        }

        internal override void Execute()
        {
            var failure = _completionFailure;
            if (failure is not null && _mapFailure is not null)
                failure = _mapFailure(failure);
            if (failure is OperationCanceledException canceled)
                _caller!.TrySetCanceled(canceled.CancellationToken);
            else if (failure is not null)
                _caller!.TrySetException(failure);
            else
                _caller!.TrySetResult(_completionResult!);
        }

        internal override void Completed(Exception? failure)
        {
            _caller = null;
            _decode = null;
            _mapFailure = null;
            _completionResult = default;
            _completionFailure = null;
            base.Completed(failure);
        }
    }

    internal readonly record struct ActorJoinOrigin(
        ActorRef Actor,
        RoutingId TargetNodeRid,
        ulong TargetNodeGeneration,
        string TargetSpotId,
        ulong TargetSpotGeneration,
        string ReplyContentType
    );

    internal readonly record struct ManagedRequestCompletion(
        RequestResult Result,
        IReadOnlyList<Message> Parts,
        int FailureErrno = 0
    );

    internal readonly record struct PendingReplyRelayKey(
        RoutingId TargetNodeRid,
        MeshOperationId OperationId,
        ulong ReplyRouteId,
        ZLinkServiceWireCodec.RelocationWireId RelocationId,
        ZLinkServiceWireCodec.RelocationCoordinatorFence Coordinator
    )
    {
        internal static PendingReplyRelayKey Create(
            RoutingId targetNodeRid,
            ZLinkServiceWireCodec.ReplyRelayRecord relay
        ) =>
            new(
                targetNodeRid,
                relay.OperationId,
                relay.ReplyRouteId,
                relay.RelocationId,
                relay.Coordinator
            );

        internal static PendingReplyRelayKey Create(
            RoutingId targetNodeRid,
            ZLinkServiceWireCodec.ReplyRelayAckRecord ack
        ) =>
            new(
                targetNodeRid,
                ack.OperationId,
                ack.ReplyRouteId,
                ack.RelocationId,
                ack.Coordinator
            );
    }

    private readonly record struct PendingRelocationPrepareKey(
        RoutingId TargetNodeRid,
        ZLinkServiceWireCodec.RelocationWireId RelocationId,
        ulong TargetAttemptGeneration,
        ZLinkServiceWireCodec.RelocationCoordinatorFence Coordinator
    );

    public void CompleteSessionRelocation(Guid relocationId)
    {
        var bytes = relocationId.ToByteArray(bigEndian: true);
        var identity = new ZLinkServiceWireCodec.RelocationWireId(
            BinaryPrimitives.ReadUInt64BigEndian(bytes.AsSpan(0, 8)),
            BinaryPrimitives.ReadUInt64BigEndian(bytes.AsSpan(8, 8))
        );
        // Source terminal runs after success, abort restoration or failure.
        // An absent participant has no command 44, so route submission cannot own this release.
        foreach (var entry in _sessionRelocationSealReplyTerminals)
            if (entry.Key.RelocationId == identity)
                _sessionRelocationSealReplyTerminals.TryRemove(entry);
    }

    internal readonly record struct PendingSessionRelocationKey(
        RoutingId SessionOwnerNodeRid,
        ZLinkServiceWireCodec.RelocationWireId RelocationId,
        string ActorId
    )
    {
        internal static PendingSessionRelocationKey Create(
            RoutingId owner,
            ZLinkServiceWireCodec.SessionRelocationSealRecord record
        ) => new(owner, record.RelocationId, record.Actor.Actor.ActorId);

        internal static PendingSessionRelocationKey Create(
            RoutingId owner,
            ZLinkServiceWireCodec.SessionRelocationSealedRecord record
        ) => new(owner, record.RelocationId, record.Actor.Actor.ActorId);
    }

    internal sealed class PendingSessionRelocationSeal(
        byte[] fingerprint,
        ZLinkServiceWireCodec.SessionRelocationSealRecord request
    )
    {
        internal byte[] Fingerprint { get; } = fingerprint;
        internal TaskCompletionSource<ZLinkServiceWireCodec.SessionRelocationSealedRecord> Completion { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal bool TryComplete(ZLinkServiceWireCodec.SessionRelocationSealedRecord response)
        {
            if (
                response.RelocationId != request.RelocationId
                || response.Coordinator != request.Coordinator
                || response.Actor != request.Actor
                || response.Session != request.Session
            )
                return false;
            Completion.TrySetResult(response);
            return true;
        }
    }

    private sealed record InboundRelocationPreparation(
        RoutingId AuthenticatedSourceNodeRid,
        ZLinkServiceWireCodec.RelocationPrepareRecord Prepare,
        ZLinkRelocationChunkAssembler Assembler,
        ZLinkCanonicalRelocationPreparationLease Lease,
        Lazy<Task<ZLinkServiceWireCodec.RelocationReadyRecord>> Ready
    )
    {
        internal bool MatchesIdentity(
            RoutingId authenticatedSourceNodeRid,
            RoutingId sourceNodeRid,
            ulong sourceNodeGeneration,
            ZLinkServiceWireCodec.RelocationCoordinatorFence coordinator,
            ZLinkServiceWireCodec.RelocationTargetRecord target,
            ZLinkServiceWireCodec.RelocationObjectRecord @object
        ) =>
            AuthenticatedSourceNodeRid == authenticatedSourceNodeRid
            && sourceNodeRid == authenticatedSourceNodeRid
            && Prepare.SourceNodeRid == sourceNodeRid
            && Prepare.SourceNodeGeneration == sourceNodeGeneration
            && Prepare.Coordinator == coordinator
            && Prepare.Target == target
            && Prepare.Object == @object;
    }

    private sealed class PendingRelocationPrepare(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        byte[] fingerprint
    )
    {
        private int _waiters = 1;
        private int _closing;
        internal byte[] Fingerprint { get; } = fingerprint;
        internal TaskCompletionSource<ZLinkServiceWireCodec.RelocationReadyRecord> Ready { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal bool Matches(ZLinkServiceWireCodec.RelocationReadyRecord value) =>
            value.SenderRole == 2
            && value.RelocationId == prepare.RelocationId
            && value.TargetAttemptGeneration == prepare.TargetAttemptGeneration
            && value.Coordinator == prepare.Coordinator
            && value.Target == prepare.Target
            && value.Object == prepare.Object;

        internal bool Matches(ZLinkServiceWireCodec.RelocationFailedRecord value) =>
            value.SenderRole == 2
            && value.RelocationId == prepare.RelocationId
            && value.TargetAttemptGeneration == prepare.TargetAttemptGeneration
            && value.Coordinator == prepare.Coordinator
            && value.Target == prepare.Target
            && value.Object == prepare.Object
            && value.FailureCode != ServiceWireConstants.FrameworkErrorCode.None;

        internal bool TryAcquireWaiter()
        {
            while (Volatile.Read(ref _closing) == 0)
            {
                var waiters = Volatile.Read(ref _waiters);
                if (waiters == 0)
                    return false;
                if (
                    Interlocked.CompareExchange(ref _waiters, checked(waiters + 1), waiters)
                    == waiters
                )
                    return true;
            }
            return false;
        }

        internal bool ReleaseWaiter()
        {
            var remaining = Interlocked.Decrement(ref _waiters);
            if (remaining < 0)
                throw new InvalidOperationException(
                    "A canonical relocation prepare waiter was released twice."
                );
            if (remaining != 0)
                return false;
            return Interlocked.CompareExchange(ref _closing, 1, 0) == 0;
        }
    }

    private sealed class PendingReplyRelay(
        ZLinkServiceWireCodec.RequestSourceFence expectedSource,
        ZLinkServiceWireCodec.ReplyRelayRecord relay
    )
    {
        internal ZLinkServiceWireCodec.RequestSourceFence ExpectedSource { get; } = expectedSource;
        internal ZLinkServiceWireCodec.ReplyRelayRecord Relay { get; } = relay;
        internal TaskCompletionSource<ZLinkServiceWireCodec.ReplyRelayAckRecord> Completion { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class PendingNativeTerminalReply(
        RoutingId targetRid,
        ReplySubmitOperation submit,
        Message[] wire,
        Action<SubmitResult>? onCompleted
    ) : IDisposable
    {
        private Message[]? _wire = wire;
        private Action<SubmitResult>? _onCompleted = onCompleted;

        internal RoutingId TargetRid { get; } = targetRid;
        internal ReplySubmitOperation Submit { get; } = submit;

        internal void Complete(SubmitResult result) =>
            Interlocked.Exchange(ref _onCompleted, null)?.Invoke(result);

        public void Dispose()
        {
            Interlocked.Exchange(ref _onCompleted, null);
            var owned = Interlocked.Exchange(ref _wire, null);
            if (owned is not null)
                ZLinkMessageParts.DisposeAll(owned);
        }
    }

    private readonly record struct RemoteUserSpotOperationKey(
        RoutingId SourceNodeRid,
        ulong SourceNodeGeneration,
        MeshOperationId OperationId
    );

    private sealed class RemoteUserSpotInvocation
    {
        private readonly Lazy<Task<UserSpotOperationTerminal>> _task;

        internal RemoteUserSpotInvocation(
            ZLinkServiceWireCodec.UserSpotOperationRecord record,
            TimeSpan deadline,
            Func<Task<UserSpotOperationTerminal>> execute
        )
        {
            Record = record;
            Deadline = deadline;
            _task = new Lazy<Task<UserSpotOperationTerminal>>(
                () =>
                {
                    using (ExecutionContext.SuppressFlow())
                        return System.Threading.Tasks.Task.Run(execute);
                },
                LazyThreadSafetyMode.ExecutionAndPublication
            );
        }

        internal TimeSpan Deadline { get; }
        internal ZLinkServiceWireCodec.UserSpotOperationRecord Record { get; }
        internal Task<UserSpotOperationTerminal> Task => _task.Value;
    }

    private readonly record struct RemoteActorCreateOperationKey(
        RoutingId SourceNodeRid,
        ulong SourceNodeGeneration,
        MeshOperationId OperationId
    );

    private sealed class RemoteActorCreateInvocation
    {
        private readonly Lazy<Task<ActorCreateOperationTerminal>> _task;

        internal RemoteActorCreateInvocation(
            ZLinkServiceWireCodec.ActorCreateOperationRecord record,
            TimeSpan deadline,
            Func<Task<ActorCreateOperationTerminal>> execute
        )
        {
            Record = record;
            Deadline = deadline;
            _task = new Lazy<Task<ActorCreateOperationTerminal>>(
                () =>
                {
                    using (ExecutionContext.SuppressFlow())
                        return System.Threading.Tasks.Task.Run(execute);
                },
                LazyThreadSafetyMode.ExecutionAndPublication
            );
        }

        internal TimeSpan Deadline { get; }
        internal ZLinkServiceWireCodec.ActorCreateOperationRecord Record { get; }
        internal Task<ActorCreateOperationTerminal> Task => _task.Value;
    }
}

internal sealed class ZLinkManagedSpot(
    ZLinkManagedMeshNode node,
    string spotId,
    ulong lifecycleGeneration,
    ulong authorityOwnerGeneration
) : ISpot
{
    private readonly Dictionary<ZLinkChannelName, HashSet<string>> _subscriptions = [];
    private int _disposed;
    private int _actorCount;
    private ulong _authorityOwnerGeneration = authorityOwnerGeneration;

    private string _spotId = ZLinkSpotId.Require(spotId, nameof(spotId));
    public RoutingId RoutingId => ZLinkSpotId.ToNativeRoutingId(_spotId);
    internal string SpotId => _spotId;
    public ulong LifecycleGeneration { get; } = lifecycleGeneration;
    internal ulong AuthorityOwnerGeneration
    {
        get => Volatile.Read(ref _authorityOwnerGeneration);
        set => Volatile.Write(ref _authorityOwnerGeneration, value);
    }
    internal bool IsActive => Volatile.Read(ref _disposed) == 0;
    internal int ActorCount => Volatile.Read(ref _actorCount);

    private Func<
        ZLinkServiceWireCodec.StatefulRecord,
        ZLinkSpotMessageFollow?
    >? _instanceSpotFollowRoute;

    internal Func<
        ZLinkServiceWireCodec.StatefulRecord,
        ZLinkSpotMessageFollow?
    >? InstanceSpotFollowRoute => Volatile.Read(ref _instanceSpotFollowRoute);

    internal void SetInstanceSpotFollowRoute(
        Func<ZLinkServiceWireCodec.StatefulRecord, ZLinkSpotMessageFollow?> lookup
    ) => Volatile.Write(ref _instanceSpotFollowRoute, lookup);

    public void SetRoutingId(RoutingId routingId)
    {
        var next = ZLinkSpotId.FromNativeRoutingId(routingId);
        ZLinkSpotId.Require(next, nameof(routingId));
        var previous = _spotId;
        node.RekeySpot(this, previous, next);
        _spotId = next;
    }

    public SpotStatus Status() => new(LifecycleGeneration);

    public void SetSubscription(string channelName, string topic)
    {
        var channel = ZLinkChannelName.FromBoundary(channelName, nameof(channelName));
        lock (_subscriptions)
        {
            if (!_subscriptions.TryGetValue(channel, out var topics))
            {
                topics = new HashSet<string>(StringComparer.Ordinal);
                _subscriptions.Add(channel, topics);
            }
            topics.Add(topic);
        }
    }

    internal bool Matches(string channelName, string topic) =>
        Matches(ZLinkChannelName.FromBoundary(channelName, nameof(channelName)), topic);

    internal bool Matches(ZLinkChannelName channelName, string topic)
    {
        lock (_subscriptions)
            return _subscriptions.TryGetValue(channelName, out var topics)
                && topics.Contains(topic);
    }

    internal void AddActor() => Interlocked.Increment(ref _actorCount);

    internal void RemoveActor()
    {
        if (Interlocked.Decrement(ref _actorCount) < 0)
            Interlocked.Exchange(ref _actorCount, 0);
    }

    public SubmitResult SendToChannel(
        string channelName,
        IReadOnlyList<Message> parts,
        SendFlags flags = SendFlags.None,
        ReadOnlyMemory<byte> metadata = default
    ) => node.SendToChannel(channelName, parts, flags, metadata);

    public SubmitResult RequestToChannel(
        string channelName,
        IReadOnlyList<Message> parts,
        out MeshOperationId operationId,
        TimeSpan timeout = default,
        SendFlags flags = SendFlags.None,
        ReadOnlyMemory<byte> metadata = default
    ) => node.RequestToChannel(channelName, parts, out operationId, timeout, flags, metadata);

    public SubmitResult RequestToChannel(
        string channelName,
        IReadOnlyList<Message> parts,
        ZLinkBackendRequestCallback callback,
        TimeSpan timeout = default,
        SendFlags flags = SendFlags.None,
        ReadOnlyMemory<byte> metadata = default
    ) => node.RequestToChannel(channelName, parts, callback, timeout, flags, metadata);

    public void Publish(
        string channelName,
        string topic,
        IReadOnlyList<Message> parts,
        SendFlags flags = SendFlags.None,
        ReadOnlyMemory<byte> metadata = default
    )
    {
        node.Publish(SpotId, channelName, topic, parts, flags, metadata);
    }

    public SubmitResult SendToSpot(
        RoutingId targetNodeRid,
        string targetSpotId,
        ulong targetSpotGeneration,
        IReadOnlyList<Message> parts,
        SendFlags flags = SendFlags.None,
        ReadOnlyMemory<byte> metadata = default
    ) =>
        node.SendToSpot(
            SpotId,
            targetNodeRid,
            targetSpotId,
            targetSpotGeneration,
            parts,
            flags,
            metadata
        );

    public SubmitResult RequestToSpot(
        RoutingId targetNodeRid,
        string targetSpotId,
        ulong targetSpotGeneration,
        IReadOnlyList<Message> parts,
        out MeshOperationId operationId,
        TimeSpan timeout = default,
        SendFlags flags = SendFlags.None,
        ReadOnlyMemory<byte> metadata = default
    ) =>
        node.RequestToSpot(
            SpotId,
            targetNodeRid,
            targetSpotId,
            targetSpotGeneration,
            parts,
            out operationId,
            timeout,
            flags,
            metadata
        );

    public SubmitResult RequestToSpot(
        RoutingId targetNodeRid,
        string targetSpotId,
        ulong targetSpotGeneration,
        IReadOnlyList<Message> parts,
        MeshOperationId correlationId,
        TimeSpan timeout = default,
        SendFlags flags = SendFlags.None,
        ReadOnlyMemory<byte> metadata = default
    ) =>
        node.RequestToSpot(
            SpotId,
            targetNodeRid,
            targetSpotId,
            targetSpotGeneration,
            parts,
            correlationId,
            timeout,
            flags,
            metadata
        );

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
            node.ReleaseSpot(this);
    }

    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }
}

internal sealed class ZLinkManagedStreamSessionService(
    ZLinkManagedMeshNode node,
    IStreamSocket stream
) : IStreamSessionService
{
    private readonly ConcurrentDictionary<
        RoutingId,
        ConcurrentDictionary<ZLinkActorId, StreamSessionBinding>
    > _bindings = new();
    private int _started;
    private int _disposed;

    public void Start()
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        Interlocked.Exchange(ref _started, 1);
    }

    public SubmitResult BindActor(
        RoutingId sessionRid,
        ActorRef actor,
        out MeshOperationId operationId,
        TimeSpan timeout = default
    )
    {
        EnsureStarted();
        return node.BindSessionActor(this, sessionRid, actor, out operationId, timeout);
    }

    public SubmitResult BindActor(
        RoutingId sessionRid,
        ActorRef actor,
        MeshOperationId correlationId,
        TimeSpan timeout = default
    )
    {
        EnsureStarted();
        return node.BindSessionActor(this, sessionRid, actor, correlationId, timeout);
    }

    public SubmitResult UnbindActor(
        RoutingId sessionRid,
        ActorRef actor,
        ulong expectedBindingGeneration,
        out MeshOperationId operationId,
        TimeSpan timeout = default
    )
    {
        EnsureStarted();
        return node.UnbindSessionActor(
            this,
            sessionRid,
            actor,
            expectedBindingGeneration,
            out operationId,
            timeout
        );
    }

    public SubmitResult UnbindActor(
        RoutingId sessionRid,
        ActorRef actor,
        ulong expectedBindingGeneration,
        MeshOperationId correlationId,
        TimeSpan timeout = default
    )
    {
        EnsureStarted();
        return node.UnbindSessionActor(
            this,
            sessionRid,
            actor,
            expectedBindingGeneration,
            correlationId,
            timeout
        );
    }

    public StreamSessionBinding[] Bindings(RoutingId sessionRid) =>
        _bindings.TryGetValue(sessionRid, out var bindings)
            ? bindings
                .Values.OrderBy(static binding => binding.Actor.ActorId, StringComparer.Ordinal)
                .ToArray()
            : Array.Empty<StreamSessionBinding>();

    public SubmitResult SendToActor(
        RoutingId sessionRid,
        ActorRef actor,
        IReadOnlyList<Message> parts,
        SendFlags flags = SendFlags.None
    )
    {
        EnsureStarted();
        var actorId = ZLinkActorId.FromBoundary(actor.ActorId, nameof(actor));
        if (
            !_bindings.TryGetValue(sessionRid, out var bindings)
            || !bindings.TryGetValue(actorId, out var binding)
            || binding.Actor != actor
        )
            return SubmitResult.NotFound;
        return node.RelaySessionToActor(this, sessionRid, actor, parts, flags);
    }

    internal void RecordBinding(RoutingId sessionRid, StreamSessionBinding binding)
    {
        var session = _bindings.GetOrAdd(
            sessionRid,
            static _ => new ConcurrentDictionary<ZLinkActorId, StreamSessionBinding>()
        );
        session[ZLinkActorId.FromBoundary(binding.Actor.ActorId, nameof(binding))] = binding;
    }

    internal void RemoveBinding(
        RoutingId sessionRid,
        string actorId,
        ulong expectedBindingGeneration
    )
    {
        var actorKey = ZLinkActorId.FromBoundary(actorId, nameof(actorId));
        if (
            !_bindings.TryGetValue(sessionRid, out var bindings)
            || !bindings.TryGetValue(actorKey, out var binding)
            || (
                expectedBindingGeneration != 0
                && binding.BindingGeneration != expectedBindingGeneration
            )
        )
            return;
        bindings.TryRemove(new KeyValuePair<ZLinkActorId, StreamSessionBinding>(actorKey, binding));
        if (bindings.IsEmpty)
            _bindings.TryRemove(sessionRid, out _);
    }

    internal Task SendToSessionAsync(
        RoutingId sessionRid,
        IReadOnlyList<Message> parts,
        CancellationToken cancellationToken = default
    )
    {
        EnsureStarted();
        var retained = ZLinkRawRouterServicePort.CreateMessages(
            parts,
            static part => Message.From(part)
        );
        try
        {
            return stream
                .Send(sessionRid)
                .Messages(retained)
                .Async(cancellationToken)
                .EnsureAcceptedAsync();
        }
        finally
        {
            foreach (var part in retained)
                part.Dispose();
        }
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;
        _bindings.Clear();
    }

    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }

    private void EnsureStarted()
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        if (Volatile.Read(ref _started) == 0)
            throw new InvalidOperationException("The STREAM session service has not started.");
    }
}
