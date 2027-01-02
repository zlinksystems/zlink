using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;
using Google.Protobuf;
using Microsoft.Extensions.Logging;
using Zlink.Framework.Runtime.Backend.DotNet;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Streams;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;
using MailboxKey = Zlink.Framework.Runtime.Service.MeshMailboxKey;
using OwnedMailbox = Zlink.Framework.Runtime.Service.ZLinkMeshNodeOwnedMailbox;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using Peer = Zlink.Framework.Runtime.Service.ZLinkMeshPeer;
using QueuedRecord = Zlink.Framework.Runtime.Service.ZLinkMeshQueuedRecord;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.Runtime.Service;

internal sealed partial class ZLinkManagedMeshNode : IMeshNode
{
    internal Action<ZLinkExecutionRight.PeerConnection>? PeerReadyCallback { get; set; }
    internal Action<ZLinkExecutionRight.PeerConnection>? PeerClosedCallback { get; set; }
    internal Action<string, RoutingId, ulong>? PeerOwnerPrefetchCallback { get; set; }
    internal ZLinkPeerOwnerValues? PeerOwnerValues { get; set; }
    internal Func<ZLinkExecutionRight.StoreNews?>? ReadDirectStoreNews { get; set; }
    internal Func<ZLinkExecutionRight.Confirmation?>? ReadPendingProbeConfirmation { get; set; }
    internal Action<
        ZLinkExecutionRight.PeerConnection,
        long,
        ZLinkExecutionRight.StoreNews?
    >? ProbeAcknowledgedCallback { get; set; }

    internal void SignalProbeConfirmation() => SignalReceiveOwner();

    internal ZLinkMeshCompletionTable Completions { get; } = new();
    private Func<RoutingId, Pb.BoundSessionSend, byte[], ValueTask>? _boundSessionSendHandler;
    private const int ReceiveBatchSize = 64;
    private const long MaxInfrastructureControlBytes = 256 * 1024;
    private const long MaxRelocationStateHeadBytes =
        ServiceWireValidator.BOUNDS.relocationChunkBytes + MaxInfrastructureControlBytes;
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
    private readonly TimeSpan _relocationStateAssemblyTimeout;
    private readonly ZLinkDeadlineClock _deadlineClock;
    private readonly ILogger<ZLinkManagedMeshNode>? _logger;
    private readonly ZLinkTelemetrySubmission _telemetrySubmission;
    private readonly Func<CancellationToken>? _getOutboundDrainingToken;
    private readonly ZLinkDrainAdmissionGate? _drainAdmission;
    internal readonly TimeProvider _deadlineTimeProvider;
    internal readonly ZLinkReceiveClock _receiveClock;
    private readonly ZLinkApplicationJobQueue? _applicationJobQueue;
    internal Func<
        ReplySubmitOperation,
        WireCommand?,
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
    internal readonly record struct BoundSessionOrderKey(
        string ActorId,
        RoutingId SessionOwnerNodeRid,
        RoutingId SessionRid,
        ulong Generation
    );

    private readonly Dictionary<BoundSessionOrderKey, Task> _boundSessionSendTails = new();
    private readonly Dictionary<
        (BoundSessionOrderKey Binding, uint Channel),
        Task
    > _boundSessionUnreliableTails = new();
    private readonly Func<ISocketMonitor, ISocketMonitor>? _decorateSocketMonitor;
    private readonly Func<IPoller> _receivePollerFactory;
    private readonly Dictionary<ZLinkChannelName, uint> _channels = new();
    private readonly Dictionary<ulong, ZLinkMeshConnectionIntent> _peersByIntent = new();
    internal readonly Dictionary<RoutingId, Peer> _peersByRid;
    private readonly Dictionary<RoutingId, ZLinkMeshPeerExpectation> _peerExpectations = new();
    private readonly Dictionary<RoutingId, EndedAdmission> _endedAdmissions = new();
    private readonly ConcurrentDictionary<(RoutingId, ulong), byte> _retainedRoutes = new();
    private readonly Dictionary<RoutingId, ulong> _withdrawnAdmittedLifecycles = new();
    private long _receiveStartSeq;
    private int _retiredEndedAdmissionCount;

    // Intent removals wait here until the single route observer sees no route.
    private readonly HashSet<RoutingId> _retirePeerWhenRouteEnds = new();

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

    // Set by the one waiter when this node may receive again.
    internal int _rawReceivePermitted;

    // The receive loop owns these four. Core takes one record from each route in turn.
    // An ended route can still hold records until the socket is found empty.
    private int _selectedRouteCount;
    private int _endedRouteCount;
    private int _recordsSinceReceiveWait;
    private bool _waitsToReceive;
    private int _readyPosted;
    private bool IsDisposing => Volatile.Read(ref _disposeTask) is not null;
    internal bool IsWaitingToReceive => Volatile.Read(ref _waitsToReceive);
    private bool _inboundOperationAdmissionClosed;
    private int _lingerDisabled;
    private ulong _activeSocketGeneration;
    internal Action<IRouterSocket>? _beforeSocketDispose;

    internal static readonly TimeSpan MaxShutdownLinger = TimeSpan.FromSeconds(1);

    private static readonly TimeSpan MinShutdownLinger = TimeSpan.FromMilliseconds(1);

    internal static TimeSpan ComputeShutdownLinger(TimeSpan remaining) =>
        remaining < MinShutdownLinger ? TimeSpan.Zero
        : remaining < MaxShutdownLinger ? remaining
        : MaxShutdownLinger;

    internal void DisableShutdownLinger()
    {
        Interlocked.Exchange(ref _lingerDisabled, 1);
        lock (_socketGate)
        {
            if (_socket is { } socket)
                socket.Options.Linger = TimeSpan.Zero;
        }
    }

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
        ZLinkTelemetrySubmission? telemetrySubmission = null,
        TimeSpan? relocationStateAssemblyTimeout = null,
        Func<CancellationToken>? getOutboundDrainingToken = null,
        ZLinkDrainAdmissionGate? drainAdmission = null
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
        if (
            relocationStateAssemblyTimeout is { } assemblyTimeout
            && assemblyTimeout <= TimeSpan.Zero
        )
            throw new ArgumentOutOfRangeException(nameof(relocationStateAssemblyTimeout));
        _meshName = meshName;
        _remoteUserSpotTerminalRetention =
            remoteUserSpotTerminalRetention ?? DefaultRemoteUserSpotTerminalRetention;
        _inboundOperationShutdownTimeout =
            inboundOperationShutdownTimeout ?? DefaultInboundOperationShutdownTimeout;
        _relocationStateAssemblyTimeout =
            relocationStateAssemblyTimeout ?? RelocationStateAssemblyTimeout;
        _deadlineTimeProvider = deadlineTimeProvider ?? TimeProvider.System;
        _deadlineClock = new ZLinkDeadlineClock(_deadlineTimeProvider);
        _receiveClock = new ZLinkReceiveClock(_deadlineTimeProvider);
        _expireOperations = ExpireOperationsUnderOwner;
        _applicationJobQueue = applicationJobQueue;
        _getOutboundDrainingToken = getOutboundDrainingToken;
        _drainAdmission = drainAdmission;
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
    internal bool RawReceivePermitted => Volatile.Read(ref _rawReceivePermitted) != 0;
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
    internal TimeSpan DefaultRequestTimeout { get; set; } = DefaultServiceRequestTimeout;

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
                IRouterSocket failedSocket;
                ZLinkProcessExecutionPool.ReceiveSource? failedPoller;
                IAsyncDisposable? failedReceiveFlowRegistration;
                ISocketMonitor? failedSocketMonitor;
                lock (_socketGate)
                {
                    failedSocket = _socket ?? socket;
                    failedPoller = _poller ?? poller;
                    failedReceiveFlowRegistration =
                        _receiveFlowRegistration ?? receiveFlowRegistration;
                    failedSocketMonitor = _socketMonitor ?? socketMonitor;
                    _socket = null;
                    _poller = null;
                    _receiveFlowRegistration = null;
                    _socketMonitor = null;
                    _activeSocketGeneration = 0;
                }
                TryTransitionStateUnderLock(MeshNodeState.Error);
                cleanupFailure = async () =>
                {
                    var failures = new ZLinkFailureCollector(error);
                    await failures
                        .CaptureAsync(() => failedPoller?.DisposeAsync() ?? ValueTask.CompletedTask)
                        .ConfigureAwait(false);
                    await failures
                        .CaptureAsync(() =>
                            ZLinkReceiveFlowController.DisposeRegistrationAsync(
                                failedReceiveFlowRegistration
                            )
                        )
                        .ConfigureAwait(false);
                    failures.Capture(() => failedSocketMonitor?.Dispose());
                    failures.Capture(() => failedSocket.Options.Linger = TimeSpan.Zero);
                    failures.Capture(failedSocket.Dispose);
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
                    ReleaseEndpointIntent(previous);
                foreach (var previous in replaced)
                    RetirePeerConnectionIntent(
                        previous.ExpectedRid ?? previous.ResolvedRid,
                        ref notify
                    );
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
        _withdrawnAdmittedLifecycles.Remove(peerRid);
        DiscardEndedAdmissionFromPreviousLifecycle(peerRid, expectedLifecycleGeneration);
        SignalChannelSelectionChangedUnderLock();
    }

    internal bool RetainsAdmissionFast(RoutingId peerRid, ulong lifecycleGeneration) =>
        !peerRid.IsEmpty
        && lifecycleGeneration != 0
        && _retainedRoutes.ContainsKey((peerRid, lifecycleGeneration));

    private void SyncRetainedRouteUnderLock(RoutingId peerRid, ulong lifecycleGeneration)
    {
        if (peerRid.IsEmpty || lifecycleGeneration == 0)
            return;
        if (RetainsAdmissionUnderLock(peerRid, lifecycleGeneration))
            _retainedRoutes[(peerRid, lifecycleGeneration)] = 0;
        else
            _retainedRoutes.TryRemove((peerRid, lifecycleGeneration), out _);
    }

    private void SetEndedAdmissionUnderLock(RoutingId peerRid, EndedAdmission ended)
    {
        var hadExisting = _endedAdmissions.TryGetValue(peerRid, out var existing);
        var hadRetired = hadExisting && existing.RetiredAfterReceiveSeq >= 0;
        var hasRetired = ended.RetiredAfterReceiveSeq >= 0;
        _endedAdmissions[peerRid] = ended;
        if (hasRetired && !hadRetired)
            Interlocked.Increment(ref _retiredEndedAdmissionCount);
        else if (!hasRetired && hadRetired)
            Interlocked.Decrement(ref _retiredEndedAdmissionCount);
        SyncRetainedRouteUnderLock(peerRid, ended.LifecycleGeneration);
        if (hadExisting && existing.LifecycleGeneration != ended.LifecycleGeneration)
        {
            var retainsExisting = RetainsAdmissionUnderLock(peerRid, existing.LifecycleGeneration);
            SyncRetainedRouteUnderLock(peerRid, existing.LifecycleGeneration);
            PeerOwnerValues?.PruneMissingDescriptorEntry(
                _meshName,
                peerRid,
                existing.LifecycleGeneration,
                retainsExisting
            );
        }
    }

    private bool RemoveEndedAdmissionUnderLock(RoutingId peerRid, out EndedAdmission removed)
    {
        if (!_endedAdmissions.Remove(peerRid, out removed))
            return false;
        if (removed.RetiredAfterReceiveSeq >= 0)
            Interlocked.Decrement(ref _retiredEndedAdmissionCount);
        var retainsAdmission = RetainsAdmissionUnderLock(peerRid, removed.LifecycleGeneration);
        SyncRetainedRouteUnderLock(peerRid, removed.LifecycleGeneration);
        PeerOwnerValues?.PruneMissingDescriptorEntry(
            _meshName,
            peerRid,
            removed.LifecycleGeneration,
            retainsAdmission
        );
        return true;
    }

    internal bool HasWithdrawnAdmittedLifecycle(RoutingId peerRid) =>
        RunState(() => _withdrawnAdmittedLifecycles.ContainsKey(peerRid));

    private bool RetainsAdmissionUnderLock(RoutingId peerRid, ulong lifecycleGeneration = 0) =>
        !peerRid.IsEmpty
        && (
            (
                _peersByRid.TryGetValue(peerRid, out var peer)
                && peer.Admitted
                && (lifecycleGeneration == 0 || peer.LifecycleGeneration == lifecycleGeneration)
            )
            || (
                _endedAdmissions.TryGetValue(peerRid, out var ended)
                && (lifecycleGeneration == 0 || ended.LifecycleGeneration == lifecycleGeneration)
            )
        );

    private void ClearAllEndedAdmissionsUnderLock()
    {
        List<(RoutingId PeerRid, ulong LifecycleGeneration)>? cleared = null;
        if (_endedAdmissions.Count != 0)
        {
            cleared = new List<(RoutingId, ulong)>(_endedAdmissions.Count);
            foreach (var pair in _endedAdmissions)
                cleared.Add((pair.Key, pair.Value.LifecycleGeneration));
        }
        _endedAdmissions.Clear();
        _withdrawnAdmittedLifecycles.Clear();
        Volatile.Write(ref _retiredEndedAdmissionCount, 0);
        if (cleared is not null)
        {
            foreach (var (peerRid, lifecycle) in cleared)
            {
                var retainsAdmission = RetainsAdmissionUnderLock(peerRid, lifecycle);
                SyncRetainedRouteUnderLock(peerRid, lifecycle);
                PeerOwnerValues?.PruneMissingDescriptorEntry(
                    _meshName,
                    peerRid,
                    lifecycle,
                    retainsAdmission
                );
            }
        }
    }

    private bool MarkEndedAdmissionRetiredUnderLock(RoutingId peerRid)
    {
        var markedEnded = false;
        if (
            _endedAdmissions.TryGetValue(peerRid, out var ended)
            && ended.RetiredAfterReceiveSeq < 0
        )
        {
            SetEndedAdmissionUnderLock(
                peerRid,
                ended with
                {
                    RetiredAfterReceiveSeq = Volatile.Read(ref _receiveStartSeq),
                }
            );
            markedEnded = true;
        }
        if (
            _peersByRid.TryGetValue(peerRid, out var peer)
            && peer.Admitted
            && peer.RouteGeneration != 0
        )
            _withdrawnAdmittedLifecycles[peerRid] = peer.LifecycleGeneration;
        return markedEnded;
    }

    private void ClearRetiredEndedAdmissionsOnEmptyReceive(long emptyReceiveSeq)
    {
        RunState(() =>
        {
            if (_endedAdmissions.Count == 0)
                return;
            List<RoutingId>? toRemove = null;
            foreach (var pair in _endedAdmissions)
            {
                if (
                    pair.Value.RetiredAfterReceiveSeq >= 0
                    && pair.Value.RetiredAfterReceiveSeq < emptyReceiveSeq
                )
                {
                    toRemove ??= new List<RoutingId>();
                    toRemove.Add(pair.Key);
                }
            }
            if (toRemove is null)
                return;
            foreach (var peerRid in toRemove)
            {
                if (RemoveEndedAdmissionUnderLock(peerRid, out var ended))
                    RetireSourceMembershipNotices(peerRid, ended.LifecycleGeneration);
            }
        });
    }

    private void DiscardEndedAdmissionFromPreviousLifecycle(RoutingId peerRid, ulong lifecycle)
    {
        if (
            lifecycle != 0
            && _withdrawnAdmittedLifecycles.TryGetValue(peerRid, out var withdrawnLifecycle)
            && withdrawnLifecycle != lifecycle
        )
            _withdrawnAdmittedLifecycles.Remove(peerRid);
        if (
            lifecycle != 0
            && _endedAdmissions.TryGetValue(peerRid, out var ended)
            && ended.LifecycleGeneration != lifecycle
        )
        {
            RemoveEndedAdmissionUnderLock(peerRid, out _);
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
                if (MarkEndedAdmissionRetiredUnderLock(peerRid))
                    SignalReceiveOwner();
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
                if (!_peersByIntent.TryGetValue(connectionIntentId, out var intent))
                    return;
                ReleaseEndpointIntent(intent);
                RetirePeerConnectionIntent(intent.ExpectedRid ?? intent.ResolvedRid, ref notify);
            });
        }
        finally
        {
            notify?.Invoke();
        }
    }

    private void RetirePeerConnectionIntent(RoutingId target, ref Action? cleanup)
    {
        // An unresolved intent has no target RID here, but it may still own a
        // HELLO keyed by the RID Core selected for its endpoint. Retire every
        // such exchange with the existing owner checks before any early return.
        var unregisteredTargets = RunInboundOperationState(() =>
            _controlSends
                .Keys.Where(key => key.Command == WireCommand.Hello)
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

        if (target.IsEmpty)
            return;
        var routeRemains = _selectedRoutes.GenerationOf(target) != 0;
        if (routeRemains)
            _retirePeerWhenRouteEnds.Add(target);
        var hasOwner =
            _peerExpectations.ContainsKey(target)
            || _peersByIntent.Values.Any(intent =>
                intent.ResolvedRid == target || intent.ExpectedRid == target
            );
        if (hasOwner)
            return;

        // Requests not yet admitted to the binding fail on target intent removal;
        // submitted requests keep the binding's own terminal result.
        cleanup += RunOperation(() =>
        {
            Action? deliver = null;
            foreach (var operation in _operations.Values)
                if (
                    operation.LogicalTarget == target
                    && operation.RequestAdmission is { IsAdmitted: false }
                )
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

        if (routeRemains)
        {
            if (MarkEndedAdmissionRetiredUnderLock(target))
                SignalReceiveOwner();
            return;
        }

        RetireHelloSubmissions(target);
        // A selected Core route keeps this peer alive. Once the route observer
        // reports that no route remains, this is the single terminal path.
        // Observe retirement in this turn. Observers publish their existing
        // lifetime signal without running cancellation cleanup on this lane.
        // Record cleanup before transport teardown so the caller's finally
        // delivers the taken terminal even when that teardown throws.
        if (PeerConnectionIntentRemoved is { } listeners)
            foreach (Func<RoutingId, Action?> listener in listeners.GetInvocationList())
                cleanup += listener(target);
        DisconnectAdmittedPeer(target);
    }

    private void DisconnectAdmittedPeer(RoutingId target)
    {
        if (MarkEndedAdmissionRetiredUnderLock(target))
            SignalReceiveOwner();
        _peersByRid.TryGetValue(target, out var peer);
        if (peer is null)
            return;
        RetireSourceMembershipNotices(target, peer.LifecycleGeneration);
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
                    return !_peersByRid.Values.Any(peer =>
                        peer.SnapshotId == connectionIntentId && peer.Admitted
                    );
                var target = intent.ResolvedRid.IsEmpty
                    ? intent.ExpectedRid ?? default
                    : intent.ResolvedRid;
                if (_peersByRid.TryGetValue(target, out var peer) && intent.IsAdmitted(peer))
                    return false;
                ReleaseEndpointIntent(intent);
                RetirePeerConnectionIntent(target, ref notify);
                return true;
            });
        }
        finally
        {
            notify?.Invoke();
        }
    }

    internal bool DisconnectPeerBeforeAdmission(
        RoutingId peerRid,
        string endpoint,
        ulong lifecycleGeneration
    )
    {
        var deferred = RunState(() =>
        {
            if (
                peerRid.IsEmpty
                || !_endedAdmissions.TryGetValue(peerRid, out var ended)
                || (lifecycleGeneration != 0 && ended.LifecycleGeneration != lifecycleGeneration)
                || !string.Equals(ended.Endpoint, endpoint, StringComparison.Ordinal)
            )
                return false;
            if (MarkEndedAdmissionRetiredUnderLock(peerRid))
                SignalReceiveOwner();
            return true;
        });
        if (deferred)
            return false;

        var disconnected = true;
        foreach (var peer in Peers())
        {
            if (
                !string.Equals(peer.Endpoint, endpoint, StringComparison.Ordinal)
                || (!peer.RoutingId.IsEmpty && !peerRid.IsEmpty && peer.RoutingId != peerRid)
                || (
                    lifecycleGeneration != 0
                    && peer.LifecycleGeneration != 0
                    && peer.LifecycleGeneration != lifecycleGeneration
                )
            )
                continue;
            if (!RemovePeerConnectionIfNotAdmitted(peer.ConnectionIntentId))
                disconnected = false;
        }
        return disconnected;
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
                            ? (intent.ResolvedRid == peerRid || intent.ExpectedRid == peerRid)
                                && (
                                    endpoint is null
                                    || string.Equals(
                                        intent.Endpoint,
                                        endpoint,
                                        StringComparison.Ordinal
                                    )
                                )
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
                    ReleaseEndpointIntent(intent);
                RetirePeerConnectionIntent(peerRid, ref notify);
                // Mesh Node §7.1: retiring one endpoint of a lifetime keeps a route the
                // peer made. The route observer retires the peer when no route remains.
                if (
                    endpoint is null
                    || (lifecycleGeneration != 0 && _selectedRoutes.GenerationOf(peerRid) == 0)
                )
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
            SendAdmission(peer, WireCommand.Update);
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
            SendAdmission(peer, WireCommand.Update);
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
            SendAdmission(peer, WireCommand.Update);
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

    private Func<Pb.BoundSessionClose, CancellationToken, ValueTask>? _boundSessionCloseHandler;
    private Func<Pb.BoundSessionUnbound, CancellationToken, ValueTask>? _boundSessionUnboundHandler;

    private Func<
        RoutingId,
        ulong,
        Pb.BoundSessionBind,
        Action<RequestResult, uint, string?>,
        CancellationToken,
        ValueTask
    >? _boundSessionBindHandler;

    internal void SetBoundSessionBindHandler(
        Func<
            RoutingId,
            ulong,
            Pb.BoundSessionBind,
            Action<RequestResult, uint, string?>,
            CancellationToken,
            ValueTask
        > handler
    ) => RunState(() => _boundSessionBindHandler = handler);

    internal async ValueTask<Pb.RequestSpecificTail.Types.Case3?> BindBoundSessionAsync(
        Pb.BoundSessionBind request,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        var correlation = request.Correlation;
        var encoded = ZLinkServiceWireCodec.EncodeBoundSessionBind(request);
        var target = RoutingId.From(request.Actor.TargetNodeRid.Span);
        if (target == _routingId)
        {
            RequestResult? localResult = null;
            string? localRejectionMessage = null;
            try
            {
                await AcceptBoundSessionBindAsync(
                        request,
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
            return request.Binding.Case1 is { } active
                ? new()
                {
                    BindingGeneration = active.BindingGeneration,
                    AuthorityOwnerGeneration = request.Actor.ExpectedAuthorityOwnerGeneration,
                }
                : null;
        }
        var replyParts = await RequestNativeDurableWireAsync(
                target,
                request.Actor.TargetNodeGeneration,
                [ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, encoded)],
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
            if (
                !ZLinkRecordCodec.TryRead(replyParts, ZLinkRecordKind.Service, out var terminal)
                || terminal.PayloadLength != 0
                || !ZLinkServiceWireCodec.TryDecodeBoundSessionTerminal(
                    terminal.Head,
                    ZLinkServiceWireCodec.BoundSessionOperationKind(request),
                    out var reply
                )
                || reply.Correlation != correlation
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ProtocolError,
                    "Invalid bound-session bind reply correlation."
                );
            if (reply.TerminalResult == Pb.RequestTerminalResult.Rejected)
            {
                if (reply.Tail.Case4 is { } rejected)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Rejected,
                        rejected.RejectionMessage,
                        ZLinkRetryAdvice.DoNotRetry
                    );
            }
            if (reply.TerminalResult != Pb.RequestTerminalResult.Ok)
                throw ZLinkRequestFailureMapper.CreateCompletionException(
                    ZLinkServiceWireCodec.FromWireRequestResult(reply.TerminalResult),
                    checked((int)reply.FailureCode),
                    "Bound-session bind"
                );
            return reply.Tail.Case3;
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
        Pb.BoundSessionBind request,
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
        Pb.BoundSessionBind request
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
                            PacketName: nameof(WireCommand.BoundSessionBind),
                            CorrelationId: request.Correlation.ToString(
                                System.Globalization.CultureInfo.InvariantCulture
                            ),
                            SourceRid: sourceRid.ToHex(),
                            TargetRid: _routingId.ToHex(),
                            ActorId: request.Actor.ActorId,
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
                    EncodeBindTerminal(request, result, failure, rejectionMessage),
                }
            );
            if (submitted != SubmitResult.Ok)
                throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)submitted);
        }
    }

    internal static byte[] EncodeBindTerminal(
        Pb.BoundSessionBind request,
        RequestResult result,
        uint failure,
        string? rejectionMessage
    ) =>
        ZLinkServiceWireCodec.EncodeBoundSessionTerminal(
            request.Correlation,
            result,
            failure,
            result == RequestResult.Ok && request.Binding.Case1 is { } active
                    ? new()
                    {
                        Case3 = new()
                        {
                            BindingGeneration = active.BindingGeneration,
                            AuthorityOwnerGeneration = request
                                .Actor
                                .ExpectedAuthorityOwnerGeneration,
                        },
                    }
                : result == RequestResult.Rejected && rejectionMessage is not null
                    ? new() { Case4 = new() { RejectionMessage = rejectionMessage } }
                : new() { OtherwiseCase = new() },
            ZLinkServiceWireCodec.BoundSessionOperationKind(request)
        );

    internal void SetBoundSessionCloseHandler(
        Func<Pb.BoundSessionClose, CancellationToken, ValueTask> handler
    ) => RunState(() => _boundSessionCloseHandler = handler);

    internal void SetBoundSessionUnboundHandler(
        Func<Pb.BoundSessionUnbound, CancellationToken, ValueTask> handler
    ) => RunState(() => _boundSessionUnboundHandler = handler);

    internal async ValueTask SendBoundSessionUnboundAsync(
        Pb.BoundSessionUnbound request,
        CancellationToken cancellationToken
    )
    {
        var target = RoutingId.From(request.Session.SessionOwnerNodeRid.Span);
        var sessionRid = RoutingId.From(request.Session.SessionRid.Span);
        var bindingKey = new BoundSessionOrderKey(
            request.ActorId,
            target,
            sessionRid,
            request.Session.RetiredBindingGeneration
        );
        if (target == _routingId)
        {
            await ScheduleBindingSubmissionAsync(
                    bindingKey,
                    token => AcceptBoundSessionUnboundAsync(request, token),
                    cancellationToken
                )
                .ConfigureAwait(false);
            return;
        }
        var peer = RequireDirectPeer(target);
        var encoded = ZLinkServiceWireCodec.EncodeBoundSessionUnbound(request);
        var wire = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, encoded);
        try
        {
            await SubmitOrderedBoundSessionAsync(peer, bindingKey, wire, cancellationToken)
                .ConfigureAwait(false);
        }
        catch
        {
            wire.Dispose();
            throw;
        }
    }

    private ValueTask AcceptBoundSessionUnboundAsync(
        Pb.BoundSessionUnbound request,
        CancellationToken cancellationToken
    )
    {
        var handler = RunState(() => _boundSessionUnboundHandler);
        return handler is null ? ValueTask.CompletedTask : handler(request, cancellationToken);
    }

    private void ProcessBoundSessionUnbound(Pb.BoundSessionUnbound request)
    {
        RunRoutedOperation(async () =>
        {
            try
            {
                await AcceptBoundSessionUnboundAsync(
                        request,
                        _stop?.Token ?? CancellationToken.None
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception error)
                when (error is OperationCanceledException or ObjectDisposedException)
            {
                // Shutdown or canceled delivery.
            }
        });
    }

    internal async ValueTask CloseBoundSessionAsync(
        Pb.BoundSessionClose request,
        TimeSpan timeout,
        CancellationToken cancellationToken
    )
    {
        var correlation = request.Correlation;
        var encoded = ZLinkServiceWireCodec.EncodeBoundSessionClose(request);
        var target = RoutingId.From(request.Session.SessionOwnerNodeRid.Span);
        if (target == _routingId)
        {
            // The existing command deadline also cancels a close queued behind egress.
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            deadline.CancelAfter(timeout);
            try
            {
                await AcceptBoundSessionCloseAsync(request, deadline.Token)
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
        var peer = RequireDirectPeer(target);
        using var connection = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            peer.Connection
        );
        var started = _deadlineTimeProvider.GetTimestamp();
        Task<IReadOnlyList<Message>>? response = null;
        var queued = ScheduleBindingSubmissionAsync(
            new BoundSessionOrderKey(
                request.ActorId,
                target,
                RoutingId.From(request.Session.SessionRid.Span),
                request.Session.RetiredBindingGeneration
            ),
            async token =>
            {
                var operation = ZLinkRequestAdmission.Run<IReadOnlyList<Message>>(admission =>
                    RequestNativeDurableWireAsync(
                        target,
                        0,
                        [ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, encoded)],
                        started,
                        timeout,
                        token,
                        requestAdmission: admission
                    )
                );
                response = operation.AsTask();
                await operation.Admitted.ConfigureAwait(false);
            },
            connection.Token
        );
        await AwaitPeerSubmissionAsync(queued, peer.Connection, cancellationToken)
            .ConfigureAwait(false);
        var replyParts = await response!.ConfigureAwait(false);
        try
        {
            if (
                !ZLinkRecordCodec.TryRead(replyParts, ZLinkRecordKind.Service, out var terminal)
                || terminal.PayloadLength != 0
                || !ZLinkServiceWireCodec.TryDecodeBoundSessionTerminal(
                    terminal.Head,
                    Pb.MeshOperationKind.StreamClose,
                    out var reply
                )
                || reply.Correlation != correlation
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ProtocolError,
                    "Invalid bound-session close reply."
                );
            if (reply.TerminalResult != Pb.RequestTerminalResult.Ok)
                throw ZLinkRequestFailureMapper.CreateCompletionException(
                    ZLinkServiceWireCodec.FromWireRequestResult(reply.TerminalResult),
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
        Pb.BoundSessionClose request,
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
        Pb.BoundSessionClose request
    )
    {
        RunRoutedOperation(async () =>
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
                    ZLinkServiceWireCodec.EncodeBoundSessionTerminal(
                        request.Correlation,
                        result,
                        failureCode,
                        new() { OtherwiseCase = new() },
                        Pb.MeshOperationKind.StreamClose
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
        Func<RoutingId, Pb.BoundSessionSend, byte[], ValueTask> handler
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

    private static Message CreateBoundSessionSendWire(Pb.BoundSessionSend record, byte[] frame)
    {
        IReadOnlyList<ReadOnlyMemory<byte>> parts = [frame];
        var payloadSize = ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts);
        var head = ZLinkServiceWireCodec.EncodeApplicationRecord(
            new Pb.ServiceRecord { BoundSessionSend = record },
            payloadSize
        );
        return EncodeMultipartRecord(head, parts);
    }

    internal SubmitResult SendBoundSession(
        RoutingId sessionNodeRid,
        Pb.BoundSessionSend record,
        byte[] frame,
        CancellationToken cancellationToken,
        RoutingId sessionRid
    )
    {
        if (BoundSessionSubmissionClosed || cancellationToken.IsCancellationRequested)
            return SubmitResult.Terminated;
        if (_channelSelection.DirectPeer(sessionNodeRid) is not { Admitted: true } peer)
            return SubmitResult.NotConnected;
        var wire = CreateBoundSessionSendWire(record, frame);
        try
        {
            if (!RunRoutedOperation(SubmitBestEffortAsync))
            {
                wire.Dispose();
                return SubmitResult.Terminated;
            }
        }
        catch
        {
            wire.Dispose();
            throw;
        }
        Publish(MeshMonitorEventKind.MessageSubmitted, peerRid: sessionNodeRid);
        return SubmitResult.Ok;

        async Task SubmitBestEffortAsync()
        {
            try
            {
                await SubmitBoundSessionAsync(
                        peer,
                        new BoundSessionOrderKey(
                            record.Actor.ActorId,
                            sessionNodeRid,
                            sessionRid,
                            record.ExpectedBindingGeneration
                        ),
                        record,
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
        Pb.BoundSessionSend record,
        byte[] frame,
        CancellationToken cancellationToken,
        RoutingId sessionRid
    )
    {
        var stopping = ReceiveStopToken;
        if (BoundSessionSubmissionClosed || stopping.IsCancellationRequested)
            throw BoundSessionSubmissionsClosed();
        cancellationToken.ThrowIfCancellationRequested();
        var peer = RequireDirectPeer(sessionNodeRid);
        var wire = CreateBoundSessionSendWire(record, frame);
        Task submission;
        try
        {
            submission =
                ScheduleRoutedOperation(() =>
                    SubmitBoundSessionAsync(
                        peer,
                        new BoundSessionOrderKey(
                            record.Actor.ActorId,
                            sessionNodeRid,
                            sessionRid,
                            record.ExpectedBindingGeneration
                        ),
                        record,
                        wire,
                        cancellationToken
                    )
                ) ?? throw BoundSessionSubmissionsClosed();
        }
        catch
        {
            wire.Dispose();
            throw;
        }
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

    private async Task AwaitPeerSubmissionAsync(
        Task submission,
        CancellationToken connection,
        CancellationToken caller
    )
    {
        try
        {
            await submission.ConfigureAwait(false);
        }
        catch (OperationCanceledException)
            when (connection.IsCancellationRequested
                && !caller.IsCancellationRequested
                && !ReceiveStopToken.IsCancellationRequested
            )
        {
            throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected);
        }
    }

    private bool BoundSessionSubmissionClosed => _state == MeshNodeState.Stopped || IsDisposing;

    private static ZLinkFrameworkException BoundSessionSubmissionsClosed() =>
        new(
            ZLinkFrameworkErrorKind.ShuttingDown,
            "The mesh node is closed for bound Session submissions."
        );

    private Task SubmitBoundSessionAsync(
        ZLinkMeshDirectPeer peer,
        BoundSessionOrderKey binding,
        Pb.BoundSessionSend record,
        Message wire,
        CancellationToken cancellationToken
    ) =>
        record.HasChannel
            ? SubmitUnreliableBoundSessionAsync(
                peer,
                binding,
                record.Channel,
                wire,
                cancellationToken
            )
            : SubmitOrderedBoundSessionAsync(peer, binding, wire, cancellationToken);

    // Routed scheduler turns establish source order. Keep the actor's tail until
    // Core admission completes, including any wait for a writable route.
    private async Task SubmitOrderedBoundSessionAsync(
        ZLinkMeshDirectPeer peer,
        BoundSessionOrderKey binding,
        Message wire,
        CancellationToken cancellationToken
    )
    {
        using var owner = wire;
        using var connection = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            peer.Connection
        );
        var submission = InBindingOrderAsync(
            binding,
            token => SendDirectRecordAsync(peer.PhysicalRoutingId, wire, token),
            connection.Token
        );
        await AwaitPeerSubmissionAsync(submission, peer.Connection, cancellationToken)
            .ConfigureAwait(false);
    }

    // 04-session/02-session-actor-binding §5: unreliable pushes stay out of the
    // reliable bound-session order queue, while same-channel pushes remain
    // serialized so a newer value never overtakes an older one on the wire.
    private async Task SubmitUnreliableBoundSessionAsync(
        ZLinkMeshDirectPeer peer,
        BoundSessionOrderKey binding,
        uint channel,
        Message wire,
        CancellationToken cancellationToken
    )
    {
        using var owner = wire;
        using var connection = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            peer.Connection
        );
        var submission = InUnreliableChannelOrderAsync(
            (binding, channel),
            token => SendDirectRecordAsync(peer.PhysicalRoutingId, wire, token),
            connection.Token
        );
        await AwaitPeerSubmissionAsync(submission, peer.Connection, cancellationToken)
            .ConfigureAwait(false);
    }

    internal Task? BindingSubmissionTail(BoundSessionOrderKey binding) =>
        _boundSessionSendTails.GetValueOrDefault(binding);

    private Task InBindingOrderAsync(
        BoundSessionOrderKey binding,
        Func<CancellationToken, ValueTask> submit,
        CancellationToken cancellationToken
    ) =>
        InOrderQueueAsync(
            _boundSessionSendTails,
            binding,
            async token =>
            {
                await ReplayBindingRepliesAsync(binding, token);
                await submit(token);
            },
            cancellationToken
        );

    private Task InUnreliableChannelOrderAsync(
        (BoundSessionOrderKey Binding, uint Channel) key,
        Func<CancellationToken, ValueTask> submit,
        CancellationToken cancellationToken
    ) => InOrderQueueAsync(_boundSessionUnreliableTails, key, submit, cancellationToken);

    private async Task InOrderQueueAsync<TKey>(
        Dictionary<TKey, Task> tails,
        TKey key,
        Func<CancellationToken, ValueTask> submit,
        CancellationToken cancellationToken
    )
        where TKey : notnull
    {
        var stopping = ReceiveStopToken;
        using var terminal =
            cancellationToken.CanBeCanceled && stopping.CanBeCanceled
                ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, stopping)
                : null;
        var token =
            terminal?.Token ?? (cancellationToken.CanBeCanceled ? cancellationToken : stopping);
        var previous = tails.GetValueOrDefault(key);
        var send = SendAfterAsync();
        if (send.IsCompleted)
        {
            await send;
            return;
        }
        // A cancelled waiter returns immediately, but its successors still wait
        // for every earlier submission on this key.
        var tail = previous is { IsCompleted: false } ? Task.WhenAll(previous, send) : send;
        tails[key] = tail;
        _ = RemoveCompletedTailAsync();
        await send;

        async Task RemoveCompletedTailAsync()
        {
            await tail.ConfigureAwait(
                ConfigureAwaitOptions.ContinueOnCapturedContext
                    | ConfigureAwaitOptions.SuppressThrowing
            );
            if (ReferenceEquals(tails.GetValueOrDefault(key), tail))
                tails.Remove(key);
        }

        async Task SendAfterAsync()
        {
            if (previous is not null)
                await previous
                    .WaitAsync(token)
                    .ConfigureAwait(
                        ConfigureAwaitOptions.ContinueOnCapturedContext
                            | ConfigureAwaitOptions.SuppressThrowing
                    );
            token.ThrowIfCancellationRequested();
            await submit(token);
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

    // Mesh owns drops before handing a record to the Session owner.
    private void RecordBoundSessionSendDrop(
        RoutingId sourceRid,
        RoutingId targetRid,
        Pb.BoundSessionSend record,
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
                    ActorId: record.Actor.ActorId,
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

    public ValueTask<ZLinkServiceWireCodec.ReplyRelayAckRecord> RelayRelocationReplyAsync(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.ReplyRelayRecord relay,
        ZLinkServiceWireCodec.RequestSourceFence expectedSource,
        IReadOnlyList<Message> payload,
        TimeSpan timeout,
        CancellationToken cancellationToken
    ) =>
        RelayRelocationReplyAsync(
            targetNodeRid,
            relay,
            expectedSource,
            payload,
            timeout,
            cancellationToken,
            null
        );

    internal async ValueTask<ZLinkServiceWireCodec.ReplyRelayAckRecord> RelayRelocationReplyAsync(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.ReplyRelayRecord relay,
        ZLinkServiceWireCodec.RequestSourceFence expectedSource,
        IReadOnlyList<Message> payload,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        BindingRelay? submitted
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
        var pending = new PendingReplyRelay(expectedSource, relay) { Submission = submitted };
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
                submitted?.Submitted.TrySetResult();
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
                var payloadSize =
                    payload.Count == 0
                        ? (long?)null
                        : ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(payload);
                var relayHead = ZLinkServiceWireCodec.EncodeReplyRelay(relay, payloadSize);
                var wire = payloadSize is null
                    ? ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, relayHead)
                    : EncodeMultipartRecord(relayHead, payload);
                try
                {
                    if (submitted is null)
                        await SendRoutedRecordAsync(peer.PhysicalRoutingId, wire, cancellationToken)
                            .ConfigureAwait(false);
                    else
                    {
                        using var owner = wire;
                        await SubmitRelayAsync(
                                submitted,
                                targetNodeRid,
                                wire.AsReadOnlySpan().ToArray(),
                                cancellationToken
                            )
                            .ConfigureAwait(false);
                    }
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
        CancellationToken cancellationToken,
        ZLinkRequestAdmission? requestAdmission = null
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
        var prepareWire = ZLinkServiceWireCodec.CreateRelocationPrepare(prepare);
        var created = new PendingRelocationPrepare(prepareWire);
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
            if (!pending.Wire.Equals(prepareWire))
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
        requestAdmission ??= new ZLinkRequestAdmission();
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
                            .RunAsync(() =>
                                new NativeDurableRequestLifetime(
                                    this,
                                    targetNodeRid,
                                    requestAdmission
                                )
                            )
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
                                    var preAdmission =
                                        ZLinkPreAdmissionCancellation.Rent(CancellationToken.None);
                                    Task<IReadOnlyList<Message>> physical;
                                    Task nativeAdmission;
                                    try
                                    {
                                        physical = SubmitServiceSegmentsAsync(
                                                physicalRoutingId,
                                                [
                                                    ZLinkRecordCodec.Encode(
                                                        ZLinkRecordKind.Service,
                                                        prepareWire
                                                    ),
                                                ],
                                                operation.Deadline - _deadlineClock.Elapsed,
                                                out nativeAdmission,
                                                preAdmission.Token,
                                                admission: replyAdmission,
                                                requestAdmission: requestAdmission
                                            )
                                            .AsTask();
                                    }
                                    catch
                                    {
                                        preAdmission.Dispose();
                                        throw;
                                    }
                                    if (!nativeAdmission.IsCompleted)
                                    {
                                        preAdmission.ObserveAdmission(nativeAdmission);
                                        operation.AttachPreAdmission(preAdmission);
                                    }
                                    var chunks = SubmitChunksAsync();
                                    _ = ObserveNativeDeadlineReplyAsync(
                                        operation,
                                        physical,
                                        decode,
                                        chunks,
                                        publishReady,
                                        receiveAdmission: replyAdmission,
                                        preAdmission: preAdmission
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
                PacketName: nameof(WireCommand.RelocationPrepare),
                CorrelationId: $"{prepare.RelocationId.High:x16}{prepare.RelocationId.Low:x16}:{prepare.TargetAttemptGeneration}",
                SourceRid: prepare.SourceNodeRid.ToHex(),
                TargetRid: prepare.Target.NodeRid.ToHex(),
                ServerRid: _routingId.ToHex(),
                SpotId: prepare.Object.Kind == (byte)ZLinkPlacementObjectKind.Actor
                    ? null
                    : prepare.Object.ObjectId,
                ActorId: prepare.Object.Kind == (byte)ZLinkPlacementObjectKind.Actor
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
        Pb.ActorLeft command,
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
                ZLinkServiceWireCodec.EncodeActorLeft(command),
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
                    ZLinkRelocationRole.Source,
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

    internal void BeginSessionOrderCheck(
        RoutingId sessionOwnerNodeRid,
        ZLinkServiceWireCodec.SessionRelocationSealRecord seal
    )
    {
        var key = PendingSessionRelocationKey.Create(sessionOwnerNodeRid, seal);
        var fingerprint = SHA256.HashData(ZLinkServiceWireCodec.EncodeSessionRelocationSeal(seal));
        if (
            !_sessionRelocationSealReplyTerminals.TryGetValue(key, out var first)
            || !CryptographicOperations.FixedTimeEquals(first.Fingerprint, fingerprint)
            || !_sessionRelocationSealReplyTerminals.TryRemove(
                new KeyValuePair<PendingSessionRelocationKey, PendingSessionRelocationSeal>(
                    key,
                    first
                )
            )
        )
            throw new InvalidDataException("The order check requires a matching initial seal.");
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
        // Relocation §4.2 ties the order proof to the connection carrying 42.
        // A new admission for the same RID cannot acknowledge that submission.
        var connection = peer.Connection;
        var pending = GetOrReplacePendingSessionRelocationSeal(key, fingerprint, seal, connection);
        try
        {
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(
                cancellationToken,
                connection,
                _stop?.Token ?? CancellationToken.None
            );
            deadline.CancelAfter(timeout > TimeSpan.Zero ? timeout : DefaultServiceRequestTimeout);
            var submission = pending.SubmitAsync(
                this,
                (token, submissionState) =>
                    SendCanonicalRelocationRecordAsync(peer, encoded, token, submissionState),
                deadline.Token
            );
            await submission.WaitAsync(deadline.Token).ConfigureAwait(false);
            // WaitAsync returns an already completed result even for a cancelled token.
            connection.ThrowIfCancellationRequested();
            var response = await pending
                .Completion.Task.WaitAsync(deadline.Token)
                .ConfigureAwait(false);
            _sessionRelocationSealReplyTerminals.TryAdd(key, pending);
            return response;
        }
        catch (OperationCanceledException)
            when (connection.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "The session owner disconnected before acknowledging the seal.",
                ZLinkRetryAdvice.DoNotRetry
            );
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

    internal PendingSessionRelocationSeal GetOrReplacePendingSessionRelocationSeal(
        PendingSessionRelocationKey key,
        byte[] fingerprint,
        ZLinkServiceWireCodec.SessionRelocationSealRecord request,
        CancellationToken connection
    )
    {
        var pending = new PendingSessionRelocationSeal(
            fingerprint,
            request,
            connection,
            submitted: false
        );
        while (!_pendingSessionRelocationSeals.TryAdd(key, pending))
        {
            if (!_pendingSessionRelocationSeals.TryGetValue(key, out var existing))
                continue;
            if (!CryptographicOperations.FixedTimeEquals(existing.Fingerprint, fingerprint))
                throw new InvalidDataException("A command 42 retry changed fields.");
            if (existing.Connection == connection)
                return existing;
            if (_pendingSessionRelocationSeals.TryUpdate(key, pending, existing))
                return pending;
        }
        return pending;
    }

    private ValueTask SendCanonicalRelocationRecordAsync(
        Peer expectedPeer,
        byte[] encoded,
        CancellationToken cancellationToken,
        Action<PendingSessionRelocationSeal.SubmissionState>? submissionState = null
    ) =>
        SendCanonicalRelocationRecordAsync(
            expectedPeer,
            [encoded],
            cancellationToken,
            submissionState
        );

    private async ValueTask SendCanonicalRelocationRecordAsync(
        Peer expectedPeer,
        IReadOnlyList<ReadOnlyMemory<byte>> wire,
        CancellationToken cancellationToken,
        Action<PendingSessionRelocationSeal.SubmissionState>? submissionState = null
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

        await SendRoutedAsync(
                expectedPeer.PhysicalRoutingId,
                wire,
                cancellationToken,
                submissionState
            )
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
        Pb.MetadataFrame? metadata = default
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
        Pb.MetadataFrame? metadata = default,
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

    internal static readonly TimeSpan DefaultServiceRequestTimeout = TimeSpan.FromSeconds(30);

    private SubmitResult SubmitInstanceSpotActivation(
        InstanceSpotActivationTarget target,
        string sourceSpotId,
        IReadOnlyList<Message> parts,
        bool request,
        MeshOperationId? requestedOperationId,
        out MeshOperationId operationId,
        ulong deadlineUnixMs,
        TimeSpan timeout,
        Pb.MetadataFrame? metadata,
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
        var payloadSize = ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts);
        var head = ZLinkServiceWireCodec.EncodeInstanceSpotActivation(
            operation,
            metadata,
            payloadSize
        );
        IReadOnlyList<Message>? requestWire = request ? [EncodeMultipartRecord(head, parts)] : null;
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
            ? SubmitRoutedApplicationSend(peer!, EncodeMultipartRecord(head, parts))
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

    private SubmitResult SubmitRoutedApplicationSend(Peer peer, Message wire)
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
        ulong targetNodeGeneration,
        string spotId,
        string stableType,
        string contentType,
        ReadOnlyMemory<byte> payload,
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
        return SubmitInfrastructureOperation(
            targetNodeRid,
            targetNodeGeneration,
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
                        deadlineUnixMs,
                        targetNodeRid,
                        targetNodeGeneration,
                        contentType,
                        payload
                    )
                ),
            out operationId,
            timeout,
            payload: payload
        );
    }

    internal SubmitResult CreateUserSpot(
        RoutingId targetNodeRid,
        ulong targetNodeGeneration,
        string spotId,
        string stableType,
        ZLinkCreationOperationId creationOperation,
        string contentType,
        ReadOnlyMemory<byte> payload,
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
            targetNodeGeneration,
            MeshOperationKind.UserSpotCreate,
            (correlation, _) =>
                ZLinkServiceWireCodec.EncodeUserSpotCreate(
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
                        targetNodeRid,
                        targetNodeGeneration,
                        contentType,
                        payload
                    )
                ),
            out _,
            timeout,
            correlationId,
            payload: payload
        );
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
        ulong targetNodeGeneration,
        string actorId,
        string stableType,
        string contentType,
        ReadOnlyMemory<byte> payload,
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
        return SubmitInfrastructureOperation(
            targetNodeRid,
            targetNodeGeneration,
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
                        deadlineUnixMs,
                        targetNodeRid,
                        targetNodeGeneration,
                        contentType,
                        payload
                    )
                ),
            out operationId,
            timeout,
            payload: payload
        );
    }

    internal SubmitResult CreateActorRemote(
        RoutingId targetNodeRid,
        ulong targetNodeGeneration,
        string actorId,
        string stableType,
        ZLinkCreationOperationId creationOperation,
        string contentType,
        ReadOnlyMemory<byte> payload,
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
            targetNodeGeneration,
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
                        deadlineUnixMs,
                        targetNodeRid,
                        targetNodeGeneration,
                        contentType,
                        payload
                    )
                ),
            out _,
            timeout,
            correlationId,
            payload: payload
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

    internal int RetainedUserSpotOperationCount =>
        AwaitStateLane(_remoteUserSpotLane.RunAsync(() => _remoteUserSpotOperations.Count));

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
                        : ChannelsForGeneration(peer, generation),
                    generation,
                    peer?.Admission is { } admission && admission.LifecycleGeneration == generation
                        ? admission.RuntimeState
                        : null
                );
        }
    }

    internal readonly record struct TopologyPeer(
        RoutingId Rid,
        MeshPeerState State,
        IReadOnlyDictionary<string, uint>? Channels,
        ulong LifecycleGeneration,
        ZLinkFrameworkRuntimeState? HostState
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

    public void SetActorAuthority(
        ActorRef actor,
        ulong authorityOwnerGeneration,
        ZLinkRelocationOrigin? origin = null
    )
    {
        if (authorityOwnerGeneration == 0 || !TryGetActor(actor, out var current))
            throw new InvalidOperationException(
                $"Actor '{actor.ActorId}' does not match the local authority update."
            );
        current.SetAuthorityOwnerGeneration(authorityOwnerGeneration, origin);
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
            ),
            new ZLinkApplicationPayloadEnvelope(
                request.PacketName,
                request.ContentType,
                request.ApplicationPayload
            )
        );
        var submit = SubmitNativeDurableRequest(
            request.TargetNodeRid,
            request.TargetNodeGeneration,
            operation,
            [
                ZLinkRecordCodec.Encode(
                    ZLinkRecordKind.Service,
                    head,
                    request.ApplicationPayload.Span
                ),
            ]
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
        Pb.MetadataFrame? metadata = default
    ) => SendToNode(targetRid, parts, flags, metadata, null);

    internal SubmitResult SendToNode(
        RoutingId targetRid,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        Pb.MetadataFrame? metadata,
        Action<Exception>? failureObserver
    ) =>
        SubmitApplication(
            targetRid,
            WireCommand.NodeSend,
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
        Pb.MetadataFrame? metadata = default
    ) =>
        SubmitRequest(
            targetRid,
            WireCommand.NodeRequest,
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
        Pb.MetadataFrame? metadata = default
    )
    {
        ArgumentNullException.ThrowIfNull(callback);
        var submit = SubmitRequest(
            targetRid,
            WireCommand.NodeRequest,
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
        Pb.MetadataFrame? metadata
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
            WireCommand.ChannelSend,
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
        Pb.MetadataFrame? metadata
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
            WireCommand.ChannelRequest,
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
        Pb.MetadataFrame? metadata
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
            WireCommand.ChannelRequest,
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
        Pb.MetadataFrame? metadata
    )
    {
        ZLinkMeshMetadataCodec.ValidateWireMetadata(metadata);
        var localTargets = _spots
            .Values.Where(spot => spot.Matches(channelName, topic))
            .OrderBy(static spot => spot.RoutingId, ZLinkRoutingIdOrder.Instance)
            .ToArray();
        var localJobs = localTargets.Length == 0 ? [] : new LocalMulticastJob[localTargets.Length];
        for (var index = 0; index < localJobs.Length; index++)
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
                metadata,
                0,
                retained.Count,
                0,
                0,
                null
            );
            record.ApplicationPayloadBytes = SumParts(retained, 1);
            localJobs[index] = new(
                MailboxKey.ForSpot(localTargets[index], MeshReadyDomains.Application),
                record,
                retained
            );
        }
        if (localJobs.Length != 0)
            PostLocalMulticast(localJobs);

        var targets = RunState(() => _channelSelection.Candidates(channelName));
        Message? multicastRecord = null;
        try
        {
            foreach (var target in targets)
            {
                if (target.RoutingId == _routingId)
                    continue;
                var (peer, ownerInvalid) = RunState(() =>
                {
                    _peersByRid.TryGetValue(target.RoutingId, out var value);
                    return (value, IsPeerOwnerKnownInvalidUnderLock(target.RoutingId));
                });
                if (ownerInvalid)
                    continue;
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

                if (multicastRecord is null)
                {
                    var payloadSize =
                        ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts);
                    var head = ZLinkServiceWireCodec.EncodeLogicalMulticastRecord(
                        channelName,
                        topic,
                        sourceSpotId,
                        metadata,
                        payloadSize
                    );
                    multicastRecord = EncodeMultipartRecord(head, parts);
                }
                var reporter = _logicalMulticastDispatchErrors;
                var scheduled =
                    reporter?.Enabled == true
                        ? TryScheduleRoutedSend(
                            peer.PhysicalRoutingId,
                            multicastRecord.Copy(),
                            error =>
                                ObserveLogicalMulticastFailure(
                                    channelName,
                                    topic,
                                    target.RoutingId,
                                    ClassifyLogicalMulticastFailure(error)
                                )
                        )
                        : TryScheduleRoutedSend(peer.PhysicalRoutingId, multicastRecord.Copy());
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
        finally
        {
            multicastRecord?.Dispose();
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

    internal void CloseOperations()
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
        new(
            ZLinkRuntimeTaskRunner.RunDisposal(
                ref _disposeTask,
                () => DisposeWithDefaultBoundAsync(getRemainingShutdownLinger: null)
            )
        );

    internal ValueTask DisposeAsync(Func<TimeSpan>? getRemainingShutdownLinger) =>
        new(
            ZLinkRuntimeTaskRunner.RunDisposal(
                ref _disposeTask,
                () => DisposeWithDefaultBoundAsync(getRemainingShutdownLinger)
            )
        );

    public ValueTask ForceStopAsync(CancellationToken cancellationToken)
    {
        DisableShutdownLinger();
        return new(
            ZLinkRuntimeTaskRunner.RunDisposal(
                ref _disposeTask,
                () =>
                    cancellationToken.CanBeCanceled
                        ? DisposeCoreAsync(cancellationToken, getRemainingShutdownLinger: null)
                        : DisposeWithDefaultBoundAsync(getRemainingShutdownLinger: null)
            )
        );
    }

    private async Task DisposeWithDefaultBoundAsync(Func<TimeSpan>? getRemainingShutdownLinger)
    {
        using var shutdownBound = new CancellationTokenSource(_inboundOperationShutdownTimeout);
        await DisposeCoreAsync(shutdownBound.Token, getRemainingShutdownLinger)
            .ConfigureAwait(false);
    }

    private async Task DisposeCoreAsync(
        CancellationToken shutdownToken,
        Func<TimeSpan>? getRemainingShutdownLinger
    )
    {
        var failures = new ZLinkFailureCollector();
        CloseSubmissions();
        var (receiveLoop, cancellation) = RunState(() =>
        {
            var callbacks = _stop is null ? Task.CompletedTask : Peer.CancelOutsideLaneAsync(_stop);
            SignalReceiveOwner();
            return (_receiveLoop, callbacks);
        });
        await failures.CaptureAsync(() => new ValueTask(cancellation)).ConfigureAwait(false);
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
        RunState(() =>
        {
            _selectedRoutes.Clear();
            ClearAllEndedAdmissionsUnderLock();
            _retirePeerWhenRouteEnds.Clear();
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
            if (socket is not null)
            {
                socket.Options.Linger =
                    Volatile.Read(ref _lingerDisabled) != 0 || getRemainingShutdownLinger is null
                        ? TimeSpan.Zero
                        : ComputeShutdownLinger(getRemainingShutdownLinger());
                _beforeSocketDispose?.Invoke(socket);
                socket.Dispose();
            }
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
        Pb.MetadataFrame? metadata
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
        Pb.MetadataFrame? metadata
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
        Pb.MetadataFrame? metadata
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
        Pb.MetadataFrame? metadata,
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

        using var routeHeader = ZLinkEnvelopeCodec.AttachRouteMetadata(ref parts, metadata);
        var preparation = TryPrepareRemoteSpotWire(
            targetRid,
            sourceSpotId,
            spotId,
            spotGeneration,
            operationId,
            request: false,
            operation: null,
            route,
            parts,
            out var peer,
            out var head,
            out _
        );
        if (preparation != SubmitResult.Ok)
            throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)preparation);
        await SendDirectRecordAsync(
                peer.PhysicalRoutingId,
                EncodeMultipartRecord(head, parts),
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
        Pb.MetadataFrame? metadata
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
        Pb.MetadataFrame? metadata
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
            var payloadSize = requestParts is { Count: > 0 }
                ? ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(requestParts)
                : 0;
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
                ),
                payloadSize == 0 ? null : ZLinkServiceWireCodec.FrameworkMultipartDescriptor(),
                payloadSize
            );
            var applicationRecord =
                payloadSize == 0
                    ? ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, head)
                    : EncodeMultipartRecord(head, requestParts!);
            var submit = SubmitNativeDurableRequest(
                targetNodeRid,
                targetAuthority.TargetNodeGeneration,
                operation,
                [applicationRecord]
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
        Pb.MetadataFrame? metadata,
        CancellationToken cancellationToken,
        Pb.InstanceRouteV1.Types.Case1? readyRoute = null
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
        Message wire;
        if (readyRoute is not null)
        {
            var payloadSize = ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts);
            var head = ZLinkServiceWireCodec.EncodeInstanceSpotReady(
                readyRoute,
                _lifecycleGeneration,
                _routingId,
                sourceSpotId,
                default,
                false,
                metadata,
                payloadSize
            );
            wire = EncodeMultipartRecord(head, parts);
        }
        else
        {
            using var routeHeader = ZLinkEnvelopeCodec.AttachRouteMetadata(ref parts, metadata);
            var head = ZLinkServiceWireCodec.EncodeSpotRecord(
                false,
                0,
                NextStandaloneOperationId(),
                sourceSpotId,
                spotId,
                spotGeneration,
                targetRid,
                authority.TargetNodeGeneration,
                authority.AuthorityOwnerGeneration,
                authority.OwnerLeaseGeneration,
                0,
                ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts)
            );
            wire = EncodeMultipartRecord(head, parts);
        }
        await SendDirectRecordAsync(peer.PhysicalRoutingId, wire, cancellationToken)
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
        Pb.MetadataFrame? metadata,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        Pb.InstanceRouteV1.Types.Case1? readyRoute = null,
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
        IReadOnlyList<Message> wire;
        if (readyRoute is not null)
        {
            var payloadSize = ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts);
            var head = ZLinkServiceWireCodec.EncodeInstanceSpotReady(
                readyRoute,
                _lifecycleGeneration,
                _routingId,
                sourceSpotId,
                operationId,
                true,
                metadata,
                payloadSize
            );
            wire = [EncodeMultipartRecord(head, parts)];
        }
        else
        {
            using var routeHeader = ZLinkEnvelopeCodec.AttachRouteMetadata(ref parts, metadata);
            var head = ZLinkServiceWireCodec.EncodeSpotRecord(
                true,
                operationId.Low,
                operationId,
                sourceSpotId,
                spotId,
                spotGeneration,
                targetRid,
                authority.TargetNodeGeneration,
                authority.AuthorityOwnerGeneration,
                authority.OwnerLeaseGeneration,
                0,
                ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts)
            );
            wire = CreateStatefulMessages(head, parts);
        }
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
                wire,
                requestStarted,
                timeout,
                cancellationToken,
                static (reply, state) =>
                {
                    state.Node.Publish(
                        MeshMonitorEventKind.MessageSubmitted,
                        peerRid: state.Target
                    );
                    return DecodeDirectApplicationReply(
                        state.Correlation,
                        reply,
                        state.InstanceRequest
                            ? Pb.MeshOperationKind.InstanceSpotRequest
                            : Pb.MeshOperationKind.SpotRequest
                    );
                },
                (
                    Node: this,
                    Target: targetRid,
                    Correlation: operationId.Low,
                    InstanceRequest: readyRoute is not null
                ),
                static failure => failure,
                requestAdmission: requestAdmission,
                absoluteDeadline: requestDeadline,
                originalRequest: pendingRequest,
                getOutboundDrainingToken: _getOutboundDrainingToken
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

    private delegate void WriteMultipart<T>(
        Span<byte> destination,
        int offset,
        IReadOnlyList<T> parts
    );

    internal static Message EncodeMultipartRecord(
        ReadOnlySpan<byte> head,
        IReadOnlyList<Message> parts
    ) =>
        EncodeMultipartRecord(
            head,
            parts,
            ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts),
            ZLinkApplicationPayloadEnvelopeCodec.WriteMultipartPayload
        );

    private static Message EncodeMultipartRecord(
        ReadOnlySpan<byte> head,
        IReadOnlyList<ReadOnlyMemory<byte>> parts
    ) =>
        EncodeMultipartRecord(
            head,
            parts,
            ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts),
            ZLinkApplicationPayloadEnvelopeCodec.WriteMultipartPayload
        );

    private static Message EncodeMultipartRecord<T>(
        ReadOnlySpan<byte> head,
        IReadOnlyList<T> parts,
        long payloadSize,
        WriteMultipart<T> write
    )
    {
        var record = ZLinkRecordCodec.Allocate(
            ZLinkRecordKind.Service,
            head.Length,
            checked((int)payloadSize)
        );
        try
        {
            var body = record.AsSpan()[ZLinkRecordCodec.PrefixSize..];
            head.CopyTo(body);
            ZLinkApplicationPayloadEnvelopeCodec.ObserveEncoding("packed-write");
            write(body, head.Length, parts);
            return record;
        }
        catch
        {
            record.Dispose();
            throw;
        }
    }

    private static IReadOnlyList<Message> CreateStatefulMessages(
        byte[] head,
        IReadOnlyList<Message> parts
    )
    {
        ZLinkApplicationPayloadEnvelopeCodec.ObserveEncoding("wire-list");
        return [EncodeMultipartRecord(head, parts)];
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
        Pb.MetadataFrame? metadata,
        SpotMessageFollowRoute? messageFollowRoute = null,
        Pb.InstanceRouteV1.Types.Case1? readyRoute = null,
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
            using var routeHeader = ZLinkEnvelopeCodec.AttachRouteMetadata(ref parts, metadata);
            var preparation = TryPrepareRemoteSpotWire(
                targetNodeRid,
                sourceSpotId,
                targetSpotId,
                targetSpotGeneration,
                routedOperationId,
                request,
                operation,
                messageFollowRoute,
                parts,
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
                    CreateStatefulMessages(head, parts),
                    requestAdmission,
                    (pending, result, replies) =>
                        CompleteNativeApplicationRequest(pending, result, replies)
                );
            return SubmitRoutedApplicationSend(peer, EncodeMultipartRecord(head, parts));
        }
        ZLinkMeshMetadataCodec.ValidateWireMetadata(metadata);
        var hasLocalAuthority = _observedSpotAuthorities.TryGetValue(
            new ObservedSpotAuthorityKey(targetNodeRid, targetSpotId),
            out var localAuthority
        );
        if (messageFollowRoute is { } followRoute)
        {
            if (!TryValidateMessageFollowRoute(followRoute, out localAuthority))
                return SubmitResult.InvalidState;
            hasLocalAuthority = true;
        }
        SpotTargetAdmission? spotTargetAdmission = null;
        if (
            !TryAcceptDirectSpot(
                targetSpotId,
                targetSpotGeneration,
                hasLocalAuthority ? localAuthority : null,
                readyRoute?.Authority.OwnerId,
                out var spot,
                exactGeneration: messageFollowRoute is not null
            )
        )
        {
            if (readyRoute is { InstanceIntent: true } && request && operation is not null)
            {
                var failureCode =
                    spot is not null && spot.LifecycleGeneration < targetSpotGeneration
                        ? Pb.FrameworkErrorCode.SpotGenerationStale
                        : Pb.FrameworkErrorCode.SpotMoving;
                _ = CompleteManagedOperationAsync(
                    operation,
                    RequestResult.Conflict,
                    (int)failureCode,
                    []
                );
                return SubmitResult.Ok;
            }
            if (
                readyRoute is not null
                || !hasLocalAuthority
                || spot is not { IsActive: true }
                || !TryAcceptStagedSpotIngress(
                    spot,
                    ZLinkPlacementObjectKind.UserSpot,
                    targetSpotId,
                    targetSpotGeneration,
                    localAuthority,
                    instanceOwnerId: null,
                    exactGeneration: messageFollowRoute is not null,
                    requestAdmission: requestAdmission,
                    reject: error =>
                    {
                        if (operation is { } pending)
                        {
                            if (error is not null)
                            {
                                var failure = ClassifySpotStoreReadFailure(error);
                                ReportSpotRejection(
                                    targetSpotId,
                                    _routingId,
                                    true,
                                    failure.ErrorCode,
                                    ZLinkDispatchErrorSurface.SpotRoute,
                                    error
                                );
                                _ = CompleteManagedOperationAsync(
                                    pending,
                                    failure.Result,
                                    failure.FailureErrno,
                                    []
                                );
                            }
                            else
                                _ = CompleteManagedOperationAsync(
                                    pending,
                                    RequestResult.NotFound,
                                    0,
                                    []
                                );
                        }
                        else
                            ReportSpotRejection(
                                targetSpotId,
                                _routingId,
                                false,
                                Pb.FrameworkErrorCode.SpotGenerationStale,
                                ZLinkDispatchErrorSurface.SpotRoute,
                                error
                            );
                    },
                    cancellationToken: operation?.Token ?? _stop?.Token ?? CancellationToken.None,
                    requestDeadline: operation?.Deadline,
                    readyInstanceRoute: null,
                    out spotTargetAdmission
                )
            )
                return SubmitResult.NotFound;
        }
        if (!hasLocalAuthority)
            localAuthority = new ObservedAuthority(
                _lifecycleGeneration,
                spot.AuthorityOwnerGeneration,
                checked((ulong)Volatile.Read(ref _localOwnerLeaseGeneration))
            );

        Func<IReadOnlyList<Message>, SubmitResult>? reply = null;
        Func<RequestResult, uint, SubmitResult>? terminalReply = null;
        if (request && operation is not null)
        {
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
            terminalReply = (result, failureCode) =>
            {
                _ = CompleteManagedOperationAsync(operation, result, (int)failureCode, []);
                return SubmitResult.Ok;
            };
        }
        if (readyRoute is not null)
            spotTargetAdmission ??= AdmitBehindEntering(targetSpotId, readyRoute);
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
            metadata,
            0,
            retained.Count,
            0,
            0,
            spotTargetAdmission,
            reply,
            terminalReply: terminalReply,
            targetNodeGeneration: localAuthority.TargetNodeGeneration,
            authorityOwnerGeneration: localAuthority.AuthorityOwnerGeneration,
            ownerLeaseGeneration: localAuthority.OwnerLeaseGeneration,
            messageFollowHopCount: messageFollowRoute?.MessageFollowHopCount ?? 0,
            replyRouteId: request ? operation?.OperationId.Low ?? 0 : 0,
            deadlineUnixMs: request
                ? messageFollowRoute?.DeadlineUnixMs
                    ?? operation?.DeadlineUnixMs
                    ?? throw new InvalidOperationException(
                        "Spot requests require an absolute deadline."
                    )
                : 0,
            readyInstanceRoute: spotTargetAdmission is null ? readyRoute : null,
            targetSpot: spot
        );
        record.ApplicationPayloadBytes = SumParts(retained, 1);
        EnqueueOwned(
            MailboxKey.ForSpot(spot, MeshReadyDomains.Application),
            record,
            retained,
            requestAdmission: spotTargetAdmission?.Admission is null ? requestAdmission : null
        );
        return SubmitResult.Ok;
    }

    // Location runtime §7.1: messages enter in arrival order, so one on the Ready route stays behind
    // those that still read the authority. Null when there is none, which is the usual case.
    private SpotTargetAdmission? AdmitBehindEntering(
        string spotId,
        Pb.InstanceRouteV1.Types.Case1? readyInstanceRoute
    ) =>
        Volatile.Read(ref _instanceSpotActivationTarget)?.Entering(spotId) is { } entering
            ? AdmitBehind(entering, readyInstanceRoute)
            : null;

    private static SpotTargetAdmission AdmitBehind(
        Task entering,
        Pb.InstanceRouteV1.Types.Case1? readyInstanceRoute
    ) =>
        new(
            async () =>
            {
                await entering.ConfigureAwait(false);
                return DeliveryDecision.Accepted;
            },
            Reject: null,
            ReadyInstanceRoute: readyInstanceRoute
        );

    private TimeSpan? ReadIngressDeadline(ZLinkMultipartPayloadView payload)
    {
        if (payload.Count == 0)
            return null;
        try
        {
            var headerView = ZLinkEnvelopeCodec.DecodeHeaderView(payload, validateFlow: false);
            if (!headerView.TryGetDeadline(out var deadline))
                return null;
            var remaining = deadline - _deadlineTimeProvider.GetUtcNow();
            return remaining > TimeSpan.Zero ? _deadlineClock.Elapsed + remaining : null;
        }
        catch (ZLinkEnvelopeProtocolException)
        {
            // Spec 06 §5 applies the receiving node's default to an unreadable header.
            return null;
        }
    }

    private bool TryAcceptStagedSpotIngress(
        ZLinkManagedSpot spot,
        ZLinkPlacementObjectKind objectKind,
        string targetSpotId,
        ulong targetSpotGeneration,
        ObservedAuthority authority,
        string? instanceOwnerId,
        bool exactGeneration,
        ZLinkRequestAdmission? requestAdmission,
        Action<Exception?> reject,
        CancellationToken cancellationToken,
        TimeSpan? requestDeadline,
        Pb.InstanceRouteV1.Types.Case1? readyInstanceRoute,
        out SpotTargetAdmission? admission
    )
    {
        var read = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var ingress = new SpotRelocationIngress(
            objectKind,
            targetSpotId,
            targetSpotGeneration,
            authority.TargetNodeGeneration,
            authority.AuthorityOwnerGeneration,
            authority.OwnerLeaseGeneration,
            authority.SourceNodeRid,
            authority.SourceNodeGeneration
        );
        var confirm = RunState(() => _canonicalRelocationTarget)
            ?.ConfirmSpotIngress(ingress, read.Token);
        if (confirm is null)
        {
            read.Dispose();
            admission = null;
            return IsPublishedTarget();
        }

        async Task<DeliveryDecision> ConfirmAsync()
        {
            using (read)
            {
                // Spec 06 §5: queue time counts against the caller's deadline. The node default
                // starts at the Store read and never limits initialization or the handler.
                var remaining = requestDeadline is { } due
                    ? due - _deadlineClock.Elapsed
                    : DefaultRequestTimeout;
                if (remaining <= TimeSpan.Zero)
                    throw new TimeoutException(
                        "Spot request expired before authority verification."
                    );
                read.CancelAfter(remaining);
                try
                {
                    read.Token.ThrowIfCancellationRequested();
                    var accepted = await confirm().WaitAsync(read.Token).ConfigureAwait(false);
                    read.Token.ThrowIfCancellationRequested();
                    return accepted || IsPublishedTarget()
                        ? spot.Receive(authority, ingress.ConfirmedOrigin)
                        : DeliveryDecision.Rejected;
                }
                catch (OperationCanceledException error)
                    when (read.IsCancellationRequested && !cancellationToken.IsCancellationRequested
                    )
                {
                    throw new TimeoutException("Spot authority Store read timed out.", error);
                }
            }
        }

        admission = new SpotTargetAdmission(
            ConfirmAsync,
            reject,
            requestAdmission,
            readyInstanceRoute
        );
        return true;

        // Publication can advance while ingress resolves staging or reads the Store.
        bool IsPublishedTarget() =>
            TryAcceptDirectSpot(
                targetSpotId,
                targetSpotGeneration,
                authority,
                instanceOwnerId,
                out var current,
                exactGeneration: exactGeneration
            ) && ReferenceEquals(current, spot);
    }

    private static bool TryValidateMessageFollowRoute(
        SpotMessageFollowRoute route,
        out ObservedAuthority authority
    )
    {
        if (
            route.OperationId == default
            || route.TargetNodeGeneration == 0
            || route.AuthorityOwnerGeneration == 0
            || route.OwnerLeaseGeneration == 0
            || route.MessageFollowHopCount is 0 or > 8
        )
        {
            authority = default;
            return false;
        }
        authority = new ObservedAuthority(
            route.TargetNodeGeneration,
            route.AuthorityOwnerGeneration,
            route.OwnerLeaseGeneration
        );
        return true;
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
                        || spot.MatchesAuthority(observed)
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
        SpotMessageFollowRoute? messageFollowRoute,
        IReadOnlyList<Message> parts,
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
            if (!TryValidateMessageFollowRoute(messageFollowRouteValue, out authority))
                return SubmitResult.InvalidState;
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
        head = ZLinkServiceWireCodec.EncodeSpotRecord(
            request,
            operation?.OperationId.Low ?? 0,
            routedOperationId,
            sourceSpotId,
            targetSpotId,
            targetSpotGeneration,
            targetNodeRid,
            authority.TargetNodeGeneration,
            authority.AuthorityOwnerGeneration,
            authority.OwnerLeaseGeneration,
            messageFollowRoute?.MessageFollowHopCount ?? 0,
            ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts)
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

    private ZLinkServiceWireCodec.ReceivedWireDeadline? CaptureLocalOperationDeadline(
        bool request,
        PendingOperation? operation
    )
    {
        if (!request || operation is null || operation.Deadline == TimeSpan.MaxValue)
            return null;
        var timestamp = _deadlineTimeProvider.GetTimestamp();
        var remaining = operation.Deadline - _deadlineTimeProvider.GetElapsedTime(0, timestamp);
        return remaining > TimeSpan.Zero
            ? new ZLinkServiceWireCodec.ReceivedWireDeadline(
                remaining,
                timestamp,
                _deadlineTimeProvider
            )
            : null;
    }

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
            var head = ZLinkServiceWireCodec.EncodeActorRecord(
                false,
                0,
                operationId,
                actorRef,
                authority.TargetNodeGeneration,
                authority.AuthorityOwnerGeneration,
                authority.OwnerLeaseGeneration,
                ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts)
            );
            await SendDirectRecordAsync(
                    peer.PhysicalRoutingId,
                    EncodeMultipartRecord(head, parts),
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

    internal async ValueTask SubmitActorPacketAsync(
        RoutingId targetNodeRid,
        ulong targetNodeGeneration,
        Pb.ServiceRecord wire,
        IReadOnlyList<Message> parts,
        ulong correlation,
        TimeSpan timeout,
        Func<byte[]?, Exception?, ValueTask>? complete,
        CancellationToken cancellationToken,
        CancellationToken? boundLifetime = null,
        Func<Task>? reserveBoundReply = null,
        Action? releaseBoundReplyReservation = null
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (targetNodeRid == _routingId)
        {
            var stateful = ZLinkServiceWireCodec.ProjectStateful(
                wire,
                _meshName,
                _deadlineTimeProvider
            );
            var authority = new ObservedAuthority(
                stateful.TargetNodeGeneration,
                stateful.AuthorityOwnerGeneration,
                stateful.OwnerLeaseGeneration
            );
            if (!MatchesStatefulTarget(stateful))
                throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected);
            if (!TryGetCurrentActorRoute(stateful.TargetActor, authority, out var actor))
                throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotFound);

            Func<IReadOnlyList<Message>, SubmitResult>? reply = complete is null
                ? null
                : replyParts =>
                {
                    if (replyParts.Count != 1)
                        return SubmitResult.InvalidArgument;
                    var frame = replyParts[0].ToArray();
                    return RunInboundOperation(() => complete(frame, null).AsTask())
                        ? SubmitResult.Ok
                        : SubmitResult.Terminated;
                };
            var record = new MeshReceiveRecord(
                correlation != 0 ? MeshRecordKind.ActorRequest : MeshRecordKind.ActorSend,
                MeshReadyDomains.Application,
                _routingId,
                string.Empty,
                _lifecycleGeneration,
                default,
                stateful.OperationId,
                MeshOperationKind.ActorRequest,
                null,
                null,
                null,
                0,
                parts.Count,
                0,
                0,
                null,
                reply,
                targetNodeGeneration: stateful.TargetNodeGeneration,
                authorityOwnerGeneration: stateful.AuthorityOwnerGeneration,
                ownerLeaseGeneration: stateful.OwnerLeaseGeneration,
                messageFollowHopCount: stateful.MessageFollowHopCount,
                replyRouteId: correlation,
                deadlineUnixMs: stateful.DeadlineUnixMs,
                actorPacket: ZLinkServiceWireCodec.ActorCommand(wire),
                requestDeadline: stateful.ReceivedRequestDeadline,
                hasResolvedRequestDeadline: stateful.HasResolvedRequestDeadline
            )
            {
                ApplicationPayloadBytes = SumParts(parts, 1),
            };
            var retained = CloneParts(parts);
            ZLinkApplicationJobQueueRecordOwner? owner = null;
            try
            {
                if (_applicationJobQueue is { } queue)
                {
                    var admission = await queue
                        .AcquireLocalAsync(
                            LocalJobPayloadBytes(record, retained),
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    owner = new ZLinkApplicationJobQueueRecordOwner(null, admission);
                }
                actor!.NextSequence();
            }
            catch
            {
                owner?.Dispose();
                DisposeParts(retained);
                throw;
            }
            if (
                !EnqueueOwned(
                    MailboxKey.ForActor(actor.Ref, MeshReadyDomains.Application),
                    record,
                    retained,
                    admitApplication: true,
                    payloadOwner: owner
                )
            )
                throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.Backpressured);
            return;
        }

        var peer = RequireDirectPeer(targetNodeRid, targetNodeGeneration);
        var head = ZLinkServiceWireCodec.WriteServiceHeadBytes(wire);
        if (complete is null)
            await SendDirectWireAsync(
                    peer.PhysicalRoutingId,
                    CreateStatefulMessages(head, parts),
                    cancellationToken
                )
                .ConfigureAwait(false);
        else
        {
            var pending = boundLifetime is { } lifetime
                ? RegisterBoundRequest(
                    wire.ActorRequest,
                    complete,
                    lifetime,
                    reserveBoundReply,
                    releaseBoundReplyReservation
                )
                : null;
            var preAdmission = boundLifetime is { CanBeCanceled: true }
                ? ZLinkPreAdmissionCancellation.Rent(cancellationToken)
                : null;
            ValueTask<IReadOnlyList<Message>> terminal;
            Task admitted;
            try
            {
                terminal = SubmitServiceSegmentsAsync(
                    peer.PhysicalRoutingId,
                    CreateStatefulMessages(head, parts),
                    timeout,
                    out admitted,
                    preAdmission?.Token ?? cancellationToken,
                    admission: peer.Liveness
                );
            }
            catch
            {
                preAdmission?.Dispose();
                if (pending is not null)
                    RemoveBoundRequest(pending, releaseReplyReservations: true);
                throw;
            }
            preAdmission?.ObserveAdmission(admitted);
            _ = ObserveActorReplyAsync(
                correlation,
                wire.ActorRequest?.BoundSessionTail is not null,
                terminal,
                admitted,
                complete,
                pending,
                preAdmission
            );
            if (
                boundLifetime is { CanBeCanceled: true } boundToken
                && preAdmission is not null
                && !admitted.IsCompleted
            )
            {
                using var boundRegistration = boundToken.UnsafeRegister(
                    static state =>
                        ((ZLinkPreAdmissionCancellation)state!).CancelBeforeAdmission(),
                    preAdmission
                );
                await admitted.ConfigureAwait(false);
            }
            else
            {
                await admitted.ConfigureAwait(false);
            }
        }
        Publish(MeshMonitorEventKind.MessageSubmitted, peerRid: targetNodeRid);
    }

    internal async Task ObserveActorReplyAsync(
        ulong correlation,
        bool bound,
        ValueTask<IReadOnlyList<Message>> terminal,
        Task admitted,
        Func<byte[]?, Exception?, ValueTask> deliver,
        PendingBoundRequest? pending,
        ZLinkPreAdmissionCancellation? preAdmission = null
    )
    {
        byte[]? frame = null;
        Exception? failure = null;
        try
        {
            IReadOnlyList<Message> replies;
            try
            {
                replies = await terminal.ConfigureAwait(false);
            }
            finally
            {
                preAdmission?.Complete();
            }
            if (
                bound
                && ZLinkServiceWireCodec.TryDecodeInstanceSpotReply(
                    replies,
                    out var result,
                    out _,
                    Pb.MeshOperationKind.ActorRequest,
                    boundRequest: true
                )
                && result.BoundSessionReplied
                && result.Correlation == correlation
            )
            {
                DisposeParts(replies);
                if (pending is null)
                {
                    await admitted.ConfigureAwait(false);
                    await deliver([], null).ConfigureAwait(false);
                }
                return;
            }
            using var reply = DecodeDirectApplicationReply(
                correlation,
                replies,
                Pb.MeshOperationKind.ActorRequest
            );
            var payload = reply.ApplicationPayloadView!.Value;
            if (payload.Count != 1)
                throw new ZlinkRequestException(ZlinkRequestException.ErrorCode.ProtocolError);
            frame = payload.GetSpan(0).ToArray();
        }
        catch (Exception error)
        {
            failure = error;
        }
        try
        {
            await admitted.ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The submitter observes admission failure.
            if (pending is not null)
                RemoveBoundRequest(pending, releaseReplyReservations: true);
            return;
        }
        try
        {
            if (pending is null)
                await deliver(frame, failure).ConfigureAwait(false);
            else if (RemoveBoundRequest(pending, releaseReplyReservations: false))
            {
                try
                {
                    await deliver(frame, failure).ConfigureAwait(false);
                }
                finally
                {
                    pending.ReleaseRelocationReplyReservations();
                }
            }
        }
        catch (Exception error)
        {
            ZLinkFrameworkDebugLog.TaskFailure("actor-packet-terminal", error);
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
                var head = ZLinkServiceWireCodec.EncodeActorRecord(
                    request,
                    operation?.OperationId.Low ?? 0,
                    routedOperationId,
                    actorRef,
                    authority.TargetNodeGeneration,
                    authority.AuthorityOwnerGeneration,
                    authority.OwnerLeaseGeneration,
                    ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts),
                    deadlineUnixMs: request && operation is { DeadlineUnixMs: > 0 }
                        ? operation.DeadlineUnixMs
                        : null
                );
                if (request && operation is not null)
                    return SubmitNativeDurableRequest(
                        actorRef.NodeRid,
                        authority.TargetNodeGeneration,
                        operation,
                        CreateStatefulMessages(head, parts),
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
                return SubmitRoutedApplicationSend(peer!, EncodeMultipartRecord(head, parts));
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
                LocalActorReplyRoute? replyRoute =
                    request && operation is not null
                        ? new LocalActorReplyRoute(this, operation, physicalCompletion)
                        : null;
                var outcome = TryAdmitStaleActorIngress(
                    new ActorMessageFollowIngress(
                        _routingId,
                        _lifecycleGeneration,
                        string.Empty,
                        actorRef,
                        routedOperationId,
                        operation?.OperationId.Low ?? 0,
                        localAuthority.TargetNodeGeneration,
                        localAuthority.AuthorityOwnerGeneration,
                        localAuthority.OwnerLeaseGeneration,
                        0,
                        operation?.DeadlineUnixMs ?? 0,
                        default,
                        parts,
                        replyRoute is null ? null : replyRoute.Reply
                    ),
                    localAuthority with
                    {
                        OperationId = routedOperationId,
                        Request = request,
                        ObjectGeneration = actorRef.ObjectGeneration,
                    },
                    replyRoute is null ? null : replyRoute.RejectNotFound,
                    requestAdmission is null ? null : requestAdmission.Complete,
                    operation?.Token ?? _stop?.Token ?? CancellationToken.None,
                    out actor
                );
                if (outcome == StaleActorIngressOutcome.HandledByStalePath)
                    return SubmitResult.Ok;
                if (outcome == StaleActorIngressOutcome.Rejected)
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
                    : 0,
                requestDeadline: CaptureLocalOperationDeadline(request, operation),
                hasResolvedRequestDeadline: request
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

    private static readonly Action NoOpReject = static () => { };

    private enum StaleActorIngressOutcome
    {
        Rejected,
        HandledByStalePath,
        CurrentRouteAvailable,
    }

    private bool MatchesActorAuthority(ManagedActor actor, ObservedAuthority authority) =>
        authority.TargetNodeGeneration == _lifecycleGeneration
        && actor.MatchesAuthority(authority)
        && authority.OwnerLeaseGeneration
            == checked((ulong)Volatile.Read(ref _localOwnerLeaseGeneration));

    private bool TryGetCurrentActorRoute(
        ActorRef actorRef,
        ObservedAuthority authority,
        out ManagedActor actor
    ) => TryGetActor(actorRef, out actor) && MatchesActorAuthority(actor, authority);

    private bool TryRouteStaleActorIngress(ActorMessageFollowIngress ingress) =>
        RunState(() => _actorMessageFollowIngressTarget)?.TryFollow(ingress) == true;

    private StaleActorIngressOutcome TryAdmitStaleActorIngress(
        ActorMessageFollowIngress ingress,
        ObservedAuthority authority,
        Action? rejectAsync,
        Action? onAccepted,
        CancellationToken cancellationToken,
        out ManagedActor actor
    )
    {
        var followed = TryRouteStaleActorIngress(
            ingress with
            {
                EarlyAdmission = new EarlyActorIngressAdmission(
                    () => TryGetCurrentActorRoute(ingress.TargetActor, authority, out _),
                    rejectAsync ?? NoOpReject,
                    onAccepted,
                    cancellationToken,
                    confirmed =>
                        TryGetActor(ingress.TargetActor, out var target)
                            ? target.Receive(authority, confirmed)
                            : DeliveryDecision.Rejected
                ),
            }
        );
        //  Follow taking responsibility without replying and the stale
        //  reply below are indistinguishable from the caller's side.
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"actor_stale_path actor={ingress.TargetActor} followed={followed} request={ingress.Reply is not null}"
        );
        if (followed)
        {
            actor = null!;
            return StaleActorIngressOutcome.HandledByStalePath;
        }
        // Publication can install the backend fence between the initial read
        // and the stage lookup.
        if (TryGetCurrentActorRoute(ingress.TargetActor, authority, out actor))
            return StaleActorIngressOutcome.CurrentRouteAvailable;
        return StaleActorIngressOutcome.Rejected;
    }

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
        requestAdmission ??= pending.RequestAdmission ?? new ZLinkRequestAdmission();
        pending.RequestAdmission = requestAdmission;
        complete ??=
            pending.Kind == MeshOperationKind.ActorJoin
                ? CompleteNativeActorJoinRequest
                : (operation, result, reply) =>
                    CompleteNativeInfrastructureRequest(targetRid, operation, result, reply);
        NativeDurableRequestLifetime? lifetime = null;
        var scheduled = false;
        try
        {
            var pendingToken = pending.Token;
            lifetime = RunState(() =>
                new NativeDurableRequestLifetime(this, targetRid, requestAdmission)
            );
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

        if (
            matchesLocalLifecycle
            && _boundRequests.TryGetValue(relay.OperationId, out var bound)
            && RemoveBoundRequest(bound, releaseReplyReservations: false)
        )
        {
            var frame = payload.Count == 1 ? payload[0].ToArray() : null;
            DisposeParts(payload);
            var failure = frame is null
                ? new ZLinkRequestTerminalException(
                    (RequestResult)relay.TerminalResult,
                    (int)relay.FailureCode
                )
                : null;
            return new(
                ZLinkRelocationReplyCompletionState.TerminalReceived,
                physicalSource,
                DeliverBoundReplyAndReleaseRowAsync(bound, frame, failure)
            );
        }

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

    private static async Task DeliverBoundReplyAndReleaseRowAsync(
        PendingBoundRequest pending,
        byte[]? frame,
        Exception? failure
    )
    {
        try
        {
            await pending.Deliver(frame, failure).ConfigureAwait(false);
        }
        finally
        {
            pending.ReleaseRelocationReplyReservations();
        }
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
    internal async Task ReceiveLoopAsync(CancellationToken cancellationToken)
    {
        var events = new ZLinkProcessExecutionPool.ReceiveEvent[ReceivePollSourceCount];
        // §10.1: each rotation checks the index's published next visit.
        // Only a due visit enters the operation owner. The first wait does not block.
        var waitBound = TimeSpan.Zero;
        var readAgain = false;
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    var count = await _poller!
                        .WaitAsync(events, readAgain ? TimeSpan.Zero : waitBound)
                        .ConfigureAwait(false);
                    var receiveReady = RawReceivePermitted || readAgain;
                    readAgain = false;
                    var now = _deadlineTimeProvider.GetTimestamp();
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
                    if (
                        receiveReady
                        || (!_waitsToReceive && Volatile.Read(ref _retiredEndedAdmissionCount) != 0)
                    )
                        DrainRawSocket(cancellationToken);
                    var livenessDeadline = await ProcessInfrastructureAsync(now)
                        .ConfigureAwait(false);
                    waitBound = await ExpireOperationsAsync().ConfigureAwait(false);
                    if (livenessDeadline != TimeSpan.MaxValue)
                    {
                        var remaining = livenessDeadline - _deadlineClock.Elapsed;
                        if (remaining < TimeSpan.Zero)
                            remaining = TimeSpan.Zero;
                        if (waitBound == Timeout.InfiniteTimeSpan || remaining < waitBound)
                            waitBound = remaining;
                    }
                    // The last turn may have taken the socket's last record, which then
                    // reports nothing more. Only a read shows that, and it lets the time of
                    // the peers go on. Without a permit that read waits for one.
                    readAgain =
                        (
                            _receiveClock.IsStopped
                            || Volatile.Read(ref _retiredEndedAdmissionCount) != 0
                        ) && !_waitsToReceive;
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
                ReceiveBatchSize
            );
            ReceiveRawBatch(ref unbounded);
            return;
        }
        // A grant that arrived while this source waited admits one record even when
        // the memory filled again before this turn.
        var granted = Interlocked.Exchange(ref _rawReceivePermitted, 0);
        var reservation = new ZLinkApplicationJobQueueReservation(
            queue,
            ZLinkApplicationJobOrigin.Remote,
            granted
        );
        try
        {
            reservation.ReserveAvailable(ReceiveBatchSize);
        }
        catch (ObjectDisposedException)
        {
            reservation.Dispose();
            if (!_receiveClock.IsStopped)
                _recordsSinceReceiveWait = 0;
            _receiveClock.Stop();
            _waitsToReceive = true;
            _poller!.Modify(_socket!, InfrastructurePollEvents);
            return;
        }
        if (granted != 0)
            _poller!.Modify(_socket!, PollEventFlags.PollIn | InfrastructurePollEvents);
        _waitsToReceive = reservation.Count == 0;
        if (_waitsToReceive)
        {
            // A full host leaves arrived records in Core. Keep this socket's
            // completion and route observer active while its one waiter
            // obtains the next permit.
            if (!_receiveClock.IsStopped)
                _recordsSinceReceiveWait = 0;
            _receiveClock.Stop();
            _poller!.Modify(_socket!, InfrastructurePollEvents);
            using (ExecutionContext.SuppressFlow())
                _ = WaitForRawApplicationAdmissionAsync(queue, cancellationToken);
            return;
        }
        try
        {
            ReceiveRawBatch(ref reservation);
        }
        finally
        {
            reservation.Dispose();
        }
    }

    // Each reserved permit admits one claimed record, whose lease is created at that claim.
    private void ReceiveRawBatch(ref ZLinkApplicationJobQueueReservation reservation)
    {
        var startedAt = Stopwatch.GetTimestamp();
        long bytes = 0;
        for (var index = 0; reservation.Count != 0; index++)
        {
            if (ZLinkReceiveBatchBudget.IsExhausted(index, bytes, startedAt))
                return;
            Received? received = Received.Create();
            ZLinkApplicationJobQueueLease? admission = null;
            try
            {
                var receiveSeq = Interlocked.Increment(ref _receiveStartSeq);
                if (!_socket!.Recv(received, RecvFlags.DontWait))
                {
                    _endedRouteCount = 0;
                    _receiveClock.Resume();
                    if (Volatile.Read(ref _retiredEndedAdmissionCount) != 0)
                        ClearRetiredEndedAdmissionsOnEmptyReceive(receiveSeq);
                    return;
                }
                // After a wait a peer's time goes on once the socket reached its turn, not
                // when the records of other peers ended the rotation (transport liveness §3).
                if (
                    _receiveClock.IsStopped
                    && ++_recordsSinceReceiveWait >= _selectedRouteCount + _endedRouteCount
                )
                    _receiveClock.Resume();
                var recordBytes = ZLinkReceiveBatchBudget.MeasureParts(received.Parts);
                admission = reservation.Claim(recordBytes);
                bytes = checked(bytes + recordBytes);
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

    // The receive permit admits the first child. The record is already in memory, so
    // each later child counts a permit of its own without waiting (spec 04 §3).
    private bool PostLogicalMulticast(
        ZLinkManagedSpot[] spots,
        MeshReceiveRecord record,
        IReadOnlyList<Message> parts,
        ZLinkSharedEnvelopeOwner envelope,
        ZLinkApplicationJobQueueLease? admission
    )
    {
        var delivered = false;
        var recordBytes = admission?.PayloadBytes ?? 0;
        try
        {
            foreach (var spot in spots)
            {
                var permit =
                    admission
                    ?? _applicationJobQueue?.CountHeld(
                        ZLinkApplicationJobOrigin.Remote,
                        recordBytes
                    );
                admission = null;
                delivered |= EnqueueOwned(
                    MailboxKey.ForSpot(spot, MeshReadyDomains.Application),
                    record,
                    CloneParts(parts),
                    true,
                    AttachApplicationAdmission(envelope.Retain(), permit)
                );
            }
        }
        finally
        {
            admission?.Dispose();
            envelope.Dispose();
            DisposeParts(parts);
        }
        return delivered;
    }

    internal async Task WaitForRawApplicationAdmissionAsync(
        ZLinkApplicationJobQueue queue,
        CancellationToken cancellationToken
    )
    {
        try
        {
            using var permit = await queue
                .AcquireBatchAsync(1, cancellationToken, ZLinkApplicationJobOrigin.Remote)
                .ConfigureAwait(false);
            lock (_socketGate)
            {
                if (cancellationToken.IsCancellationRequested)
                    return;
                Volatile.Write(ref _rawReceivePermitted, 1);
                SignalReceiveOwnerUnderLock();
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
        catch (ObjectDisposedException) { }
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

        internal readonly ZLinkApplicationJobQueueLease? ApplicationAdmission => _admission;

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
            // The record leaves the receive stack here and waits for its operation.
            _admission?.MarkQueued();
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
        WireCommand command,
        out ulong sourceGeneration
    )
    {
        var handshake = command is WireCommand.Hello or WireCommand.Admit or WireCommand.Reject;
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
                            peer.Liveness?.RecordReceived();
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

    private static readonly HashSet<WireCommand> ApplicationIngressCommands = ServiceWireValidator
        .Commands.Where(static command => command.Layer == "application")
        .Select(static command => (WireCommand)command.Id)
        .ToHashSet();

    internal static bool IsApplicationIngressCommand(WireCommand command) =>
        ApplicationIngressCommands.Contains(command);

    internal static bool TryDecodeIngressRecord(
        IReadOnlyList<Message> parts,
        out Pb.ServiceRecord wire
    ) => TryDecodeIngressRecord(parts, out wire, out _);

    private static bool TryDecodeIngressRecord(
        IReadOnlyList<Message> parts,
        out Pb.ServiceRecord wire,
        out ZLinkRecordView record,
        Pb.ServiceRecord? scratch = null
    ) =>
        ZLinkServiceWireCodec.TryDecodeWireRecord(
            parts,
            out wire,
            out record,
            out _,
            scratch: scratch,
            maxHeadBytes: MaxRelocationStateHeadBytes
        )
        && (record.HeadLength <= MaxInfrastructureControlBytes || wire.RelocationState is not null);

    internal bool ProcessInfrastructureControl(
        RoutingId sourceRid,
        ulong routeGeneration,
        ulong sourceGeneration,
        Func<ReplyOperation> captureNativeReply,
        Func<SendOperation> captureSourceSend,
        Pb.ServiceRecord wire,
        ZLinkRecordView recordView
    )
    {
        if (wire.ReplyRelay is { } relay)
        {
            if (!ZLinkServiceWireCodec.TryProjectReplyRelay(relay, out var record))
                return false;
            ProcessReplyRelay(
                sourceRid,
                sourceGeneration,
                record,
                recordView with
                {
                    HasPayload = relay.PayloadDescriptor is not null,
                }
            );
            return true;
        }
        if (wire.ReplyRelayAck is { } relayAck)
        {
            ProcessReplyRelayAck(
                sourceRid,
                sourceGeneration,
                ZLinkServiceWireCodec.ProjectReplyRelayAck(relayAck)
            );
            return true;
        }
        if (wire.RelocationData is { } data)
        {
            ProcessRelocationData(
                sourceRid,
                sourceGeneration,
                ZLinkServiceWireCodec.ProjectRelocationData(
                    data,
                    ZLinkServiceWireCodec.FrozenPayloadDescriptor(data.Record.Body) is null
                        ? null
                        : recordView.Payload.ToArray(),
                    recordView.Head.ToArray()
                )
            );
            return true;
        }
        if (wire.RelocationCutover is { } cutover)
        {
            ProcessRelocationCutover(
                sourceRid,
                sourceGeneration,
                ZLinkServiceWireCodec.ProjectRelocationCutover(cutover)
            );
            return true;
        }
        if (wire.RelocationState is { } state)
        {
            ProcessRelocationState(
                sourceRid,
                sourceGeneration,
                ZLinkServiceWireCodec.ProjectRelocationState(state)
            );
            return true;
        }
        if (ZLinkServiceWireCodec.TryProjectLiveness(wire, out var liveness))
        {
            ProcessLiveness(sourceRid, routeGeneration, liveness);
            return true;
        }
        if (wire.Reject is not null)
        {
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
                PeerClosedCallback?.Invoke(new(sourceRid, routeGeneration));
                RebuildChannelSelectionPlansUnderLock();
                SetPeerLossStateUnderLock();
                Publish(MeshMonitorEventKind.PeerRejected, peerRid: sourceRid);
                SignalReceiveOwner();
            });
            return true;
        }
        if (wire.ActorLeft is { } actorLeft)
        {
            var target = _canonicalRelocationTarget;
            if (
                target is null
                || !target.TrySubmitSourceMembershipLeave(sourceRid, sourceGeneration, actorLeft)
            )
                Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
            return true;
        }
        if (wire.BoundSessionBind is { } bind)
        {
            ProcessBoundSessionBind(sourceRid, sourceGeneration, captureNativeReply(), bind);
            return true;
        }
        if (wire.BoundSessionClose is { } close)
        {
            ProcessBoundSessionClose(sourceRid, captureNativeReply(), close);
            return true;
        }
        if (wire.BoundSessionUnbound is { } unbound)
        {
            ProcessBoundSessionUnbound(unbound);
            return true;
        }
        if (wire.BoundSessionReplaced is { } replacement)
        {
            var retired = ZLinkServiceWireCodec.ProjectBoundSessionReplaced(replacement);
            if (!IsValidBoundSessionReplacedSource(sourceRid, sourceGeneration, retired))
                return false;
            var handler = RunState(() => _boundSessionReplacedNotificationHandler);
            handler?.Invoke(sourceRid, retired);
            return true;
        }
        if (wire.MessageFollow is { } follow)
        {
            if (
                !ZLinkServiceWireCodec.TryProjectMessageFollow(follow, out var notification)
                || !IsValidMessageFollowSource(sourceRid, sourceGeneration, notification)
            )
                return false;
            var handler = RunState(() => _messageFollowNotificationHandler);
            handler?.Invoke(sourceRid, notification);
            return true;
        }
        if (wire.SessionRelocationSeal is { } seal)
        {
            ProcessSessionRelocationSeal(
                sourceRid,
                sourceGeneration,
                ZLinkServiceWireCodec.ProjectSessionRelocationSeal(seal)
            );
            return true;
        }
        if (wire.SessionRelocationSealed is { } sealedResult)
        {
            ProcessSessionRelocationSealed(
                sourceRid,
                ZLinkServiceWireCodec.ProjectSessionRelocationSealed(sealedResult)
            );
            return true;
        }
        if (wire.SessionRelocationRoute is { } route)
        {
            if (!ZLinkServiceWireCodec.TryProjectSessionRelocationRoute(route, out var update))
                return false;
            ProcessSessionRelocationRoute(sourceRid, sourceGeneration, update);
            return true;
        }
        if (!ZLinkServiceWireCodec.TryProjectRouteAdmission(wire, out var admission))
            return false;
        var command = wire.CommandCase;
        ProcessAdmission(
            sourceRid,
            routeGeneration,
            command,
            admission,
            command == WireCommand.Hello ? captureSourceSend() : null
        );
        return true;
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

    internal SubmitResult SendBoundSessionToNode(
        RoutingId target,
        ulong generation,
        IReadOnlyList<ReadOnlyMemory<byte>> wire
    )
    {
        if (FindAdmittedDirectPeer(target, generation) is not { } peer)
            return SubmitResult.NotConnected;
        if (!TryScheduleRoutedSend(peer.PhysicalRoutingId, wire))
            return SubmitResult.Backpressured;
        Publish(MeshMonitorEventKind.MessageSubmitted, peerRid: target);
        return SubmitResult.Ok;
    }

    internal async ValueTask SendBoundSessionToNodeAsync(
        RoutingId target,
        ulong generation,
        IReadOnlyList<ReadOnlyMemory<byte>> wire,
        CancellationToken cancellationToken
    )
    {
        var peer = RequireDirectPeer(target, generation);
        await SendDirectWireAsync(peer.PhysicalRoutingId, wire, cancellationToken)
            .ConfigureAwait(false);
        Publish(MeshMonitorEventKind.MessageSubmitted, peerRid: target);
    }

    internal void ObserveInvalidServiceRecord(RoutingId sourceRid, Pb.ServiceRecord? wire)
    {
        if (
            wire?.SessionRelocationSeal is not null
            && _flow is { DispatchErrorsEnabled: true } flow
        )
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

    private static readonly IReadOnlyDictionary<
        WireCommand,
        ServiceWireValidator.CommandTransfer
    > CommandTransfers = ServiceWireValidator.Commands.ToDictionary(
        static command => (WireCommand)command.Id,
        static command => command.Transfer
    );

    internal static bool MatchesIngressTransfer(
        WireCommand command,
        Pb.InstanceOperationKind instanceOperation,
        ReceivedMessageType receivedType,
        bool hasReplyToken
    )
    {
        if (!CommandTransfers.TryGetValue(command, out var transfer))
            return false;
        return transfer switch
        {
            ServiceWireValidator.CommandTransfer.Request => receivedType
                == ReceivedMessageType.Request
                && hasReplyToken,
            ServiceWireValidator.CommandTransfer.Send => receivedType == ReceivedMessageType.Raw,
            ServiceWireValidator.CommandTransfer.Reply => receivedType == ReceivedMessageType.Reply,
            ServiceWireValidator.CommandTransfer.OperationKind => instanceOperation
            == Pb.InstanceOperationKind.Request
                ? receivedType == ReceivedMessageType.Request && hasReplyToken
                : receivedType == ReceivedMessageType.Raw,
            _ => false,
        };
    }

    private bool ProcessReceived(ref RawIngressOwnership ownership)
    {
        // Only the decoded fields and independently allocated command bodies can leave this scope.
        var scratch = ZLinkServiceWireCodec.TakeDecodeScratch();
        try
        {
            return ProcessReceived(ref ownership, scratch);
        }
        finally
        {
            ZLinkServiceWireCodec.ReturnDecodeScratch(scratch);
        }
    }

    private bool ProcessReceived(ref RawIngressOwnership ownership, Pb.ServiceRecord scratch)
    {
        var received = ownership.Receipt;
        if (received.RoutingId is not { } sourceRid)
        {
            Publish(MeshMonitorEventKind.ProtocolError);
            return false;
        }
        if (!TryDecodeIngressRecord(received.Parts, out var wire, out var recordView, scratch))
        {
            ObserveInvalidServiceRecord(sourceRid, wire);
            if (
                TryClaimIngressSource(
                    sourceRid,
                    received.RouteGeneration,
                    wire?.CommandCase ?? WireCommand.None,
                    out _
                )
            )
            {
                RejectProtocolRecord(
                    received,
                    sourceRid,
                    wire is null ? 0 : RequestCorrelation(wire)
                );
                if (
                    received.MessageType == ReceivedMessageType.Raw
                    && wire?.Hello is { } hello
                    && recordView.PayloadLength == 0
                    && hello.WireMajor != ServiceWireValidator.CONSTANTS.wireMajor
                    && _peerAdmissionSealed?.Invoke() != true
                )
                    SubmitAdmissionRejection(
                        received.Send(),
                        Pb.RejectReason.ProtocolVersionUnsupported
                    );
            }
            return false;
        }

        var command = wire.CommandCase;
        if (
            !TryClaimIngressSource(sourceRid, received.RouteGeneration, command, out var generation)
        )
            return false;

        if (
            !MatchesIngressTransfer(
                command,
                wire.InstanceSpot?.OperationKind ?? default,
                received.MessageType,
                received.ReplyToken is not null
            )
        )
        {
            RejectProtocolRecord(received, sourceRid, RequestCorrelation(wire));
            return false;
        }

        var payloadDescriptor =
            wire.NodeSend?.PayloadDescriptor
            ?? wire.NodeRequest?.PayloadDescriptor
            ?? wire.ChannelSend?.PayloadDescriptor
            ?? wire.ChannelRequest?.PayloadDescriptor
            ?? wire.ActorSend?.PayloadDescriptor
            ?? wire.ActorRequest?.PayloadDescriptor
            ?? wire.SpotSend?.PayloadDescriptor
            ?? wire.SpotRequest?.PayloadDescriptor;
        if (
            command
            is WireCommand.NodeSend
                or WireCommand.NodeRequest
                or WireCommand.ChannelSend
                or WireCommand.ChannelRequest
                or WireCommand.ActorSend
                or WireCommand.ActorRequest
                or WireCommand.SpotSend
                or WireCommand.SpotRequest
        )
        {
            var correlation = RequestCorrelation(wire);
            if (
                payloadDescriptor is null
                || !ZLinkServiceWireCodec.IsFrameworkMultipartDescriptor(payloadDescriptor)
                || !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(
                    recordView,
                    out var payload
                )
            )
            {
                RejectProtocolRecord(received, sourceRid, correlation);
                return false;
            }

            var metadata =
                wire.NodeSend?.Metadata
                ?? wire.NodeRequest?.Metadata
                ?? wire.ActorSend?.Metadata
                ?? wire.ActorRequest?.Metadata;
            var actorPacket = ZLinkServiceWireCodec.ActorCommand(wire);
            if (
                wire.SpotSend is not null
                || wire.SpotRequest is not null
                || actorPacket is not null
            )
                return ProcessStateful(
                    sourceRid,
                    generation,
                    ZLinkServiceWireCodec.ProjectStateful(wire, _meshName, _deadlineTimeProvider),
                    ref ownership,
                    rawPayload: payload,
                    rawMetadata: metadata,
                    actorPacket: actorPacket
                );

            return ProcessApplication(
                ref ownership,
                sourceRid,
                generation,
                new(
                    command,
                    correlation,
                    wire.ChannelSend?.ChannelName ?? wire.ChannelRequest?.ChannelName,
                    metadata is not null
                ),
                payload,
                metadata
            );
        }

        if (wire.BoundSessionReply is { } orderedReply)
        {
            ProcessBoundSessionReply(ref ownership, sourceRid, orderedReply, recordView);
            return false;
        }

        if (wire.BoundSessionSend is { } send)
        {
            ProcessBoundSessionSend(ref ownership, sourceRid, generation, send, recordView);
            return false;
        }

        if (wire.ActorDestroy is { } destroy)
        {
            ProcessActorDestroyOperation(
                sourceRid,
                ZLinkServiceWireCodec.ProjectActorDestroy(destroy, _meshName),
                received
            );
            return false;
        }

        if (wire.LogicalMulticast is { } multicast)
            return ProcessLogicalMulticast(
                ref ownership,
                sourceRid,
                generation,
                multicast,
                recordView
            );

        if (wire.InstanceSpot is { } instance)
        {
            if (
                !ZLinkServiceWireCodec.IsFrameworkMultipartDescriptor(instance.PayloadDescriptor)
                || !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(
                    recordView,
                    out var payload
                )
            )
            {
                RejectProtocolRecord(received, sourceRid, instance.ReplyRoute?.ReplyRouteId ?? 0);
                return false;
            }

            var instanceMetadata = instance.Metadata;
            if (
                ZLinkServiceWireCodec.TryProjectInstanceSpotReady(
                    instance,
                    out var ready,
                    out var readySource
                )
            )
            {
                if (readySource != sourceRid || ready.SourceNodeGeneration != generation)
                {
                    RejectProtocolRecord(
                        received,
                        sourceRid,
                        instance.ReplyRoute?.ReplyRouteId ?? 0
                    );
                    return false;
                }
                return ProcessStateful(
                    sourceRid,
                    generation,
                    ready,
                    ref ownership,
                    rawPayload: payload,
                    rawMetadata: instanceMetadata
                );
            }
            if (
                ZLinkServiceWireCodec.TryProjectInstanceSpotActivation(instance, out var activation)
            )
            {
                ProcessInstanceSpotActivation(
                    sourceRid,
                    generation,
                    activation,
                    ref ownership,
                    payload,
                    instanceMetadata
                );
                return false;
            }
        }

        if (wire.InstanceSpotFollow is { } follow)
        {
            if (
                !ZLinkServiceWireCodec.IsFrameworkMultipartDescriptor(follow.PayloadDescriptor)
                || !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(
                    recordView,
                    out var payload
                )
            )
            {
                RejectProtocolRecord(received, sourceRid, 0);
                return false;
            }

            return ProcessStateful(
                RoutingId.From(follow.SourceNodeRid.Span),
                follow.SourceNodeGeneration,
                ZLinkServiceWireCodec.ProjectInstanceSpotFollow(follow),
                ref ownership,
                instanceFollow: true,
                rawPayload: payload,
                rawMetadata: follow.Metadata
            );
        }

        if (
            wire.UserSpotCreate is not null
            || wire.UserSpotClose is not null
            || wire.ActorCreate is not null
        )
        {
            if (wire.ActorCreate is { } actorCreate)
                ProcessActorCreateOperation(
                    sourceRid,
                    generation,
                    received.Reply(),
                    ownership.TakeApplicationOwner(),
                    ZLinkServiceWireCodec.ProjectActorCreateOperation(
                        actorCreate,
                        recordView.Payload.ToArray()
                    )
                );
            else
                ProcessUserSpotOperation(
                    sourceRid,
                    generation,
                    received.Reply(),
                    ownership.TakeApplicationOwner(),
                    ZLinkServiceWireCodec.ProjectUserSpotOperation(
                        wire,
                        wire.UserSpotCreate is not null
                            ? recordView.Payload.ToArray()
                            : ReadOnlyMemory<byte>.Empty
                    )
                );
            return true;
        }

        if (wire.ActorJoin is { } join)
        {
            if (
                !ZLinkMeshRecordAdapters.TryProjectCanonicalActorJoin(
                    join,
                    _meshName,
                    out var request
                )
            )
            {
                RejectProtocolRecord(received, sourceRid, join.Correlation);
                return false;
            }
            return ProcessCanonicalActorJoin(
                sourceRid,
                generation,
                received.Reply(),
                request,
                ref ownership
            );
        }

        if (wire.RelocationPrepare is { } prepare)
        {
            ProcessRelocationPrepare(
                sourceRid,
                generation,
                received.Reply(),
                ZLinkServiceWireCodec.ProjectRelocationPrepare(prepare)
            );
        }
        else if (
            !ProcessInfrastructureControl(
                sourceRid,
                received.RouteGeneration,
                generation,
                received.Reply,
                received.Send,
                wire,
                recordView
            )
        )
            RejectProtocolRecord(received, sourceRid, 0);
        return false;
    }

    private void ProcessBoundSessionSend(
        ref RawIngressOwnership ownership,
        RoutingId sourceRid,
        ulong sourceGeneration,
        Pb.BoundSessionSend send,
        ZLinkRecordView recordView
    )
    {
        var received = ownership.Receipt;
        if (
            send.Actor.TargetNodeGeneration != sourceGeneration
            || RoutingId.From(send.Actor.TargetNodeRid.Span) != sourceRid
            || !ZLinkServiceWireCodec.IsFrameworkMultipartDescriptor(send.PayloadDescriptor)
            || !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(
                recordView,
                out var payload
            )
            || payload.Count != 1
        )
        {
            RejectProtocolRecord(received, sourceRid, 0);
            return;
        }

        var frame = payload.GetSpan(0).ToArray();
        if (send.HasChannel)
        {
            using var part = Message.From(frame);
            if (!IsUncompressedStreamFrame(part))
            {
                RejectProtocolRecord(received, sourceRid, 0);
                return;
            }
        }

        if (Volatile.Read(ref _boundSessionSendHandler) is not { } handler)
        {
            RecordBoundSessionSendDrop(
                sourceRid,
                _routingId,
                send,
                ZLinkDispatchErrorReason.StaleTarget
            );
            return;
        }
        var admission = ownership.TakeAdmission();
        admission?.MarkQueued();
        if (
            !RunRoutedOperation(async () =>
            {
                admission?.Dispose();
                try
                {
                    await handler(sourceRid, send, frame).ConfigureAwait(false);
                }
                catch (Exception failure) when (_logicalMulticastDispatchErrors is { } reporter)
                {
                    reporter.ReportRuntimeTaskException(nameof(ProcessBoundSessionSend), failure);
                }
            })
        )
        {
            admission?.Dispose();
            RecordBoundSessionSendDrop(
                sourceRid,
                _routingId,
                send,
                ZLinkDispatchErrorReason.Shutdown
            );
        }
    }

    private bool ProcessLogicalMulticast(
        ref RawIngressOwnership ownership,
        RoutingId sourceRid,
        ulong sourceGeneration,
        Pb.LogicalMulticast logicalMulticast,
        ZLinkRecordView recordView
    )
    {
        var received = ownership.Receipt;
        if (
            logicalMulticast.PayloadDescriptor is not { } descriptor
            || !ZLinkServiceWireCodec.IsFrameworkMultipartDescriptor(descriptor)
            || !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipart(
                recordView.Payload,
                out var decodedMulticastParts
            )
        )
        {
            RejectProtocolRecord(received, sourceRid, 0);
            return false;
        }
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
            logicalMulticast.Metadata,
            0,
            decodedMulticastParts.Length,
            0,
            0,
            null
        );
        multicastRecord.ApplicationPayloadBytes = SumParts(decodedMulticastParts, 1);
        return PostLogicalMulticast(
            matchingSpots,
            multicastRecord,
            decodedMulticastParts,
            ownership.ShareEnvelope(),
            ownership.TakeAdmission()
        );
    }

    private static ulong RequestCorrelation(Pb.ServiceRecord wire) =>
        wire.NodeRequest?.Correlation
        ?? wire.ChannelRequest?.Correlation
        ?? wire.SpotRequest?.Correlation
        ?? wire.ActorRequest?.Correlation
        ?? wire.ActorJoin?.Correlation
        ?? wire.UserSpotCreate?.Correlation
        ?? wire.UserSpotClose?.Correlation
        ?? wire.ActorCreate?.Correlation
        ?? wire.BoundSessionBind?.Correlation
        ?? wire.BoundSessionClose?.Correlation
        ?? wire.InstanceSpot?.ReplyRoute?.ReplyRouteId
        ?? 0;

    private bool ProcessApplication(
        ref RawIngressOwnership ownership,
        RoutingId sourceRid,
        ulong sourceGeneration,
        ZLinkServiceWireCodec.ApplicationRecord application,
        ZLinkMultipartPayloadView parts,
        Pb.MetadataFrame? metadata
    )
    {
        var received = ownership.Receipt;
        var request = application.Command is WireCommand.NodeRequest or WireCommand.ChannelRequest;
        var kind = application.Command switch
        {
            WireCommand.NodeSend => MeshRecordKind.NodeSend,
            WireCommand.NodeRequest => MeshRecordKind.NodeRequest,
            WireCommand.ChannelSend => MeshRecordKind.ChannelSend,
            WireCommand.ChannelRequest => MeshRecordKind.ChannelRequest,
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
            application.Command == WireCommand.NodeRequest ? MeshOperationKind.NodeRequest
                : application.Command == WireCommand.ChannelRequest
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

    internal sealed class NativeApplicationReply(
        ZLinkManagedMeshNode node,
        ReplyOperation reply,
        ulong correlation
    )
    {
        private int _replied;

        internal SubmitResult SubmitParts(IReadOnlyList<Message> parts)
        {
            int? payloadSize = parts is { Count: > 0 }
                ? checked(
                    (int)ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts)
                )
                : null;
            if (Interlocked.CompareExchange(ref _replied, 1, 0) != 0)
                return SubmitResult.InvalidState;

            var (head, record) = AllocateRecord(payloadSize);
            using var headOwner = head;
            using var recordOwner = record;
            if (parts is { Count: > 0 })
            {
                ZLinkApplicationPayloadEnvelopeCodec.ObserveEncoding("packed-write");
                ZLinkApplicationPayloadEnvelopeCodec.WriteMultipartPayload(
                    record.AsSpan()[ZLinkRecordCodec.PrefixSize..],
                    head.Size,
                    parts
                );
            }
            return node.SubmitNativeTerminalReply(reply.Message(record));
        }

        // A failure here leaves the request unanswered, so an error reply can still be sent.
        internal Message Encode(ZLinkEnvelopeCodec.EncodedHeader header, ReadOnlySpan<byte> body)
        {
            var payloadLength = ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(
                header.Size,
                body.Length
            );
            ZLinkApplicationPayloadEnvelopeCodec.EnsureRepresentableEncodedLength(payloadLength);
            var (head, record) = AllocateRecord(checked((int)payloadLength));
            using var headOwner = head;
            try
            {
                ZLinkApplicationPayloadEnvelopeCodec.WriteMultipartPayload(
                    record.AsSpan()[ZLinkRecordCodec.PrefixSize..],
                    head.Size,
                    header,
                    body
                );
                return record;
            }
            catch
            {
                record.Dispose();
                throw;
            }
        }

        // The caller keeps ownership of the record that Encode returned.
        internal SubmitResult Submit(Message record) =>
            Interlocked.CompareExchange(ref _replied, 1, 0) != 0
                ? SubmitResult.InvalidState
                : node.SubmitNativeTerminalReply(reply.Message(record));

        private (Message Head, Message Record) AllocateRecord(int? payloadSize)
        {
            var head = ZLinkServiceWireCodec.EncodeNativeApplicationReply(correlation, payloadSize);
            try
            {
                var record = ZLinkRecordCodec.Allocate(
                    ZLinkRecordKind.Service,
                    head.Size,
                    payloadSize ?? 0
                );
                head.AsReadOnlySpan().CopyTo(record.AsSpan()[ZLinkRecordCodec.PrefixSize..]);
                return (head, record);
            }
            catch
            {
                head.Dispose();
                throw;
            }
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
                (uint)Pb.FrameworkErrorCode.RequestProtocolError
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
                (uint)Pb.FrameworkErrorCode.RequestProtocolError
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
                (uint)Pb.FrameworkErrorCode.RouteNotConnected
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
                ZLinkServiceWireCodec.EncodeActorJoinReply(
                    actorJoin.Request.Correlation,
                    result,
                    (Pb.FrameworkErrorCode)failureCode,
                    null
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
            var payload =
                reply.Count == 0
                    ? null
                    : ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(reply);
            var head = ZLinkServiceWireCodec.EncodeActorJoinReply(
                actorJoin.Request.Correlation,
                RequestResult.Ok,
                Pb.FrameworkErrorCode.Unspecified,
                completion,
                payload?.Length
            );
            ReadOnlyMemory<byte>[] wire = payload is null ? [head] : [head, payload];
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
        ReplyTerminal(RequestResult.Backpressured, (uint)Pb.FrameworkErrorCode.Unspecified);
        return false;
    }

    private void RejectProtocolRecord(Received received, RoutingId sourceRid, ulong correlation)
    {
        Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
        if (
            received.MessageType != ReceivedMessageType.Request
            || received.ReplyToken is null
            || correlation == 0
            || correlation > ServiceWireValidator.BOUNDS.signed64Max
        )
            return;

        SubmitPreparedNativeReply(
            PrepareNativeReply(
                sourceRid,
                received.Reply(),
                [
                    ZLinkServiceWireCodec.EncodeInstanceSpotReply(
                        correlation,
                        RequestResult.ProtocolError,
                        (uint)Pb.FrameworkErrorCode.RequestProtocolError,
                        null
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
                [
                    ZLinkServiceWireCodec.EncodeActorJoinReply(
                        correlation,
                        result,
                        (Pb.FrameworkErrorCode)failureCode,
                        null
                    ),
                ]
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
            if (sourceNodeRid != prepare.SourceNodeRid)
                return;
            if (!_inboundRelocationAssemblies.TryGetValue(assemblyKey, out preparation!))
            {
                var assembler = new ZLinkRelocationChunkAssembler(
                    prepare.PayloadTotalLength,
                    prepare.PayloadChunkCount,
                    prepare.PayloadChecksumCrc32c
                );
                var lease = new ZLinkCanonicalRelocationPreparationLease(_deadlineTimeProvider);
                var candidate = new InboundRelocationPreparation(
                    sourceNodeRid,
                    prepare,
                    assembler,
                    lease,
                    new Lazy<Task<ZLinkServiceWireCodec.RelocationReadyRecord>>(() =>
                        PrepareRelocationTargetAsync(
                            target,
                            sourceNodeRid,
                            prepare,
                            assembler,
                            lease
                        )
                    )
                );
                preparation = _inboundRelocationAssemblies.GetOrAdd(assemblyKey, candidate);
                if (ReferenceEquals(preparation, candidate))
                    _ = RetireInboundPreparationAsync(candidate);
                else
                    assembler.Dispose();
            }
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
            ProcessRelocationPrepareAsync(target, sourceNodeRid, nativeReply, prepare, preparation)
        );
    }

    // Error model §2.1 applies equally to relocation failures.
    private static Pb.FrameworkErrorCode ResolveRelocationFailedWireCode(Exception exception) =>
        ZLinkRequestFailureMapper.TargetFailureCode(exception);

    internal bool TryGetInboundRelocationChunkCount(
        ZLinkServiceWireCodec.RelocationWireId relocationId,
        ulong targetAttemptGeneration,
        out int chunkCount
    )
    {
        if (
            _inboundRelocationAssemblies.TryGetValue(
                (relocationId, targetAttemptGeneration),
                out var preparation
            ) && preparation.Assembler is { } assembler
        )
        {
            chunkCount = assembler.AppendedChunkCount;
            return true;
        }
        chunkCount = 0;
        return false;
    }

    internal async Task<ZLinkServiceWireCodec.RelocationReadyRecord> PrepareRelocationTargetAsync(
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
            var remaining = releasePreparation is null
                ? _relocationStateAssemblyTimeout
                : DateTimeOffset.FromUnixTimeMilliseconds(checked((long)prepare.DeadlineUnixMs))
                    - _deadlineTimeProvider.GetUtcNow();
            using var timeout =
                remaining <= TimeSpan.Zero
                    ? null
                    : new CancellationTokenSource(remaining, _deadlineTimeProvider);
            using var deadline = timeout is null
                ? CancellationTokenSource.CreateLinkedTokenSource(stop)
                : CancellationTokenSource.CreateLinkedTokenSource(stop, timeout.Token);
            if (timeout is null)
                deadline.Cancel();
            ZLinkRelocationEnvelope envelope;
            try
            {
                envelope = await assembler
                    .Completed.WaitAsync(deadline.Token)
                    .ConfigureAwait(false);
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
            catch (OperationCanceledException exception) when (stop.IsCancellationRequested)
            {
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ShuttingDown,
                    "The relocation target is shutting down during payload assembly.",
                    innerException: exception
                );
            }
            TraceRelocationStage(prepare, ZLinkMessageFlowOutcome.Received, "chunks_assembled");
            TraceRelocationStage(
                prepare,
                ZLinkMessageFlowOutcome.Dispatched,
                "target_restore_begin"
            );
            ZLinkServiceWireCodec.RelocationReadyRecord ready;
            try
            {
                ready = await target
                    .PrepareAsync(
                        prepare,
                        envelope,
                        sourceNodeRid,
                        lease,
                        releasePreparation is null ? stop : deadline.Token
                    )
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException exception) when (stop.IsCancellationRequested)
            {
                throw ZLinkRequestFailureMapper.CreateShutdownRequestException(
                    "The relocation target is shutting down during preparation.",
                    exception
                );
            }
            TraceRelocationStage(prepare, ZLinkMessageFlowOutcome.Admitted, "target_restore_end");
            return ready;
        }
        catch
        {
            if (releasePreparation is not null && !lease.IsPrepared)
                await releasePreparation().ConfigureAwait(false);
            throw;
        }
        finally
        {
            assembler.Dispose();
        }
    }

    // Only the owner of the shared Restore releases it. Drop the payload at
    // preparation completion, but keep the reply available for the stage lifetime.
    private async Task RetireInboundPreparationAsync(InboundRelocationPreparation preparation)
    {
        await ((Task)preparation.Ready.Value).ConfigureAwait(
            ConfigureAwaitOptions.SuppressThrowing
        );
        preparation.ReleaseAssembly();
        if (preparation.Lease.StageTerminal is { } terminal)
            await terminal.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        var prepare = preparation.Prepare;
        _inboundRelocationAssemblies.TryRemove(
            new KeyValuePair<
                (ZLinkServiceWireCodec.RelocationWireId, ulong),
                InboundRelocationPreparation
            >((prepare.RelocationId, prepare.TargetAttemptGeneration), preparation)
        );
    }

    private async Task ProcessRelocationPrepareAsync(
        ICanonicalRelocationTarget target,
        RoutingId sourceNodeRid,
        ReplyOperation nativeReply,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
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
                        WireCommand.RelocationReady,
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
                // The stage remains available to identical Restore requests
                // until authority settlement or target teardown (§4.4).
                target.ReadySubmissionFailed(prepare, sourceNodeRid);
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
            ZLinkFrameworkDebugLog.TaskFailure(
                "canonical-relocation-ready-submit",
                readySubmissionFailure
            );
        }
        catch (Exception exception)
        {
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
                            ZLinkRelocationRole.Target,
                            ResolveRelocationFailedWireCode(exception)
                        )
                    ),
                    WireCommand.RelocationFailed,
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
        WireCommand command,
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
            message = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, terminal);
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
        catch (Exception exception)
        {
            ZLinkFrameworkDebugLog.TaskFailure("canonical-relocation-data", exception);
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
            state.SenderRole != ZLinkRelocationRole.Source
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
        if (preparation.Assembler is not { } assembler)
            return;
        try
        {
            assembler.Append(state.ChunkOrdinal, state.ChunkData);
        }
        catch (ZLinkRelocationDataLostException exception)
        {
            _inboundRelocationAssemblies.TryRemove(
                new KeyValuePair<
                    (ZLinkServiceWireCodec.RelocationWireId, ulong),
                    InboundRelocationPreparation
                >(key, preparation)
            );
            assembler.Fail(exception);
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
            ZLinkMessageFlowDelivery.SubmitTraceError(
                $"ZLink relocation cutover failed for object '{cutover.Object.ObjectId}' "
                    + $"(kind {cutover.Object.Kind}, relocation {cutover.RelocationId}, "
                    + $"source node {sourceNodeRid}): {exception}"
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
            || seal.SenderRole != ZLinkRelocationRole.Source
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
        RunRoutedOperation(async () =>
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
                    ? route.SenderRole == ZLinkRelocationRole.Target
                        && route.Route.TargetNodeRid == sourceNodeRid
                        && route.Route.TargetNodeGeneration == sourceGeneration
                    : route.SenderRole == ZLinkRelocationRole.Source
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
        InstanceSpotActivationOperation operation,
        ref RawIngressOwnership ownership,
        ZLinkMultipartPayloadView payload,
        Pb.MetadataFrame? metadata
    )
    {
        var target = RunState(() => _instanceSpotActivationTarget);
        var received = ownership.Receipt;

        var request = operation.IsRequest;
        var nativeReply = request ? received.Reply() : null;
        var applicationAdmission = ownership.ApplicationAdmission;
        SubmitResult Reply(
            RequestResult result,
            uint failureCode,
            IReadOnlyList<Message> replyParts
        )
        {
            var terminal = new InstanceSpotActivationTerminal(
                result,
                (Pb.FrameworkErrorCode)failureCode,
                replyParts.Select(static part => (ReadOnlyMemory<byte>)part.ToArray()).ToArray()
            );
            return RunInboundOperation(() =>
                ReplyInstanceSpotActivationAsync(
                        operation,
                        terminal,
                        _stop?.Token ?? CancellationToken.None,
                        nativeReply,
                        applicationAdmission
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
                    (uint)Pb.FrameworkErrorCode.SpotGenerationStale,
                    Array.Empty<Message>()
                );
            return;
        }

        if (target is null)
        {
            if (request)
                Reply(
                    RequestResult.InternalError,
                    (uint)Pb.FrameworkErrorCode.RequestFailed,
                    Array.Empty<Message>()
                );
            return;
        }

        var payloadOwner = ownership.TakeApplicationOwner();
        // Taken here, so a later message on the Ready route finds it.
        var turn = target.Enter(operation.Target.TargetSpotId);
        var scheduled = false;
        try
        {
            scheduled = RunRoutedOperation(async () =>
            {
                using var place = turn;
                // The activation target holds the message until the Spot is Ready.
                // Transfer it from the native view when the activation work starts.
                var activationPayload = new ReadOnlyMemory<byte>[payload.Count];
                using (payloadOwner)
                    for (var index = 0; index < payload.Count; index++)
                        activationPayload[index] = payload.GetMemory(index);
                await CompleteInstanceSpotActivationAsync(
                        operation,
                        target,
                        metadata,
                        activationPayload,
                        nativeReply,
                        turn
                    )
                    .ConfigureAwait(false);
            });
        }
        finally
        {
            if (!scheduled)
            {
                turn?.Dispose();
                payloadOwner.Dispose();
            }
        }
    }

    private async Task CompleteInstanceSpotActivationAsync(
        InstanceSpotActivationOperation operation,
        IInstanceSpotActivationTarget target,
        Pb.MetadataFrame? metadata,
        IReadOnlyList<ReadOnlyMemory<byte>> payload,
        ReplyOperation? nativeReply,
        IInstanceSpotTurn? turn
    )
    {
        InstanceSpotActivationTerminal? terminal;
        try
        {
            terminal = await target
                .ActivateAsync(
                    operation,
                    metadata,
                    payload,
                    _stop?.Token ?? CancellationToken.None,
                    turn
                )
                .ConfigureAwait(false);
            if (terminal is null)
                return;
        }
        catch (Exception error)
        {
            var application = error as ZLinkInstanceSpotActivationTarget.MaterializationFailure;
            var cause = application?.InnerException ?? error;
            var failure = ZLinkRequestFailureMapper.TargetFailureReply(cause);
            if (application is null)
                terminal = new InstanceSpotActivationTerminal(
                    failure.Result,
                    failure.FailureCode,
                    Array.Empty<ReadOnlyMemory<byte>>()
                );
            else
            {
                var header = ZLinkEnvelopeCodec.DecodeHeader(payload[0].Span, validateFlow: false);
                var reply = ZLinkSpotReplyEnvelope.EncodeErrorParts(
                    header.ChannelName,
                    header,
                    cause
                );
                try
                {
                    terminal = new InstanceSpotActivationTerminal(
                        RequestResult.Ok,
                        Pb.FrameworkErrorCode.Unspecified,
                        reply.Select(static part => (ReadOnlyMemory<byte>)part.ToArray()).ToArray()
                    );
                }
                finally
                {
                    ZLinkMessageParts.DisposeAll(reply);
                }
            }
            if (
                operation.IsRequest && _logicalMulticastDispatchErrors is { Enabled: true } reporter
            )
            {
                reporter.Report(
                    new ZLinkDispatchFailure(
                        ZLinkDispatchErrorSurface.InstanceSpot,
                        ZLinkDispatchMessageKind.Request,
                        ZLinkDispatchErrorReporter.ReasonFrom(cause, failure.FailureCode),
                        ZLinkDispatchErrorAction.ReplyError,
                        null,
                        SpotId: operation.Target.TargetSpotId,
                        Exception: cause,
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
        ReplyOperation? nativeReply,
        ZLinkApplicationJobQueueLease? applicationAdmission = null
    )
    {
        if (!operation.IsRequest)
            return ValueTask.CompletedTask;
        ArgumentNullException.ThrowIfNull(nativeReply);
        var payload =
            terminal.Result == RequestResult.Ok && terminal.ReplyParts.Count > 0
                ? ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(terminal.ReplyParts)
                : null;
        var head = ZLinkServiceWireCodec.EncodeInstanceSpotReply(
            operation.ReplyRouteId,
            terminal.Result,
            (uint)terminal.FailureCode,
            payload?.Length
        );
        ReadOnlyMemory<byte>[] wire = payload is null ? [head] : [head, payload];
        cancellationToken.ThrowIfCancellationRequested();
        var prepared = PrepareNativeReply(operation.SourceNodeRid, nativeReply, wire);
        var submitted = SubmitPreparedNativeReply(prepared, applicationAdmission);
        if (submitted != SubmitResult.Ok)
            throw new ZlinkSubmitException((ZlinkSubmitException.ErrorCode)(int)submitted);
        return ValueTask.CompletedTask;
    }

    internal bool MatchesStatefulTarget(ZLinkServiceWireCodec.StatefulRecord record) =>
        record.TargetNodeRid == _routingId && record.TargetNodeGeneration == _lifecycleGeneration;

    private bool ProcessStateful(
        RoutingId sourceRid,
        ulong sourceGeneration,
        ZLinkServiceWireCodec.StatefulRecord stateful,
        ref RawIngressOwnership ownership,
        ZLinkMultipartPayloadView rawPayload,
        Pb.MetadataFrame? rawMetadata,
        bool instanceFollow = false,
        IMessage? actorPacket = null
    )
    {
        var instanceReadyRoute = instanceFollow || stateful.ReadyInstanceRoute is not null;
        var received = ownership.Receipt;
        var request = stateful.Command is WireCommand.SpotRequest or WireCommand.ActorRequest;
        var nativeReply = request ? received.Reply() : null;
        var applicationAdmission = ownership.ApplicationAdmission;
        var replied = 0;
        SubmitResult Reply(
            RequestResult result,
            uint failureCode,
            IReadOnlyList<Message> replyParts
        )
        {
            (result, failureCode) = ResolveReplyTerminal(replyParts, result, failureCode);
            var separate =
                result == RequestResult.Ok
                && stateful.BoundSession is not null
                && replyParts.Count == 0;
            if (!request || Interlocked.CompareExchange(ref replied, 1, 0) != 0)
                return SubmitResult.InvalidState;
            var payload =
                replyParts.Count == 0
                    ? null
                    : ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(replyParts);
            var head = ZLinkServiceWireCodec.EncodeInstanceSpotReply(
                stateful.Correlation,
                result,
                failureCode,
                payload?.Length,
                stateful.ReadyInstanceRoute is not null ? Pb.MeshOperationKind.InstanceSpotRequest
                    : stateful.Command == WireCommand.ActorRequest
                        ? Pb.MeshOperationKind.ActorRequest
                    : Pb.MeshOperationKind.SpotRequest,
                separate ? ZLinkServiceWireCodec.BoundSessionRepliedTail() : null
            );
            ReadOnlyMemory<byte>[] wire = payload is null ? [head] : [head, payload];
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
            return SubmitPreparedNativeReply(pending, applicationAdmission);
        }
        if (!MatchesStatefulTarget(stateful))
        {
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"stateful_route_rejected reason=node_generation source={sourceRid} target={stateful.TargetNodeRid} wire_node_gen={stateful.TargetNodeGeneration} local_node_gen={_lifecycleGeneration}"
            );
            if (request)
                Reply(
                    RequestResult.Conflict,
                    (uint)Pb.FrameworkErrorCode.ActorLocationStale,
                    Array.Empty<Message>()
                );
            else if (instanceReadyRoute)
                ReportSpotRejection(
                    stateful.TargetSpotId,
                    sourceRid,
                    request,
                    Pb.FrameworkErrorCode.SpotGenerationStale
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
        ZLinkManagedSpot? spot = null;
        SpotTargetAdmission? spotTargetAdmission = null;
        var authority = new ObservedAuthority(
            stateful.TargetNodeGeneration,
            stateful.AuthorityOwnerGeneration,
            stateful.OwnerLeaseGeneration,
            instanceFollow ? default : sourceRid,
            instanceFollow ? 0 : sourceGeneration,
            stateful.OperationId,
            request,
            stateful.Command is WireCommand.SpotSend or WireCommand.SpotRequest
                ? stateful.TargetSpotGeneration
                : stateful.TargetActor.ObjectGeneration,
            stateful.MessageFollowHopCount != 0
        );
        if (stateful.Command is WireCommand.SpotSend or WireCommand.SpotRequest)
        {
            var instanceOwnerId =
                stateful.MessageFollowHopCount == 0
                    ? stateful.ReadyInstanceRoute?.Authority.OwnerId
                    : null;
            var exactGeneration = stateful.MessageFollowHopCount != 0;
            var accepted = TryAcceptDirectSpot(
                stateful.TargetSpotId,
                stateful.TargetSpotGeneration,
                authority,
                instanceOwnerId,
                out spot,
                exactGeneration: exactGeneration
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
                        rawMetadata,
                        rawPayload.FrameSpan,
                        route
                    )
                )
                    return false;
                accepted = false;
            }
            else if (!accepted && spot is { IsActive: true })
            {
                if (instanceReadyRoute)
                {
                    if (
                        !request
                        && spot.LifecycleGeneration == stateful.TargetSpotGeneration
                        && MatchesInstanceSpotOwner(instanceOwnerId)
                    )
                        accepted = TryAcceptStagedSpotIngress(
                            spot,
                            ZLinkPlacementObjectKind.InstanceSpot,
                            stateful.TargetSpotId,
                            stateful.TargetSpotGeneration,
                            authority,
                            instanceOwnerId,
                            exactGeneration: true,
                            requestAdmission: null,
                            reject: error =>
                                ReportSpotRejection(
                                    stateful.TargetSpotId,
                                    sourceRid,
                                    false,
                                    Pb.FrameworkErrorCode.SpotMoving,
                                    error: error
                                ),
                            cancellationToken: _stop?.Token ?? CancellationToken.None,
                            requestDeadline: null,
                            readyInstanceRoute: stateful.ReadyInstanceRoute,
                            out spotTargetAdmission
                        );
                }
                else
                {
                    accepted = TryAcceptStagedSpotIngress(
                        spot,
                        ZLinkPlacementObjectKind.UserSpot,
                        stateful.TargetSpotId,
                        stateful.TargetSpotGeneration,
                        authority,
                        instanceOwnerId: null,
                        exactGeneration: exactGeneration,
                        requestAdmission: null,
                        reject: error =>
                        {
                            if (!request)
                                ReportSpotRejection(
                                    stateful.TargetSpotId,
                                    sourceRid,
                                    false,
                                    Pb.FrameworkErrorCode.SpotGenerationStale,
                                    ZLinkDispatchErrorSurface.SpotRoute,
                                    error
                                );
                            else if (error is not null)
                            {
                                var failure = ClassifySpotStoreReadFailure(error);
                                ReportSpotRejection(
                                    stateful.TargetSpotId,
                                    sourceRid,
                                    true,
                                    failure.ErrorCode,
                                    ZLinkDispatchErrorSurface.SpotRoute,
                                    error
                                );
                                Reply(
                                    failure.Result,
                                    (uint)failure.FailureErrno,
                                    Array.Empty<Message>()
                                );
                            }
                            else
                                Reply(
                                    RequestResult.Conflict,
                                    (uint)Pb.FrameworkErrorCode.SpotGenerationStale,
                                    Array.Empty<Message>()
                                );
                        },
                        cancellationToken: _stop?.Token ?? CancellationToken.None,
                        requestDeadline: request ? ReadIngressDeadline(rawPayload) : null,
                        readyInstanceRoute: null,
                        out spotTargetAdmission
                    );
                }
            }

            var hasTargetSpot = spot is not null;
            var localOwnerLeaseGeneration = checked(
                (ulong)Volatile.Read(ref _localOwnerLeaseGeneration)
            );

            if (!accepted)
            {
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"stateful_spot_rejected source={sourceRid} target_node={stateful.TargetNodeRid} spot={stateful.TargetSpotId} wire_spot_gen={stateful.TargetSpotGeneration} wire_authority_gen={stateful.AuthorityOwnerGeneration} wire_lease_gen={stateful.OwnerLeaseGeneration} has_spot={hasTargetSpot} local_spot_gen={(hasTargetSpot ? spot!.LifecycleGeneration : 0)} local_authority_gen={(hasTargetSpot ? spot!.AuthorityOwnerGeneration : 0)} local_lease_gen={localOwnerLeaseGeneration}"
                );
                if (instanceReadyRoute)
                {
                    var failureCode =
                        hasTargetSpot && spot!.LifecycleGeneration < stateful.TargetSpotGeneration
                            ? Pb.FrameworkErrorCode.SpotGenerationStale
                            : Pb.FrameworkErrorCode.SpotMoving;
                    ReportSpotRejection(stateful.TargetSpotId, sourceRid, request, failureCode);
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
                            (uint)Pb.FrameworkErrorCode.SpotGenerationStale,
                            Array.Empty<Message>()
                        );
                    else
                        Reply(
                            RequestResult.NotFound,
                            (uint)Pb.FrameworkErrorCode.SpotRouteNotFound,
                            Array.Empty<Message>()
                        );
                }
                return false;
            }
            if (instanceReadyRoute)
                spotTargetAdmission ??= AdmitBehindEntering(
                    stateful.TargetSpotId,
                    stateful.ReadyInstanceRoute
                );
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
                        ? !actor.MatchesAuthority(authority)
                        : stateful.MessageFollowHopCount != 0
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
                    ? Pb.FrameworkErrorCode.ActorLocationStale
                    : Pb.FrameworkErrorCode.ActorRouteNotFound;
                //  Spec 06 §13.1 separates two outcomes. No Actor incarnation
                //  under this reference means the authority is gone, which is
                //  `NotFound`. An incarnation that is here under a different
                //  authority or owner lease generation is a stale reference the
                //  caller can re-resolve, which stays `ActorLocationStale`. A
                //  relocation in flight is carried by the follow target above,
                //  so reaching here with no Actor is a real absence.
                var outcome = TryAdmitStaleActorIngress(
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
                        stateful.DeadlineUnixMs,
                        default,
                        Array.Empty<Message>(),
                        messageFollowReply
                    )
                    {
                        PayloadView = rawPayload,
                        WireMetadata = rawMetadata,
                        BoundSession = stateful.BoundSession,
                    },
                    authority,
                    request
                        ? () => Reply(rejectedResult, (uint)rejectedCode, Array.Empty<Message>())
                        : null,
                    null,
                    _stop?.Token ?? CancellationToken.None,
                    out actor
                );
                if (outcome == StaleActorIngressOutcome.HandledByStalePath)
                    return false;
                if (outcome == StaleActorIngressOutcome.Rejected)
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

        // Staged admissions claim their operation after the Store and sender checks.
        var delivery =
            spotTargetAdmission is not null ? DeliveryDecision.Accepted
            : spot is null ? admittedActor!.Receive(authority)
            : spot.Receive(authority);
        if (delivery != DeliveryDecision.Accepted)
        {
            if (request && delivery == DeliveryDecision.Rejected)
                Reply(
                    RequestResult.Conflict,
                    (uint)(
                        spot is null
                            ? Pb.FrameworkErrorCode.ActorLocationStale
                            : Pb.FrameworkErrorCode.SpotGenerationStale
                    ),
                    Array.Empty<Message>()
                );
            return false;
        }
        if (admittedActor is not null)
            admittedActor.NextSequence();

        Func<IReadOnlyList<Message>, SubmitResult>? reply = null;
        Func<RequestResult, uint, SubmitResult>? terminalReply = null;
        if (request)
        {
            reply = replyParts => Reply(RequestResult.Ok, 0, replyParts);
            terminalReply = (result, failureCode) =>
                Reply(result, failureCode, Array.Empty<Message>());
        }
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
            rawMetadata,
            0,
            rawPayload.Count,
            0,
            0,
            spotTargetAdmission,
            reply,
            terminalReply: terminalReply,
            targetNodeGeneration: stateful.TargetNodeGeneration,
            authorityOwnerGeneration: stateful.AuthorityOwnerGeneration,
            ownerLeaseGeneration: stateful.OwnerLeaseGeneration,
            messageFollowHopCount: stateful.MessageFollowHopCount,
            replyRouteId: stateful.Correlation,
            deadlineUnixMs: stateful.DeadlineUnixMs,
            instanceIntent: instanceFollow,
            readyInstanceRoute: spotTargetAdmission is null ? stateful.ReadyInstanceRoute : null,
            applicationPayloadView: rawPayload,
            actorPacket: actorPacket,
            targetSpot: spot,
            requestDeadline: stateful.ReceivedRequestDeadline,
            hasResolvedRequestDeadline: stateful.HasResolvedRequestDeadline
        );
        record.ApplicationPayloadBytes = SumParts(rawPayload, 1);
        return EnqueueOwned(
            owner,
            record,
            Array.Empty<Message>(),
            true,
            ownership.TakeApplicationOwner()
        );
    }

    internal bool TryForwardInstanceSpot(
        RoutingId sourceRid,
        ulong sourceGeneration,
        string? sourceSpotId,
        string targetSpotId,
        byte previousHop,
        Pb.MetadataFrame? metadata,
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
            metadata,
            payload.Length,
            route
        );
        var bytes = head.LongLength + payload.Length;
        if (!route.TryAcquire(bytes, out var admission))
            return false;

        var scheduled = false;
        try
        {
            ReadOnlyMemory<byte>[] wire = [head, payload.ToArray()];
            scheduled = RunRoutedOperation(async () =>
            {
                using (admission!)
                    await SendRoutedBestEffortAsync(
                            peer.PhysicalRoutingId,
                            wire,
                            _stop?.Token ?? CancellationToken.None,
                            _ =>
                                ReportSpotRejection(
                                    targetSpotId,
                                    sourceRid,
                                    request: false,
                                    Pb.FrameworkErrorCode.SpotMoving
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

    private static (
        RequestResult Result,
        int FailureErrno,
        Pb.FrameworkErrorCode ErrorCode
    ) ClassifySpotStoreReadFailure(Exception error) =>
        error is TimeoutException
            ? (RequestResult.TimedOut, 0, Pb.FrameworkErrorCode.WorkerTimedOut)
            : (
                RequestResult.InternalError,
                (int)Pb.FrameworkErrorCode.RouteNotConnected,
                Pb.FrameworkErrorCode.RouteNotConnected
            );

    internal void ReportSpotRejection(
        string targetSpotId,
        RoutingId sourceRid,
        bool request,
        Pb.FrameworkErrorCode failureCode,
        ZLinkDispatchErrorSurface surface = ZLinkDispatchErrorSurface.InstanceSpot,
        Exception? error = null
    )
    {
        var kind = request ? ZLinkDispatchMessageKind.Request : ZLinkDispatchMessageKind.Send;
        const ZLinkDispatchErrorReason reason = ZLinkDispatchErrorReason.StaleTarget;
        if (!request)
            ZLinkRuntimeMetrics.RecordMessageDropped(
                _meshName,
                ZLinkTraceFormat.SurfaceKey(surface),
                ZLinkTraceFormat.MessageKindKey(kind),
                ZLinkTraceFormat.DispatchReasonKey(reason)
            );
        if (_logicalMulticastDispatchErrors is { Enabled: true } reporter)
            reporter.Report(
                new ZLinkDispatchFailure(
                    surface,
                    kind,
                    reason,
                    request ? ZLinkDispatchErrorAction.ReplyError : ZLinkDispatchErrorAction.Drop,
                    PacketName: null,
                    SpotId: targetSpotId,
                    SourceRid: sourceRid.ToString(),
                    Exception: error
                        ?? ZLinkRequestFailureMapper.CreateCompletionException(
                            RequestResult.Conflict,
                            (int)failureCode,
                            "Spot authority verification"
                        ),
                    MeshName: _meshName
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
                record.Command == WireCommand.UserSpotCreate
                    ? record.Create.OperationId
                    : record.Close.OperationId;
            var correlation =
                record.Command == WireCommand.UserSpotCreate
                    ? record.Create.Correlation
                    : record.Close.Correlation;
            var sourceNodeRid =
                record.Command == WireCommand.UserSpotCreate
                    ? record.Create.SourceNodeRid
                    : record.Close.SourceNodeRid;
            var sourceNodeGeneration =
                record.Command == WireCommand.UserSpotCreate
                    ? record.Create.SourceNodeGeneration
                    : record.Close.SourceNodeGeneration;
            var deadlineUnixMs =
                record.Command == WireCommand.UserSpotCreate
                    ? record.Create.DeadlineUnixMs
                    : record.Close.DeadlineUnixMs;
            var targetNodeRid =
                record.Command == WireCommand.UserSpotCreate
                    ? record.Create.TargetNodeRid
                    : record.Close.Target.TargetNodeRid;
            var targetNodeGeneration =
                record.Command == WireCommand.UserSpotCreate
                    ? record.Create.TargetNodeGeneration
                    : record.Close.Target.TargetNodeGeneration;

            if (sourceNodeRid != sourceRid || sourceNodeGeneration != sourceGeneration)
            {
                SendUserSpotFailure(
                    sourceRid,
                    nativeReply,
                    correlation,
                    record.Command,
                    RequestResult.ProtocolError,
                    Pb.FrameworkErrorCode.RequestProtocolError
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
                    record.Command == WireCommand.UserSpotCreate
                        ? Pb.FrameworkErrorCode.RouteNotConnected
                        : Pb.FrameworkErrorCode.SpotGenerationStale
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
                        Pb.FrameworkErrorCode.RequestProtocolError
                    );
                    return;
                }
                replyOwnershipTransferred = true;
                var retainedReplyLease = TryAcquireRemoteReplyLease();
                if (
                    !RunInboundOperation(() =>
                        ReplyUserSpotOperationAsync(
                            sourceNodeRid,
                            nativeReply,
                            ingressOwner,
                            correlation,
                            record.Command,
                            key,
                            retained,
                            retainedReplyLease
                        )
                    )
                )
                {
                    retainedReplyLease?.Dispose();
                    ingressOwner.Dispose();
                }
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
                    Pb.FrameworkErrorCode.WorkerTimedOut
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
                    Pb.FrameworkErrorCode.RequestFailed
                );
                return;
            }

            RemoteUserSpotInvocation invocation;
            RemoteUserSpotInvocation? candidate = null;
            var candidateReplyLease = TryAcquireRemoteReplyLease();
            candidate = new RemoteUserSpotInvocation(
                record,
                localDeadline,
                () =>
                    ExecuteUserSpotOperationAsync(
                        target,
                        record,
                        localDeadline,
                        key,
                        candidate!,
                        candidateReplyLease
                    )
            );
            RegisterRemoteUserSpotOperation(key, candidate, out invocation);
            if (!ReferenceEquals(invocation, candidate))
            {
                if (!SameUserSpotOperation(invocation.Record, record))
                {
                    try
                    {
                        SendUserSpotFailure(
                            sourceRid,
                            nativeReply,
                            correlation,
                            record.Command,
                            RequestResult.ProtocolError,
                            Pb.FrameworkErrorCode.RequestProtocolError
                        );
                    }
                    finally
                    {
                        candidateReplyLease?.Dispose();
                    }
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
                        invocation,
                        candidateReplyLease
                    )
                )
            )
            {
                candidateReplyLease?.Dispose();
                ingressOwner.Dispose();
            }
        }
        finally
        {
            if (!replyOwnershipTransferred)
                ingressOwner.Dispose();
        }
    }

    private ZLinkDrainAdmissionGate.ActorAdmissionLease? TryAcquireRemoteReplyLease()
    {
        var gate = _drainAdmission;
        return gate is not null && gate.TryEnterActorAdmission(out var lease) ? lease : null;
    }

    private async Task<UserSpotOperationTerminal?> ExecuteUserSpotOperationAsync(
        IUserSpotOperationTarget target,
        ZLinkServiceWireCodec.UserSpotOperationRecord record,
        TimeSpan localDeadline,
        RemoteUserSpotOperationKey key,
        RemoteUserSpotInvocation invocation,
        ZLinkDrainAdmissionGate.ActorAdmissionLease? replyAdmissionLease
    )
    {
        var remaining = localDeadline - _deadlineClock.Elapsed;

        // An admitted User Spot creation owns a drain admission lease. Let it
        // finish under its request deadline so shutdown can wait for its reply.
        var stop = _stop?.Token ?? CancellationToken.None;
        using var timeout =
            remaining <= TimeSpan.Zero
                ? null
                : new CancellationTokenSource(remaining, _deadlineTimeProvider);
        using var deadline = timeout is null
            ? CancellationTokenSource.CreateLinkedTokenSource(stop)
            : CancellationTokenSource.CreateLinkedTokenSource(stop, timeout.Token);
        if (timeout is null)
            deadline.Cancel();
        try
        {
            var terminal =
                record.Command == WireCommand.UserSpotCreate
                    ? await target
                        .CreateAsync(record.Create, deadline.Token, replyAdmissionLease)
                        .ConfigureAwait(false)
                    : await target.CloseAsync(record.Close, deadline.Token).ConfigureAwait(false);
            return ValidateUserSpotTerminal(record, terminal);
        }
        catch (ZLinkTargetReservation.OutcomeUnconfirmedException)
        {
            // Location runtime §7: owner lease or lifecycle ended before the final result
            // could be confirmed; send no reply so the requester treats the answer as lost.
            return null;
        }
        catch (OperationCanceledException exception) when (deadline.IsCancellationRequested)
        {
            return new UserSpotOperationTerminal(
                RequestResult.InternalError,
                Pb.FrameworkErrorCode.WorkerTimedOut
            );
        }
        catch (Exception exception)
        {
            return MapUserSpotException(exception);
        }
        catch
        {
            return new UserSpotOperationTerminal(
                RequestResult.InternalError,
                Pb.FrameworkErrorCode.RequestFailed
            );
        }
        finally
        {
            // Location runtime §7: User Spot creation deduplicates only while in flight; remove
            // before sending the reply so a retry after a transient rejection re-enters cleanly.
            if (record.Command == WireCommand.UserSpotCreate)
                RunRemoteUserSpotState(() =>
                    _remoteUserSpotOperations.TryRemove(
                        new KeyValuePair<RemoteUserSpotOperationKey, RemoteUserSpotInvocation>(
                            key,
                            invocation
                        )
                    )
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
        return left.Command == WireCommand.UserSpotCreate
            ? (left.Create with { Correlation = 0, Payload = default })
                == (right.Create with { Correlation = 0, Payload = default })
                && left.Create.Payload.Span.SequenceEqual(right.Create.Payload.Span)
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
                    terminal.FailureCode == Pb.FrameworkErrorCode.Unspecified
                    && terminal.Result != RequestResult.Backpressured
                )
            )
                throw new InvalidOperationException(
                    "A failed User Spot operation requires one failure code (or the "
                        + "Backpressured admission terminal) and no success completion."
                );
            if (
                terminal.FailureCode
                    is Pb.FrameworkErrorCode.SpotGenerationStale
                        or Pb.FrameworkErrorCode.SpotMoving
                && terminal.Result != RequestResult.Conflict
            )
                throw new InvalidOperationException(
                    "Stale-generation and moving failures map to conflict."
                );
            return terminal;
        }
        if (terminal.FailureCode != Pb.FrameworkErrorCode.Unspecified)
            throw new InvalidOperationException(
                "A successful User Spot operation cannot carry a failure code."
            );

        if (operation.Command == WireCommand.UserSpotCreate)
        {
            if (
                terminal.Completion is not UserSpotCreateCompletion create
                || create.SpotId != operation.Create.SpotId
                || create.ObjectGeneration == 0
            )
                throw new InvalidOperationException(
                    "The User Spot create completion does not match its operation."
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
        WireCommand command,
        RemoteUserSpotOperationKey key,
        RemoteUserSpotInvocation invocation,
        IDisposable? replyLease
    )
    {
        try
        {
            var terminal = await invocation.Task.ConfigureAwait(false);
            if (terminal is null)
                return;
            var replyParts = ReencodeActorCreateReply(
                terminal.ReplyParts,
                correlation,
                _flow?.CaptureEnabled ?? true
            );
            var payload =
                replyParts.Count == 0
                    ? null
                    : ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload(replyParts);
            var head =
                command == WireCommand.UserSpotCreate
                    ? ZLinkServiceWireCodec.EncodeUserSpotCreateReply(
                        correlation,
                        terminal.Result,
                        terminal.FailureCode,
                        terminal.Completion as UserSpotCreateCompletion,
                        payload?.Length
                    )
                    : ZLinkServiceWireCodec.EncodeUserSpotCloseReply(
                        correlation,
                        terminal.Result,
                        terminal.FailureCode,
                        terminal.Completion as UserSpotCloseCompletion,
                        payload?.Length
                    );
            ReadOnlyMemory<byte>[] wire = payload is null ? [head] : [head, payload];
            if (SendNativeInfrastructureTerminal(sourceRid, nativeReply, wire) != SubmitResult.Ok)
                Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
            if (command == WireCommand.UserSpotClose)
                StartDetached(() => ExpireRemoteUserSpotOperationAsync(key, invocation));
        }
        finally
        {
            replyLease?.Dispose();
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
        WireCommand command,
        RequestResult result,
        Pb.FrameworkErrorCode failureCode
    )
    {
        var head =
            command == WireCommand.UserSpotCreate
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

    private static UserSpotOperationTerminal MapUserSpotException(Exception exception)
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
                    Pb.FrameworkErrorCode.RequestProtocolError
                );
                return;
            }
            if (
                operation.TargetNodeRid != _routingId
                || operation.TargetNodeGeneration != _lifecycleGeneration
            )
            {
                SendActorCreateFailure(
                    sourceRid,
                    nativeReply,
                    operation.Correlation,
                    RequestResult.Conflict,
                    Pb.FrameworkErrorCode.RouteNotConnected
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
                        Pb.FrameworkErrorCode.RequestProtocolError
                    );
                    return;
                }
                replyOwnershipTransferred = true;
                var retainedReplyLease = TryAcquireRemoteReplyLease();
                if (
                    !RunInboundOperation(() =>
                        ReplyActorCreateOperationAsync(
                            operation.SourceNodeRid,
                            nativeReply,
                            ingressOwner,
                            operation.Correlation,
                            key,
                            retained,
                            retainedReplyLease
                        )
                    )
                )
                {
                    retainedReplyLease?.Dispose();
                    ingressOwner.Dispose();
                }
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
                    Pb.FrameworkErrorCode.WorkerTimedOut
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
                    Pb.FrameworkErrorCode.RequestFailed
                );
                return;
            }

            RemoteActorCreateInvocation invocation;
            RemoteActorCreateInvocation? candidate = null;
            var candidateReplyLease = TryAcquireRemoteReplyLease();
            candidate = new RemoteActorCreateInvocation(
                record,
                localDeadline,
                () =>
                    ExecuteActorCreateOperationAsync(
                        target,
                        operation,
                        localDeadline,
                        key,
                        candidate!,
                        candidateReplyLease
                    )
            );
            RegisterRemoteActorCreateOperation(key, candidate, out invocation);
            if (!ReferenceEquals(invocation, candidate))
            {
                if (!SameActorCreateOperation(invocation.Record, record))
                {
                    try
                    {
                        SendActorCreateFailure(
                            sourceRid,
                            nativeReply,
                            operation.Correlation,
                            RequestResult.ProtocolError,
                            Pb.FrameworkErrorCode.RequestProtocolError
                        );
                    }
                    finally
                    {
                        candidateReplyLease?.Dispose();
                    }
                    return;
                }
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
                        invocation,
                        candidateReplyLease
                    )
                )
            )
            {
                candidateReplyLease?.Dispose();
                ingressOwner.Dispose();
            }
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

    private async Task<ActorCreateOperationTerminal?> ExecuteActorCreateOperationAsync(
        IActorCreateOperationTarget target,
        ActorCreateOperation operation,
        TimeSpan localDeadline,
        RemoteActorCreateOperationKey key,
        RemoteActorCreateInvocation invocation,
        ZLinkDrainAdmissionGate.ActorAdmissionLease? replyAdmissionLease
    )
    {
        var remaining = localDeadline - _deadlineClock.Elapsed;

        // An admitted Actor creation owns a drain admission lease. Let it finish
        // under its request deadline so shutdown can wait for its terminal reply.
        var stop = _stop?.Token ?? CancellationToken.None;
        using var timeout =
            remaining <= TimeSpan.Zero
                ? null
                : new CancellationTokenSource(remaining, _deadlineTimeProvider);
        using var deadline = timeout is null
            ? CancellationTokenSource.CreateLinkedTokenSource(stop)
            : CancellationTokenSource.CreateLinkedTokenSource(stop, timeout.Token);
        if (timeout is null)
            deadline.Cancel();
        try
        {
            var terminal = await target
                .CreateAsync(operation, deadline.Token, replyAdmissionLease)
                .ConfigureAwait(false);
            return ValidateActorCreateTerminal(operation, terminal);
        }
        catch (ZLinkTargetReservation.OutcomeUnconfirmedException)
        {
            // Location runtime §7: owner lease or lifecycle ended before the final result
            // could be confirmed; send no reply so the requester treats the answer as lost.
            return null;
        }
        catch (OperationCanceledException exception) when (deadline.IsCancellationRequested)
        {
            const string message = "Actor create was canceled.";
            return MapActorCreateException(
                stop.IsCancellationRequested
                    ? ZLinkRequestFailureMapper.CreateShutdownRequestException(message, exception)
                    : ZLinkRequestFailureMapper.CreateTimedOutRequestException(message, exception)
            );
        }
        catch (Exception exception)
        {
            return MapActorCreateException(exception);
        }
        catch
        {
            return new ActorCreateOperationTerminal(
                RequestResult.InternalError,
                Pb.FrameworkErrorCode.ActorCreateFailed
            );
        }
        finally
        {
            // Location runtime §7: Actor creation deduplicates only while in flight; remove
            // before sending the reply so a retry after a transient rejection re-enters cleanly.
            RunRemoteActorCreateState(() =>
                _remoteActorCreateOperations.TryRemove(
                    new KeyValuePair<RemoteActorCreateOperationKey, RemoteActorCreateInvocation>(
                        key,
                        invocation
                    )
                )
            );
        }
    }

    private static bool SameActorCreateOperation(
        ZLinkServiceWireCodec.ActorCreateOperationRecord left,
        ZLinkServiceWireCodec.ActorCreateOperationRecord right
    ) =>
        (left.Operation with { Correlation = 0, Payload = default })
            == (right.Operation with { Correlation = 0, Payload = default })
        && left.Operation.Payload.Span.SequenceEqual(right.Operation.Payload.Span);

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
                    terminal.FailureCode == Pb.FrameworkErrorCode.Unspecified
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
            terminal.FailureCode != Pb.FrameworkErrorCode.Unspecified
            || terminal.Completion is not { } completion
        )
            throw new InvalidOperationException(
                "A successful Actor create operation requires one completion and no failure code."
            );

        if (
            completion.Actor.ActorId != operation.ActorId
            || completion.Actor.ObjectGeneration == 0
            || !string.Equals(completion.Actor.MeshName, _meshName, StringComparison.Ordinal)
            || completion.Actor.NodeRid != operation.TargetNodeRid
        )
            throw new InvalidOperationException(
                "The Actor create completion does not match its operation."
            );
        return terminal;
    }

    private async Task ReplyActorCreateOperationAsync(
        RoutingId sourceRid,
        ReplyOperation nativeReply,
        IDisposable ingressOwner,
        ulong correlation,
        RemoteActorCreateOperationKey key,
        RemoteActorCreateInvocation invocation,
        IDisposable? replyLease
    )
    {
        try
        {
            var terminal = await invocation.Task.ConfigureAwait(false);
            if (terminal is null)
                return;
            byte[]? payload = null;
            if (terminal.Reply is { } reply)
            {
                using var header = ZLinkEnvelopeCodec.EncodeHeader(
                    new ZLinkEnvelopeHeader(
                        ZLinkMessageKind.Response,
                        reply.Descriptor.PacketName,
                        string.Empty,
                        reply.Descriptor.ContentType,
                        "0",
                        null,
                        null,
                        null,
                        null
                    )
                );
                payload = ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayload([
                    header.AsReadOnlyMemory(),
                    reply.Bytes.Memory,
                ]);
            }
            var head = ZLinkServiceWireCodec.EncodeActorCreateReply(
                correlation,
                terminal.Result,
                terminal.FailureCode,
                terminal.Completion,
                payload?.Length
            );
            ReadOnlyMemory<byte>[] wire = payload is null ? [head] : [head, payload];
            if (SendNativeInfrastructureTerminal(sourceRid, nativeReply, wire) != SubmitResult.Ok)
                Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
        }
        finally
        {
            replyLease?.Dispose();
            ingressOwner.Dispose();
        }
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
        Pb.FrameworkErrorCode failureCode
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

    private static ActorCreateOperationTerminal MapActorCreateException(Exception exception)
    {
        var terminal = ZLinkRequestFailureMapper.TargetFailureReply(exception);
        return new ActorCreateOperationTerminal(terminal.Result, terminal.FailureCode);
    }

    internal void ProcessAdmission(
        RoutingId sourceRid,
        ulong routeGeneration,
        WireCommand command,
        ZLinkServiceWireCodec.AdmissionRecord admission,
        SendOperation? admissionResponse
    )
    {
        var prefetchLifecycleGeneration = RunState(() =>
            ProcessAdmissionUnderLock(
                sourceRid,
                routeGeneration,
                command,
                admission,
                admissionResponse
            )
        );
        if (prefetchLifecycleGeneration != 0)
            PeerOwnerPrefetchCallback?.Invoke(_meshName, sourceRid, prefetchLifecycleGeneration);
    }

    internal void ProcessAdmissionCore(
        RoutingId sourceRid,
        ulong routeGeneration,
        WireCommand command,
        ZLinkServiceWireCodec.AdmissionRecord admission,
        SendOperation? admissionResponse
    ) =>
        _ = ProcessAdmissionUnderLock(
            sourceRid,
            routeGeneration,
            command,
            admission,
            admissionResponse
        );

    private ulong ProcessAdmissionUnderLock(
        RoutingId sourceRid,
        ulong routeGeneration,
        WireCommand command,
        ZLinkServiceWireCodec.AdmissionRecord admission,
        SendOperation? admissionResponse
    )
    {
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"mesh_peer_admission_received local={_routingId} peer={sourceRid} command={command} endpoint={admission.AdvertisedEndpoint} lifecycle={admission.LifecycleGeneration} revision={admission.DescriptorRevision}"
        );
        if (command == WireCommand.Hello && _peerAdmissionSealed?.Invoke() == true)
            return 0;
        if (command == WireCommand.Admit && !CanAcceptAdmit(sourceRid, routeGeneration))
            return 0;
        if (!string.Equals(admission.MeshName, _meshName, StringComparison.Ordinal))
        {
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"mesh_peer_admission_rejected local={_routingId} peer={sourceRid} reason=mesh_mismatch expected={_meshName} actual={admission.MeshName}"
            );
            SubmitAdmissionRejection(admissionResponse, Pb.RejectReason.TopologyMismatch);
            Publish(MeshMonitorEventKind.PeerRejected, peerRid: sourceRid);
            return 0;
        }

        Peer peer;
        ZLinkServiceAdmissionDecision decision;
        var admissionCompleted = false;
        ulong prefetchLifecycleGeneration = 0;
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
            if (matchedPeer is null && matchedIntent is null && command != WireCommand.Hello)
            {
                // An Admit/Update arriving after its intent was removed is a
                // stale transport message. It must not create a new inbound
                // peer, otherwise a retired connection can re-enter the
                // public mesh status during a same-endpoint handover.
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"mesh_peer_admission_rejected local={_routingId} peer={sourceRid} reason=stale_{command.ToString().ToLowerInvariant()} endpoint={admission.AdvertisedEndpoint}"
                );
                Publish(MeshMonitorEventKind.PeerRejected, peerRid: sourceRid);
                return 0;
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
                SubmitAdmissionRejection(admissionResponse, Pb.RejectReason.IdentityMismatch);
                Publish(MeshMonitorEventKind.PeerRejected, peerRid: sourceRid);
                return 0;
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
                RemoveEndedAdmissionUnderLock(previousPeer.RoutingId, out _);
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
                RemoveEndedAdmissionUnderLock(sourceRid, out _);
                _withdrawnAdmittedLifecycles.Remove(sourceRid);
                peer.RoutingId = sourceRid;
                peer.PhysicalRoutingId = sourceRid;
                peer.LifecycleGeneration = admission.LifecycleGeneration;
                peer.DescriptorRevision = admission.DescriptorRevision;
                peer.Admission = admission;
                if (command == WireCommand.Admit)
                    RetireHelloSubmissions(sourceRid, routeGeneration);
                peer.Admitted = false;
                peer.Liveness = null;
                peer.State = MeshPeerState.NotRequired;
                peer.LastChangedMs = checked((ulong)Environment.TickCount64);
                PeerClosedCallback?.Invoke(new(sourceRid, routeGeneration));
                _peersByRid[sourceRid] = peer;
                if (command == WireCommand.Hello)
                    SubmitAdmissionResponseUnderLock(peer, admissionResponse);
                if (
                    command == WireCommand.Admit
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
                return 0;
            }

            decision = ZLinkServiceAdmissionGuard.Evaluate(peer.Admission, command, admission);
            if (decision == ZLinkServiceAdmissionDecision.Reject)
            {
                RejectPeerAdmissionUnderLock(peer);
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"mesh_peer_admission_rejected local={_routingId} peer={sourceRid} reason=guard decision={decision} command={command}"
                );
                Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceRid);
                SubmitAdmissionRejection(
                    admissionResponse,
                    Pb.RejectReason.DescriptorRevisionStale
                );
                Publish(MeshMonitorEventKind.PeerRejected, peerRid: sourceRid);
                return 0;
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
            var wasAdmitted = peer.Admitted;
            if (
                command == WireCommand.Admit
                || peer.Admitted && command is WireCommand.Hello or WireCommand.Update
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
                    peer.Liveness = new ZLinkServiceLiveness(
                        _deadlineTimeProvider.GetTimestamp(),
                        _deadlineTimeProvider,
                        _receiveClock
                    );
                RebuildChannelSelectionPlansUnderLock();
                // A Hello can announce a draining host before the peer is admitted.
                Publish(MeshMonitorEventKind.PeerConnecting, peerRid: sourceRid);
            }
            admissionCompleted = peer.Admitted;
            if (
                admissionCompleted
                && peer.LifecycleGeneration != 0
                && (command == WireCommand.Admit || !wasAdmitted)
            )
                prefetchLifecycleGeneration = peer.LifecycleGeneration;
        }

        if (command == WireCommand.Hello)
            SubmitAdmissionResponseUnderLock(peer, admissionResponse);
        if (admissionCompleted && command == WireCommand.Admit)
        {
            var helloRevision = RunInboundOperationState(() =>
                _controlSends.TryGetValue(
                    new ControlSendKey(
                        peer.PhysicalRoutingId,
                        peer.RouteGeneration,
                        WireCommand.Hello
                    ),
                    out var hello
                )
                    ? AdmissionDescriptor(hello).DescriptorRevision
                    : 0
            );
            RetireHelloSubmissions(peer.PhysicalRoutingId, peer.RouteGeneration);
            if (helloRevision != 0 && _descriptorRevision > helloRevision)
                SendAdmissionCore(peer, WireCommand.Update);
        }
        if (admissionCompleted)
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"mesh_peer_admission_accepted local={_routingId} peer={sourceRid} command={command} endpoint={admission.AdvertisedEndpoint} lifecycle={admission.LifecycleGeneration} revision={admission.DescriptorRevision}"
            );
        return prefetchLifecycleGeneration;
    }

    private void RejectPeerAdmissionUnderLock(Peer peer)
    {
        var routeGeneration = peer.RouteGeneration;
        peer.State = MeshPeerState.Error;
        peer.Admitted = false;
        // Retain the descriptor revision fence on a protocol rejection. Only
        // termination of the physical epoch permits a fresh descriptor.
        peer.Liveness = null;
        if (routeGeneration != 0)
            PeerClosedCallback?.Invoke(new(peer.RoutingId, routeGeneration));
        if (
            _peersByRid.TryGetValue(peer.RoutingId, out var current)
            && ReferenceEquals(current, peer)
        )
            _peersByRid.Remove(peer.RoutingId);
        _withdrawnAdmittedLifecycles.Remove(peer.RoutingId);
        RebuildChannelSelectionPlansUnderLock();
    }

    private void CompletePeerAdmissionUnderLock(Peer peer)
    {
        // A draining descriptor remains admitted but is excluded from route
        // selection.
        peer.State = peer.Admission is { RuntimeState: ZLinkFrameworkRuntimeState.Draining }
            ? MeshPeerState.Draining
            : MeshPeerState.Admitted;
        // Admission enables probes; descriptor updates retain that liveness epoch.
        var startLiveness = !peer.Admitted || peer.Liveness is null;
        peer.Admitted = true;
        SyncRetainedRouteUnderLock(peer.RoutingId, peer.LifecycleGeneration);
        RemoveEndedAdmissionUnderLock(peer.RoutingId, out _);
        _withdrawnAdmittedLifecycles.Remove(peer.RoutingId);
        if (startLiveness)
        {
            peer.Liveness = new ZLinkServiceLiveness(
                _deadlineTimeProvider.GetTimestamp(),
                _deadlineTimeProvider,
                _receiveClock
            );
            SignalReceiveOwner();
        }
        peer.LastChangedMs = checked((ulong)Environment.TickCount64);
        if (peer.RouteGeneration != 0)
            PeerReadyCallback?.Invoke(new(peer.RoutingId, peer.RouteGeneration));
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
        ulong routeGeneration,
        ZLinkServiceWireCodec.LivenessRecord record
    )
    {
        if (record.Command == WireCommand.LivenessProbe)
        {
            var (peer, activeRouteGeneration) = RunState(() =>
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
                WireCommand.LivenessAck,
                record.ProbeId,
                ReadDirectStoreNews?.Invoke()
            );
            SendControl(
                peer.PhysicalRoutingId,
                activeRouteGeneration,
                WireCommand.LivenessAck,
                acknowledgement
            );
            return;
        }

        // Report Store news together with the confirmation even after the peer closed.
        var (ackGeneration, confirmation) = RunState(() =>
        {
            if (!_peersByRid.TryGetValue(sourceRid, out var peer) || !peer.Admitted)
                return (routeGeneration, ZLinkExecutionRight.NoConfirmation);
            var matched = ZLinkExecutionRight.NoConfirmation;
            _ =
                peer.Liveness?.Acknowledge(
                    record.ProbeId,
                    _deadlineTimeProvider.GetTimestamp(),
                    out matched
                ) == true;
            return (peer.RouteGeneration, matched);
        });
        if (
            ProbeAcknowledgedCallback is { } onAck
            && (confirmation != ZLinkExecutionRight.NoConfirmation || record.StoreTime is not null)
        )
            onAck(new(sourceRid, ackGeneration), confirmation, record.StoreTime);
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
                            entry.Key.Command == WireCommand.Hello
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
                SendControl(target, generation, WireCommand.Hello, null);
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
                        WireCommand.LivenessProbe,
                        ZLinkServiceWireCodec.EncodeLiveness(
                            WireCommand.LivenessProbe,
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
            : _deadlineTimeProvider.GetElapsedTime(0, now) + nextLiveness;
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
        var pendingConfirmation =
            ReadPendingProbeConfirmation?.Invoke()?.Number ?? ZLinkExecutionRight.NoConfirmation;
        var nextLiveness = Timeout.InfiniteTimeSpan;
        foreach (var peer in _peersByRid.Values)
        {
            if (peer.Liveness is not { } liveness)
                continue;
            if (liveness.IsExpired(now))
                (expired ??= []).Add(peer);
            else
            {
                if (
                    peer.Admitted && liveness.TryGetProbe(now, pendingConfirmation, out var probeId)
                )
                    (activities ??= []).Add(
                        (null, peer.PhysicalRoutingId, peer.RouteGeneration, probeId)
                    );
                var remaining = peer.Admitted
                    ? liveness.TimeUntilNextActivity(now)
                    : liveness.TimeUntilDeadline(now);
                if (remaining == TimeSpan.MaxValue)
                    continue;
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
        Action? cleanup = null;
        (List<RoutingId> Closed, int EndedRoutes) result;
        try
        {
            result = RunState(() =>
            {
                var closedRids = new List<RoutingId>();
                var missing = _selectedRoutes.Apply(routes);
                foreach (var ended in missing)
                {
                    if (EndRouteAdmissionUnderLock(ended) is { } peerRid)
                        closedRids.Add(peerRid);
                    if (
                        _selectedRoutes.GenerationOf(ended.RoutingId) == 0
                        && _retirePeerWhenRouteEnds.Remove(ended.RoutingId)
                    )
                        RetirePeerConnectionIntent(ended.RoutingId, ref cleanup);
                }
                SignalChannelSelectionChangedUnderLock();
                return (closedRids, missing.Count);
            });
        }
        finally
        {
            cleanup?.Invoke();
        }
        var (closed, endedRoutes) = result;
        _selectedRouteCount = routes.Count;
        _endedRouteCount += endedRoutes;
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
        string Endpoint,
        long RetiredAfterReceiveSeq = -1
    );

    internal RoutingId? EndRouteAdmissionUnderLock(RouterRoute ended, bool retainAdmission = true)
    {
        var routingId = ended.RoutingId;
        RetireHelloSubmissions(routingId, ended.RouteGeneration);
        _peersByRid.TryGetValue(routingId, out var peer);
        if (peer is null || peer.RouteGeneration != ended.RouteGeneration)
            return null;
        if (ended.RouteGeneration != 0)
            PeerClosedCallback?.Invoke(new(routingId, ended.RouteGeneration));
        if (!retainAdmission)
        {
            RemoveEndedAdmissionUnderLock(routingId, out _);
            _withdrawnAdmittedLifecycles.Remove(routingId);
        }
        else if (peer.Admitted && peer.Admission is { } admission)
        {
            long retiredAfterReceiveSeq = -1;
            if (
                _withdrawnAdmittedLifecycles.TryGetValue(routingId, out var withdrawnLifecycle)
                && withdrawnLifecycle == peer.LifecycleGeneration
            )
            {
                _withdrawnAdmittedLifecycles.Remove(routingId);
                retiredAfterReceiveSeq = Volatile.Read(ref _receiveStartSeq);
            }
            SetEndedAdmissionUnderLock(
                routingId,
                new EndedAdmission(
                    ended.RouteGeneration,
                    peer.LifecycleGeneration,
                    admission.AdvertisedEndpoint,
                    retiredAfterReceiveSeq
                )
            );
            if (retiredAfterReceiveSeq >= 0)
                SignalReceiveOwner();
            if (_peerExpectations.TryGetValue(routingId, out var expected))
                DiscardEndedAdmissionFromPreviousLifecycle(routingId, expected.LifecycleGeneration);
        }
        peer.RouteGeneration = 0;
        if (
            !_peersByIntent.Values.Any(intent =>
                intent.ResolvedRid == routingId || intent.ExpectedRid == routingId
            ) && (!retainAdmission || _selectedRoutes.GenerationOf(routingId) == 0)
        )
        {
            // A liveness expiration explicitly ends this peer. A route change
            // with another selected route continues through admission below.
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
        WireCommand command,
        string? channelName,
        IReadOnlyList<Message> parts,
        TimeSpan timeout,
        SendFlags flags,
        Pb.MetadataFrame? metadata,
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
        WireCommand command,
        string? channelName,
        IReadOnlyList<Message> parts,
        TimeSpan timeout,
        SendFlags flags,
        Pb.MetadataFrame? metadata,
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
            command == WireCommand.NodeRequest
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
        WireCommand command,
        string? channelName,
        IReadOnlyList<Message> parts,
        TimeSpan timeout,
        SendFlags flags,
        Pb.MetadataFrame? metadata,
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
        Pb.MetadataFrame? metadata,
        CancellationToken cancellationToken
    )
    {
        var peer = RequireDirectPeer(targetRid);
        await SendDirectWireAsync(
                peer.PhysicalRoutingId,
                CreateApplicationWire(WireCommand.NodeSend, 0, null, parts, metadata),
                cancellationToken
            )
            .ConfigureAwait(false);
        Publish(MeshMonitorEventKind.MessageSubmitted, peerRid: targetRid);
    }

    internal ValueTask<ZLinkBackendRouteReceived> RequestToNodeDirectAsync(
        RoutingId targetRid,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        Pb.MetadataFrame? metadata,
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
            null,
            getOutboundDrainingToken: null
        );

    internal ValueTask<TReply> RequestToNodeDirectAsync<TReply>(
        RoutingId targetRid,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        Pb.MetadataFrame? metadata,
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
                new NodeDirectRequest<TReply>(id, fence, decode) { LogicalTarget = target },
            _getOutboundDrainingToken
        );

    private ValueTask<TReply> RequestNodeAsync<TReply>(
        RoutingId targetRid,
        IReadOnlyList<Message> parts,
        Pb.MetadataFrame? metadata,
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
        >? prepareOperation = null,
        Func<CancellationToken>? getOutboundDrainingToken = null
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
                WireCommand.NodeRequest,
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
                originalRequest: operation,
                getOutboundDrainingToken: getOutboundDrainingToken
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
        Pb.MetadataFrame? metadata,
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
                CreateApplicationWire(WireCommand.ChannelSend, 0, channelName, parts, metadata),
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
        Pb.MetadataFrame? metadata,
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
            replyAdmission?.RecordReceived();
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
            return await SubmitServiceSegmentsAsync(
                    target.PhysicalRid,
                    CreateApplicationWire(
                        WireCommand.ChannelRequest,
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
        FindAdmittedDirectPeer(targetRid, lifecycleGeneration)
        ?? throw new ZlinkSubmitException(ZlinkSubmitException.ErrorCode.NotConnected);

    private ZLinkMeshDirectPeer? FindAdmittedDirectPeer(
        RoutingId targetRid,
        ulong lifecycleGeneration
    ) =>
        _channelSelection.DirectPeer(targetRid) is { Admitted: true } peer
        && (lifecycleGeneration == 0 || peer.LifecycleGeneration == lifecycleGeneration)
            ? peer
            : null;

    internal static IReadOnlyList<Message> CreateApplicationWire(
        WireCommand command,
        ulong correlation,
        string? channelName,
        IReadOnlyList<Message> parts,
        Pb.MetadataFrame? metadata
    )
    {
        using var routeHeader = channelName is null
            ? null
            : ZLinkEnvelopeCodec.AttachRouteMetadata(ref parts, metadata);
        var payloadSize = ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts);
        var head = ZLinkServiceWireCodec.EncodeApplicationRecord(
            command,
            correlation,
            channelName,
            metadata,
            payloadSize
        );
        ZLinkApplicationPayloadEnvelopeCodec.ObserveEncoding("wire-list");
        return [EncodeMultipartRecord(head, parts)];
    }

    private ValueTask SendDirectWireAsync(
        RoutingId target,
        IReadOnlyList<Message> records,
        CancellationToken cancellationToken
    ) => SendDirectRecordAsync(target, records[0], cancellationToken);

    private ValueTask SendDirectWireAsync(
        RoutingId target,
        IReadOnlyList<ReadOnlyMemory<byte>> wire,
        CancellationToken cancellationToken
    ) => SendDirectRecordAsync(target, ZLinkRecordCodec.EncodeService(wire), cancellationToken);

    private async ValueTask SendDirectRecordAsync(
        RoutingId target,
        Message record,
        CancellationToken cancellationToken
    )
    {
        using var owner = record;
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
                .Message(record)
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
                    SubmitServiceSegmentsAsync(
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
        ZLinkServiceLiveness? receiveAdmission = null,
        ZLinkPreAdmissionCancellation? preAdmission = null
    )
    {
        TReply reply = default!;
        IReadOnlyList<Message> replyParts = Array.Empty<Message>();
        Exception? physicalFailure = null;
        try
        {
            // The physical receiver owns its codec independently of the retired C1 entry.
            replyParts = await physical.ConfigureAwait(false);
        }
        catch (ZlinkRequestException error)
        {
            var result = (ZlinkRequestException.ErrorCode)
                (int)NormalizeNativeRequestFailure(error.Result, AcceptsApplicationOperations);
            // Keep the native errno and stack unless normalization changes the result.
            physicalFailure = result == error.Result ? error : new ZlinkRequestException(result);
        }
        catch (OperationCanceledException error)
            when (preAdmission is not null
                && preAdmission.CallerToken.IsCancellationRequested
                && error.CancellationToken == preAdmission.Token
            )
        {
            // The binding can win the race with the caller callback. Restore the caller token
            // before Complete releases the bridge.
            physicalFailure = new OperationCanceledException(preAdmission.CallerToken);
        }
        catch (Exception error)
        {
            physicalFailure = error;
        }
        finally
        {
            preAdmission?.Complete();
        }
        if (physicalFailure is null)
        {
            try
            {
                receiveAdmission?.RecordReceived();
                reply = decode(new ManagedRequestCompletion(RequestResult.Ok, replyParts));
            }
            catch (Exception error)
            {
                physicalFailure = error;
            }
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

    private ValueTask<IReadOnlyList<Message>> SubmitServiceSegmentsAsync(
        RoutingId target,
        IReadOnlyList<Message> wire,
        TimeSpan timeout,
        CancellationToken token,
        ZLinkServiceLiveness? admission = null,
        ZLinkRequestAdmission? requestAdmission = null
    ) =>
        SubmitServiceSegmentsAsync(
            target,
            wire,
            timeout,
            out _,
            token,
            admission,
            requestAdmission
        );

    private ValueTask<IReadOnlyList<Message>> SubmitServiceSegmentsAsync(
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
            return SubmitNativeWireAsync(
                target,
                messages[0],
                timeout,
                out nativeAdmission,
                cancellationToken,
                admission,
                requestAdmission
            );
        }
        finally
        {
            DisposeParts(messages);
        }
    }

    internal ValueTask<IReadOnlyList<Message>> SubmitNativeWireAsync(
        RoutingId target,
        Message record,
        TimeSpan timeout,
        out Task nativeAdmission,
        CancellationToken cancellationToken,
        ZLinkServiceLiveness? admission = null,
        ZLinkRequestAdmission? requestAdmission = null
    )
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
                socket.Request(target).Message(record).Timeout(timeout),
                out nativeAdmission,
                cancellationToken,
                requestAdmission: requestAdmission
            );
        }
        return new ValueTask<IReadOnlyList<Message>>(request);
    }

    private static ZLinkServiceWireCodec.RelocationReadyRecord DecodeCanonicalRelocationPrepareReply(
        RoutingId targetNodeRid,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        IReadOnlyList<Message> replyParts
    )
    {
        try
        {
            var decoded = ZLinkServiceWireCodec.TryDecodeWireRecord(
                replyParts,
                out var wire,
                out _,
                out _
            );

            if (decoded && wire.RelocationReady is { } readyBody)
            {
                var ready = ZLinkServiceWireCodec.ProjectRelocationReady(readyBody);
                if (
                    ready.RelocationId != prepare.RelocationId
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
            if (decoded && wire.RelocationFailed is { } failedBody)
            {
                var failure = ZLinkServiceWireCodec.ProjectRelocationFailed(failedBody);
                if (
                    failure.RelocationId == prepare.RelocationId
                    && failure.TargetAttemptGeneration == prepare.TargetAttemptGeneration
                    && failure.Coordinator == prepare.Coordinator
                    && failure.Target == prepare.Target
                    && failure.Object == prepare.Object
                )
                    throw new ZLinkFrameworkException(
                        ZLinkRequestFailureMapper.RelocationFailureKind(failure.FailureCode),
                        $"The target rejected canonical relocation ({failure.FailureCode}).",
                        ZLinkRetryAdvice.DoNotRetry
                    )
                    {
                        FrameworkFailureCode = (int)failure.FailureCode,
                    };
            }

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
        IReadOnlyList<Message> replyParts,
        Pb.MeshOperationKind operationKind = Pb.MeshOperationKind.NodeRequest
    )
    {
        try
        {
            if (
                !ZLinkServiceWireCodec.TryDecodeInstanceSpotReply(
                    replyParts,
                    out var reply,
                    out var frame,
                    operationKind
                )
                || reply.Correlation != correlation
            )
                throw new ZlinkRequestException(ZlinkRequestException.ErrorCode.ProtocolError);
            if (reply.TerminalResult != (int)RequestResult.Ok)
            {
                // A failed terminal carries no application payload (service wire §8).
                if (frame.HasPayload)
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
                !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipartView(frame, out var decoded)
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
        private readonly ZLinkRequestAdmission _requestAdmission;
        private readonly CancellationTokenSource _lifecycle = new();
        private readonly Func<RoutingId, Action?> _onIntentRemoved;
        private Func<Action?>? _receiver;

        public NativeDurableRequestLifetime(
            ZLinkManagedMeshNode node,
            RoutingId target,
            ZLinkRequestAdmission requestAdmission
        )
        {
            _node = node;
            _requestAdmission = requestAdmission;
            _onIntentRemoved = removed =>
            {
                if (removed != target || _requestAdmission.IsAdmitted)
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
        NativeDurableRequestLifetime? suppliedLifetime = null,
        Func<CancellationToken>? getOutboundDrainingToken = null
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
            suppliedLifetime,
            getOutboundDrainingToken: getOutboundDrainingToken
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
        PendingOperation<TReply>? originalRequest = null,
        Func<CancellationToken>? getOutboundDrainingToken = null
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
                                                var preAdmission =
                                                    ZLinkPreAdmissionCancellation.Rent(token);
                                                try
                                                {
                                                    var physical = SubmitServiceSegmentsAsync(
                                                            peer!.PhysicalRoutingId,
                                                            parts,
                                                            pending.DeadlineTimeout
                                                                - _deadlineTimeProvider.GetElapsedTime(
                                                                    pending.DeadlineStartTimestamp
                                                                ),
                                                            out var nativeAdmission,
                                                            preAdmission.Token,
                                                            peer.Liveness,
                                                            requestAdmission
                                                        )
                                                        .AsTask();
                                                    if (!nativeAdmission.IsCompleted)
                                                    {
                                                        preAdmission.ObserveAdmission(
                                                            nativeAdmission
                                                        );
                                                        pending.AttachPreAdmission(preAdmission);
                                                    }
                                                    _ = ObserveNativeDeadlineReplyAsync(
                                                        (PendingOperation<TReply>)pending,
                                                        physical,
                                                        Decode,
                                                        receiveAdmission: peer.Liveness,
                                                        preAdmission: preAdmission
                                                    );
                                                }
                                                catch
                                                {
                                                    preAdmission.Dispose();
                                                    throw;
                                                }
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
                                            completion,
                                            getOutboundDrainingToken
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
                requestAdmission ??= new ZLinkRequestAdmission();
                using var ownedLifetime =
                    suppliedLifetime is null
                    && timeout > _deadlineTimeProvider.GetElapsedTime(started)
                        ? await _lane
                            .RunAsync(() =>
                                new NativeDurableRequestLifetime(this, target, requestAdmission)
                            )
                            .ConfigureAwait(false)
                        : null;
                var lifetime = suppliedLifetime ?? ownedLifetime;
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
                    ZLinkPreAdmissionCancellation? currentPreAdmission = null;
                    try
                    {
                        return await ZLinkDurableRequest
                            .RequestAsync(
                                frames,
                                pending.DeadlineStartTimestamp,
                                pending.DeadlineTimeout,
                                (frames, remaining, attemptToken) =>
                                {
                                    Interlocked.Exchange(ref currentPreAdmission, null)?.Complete();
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
                                    var preAdmission = ZLinkPreAdmissionCancellation.Rent(
                                        attemptToken
                                    );
                                    ValueTask<IReadOnlyList<Message>> attemptReply;
                                    Task nativeAdmission;
                                    try
                                    {
                                        attemptReply = SubmitServiceSegmentsAsync(
                                            peer.PhysicalRoutingId,
                                            frames,
                                            pending.DeadlineTimeout
                                                - _deadlineTimeProvider.GetElapsedTime(
                                                    pending.DeadlineStartTimestamp
                                                ),
                                            out nativeAdmission,
                                            preAdmission.Token,
                                            peer.Liveness,
                                            requestAdmission
                                        );
                                    }
                                    catch
                                    {
                                        preAdmission.Dispose();
                                        throw;
                                    }
                                    Volatile.Write(ref currentPreAdmission, preAdmission);
                                    if (!nativeAdmission.IsCompleted)
                                    {
                                        preAdmission.ObserveAdmission(nativeAdmission);
                                        pending.AttachPreAdmission(preAdmission);
                                    }
                                    return attemptReply;
                                },
                                token,
                                () => ObservePeerRoute(target, targetNodeGeneration),
                                _deadlineTimeProvider,
                                terminal,
                                getOutboundDrainingToken: IsApplicationRequest(pending.Kind)
                                    ? _getOutboundDrainingToken
                                    : null
                            )
                            .ConfigureAwait(false);
                    }
                    finally
                    {
                        Interlocked.Exchange(ref currentPreAdmission, null)?.Complete();
                    }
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
            replyAdmission?.RecordReceived();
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
                    is ZLinkFrameworkErrorKind.ShuttingDown
                        or ZLinkFrameworkErrorKind.Unavailable
                        or ZLinkFrameworkErrorKind.DeadlineExceeded
            )
        {
            complete(
                pending,
                error.Kind switch
                {
                    ZLinkFrameworkErrorKind.ShuttingDown => RequestResult.Terminated,
                    ZLinkFrameworkErrorKind.Unavailable => RequestResult.NotConnected,
                    _ => RequestResult.TimedOut,
                },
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

    private static bool IsApplicationRequest(MeshOperationKind kind) =>
        kind
            is MeshOperationKind.NodeRequest
                or MeshOperationKind.ChannelRequest
                or MeshOperationKind.SpotRequest
                or MeshOperationKind.ActorRequest
                or MeshOperationKind.InstanceSpotRequest;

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
        if (result == ZlinkRequestException.ErrorCode.NotFound)
            return RequestResult.NotConnected;

        if (
            result == ZlinkRequestException.ErrorCode.Terminated
            && sourceAcceptsApplicationOperations
        )
            return RequestResult.NotConnected;

        return (RequestResult)(int)result;
    }

    // The published node state is read directly; no state turn is needed.
    private bool AcceptsApplicationOperations =>
        _state is MeshNodeState.Started or MeshNodeState.PartialReady or MeshNodeState.Ready;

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
                !ZLinkServiceWireCodec.TryDecodeInstanceSpotReply(
                    replyParts,
                    out var reply,
                    out var frame,
                    ApplicationRequestKind(pending.Kind)
                )
                || reply.Correlation != pending.OperationId.Low
            )
            {
                CompleteTerminal(
                    RequestResult.ProtocolError,
                    (int)Pb.FrameworkErrorCode.RequestProtocolError,
                    Array.Empty<Message>()
                );
                return;
            }

            if (reply.TerminalResult == (int)RequestResult.Ok)
            {
                if (
                    !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipart(
                        frame.Payload,
                        out var decodedReplyParts
                    )
                )
                {
                    CompleteTerminal(
                        RequestResult.ProtocolError,
                        (int)Pb.FrameworkErrorCode.RequestProtocolError,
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

            if (frame.HasPayload)
            {
                CompleteManagedOperation(
                    pending,
                    RequestResult.ProtocolError,
                    (int)Pb.FrameworkErrorCode.RequestProtocolError,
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

    private static Pb.MeshOperationKind ApplicationRequestKind(MeshOperationKind kind) =>
        kind switch
        {
            MeshOperationKind.NodeRequest => Pb.MeshOperationKind.NodeRequest,
            MeshOperationKind.ChannelRequest => Pb.MeshOperationKind.ChannelRequest,
            MeshOperationKind.ActorRequest => Pb.MeshOperationKind.ActorRequest,
            MeshOperationKind.SpotRequest => Pb.MeshOperationKind.SpotRequest,
            MeshOperationKind.InstanceSpotRequest => Pb.MeshOperationKind.InstanceSpotRequest,
            _ => throw new ArgumentOutOfRangeException(nameof(kind)),
        };

    private void CompleteNativeInfrastructureRequest(
        RoutingId targetNodeRid,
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

            Message[] applicationParts = [];
            if (
                !ZLinkServiceWireCodec.TryDecodeCreationReply(
                    replyParts,
                    pending.Kind,
                    _meshName,
                    targetNodeRid,
                    out var reply,
                    out var completion,
                    out _,
                    out var frame
                )
                || reply.Correlation != pending.OperationId.Low
                || (
                    frame.HasPayload
                    && (
                        reply.TerminalResult != (int)RequestResult.Ok
                        || !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipart(
                            frame.Payload,
                            out applicationParts
                        )
                    )
                )
            )
            {
                CompleteManagedOperation(
                    pending,
                    RequestResult.ProtocolError,
                    (int)Pb.FrameworkErrorCode.RequestProtocolError,
                    Array.Empty<Message>()
                );
                return;
            }

            CompleteManagedOperation(
                pending,
                (RequestResult)reply.TerminalResult,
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
                !ZLinkServiceWireCodec.TryDecodeActorJoinReply(
                    replyParts,
                    out var reply,
                    out var actorJoinCompletion,
                    out _,
                    out var frame
                )
                || reply.Correlation != pending.OperationId.Low
            )
            {
                CompleteManagedOperation(
                    pending,
                    RequestResult.ProtocolError,
                    (int)Pb.FrameworkErrorCode.RequestProtocolError,
                    Array.Empty<Message>()
                );
                return;
            }

            if (reply.TerminalResult != (int)RequestResult.Ok)
            {
                if (frame.HasPayload)
                {
                    CompleteManagedOperation(
                        pending,
                        RequestResult.ProtocolError,
                        (int)Pb.FrameworkErrorCode.RequestProtocolError,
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

            if (actorJoinCompletion is null || pending.ActorJoinOrigin is not { } origin)
            {
                CompleteManagedOperation(
                    pending,
                    RequestResult.ProtocolError,
                    (int)Pb.FrameworkErrorCode.RequestProtocolError,
                    Array.Empty<Message>()
                );
                return;
            }

            Message[] applicationParts = [];
            if (
                frame.HasPayload
                && !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipart(
                    frame.Payload,
                    out applicationParts
                )
            )
            {
                CompleteManagedOperation(
                    pending,
                    RequestResult.ProtocolError,
                    (int)Pb.FrameworkErrorCode.RequestProtocolError,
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
        MeshOperationId correlationId = default,
        ReadOnlyMemory<byte> payload = default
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
        try
        {
            if (correlationId == default)
                CreateOperation(
                    kind,
                    out correlation,
                    out pending,
                    managedTimeout: effectiveTimeout
                );
            else
                CreateOperation(
                    kind,
                    correlationId,
                    out correlation,
                    out pending,
                    managedTimeout: effectiveTimeout
                );
        }
        catch (Exception failure)
        {
            ZLinkRequestSubmissionOutcome.MarkDefinitelyNotSubmitted(failure);
            throw;
        }
        operationId = pending.OperationId;
        // Registration captured this request's deadline before the owner wait.
        // Native attempts and wire metadata retain that same budget.

        byte[] head;
        try
        {
            head = encode(correlation, operationId);
        }
        catch (Exception failure)
        {
            ZLinkRequestSubmissionOutcome.MarkDefinitelyNotSubmitted(failure);
            if (TryRemoveOperation(correlation, out _))
                pending.Cancel();
            operationId = default;
            throw;
        }

        var submit = SubmitNativeDurableRequest(
            targetRid,
            targetNodeGeneration,
            pending,
            [ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, head, payload.Span)]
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
        WireCommand command,
        ulong correlation,
        string? channelName,
        IReadOnlyList<Message> parts,
        SendFlags flags,
        Pb.MetadataFrame? metadata,
        Action<Exception>? failureObserver = null
    )
    {
        ArgumentNullException.ThrowIfNull(parts);
        if (parts.Count == 0)
            throw new ArgumentException("Application payload is required.", nameof(parts));

        using var routeHeader = channelName is null
            ? null
            : ZLinkEnvelopeCodec.AttachRouteMetadata(ref parts, metadata);
        if (targetRid == _routingId)
        {
            if (channelName is null)
                ZLinkMeshMetadataCodec.ValidateWireMetadata(metadata);
            var recordKind = command switch
            {
                WireCommand.NodeSend => MeshRecordKind.NodeSend,
                WireCommand.NodeRequest => MeshRecordKind.NodeRequest,
                WireCommand.ChannelSend => MeshRecordKind.ChannelSend,
                WireCommand.ChannelRequest => MeshRecordKind.ChannelRequest,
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
                command == WireCommand.NodeRequest ? MeshOperationKind.NodeRequest
                    : command == WireCommand.ChannelRequest ? MeshOperationKind.ChannelRequest
                    : default,
                channelName,
                null,
                metadata,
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

        var payloadSize = ZLinkApplicationPayloadEnvelopeCodec.GetMultipartPayloadLength(parts);
        var head = ZLinkServiceWireCodec.EncodeApplicationRecord(
            command,
            correlation,
            channelName,
            metadata,
            payloadSize
        );
        var sent = TryScheduleRoutedSend(
            peer.PhysicalRoutingId,
            EncodeMultipartRecord(head, parts),
            failureObserver
        );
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
        var record = ZLinkRecordCodec.EncodeService(parts);
        try
        {
            return new PendingNativeTerminalReply(
                targetRid,
                reply.Message(record),
                [record],
                onCompleted
            );
        }
        catch
        {
            record.Dispose();
            throw;
        }
    }

    private SubmitResult SubmitNativeTerminalReply(
        ReplySubmitOperation reply,
        WireCommand? command = null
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

    internal SubmitResult SubmitPreparedNativeReply(
        PendingNativeTerminalReply pending,
        ZLinkApplicationJobQueueLease? applicationAdmission = null
    )
    {
        try
        {
            applicationAdmission?.Dispose();
            ZLinkApplicationJobQueueInvocation.ReleaseForHandlerStart();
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
        pending.Submission?.Dispose();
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

    internal void ProcessReplyRelay(
        RoutingId sourceNodeRid,
        ulong sourceGeneration,
        ZLinkServiceWireCodec.ReplyRelayRecord relay,
        ZLinkRecordView frame
    )
    {
        Message[] payload;
        if (!frame.HasPayload)
            payload = [];
        else if (
            !ZLinkApplicationPayloadEnvelopeCodec.TryDecodeMultipart(frame.Payload, out payload)
        )
        {
            Publish(MeshMonitorEventKind.ProtocolError, peerRid: sourceNodeRid);
            return;
        }
        if (sourceGeneration == 0)
        {
            DisposeParts(payload);
            return;
        }
        var target = RunState(() => _relocationReplyRelayTarget);
        if (target is null)
        {
            DisposeParts(payload);
            return;
        }
        _boundRequests.TryGetValue(relay.OperationId, out var pending);
        if (
            !RunRoutedOperation(async () =>
            {
                await ProcessReplyRelayAsync(
                        target,
                        sourceNodeRid,
                        sourceGeneration,
                        relay,
                        payload,
                        pending
                    )
                    .ConfigureAwait(false);
            })
        )
        {
            DisposeParts(payload);
        }
    }

    private async Task ProcessReplyRelayAsync(
        IRelocationReplyRelayTarget target,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        ZLinkServiceWireCodec.ReplyRelayRecord relay,
        IReadOnlyList<Message> payload,
        PendingBoundRequest? pending
    )
    {
        PendingBoundRequest.ReplyReservation? reservation = null;
        var payloadTransferred = false;
        try
        {
            if (pending is not null)
                reservation = await pending
                    .ReserveReplyAsync(cancellationToken: _stop?.Token ?? CancellationToken.None)
                    .ConfigureAwait(false);
            payloadTransferred = true;
            var ack = await target
                .RelayAsync(
                    relay,
                    sourceNodeRid,
                    sourceNodeGeneration,
                    payload,
                    _stop?.Token ?? CancellationToken.None
                )
                .ConfigureAwait(false);
            reservation?.Release();
            reservation = null;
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
        finally
        {
            reservation?.Release();
            if (!payloadTransferred)
                DisposeParts(payload);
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

    private readonly record struct LocalMulticastJob(
        MailboxKey Key,
        MeshReceiveRecord Record,
        IReadOnlyList<Message> Parts
    );

    // One publish waits once, for its first local job. Its other jobs hold their
    // payload already, so they count permits without waiting (spec 04 §3).
    private void PostLocalMulticast(LocalMulticastJob[] jobs)
    {
        var next = 0;
        if (_applicationJobQueue is not { } queue)
        {
            while (next < jobs.Length)
                PostNext(null);
            return;
        }
        _ = PostAsync();

        void PostNext(IDisposable? owner)
        {
            var job = jobs[next++];
            EnqueueOwned(job.Key, job.Record, job.Parts, admitApplication: true, owner);
        }

        async Task PostAsync()
        {
            var stop = CancellationToken.None;
            try
            {
                stop = _stop?.Token ?? CancellationToken.None;
                await queue
                    .AcquireAndPostAsync(
                        LocalJobPayloadBytes(jobs[0].Record, jobs[0].Parts),
                        stop,
                        _operationLane,
                        first =>
                        {
                            PostNext(new ZLinkApplicationJobQueueRecordOwner(null, first));
                            while (next < jobs.Length)
                                PostNext(
                                    new ZLinkApplicationJobQueueRecordOwner(
                                        null,
                                        queue.CountHeld(
                                            ZLinkApplicationJobOrigin.Local,
                                            LocalJobPayloadBytes(
                                                jobs[next].Record,
                                                jobs[next].Parts
                                            )
                                        )
                                    )
                                );
                        },
                        CancellationToken.None
                    )
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested) { }
            catch (ObjectDisposedException) when (IsDisposing || stop.IsCancellationRequested) { }
            finally
            {
                while (next < jobs.Length)
                    DisposeParts(jobs[next++].Parts);
            }
        }
    }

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
            LocalJobPayloadBytes(record, parts),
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

    // A job made on this host has no received record: it counts the header, metadata
    // and payload that its queue holds (spec 04 §3).
    private static long LocalJobPayloadBytes(
        MeshReceiveRecord record,
        IReadOnlyList<Message> parts
    ) => checked((long)SumParts(parts, 0) + (record.ApplicationMetadata?.CalculateSize() ?? 0));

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
            while (_channelSelection.TrySelect(channelName, out var targetRid))
            {
                if (!IsPeerOwnerKnownInvalidUnderLock(targetRid))
                    return (
                        Selected: true,
                        TargetRid: targetRid,
                        PhysicalRid: RequireDirectPeer(targetRid).PhysicalRoutingId,
                        Failure: default(SubmitResult),
                        FailureReason: string.Empty,
                        Wait: false,
                        Changed: Task.CompletedTask
                    );

                // A remembered lease can expire between Store observations.
                // Rebuild after rejecting its selection so the cached plan
                // stops spending turns on that peer.
                RebuildChannelSelectionPlansUnderLock();
            }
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

    internal void RefreshChannelSelectionPlans() => RunState(RebuildChannelSelectionPlansUnderLock);

    // Admission cleanup must also run when an already invalid owner leaves the list.
    internal void PruneMissingOwners() =>
        RunState(() =>
        {
            if (PeerOwnerValues is not { } peerOwners)
                return;
            var markedEnded = false;
            if (_endedAdmissions.Count != 0)
            {
                List<RoutingId>? toRetire = null;
                foreach (var (peerRid, ended) in _endedAdmissions)
                {
                    if (
                        !_peerExpectations.ContainsKey(peerRid)
                        && ended.RetiredAfterReceiveSeq < 0
                        && peerOwners.IsDescriptorMissingFromScan(
                            _meshName,
                            peerRid,
                            ended.LifecycleGeneration
                        )
                    )
                        (toRetire ??= []).Add(peerRid);
                }
                if (toRetire is not null)
                {
                    foreach (var peerRid in toRetire)
                        markedEnded |= MarkEndedAdmissionRetiredUnderLock(peerRid);
                }
            }
            foreach (var (peerRid, peer) in _peersByRid)
            {
                if (
                    !_peerExpectations.ContainsKey(peerRid)
                    && peer.Admitted
                    && peer.RouteGeneration != 0
                )
                {
                    if (
                        peerOwners.IsDescriptorMissingFromScan(
                            _meshName,
                            peerRid,
                            peer.LifecycleGeneration
                        )
                    )
                        _withdrawnAdmittedLifecycles[peerRid] = peer.LifecycleGeneration;
                    else if (
                        _withdrawnAdmittedLifecycles.TryGetValue(peerRid, out var withdrawn)
                        && withdrawn == peer.LifecycleGeneration
                    )
                        _withdrawnAdmittedLifecycles.Remove(peerRid);
                }
            }
            if (markedEnded)
                SignalReceiveOwner();
            peerOwners.PruneMissingDescriptors(
                _meshName,
                (rid, generation) => RetainsAdmissionUnderLock(rid, generation)
            );
        });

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
                || IsPeerOwnerKnownInvalidUnderLock(peer.RoutingId)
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

    private bool IsPeerOwnerKnownInvalidUnderLock(RoutingId peerRid) =>
        _peersByRid.TryGetValue(peerRid, out var peer)
        && PeerOwnerValues?.IsTargetOwnerKnownInvalid(
            _meshName,
            peerRid,
            peer.LifecycleGeneration,
            checkMissingFromScan: _peerExpectations.ContainsKey(peerRid)
        ) == true;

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

    private void SendAdmission(Peer peer, WireCommand command)
    {
        if (_lane.IsOnLane)
        {
            SendAdmissionCore(peer, command);
            return;
        }
        RunState(() => SendAdmissionCore(peer, command));
    }

    private void SubmitAdmissionRejection(SendOperation? response, Pb.RejectReason reason)
    {
        if (response is null)
            return;
        _ = TrySendExactControlAsync(
            response,
            ZLinkServiceWireCodec.EncodeRouteReject(reason),
            _stop?.Token ?? CancellationToken.None
        );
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
        var descriptor = ZLinkServiceWireCodec.EncodeRouteAdmission(WireCommand.Admit, hello);
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"mesh_peer_admission_sent local={_routingId} target={peer.RoutingId} command={WireCommand.Admit} endpoint={_advertisedEndpoint} lifecycle={_lifecycleGeneration} revision={hello.DescriptorRevision}"
        );
        _ = TrySendExactControlAsync(response, descriptor, _stop?.Token ?? CancellationToken.None);
    }

    private void SendAdmissionCore(Peer peer, WireCommand command)
    {
        if (_socket is null)
            return;
        var target = peer.PhysicalRoutingId;
        if (target.IsEmpty)
            return;
        if (
            command == WireCommand.Update
            && RunInboundOperationState(() =>
                _controlSends.ContainsKey(
                    new ControlSendKey(target, peer.RouteGeneration, WireCommand.Hello)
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

    // MeshNode §7.1. An ADMIT can reach a replacement route before its own HELLO.
    private bool CanAcceptAdmit(RoutingId sourceRid, ulong generation)
    {
        if (generation == 0 || _selectedRoutes.GenerationOf(sourceRid) != generation)
            return false;
        if (_peersByRid.TryGetValue(sourceRid, out var peer) && peer.Admitted)
            return peer.RouteGeneration == generation;

        var key = new ControlSendKey(sourceRid, generation, WireCommand.Hello);
        return RunInboundOperationState(() =>
        {
            if (!_controlSends.TryGetValue(key, out var exchange))
                return false;
            if (exchange.HelloAccepted)
                return true;
            // The reply may have overtaken Core completion. Ask again next management turn.
            exchange.AdmitIgnored = true;
            return false;
        });
    }

    // Crossed HELLOs share the first outbound snapshot.
    private ControlSendState AdmissionExchangeUnderLock(RoutingId target, ulong generation)
    {
        var key = new ControlSendKey(target, generation, WireCommand.Hello);
        if (!_controlSends.TryGetValue(key, out var exchange))
        {
            exchange = new ControlSendState { Pending = EncodeLocalAdmission(WireCommand.Hello) };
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

    private byte[] EncodeLocalAdmission(WireCommand command) =>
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
            //  selection과 placement에서 빠진다.
            _state == MeshNodeState.Draining
                ? ZLinkFrameworkRuntimeState.Draining
                : ZLinkFrameworkRuntimeState.Serving,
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

    private void RetireHelloSubmissions(RoutingId target, ulong? routeGeneration = null) =>
        RunInboundOperationState(() =>
        {
            foreach (
                var key in _controlSends
                    .Keys.Where(key =>
                        key.Command == WireCommand.Hello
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
            key.Command == WireCommand.Hello
            && !_controlSends.Keys.Any(key => key.Command == WireCommand.Hello)
        )
            Volatile.Write(ref _admissionActivityTicks, NoAdmissionActivityTicks);
    }

    private bool SendControl(
        RoutingId target,
        ulong routeGeneration,
        WireCommand command,
        byte[]? head
    )
    {
        if (
            head is null && routeGeneration == 0
            || head is not null && (head.Length == 0 || head.Length > MaxInfrastructureControlBytes)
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
                    if (command == WireCommand.Hello)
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
                        // An ignored ADMIT makes the next management turn due.
                        else if (current.Pending is null || head is null && !current.AdmitIgnored)
                            return (current, false);
                        current.AdmitIgnored = false;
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
                command == WireCommand.Hello && head is null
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
                var accepted = await SendControlAttemptAsync(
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
                    if (key.Command == WireCommand.Hello)
                    {
                        state.HelloAccepted |= accepted;
                        return null;
                    }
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
            var wake = RunInboundOperationState(() =>
            {
                if (
                    !_controlSends.TryGetValue(key, out var current)
                    || !ReferenceEquals(current, state)
                )
                    return false;
                if (key.Command == WireCommand.Hello)
                {
                    // Management may have observed the early ADMIT while Core owned the bytes.
                    state.Pending = head;
                    return state.AdmitIgnored;
                }
                RemoveControlSendUnderLock(key);
                return false;
            });
            if (wake)
                SignalReceiveOwner();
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
            message = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, head);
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
        WireCommand command
    ) =>
        RunState(() =>
            command == WireCommand.Hello
                ? NeedsHelloUnderLock(target, routeGeneration)
                : _peersByRid.TryGetValue(target, out var peer)
                    && peer.RouteGeneration == routeGeneration
        );

    private async Task<bool> SendControlAttemptAsync(
        RoutingId target,
        ulong routeGeneration,
        WireCommand command,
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
        WireCommand Command
    );

    private sealed class ControlSendState
    {
        internal bool HelloAccepted { get; set; }
        internal bool AdmitIgnored { get; set; }
        internal ZLinkServiceWireCodec.AdmissionRecord? HelloDescriptor { get; set; }
        internal byte[]? Pending { get; set; }
    }

    private bool TryScheduleRoutedSend(
        RoutingId target,
        IReadOnlyList<ReadOnlyMemory<byte>> parts,
        Action<Exception>? failureObserver = null
    ) => TryScheduleRoutedSend(target, ZLinkRecordCodec.EncodeService(parts), failureObserver);

    private bool TryScheduleRoutedSend(
        RoutingId target,
        Message record,
        Action<Exception>? failureObserver = null
    )
    {
        var scheduled = false;
        try
        {
            scheduled = RunRoutedOperation(() =>
                SendRoutedRecordBestEffortAsync(
                    target,
                    record,
                    _stop?.Token ?? CancellationToken.None,
                    failureObserver
                )
            );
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
        finally
        {
            if (!scheduled)
                record.Dispose();
        }
    }

    private Task SendRoutedBestEffortAsync(
        RoutingId target,
        IReadOnlyList<ReadOnlyMemory<byte>> parts,
        CancellationToken cancellationToken,
        Action<Exception>? failureObserver = null
    ) =>
        SendRoutedRecordBestEffortAsync(
            target,
            ZLinkRecordCodec.EncodeService(parts),
            cancellationToken,
            failureObserver
        );

    private async Task SendRoutedRecordBestEffortAsync(
        RoutingId target,
        Message record,
        CancellationToken cancellationToken,
        Action<Exception>? failureObserver = null
    )
    {
        try
        {
            await SendRoutedRecordAsync(target, record, cancellationToken).ConfigureAwait(false);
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

    private Task SendRoutedAsync(
        RoutingId target,
        IReadOnlyList<ReadOnlyMemory<byte>> parts,
        CancellationToken cancellationToken,
        Action<PendingSessionRelocationSeal.SubmissionState>? submissionState = null
    ) =>
        SendRoutedRecordAsync(
            target,
            ZLinkRecordCodec.EncodeService(parts),
            cancellationToken,
            submissionState
        );

    private async Task SendRoutedRecordAsync(
        RoutingId target,
        Message record,
        CancellationToken cancellationToken,
        Action<PendingSessionRelocationSeal.SubmissionState>? submissionState = null
    )
    {
        using var owner = record;
        Task admission;
        lock (_socketGate)
        {
            var socket = _socket;
            if (socket is null || _activeSocketGeneration != _lifecycleGeneration)
                throw new ObjectDisposedException(nameof(ZLinkManagedMeshNode));
            var operation = socket.Send(target).Message(record);
            submissionState?.Invoke(PendingSessionRelocationSeal.SubmissionState.Submitting);
            try
            {
                admission = operation.Async(cancellationToken).EnsureAcceptedAsync();
            }
            catch
            {
                submissionState?.Invoke(PendingSessionRelocationSeal.SubmissionState.Rejected);
                throw;
            }
        }
        try
        {
            await admission.ConfigureAwait(false);
            submissionState?.Invoke(PendingSessionRelocationSeal.SubmissionState.Accepted);
        }
        catch
        {
            submissionState?.Invoke(PendingSessionRelocationSeal.SubmissionState.Rejected);
            throw;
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
        _withdrawnAdmittedLifecycles.Remove(peer.RoutingId);
        peer.Admitted = false;
        peer.State = MeshPeerState.Closed;
        SyncRetainedRouteUnderLock(peer.RoutingId, peer.LifecycleGeneration);
        if (!RetainsAdmissionUnderLock(peer.RoutingId, peer.LifecycleGeneration))
            PeerOwnerValues?.PruneMissingDescriptorEntry(
                _meshName,
                peer.RoutingId,
                peer.LifecycleGeneration
            );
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

    // MeshNode §7.1: the public ID owns the endpoint registration until
    // the binding releases it, including when Core has already removed it.
    private void ReleaseEndpointIntent(ZLinkMeshConnectionIntent intent)
    {
        if (_socket is not null)
        {
            try
            {
                // A request already queued for registration owns the first submission turn.
                RunOperation(() =>
                {
                    lock (_socketGate)
                        _socket.Disconnect(intent.Endpoint);
                });
            }
            catch (ZlinkConnectException error)
                when (error.Result == ZlinkConnectException.ErrorCode.NotFound) { }
        }
        _peersByIntent.Remove(intent.Id);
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

    private readonly record struct ObservedSpotAuthorityKey(RoutingId NodeRid, string SpotId);

    private readonly record struct ObservedActorAuthorityKey(RoutingId NodeRid, string ActorId);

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
        private RelocationAuthority _authority = new(authorityOwnerGeneration);

        internal bool MatchesAuthority(ObservedAuthority authority) =>
            Volatile.Read(ref _authority).Matches(authority);

        internal DeliveryDecision Receive(
            ObservedAuthority authority,
            ZLinkRelocationOrigin? confirmed = null
        ) => Volatile.Read(ref _authority).Receive(authority, Ref.ObjectGeneration, confirmed);

        internal ActorRef Ref { get; } = actorRef;
        internal string SpotId => AwaitStateLane(_lane.RunAsync(() => _spotId));
        internal ulong SpotGeneration => AwaitStateLane(_lane.RunAsync(() => _spotGeneration));
        internal ulong MembershipEpoch => AwaitStateLane(_lane.RunAsync(() => _membershipEpoch));
        internal ulong AuthorityOwnerGeneration => Volatile.Read(ref _authority).Owner;
        internal bool Draining
        {
            get { return AwaitStateLane(_lane.RunAsync(() => _draining)); }
        }
        internal ActorBinding? Binding
        {
            get { return AwaitStateLane(_lane.RunAsync(() => _binding)); }
        }

        internal void SetAuthorityOwnerGeneration(ulong value, ZLinkRelocationOrigin? origin)
        {
            if (value == 0)
                throw new ArgumentOutOfRangeException(nameof(value));
            AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    Volatile.Write(ref _authority, _authority.Publish(value, origin));
                })
            );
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
                    Volatile.Write(ref _authority, new RelocationAuthority(_authority.Owner));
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
        private ZLinkPreAdmissionCancellation? _preAdmission;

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

        protected void ReleaseDispatcherReservation(Exception? failure = null)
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
                if (owner is not null)
                    owner.ReleaseReservation(failure);
                else if (failure is not null)
                    ZLinkMeshCompletionTable.LogCallbackFailure(failure);
            }
        }

        internal override void Completed(Exception? failure) =>
            ReleaseDispatcherReservation(failure);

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

        internal void AttachPreAdmission(ZLinkPreAdmissionCancellation preAdmission)
        {
            Volatile.Write(ref _preAdmission, preAdmission);
            if (ReferenceEquals(Volatile.Read(ref _lifetime), EndedLifetime))
                Interlocked.Exchange(ref _preAdmission, null)?.CancelBeforeAdmission();
        }

        internal void Complete()
        {
            var lifetime = Interlocked.Exchange(ref _lifetime, EndedLifetime);
            Interlocked.Exchange(ref _preAdmission, null)?.CancelBeforeAdmission();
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
            {
                try
                {
                    failure = _mapFailure(failure);
                }
                catch (Exception error)
                {
                    failure = error;
                }
            }
            var caller = _caller!;
            var result = _completionResult!;
            _caller = null;
            _decode = null;
            _mapFailure = null;
            _completionResult = default;
            _completionFailure = null;
            ReleaseDispatcherReservation();
            if (failure is OperationCanceledException canceled)
                caller.TrySetCanceled(canceled.CancellationToken);
            else if (failure is not null)
                caller.TrySetException(failure);
            else
                caller.TrySetResult(result);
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
        ZLinkServiceWireCodec.SessionRelocationSealRecord request,
        CancellationToken connection = default,
        bool submitted = true
    )
    {
        internal enum SubmissionState
        {
            Submitting,
            Accepted,
            Rejected,
        }

        private enum State
        {
            PreSubmit,
            Submitting,
            Submitted,
        }

        private readonly object _gate = new();
        private State _state = submitted ? State.Submitted : State.PreSubmit;
        private ZLinkServiceWireCodec.SessionRelocationSealedRecord? _bufferedReply;

        internal CancellationToken Connection { get; } = connection;

        internal Task SubmitAsync(
            ZLinkManagedMeshNode node,
            Func<CancellationToken, Action<SubmissionState>, ValueTask> send,
            CancellationToken cancellationToken
        ) =>
            node.ScheduleBindingSubmissionAsync(
                new BoundSessionOrderKey(
                    request.Actor.Actor.ActorId,
                    request.Session.SessionOwnerNodeRid,
                    request.Session.SessionRid,
                    request.Session.BindingGeneration
                ),
                async token =>
                {
                    await send(token, SetSubmissionState);
                },
                cancellationToken
            );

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
            ZLinkServiceWireCodec.SessionRelocationSealedRecord? completed = null;
            lock (_gate)
            {
                switch (_state)
                {
                    case State.Submitting:
                        _bufferedReply ??= response;
                        break;
                    case State.Submitted:
                        completed = response;
                        break;
                }
            }
            if (completed is { } accepted)
                Completion.TrySetResult(accepted);
            return true;
        }

        private void SetSubmissionState(SubmissionState submissionState)
        {
            ZLinkServiceWireCodec.SessionRelocationSealedRecord? completed = null;
            lock (_gate)
            {
                switch (submissionState)
                {
                    case SubmissionState.Submitting when _state == State.PreSubmit:
                        _state = State.Submitting;
                        _bufferedReply = null;
                        break;
                    case SubmissionState.Accepted when _state == State.Submitting:
                        _state = State.Submitted;
                        completed = _bufferedReply;
                        _bufferedReply = null;
                        break;
                    case SubmissionState.Rejected when _state == State.Submitting:
                        _state = State.PreSubmit;
                        _bufferedReply = null;
                        break;
                }
            }
            if (completed is { } accepted)
                Completion.TrySetResult(accepted);
        }
    }

    private sealed class InboundRelocationPreparation(
        RoutingId authenticatedSource,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        ZLinkRelocationChunkAssembler assembler,
        ZLinkCanonicalRelocationPreparationLease lease,
        Lazy<Task<ZLinkServiceWireCodec.RelocationReadyRecord>> ready
    )
    {
        private ZLinkRelocationChunkAssembler? _assembler = assembler;
        internal ZLinkRelocationChunkAssembler? Assembler => Volatile.Read(ref _assembler);

        internal void ReleaseAssembly() => Volatile.Write(ref _assembler, null);

        internal ZLinkServiceWireCodec.RelocationPrepareRecord Prepare { get; } = prepare;
        internal ZLinkCanonicalRelocationPreparationLease Lease { get; } = lease;
        internal Lazy<Task<ZLinkServiceWireCodec.RelocationReadyRecord>> Ready { get; } = ready;

        internal bool MatchesIdentity(
            RoutingId authenticatedSourceNodeRid,
            RoutingId sourceNodeRid,
            ulong sourceNodeGeneration,
            ZLinkServiceWireCodec.RelocationCoordinatorFence coordinator,
            ZLinkServiceWireCodec.RelocationTargetRecord target,
            ZLinkServiceWireCodec.RelocationObjectRecord @object
        ) =>
            authenticatedSource == authenticatedSourceNodeRid
            && sourceNodeRid == authenticatedSourceNodeRid
            && Prepare.SourceNodeRid == sourceNodeRid
            && Prepare.SourceNodeGeneration == sourceNodeGeneration
            && Prepare.Coordinator == coordinator
            && Prepare.Target == target
            && Prepare.Object == @object;
    }

    private sealed class PendingRelocationPrepare(Pb.ServiceRecord wire)
    {
        private int _waiters = 1;
        private int _closing;
        internal Pb.ServiceRecord Wire { get; } = wire;
        internal TaskCompletionSource<ZLinkServiceWireCodec.RelocationReadyRecord> Ready { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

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
        internal BindingRelay? Submission { get; init; }
        internal ZLinkServiceWireCodec.RequestSourceFence ExpectedSource { get; } = expectedSource;
        internal ZLinkServiceWireCodec.ReplyRelayRecord Relay { get; } = relay;
        internal TaskCompletionSource<ZLinkServiceWireCodec.ReplyRelayAckRecord> Completion { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    internal sealed class PendingNativeTerminalReply(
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
        private readonly Lazy<Task<UserSpotOperationTerminal?>> _task;

        internal RemoteUserSpotInvocation(
            ZLinkServiceWireCodec.UserSpotOperationRecord record,
            TimeSpan deadline,
            Func<Task<UserSpotOperationTerminal?>> execute
        )
        {
            Record = record;
            Deadline = deadline;
            _task = new Lazy<Task<UserSpotOperationTerminal?>>(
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
        internal Task<UserSpotOperationTerminal?> Task => _task.Value;
    }

    private readonly record struct RemoteActorCreateOperationKey(
        RoutingId SourceNodeRid,
        ulong SourceNodeGeneration,
        MeshOperationId OperationId
    );

    private sealed class RemoteActorCreateInvocation
    {
        private readonly Lazy<Task<ActorCreateOperationTerminal?>> _task;

        internal RemoteActorCreateInvocation(
            ZLinkServiceWireCodec.ActorCreateOperationRecord record,
            TimeSpan deadline,
            Func<Task<ActorCreateOperationTerminal?>> execute
        )
        {
            Record = record;
            Deadline = deadline;
            _task = new Lazy<Task<ActorCreateOperationTerminal?>>(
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
        internal Task<ActorCreateOperationTerminal?> Task => _task.Value;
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
    private RelocationAuthority _authority = new(authorityOwnerGeneration);

    private string _spotId = ZLinkSpotId.Require(spotId, nameof(spotId));
    public RoutingId RoutingId => ZLinkSpotId.ToNativeRoutingId(_spotId);
    internal string SpotId => _spotId;
    internal RelocationAuthority Authority => Volatile.Read(ref _authority);
    internal ZLinkRelocationOrigin? RelocationOrigin => Authority.Origin;

    internal bool MatchesAuthority(ObservedAuthority authority) => Authority.Matches(authority);

    internal DeliveryDecision Receive(
        ObservedAuthority authority,
        ZLinkRelocationOrigin? confirmed = null
    ) => Authority.Receive(authority, LifecycleGeneration, confirmed);

    internal void InstallAuthority(ZLinkRelocationOrigin origin) =>
        Volatile.Write(ref _authority, _authority.Publish(origin.CommittedOwner, origin));

    internal void ReportDiscardedSend(RoutingId source) =>
        node.ReportSpotRejection(
            SpotId,
            source,
            false,
            Pb.FrameworkErrorCode.SpotGenerationStale,
            ZLinkDispatchErrorSurface.SpotRoute
        );

    public ulong LifecycleGeneration { get; } = lifecycleGeneration;
    internal ulong AuthorityOwnerGeneration
    {
        get => Authority.Owner;
        set => Volatile.Write(ref _authority, new RelocationAuthority(value));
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
        Pb.MetadataFrame? metadata = default
    ) => node.SendToChannel(channelName, parts, flags, metadata);

    public SubmitResult RequestToChannel(
        string channelName,
        IReadOnlyList<Message> parts,
        out MeshOperationId operationId,
        TimeSpan timeout = default,
        SendFlags flags = SendFlags.None,
        Pb.MetadataFrame? metadata = default
    ) => node.RequestToChannel(channelName, parts, out operationId, timeout, flags, metadata);

    public SubmitResult RequestToChannel(
        string channelName,
        IReadOnlyList<Message> parts,
        ZLinkBackendRequestCallback callback,
        TimeSpan timeout = default,
        SendFlags flags = SendFlags.None,
        Pb.MetadataFrame? metadata = default
    ) => node.RequestToChannel(channelName, parts, callback, timeout, flags, metadata);

    public void Publish(
        string channelName,
        string topic,
        IReadOnlyList<Message> parts,
        SendFlags flags = SendFlags.None,
        Pb.MetadataFrame? metadata = default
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
        Pb.MetadataFrame? metadata = default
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
        Pb.MetadataFrame? metadata = default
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
        Pb.MetadataFrame? metadata = default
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
        {
            Volatile.Write(ref _authority, new RelocationAuthority(AuthorityOwnerGeneration));
            node.ReleaseSpot(this);
        }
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
