using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Zlink.Framework.Contracts.Dispatch;
using Zlink.Framework.Runtime.Host;

namespace Zlink.Framework.Runtime.Diagnostics;

internal static class ZLinkRuntimeMetrics
{
    internal const string NormalizedUserSpotKind = "user_spot";
    internal const string NormalizedInstanceSpotKind = "instance_spot";
    internal const string UserSpotKind = "user";
    internal const string InstanceSpotKind = "instance";
    internal const string RequestCompleted = "completed";
    internal const string RequestTimedOut = "timed_out";
    internal const string RequestCancelled = "cancelled";
    internal const string RequestFailed = "failed";
    internal const string RequestShutdown = "shutdown";

    internal static string RequestFailureOutcome(
        Exception error,
        CancellationToken caller,
        CancellationToken shutdown
    ) =>
        error switch
        {
            TimeoutException => RequestTimedOut,
            ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.DeadlineExceeded } =>
                RequestTimedOut,
            ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.ShuttingDown } =>
                RequestShutdown,
            OperationCanceledException cancelled
                when shutdown.IsCancellationRequested && cancelled.CancellationToken == shutdown =>
                RequestShutdown,
            OperationCanceledException when caller.IsCancellationRequested => RequestCancelled,
            OperationCanceledException when shutdown.IsCancellationRequested => RequestShutdown,
            _ => RequestFailed,
        };

    private const string TransportTag = "transport";
    private const string MeshNameTag = "mesh_name";
    private const string SpotKindTag = "spot_kind";
    private const string ChannelNameTag = "channel_name";
    private const string ReasonTag = "reason";
    private const string SurfaceTag = "surface";
    private const string OperationTag = "operation";
    private const string ScopeKindTag = "scope_kind";
    private const string SourceTag = "source";
    private const string InstanceSpotTypeTag = "instance_spot_type";
    private const string ModeTag = "mode";
    private const string OutcomeTag = "outcome";
    private const string StateTag = "state";
    private const string SecondsUnit = "s";
    private const string BytesUnit = "By";

    internal static class StateTagValues
    {
        internal const string Current = "current";
        internal const string Peak = "peak";
        internal const string Reserved = "reserved";
        internal const string Queued = "queued";
        internal const string InUse = "in_use";
        internal const string Running = "running";
        internal const string Paused = "paused";
        internal const string Cumulative = "cumulative";
    }

    private static readonly Meter Meter = new(ZLinkMeters.Framework);

    private static readonly Counter<long> StreamUnreliableDropped = Meter.CreateCounter<long>(
        "zlink.stream.unreliable.dropped",
        "{packet}"
    );

    internal static void RecordUnreliableStreamDrop(string reason) =>
        SafeAdd(StreamUnreliableDropped, 1, ReasonTag, reason);

    private static readonly UpDownCounter<long> StreamConnectionsActive =
        Meter.CreateUpDownCounter<long>("zlink.stream.connections.active", "{connection}");
    private static readonly Counter<long> StreamConnectionsOpened = Meter.CreateCounter<long>(
        "zlink.stream.connections.opened",
        "{connection}"
    );
    private static readonly Counter<long> StreamConnectionsClosed = Meter.CreateCounter<long>(
        "zlink.stream.connections.closed",
        "{connection}"
    );
    private static readonly UpDownCounter<long> SpotCount = Meter.CreateUpDownCounter<long>(
        "zlink.spot.count",
        "{spot}"
    );
    private static readonly UpDownCounter<long> ActorCount = Meter.CreateUpDownCounter<long>(
        "zlink.actor.count",
        "{actor}"
    );

    private static readonly ConcurrentDictionary<
        object,
        Func<IReadOnlyList<ZLinkRuntimeMetricMeshSnapshot>>
    > MeshSnapshotProviders = new();
    private static readonly ObservableGauge<long> MeshPeersConfigured = Meter.CreateObservableGauge(
        "zlink.mesh_node.peers.configured",
        () => ObserveMeshPeerCount(static snapshot => snapshot.ConfiguredPeers),
        "{peer}"
    );
    private static readonly ObservableGauge<long> MeshPeersConnected = Meter.CreateObservableGauge(
        "zlink.mesh_node.peers.connected",
        () => ObserveMeshPeerCount(static snapshot => snapshot.ConnectedPeers),
        "{peer}"
    );
    private static readonly ObservableGauge<long> MeshPeersReady = Meter.CreateObservableGauge(
        "zlink.mesh_node.peers.ready",
        () => ObserveMeshPeerCount(static snapshot => snapshot.ReadyPeers),
        "{peer}"
    );
    private static readonly ObservableGauge<long> MeshChannelsReadyMembers =
        Meter.CreateObservableGauge(
            "zlink.mesh_node.channels.ready_members",
            ObserveReadyMembers,
            "{member}"
        );
    private static readonly Counter<long> MeshChannelSelectionFailures = Meter.CreateCounter<long>(
        "zlink.mesh_node.channel.selection_failures",
        "{failure}"
    );
    private static readonly UpDownCounter<long> MeshRequestsInflight =
        Meter.CreateUpDownCounter<long>("zlink.mesh_node.requests.inflight", "{request}");
    private static readonly Histogram<double> MeshRequestDuration = Meter.CreateHistogram<double>(
        "zlink.mesh_node.request.duration",
        SecondsUnit
    );
    private static readonly Counter<long> MeshRequestTimeouts = Meter.CreateCounter<long>(
        "zlink.mesh_node.request.timeouts",
        "{request}"
    );
    private static readonly Counter<long> MeshMessagesDropped = Meter.CreateCounter<long>(
        "zlink.mesh_node.messages.dropped",
        "{message}"
    );

    private static readonly ObservableGauge<long> ObjectCapacityActive =
        Meter.CreateObservableGauge(
            "zlink.object.capacity.active",
            () => ObservePopulationCapacity(static capacity => capacity.Active),
            "{object}"
        );
    private static readonly ObservableGauge<long> ObjectCapacityReserved =
        Meter.CreateObservableGauge(
            "zlink.object.capacity.reserved",
            () => ObservePopulationCapacity(static capacity => capacity.Reserved),
            "{object}"
        );
    private static readonly ObservableGauge<long> ObjectCapacityLimit = Meter.CreateObservableGauge(
        "zlink.object.capacity.limit",
        () => ObservePopulationCapacity(static capacity => capacity.Limit),
        "{object}"
    );
    private static readonly ObservableGauge<long> SpotTypeCapacityActive =
        Meter.CreateObservableGauge(
            "zlink.spot.type.capacity.active",
            () => ObserveSpotTypeCapacity(static capacity => capacity.Active),
            "{spot}"
        );
    private static readonly ObservableGauge<long> SpotTypeCapacityReserved =
        Meter.CreateObservableGauge(
            "zlink.spot.type.capacity.reserved",
            () => ObserveSpotTypeCapacity(static capacity => capacity.Reserved),
            "{spot}"
        );
    private static readonly ObservableGauge<long> SpotTypeCapacityLimit =
        Meter.CreateObservableGauge(
            "zlink.spot.type.capacity.limit",
            () => ObserveSpotTypeCapacity(static capacity => capacity.Limit),
            "{spot}"
        );
    private static readonly ObservableGauge<long> ObjectActivationActive =
        Meter.CreateObservableGauge(
            "zlink.object.activation.active",
            () => ObserveActivation(static activation => activation.Active),
            "{activation}"
        );
    private static readonly ObservableGauge<long> ObjectActivationLimit =
        Meter.CreateObservableGauge(
            "zlink.object.activation.limit",
            () => ObserveActivation(static activation => activation.Limit),
            "{activation}"
        );
    private static readonly Counter<long> RelocationStarted = Meter.CreateCounter<long>(
        "zlink.relocation.started",
        "{relocation}"
    );
    private static readonly Counter<long> RelocationCompleted = Meter.CreateCounter<long>(
        "zlink.relocation.completed",
        "{relocation}"
    );
    private static readonly Histogram<double> RelocationDuration = Meter.CreateHistogram<double>(
        "zlink.relocation.duration",
        SecondsUnit
    );
    private static readonly Histogram<long> RelocationBytes = Meter.CreateHistogram<long>(
        "zlink.relocation.bytes",
        BytesUnit
    );
    private static readonly Histogram<double> RelocationInterruption =
        Meter.CreateHistogram<double>("zlink.relocation.interruption", SecondsUnit);

    //  Spec 25 §5 — target-local S2→S3: Location Store CAS confirmation to
    //  application dispatch open for one relocation unit.
    private static readonly Histogram<double> RelocationTargetResume =
        Meter.CreateHistogram<double>("zlink.relocation.target_resume", SecondsUnit);

    //  Spec 25 §5 — source-local S1→S4: cutover submit terminal to the point
    //  where the unit's Message Follow route becomes removable.
    private static readonly Histogram<double> RelocationRouteConvergence =
        Meter.CreateHistogram<double>("zlink.relocation.route_convergence", SecondsUnit);

    private static readonly Counter<long> PublicationClearFailed = Meter.CreateCounter<long>(
        "zlink.relocation.publication_clear_failed",
        "{failure}"
    );

    //  Spec 25 §5 — counts cutover-wait expiries where the target proceeded
    //  to the Location Store CAS via the fallback path without completeness
    //  verification.
    private static readonly Counter<long> RelocationCutoverTimeout = Meter.CreateCounter<long>(
        "zlink.relocation.cutover_timeout",
        "{fallback}"
    );

    private static readonly Counter<long> InstanceSpotActivations = Meter.CreateCounter<long>(
        "zlink.instance_spot.activations",
        "{activation}"
    );
    private static readonly Histogram<double> InstanceSpotActivationDuration =
        Meter.CreateHistogram<double>("zlink.instance_spot.activation.duration", SecondsUnit);
    private static readonly ObservableGauge<long> InstanceSpotPendingMessages =
        Meter.CreateObservableGauge(
            "zlink.instance_spot.pending.messages",
            () => ObserveInstanceSpot(static instance => checked((long)instance.PendingMessages)),
            "{message}"
        );
    private static readonly ObservableGauge<long> InstanceSpotPendingBytes =
        Meter.CreateObservableGauge(
            "zlink.instance_spot.pending.bytes",
            () => ObserveInstanceSpot(static instance => checked((long)instance.PendingBytes)),
            BytesUnit
        );
    private static readonly Counter<long> InstanceSpotTakeovers = Meter.CreateCounter<long>(
        "zlink.instance_spot.takeovers",
        "{takeover}"
    );
    private static readonly Counter<long> InstanceSpotClaimConflicts = Meter.CreateCounter<long>(
        "zlink.instance_spot.claim.conflicts",
        "{claim}"
    );

    private static readonly Counter<long> LocationStoreErrors = Meter.CreateCounter<long>(
        "zlink.location.store.errors",
        "{error}"
    );
    private static readonly Counter<long> LocationOwnerLeaseRenewFailures =
        Meter.CreateCounter<long>("zlink.location.owner_lease.renew.failures", "{failure}");
    private static readonly Histogram<double> LocationOwnerLeaseRenewLateness =
        Meter.CreateHistogram<double>("zlink.location.owner_lease.renew.lateness", SecondsUnit);
    private static readonly Counter<long> ObserverOverflow = Meter.CreateCounter<long>(
        "zlink.observability.events.overflow",
        "{event}"
    );

    private static readonly ConcurrentDictionary<object, Func<string>> HostStateProviders = new();
    private static readonly ConcurrentDictionary<
        object,
        Func<ZLinkHostCapacityStatus?>
    > HostCapacityProviders = new();
    private static readonly ConcurrentDictionary<
        object,
        Func<ZLinkApplicationJobQueuePressureMetrics>
    > ApplicationJobQueuePressureProviders = new();
    private static readonly ConcurrentDictionary<
        object,
        Func<int>
    > AuthenticationAdmissionProviders = new();
    private static readonly ObservableGauge<int> AuthenticationAdmissionInFlight =
        Meter.CreateObservableGauge(
            "zlink.host.authentication_admission.in_flight",
            () =>
                AuthenticationAdmissionProviders.Values.Select(snapshot => new Measurement<int>(
                    snapshot()
                )),
            "{request}"
        );
    private static readonly Counter<long> AuthenticationAdmissionRejections =
        Meter.CreateCounter<long>("zlink.host.authentication_admission.rejections", "{request}");
    private static readonly Counter<long> ConnectTokenValidations = Meter.CreateCounter<long>(
        "zlink.stream.connect_token.validations",
        "{validation}"
    );

    public static void RecordConnectTokenValidation(string result) =>
        SafeAdd(ConnectTokenValidations, 1, "result", result);

    public static IDisposable RegisterAuthenticationAdmission(Func<int> snapshot)
    {
        var owner = new object();
        AuthenticationAdmissionProviders[owner] = snapshot;
        return new ProviderRegistration(() =>
            AuthenticationAdmissionProviders.TryRemove(owner, out _)
        );
    }

    public static void RecordAuthenticationAdmissionRejection() =>
        AuthenticationAdmissionRejections.Add(1);

    private static readonly ObservableGauge<long> HostState = Meter.CreateObservableGauge(
        "zlink.host.state",
        ObserveHostStates,
        "{runtime}"
    );
    private static readonly ObservableGauge<long> HostCoreHwmEffectiveBudget =
        Meter.CreateObservableGauge(
            "zlink.host.core_hwm.effective_budget",
            () => ObserveHostCapacity(static capacity => capacity.CoreHwm.EffectiveBudgetBytes),
            BytesUnit
        );
    private static readonly ObservableGauge<long> HostCoreHwmApplied = Meter.CreateObservableGauge(
        "zlink.host.core_hwm.applied",
        () => ObserveHostCapacity(static capacity => capacity.CoreHwm.TotalAppliedHwmBytes),
        BytesUnit
    );
    private static readonly ObservableGauge<long> HostCoreHwmAccounted =
        Meter.CreateObservableGauge(
            "zlink.host.core_hwm.accounted",
            ObserveHostCoreHwmAccounted,
            BytesUnit
        );
    private static readonly ObservableGauge<long> HostCoreHwmCompletionAccounted =
        Meter.CreateObservableGauge(
            "zlink.host.core_hwm.completion_accounted",
            ObserveHostCoreHwmCompletionAccounted,
            BytesUnit
        );
    private static readonly ObservableGauge<long> HostCoreHwmBlockedRatio =
        Meter.CreateObservableGauge(
            "zlink.host.core_hwm.blocked_ratio",
            () => ObserveHostCapacity(static capacity => capacity.CoreHwm.BlockedRatioPpm),
            "{ppm}"
        );
    private static readonly ObservableGauge<long> HostApplicationJobQueueLimit =
        Meter.CreateObservableGauge(
            "zlink.host.application_job_queue.limit",
            () =>
                ObserveHostCapacity(static capacity =>
                    capacity.ApplicationJobQueue.EffectiveMaxQueuedApplicationJobs
                ),
            "{job}"
        );
    private static readonly ObservableGauge<long> HostApplicationJobQueueJobs =
        Meter.CreateObservableGauge(
            "zlink.host.application_job_queue.jobs",
            ObserveHostApplicationJobQueueJobs,
            "{job}"
        );
    private static readonly ObservableGauge<long> HostApplicationJobQueueWaiters =
        Meter.CreateObservableGauge(
            "zlink.host.application_job_queue.capacity_waiters",
            () =>
                ObserveHostCapacity(static capacity =>
                    capacity.ApplicationJobQueue.CapacityWaiters
                ),
            "{waiter}"
        );
    private static readonly ObservableCounter<long> HostApplicationJobQueueWaits =
        Meter.CreateObservableCounter(
            "zlink.host.application_job_queue.capacity_waits",
            () =>
                ObserveHostCapacity(static capacity =>
                    capacity.ApplicationJobQueue.CapacityWaitCount
                ),
            "{wait}"
        );
    private static readonly ObservableCounter<double> HostApplicationJobQueueWaitDuration =
        Meter.CreateObservableCounter(
            "zlink.host.application_job_queue.capacity_wait_duration",
            ObserveHostApplicationJobQueueWaitDuration,
            SecondsUnit
        );
    private static readonly ObservableGauge<long> HostApplicationJobQueuePressureState =
        Meter.CreateObservableGauge(
            "zlink.host.application_job_queue.pressure_state",
            ObserveHostApplicationJobQueuePressureState,
            "{state}"
        );
    private static readonly ObservableCounter<long> HostApplicationJobQueuePressureTransitions =
        Meter.CreateObservableCounter(
            "zlink.host.application_job_queue.pressure_transitions",
            ObserveHostApplicationJobQueuePressureTransitions,
            "{transition}"
        );
    private static readonly ObservableGauge<double> HostApplicationJobQueuePauseDuration =
        Meter.CreateObservableGauge(
            "zlink.host.application_job_queue.pause_duration",
            ObserveHostApplicationJobQueuePauseDuration,
            SecondsUnit
        );
    private static readonly ObservableCounter<long> HostApplicationJobQueueFlowStateConfigFailures =
        Meter.CreateObservableCounter(
            "zlink.host.application_job_queue.flow_state_config_failures",
            ObserveHostApplicationJobQueueFlowStateConfigFailures,
            "{failure}"
        );
    private static readonly Histogram<double> HostRelocationDuration =
        Meter.CreateHistogram<double>("zlink.host.relocation.duration", SecondsUnit);
    private static readonly Counter<long> HostRelocationBlocked = Meter.CreateCounter<long>(
        "zlink.host.relocation.blocked",
        "{operation}"
    );
    private static readonly Histogram<double> HostShutdownDuration = Meter.CreateHistogram<double>(
        "zlink.host.shutdown.duration",
        SecondsUnit
    );
    private static readonly Counter<long> HostShutdownForced = Meter.CreateCounter<long>(
        "zlink.host.shutdown.forced",
        "{operation}"
    );

    public static void RecordStreamOpened(string transport)
    {
        SafeAdd(StreamConnectionsActive, 1, TransportTag, transport);
        SafeAdd(StreamConnectionsOpened, 1, TransportTag, transport);
    }

    public static void RecordStreamClosed(string transport, ZlinkStreamCloseReason closeReason)
    {
        SafeAdd(StreamConnectionsActive, -1, TransportTag, transport);
        SafeAdd(
            StreamConnectionsClosed,
            1,
            TransportTag,
            transport,
            "close_reason",
            NormalizeStreamCloseReason(closeReason)
        );
    }

    public static void RecordSpotCreated(string meshName, string kind)
    {
        SafeAdd(SpotCount, 1, new TagList { { MeshNameTag, meshName }, { SpotKindTag, kind } });
    }

    public static void RecordSpotClosed(string meshName, string kind)
    {
        SafeAdd(SpotCount, -1, new TagList { { MeshNameTag, meshName }, { SpotKindTag, kind } });
    }

    public static void RecordActorCreated(string meshName)
    {
        SafeAdd(ActorCount, 1, MeshNameTag, meshName);
    }

    public static void RecordActorClosed(string meshName)
    {
        SafeAdd(ActorCount, -1, MeshNameTag, meshName);
    }

    internal static bool RelocationInterruptionEnabled => RelocationInterruption.Enabled;

    internal static void RecordRelocationInterruption(
        TimeSpan duration,
        string unitKind,
        string? executionMode
    )
    {
        if (!RelocationInterruption.Enabled)
            return;
        if (executionMode is null)
            SafeRecord(
                RelocationInterruption,
                Math.Max(0, duration.TotalSeconds),
                "unit_kind",
                unitKind
            );
        else
            SafeRecord(
                RelocationInterruption,
                Math.Max(0, duration.TotalSeconds),
                "unit_kind",
                unitKind,
                "execution_mode",
                executionMode
            );
    }

    internal static void RecordRelocationTargetResume(TimeSpan duration, string unitKind)
    {
        if (!RelocationTargetResume.Enabled)
            return;
        SafeRecord(
            RelocationTargetResume,
            Math.Max(0, duration.TotalSeconds),
            "unit_kind",
            unitKind
        );
    }

    internal static void RecordRelocationRouteConvergence(TimeSpan duration, string unitKind)
    {
        if (!RelocationRouteConvergence.Enabled)
            return;
        SafeRecord(
            RelocationRouteConvergence,
            Math.Max(0, duration.TotalSeconds),
            "unit_kind",
            unitKind
        );
    }

    internal static void RecordPublicationClearFailure(string meshName) =>
        SafeAdd(PublicationClearFailed, 1, MeshNameTag, meshName);

    internal static void RecordRelocationCutoverTimeout(string unitKind) =>
        SafeAdd(RelocationCutoverTimeout, 1, "unit_kind", unitKind);

    public static ZLinkRelocationMetricOperation CreateRelocation(
        string meshName,
        ZLinkRelocationMetricObjectKind objectKind,
        ZLinkRelocationMetricPolicy policy,
        ZLinkMessageFlowTracer? flow = null,
        string? actorId = null
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshName);
        var flowContext =
            objectKind == ZLinkRelocationMetricObjectKind.Actor && flow?.CaptureEnabled == true
                ? ZLinkFlowContext.Current
                : null;
        var traceTerminal =
            flowContext is not null
            && flow?.Enabled(ZLinkMessageFlowOutcome.Completed, ZLinkMessageFlowResult.Failed)
                == true;
        var metricsDisabled =
            !RelocationStarted.Enabled
            && !RelocationCompleted.Enabled
            && !RelocationDuration.Enabled
            && !RelocationBytes.Enabled;
        if (!traceTerminal && metricsDisabled)
            return ZLinkRelocationMetricOperation.Disabled;

        return new ZLinkRelocationMetricOperation(
            meshName,
            RelocationObjectKind(objectKind),
            RelocationPolicy(policy),
            flow,
            flowContext,
            actorId
        );
    }

    public static ZLinkRelocationMetricOperation StartRelocation(
        string meshName,
        ZLinkRelocationMetricObjectKind objectKind,
        ZLinkRelocationMetricPolicy policy
    )
    {
        var operation = CreateRelocation(meshName, objectKind, policy);
        operation.Start();
        return operation;
    }

    public static ZLinkRequestMetricOperation StartRequest(string meshName, string surface)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshName);
        ArgumentException.ThrowIfNullOrWhiteSpace(surface);
        var operation = new ZLinkRequestMetricOperation(meshName, surface);
        operation.Start();
        return operation;
    }

    public static void RecordChannelSelectionFailure(
        string meshName,
        string channelName,
        string reason
    )
    {
        if (!MeshChannelSelectionFailures.Enabled)
            return;
        var tags = new TagList
        {
            { MeshNameTag, meshName },
            { ChannelNameTag, channelName },
            { ReasonTag, reason },
        };
        SafeAdd(MeshChannelSelectionFailures, 1, tags);
    }

    public static void RecordMessageDropped(
        string meshName,
        string surface,
        string messageKind,
        string reason
    )
    {
        if (!MeshMessagesDropped.Enabled)
            return;
        try
        {
            MeshMessagesDropped.Add(
                1,
                new KeyValuePair<string, object?>(MeshNameTag, meshName),
                new KeyValuePair<string, object?>(SurfaceTag, surface),
                new KeyValuePair<string, object?>("message_kind", messageKind),
                new KeyValuePair<string, object?>(ReasonTag, reason)
            );
        }
        catch { }
    }

    public static IDisposable RegisterMeshSnapshots(
        Func<IReadOnlyList<ZLinkRuntimeMetricMeshSnapshot>> snapshot
    )
    {
        ArgumentNullException.ThrowIfNull(snapshot);
        var owner = new object();
        MeshSnapshotProviders[owner] = snapshot;
        return new ProviderRegistration(() => MeshSnapshotProviders.TryRemove(owner, out _));
    }

    public static IDisposable RegisterHostState(Func<string> snapshot)
    {
        ArgumentNullException.ThrowIfNull(snapshot);
        var owner = new object();
        HostStateProviders[owner] = snapshot;
        return new ProviderRegistration(() => HostStateProviders.TryRemove(owner, out _));
    }

    public static IDisposable RegisterHostCapacity(Func<ZLinkHostCapacityStatus?> snapshot)
    {
        ArgumentNullException.ThrowIfNull(snapshot);
        var owner = new object();
        HostCapacityProviders[owner] = snapshot;
        return new ProviderRegistration(() => HostCapacityProviders.TryRemove(owner, out _));
    }

    internal static IDisposable RegisterApplicationJobQueuePressure(
        Func<ZLinkApplicationJobQueuePressureMetrics> snapshot
    )
    {
        ArgumentNullException.ThrowIfNull(snapshot);
        var owner = new object();
        ApplicationJobQueuePressureProviders[owner] = snapshot;
        return new ProviderRegistration(() =>
            ApplicationJobQueuePressureProviders.TryRemove(owner, out _)
        );
    }

    public static void RecordLocationStoreError(string operation) =>
        SafeAdd(LocationStoreErrors, 1, OperationTag, operation);

    public static void RecordOwnerLeaseRenewFailure(string scopeKind, string scopeName) =>
        SafeAdd(
            LocationOwnerLeaseRenewFailures,
            1,
            ScopeKindTag,
            scopeKind,
            "scope_name",
            scopeName
        );

    public static void RecordOwnerLeaseRenewLateness(
        TimeSpan lateness,
        string scopeKind,
        string scopeName
    )
    {
        if (!LocationOwnerLeaseRenewLateness.Enabled)
            return;
        SafeRecord(
            LocationOwnerLeaseRenewLateness,
            Math.Max(0, lateness.TotalSeconds),
            ScopeKindTag,
            scopeKind,
            "scope_name",
            scopeName
        );
    }

    public static void RecordOwnerLeaseRenewAttempt(
        TimeProvider timeProvider,
        long scheduledTimestamp,
        string scopeKind,
        string scopeName
    )
    {
        if (scheduledTimestamp == 0 || !LocationOwnerLeaseRenewLateness.Enabled)
            return;
        var elapsedTicks = timeProvider.GetTimestamp() - scheduledTimestamp;
        if (elapsedTicks <= 0)
            return;
        SafeRecord(
            LocationOwnerLeaseRenewLateness,
            elapsedTicks / (double)timeProvider.TimestampFrequency,
            ScopeKindTag,
            scopeKind,
            "scope_name",
            scopeName
        );
    }

    // Message-flow delivery owns provider failures and invokes this only on its worker.
    internal static void RecordMessageFlowOverflow(long count)
    {
        if (ObserverOverflow.Enabled)
            ObserverOverflow.Add(
                count,
                new KeyValuePair<string, object?>(SourceTag, "message_flow")
            );
    }

    public static void RecordObserverOverflow(string eventName)
    {
        if (!ObserverOverflow.Enabled)
            return;
        SafeAdd(ObserverOverflow, 1, SourceTag, eventName);
    }

    public static ZLinkInstanceSpotMetricOperation StartInstanceSpotActivation(
        string meshName,
        string instanceSpotType
    )
    {
        var operation = new ZLinkInstanceSpotMetricOperation(meshName, instanceSpotType);
        operation.Start();
        return operation;
    }

    internal static bool InstanceSpotTakeoversEnabled => InstanceSpotTakeovers.Enabled;

    internal static void RecordInstanceSpotTakeover(
        string meshName,
        string instanceSpotType,
        ZLinkInstanceSpotTakeoverOutcome outcome
    )
    {
        var tags = new TagList
        {
            { MeshNameTag, meshName },
            { InstanceSpotTypeTag, instanceSpotType },
            {
                OutcomeTag,
                outcome switch
                {
                    ZLinkInstanceSpotTakeoverOutcome.Claimed => "claimed",
                    ZLinkInstanceSpotTakeoverOutcome.Lost => "lost",
                    _ => "failed",
                }
            },
        };
        SafeAdd(InstanceSpotTakeovers, 1, tags);
    }

    public static void RecordInstanceSpotClaimConflict(
        string meshName,
        string instanceSpotType,
        string reason
    )
    {
        var tags = new TagList
        {
            { MeshNameTag, meshName },
            { InstanceSpotTypeTag, instanceSpotType },
            { ReasonTag, reason },
        };
        SafeAdd(InstanceSpotClaimConflicts, 1, tags);
    }

    public static ZLinkHostMetricOperation StartHostRelocation(string mode) =>
        new(HostRelocationDuration, mode, isRelocation: true);

    public static ZLinkHostMetricOperation StartHostShutdown() =>
        new(HostShutdownDuration, string.Empty, isRelocation: false);

    private static void CompleteHostOperation(
        ZLinkHostMetricOperation operation,
        string outcome,
        string reason,
        bool failed
    )
    {
        if (operation.StartedTimestamp != 0 && operation.Histogram.Enabled)
        {
            var seconds = Stopwatch.GetElapsedTime(operation.StartedTimestamp).TotalSeconds;
            if (operation.IsRelocation)
                SafeRecord(
                    operation.Histogram,
                    seconds,
                    ModeTag,
                    operation.Mode,
                    OutcomeTag,
                    outcome
                );
            else
                SafeRecord(operation.Histogram, seconds, OutcomeTag, outcome);
        }
        if (operation.IsRelocation && failed)
            SafeAdd(HostRelocationBlocked, 1, ModeTag, operation.Mode, ReasonTag, reason);
        else if (!operation.IsRelocation && failed)
            SafeAdd(HostShutdownForced, 1, ReasonTag, reason);
    }

    private static IEnumerable<Measurement<long>> ObserveMeshPeerCount(
        Func<ZLinkRuntimeMetricMeshSnapshot, long> select
    )
    {
        foreach (var snapshot in MeshSnapshots())
            yield return new Measurement<long>(
                Math.Max(0, select(snapshot)),
                new KeyValuePair<string, object?>(MeshNameTag, snapshot.MeshName),
                new KeyValuePair<string, object?>(SourceTag, snapshot.Source)
            );
    }

    private static IEnumerable<Measurement<long>> ObserveReadyMembers()
    {
        foreach (var snapshot in MeshSnapshots())
        foreach (var channel in snapshot.Channels)
            yield return new Measurement<long>(
                Math.Max(0, channel.ReadyMembers),
                new KeyValuePair<string, object?>(MeshNameTag, snapshot.MeshName),
                new KeyValuePair<string, object?>(ChannelNameTag, channel.ChannelName)
            );
    }

    private static IEnumerable<Measurement<long>> ObservePopulationCapacity(
        Func<ZLinkRuntimeMetricCapacity, long> select
    )
    {
        foreach (var snapshot in MeshSnapshots())
        foreach (
            var (scope, capacity) in new[]
            {
                ("actor", snapshot.ActorCapacity),
                ("spot", snapshot.SpotCapacity),
            }
        )
        {
            if (capacity is null)
                continue;
            yield return new Measurement<long>(
                Math.Max(0, select(capacity)),
                new KeyValuePair<string, object?>(MeshNameTag, snapshot.MeshName),
                new KeyValuePair<string, object?>("capacity_scope", scope)
            );
        }
    }

    private static IEnumerable<Measurement<long>> ObserveSpotTypeCapacity(
        Func<ZLinkRuntimeMetricSpotTypeCapacity, long> select
    )
    {
        foreach (var snapshot in MeshSnapshots())
        foreach (var capacity in snapshot.SpotTypeCapacities)
            yield return new Measurement<long>(
                Math.Max(0, select(capacity)),
                new KeyValuePair<string, object?>(MeshNameTag, snapshot.MeshName),
                new KeyValuePair<string, object?>(SpotKindTag, capacity.SpotKind),
                new KeyValuePair<string, object?>("stable_type", capacity.StableType)
            );
    }

    private static IEnumerable<Measurement<long>> ObserveActivation(
        Func<ZLinkRuntimeMetricActivation, long> select
    )
    {
        foreach (var snapshot in MeshSnapshots())
            yield return new Measurement<long>(
                Math.Max(0, select(snapshot.Activation)),
                new KeyValuePair<string, object?>(MeshNameTag, snapshot.MeshName)
            );
    }

    private static IEnumerable<Measurement<long>> ObserveInstanceSpot(
        Func<ZLinkRuntimeMetricInstanceSpot, long> select
    )
    {
        foreach (var snapshot in MeshSnapshots())
        foreach (var instance in snapshot.InstanceSpots)
            yield return new Measurement<long>(
                Math.Max(0, select(instance)),
                new KeyValuePair<string, object?>(MeshNameTag, snapshot.MeshName),
                new KeyValuePair<string, object?>(InstanceSpotTypeTag, instance.InstanceSpotType)
            );
    }

    private static IEnumerable<ZLinkRuntimeMetricMeshSnapshot> MeshSnapshots()
    {
        foreach (var provider in MeshSnapshotProviders.Values)
        {
            IReadOnlyList<ZLinkRuntimeMetricMeshSnapshot> snapshots;
            try
            {
                snapshots = provider();
            }
            catch
            {
                continue;
            }
            foreach (var snapshot in snapshots)
                yield return snapshot;
        }
    }

    private static IEnumerable<Measurement<long>> ObserveHostStates()
    {
        foreach (var snapshot in HostStateProviders.Values)
        {
            string state;
            try
            {
                state = snapshot();
            }
            catch
            {
                continue;
            }
            yield return new Measurement<long>(
                1,
                new KeyValuePair<string, object?>(StateTag, state)
            );
        }
    }

    private static IEnumerable<Measurement<long>> ObserveHostCapacity(
        Func<ZLinkHostCapacityStatus, ulong> select
    )
    {
        foreach (var capacity in HostCapacitySnapshots())
            yield return new Measurement<long>(ToMetricValue(select(capacity)));
    }

    private static IEnumerable<Measurement<long>> ObserveHostCoreHwmAccounted()
    {
        foreach (var capacity in HostCapacitySnapshots())
        {
            yield return new Measurement<long>(
                ToMetricValue(capacity.CoreHwm.CurrentAccountedBytes),
                new KeyValuePair<string, object?>(StateTag, StateTagValues.Current)
            );
            yield return new Measurement<long>(
                ToMetricValue(capacity.CoreHwm.PeakAccountedBytes),
                new KeyValuePair<string, object?>(StateTag, StateTagValues.Peak)
            );
        }
    }

    private static IEnumerable<Measurement<long>> ObserveHostCoreHwmCompletionAccounted()
    {
        foreach (var capacity in HostCapacitySnapshots())
        {
            yield return new Measurement<long>(
                ToMetricValue(capacity.CoreHwm.CompletionCurrentAccountedBytes),
                new KeyValuePair<string, object?>(StateTag, StateTagValues.Current)
            );
            yield return new Measurement<long>(
                ToMetricValue(capacity.CoreHwm.CompletionPeakAccountedBytes),
                new KeyValuePair<string, object?>(StateTag, StateTagValues.Peak)
            );
        }
    }

    private static IEnumerable<Measurement<long>> ObserveHostApplicationJobQueueJobs()
    {
        foreach (var capacity in HostCapacitySnapshots())
        {
            var queue = capacity.ApplicationJobQueue;
            yield return new Measurement<long>(
                ToMetricValue(queue.ReservedSupplyPermits),
                new KeyValuePair<string, object?>(StateTag, StateTagValues.Reserved)
            );
            yield return new Measurement<long>(
                ToMetricValue(queue.QueuedApplicationJobs),
                new KeyValuePair<string, object?>(StateTag, StateTagValues.Queued)
            );
            yield return new Measurement<long>(
                ToMetricValue(queue.PermitsInUse),
                new KeyValuePair<string, object?>(StateTag, StateTagValues.InUse)
            );
            yield return new Measurement<long>(
                ToMetricValue(queue.PeakPermitsInUse),
                new KeyValuePair<string, object?>(StateTag, StateTagValues.Peak)
            );
        }
    }

    private static IEnumerable<Measurement<double>> ObserveHostApplicationJobQueueWaitDuration()
    {
        foreach (var capacity in HostCapacitySnapshots())
            yield return new Measurement<double>(
                Math.Max(0d, capacity.ApplicationJobQueue.CapacityWaitDuration.TotalSeconds)
            );
    }

    private static IEnumerable<Measurement<long>> ObserveHostApplicationJobQueuePressureState()
    {
        foreach (var pressure in ApplicationJobQueuePressureSnapshots())
            yield return new Measurement<long>(
                1,
                new KeyValuePair<string, object?>(
                    StateTag,
                    pressure.State == ZLinkApplicationJobQueuePressureState.Paused
                        ? StateTagValues.Paused
                        : StateTagValues.Running
                )
            );
    }

    private static IEnumerable<
        Measurement<long>
    > ObserveHostApplicationJobQueuePressureTransitions()
    {
        foreach (var pressure in ApplicationJobQueuePressureSnapshots())
        {
            yield return new Measurement<long>(
                ToMetricValue(pressure.RunningTransitionCount),
                new KeyValuePair<string, object?>(StateTag, StateTagValues.Running)
            );
            yield return new Measurement<long>(
                ToMetricValue(pressure.PausedTransitionCount),
                new KeyValuePair<string, object?>(StateTag, StateTagValues.Paused)
            );
        }
    }

    private static IEnumerable<Measurement<double>> ObserveHostApplicationJobQueuePauseDuration()
    {
        foreach (var pressure in ApplicationJobQueuePressureSnapshots())
        {
            yield return new Measurement<double>(
                Math.Max(0d, pressure.CurrentPauseDuration.TotalSeconds),
                new KeyValuePair<string, object?>(StateTag, StateTagValues.Current)
            );
            yield return new Measurement<double>(
                Math.Max(0d, pressure.CumulativePauseDuration.TotalSeconds),
                new KeyValuePair<string, object?>(StateTag, StateTagValues.Cumulative)
            );
        }
    }

    private static IEnumerable<
        Measurement<long>
    > ObserveHostApplicationJobQueueFlowStateConfigFailures()
    {
        foreach (var pressure in ApplicationJobQueuePressureSnapshots())
            yield return new Measurement<long>(ToMetricValue(pressure.FlowStateConfigFailures));
    }

    private static IEnumerable<ZLinkApplicationJobQueuePressureMetrics> ApplicationJobQueuePressureSnapshots()
    {
        foreach (var provider in ApplicationJobQueuePressureProviders.Values)
        {
            ZLinkApplicationJobQueuePressureMetrics snapshot;
            try
            {
                snapshot = provider();
            }
            catch
            {
                continue;
            }
            yield return snapshot;
        }
    }

    private static IEnumerable<ZLinkHostCapacityStatus> HostCapacitySnapshots()
    {
        foreach (var provider in HostCapacityProviders.Values)
        {
            ZLinkHostCapacityStatus? snapshot;
            try
            {
                snapshot = provider();
            }
            catch
            {
                continue;
            }
            if (snapshot is { } capacity)
                yield return capacity;
        }
    }

    private static long ToMetricValue(ulong value) =>
        value > long.MaxValue ? long.MaxValue : (long)value;

    private sealed class ProviderRegistration(Action unregister) : IDisposable
    {
        private Action? _unregister = unregister;

        public void Dispose() => Interlocked.Exchange(ref _unregister, null)?.Invoke();
    }

    private static string NormalizeStreamCloseReason(ZlinkStreamCloseReason closeReason) =>
        closeReason switch
        {
            ZlinkStreamCloseReason.ClientClose => "client_close",
            ZlinkStreamCloseReason.IdleTimeout => "idle_timeout",
            ZlinkStreamCloseReason.HeartbeatTimeout => "heartbeat_timeout",
            ZlinkStreamCloseReason.ServerDrain => "server_shutdown",
            ZlinkStreamCloseReason.ProtocolError => "protocol_error",
            _ => "transport_error",
        };

    private static void RecordElapsed(Histogram<double> histogram, long startedTimestamp)
    {
        if (startedTimestamp == 0 || !histogram.Enabled)
            return;
        SafeRecord(histogram, Stopwatch.GetElapsedTime(startedTimestamp).TotalSeconds);
    }

    private static void RecordElapsed(
        Histogram<double> histogram,
        long startedTimestamp,
        string tagName,
        object? tagValue
    )
    {
        if (startedTimestamp == 0 || !histogram.Enabled)
            return;
        SafeRecord(
            histogram,
            Stopwatch.GetElapsedTime(startedTimestamp).TotalSeconds,
            tagName,
            tagValue
        );
    }

    private static void SafeAdd(Counter<long> counter, long value)
    {
        if (!counter.Enabled)
            return;
        try
        {
            counter.Add(value);
        }
        catch { }
    }

    private static void SafeAdd(Counter<long> counter, long value, in TagList tags)
    {
        if (!counter.Enabled)
            return;
        try
        {
            counter.Add(value, tags);
        }
        catch { }
    }

    private static void SafeAdd(Counter<long> counter, long value, string tagName, object? tagValue)
    {
        if (!counter.Enabled)
            return;
        try
        {
            counter.Add(value, new KeyValuePair<string, object?>(tagName, tagValue));
        }
        catch { }
    }

    private static void SafeAdd(UpDownCounter<long> counter, long value)
    {
        if (!counter.Enabled)
            return;
        try
        {
            counter.Add(value);
        }
        catch { }
    }

    private static void SafeAdd(
        UpDownCounter<long> counter,
        long value,
        string tagName,
        object? tagValue
    )
    {
        if (!counter.Enabled)
            return;
        try
        {
            counter.Add(value, new KeyValuePair<string, object?>(tagName, tagValue));
        }
        catch { }
    }

    private static void SafeAdd(UpDownCounter<long> counter, long value, in TagList tags)
    {
        if (!counter.Enabled)
            return;
        try
        {
            counter.Add(value, tags);
        }
        catch { }
    }

    private static void SafeAdd(
        Counter<long> counter,
        long value,
        string firstTagName,
        object? firstTagValue,
        string secondTagName,
        object? secondTagValue
    )
    {
        if (!counter.Enabled)
            return;
        try
        {
            counter.Add(
                value,
                new KeyValuePair<string, object?>(firstTagName, firstTagValue),
                new KeyValuePair<string, object?>(secondTagName, secondTagValue)
            );
        }
        catch { }
    }

    private static void SafeRecord(Histogram<double> histogram, double value)
    {
        if (!histogram.Enabled)
            return;
        try
        {
            histogram.Record(value);
        }
        catch { }
    }

    private static void SafeRecord(
        Histogram<double> histogram,
        double value,
        string tagName,
        object? tagValue
    )
    {
        if (!histogram.Enabled)
            return;
        try
        {
            histogram.Record(value, new KeyValuePair<string, object?>(tagName, tagValue));
        }
        catch { }
    }

    private static void SafeRecord(
        Histogram<double> histogram,
        double value,
        string firstTagName,
        object? firstTagValue,
        string secondTagName,
        object? secondTagValue
    )
    {
        if (!histogram.Enabled)
            return;
        try
        {
            histogram.Record(
                value,
                new KeyValuePair<string, object?>(firstTagName, firstTagValue),
                new KeyValuePair<string, object?>(secondTagName, secondTagValue)
            );
        }
        catch { }
    }

    private static void SafeRecord(Histogram<long> histogram, long value)
    {
        if (!histogram.Enabled)
            return;
        try
        {
            histogram.Record(value);
        }
        catch { }
    }

    private static void SafeRecord(Histogram<long> histogram, long value, in TagList tags)
    {
        if (!histogram.Enabled)
            return;
        try
        {
            histogram.Record(value, tags);
        }
        catch { }
    }

    private static void CompleteRelocation(
        ZLinkRelocationMetricOperation operation,
        ZLinkRelocationMetricOutcome outcome
    )
    {
        var outcomeValue = RelocationOutcome(outcome);
        var terminalTags = operation.TerminalTags(outcomeValue);
        SafeAdd(RelocationCompleted, 1, terminalTags);
        if (operation.StartedTimestamp != 0 && RelocationDuration.Enabled)
            try
            {
                RelocationDuration.Record(
                    Stopwatch.GetElapsedTime(operation.StartedTimestamp).TotalSeconds,
                    terminalTags
                );
            }
            catch { }
    }

    internal sealed class ZLinkRequestMetricOperation
    {
        private readonly string _meshName;
        private readonly string _surface;
        private long _startedTimestamp;
        private int _completed;

        internal ZLinkRequestMetricOperation(string meshName, string surface)
        {
            _meshName = meshName;
            _surface = surface;
        }

        internal void Start()
        {
            var tags = new TagList { { MeshNameTag, _meshName }, { SurfaceTag, _surface } };
            SafeAdd(MeshRequestsInflight, 1, tags);
            _startedTimestamp = MeshRequestDuration.Enabled ? Stopwatch.GetTimestamp() : 0;
        }

        internal void Complete(string outcome)
        {
            if (Interlocked.Exchange(ref _completed, 1) != 0)
                return;
            var tags = new TagList { { MeshNameTag, _meshName }, { SurfaceTag, _surface } };
            SafeAdd(MeshRequestsInflight, -1, tags);
            if (_startedTimestamp != 0 && MeshRequestDuration.Enabled)
            {
                tags.Add(OutcomeTag, outcome);
                try
                {
                    MeshRequestDuration.Record(
                        Stopwatch.GetElapsedTime(_startedTimestamp).TotalSeconds,
                        tags
                    );
                }
                catch { }
            }
            if (string.Equals(outcome, RequestTimedOut, StringComparison.Ordinal))
                SafeAdd(
                    MeshRequestTimeouts,
                    1,
                    new TagList { { MeshNameTag, _meshName }, { SurfaceTag, _surface } }
                );
        }
    }

    internal sealed class ZLinkHostMetricOperation
    {
        private int _completed;

        internal ZLinkHostMetricOperation(
            Histogram<double> histogram,
            string mode,
            bool isRelocation
        )
        {
            Histogram = histogram;
            Mode = mode;
            IsRelocation = isRelocation;
            StartedTimestamp = histogram.Enabled ? Stopwatch.GetTimestamp() : 0;
        }

        internal Histogram<double> Histogram { get; }
        internal string Mode { get; }
        internal bool IsRelocation { get; }
        internal long StartedTimestamp { get; }

        internal void Complete(ZLinkFrameworkTerminationOutcome outcome, string reason)
        {
            var failed = outcome != ZLinkFrameworkTerminationOutcome.Stopped;
            Complete(failed ? "force_stopped" : "stopped", reason, failed);
        }

        internal void Complete(ZLinkFrameworkRelocationOutcome outcome, string reason)
        {
            var failed = outcome != ZLinkFrameworkRelocationOutcome.Relocated;
            Complete(failed ? "blocked" : "relocated", reason, failed);
        }

        private void Complete(string outcome, string reason, bool failed)
        {
            if (Interlocked.Exchange(ref _completed, 1) != 0)
                return;
            CompleteHostOperation(this, outcome, reason, failed);
        }
    }

    internal sealed class ZLinkInstanceSpotMetricOperation
    {
        private readonly string _meshName;
        private readonly string _instanceSpotType;
        private long _startedTimestamp;
        private int _completed;

        internal ZLinkInstanceSpotMetricOperation(string meshName, string instanceSpotType)
        {
            _meshName = meshName;
            _instanceSpotType = instanceSpotType;
        }

        internal void Start()
        {
            _startedTimestamp = InstanceSpotActivationDuration.Enabled
                ? Stopwatch.GetTimestamp()
                : 0;
        }

        internal void Complete(string outcome)
        {
            if (Interlocked.Exchange(ref _completed, 1) != 0)
                return;
            var tags = new TagList
            {
                { MeshNameTag, _meshName },
                { InstanceSpotTypeTag, _instanceSpotType },
                { OutcomeTag, outcome },
            };
            SafeAdd(InstanceSpotActivations, 1, tags);
            if (_startedTimestamp != 0 && InstanceSpotActivationDuration.Enabled)
                try
                {
                    InstanceSpotActivationDuration.Record(
                        Stopwatch.GetElapsedTime(_startedTimestamp).TotalSeconds,
                        tags
                    );
                }
                catch { }
        }
    }

    private static string RelocationObjectKind(ZLinkRelocationMetricObjectKind objectKind) =>
        objectKind switch
        {
            ZLinkRelocationMetricObjectKind.Actor => "actor",
            ZLinkRelocationMetricObjectKind.UserSpot => NormalizedUserSpotKind,
            ZLinkRelocationMetricObjectKind.InstanceSpot => NormalizedInstanceSpotKind,
            _ => throw new ArgumentOutOfRangeException(nameof(objectKind)),
        };

    private static string RelocationPolicy(ZLinkRelocationMetricPolicy policy) =>
        policy switch
        {
            ZLinkRelocationMetricPolicy.Recreate => "recreate",
            ZLinkRelocationMetricPolicy.Snapshot => "snapshot",
            _ => throw new ArgumentOutOfRangeException(nameof(policy)),
        };

    private static string RelocationOutcome(ZLinkRelocationMetricOutcome outcome) =>
        outcome switch
        {
            ZLinkRelocationMetricOutcome.Completed => "completed",
            ZLinkRelocationMetricOutcome.Aborted => "aborted",
            ZLinkRelocationMetricOutcome.Failed => "failed",
            ZLinkRelocationMetricOutcome.Shutdown => "shutdown",
            _ => throw new ArgumentOutOfRangeException(nameof(outcome)),
        };

    internal sealed class ZLinkRelocationMetricOperation
    {
        internal static readonly ZLinkRelocationMetricOperation Disabled = new();

        private const int Created = 0;
        private const int Starting = 1;
        private const int Started = 2;
        private const int Completed = 3;

        private int _state;
        private long _startedTimestamp;
        private readonly ZLinkMessageFlowTracer? _flow;
        private readonly ZLinkFlowValue? _flowContext;
        private readonly string? _actorId;

        private ZLinkRelocationMetricOperation()
        {
            MeshName = string.Empty;
            ObjectKind = string.Empty;
            Policy = string.Empty;
        }

        internal ZLinkRelocationMetricOperation(string meshName, string objectKind, string policy)
            : this(meshName, objectKind, policy, null, null, null) { }

        internal ZLinkRelocationMetricOperation(
            string meshName,
            string objectKind,
            string policy,
            ZLinkMessageFlowTracer? flow,
            ZLinkFlowValue? flowContext,
            string? actorId
        )
        {
            MeshName = meshName;
            ObjectKind = objectKind;
            Policy = policy;
            _flow = flow;
            _flowContext = flowContext;
            _actorId = actorId;
        }

        private string MeshName { get; }
        private string ObjectKind { get; }
        private string Policy { get; }
        internal long StartedTimestamp => _startedTimestamp;

        internal TagList StartTags =>
            new()
            {
                { MeshNameTag, MeshName },
                { "object_kind", ObjectKind },
                { "policy", Policy },
            };

        internal TagList TerminalTags(string outcome) =>
            new()
            {
                { MeshNameTag, MeshName },
                { "object_kind", ObjectKind },
                { "policy", Policy },
                { OutcomeTag, outcome },
            };

        internal void CompleteSource(ZLinkSourceSettlement? settlement, bool sourceStopped = false)
        {
            Complete(
                settlement switch
                {
                    ZLinkSourceSettlement.TargetCommitted => ZLinkRelocationMetricOutcome.Completed,
                    ZLinkSourceSettlement.SourcePreserved => ZLinkRelocationMetricOutcome.Aborted,
                    ZLinkSourceSettlement.SourceLeaseExpired => ZLinkRelocationMetricOutcome.Failed,
                    _ => sourceStopped
                        ? ZLinkRelocationMetricOutcome.Shutdown
                        : ZLinkRelocationMetricOutcome.Failed,
                }
            );
        }

        internal void Complete(ZLinkRelocationMetricOutcome outcome)
        {
            if (ReferenceEquals(this, Disabled))
                return;
            var spinner = new SpinWait();
            while (Volatile.Read(ref _state) == Starting)
                spinner.SpinOnce();
            if (Interlocked.CompareExchange(ref _state, Completed, Started) != Started)
                return;
            CompleteRelocation(this, outcome);
            TraceTerminal(outcome);
        }

        private void TraceTerminal(ZLinkRelocationMetricOutcome outcome)
        {
            if (_flow is null || _flowContext is not { } flowContext)
                return;
            var result =
                outcome == ZLinkRelocationMetricOutcome.Shutdown ? ZLinkMessageFlowResult.Shutdown
                : outcome == ZLinkRelocationMetricOutcome.Completed
                    ? ZLinkMessageFlowResult.Succeeded
                : ZLinkMessageFlowResult.Failed;
            if (!_flow.Enabled(ZLinkMessageFlowOutcome.Completed, result))
                return;
            _flow.Trace(
                new ZLinkMessageFlowEvent(
                    ZLinkMessageFlowOutcome.Completed,
                    ZLinkDispatchErrorSurface.ActorRelocation,
                    ZLinkDispatchMessageKind.Control,
                    ActorId: _actorId,
                    MeshName: MeshName,
                    Result: result
                )
                {
                    FlowId = flowContext.FlowId,
                    FlowOrigin = flowContext.Origin,
                    Detail = $"source_relocation_{RelocationOutcome(outcome)}",
                }
            );
        }

        internal void RecordBytes(long byteCount)
        {
            if (byteCount < 0)
                throw new ArgumentOutOfRangeException(nameof(byteCount));
            if (Volatile.Read(ref _state) != Started || !RelocationBytes.Enabled)
                return;
            SafeRecord(RelocationBytes, byteCount, StartTags);
        }

        internal void Start()
        {
            if (
                ReferenceEquals(this, Disabled)
                || Interlocked.CompareExchange(ref _state, Starting, Created) != Created
            )
                return;
            _startedTimestamp = RelocationDuration.Enabled ? Stopwatch.GetTimestamp() : 0;
            SafeAdd(RelocationStarted, 1, StartTags);
            Volatile.Write(ref _state, Started);
        }
    }
}

internal enum ZLinkRelocationMetricObjectKind
{
    Actor,
    UserSpot,
    InstanceSpot,
}

internal enum ZLinkRelocationMetricPolicy
{
    Recreate,
    Snapshot,
}

internal enum ZLinkRelocationMetricOutcome
{
    Completed,
    Aborted,
    Failed,
    Shutdown,
}

internal sealed record ZLinkRuntimeMetricMeshSnapshot(
    string MeshName,
    string Source,
    long ConfiguredPeers,
    long ConnectedPeers,
    long ReadyPeers,
    IReadOnlyList<ZLinkRuntimeMetricChannel> Channels,
    ZLinkRuntimeMetricCapacity? ActorCapacity,
    ZLinkRuntimeMetricCapacity? SpotCapacity,
    IReadOnlyList<ZLinkRuntimeMetricSpotTypeCapacity> SpotTypeCapacities,
    ZLinkRuntimeMetricActivation Activation,
    IReadOnlyList<ZLinkRuntimeMetricInstanceSpot> InstanceSpots
);

internal sealed record ZLinkRuntimeMetricChannel(string ChannelName, long ReadyMembers);

internal sealed record ZLinkRuntimeMetricCapacity(long Active, long Reserved, long Limit);

internal sealed record ZLinkRuntimeMetricSpotTypeCapacity(
    string SpotKind,
    string StableType,
    long Active,
    long Reserved,
    long Limit
);

internal sealed record ZLinkRuntimeMetricActivation(long Active, long Limit);

internal sealed record ZLinkRuntimeMetricInstanceSpot(
    string InstanceSpotType,
    ulong PendingMessages,
    ulong PendingBytes
);

internal enum ZLinkInstanceSpotTakeoverOutcome
{
    Claimed,
    Lost,
    Failed,
}
