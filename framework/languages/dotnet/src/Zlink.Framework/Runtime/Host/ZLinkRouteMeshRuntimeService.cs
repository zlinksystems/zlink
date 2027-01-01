using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;
using TopologyPeers = Zlink.Framework.Runtime.Service.ZLinkManagedMeshNode.TopologyPeers;

namespace Zlink.Framework.Runtime.Host;

/// <summary>
/// Publishes RouteMesh status from the registered MeshNodes and host state.
/// The topology monitor wakes the publisher without putting observers on the
/// dispatch path.
/// </summary>
internal sealed class ZLinkRouteMeshRuntimeService
    : IZLinkRouteMeshRuntime,
        IAsyncDisposable,
        IDisposable
{
    // The public RouteMesh stream projects topology changes, not per-message
    // operations. RawMeshMonitor is FIFO, so subscribing to data-plane events
    // can otherwise leave a peer transition behind unrelated message traffic.
    internal const MeshMonitorEventMask TopologyMonitorEvents =
        MeshMonitorEventMask.StateChanged
        | MeshMonitorEventMask.PeerConnecting
        | MeshMonitorEventMask.PeerAdmitted
        | MeshMonitorEventMask.PeerDraining
        | MeshMonitorEventMask.PeerClosed
        | MeshMonitorEventMask.PeerRejected
        | MeshMonitorEventMask.ChannelChanged
        | MeshMonitorEventMask.ProtocolError
        | MeshMonitorEventMask.ClaimRevoked
        | MeshMonitorEventMask.PeerNotRequired;

    private readonly ZLinkFrameworkRuntime _runtime;
    private readonly ZLinkFrameworkHostLifecycleState _hostLifecycle;
    private readonly ZLinkLocationStoreHealth? _storeHealth;
    private readonly IZLinkLocationDescriptorQuery? _locationQuery;
    private readonly ZLinkStateLane _lane = new();
    private readonly Dictionary<ZLinkMeshName, MonitorHub> _monitorHubs = [];
    private IDisposable? _metricRegistration;
    private bool _stopped;

    internal ZLinkRouteMeshRuntimeService(
        ZLinkFrameworkRuntime runtime,
        ZLinkFrameworkHostLifecycleState hostLifecycle,
        ZLinkLocationStoreHealth? storeHealth,
        IZLinkLocationDescriptorQuery? locationQuery
    )
    {
        _runtime = runtime;
        _hostLifecycle = hostLifecycle;
        _storeHealth = storeHealth;
        _locationQuery = locationQuery;
        _hostLifecycle.Changed += OnHostStateChanged;
    }

    public ZLinkRouteMeshStatus GetStatus(string meshName)
    {
        return GetOrCreateHub(meshName).GetStatus();
    }

    private static ZLinkTopologyReason? PlacementUnavailableReason(
        bool available,
        ZLinkFrameworkRuntimeState hostState,
        bool locationUnavailable
    ) =>
        available ? null
        : IsDraining(hostState) ? ZLinkTopologyReason.Draining
        : hostState != ZLinkFrameworkRuntimeState.Serving ? ZLinkTopologyReason.RuntimeNotReady
        : locationUnavailable ? ZLinkTopologyReason.LocationUnavailable
        : ZLinkTopologyReason.CapacityExceeded;

    internal static bool HasRemainingCapacity(ZLinkPopulationCapacity capacity) =>
        HasRemainingCapacity(capacity.Active, capacity.Reserved, capacity.Limit);

    internal static bool HasRemainingCapacity(ZLinkActivationConcurrency concurrency) =>
        HasRemainingCapacity(concurrency.Active, 0, concurrency.Limit);

    private static bool HasRemainingCapacity(int active, int reserved, int limit) =>
        limit == 0 || (long)active + reserved < limit;

    internal void Start()
    {
        foreach (var meshName in _runtime.Registration.SpotNodes.Keys)
        {
            var nodeRuntime = _runtime.GetMeshNodeRuntime(meshName);
            GetOrCreateHub(meshName).Start(nodeRuntime);
        }
        _metricRegistration ??= ZLinkRuntimeMetrics.RegisterMeshSnapshots(BuildMetricSnapshots);
    }

    internal async Task StopAsync()
    {
        var hubs = await _lane.RunAsync(StopOnLane).ConfigureAwait(false);
        if (hubs is null)
            return;
        _hostLifecycle.Changed -= OnHostStateChanged;
        Interlocked.Exchange(ref _metricRegistration, null)?.Dispose();
        foreach (var hub in hubs)
            await hub.StopAsync().ConfigureAwait(false);
    }

    private MonitorHub[]? StopOnLane()
    {
        if (_stopped)
            return null;
        _stopped = true;
        return [.. _monitorHubs.Values];
    }

    public ValueTask DisposeAsync() => new(StopAsync());

    public void Dispose() => Task.Run(() => DisposeAsync().AsTask()).GetAwaiter().GetResult();

    private IReadOnlyList<ZLinkRuntimeMetricMeshSnapshot> BuildMetricSnapshots() =>
        _runtime
            .Registration.SpotNodes.Keys.Select(meshName =>
            {
                var nodeRuntime = _runtime.GetMeshNodeRuntime(meshName);
                var topology = nodeRuntime.Node.RequestOperations.ReadTopology(
                    static (memberships, _, _, peers) => ReadMetricTopology(memberships, peers),
                    nodeRuntime.Registration.ChannelMemberships
                );
                var source = DescriptorSources(nodeRuntime).FirstOrDefault() ?? "manual";
                var capacity = _runtime.ConfirmedCapacity(
                    new(meshName, nodeRuntime.Node.RoutingId),
                    BuildPopulationCapacity(nodeRuntime.Registration)
                );
                return new ZLinkRuntimeMetricMeshSnapshot(
                    meshName,
                    source,
                    topology.Count,
                    topology.Connected,
                    topology.Ready,
                    topology.Channels,
                    capacity is null
                        ? null
                        : new ZLinkRuntimeMetricCapacity(
                            capacity.Actors.Active,
                            capacity.Actors.Reserved,
                            capacity.Actors.Limit
                        ),
                    capacity is null
                        ? null
                        : new ZLinkRuntimeMetricCapacity(
                            capacity.Spots.Active,
                            capacity.Spots.Reserved,
                            capacity.Spots.Limit
                        ),
                    capacity
                        ?.SpotTypes.Select(static entry => new ZLinkRuntimeMetricSpotTypeCapacity(
                            entry.ObjectKind == ZLinkPlacementObjectKind.InstanceSpot
                                ? "instance"
                                : "user",
                            entry.StableType,
                            entry.Active,
                            entry.Reserved,
                            entry.Limit
                        ))
                        .ToArray()
                        ?? [],
                    new ZLinkRuntimeMetricActivation(
                        nodeRuntime.ActivationAdmission.Active,
                        nodeRuntime.ActivationAdmission.Limit
                    ),
                    nodeRuntime
                        .GetInstanceSpotMonitoringSnapshots()
                        .Select(static entry => new ZLinkRuntimeMetricInstanceSpot(
                            entry.InstanceSpotType,
                            entry.PendingMessageCount,
                            entry.PendingByteCount
                        ))
                        .ToArray()
                );
            })
            .ToArray();

    private MonitorHub GetOrCreateHub(string meshName)
    {
        if (_lane.IsOnLane)
            return GetOrCreateHubOnLane(meshName);
        return AwaitStateLane(
            _lane.RunAsync(
                static args => args.Owner.GetOrCreateHubOnLane(args.MeshName),
                (Owner: this, MeshName: meshName)
            )
        );
    }

    private MonitorHub GetOrCreateHubOnLane(string meshName)
    {
        var meshKey = ZLinkMeshName.FromBoundary(meshName, nameof(meshName));
        if (_monitorHubs.TryGetValue(meshKey, out var hub))
            return hub;
        if (!_runtime.Registration.SpotNodes.ContainsKey(meshName))
            throw new ZLinkConfigurationException($"RouteMesh '{meshName}' is not registered.");
        hub = new MonitorHub(this, meshKey);
        _monitorHubs.Add(meshKey, hub);
        if (_runtime.MonitoringMeshNodeRuntime(meshName) is { } nodeRuntime)
            hub.Start(nodeRuntime);
        return hub;
    }

    public async IAsyncEnumerable<ZLinkObservedStatus<ZLinkRouteMeshStatus>> ObserveAsync(
        string meshName,
        [EnumeratorCancellation] CancellationToken cancellationToken = default
    )
    {
        var (hub, observer) = SubscribeMonitor(meshName);
        try
        {
            await foreach (
                var status in observer.ReadAllAsync(cancellationToken).ConfigureAwait(false)
            )
                yield return status;
        }
        finally
        {
            UnsubscribeMonitor(meshName, hub, observer);
        }
    }

    private (MonitorHub Hub, ZLinkObservationQueue<ZLinkRouteMeshStatus> Observer) SubscribeMonitor(
        string meshName
    )
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                var hub = GetOrCreateHub(meshName);
                return (hub, hub.Subscribe());
            })
        );
    }

    private void OnHostStateChanged(ZLinkFrameworkRuntimeState state)
    {
        var hubs = AwaitStateLane(_lane.RunAsync(() => _monitorHubs.Values.ToArray()));
        foreach (var hub in hubs)
            hub.PublishHostStateChanged(state);
    }

    private static ZLinkTopologyState ApplyHostState(
        ZLinkTopologyState topologyState,
        ZLinkFrameworkRuntimeState hostState
    ) =>
        hostState switch
        {
            ZLinkFrameworkRuntimeState.Serving => topologyState,
            ZLinkFrameworkRuntimeState.Preparing => ZLinkTopologyState.Starting,
            ZLinkFrameworkRuntimeState.Relocating
            or ZLinkFrameworkRuntimeState.Relocated
            or ZLinkFrameworkRuntimeState.Draining => ZLinkTopologyState.Stopping,
            ZLinkFrameworkRuntimeState.Stopped => ZLinkTopologyState.Stopped,
            ZLinkFrameworkRuntimeState.Error => ZLinkTopologyState.Failed,
            _ => topologyState,
        };

    private void UnsubscribeMonitor(
        string meshName,
        MonitorHub hub,
        ZLinkObservationQueue<ZLinkRouteMeshStatus> observer
    )
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                _ = meshName;
                hub.Unsubscribe(observer);
            })
        );
    }

    private static bool UpdatesStatus(MeshMonitorEventKind kind) =>
        kind
            is MeshMonitorEventKind.StateChanged
                or MeshMonitorEventKind.ChannelChanged
                or MeshMonitorEventKind.ClaimRevoked
                or MeshMonitorEventKind.PeerConnecting
                or MeshMonitorEventKind.PeerAdmitted
                or MeshMonitorEventKind.PeerDraining
                or MeshMonitorEventKind.PeerClosed
                or MeshMonitorEventKind.PeerNotRequired
                or MeshMonitorEventKind.PeerRejected
                or MeshMonitorEventKind.ProtocolError;

    private static IReadOnlyList<string> DescriptorSources(ZLinkSpotNodeRuntime nodeRuntime)
    {
        var manual = nodeRuntime.Registration.Router?.ManualConnections.Count > 0;
        var locationStore =
            nodeRuntime.Registration.Router?.AcquisitionMode
            == ZLinkPeerAcquisitionMode.AutoConnect;
        return DescriptorSourceLabel(manual, locationStore) is { } source ? [source] : [];
    }

    internal static string? DescriptorSourceLabel(bool manual, bool locationStore) =>
        manual && locationStore ? "manual_and_location_store"
        : manual ? "manual"
        : locationStore ? "location_store"
        : null;

    internal static ZLinkPlacementCapacity BuildPopulationCapacity(
        ZLinkSpotNodeRegistration registration
    )
    {
        var spotTypes = registration
            .SpotRelocations.Select(static entry => new ZLinkSpotTypeCapacity(
                ZLinkPlacementObjectKind.UserSpot,
                entry.Key,
                Active: 0,
                Reserved: 0,
                entry.Value.Placement.MaxActiveObjects ?? 0
            ))
            .Concat(
                registration.InstanceSpotRelocations.Select(
                    static entry => new ZLinkSpotTypeCapacity(
                        ZLinkPlacementObjectKind.InstanceSpot,
                        entry.Key,
                        Active: 0,
                        Reserved: 0,
                        entry.Value.Placement.MaxActiveObjects ?? 0
                    )
                )
            )
            .OrderBy(static entry => entry.ObjectKind)
            .ThenBy(static entry => entry.StableType, StringComparer.Ordinal)
            .ToArray();
        return new ZLinkPlacementCapacity(
            new ZLinkPopulationCapacity(0, 0, registration.ActorLimit),
            new ZLinkPopulationCapacity(0, 0, registration.SpotLimit),
            spotTypes
        );
    }

    private static bool IsDraining(ZLinkFrameworkRuntimeState? state) =>
        state
            is ZLinkFrameworkRuntimeState.Relocating
                or ZLinkFrameworkRuntimeState.Relocated
                or ZLinkFrameworkRuntimeState.Draining;

    private static ZLinkPeerState PhysicalPeerState(
        ZLinkManagedMeshNode.TopologyPeer peer,
        ImmutableDictionary<RoutingId, ZLinkMeshNodeDescriptor> descriptors
    )
    {
        var descriptor = descriptors.GetValueOrDefault(peer.Rid);
        var announced =
            peer.LifecycleGeneration == 0
            || peer.LifecycleGeneration == descriptor?.LifecycleGeneration
                ? descriptor?.State
                : null;
        return MapPeerState(peer.State, announced, peer.HostState);
    }

    private static ZLinkPeerState MapPeerState(
        MeshPeerState? state,
        ZLinkFrameworkRuntimeState? host,
        ZLinkFrameworkRuntimeState? admission = null
    )
    {
        if (state == MeshPeerState.NotRequired)
            return ZLinkPeerState.NotRequired;
        if (IsDraining(host) || IsDraining(admission))
            return ZLinkPeerState.Draining;
        return state switch
        {
            MeshPeerState.Configured or MeshPeerState.Connecting => ZLinkPeerState.Connecting,
            MeshPeerState.Admitted => ZLinkPeerState.Ready,
            MeshPeerState.Draining => ZLinkPeerState.Draining,
            _ => ZLinkPeerState.NotConnected,
        };
    }

    private static (
        int Count,
        int Connected,
        int Ready,
        ZLinkRuntimeMetricChannel[] Channels
    ) ReadMetricTopology(List<ZLinkMeshChannelMembership> memberships, TopologyPeers peers)
    {
        var count = 0;
        var connected = 0;
        var ready = 0;
        foreach (var peer in peers)
        {
            count++;
            if (
                peer.State
                is MeshPeerState.Connecting
                    or MeshPeerState.Admitted
                    or MeshPeerState.Draining
            )
                connected++;
            if (peer.State == MeshPeerState.Admitted)
                ready++;
        }
        var channels = ChannelReadyCounts(memberships, peers)
            .Select(static channel => new ZLinkRuntimeMetricChannel(
                channel.Name,
                channel.ReadyMembers
            ))
            .ToArray();
        return (count, connected, ready, channels);
    }

    private static IEnumerable<(string Name, int ReadyMembers)> ChannelReadyCounts(
        List<ZLinkMeshChannelMembership> memberships,
        TopologyPeers peers
    )
    {
        foreach (
            var name in ChannelNames(memberships, peers)
                .Distinct(StringComparer.Ordinal)
                .Order(StringComparer.Ordinal)
        )
            yield return (name, ReadChannel(name, memberships, peers).ReadyMembers);
    }

    private static IEnumerable<string> ChannelNames(
        List<ZLinkMeshChannelMembership> memberships,
        TopologyPeers peers
    )
    {
        foreach (var membership in memberships)
            yield return membership.ChannelName;
        foreach (var peer in peers)
            if (peer.Channels is { } channels)
                foreach (var name in channels.Keys)
                    yield return name;
    }

    private static (bool Present, int ReadyMembers) ReadChannel(
        string name,
        List<ZLinkMeshChannelMembership> memberships,
        TopologyPeers peers
    )
    {
        var present = false;
        foreach (var membership in memberships)
            if (string.Equals(name, membership.ChannelName, StringComparison.Ordinal))
            {
                present = true;
                break;
            }

        // Local membership is advertised to other nodes and does not contribute a target.
        var ready = 0;
        foreach (var peer in peers)
            if (peer.Channels is { } channels && channels.TryGetValue(name, out var weight))
            {
                present = true;
                if (peer.State == MeshPeerState.Admitted && weight > 0)
                    ready++;
            }
        return (present, ready);
    }

    private static bool SameChannels(
        IReadOnlyList<ZLinkChannelStatus> previous,
        List<ZLinkMeshChannelMembership> memberships,
        TopologyPeers peers,
        bool isReady
    )
    {
        for (var index = 0; index < previous.Count; index++)
        {
            var channel = previous[index];
            var (present, ready) = ReadChannel(channel.ChannelName, memberships, peers);
            if (
                !present
                || channel.ReadyTargetCount != ready
                || channel.IsReady != (isReady && ready > 0)
            )
                return false;
        }
        foreach (var membership in memberships)
        {
            var found = false;
            for (var index = 0; index < previous.Count; index++)
                if (
                    string.Equals(
                        previous[index].ChannelName,
                        membership.ChannelName,
                        StringComparison.Ordinal
                    )
                )
                {
                    found = true;
                    break;
                }
            if (!found)
                return false;
        }
        foreach (var peer in peers)
        {
            if (peer.Channels is not { } channels)
                continue;
            var knownChannels = 0;
            for (var index = 0; index < previous.Count; index++)
                if (channels.ContainsKey(previous[index].ChannelName))
                    knownChannels++;
            if (knownChannels != channels.Count)
                return false;
        }
        return true;
    }

    private static ZLinkTopologyState MapTopologyState(MeshNodeState state) =>
        state switch
        {
            MeshNodeState.Created => ZLinkTopologyState.Starting,
            MeshNodeState.Started or MeshNodeState.PartialReady or MeshNodeState.Ready =>
                ZLinkTopologyState.Ready,
            MeshNodeState.Draining => ZLinkTopologyState.Stopping,
            MeshNodeState.Stopped => ZLinkTopologyState.Stopped,
            _ => ZLinkTopologyState.Failed,
        };

    private static ZLinkTopologyReason? MapPeerReason(ZLinkPeerState state) =>
        state switch
        {
            ZLinkPeerState.Ready => null,
            ZLinkPeerState.NotRequired => null,
            ZLinkPeerState.Draining => ZLinkTopologyReason.Draining,
            ZLinkPeerState.Connecting or ZLinkPeerState.NotConnected =>
                ZLinkTopologyReason.NoReadyPeer,
            _ => ZLinkTopologyReason.InternalFailure,
        };

    /// <summary>
    /// Owns the managed topology monitor for one MeshNode and fans events out
    /// without putting observer backpressure on the receive loop.
    /// </summary>
    private sealed class MonitorHub
    {
        private readonly ZLinkRouteMeshRuntimeService _owner;
        private readonly ZLinkMeshName _meshName;
        private ZLinkSpotNodeRuntime? _nodeRuntime;
        private readonly CancellationTokenSource _stop = new();
        private readonly ZLinkStateLane _lane = new();
        private Task? _pump;
        private readonly List<ZLinkObservationQueue<ZLinkRouteMeshStatus>> _observers = [];
        private ImmutableDictionary<RoutingId, ZLinkMeshNodeDescriptor> _descriptors =
            ImmutableDictionary<RoutingId, ZLinkMeshNodeDescriptor>.Empty;
        private ZLinkRouteMeshStatus? _lastStatus;

        public MonitorHub(ZLinkRouteMeshRuntimeService owner, ZLinkMeshName meshName)
        {
            _owner = owner;
            _meshName = meshName;
        }

        public void Start(ZLinkSpotNodeRuntime nodeRuntime)
        {
            AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    if (_pump is not null)
                        return;
                    _nodeRuntime = nodeRuntime;
                    var monitor = nodeRuntime.Node.OpenMeshMonitor(TopologyMonitorEvents);
                    if (_owner._storeHealth is not null)
                        _owner._storeHealth.Changed += PublishCurrentStatus;
                    _pump = StartPump(monitor, nodeRuntime.Node.RoutingId, _stop.Token);
                })
            );
        }

        private Task StartPump(
            IMeshNodeMonitor monitor,
            RoutingId sourceRid,
            CancellationToken cancellationToken
        )
        {
            if (ExecutionContext.IsFlowSuppressed())
                return Task.Run(() => PumpAsync(monitor, sourceRid, cancellationToken));
            using (ExecutionContext.SuppressFlow())
                return Task.Run(() => PumpAsync(monitor, sourceRid, cancellationToken));
        }

        public ZLinkRouteMeshStatus GetStatus() =>
            AwaitStateLane(_lane.RunAsync(static hub => hub.PublishCurrentStatusOnLane(), this));

        public ZLinkObservationQueue<ZLinkRouteMeshStatus> Subscribe()
        {
            return AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    var status = PublishCurrentStatusOnLane();
                    var observer = new ZLinkObservationQueue<ZLinkRouteMeshStatus>(
                        status,
                        status.State.IsTerminal(),
                        static status => status.MeshName,
                        eventName: "route_mesh"
                    );
                    _observers.Add(observer);
                    return observer;
                })
            );
        }

        public void Unsubscribe(ZLinkObservationQueue<ZLinkRouteMeshStatus> observer)
        {
            AwaitStateLane(_lane.RunAsync(() => _observers.Remove(observer)));
            observer.Complete();
        }

        public async Task StopAsync()
        {
            if (_owner._storeHealth is not null)
                _owner._storeHealth.Changed -= PublishCurrentStatus;
            var stopped = await _lane
                .RunAsync(() =>
                {
                    _stop.Cancel();
                    PublishCurrentStatusOnLane();
                    _observers.Clear();
                    return _pump;
                })
                .ConfigureAwait(false);
            if (stopped is not null)
                await stopped.ConfigureAwait(false);
            _stop.Dispose();
        }

        public void PublishHostStateChanged(ZLinkFrameworkRuntimeState state)
        {
            _ = state;
            PublishCurrentStatus();
        }

        private async Task PumpAsync(
            IMeshNodeMonitor monitor,
            RoutingId sourceRid,
            CancellationToken cancellationToken
        )
        {
            var projectionPending = false;
            Task<bool>? monitorReady = null;
            Task? descriptorDue = null;
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    try
                    {
                        if (projectionPending)
                        {
                            PublishCurrentStatus();
                            projectionPending = false;
                        }

                        if (_owner._locationQuery is not null && descriptorDue is null)
                        {
                            var registration = _owner._runtime.Registration;
                            descriptorDue = await _owner
                                ._locationQuery.ObservationChangedAsync(
                                    _meshName.Value,
                                    cancellationToken
                                )
                                .ConfigureAwait(false);
                            descriptorDue ??= Task.Delay(
                                registration.Locations.Options.PollingInterval,
                                registration.TimeProvider,
                                cancellationToken
                            );
                            await PublishDescriptorChangesAsync(sourceRid, cancellationToken)
                                .ConfigureAwait(false);
                        }
                        while (monitor.Recv(RecvFlags.DontWait) is { } monitorEvent)
                            if (UpdatesStatus(monitorEvent.Kind))
                                PublishCurrentStatus();
                    }
                    catch (OperationCanceledException)
                        when (cancellationToken.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception error)
                    {
                        // Retain the observers and retry a full current status.
                        // If a wake event was already removed from the FIFO, the
                        // retry preserves its convergence signal.
                        projectionPending = true;
                        ZLinkFrameworkDebugLog.TaskFailure("route-mesh-monitor-pump", error);
                    }
                    monitorReady ??= monitor.WaitAsync(cancellationToken).AsTask();
                    if (descriptorDue is null)
                        await monitorReady.ConfigureAwait(false);
                    else
                        await Task.WhenAny(monitorReady, descriptorDue).ConfigureAwait(false);
                    if (monitorReady.IsCompleted)
                    {
                        if (!await monitorReady.ConfigureAwait(false))
                            return;
                        monitorReady = null;
                    }
                    if (descriptorDue?.IsCompleted == true)
                    {
                        await descriptorDue.ConfigureAwait(false);
                        descriptorDue = null;
                    }
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
            finally
            {
                monitor.Dispose();
            }
        }

        private async ValueTask PublishDescriptorChangesAsync(
            RoutingId sourceRid,
            CancellationToken cancellationToken
        )
        {
            ZLinkLocationPage<ZLinkMeshNodeDescriptor> current;
            try
            {
                current = await _owner
                    ._locationQuery!.ListMeshNodeDescriptorsAsync(
                        _meshName.Value,
                        default,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch
            {
                // Location health owns store-failure reporting. Monitoring
                // remains subscribed and retries at the next polling interval.
                return;
            }
            if (await _lane.RunAsync(() => _descriptors.Count == 0).ConfigureAwait(false))
            {
                await _lane
                    .RunAsync(() =>
                    {
                        _descriptors = _descriptors.SetItems(
                            current.Items.Select(static descriptor =>
                                KeyValuePair.Create(descriptor.Rid, descriptor)
                            )
                        );
                    })
                    .ConfigureAwait(false);
                PublishCurrentStatus();
                return;
            }

            foreach (var descriptor in current.Items)
            {
                var previous = await _lane
                    .RunAsync(() =>
                    {
                        _descriptors.TryGetValue(descriptor.Rid, out var value);
                        return value;
                    })
                    .ConfigureAwait(false);
                if (previous is null)
                {
                    await _lane
                        .RunAsync(() =>
                            _descriptors = _descriptors.SetItem(descriptor.Rid, descriptor)
                        )
                        .ConfigureAwait(false);
                    if (descriptor.Rid != sourceRid)
                        PublishCurrentStatus();
                    continue;
                }
                var capacityChanged =
                    !SameCapacity(previous.Capacity, descriptor.Capacity)
                    || previous.ActivationConcurrency != descriptor.ActivationConcurrency;
                var placementChanged =
                    capacityChanged
                    || previous.PlacementWeight != descriptor.PlacementWeight
                    || previous.ObjectRole != descriptor.ObjectRole;
                await _lane
                    .RunAsync(() => _descriptors = _descriptors.SetItem(descriptor.Rid, descriptor))
                    .ConfigureAwait(false);
                var channelsChanged =
                    previous.ChannelWeights.Count != descriptor.ChannelWeights.Count
                    || !previous.ChannelWeights.All(pair =>
                        descriptor.ChannelWeights.TryGetValue(pair.Key, out var weight)
                        && weight == pair.Value
                    );
                if (
                    previous.ObjectRole != descriptor.ObjectRole
                    || descriptor.Rid != sourceRid
                        && (
                            previous.State != descriptor.State
                            || previous.LifecycleGeneration != descriptor.LifecycleGeneration
                        )
                    || placementChanged && descriptor.Rid == sourceRid
                    || channelsChanged
                )
                    PublishCurrentStatus();
            }
            var currentIds = current.Items.Select(static descriptor => descriptor.Rid).ToHashSet();
            var removedDescriptors = await _lane
                .RunAsync(() =>
                {
                    var removed = _descriptors
                        .Keys.Where(rid => !currentIds.Contains(rid))
                        .ToArray();
                    _descriptors = _descriptors.RemoveRange(removed);
                    return removed;
                })
                .ConfigureAwait(false);
            if (removedDescriptors.Any(removed => removed != sourceRid))
                PublishCurrentStatus();
        }

        private static bool SameCapacity(
            ZLinkPlacementCapacity left,
            ZLinkPlacementCapacity right
        ) =>
            left.Actors == right.Actors
            && left.Spots == right.Spots
            && left.SpotTypes.SequenceEqual(right.SpotTypes);

        private void PublishCurrentStatus()
        {
            _ = _lane.IsOnLane ? PublishCurrentStatusOnLane() : GetStatus();
        }

        private ZLinkRouteMeshStatus PublishCurrentStatusOnLane()
        {
            if (_lastStatus is { } terminal && terminal.State.IsTerminal())
                return terminal;

            var status = ReadStatus();
            if (status is null)
                return _lastStatus!;

            _lastStatus = status;
            foreach (var observer in _observers)
                observer.Publish(status, status.State.IsTerminal());
            return status;
        }

        private readonly record struct StatusInputs(
            string MeshName,
            ZLinkRouteMeshStatus? Previous,
            ImmutableDictionary<RoutingId, ZLinkMeshNodeDescriptor> Descriptors,
            ZLinkFrameworkRuntimeState Host,
            bool Stopping,
            List<ZLinkMeshChannelMembership> Memberships
        )
        {
            public ZLinkMeshNodeObjectRole? LocalRole { get; init; }
            public int PlacementWeight { get; init; }
            public int ActorLimit { get; init; }
            public int SpotLimit { get; init; }
            public bool LocationUnavailable { get; init; }
            public int ActiveActors { get; init; }
            public int ActiveSpots { get; init; }
            public int ActiveActivations { get; init; }
            public int ActivationLimit { get; init; }
        }

        private ZLinkRouteMeshStatus? ReadStatus()
        {
            var meshName = _meshName.Value;
            var nodeRuntime = _nodeRuntime;
            var registration =
                nodeRuntime?.Registration ?? _owner._runtime.Registration.SpotNodes[meshName];
            // Channel names and roles are fixed at registration. Copy the live
            // placement values before entering the node lane.
            var inputs = new StatusInputs(
                meshName,
                _lastStatus,
                _descriptors,
                _owner._hostLifecycle.State,
                _stop.IsCancellationRequested,
                registration.ChannelMemberships
            );
            // Start assigns the node once. Until then any previous status has
            // only host state and the configured channel names.
            if (inputs.Stopping || nodeRuntime is null)
                return ProjectStatus(inputs, MeshNodeState.Created, default, default);

            inputs = inputs with
            {
                LocalRole = registration.ObjectRole,
                PlacementWeight = registration.PlacementWeight,
                ActorLimit = registration.ActorLimit,
                SpotLimit = registration.SpotLimit,
                LocationUnavailable = _owner._storeHealth?.GetSnapshot() is { Healthy: false },
                ActiveActors = _owner._runtime.GetActiveActorCount(meshName),
                ActiveSpots = nodeRuntime.ActiveSpotCount,
                ActiveActivations = nodeRuntime.ActivationAdmission.Active,
                ActivationLimit = nodeRuntime.ActivationAdmission.Limit,
            };
            return nodeRuntime.Node.RequestOperations.ReadTopology(
                static (values, state, rid, peers) => ProjectStatus(values, state, rid, peers),
                inputs
            );
        }

        private static ZLinkRouteMeshStatus? ProjectStatus(
            StatusInputs inputs,
            MeshNodeState nodeState,
            RoutingId rid,
            TopologyPeers physical
        )
        {
            var previous = inputs.Previous;
            var state = inputs.Stopping
                ? ZLinkTopologyState.Stopped
                : ApplyHostState(MapTopologyState(nodeState), inputs.Host);
            var peers = previous?.Peers;
            var channels = previous?.Channels ?? [];
            var samePeers = peers is not null;
            var sameChannels = previous is not null;
            var readyCount = previous?.ReadyPeerCount ?? 0;
            var activeActors = previous?.Placement.ActiveActorCount ?? 0;
            var activeSpots = previous?.Placement.ActiveSpotCount ?? 0;
            var placementAvailable = false;
            ZLinkTopologyReason? placementReason = ZLinkTopologyReason.RuntimeNotReady;
            var isReady = false;
            var peerCount = 0;
            var localHasServerChannel = false;
            if (inputs.LocalRole is { } localRole)
            {
                localHasServerChannel = inputs.Memberships.Exists(static membership =>
                    membership.IsServer
                );
                (peerCount, readyCount, var requiredPeerUnavailable) = ReadPeers(
                    physical,
                    inputs.Descriptors,
                    rid,
                    localRole,
                    localHasServerChannel
                );
                var localReady =
                    state == ZLinkTopologyState.Ready
                    && inputs.Host == ZLinkFrameworkRuntimeState.Serving;
                if (
                    state == ZLinkTopologyState.Ready
                    && (inputs.LocationUnavailable || requiredPeerUnavailable)
                )
                    state = ZLinkTopologyState.Degraded;
                isReady =
                    state == ZLinkTopologyState.Ready
                    && inputs.Host == ZLinkFrameworkRuntimeState.Serving;

                activeActors = inputs.ActiveActors;
                activeSpots = inputs.ActiveSpots;
                var capacity = inputs.Descriptors.GetValueOrDefault(rid)?.Capacity;
                placementAvailable =
                    localReady
                    && !inputs.LocationUnavailable
                    && localRole == ZLinkMeshNodeObjectRole.Server
                    && inputs.PlacementWeight > 0
                    && (
                        HasRemainingCapacity(
                            activeActors,
                            capacity?.Actors.Reserved ?? 0,
                            capacity?.Actors.Limit ?? inputs.ActorLimit
                        )
                        || HasRemainingCapacity(
                            activeSpots,
                            capacity?.Spots.Reserved ?? 0,
                            capacity?.Spots.Limit ?? inputs.SpotLimit
                        )
                    )
                    && HasRemainingCapacity(inputs.ActiveActivations, 0, inputs.ActivationLimit);
                placementReason = PlacementUnavailableReason(
                    placementAvailable,
                    inputs.Host,
                    inputs.LocationUnavailable
                );

                samePeers =
                    peers is not null
                    && peers.Count == peerCount
                    && SamePeers(
                        peers,
                        physical,
                        inputs.Descriptors,
                        rid,
                        localRole,
                        localHasServerChannel
                    );
                sameChannels =
                    previous is not null
                    && SameChannels(channels, inputs.Memberships, physical, isReady);
            }
            else if (inputs.Stopping && previous is not null)
                sameChannels = !channels.Any(static channel => channel.IsReady);

            if (
                previous is not null
                && previous.State == state
                && previous.IsReady == isReady
                && previous.ReadyPeerCount == readyCount
                && samePeers
                && sameChannels
                && previous.Placement.IsAvailable == placementAvailable
                && previous.Placement.ActiveActorCount == activeActors
                && previous.Placement.ActiveSpotCount == activeSpots
                && previous.Placement.UnavailableReason == placementReason
            )
                return null;

            if (inputs.LocalRole is { } currentRole)
            {
                if (!samePeers)
                {
                    ZLinkPeerStatus[] changed =
                        peerCount == 0 ? [] : new ZLinkPeerStatus[peerCount];
                    ReadPeers(
                        physical,
                        inputs.Descriptors,
                        rid,
                        currentRole,
                        localHasServerChannel,
                        changed
                    );
                    Array.Sort(
                        changed,
                        static (left, right) =>
                            ZLinkRoutingIdOrder.Instance.Compare(left.NodeRid, right.NodeRid)
                    );
                    peers = Array.AsReadOnly(changed);
                }
                if (!sameChannels)
                    channels = Array.AsReadOnly(
                        ChannelReadyCounts(inputs.Memberships, physical)
                            .Select(channel => new ZLinkChannelStatus(
                                channel.Name,
                                isReady && channel.ReadyMembers > 0,
                                channel.ReadyMembers
                            ))
                            .ToArray()
                    );
            }
            else if (previous is null)
                channels = Array.AsReadOnly(
                    inputs
                        .Memberships.Select(static channel => new ZLinkChannelStatus(
                            channel.ChannelName,
                            false,
                            0
                        ))
                        .ToArray()
                );
            else if (!sameChannels)
                channels = Array.AsReadOnly(
                    channels.Select(static channel => channel with { IsReady = false }).ToArray()
                );

            return new ZLinkRouteMeshStatus(
                inputs.MeshName,
                state,
                isReady,
                readyCount,
                channels,
                peers ?? [],
                new ZLinkPlacementStatus(
                    placementAvailable,
                    activeActors,
                    activeSpots,
                    placementReason
                ),
                (previous?.Sequence ?? 0) + 1,
                DateTimeOffset.UtcNow
            );
        }

        private static (int Count, int ReadyCount, bool RequiredUnavailable) ReadPeers(
            TopologyPeers physical,
            ImmutableDictionary<RoutingId, ZLinkMeshNodeDescriptor> descriptors,
            RoutingId localRid,
            ZLinkMeshNodeObjectRole localRole,
            bool localHasServerChannel,
            ZLinkPeerStatus[]? projection = null
        )
        {
            var count = 0;
            var readyCount = 0;
            var requiredUnavailable = false;
            foreach (var peer in physical)
                Add(peer.Rid, PhysicalPeerState(peer, descriptors));
            foreach (var (_, descriptor) in descriptors)
                if (
                    descriptor.Rid != localRid
                    && !physical.WithRid(descriptor.Rid).GetEnumerator().MoveNext()
                )
                    Add(
                        descriptor.Rid,
                        DescriptorPeerState(descriptor, localRole, localHasServerChannel)
                    );
            return (count, readyCount, requiredUnavailable);

            void Add(RoutingId rid, ZLinkPeerState state)
            {
                if (projection is not null)
                    projection[count] = new(rid, state, MapPeerReason(state));
                count++;
                if (state == ZLinkPeerState.Ready)
                    readyCount++;
                if (state is ZLinkPeerState.Connecting or ZLinkPeerState.NotConnected)
                    requiredUnavailable = true;
            }
        }

        private static ZLinkPeerState DescriptorPeerState(
            ZLinkMeshNodeDescriptor descriptor,
            ZLinkMeshNodeObjectRole localRole,
            bool localHasServerChannel
        ) =>
            ZLinkRouteMeshConnectionPolicy.IsNotRequired(
                localRole,
                localHasServerChannel,
                descriptor.ObjectRole,
                descriptor.ChannelWeights.Count != 0
            )
                ? ZLinkPeerState.NotRequired
                : MapPeerState(null, descriptor.State);

        private static bool SamePeers(
            IReadOnlyList<ZLinkPeerStatus> previous,
            TopologyPeers physical,
            ImmutableDictionary<RoutingId, ZLinkMeshNodeDescriptor> descriptors,
            RoutingId localRid,
            ZLinkMeshNodeObjectRole localRole,
            bool localHasServerChannel
        )
        {
            Span<int> stateCounts = stackalloc int[(int)ZLinkPeerState.NotRequired + 1];
            for (var start = 0; start < previous.Count; )
            {
                var rid = previous[start].NodeRid;
                var end = start + 1;
                while (end < previous.Count && previous[end].NodeRid == rid)
                    end++;

                var peers = physical.WithRid(rid).GetEnumerator();
                if (!peers.MoveNext())
                {
                    if (
                        end != start + 1
                        || rid == localRid
                        || !descriptors.TryGetValue(rid, out var descriptor)
                        || previous[start].State
                            != DescriptorPeerState(descriptor, localRole, localHasServerChannel)
                    )
                        return false;
                }
                else
                {
                    // Each physical intent is visible, including intents that share a RID.
                    // Retain the published order of equal-RID entries when their states match.
                    stateCounts.Clear();
                    for (var index = start; index < end; index++)
                        stateCounts[(int)previous[index].State]++;
                    var remaining = end - start;
                    do
                    {
                        if (--stateCounts[(int)PhysicalPeerState(peers.Current, descriptors)] < 0)
                            return false;
                        remaining--;
                    } while (peers.MoveNext());
                    if (remaining != 0)
                        return false;
                }
                start = end;
            }
            // The caller has checked the total count, so a missing entry cannot
            // be replaced by an extra one after every RID group has matched.
            return true;
        }
    }
}
