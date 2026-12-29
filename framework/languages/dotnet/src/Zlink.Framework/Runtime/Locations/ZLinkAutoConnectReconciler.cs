using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// Executes the connect/disconnect decisions of the reconciler. The channel
/// runtime implements this over core socket calls; stores never touch
/// sockets. The reconciler owns connect rejection reporting and retains the
/// desired target for the next tick; rejection never removes a location row.
/// </summary>
internal interface IZLinkAutoConnectExecutor
{
    bool Connect(ZLinkAutoConnectTarget target);

    bool Disconnect(ZLinkAutoConnectTarget target);

    bool DisconnectBeforeAdmission(ZLinkAutoConnectTarget target) => Disconnect(target);

    void RefreshTarget(ZLinkAutoConnectTarget target) { }

    void ForgetTarget(ZLinkAutoConnectTarget target) { }

    void RefreshChannelTargets() { }
}

/// <summary>
/// Per-mesh reconcile loop state machine. Reads the mesh descriptor
/// snapshot through the resolver, computes the desired target set, and
/// diffs it against the active set. Store failures are fail-static: the
/// last desired set stays, no diff runs, and after recovery the local
/// descriptor is re-published first and disconnects wait one heartbeat
/// interval so peers that have not re-registered yet are not cut off in one
/// sweep. A draining descriptor is excluded from new selections but an
/// already-active connection to it stays up (40-location-runtime §5).
/// </summary>
internal sealed class ZLinkAutoConnectReconciler
{
    private readonly ZLinkAutoConnectLocal _local;
    private ZLinkMeshNodeDescriptor? _localRow;
    private readonly ZLinkLocationRuntime _runtime;
    private readonly IZLinkMeshNodeLocationResolver _peers;
    private readonly IZLinkAutoConnectExecutor _executor;
    private readonly IZLinkRuntimeFailureReporter _errorSink;
    private readonly ZLinkLocationOptions _options;
    private readonly TimeProvider _time;
    private readonly ZLinkStateLane _lane = new();

    // This serializes the owner-write/reconcile protocol across external awaits.
    // It is not a replacement state lock; individual synchronous state turns use
    // _lane below (rules §7 finding 7).
    private readonly SemaphoreSlim _reconcileGate = new(1, 1);
    private readonly Dictionary<RoutingId, ZLinkAutoConnectTarget> _active = [];
    private Dictionary<RoutingId, ZLinkAutoConnectTarget> _lastDesired = [];
    private volatile Dictionary<RoutingId, ZLinkRouteMeshTargetClassification>? _meshTargets;
    private volatile ZLinkRouteMeshPeerIdentity[]? _meshPeers;
    private volatile HashSet<RoutingId> _retainedMemberRids = [];
    private readonly bool _retainRemovedMembers;
    private ulong _localGeneration;
    private ulong _localRevision;
    private string? _lastConfirmedOwnerId;

    // Status of the last local descriptor write; null until the current
    // local row is written. Stored means the row is published.
    private ZLinkLocationWriteStatus? _localWriteStatus;
    private bool _storeFailed;
    private long? _storeFailureStartedAt;
    private long _recoveryDeferUntil;

    // Set before waiting for the reconcile gate. The shutdown barrier must
    // prevent a queued or in-flight tick from starting another owner write
    // while the barrier waits for the current tick to finish.
    private int _ownerCleanupStarted;
    private long _discoveredPeerCount;
    private long _pendingLocalWeight = -1;
    private long _pendingPlacementWeight = -1;
    private long _pendingActivationConcurrency = -1;
    private readonly System.Collections.Concurrent.ConcurrentDictionary<
        ZLinkChannelName,
        int
    > _pendingChannelWeights = new();

    /// <summary>
    /// <paramref name="localRow"/> is null for a dial-only capability that
    /// has no advertisable descriptor (a client dealer or a subscriber): it
    /// cannot be keyed, but its reconcile loop still dials remote
    /// descriptors.
    /// </summary>
    internal ZLinkAutoConnectReconciler(
        ZLinkAutoConnectLocal local,
        ZLinkMeshNodeDescriptor? localRow,
        ZLinkLocationRuntime runtime,
        IZLinkMeshNodeLocationResolver peers,
        IZLinkAutoConnectExecutor executor,
        ZLinkLocationOptions options,
        TimeProvider? timeProvider = null,
        bool retainRemovedMembers = false,
        bool initiallyPublished = false,
        ulong initialStoreGeneration = 0,
        IZLinkRuntimeFailureReporter? errorSink = null
    )
    {
        _local = local;
        _localRow = localRow;
        _localRevision = localRow?.DescriptorRevision ?? 0;
        _runtime = runtime;
        _peers = peers;
        _executor = executor;
        _errorSink = errorSink ?? new ZLinkRuntimeErrorSink();
        _options = options;
        _time = timeProvider ?? runtime.TimeProvider;
        _retainRemovedMembers = retainRemovedMembers;
        _localWriteStatus = initiallyPublished ? ZLinkLocationWriteStatus.Stored : null;
        _localGeneration = initialStoreGeneration;
        _lastConfirmedOwnerId = initiallyPublished ? localRow?.OwnerId : null;
    }

    internal IReadOnlyCollection<ZLinkAutoConnectTarget> ActiveTargets =>
        RunState(() => (IReadOnlyCollection<ZLinkAutoConnectTarget>)_active.Values.ToArray());

    /// <summary>
    /// Classifies a Node-direct target from the last complete descriptor
    /// snapshot. Object role is retained because an Object Client can still
    /// have a required physical connection while remaining ineligible as an
    /// application Node-direct target.
    /// </summary>
    internal ZLinkRouteMeshTargetClassification ClassifyTarget(RoutingId nodeRid)
    {
        return RunState(() =>
        {
            if (_meshTargets is not { } targets)
                return ZLinkRouteMeshTargetClassification.Unknown;
            return targets.GetValueOrDefault(nodeRid, ZLinkRouteMeshTargetClassification.Unknown);
        });
    }

    internal IReadOnlyList<ZLinkRouteMeshPeerIdentity>? CompleteMeshPeers() =>
        RunState(() => _storeFailed ? null : _meshPeers);

    internal bool HasRetainedPeer(RoutingId nodeRid) =>
        RunState(() => _retainRemovedMembers && _retainedMemberRids.Contains(nodeRid));

    /// <summary>True while the last tick could not read the store. The loop
    /// must not let a change stamp skip ticks in this state.</summary>
    internal bool StoreFailed => RunState(() => _storeFailed);

    /// <summary>Status of the last local descriptor write, or null when the
    /// current local row has not been written.</summary>
    internal ZLinkLocationWriteStatus? LocalWriteStatus => RunState(() => _localWriteStatus);

    internal ZLinkFrameworkRuntimeState? LocalDescriptorState => RunState(() => _localRow?.State);

    internal void SetLocalWeight(uint weight) => Volatile.Write(ref _pendingLocalWeight, weight);

    internal void SetLocalChannelWeight(string channelName, int weight) =>
        _pendingChannelWeights[ZLinkChannelName.FromBoundary(channelName, nameof(channelName))] =
            weight;

    internal void SetLocalPlacementWeight(int weight) =>
        Volatile.Write(ref _pendingPlacementWeight, weight);

    internal void SetLocalActivationConcurrency(int active) =>
        Volatile.Write(ref _pendingActivationConcurrency, active);

    internal ValueTask<bool> SetLocalWeightAsync(
        uint weight,
        CancellationToken cancellationToken = default
    ) => PublishLocalMutationAsync(row => WithWeight(row, weight), cancellationToken);

    internal ValueTask<bool> SetAllLocalChannelWeightsAsync(
        uint weight,
        CancellationToken cancellationToken = default
    ) => PublishLocalMutationAsync(row => WithAllChannelWeights(row, weight), cancellationToken);

    internal bool HasPendingTargets
    {
        get
        {
            return RunState(() =>
            {
                var pendingWeight = Volatile.Read(ref _pendingLocalWeight);
                if (
                    _localRow is { } localRow
                    && pendingWeight >= 0
                    && WeightOf(localRow) != (int)pendingWeight
                )
                    return true;
                var pendingPlacementWeight = Volatile.Read(ref _pendingPlacementWeight);
                if (
                    _localRow is { } placementRow
                    && pendingPlacementWeight >= 0
                    && placementRow.PlacementWeight != pendingPlacementWeight
                )
                    return true;
                var pendingActivationConcurrency = Volatile.Read(ref _pendingActivationConcurrency);
                if (
                    _localRow is { } activationRow
                    && pendingActivationConcurrency >= 0
                    && activationRow.ActivationConcurrency.Active != pendingActivationConcurrency
                )
                    return true;
                if (
                    _localRow is { } channelRow
                    && _pendingChannelWeights.Any(entry =>
                        !channelRow.ChannelWeights.TryGetValue(entry.Key.Value, out var current)
                        || current != entry.Value
                    )
                )
                    return true;

                foreach (var (key, desired) in _lastDesired)
                {
                    if (!_active.TryGetValue(key, out var active))
                    {
                        if (!desired.Draining)
                            return true;
                        continue;
                    }

                    if (RequiresTargetRefresh(active, desired))
                        return true;
                }

                return false;
            });
        }
    }

    internal async ValueTask<bool> MarkDrainingAsync(
        CancellationToken cancellationToken = default
    ) =>
        await PublishLocalMutationAsync(
                row => row with { State = ZLinkFrameworkRuntimeState.Draining },
                cancellationToken
            )
            .ConfigureAwait(false);

    internal async ValueTask<bool> MarkRetiringAsync(
        CancellationToken cancellationToken = default
    ) =>
        await PublishLocalMutationAsync(
                row => row with { State = ZLinkFrameworkRuntimeState.Relocating },
                cancellationToken
            )
            .ConfigureAwait(false);

    internal async ValueTask<bool> MarkServingAsync(
        CancellationToken cancellationToken = default
    ) =>
        await PublishLocalMutationAsync(
                row =>
                    row.State == ZLinkFrameworkRuntimeState.Serving
                        ? row
                        : row with
                        {
                            State = ZLinkFrameworkRuntimeState.Serving,
                        },
                cancellationToken
            )
            .ConfigureAwait(false);

    private async ValueTask<bool> PublishLocalMutationAsync(
        Func<ZLinkMeshNodeDescriptor, ZLinkMeshNodeDescriptor> mutation,
        CancellationToken cancellationToken
    )
    {
        await _reconcileGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var mutationStart = await _lane
                .RunAsync(() =>
                {
                    if (Volatile.Read(ref _ownerCleanupStarted) != 0)
                        return (Continue: false, NoLocalRow: false);
                    if (_localRow is null)
                        return (Continue: true, NoLocalRow: true);
                    // Weight and drain changes increment the descriptor revision so
                    // readers on the same lifecycle generation apply the newest
                    // snapshot only (40-location-runtime §2.1).
                    _localRow = mutation(_localRow) with
                    {
                        DescriptorRevision = ++_localRevision,
                    };
                    _localWriteStatus = null;
                    return (Continue: true, NoLocalRow: false);
                })
                .ConfigureAwait(false);
            if (!mutationStart.Continue)
                return false;
            if (mutationStart.NoLocalRow)
                return true;

            return await PublishLocalAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _reconcileGate.Release();
        }
    }

    internal async ValueTask FreezeOwnerWritesAsync(CancellationToken cancellationToken)
    {
        Volatile.Write(ref _ownerCleanupStarted, 1);
        try
        {
            await _reconcileGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        _reconcileGate.Release();
    }

    internal ValueTask TickAsync(
        CancellationToken cancellationToken = default,
        ZLinkDrainAdmissionGate? discoveryAdmission = null
    ) => ReconcileAsync(null, cancellationToken, discoveryAdmission);

    internal ValueTask ReconcilePeerAsync(
        RoutingId peer,
        CancellationToken cancellationToken,
        ZLinkDrainAdmissionGate? discoveryAdmission = null
    ) => ReconcileAsync(peer, cancellationToken, discoveryAdmission);

    private async ValueTask ReconcileAsync(
        RoutingId? peer,
        CancellationToken cancellationToken,
        ZLinkDrainAdmissionGate? discoveryAdmission = null
    )
    {
        await _reconcileGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await TickCoreAsync(peer, cancellationToken, discoveryAdmission).ConfigureAwait(false);
        }
        finally
        {
            _reconcileGate.Release();
        }
    }

    internal async ValueTask NoteStoreFailureAsync(CancellationToken cancellationToken = default)
    {
        await _reconcileGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await _lane.RunAsync(EnterStoreFailure).ConfigureAwait(false);
        }
        finally
        {
            _reconcileGate.Release();
        }
    }

    private async ValueTask TickCoreAsync(
        RoutingId? peer,
        CancellationToken cancellationToken,
        ZLinkDrainAdmissionGate? discoveryAdmission
    )
    {
        if (
            discoveryAdmission?.IsSealedForShutdown == true
            || Volatile.Read(ref _ownerCleanupStarted) != 0
        )
            return;
        // A read that began before a store outage can complete after Redis
        // resumes without ever throwing. The owner heartbeat is the shared
        // recovery authority: while it is unhealthy, even a successful list
        // result must not drive a disconnect diff from an incomplete lease
        // snapshot.
        if (!_runtime.GetHealthSnapshot().Healthy)
        {
            await _lane.RunAsync(EnterStoreFailure).ConfigureAwait(false);
            return;
        }

        await _lane
            .RunAsync(() =>
            {
                var pendingWeight = Volatile.Read(ref _pendingLocalWeight);
                if (
                    _localRow is { } localRow
                    && pendingWeight >= 0
                    && WeightOf(localRow) != (int)pendingWeight
                )
                {
                    _localRow = WithWeight(localRow, (uint)pendingWeight) with
                    {
                        DescriptorRevision = ++_localRevision,
                    };
                    _localWriteStatus = null;
                }
                if (_localRow is { } channelRow)
                {
                    var pendingChannels = _pendingChannelWeights.ToArray();
                    if (
                        pendingChannels.Any(entry =>
                            !channelRow.ChannelWeights.TryGetValue(entry.Key.Value, out var current)
                            || current != entry.Value
                        )
                    )
                    {
                        _localRow = WithChannelWeights(channelRow, pendingChannels) with
                        {
                            DescriptorRevision = ++_localRevision,
                        };
                        _localWriteStatus = null;
                    }
                }
                var pendingPlacementWeight = Volatile.Read(ref _pendingPlacementWeight);
                if (
                    _localRow is { } placementRow
                    && pendingPlacementWeight >= 0
                    && placementRow.PlacementWeight != pendingPlacementWeight
                )
                {
                    _localRow = placementRow with
                    {
                        PlacementWeight = checked((int)pendingPlacementWeight),
                        DescriptorRevision = ++_localRevision,
                    };
                    _localWriteStatus = null;
                }
                var pendingActivationConcurrency = Volatile.Read(ref _pendingActivationConcurrency);
                if (
                    _localRow is { } activationRow
                    && pendingActivationConcurrency >= 0
                    && activationRow.ActivationConcurrency.Active != pendingActivationConcurrency
                )
                {
                    _localRow = activationRow with
                    {
                        ActivationConcurrency = activationRow.ActivationConcurrency with
                        {
                            Active = checked((int)pendingActivationConcurrency),
                        },
                    };
                }
            })
            .ConfigureAwait(false);
        // Publish (or re-publish after recovery) the local descriptor before
        // reading the list, so peers observing the store during our
        // recovery window can already see us.
        IReadOnlyList<ZLinkMeshNodeDescriptor> rows;
        try
        {
            using var timeout = new CancellationTokenSource(_options.OwnerLeaseRenewTimeout, _time);
            using var deadline = CancellationTokenSource.CreateLinkedTokenSource(
                cancellationToken,
                timeout.Token
            );
            var published = await PublishLocalAsync(deadline.Token).ConfigureAwait(false);
            if (
                discoveryAdmission?.IsSealedForShutdown == true
                || Volatile.Read(ref _ownerCleanupStarted) != 0
            )
                return;
            if (!published)
            {
                await _lane.RunAsync(EnterStoreFailure).ConfigureAwait(false);
                return;
            }
            deadline.Token.ThrowIfCancellationRequested();
            rows = (
                await _peers
                    .ListLiveMeshNodesAsync(_local.MeshName.Value, deadline.Token)
                    .ConfigureAwait(false)
            )
                // Location Store rows are accepted from outside the process;
                // normalize here so IsSelf and the initiator tie-break in
                // ZLinkAutoConnectPlanner cannot diverge on notation alone.
                .Select(static row =>
                    row with
                    {
                        Endpoint = ZLinkEndpointNotation.Normalize(row.Endpoint),
                    }
                )
                .ToArray();
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"autoconnect_snapshot local={ZLinkFrameworkDebugLog.OrAbsent(_local.NodeRid)} mesh={_local.MeshName} rows={rows.Count} rids={string.Join(',', rows.Select(static row => row.Rid.ToString()))}"
            );
            if (Volatile.Read(ref _ownerCleanupStarted) != 0)
                return;
            if (!_runtime.GetHealthSnapshot().Healthy)
            {
                await _lane.RunAsync(EnterStoreFailure).ConfigureAwait(false);
                return;
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (ZLinkFrameworkException error)
            when (error.Kind == ZLinkFrameworkErrorKind.AlreadyExists)
        {
            // A conflicting local identity is a deterministic startup
            // configuration failure, not a transient store outage.
            throw;
        }
        catch (Exception exception)
        {
            // Fail-static: keep the last desired set, compute no diff, and
            // keep already-ready connections alive. While the store is
            // unreachable the loop cannot accept expanded desired sets, so
            // no new outbound connects are started after the failure.
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"autoconnect_tick_failed local={ZLinkFrameworkDebugLog.OrAbsent(_local.NodeRid)} mesh={_local.MeshName} exception={exception.GetType().Name} message={exception.Message}"
            );
            await _lane.RunAsync(EnterStoreFailure).ConfigureAwait(false);
            return;
        }

        var desiredUpdate = await _lane
            .RunAsync(() =>
            {
                if (_storeFailed)
                {
                    _storeFailed = false;
                    _storeFailureStartedAt = null;
                    _recoveryDeferUntil =
                        _time.GetTimestamp()
                        + (long)(_options.OwnerLeaseTtl.TotalSeconds * _time.TimestampFrequency);
                }

                var desired = ZLinkAutoConnectPlanner.ComputeDesired(_local, rows);
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"autoconnect_desired local={ZLinkFrameworkDebugLog.OrAbsent(_local.NodeRid)} mesh={_local.MeshName} count={desired.Count} targets={string.Join(',', desired.Values.Select(static target =>
                $"{target.NodeRid}:{(target.InitiatesConnection ? "dial" : "await")}"))}"
                );
                Volatile.Write(
                    ref _discoveredPeerCount,
                    ZLinkAutoConnectPlanner.CountDiscoveredPeers(_local, rows)
                );
                // A rolling RID replacement can leave both descriptors visible for one
                // snapshot. One Core endpoint is still one transport candidate, so
                // keep only the newest deterministic owner before diffing. Without
                // this projection the old descriptor can reclaim the endpoint on the
                // tick after a deferred handover and oscillate with its replacement.
                var selected = SelectEndpointWinners(desired);
                if (_time.GetTimestamp() < _recoveryDeferUntil)
                {
                    foreach (var (key, target) in _lastDesired)
                        selected.TryAdd(key, target);
                }
                List<ZLinkAutoConnectTarget>? forgottenTargets = null;
                foreach (var (key, target) in _lastDesired)
                {
                    if (selected.ContainsKey(key) || _active.ContainsKey(key))
                        continue;
                    (forgottenTargets ??= []).Add(target);
                }
                _lastDesired = selected;
                // Membership snapshot for fail-fast target classification on the
                // send path (known peer vs unknown node). This is the full mesh
                // view, NOT the desired dial set: the pairwise initiator keeps
                // peers that dial us out of `desired`, yet they are reachable
                // rid-addressed targets. Fail-static: a store outage keeps the
                // last snapshot because the tick returns before this point.
                var members = new HashSet<RoutingId>();
                var targets = new Dictionary<RoutingId, ZLinkRouteMeshTargetClassification>();
                foreach (var row in rows)
                {
                    if (row.Rid is not { Size: > 0 } rowRid)
                        continue;
                    members.Add(rowRid);
                    if (_local.NodeRid is { } localRid && rowRid == localRid)
                        continue;
                    targets[rowRid] =
                        row.ObjectRole == ZLinkMeshNodeObjectRole.Client
                            ? ZLinkRouteMeshTargetClassification.ObjectClientTarget
                            : ZLinkRouteMeshTargetClassification.RequiredNotConnected;
                }

                _meshTargets = targets;
                _meshPeers = rows.Where(row =>
                        row.Rid is { Size: > 0 } rowRid
                        && (_local.NodeRid is not { } localRid || rowRid != localRid)
                    )
                    .Select(static row => new ZLinkRouteMeshPeerIdentity(
                        row.Rid!,
                        row.LifecycleGeneration,
                        row.State
                            is ZLinkFrameworkRuntimeState.Relocating
                                or ZLinkFrameworkRuntimeState.Draining
                    ))
                    .ToArray();
                if (_retainRemovedMembers)
                {
                    var retained = new HashSet<RoutingId>(_retainedMemberRids);
                    retained.UnionWith(members);
                    _retainedMemberRids = retained;
                }

                return (Selected: selected, Forgotten: forgottenTargets);
            })
            .ConfigureAwait(false);
        if (desiredUpdate.Forgotten is { } forgottenTargets)
        {
            foreach (var target in forgottenTargets)
            {
                if (Volatile.Read(ref _ownerCleanupStarted) != 0)
                    return;
                _executor.ForgetTarget(target);
            }
        }
        await ReconcileConnectionsAsync(desiredUpdate.Selected, peer).ConfigureAwait(false);
        _executor.RefreshChannelTargets();
    }

    private async ValueTask ReconcileConnectionsAsync(
        IReadOnlyDictionary<RoutingId, ZLinkAutoConnectTarget> connectableDesired,
        RoutingId? peer
    )
    {
        foreach (var (key, target) in connectableDesired)
        {
            if (peer is { } requested && key != requested)
                continue;
            if (Volatile.Read(ref _ownerCleanupStarted) != 0)
                return;
            var current = await _lane
                .RunAsync(() => _active.GetValueOrDefault(key))
                .ConfigureAwait(false);
            if (current is null)
            {
                if (
                    target.Draining
                    || !await ReleaseEndpointConflictsAsync(target).ConfigureAwait(false)
                )
                    continue;
                var acceptance = ValueTask.CompletedTask;
                ConnectTarget(
                    target,
                    () =>
                        acceptance = _lane.RunAsync(() =>
                        {
                            _active[key] = target;
                        })
                );
                await acceptance.ConfigureAwait(false);
                continue;
            }

            if (RequiresConnectionHandover(current, target))
            {
                if (Volatile.Read(ref _ownerCleanupStarted) != 0)
                    return;
                var disconnected = _executor.Disconnect(current);
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"autoconnect_handover local={ZLinkFrameworkDebugLog.OrAbsent(_local.NodeRid)} old={current.NodeRid}@{current.Endpoint} new={target.NodeRid}@{target.Endpoint} disconnect={disconnected}"
                );
                if (!disconnected)
                    continue;
                await _lane.RunAsync(() => _active.Remove(key)).ConfigureAwait(false);
                if (Volatile.Read(ref _ownerCleanupStarted) != 0)
                    return;
                var acceptance = ValueTask.CompletedTask;
                ConnectTarget(
                    target,
                    () =>
                        acceptance = _lane.RunAsync(() =>
                        {
                            _active[key] = target;
                        })
                );
                await acceptance.ConfigureAwait(false);
            }
            else if (RequiresTargetRefresh(current, target))
            {
                _executor.RefreshTarget(target);
                await _lane.RunAsync(() => _active[key] = target).ConfigureAwait(false);
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"autoconnect_refresh local={ZLinkFrameworkDebugLog.OrAbsent(_local.NodeRid)} target={target.NodeRid} endpoint={target.Endpoint} owner_changed={OwnerChanged(current, target)} draining={target.Draining}"
                );
            }
        }

        var toRemove = await _lane
            .RunAsync(() =>
                _active
                    .Where(entry =>
                        (peer is null || entry.Key == peer.Value)
                        && !connectableDesired.ContainsKey(entry.Key)
                    )
                    .ToArray()
            )
            .ConfigureAwait(false);
        foreach (var (key, target) in toRemove)
        {
            if (Volatile.Read(ref _ownerCleanupStarted) != 0)
                return;
            var disconnected = _executor.DisconnectBeforeAdmission(target);
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"autoconnect_remove local={ZLinkFrameworkDebugLog.OrAbsent(_local.NodeRid)} target={target.NodeRid} endpoint={target.Endpoint} disconnected={disconnected}"
            );
            if (disconnected)
                await _lane.RunAsync(() => _active.Remove(key)).ConfigureAwait(false);
        }
    }

    private async ValueTask<bool> ReleaseEndpointConflictsAsync(ZLinkAutoConnectTarget target)
    {
        // A restarted process may publish a new RID before the old lease row
        // expires. The endpoint is still one Core transport candidate, so an
        // old RID cannot retain the framework's auto-connect claim while the
        // new descriptor is admitted. Release only a different active target
        // on the same endpoint; the same-RID owner refresh remains transport
        // managed and does not trigger a second dial.
        var conflicts = await _lane
            .RunAsync(() =>
                _active
                    .Where(entry =>
                        entry.Key != target.NodeRid
                        && string.Equals(
                            entry.Value.Endpoint,
                            target.Endpoint,
                            StringComparison.Ordinal
                        )
                    )
                    .ToArray()
            )
            .ConfigureAwait(false);
        if (conflicts.Any(entry => !SupersedesEndpointTarget(target, entry.Value)))
            return false;

        foreach (var (key, current) in conflicts)
        {
            if (Volatile.Read(ref _ownerCleanupStarted) != 0)
                return false;
            var disconnected = _executor.Disconnect(current);
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"autoconnect_endpoint_handover local={ZLinkFrameworkDebugLog.OrAbsent(_local.NodeRid)} old={current.NodeRid}@{current.Endpoint} new={target.NodeRid}@{target.Endpoint} disconnect={disconnected}"
            );
            if (!disconnected)
                return false;
            await _lane.RunAsync(() => _active.Remove(key)).ConfigureAwait(false);
        }

        return true;
    }

    private static Dictionary<RoutingId, ZLinkAutoConnectTarget> SelectEndpointWinners(
        IReadOnlyDictionary<RoutingId, ZLinkAutoConnectTarget> desired
    )
    {
        var winners = new Dictionary<string, ZLinkAutoConnectTarget>(StringComparer.Ordinal);
        foreach (
            var endpointGroup in desired.Values.GroupBy(
                static target => target.Endpoint,
                StringComparer.Ordinal
            )
        )
        {
            // Keep a draining target only when no serving target currently
            // owns the endpoint. This preserves an already-active draining
            // connection while preventing it from blocking a replacement
            // that is eligible for a new connection.
            var candidates = endpointGroup.Any(static target => !target.Draining)
                ? endpointGroup.Where(static target => !target.Draining)
                : endpointGroup;
            var winner = candidates.Aggregate(
                static (current, candidate) =>
                    SupersedesEndpointTarget(candidate, current) ? candidate : current
            );
            winners[endpointGroup.Key] = winner;
        }

        return winners.Values.ToDictionary(static target => target.NodeRid);
    }

    private static bool SupersedesEndpointTarget(
        ZLinkAutoConnectTarget target,
        ZLinkAutoConnectTarget current
    )
    {
        var updatedAt = target.UpdatedAt.CompareTo(current.UpdatedAt);
        if (updatedAt != 0)
            return updatedAt > 0;
        if (target.OwnerLeaseGeneration != current.OwnerLeaseGeneration)
            return target.OwnerLeaseGeneration > current.OwnerLeaseGeneration;
        if (target.LifecycleGeneration != current.LifecycleGeneration)
            return target.LifecycleGeneration > current.LifecycleGeneration;
        // The store normally supplies UpdatedAt and a lease generation. Keep
        // the tie deterministic for test stores or clocks with coarse
        // resolution instead of allowing two RIDs to oscillate per tick.
        return string.CompareOrdinal(target.NodeRid.ToHex(), current.NodeRid.ToHex()) > 0;
    }

    private void EnterStoreFailure()
    {
        _storeFailureStartedAt ??= _time.GetTimestamp();
        _storeFailed = true;
        _localWriteStatus = null;
        RetryPendingTargetsWithinStoreFailureGrace();
    }

    private int WeightOf(ZLinkMeshNodeDescriptor row) =>
        row.ChannelWeights.TryGetValue(_local.MeshName.Value, out var weight) ? weight : -1;

    private ZLinkMeshNodeDescriptor WithWeight(ZLinkMeshNodeDescriptor row, uint weight)
    {
        var weights = new Dictionary<string, int>(row.ChannelWeights, StringComparer.Ordinal)
        {
            [_local.MeshName.Value] = (int)weight,
        };
        return row with { ChannelWeights = weights };
    }

    private static ZLinkMeshNodeDescriptor WithChannelWeights(
        ZLinkMeshNodeDescriptor row,
        IReadOnlyList<KeyValuePair<ZLinkChannelName, int>> updates
    )
    {
        var weights = new Dictionary<string, int>(row.ChannelWeights, StringComparer.Ordinal);
        foreach (var update in updates)
            weights[update.Key.Value] = update.Value;
        return row with { ChannelWeights = weights };
    }

    private static ZLinkMeshNodeDescriptor WithAllChannelWeights(
        ZLinkMeshNodeDescriptor row,
        uint weight
    )
    {
        var weights = row.ChannelWeights.Keys.ToDictionary(
            static channelName => channelName,
            _ => (int)weight,
            StringComparer.Ordinal
        );
        return row with { ChannelWeights = weights };
    }

    private static bool RequiresTargetRefresh(
        ZLinkAutoConnectTarget current,
        ZLinkAutoConnectTarget target
    ) =>
        RequiresConnectionHandover(current, target)
        || OwnerChanged(current, target)
        || current.OwnerLeaseGeneration != target.OwnerLeaseGeneration
        || current.LifecycleGeneration != target.LifecycleGeneration
        || current.Draining != target.Draining;

    private static bool RequiresConnectionHandover(
        ZLinkAutoConnectTarget current,
        ZLinkAutoConnectTarget target
    ) => !string.Equals(current.Endpoint, target.Endpoint, StringComparison.Ordinal);

    private static bool OwnerChanged(
        ZLinkAutoConnectTarget current,
        ZLinkAutoConnectTarget target
    ) => !string.Equals(current.OwnerId, target.OwnerId, StringComparison.Ordinal);

    private void RetryPendingTargetsWithinStoreFailureGrace()
    {
        if (
            _storeFailureStartedAt is not { } started
            || _options.StoreFailureGrace <= TimeSpan.Zero
            || _time.GetElapsedTime(started, _time.GetTimestamp()) > _options.StoreFailureGrace
        )
            return;

        foreach (var (key, target) in _lastDesired)
        {
            if (Volatile.Read(ref _ownerCleanupStarted) != 0)
                return;
            if (_active.ContainsKey(key) || target.Draining)
                continue;
            ConnectTarget(target, () => _active[key] = target);
        }
    }

    private void ConnectTarget(ZLinkAutoConnectTarget target, Action accept)
    {
        bool accepted;
        try
        {
            accepted = _executor.Connect(target);
        }
        catch (Systems.Zlink.ZlinkConnectException failure)
        {
            _errorSink.ReportRuntimeTaskException(nameof(ConnectTarget), failure);
            return;
        }
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"autoconnect_add local={ZLinkFrameworkDebugLog.OrAbsent(_local.NodeRid)} target={target.NodeRid} endpoint={target.Endpoint} accepted={accepted}"
        );
        if (accepted)
            accept();
    }

    internal async ValueTask ShutdownAsync(
        CancellationToken cancellationToken = default,
        bool disconnectPeers = true
    )
    {
        var localKey = await _lane
            .RunAsync<ZLinkMeshNodeDescriptorKey?>(() =>
                _localRow is not null && _localGeneration > 0 ? LocalKey() : null
            )
            .ConfigureAwait(false);
        try
        {
            if (localKey is { } key)
            {
                await _runtime
                    .RemoveDescriptorForShutdownAsync(key, cancellationToken)
                    .ConfigureAwait(false);
                await _lane
                    .RunAsync(() =>
                    {
                        _localWriteStatus = null;
                        _localGeneration = 0;
                    })
                    .ConfigureAwait(false);
            }
        }
        finally
        {
            if (disconnectPeers)
            {
                var active = await _lane
                    .RunAsync(() => _active.Values.ToArray())
                    .ConfigureAwait(false);
                foreach (var target in active)
                {
                    _ = _executor.Disconnect(target);
                }
            }

            await _lane.RunAsync(() => _active.Clear()).ConfigureAwait(false);
        }
    }

    internal async ValueTask<(
        ZLinkMeshNodeDescriptorKey? Key,
        Task<bool> Confirmation
    )> SubmitOwnerRecoveryPublicationAsync(CancellationToken cancellationToken)
    {
        var owner = await _runtime.GetOwnerTokenAsync().ConfigureAwait(false);
        await _reconcileGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var (row, ownerChanged) = await _lane
                .RunAsync(() =>
                {
                    if (_localRow is null)
                        return ((ZLinkMeshNodeDescriptor?)null, false);
                    var changedOwner = !string.Equals(
                        _lastConfirmedOwnerId,
                        owner.OwnerId,
                        StringComparison.Ordinal
                    );
                    if (
                        !string.Equals(_localRow.OwnerId, owner.OwnerId, StringComparison.Ordinal)
                        || _localRow.LeaseGeneration != owner.LeaseGeneration
                    )
                        _localRow = _localRow with
                        {
                            OwnerId = owner.OwnerId,
                            LeaseGeneration = owner.LeaseGeneration,
                            DescriptorRevision = ++_localRevision,
                        };
                    _localWriteStatus = null;
                    return ((ZLinkMeshNodeDescriptor?)_localRow, changedOwner);
                })
                .ConfigureAwait(false);
            if (row is null)
            {
                _reconcileGate.Release();
                return (null, Task.FromResult(true));
            }
            // When OwnerId rotated (e.g., Store replacement or rollback), the new Store may be
            // missing the row or hold our previous OwnerId with the same LifecycleGeneration.
            // Use NewClaim so both cases succeed without waiting for the old lease release wait;
            // same OwnerId uses Renew with bumped Revision and LeaseGeneration.
            var intent = ownerChanged
                ? ZLinkLocationWriteIntent.NewClaim
                : ZLinkLocationWriteIntent.Renew;
            // Submission and confirmation are separate so object CAS operations can proceed now.
            return (
                new ZLinkMeshNodeDescriptorKey(row.MeshName, row.Rid),
                ConfirmAsync(row, _runtime.WriteDescriptorAsync(row, intent, cancellationToken))
            );
        }
        catch
        {
            _reconcileGate.Release();
            throw;
        }

        async Task<bool> ConfirmAsync(
            ZLinkMeshNodeDescriptor row,
            ValueTask<ZLinkLocationWriteResult> publication
        )
        {
            try
            {
                ZLinkLocationWriteStatus status;
                ulong generation = 0;
                try
                {
                    var result = await publication.ConfigureAwait(false);
                    status = result.Status;
                    generation = result.Generation;
                }
                catch (ZLinkDescriptorPublicationUnconfirmedException)
                {
                    var descriptors = await _runtime
                        .Store.ListAllMeshNodesAsync(row.MeshName, cancellationToken)
                        .ConfigureAwait(false);
                    var confirmed = descriptors.SingleOrDefault(descriptor =>
                        descriptor.Rid == row.Rid
                    );
                    if (confirmed is null)
                        throw;
                    status = ZLinkLocationDescriptorComparison.SameExceptWriteTime(
                        row with
                        {
                            Capacity = confirmed.Capacity,
                        },
                        confirmed
                    )
                        ? ZLinkLocationWriteStatus.Stored
                        : ZLinkLocationWriteStatus.IgnoredStale;
                }
                await _lane
                    .RunAsync(() =>
                    {
                        _localWriteStatus = status;
                        if (status == ZLinkLocationWriteStatus.Stored)
                        {
                            _lastConfirmedOwnerId = row.OwnerId;
                            if (generation > 0)
                                _localGeneration = generation;
                        }
                    })
                    .ConfigureAwait(false);
                return status == ZLinkLocationWriteStatus.Stored;
            }
            finally
            {
                _reconcileGate.Release();
            }
        }
    }

    private async ValueTask<bool> PublishLocalAsync(CancellationToken cancellationToken)
    {
        var local = await _lane
            .RunAsync(() =>
            {
                if (
                    _localRow is not { } row
                    || _localWriteStatus == ZLinkLocationWriteStatus.Stored
                )
                    return ((ZLinkMeshNodeDescriptor Row, ulong Generation, bool OwnerChanged)?)
                        null;
                var ownerChanged = !string.Equals(
                    _lastConfirmedOwnerId,
                    row.OwnerId,
                    StringComparison.Ordinal
                );
                return (Row: row, Generation: _localGeneration, OwnerChanged: ownerChanged);
            })
            .ConfigureAwait(false);
        if (local is null)
            return true;

        if (local.Value.Generation > 0 && !local.Value.OwnerChanged)
        {
            var renewed = await _runtime
                .WriteDescriptorAsync(
                    local.Value.Row,
                    ZLinkLocationWriteIntent.Renew,
                    cancellationToken
                )
                .ConfigureAwait(false);
            await _lane
                .RunAsync(() =>
                {
                    _localWriteStatus = renewed.Status;
                    if (renewed.Status == ZLinkLocationWriteStatus.Stored)
                        _lastConfirmedOwnerId = local.Value.Row.OwnerId;
                })
                .ConfigureAwait(false);
            return renewed.Status == ZLinkLocationWriteStatus.Stored;
        }

        var claim = await _runtime
            .WriteDescriptorAsync(
                local.Value.Row,
                ZLinkLocationWriteIntent.NewClaim,
                cancellationToken
            )
            .ConfigureAwait(false);
        if (claim.Status == ZLinkLocationWriteStatus.Stored)
        {
            // Store generation tracks the published row revision domain. The
            // owner lease token remains the independent renew/remove fence.
            await _lane
                .RunAsync(() =>
                {
                    _localGeneration = claim.Generation;
                    _localWriteStatus = claim.Status;
                    _lastConfirmedOwnerId = local.Value.Row.OwnerId;
                })
                .ConfigureAwait(false);
            return true;
        }

        await _lane.RunAsync(() => _localWriteStatus = claim.Status).ConfigureAwait(false);
        if (claim.Status == ZLinkLocationWriteStatus.RejectedConflict)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.AlreadyExists,
                $"MeshNode RID '{local.Value.Row.Rid}' is already claimed in mesh "
                    + $"'{local.Value.Row.MeshName}'."
            );
        return false;
    }

    private ZLinkMeshNodeDescriptorKey LocalKey() => new(_localRow!.MeshName, _localRow.Rid);

    private T RunState<T>(Func<T> work) => AwaitStateLane(_lane.RunAsync(work));
}
