using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Service;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Channels;

internal sealed class ZLinkClientServerServerIdentity(
    string channelName,
    RoutingId serverRid,
    ulong lifecycleGeneration,
    string securityIdentity,
    int weight,
    uint normalizedEffectiveMaxMessageBytes,
    string advertisedEndpoint,
    TimeProvider time,
    IZLinkRuntimeFailureReporter errorSink
)
{
    private readonly TimeProvider _time = time;
    private readonly ZLinkStateLane _lane = new();
    private readonly Dictionary<RoutingId, Peer> _peers = [];

    // Peers whose accepted hello has an admission reply on its way. Their records follow the
    // hello, so its size bound already applies. Updates and probes wait for the reply's outcome.
    private readonly Dictionary<RoutingId, Admitting> _admitting = [];
    private ulong _revision = 1;
    private int _weight = weight;
    private int _servingWeight = weight;
    private ZLinkFrameworkRuntimeState _state = ZLinkFrameworkRuntimeState.Serving;
    private IRouterSocket? _router;
    private long _livenessAckCount;
    private long _livenessProbeCount;
    private long _receivedLivenessProbeCount;
    internal event Action<Snapshot>? SnapshotChanged;

    internal ZLinkChannelName ChannelName { get; } =
        ZLinkChannelName.FromBoundary(channelName, nameof(channelName));
    internal RoutingId ServerRid { get; } = serverRid;

    // Fixed at bind from the resolver (spec 04 §3.1); the listener record and every descriptor
    // read this one value.
    internal string AdvertisedEndpoint { get; } = advertisedEndpoint;
    internal ulong LifecycleGeneration { get; } = lifecycleGeneration;
    internal string SecurityIdentity { get; } = securityIdentity;
    internal uint NormalizedEffectiveMaxMessageBytes { get; } = normalizedEffectiveMaxMessageBytes;
    internal long LivenessAckCount => Interlocked.Read(ref _livenessAckCount);
    internal long LivenessProbeCount => Interlocked.Read(ref _livenessProbeCount);
    internal long ReceivedLivenessProbeCount => Interlocked.Read(ref _receivedLivenessProbeCount);

    internal ValueTask<int> GetAdmittedPeerCountAsync() => _lane.RunAsync(() => _peers.Count);

    internal ValueTask<Snapshot> ReadAsync() => _lane.RunAsync(ReadOnLane);

    internal async ValueTask<Snapshot> MarkDrainingAsync()
    {
        var snapshot = await _lane.RunAsync(MarkDrainingOnLane).ConfigureAwait(false);
        PushUpdate(snapshot);
        SnapshotChanged?.Invoke(snapshot);
        return snapshot;
    }

    internal ValueTask<Snapshot> MarkRetiringAsync() =>
        SetLifecycleStateAsync(ZLinkFrameworkRuntimeState.Relocating);

    internal ValueTask<Snapshot> MarkServingAsync() =>
        SetLifecycleStateAsync(ZLinkFrameworkRuntimeState.Serving);

    private async ValueTask<Snapshot> SetLifecycleStateAsync(ZLinkFrameworkRuntimeState state)
    {
        var snapshot = await _lane
            .RunAsync(() => SetLifecycleStateOnLane(state))
            .ConfigureAwait(false);
        PushUpdate(snapshot);
        SnapshotChanged?.Invoke(snapshot);
        return snapshot;
    }

    internal async ValueTask<Snapshot> SetWeightAsync(int weight)
    {
        ZLinkSocketConfig.ValidatePeerWeight(weight);
        var snapshot = await _lane.RunAsync(() => SetWeightOnLane(weight)).ConfigureAwait(false);
        PushUpdate(snapshot);
        SnapshotChanged?.Invoke(snapshot);
        return snapshot;
    }

    internal ValueTask AttachRouterAsync(IRouterSocket router) =>
        _lane.RunAsync(() =>
        {
            _router = router;
        });

    internal ValueTask DetachRouterAsync(IRouterSocket router) =>
        _lane.RunAsync(() =>
        {
            if (ReferenceEquals(_router, router))
                _router = null;
            _peers.Clear();
            _admitting.Clear();
        });

    // Comes with an accepted hello. The sender of the reply reads its content with
    // ReadAdmissionAsync, then AdmitPeerAsync follows a sent reply and AbandonAdmissionAsync a
    // failed one.
    internal ValueTask<Admitting> BeginAdmissionAsync(
        RoutingId routingId,
        uint normalizedEffectiveMaxMessageBytes,
        ulong connectionId
    ) =>
        _lane.RunAsync(() =>
        {
            // A hello that follows another one on its connection takes over the updates that
            // the connection has not had since the first.
            var knownRevision =
                _admitting.TryGetValue(routingId, out var previous)
                && previous.ConnectionId == connectionId
                    ? previous.KnownRevision
                    : _revision;
            return _admitting[routingId] = new Admitting(
                connectionId,
                normalizedEffectiveMaxMessageBytes,
                knownRevision
            );
        });

    internal ValueTask<Snapshot> ReadAdmissionAsync(Admitting admission) =>
        _lane.RunAsync(() =>
        {
            admission.SentRevision = _revision;
            return ReadOnLane();
        });

    internal ValueTask AdmitPeerAsync(RoutingId routingId, Admitting admission)
    {
        var now = _time.GetTimestamp();
        return EndAdmissionAsync(
            routingId,
            admission,
            () =>
            {
                var liveness =
                    _peers.TryGetValue(routingId, out var current)
                    && current.ConnectionId == admission.ConnectionId
                        ? current.Liveness
                        : new ZLinkServiceLiveness(now, _time);
                liveness.RecordReceived(now);
                _peers[routingId] = new Peer(
                    routingId,
                    admission.MaximumMessageBytes,
                    liveness,
                    admission.ConnectionId
                );
                return admission.SentRevision;
            }
        );
    }

    internal ValueTask AbandonAdmissionAsync(RoutingId routingId, Admitting admission) =>
        EndAdmissionAsync(routingId, admission, () => admission.KnownRevision);

    // The end of the peer's connection, or of the listener, has already ended an admission
    // that is no longer marked. Otherwise the peer gets the update it missed meanwhile.
    private async ValueTask EndAdmissionAsync(
        RoutingId routingId,
        Admitting admission,
        Func<ulong> readKnownRevision
    )
    {
        var (router, maximumMessageBytes, missed) = await _lane
            .RunAsync(() =>
            {
                if (
                    !_admitting.TryGetValue(routingId, out var latest)
                    || latest.ConnectionId != admission.ConnectionId
                )
                    return default;
                var knownRevision = readKnownRevision();
                if (!ReferenceEquals(latest, admission))
                    return default;
                _admitting.Remove(routingId);
                return
                    knownRevision != _revision
                    && _peers.TryGetValue(routingId, out var peer)
                    && peer.ConnectionId == admission.ConnectionId
                    ? (_router, peer.NormalizedEffectiveMaxMessageBytes, ReadOnLane())
                    : default;
            })
            .ConfigureAwait(false);
        if (router is not null)
            PushUpdate(router, routingId, maximumMessageBytes, missed);
    }

    internal ValueTask RemovePeerAsync(RoutingId routingId) =>
        _lane.RunAsync(() =>
        {
            _peers.Remove(routingId);
            _admitting.Remove(routingId);
        });

    internal ValueTask<(bool Found, uint MaximumMessageBytes)> ObserveReceivedRecordAsync(
        RoutingId routingId,
        ulong connectionId
    ) =>
        _lane.RunAsync(() =>
        {
            var found = _peers.TryGetValue(routingId, out var peer);
            if (found && peer!.ConnectionId == connectionId)
                peer.Liveness.RecordReceived(_time.GetTimestamp());
            if (_admitting.TryGetValue(routingId, out var admitting))
                return (true, admitting.MaximumMessageBytes);
            return found ? (true, peer!.NormalizedEffectiveMaxMessageBytes) : (false, 0u);
        });

    internal ValueTask AcceptLivenessAckAsync(
        RoutingId routingId,
        ulong connectionId,
        ulong probeId
    ) =>
        _lane.RunAsync(() =>
        {
            if (
                !_peers.TryGetValue(routingId, out var peer)
                || peer.ConnectionId != connectionId
                || !peer.Liveness.Acknowledge(probeId, _time.GetTimestamp())
            )
                return;
            Interlocked.Increment(ref _livenessAckCount);
        });

    internal void RecordLivenessProbe(RoutingId routingId)
    {
        _ = routingId;
        Interlocked.Increment(ref _receivedLivenessProbeCount);
    }

    internal async ValueTask<TimeSpan> TickLivenessAsync(
        IRouterSocket router,
        IZLinkBackendSocketPoller receiveOwner,
        CancellationToken cancellationToken
    )
    {
        var now = _time.GetTimestamp();
        var (probes, expired, nextWait) = await _lane
            .RunAsync(() => PrepareLivenessTick(now))
            .ConfigureAwait(false);
        await receiveOwner.ResumeAsync().ConfigureAwait(false);
        foreach (var routingId in expired)
        {
            try
            {
                ZLinkManagedMeshNode.DisconnectPhysicalPeer(router, routingId);
            }
            catch (Exception exception)
            {
                errorSink.ReportRuntimeTaskException(
                    $"client-server-dispatch:{ChannelName}",
                    exception
                );
            }
        }
        foreach (var probe in probes)
            ZLinkUnawaitedSubmit.Observe(
                SendLivenessProbeAsync(router, probe.RoutingId, probe.ProbeId, cancellationToken),
                nameof(TickLivenessAsync),
                errorSink
            );
        return nextWait;
    }

    private async ValueTask SendLivenessProbeAsync(
        IRouterSocket router,
        RoutingId routingId,
        ulong probeId,
        CancellationToken cancellationToken
    )
    {
        await SendOwnedAsync(
                router,
                routingId,
                ZLinkClientServerControlProtocol.EncodeLivenessProbe(probeId),
                cancellationToken
            )
            .ConfigureAwait(false);
        Interlocked.Increment(ref _livenessProbeCount);
    }

    private void PushUpdate(Snapshot snapshot)
    {
        var (router, peers) = AwaitStateLane(_lane.RunAsync(GetPushUpdateTargets));
        if (router is null)
            return;
        foreach (var peer in peers)
            PushUpdate(router, peer.RoutingId, peer.MaximumMessageBytes, snapshot);
    }

    private void PushUpdate(
        IRouterSocket router,
        RoutingId routingId,
        uint maximumMessageBytes,
        Snapshot snapshot
    ) =>
        ZLinkUnawaitedSubmit.Observe(
            SendOwnedAsync(
                router,
                routingId,
                ZLinkClientServerControlProtocol.EncodeUpdate(
                    ToAdmission(snapshot) with
                    {
                        NormalizedEffectiveMaxMessageBytes = maximumMessageBytes,
                    }
                ),
                CancellationToken.None
            ),
            nameof(PushUpdate),
            errorSink
        );

    private Snapshot ReadOnLane() => new(_revision, _weight, _state, AdvertisedEndpoint);

    private Snapshot MarkDrainingOnLane()
    {
        _revision++;
        _weight = 0;
        _state = ZLinkFrameworkRuntimeState.Draining;
        return ReadOnLane();
    }

    private Snapshot SetLifecycleStateOnLane(ZLinkFrameworkRuntimeState state)
    {
        _revision++;
        _state = state;
        _weight = state == ZLinkFrameworkRuntimeState.Serving ? _servingWeight : 0;
        return ReadOnLane();
    }

    private Snapshot SetWeightOnLane(int weight)
    {
        if (_state != ZLinkFrameworkRuntimeState.Serving)
            throw new ZLinkConfigurationException(
                $"ClientServer Server '{ChannelName}' is not serving."
            );
        _revision = checked(_revision + 1);
        _weight = weight;
        _servingWeight = weight;
        return ReadOnLane();
    }

    private (
        (RoutingId RoutingId, ulong ProbeId)[] Probes,
        RoutingId[] Expired,
        TimeSpan NextWait
    ) PrepareLivenessTick(long now)
    {
        List<(RoutingId RoutingId, ulong ProbeId)> probes = [];
        List<RoutingId> expired = [];
        var nextWait = Timeout.InfiniteTimeSpan;
        foreach (var (key, peer) in _peers.ToArray())
        {
            if (_admitting.ContainsKey(key))
                continue;
            if (peer.Liveness.IsExpired(now))
            {
                _peers.Remove(key);
                expired.Add(peer.RoutingId);
                continue;
            }
            if (peer.Liveness.TryGetProbe(now, out var probeId))
                probes.Add((peer.RoutingId, probeId));
            var remaining = peer.Liveness.TimeUntilNextActivity(now);
            if (nextWait == Timeout.InfiniteTimeSpan || remaining < nextWait)
                nextWait = remaining;
        }
        return ([.. probes], [.. expired], nextWait);
    }

    private (
        IRouterSocket? Router,
        (RoutingId RoutingId, uint MaximumMessageBytes)[] Peers
    ) GetPushUpdateTargets() =>
        (
            _router,
            _peers
                .Values.Where(peer => !_admitting.ContainsKey(peer.RoutingId))
                .Select(static peer =>
                    (peer.RoutingId, peer.NormalizedEffectiveMaxMessageBytes)
                )
                .ToArray()
        );

    internal ZLinkClientServerControlProtocol.Admission ToAdmission(Snapshot snapshot) =>
        new(
            ChannelName.Value,
            ServerRid,
            LifecycleGeneration,
            snapshot.Revision,
            snapshot.Weight,
            snapshot.State,
            SecurityIdentity,
            NormalizedEffectiveMaxMessageBytes,
            snapshot.AdvertisedEndpoint
        );

    private static async ValueTask SendOwnedAsync(
        IRouterSocket router,
        RoutingId routingId,
        Message message,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await router
                .Send(routingId)
                .Message(message)
                .Async(cancellationToken)
                .EnsureAcceptedAsync()
                .ConfigureAwait(false);
        }
        finally
        {
            message.Dispose();
        }
    }

    internal readonly record struct Snapshot(
        ulong Revision,
        int Weight,
        ZLinkFrameworkRuntimeState State,
        string AdvertisedEndpoint
    );

    internal sealed class Admitting(
        ulong connectionId,
        uint maximumMessageBytes,
        ulong knownRevision
    )
    {
        internal ulong ConnectionId { get; } = connectionId;
        internal uint MaximumMessageBytes { get; } = maximumMessageBytes;

        // The revision that the peer has when no admission reply reaches it.
        internal ulong KnownRevision { get; } = knownRevision;
        internal ulong SentRevision { get; set; }
    }

    private sealed class Peer(
        RoutingId routingId,
        uint normalizedEffectiveMaxMessageBytes,
        ZLinkServiceLiveness liveness,
        ulong connectionId
    )
    {
        internal RoutingId RoutingId { get; } = routingId;
        internal uint NormalizedEffectiveMaxMessageBytes { get; } =
            normalizedEffectiveMaxMessageBytes;
        internal ZLinkServiceLiveness Liveness { get; } = liveness;
        internal ulong ConnectionId { get; } = connectionId;
    }
}
