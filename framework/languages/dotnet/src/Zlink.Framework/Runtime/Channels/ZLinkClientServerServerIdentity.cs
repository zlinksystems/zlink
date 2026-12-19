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
    private const int DrainingBit = int.MinValue;
    private const int FencedBit = 1 << 30;
    private const int ActiveCountMask = (1 << 30) - 1;
    private readonly TimeProvider _time = time;
    private readonly ZLinkStateLane _lane = new();
    private readonly Dictionary<RoutingId, Peer> _peers = [];
    private ulong _revision = 1;
    private int _weight = weight;
    private int _servingWeight = weight;
    private bool _fenced;
    private ZLinkFrameworkRuntimeState _state = ZLinkFrameworkRuntimeState.Serving;
    private IRouterSocket? _router;
    private int _workState;
    private TaskCompletionSource? _workDrained;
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

    internal bool IsFenced => (Volatile.Read(ref _workState) & FencedBit) != 0;
    internal bool IsDraining => (Volatile.Read(ref _workState) & DrainingBit) != 0;

    internal bool TryBeginAcceptedWork()
    {
        while (true)
        {
            var current = Volatile.Read(ref _workState);
            if ((current & (DrainingBit | FencedBit)) != 0)
                return false;
            if (Interlocked.CompareExchange(ref _workState, current + 1, current) == current)
                return true;
        }
    }

    internal void EndAcceptedWork()
    {
        var next = Interlocked.Decrement(ref _workState);
        if ((next & ActiveCountMask) == 0 && (next & DrainingBit) != 0)
            Volatile.Read(ref _workDrained)?.TrySetResult();
    }

    internal Task WaitForAcceptedWorkAsync()
    {
        if ((Volatile.Read(ref _workState) & ActiveCountMask) == 0)
            return Task.CompletedTask;
        var drained = EnsureWorkDrainedSource();
        if ((Volatile.Read(ref _workState) & ActiveCountMask) == 0)
            drained.TrySetResult();
        return drained.Task;
    }

    private TaskCompletionSource EnsureWorkDrainedSource()
    {
        var existing = Volatile.Read(ref _workDrained);
        if (existing is not null)
            return existing;
        var created = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        return Interlocked.CompareExchange(ref _workDrained, created, null) ?? created;
    }

    internal void OnOwnerAdmissionChanged(bool open)
    {
        if (!open)
            Interlocked.Or(ref _workState, FencedBit);
        else
            Interlocked.And(ref _workState, ~FencedBit);
        _ = _lane.TryPost(
            static state => state.Identity.ApplyFencedOnLane(state.Fenced),
            (Identity: this, Fenced: !open)
        );
    }

    internal ValueTask<int> GetAdmittedPeerCountAsync() => _lane.RunAsync(() => _peers.Count);

    internal ValueTask<Snapshot> ReadAsync() => _lane.RunAsync(ReadOnLane);

    internal async ValueTask<Snapshot> MarkDrainingAsync()
    {
        var (snapshot, changed) = await _lane.RunAsync(MarkDrainingOnLane).ConfigureAwait(false);
        if (changed)
        {
            PushUpdate(snapshot);
            SnapshotChanged?.Invoke(snapshot);
        }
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
            ApplyRouterWeightOnLane();
        });

    internal ValueTask DetachRouterAsync(IRouterSocket router) =>
        _lane.RunAsync(() =>
        {
            if (ReferenceEquals(_router, router))
                _router = null;
            _peers.Clear();
        });

    internal ValueTask AdmitPeerAsync(
        RoutingId routingId,
        uint normalizedEffectiveMaxMessageBytes,
        ulong connectionId
    )
    {
        var now = _time.GetTimestamp();
        return _lane.RunAsync(() =>
        {
            var liveness =
                _peers.TryGetValue(routingId, out var current)
                && current.ConnectionId == connectionId
                    ? current.Liveness
                    : new ZLinkServiceLiveness(now, _time);
            liveness.RecordReceived(now);
            _peers[routingId] = new Peer(
                routingId,
                normalizedEffectiveMaxMessageBytes,
                liveness,
                connectionId
            );
        });
    }

    internal ValueTask<(bool Found, uint MaximumMessageBytes)> ObserveReceivedRecordAsync(
        RoutingId routingId,
        ulong connectionId
    ) =>
        _lane.RunAsync(() =>
        {
            if (!_peers.TryGetValue(routingId, out var peer))
                return (false, 0u);
            if (peer.ConnectionId == connectionId)
                peer.Liveness.RecordReceived(_time.GetTimestamp());
            return (true, peer.NormalizedEffectiveMaxMessageBytes);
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
            ZLinkUnawaitedSubmit.Observe(
                SendOwnedAsync(
                    router,
                    peer.RoutingId,
                    ZLinkClientServerControlProtocol.EncodeUpdate(
                        ToAdmission(snapshot) with
                        {
                            NormalizedEffectiveMaxMessageBytes = peer.MaximumMessageBytes,
                        }
                    ),
                    CancellationToken.None
                ),
                nameof(PushUpdate),
                errorSink
            );
    }

    private Snapshot ReadOnLane() => new(_revision, _weight, _state, AdvertisedEndpoint);

    private (Snapshot Snapshot, bool Changed) MarkDrainingOnLane()
    {
        var drained = EnsureWorkDrainedSource();
        var previous = Interlocked.Or(ref _workState, DrainingBit);
        if ((previous & ActiveCountMask) == 0)
            drained.TrySetResult();
        if (_state == ZLinkFrameworkRuntimeState.Draining)
        {
            ApplyRouterWeightOnLane();
            return (ReadOnLane(), false);
        }
        _revision++;
        _weight = 0;
        _state = ZLinkFrameworkRuntimeState.Draining;
        ApplyRouterWeightOnLane();
        return (ReadOnLane(), true);
    }

    private Snapshot SetLifecycleStateOnLane(ZLinkFrameworkRuntimeState state)
    {
        if (state == ZLinkFrameworkRuntimeState.Serving)
        {
            Volatile.Write(ref _workDrained, null);
            Interlocked.And(ref _workState, ~DrainingBit);
        }
        else
        {
            var drained = EnsureWorkDrainedSource();
            var previous = Interlocked.Or(ref _workState, DrainingBit);
            if ((previous & ActiveCountMask) == 0)
                drained.TrySetResult();
        }
        _revision++;
        _state = state;
        _weight = EffectiveWeightOnLane();
        ApplyRouterWeightOnLane();
        return ReadOnLane();
    }

    private Snapshot SetWeightOnLane(int weight)
    {
        if (_state != ZLinkFrameworkRuntimeState.Serving)
            throw new ZLinkConfigurationException(
                $"ClientServer Server '{ChannelName}' is not serving."
            );
        _revision = checked(_revision + 1);
        _servingWeight = weight;
        _weight = EffectiveWeightOnLane();
        ApplyRouterWeightOnLane();
        return ReadOnLane();
    }

    private void ApplyFencedOnLane(bool fenced)
    {
        if (fenced)
            Interlocked.Or(ref _workState, FencedBit);
        else
            Interlocked.And(ref _workState, ~FencedBit);
        if (_fenced == fenced)
            return;
        _fenced = fenced;
        _weight = EffectiveWeightOnLane();
        ApplyRouterWeightOnLane();
    }

    private int EffectiveWeightOnLane() =>
        _fenced || _state != ZLinkFrameworkRuntimeState.Serving ? 0 : _servingWeight;

    private void ApplyRouterWeightOnLane()
    {
        if (_router is { } router)
            router.Options.PeerWeight = EffectiveWeightOnLane();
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
                .Values.Select(static peer =>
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
