using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Execution;

namespace Zlink.Framework.Runtime.Channels;

internal sealed class ZLinkClientServerServerIdentity(
    string channelName,
    RoutingId serverRid,
    ulong lifecycleGeneration,
    string securityIdentity,
    int weight,
    string advertisedEndpoint,
    string? boundEndpoint = null
)
{
    private const int DrainingBit = int.MinValue;
    private const int FencedBit = 1 << 30;
    private const int ActiveCountMask = (1 << 30) - 1;
    private readonly ZLinkStateLane _lane = new();
    private ulong _revision = 1;
    private int _weight = weight;
    private int _servingWeight = weight;
    private bool _fenced;
    private ZLinkFrameworkRuntimeState _state = ZLinkFrameworkRuntimeState.Serving;
    private IRouterSocket? _router;
    private Func<bool>? _ownerAdmissionReader;
    private int _workState;
    private TaskCompletionSource? _workDrained;

    internal event Action<Snapshot>? SnapshotChanged;

    internal ZLinkChannelName ChannelName { get; } =
        ZLinkChannelName.FromBoundary(channelName, nameof(channelName));
    internal RoutingId ServerRid { get; } = serverRid;
    internal string ServerRidHex { get; } = serverRid.ToHex();

    // Fixed at bind from the resolver (spec 04 §3.1); the listener record and every descriptor
    // read this one value.
    internal string AdvertisedEndpoint { get; } =
        ZLinkEndpointNotation.Normalize(advertisedEndpoint);
    internal string BoundEndpoint { get; } =
        ZLinkEndpointNotation.Normalize(boundEndpoint ?? advertisedEndpoint);
    internal ulong LifecycleGeneration { get; } = lifecycleGeneration;
    internal string SecurityIdentity { get; } = securityIdentity;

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
        var before = Volatile.Read(ref _workState);
        if ((before & DrainingBit) == 0 || (before & ActiveCountMask) == 0)
            return Task.CompletedTask;
        var drained = EnsureWorkDrainedSource();
        var after = Volatile.Read(ref _workState);
        if ((after & DrainingBit) == 0 || (after & ActiveCountMask) == 0)
        {
            drained.TrySetResult();
            return Task.CompletedTask;
        }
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

    internal void SyncOwnerAdmission(Func<bool> announcedAdmission)
    {
        Volatile.Write(ref _ownerAdmissionReader, announcedAdmission);
        UpdateFencedBit(announcedAdmission());
        // Spec 06-state-ownership-and-lanes: OwnerAdmissionChanged may be raised from
        // ZLinkLocationRuntime's state lane; dispatch to this identity's lane without
        // nesting two state lanes synchronously. SyncFencedOnLane reads the announced state
        // again, so a check that runs late applies the latest announcement.
        using (ExecutionContext.SuppressFlow())
        {
            ThreadPool.UnsafeQueueUserWorkItem(
                static identity =>
                    identity._lane.TryPost(static id => id.SyncFencedOnLane(), identity),
                this,
                preferLocal: false
            );
        }
    }

    private void UpdateFencedBit(bool open)
    {
        if (!open)
            Interlocked.Or(ref _workState, FencedBit);
        else
            Interlocked.And(ref _workState, ~FencedBit);
    }

    internal ValueTask<Snapshot> ReadAsync() => _lane.RunAsync(ReadOnLane);

    internal async ValueTask<Snapshot> MarkDrainingAsync()
    {
        var (snapshot, changed) = await _lane.RunAsync(MarkDrainingOnLane).ConfigureAwait(false);
        if (changed)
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
        SnapshotChanged?.Invoke(snapshot);
        return snapshot;
    }

    internal async ValueTask<Snapshot> SetWeightAsync(int weight)
    {
        ZLinkSocketConfig.ValidatePeerWeight(weight);
        var snapshot = await _lane.RunAsync(() => SetWeightOnLane(weight)).ConfigureAwait(false);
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
        });

    private Snapshot ReadOnLane() =>
        new(_revision, _weight, _state, AdvertisedEndpoint, DescriptorWeightOnLane());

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
            // Complete any prior WaitForAcceptedWorkAsync waiter before
            // clearing _workDrained so rolling back from Draining/Relocating to Serving
            // never strands an awaiting caller.
            var previousDrained = Interlocked.Exchange(ref _workDrained, null);
            Interlocked.And(ref _workState, ~DrainingBit);
            previousDrained?.TrySetResult();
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

    private void SyncFencedOnLane()
    {
        if (Volatile.Read(ref _ownerAdmissionReader) is { } reader)
            UpdateFencedBit(reader());
        var fenced = (Volatile.Read(ref _workState) & FencedBit) != 0;
        if (_fenced == fenced)
            return;
        _fenced = fenced;
        _weight = EffectiveWeightOnLane();
        ApplyRouterWeightOnLane();
    }

    // Spec ClientServer §4.2, §6, §8: execution-right closure zeroes only the ROUTER socket
    // weight; the published descriptor keeps the configured weight while Serving and 0 otherwise.
    private int DescriptorWeightOnLane() =>
        _state != ZLinkFrameworkRuntimeState.Serving ? 0 : _servingWeight;

    private int EffectiveWeightOnLane() =>
        _fenced || _state != ZLinkFrameworkRuntimeState.Serving ? 0 : _servingWeight;

    private void ApplyRouterWeightOnLane()
    {
        if (_router is { } router)
            router.Options.PeerWeight = EffectiveWeightOnLane();
    }

    internal readonly record struct Snapshot(
        ulong Revision,
        int Weight,
        ZLinkFrameworkRuntimeState State,
        string AdvertisedEndpoint,
        int DescriptorWeight
    );
}
