using System.Globalization;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Protocol.ServiceWire;

namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// One lease per framework runtime instance. Location rows are live only
/// while their owner's lease is live.
/// </summary>
internal sealed record ZLinkOwnerLease(
    string OwnerId,
    RoutingId NodeRid,
    DateTimeOffset LeaseExpiresAt,
    DateTimeOffset UpdatedAt
)
{
    public long LeaseGeneration { get; init; }
}

/// <summary>
/// Single-process store for local development, unit tests, and sample smoke
/// tests. It backs the complete location store contract in one instance,
/// which satisfies the contract requirement that location
/// rows and owner leases share one physical store. Never use it for
/// production topologies where processes must share location data.
/// </summary>
internal partial class ZLinkInMemoryLocationStore : IZLinkLocationRepository
{
    public Func<ZLinkAuthorityKey, string?, ValueTask>? AuthorityObservedAsync { get; set; }

    private readonly ZLinkStateLane _lane = new();
    private readonly TimeProvider _time;
    private readonly TimeSpan _ownerLeaseFencingMargin;
    private readonly ZLinkOwnerLeaseReleaseWait _ownerLeaseReleaseWait;
    internal ZLinkOwnerLeaseReleaseWait OwnerLeaseReleaseWaitTestAccess => _ownerLeaseReleaseWait;
    private readonly Dictionary<string, ZLinkOwnerLease> _leases = [];
    private long _ownerLeaseGeneration;
    private readonly RowTable<ZLinkMeshNodeDescriptor> _meshNodes = new();
    private readonly RowTable<ZLinkClientServerServerDescriptor> _clientServers = new();
    private readonly RowTable<ZLinkFanoutPublisherDescriptor> _fanoutPublishers = new();
    private readonly Dictionary<string, ulong> _meshNodeStamps = new(StringComparer.Ordinal);
    private readonly Dictionary<
        string,
        (ZLinkRelocationReplyRow Row, DateTimeOffset ExpiresAt)
    > _relocationReplies = new(StringComparer.Ordinal);

    public ZLinkInMemoryLocationStore(
        TimeProvider? timeProvider = null,
        TimeSpan? ownerLeaseFencingMargin = null
    )
    {
        _time = timeProvider ?? TimeProvider.System;
        _ownerLeaseFencingMargin = ownerLeaseFencingMargin ?? TimeSpan.FromSeconds(5);
        _ownerLeaseReleaseWait = new ZLinkOwnerLeaseReleaseWait(_time);
    }

    public ValueTask<ZLinkLocationWriteResult> UpdateMeshNodeAsync(
        ZLinkMeshNodeDescriptor descriptor,
        ZLinkLocationWriteIntent intent,
        CancellationToken cancellationToken = default
    )
    {
        ValidateMeshNodeDescriptor(descriptor);
        descriptor = CanonicalizeMeshNodeDescriptor(descriptor);
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkLocationWriteResult>(() =>
        {
            var now = _time.GetUtcNow();
            var owner = new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration);
            if (!MatchesLiveOwnerLease(owner, now))
                return ZLinkLocationWriteResult.IgnoredStale;

            var key = ZLinkLocationKeyCodec.EncodeMeshNodeKey(
                new ZLinkMeshNodeDescriptorKey(descriptor.MeshName, descriptor.Rid)
            );
            var exists = _meshNodes.Rows.TryGetValue(key, out var current);
            var isNewClaim =
                intent
                is ZLinkLocationWriteIntent.NewClaim
                    or ZLinkLocationWriteIntent.FixedRidNewClaim;
            ZLinkLocationOwnerToken? releaseWaitToken = null;
            if (exists)
            {
                releaseWaitToken = new ZLinkLocationOwnerToken(
                    current!.OwnerId,
                    current.LeaseGeneration
                );
                _ownerLeaseReleaseWait.ForgetIfTokenChanged(key, releaseWaitToken);
            }
            else
                _ownerLeaseReleaseWait.ForgetIfTokenChanged(key, null);
            var currentOwnerLive =
                exists
                && MatchesLiveOwnerLease(
                    new ZLinkLocationOwnerToken(current!.OwnerId, current.LeaseGeneration),
                    now
                );
            if (isNewClaim && currentOwnerLive)
                _ownerLeaseReleaseWait.ForgetIfTokenMatches(key, releaseWaitToken);
            _meshNodes.Generations.TryGetValue(key, out var last);
            if (
                exists
                && intent
                    is ZLinkLocationWriteIntent.NewClaim
                        or ZLinkLocationWriteIntent.FixedRidNewClaim
                        or ZLinkLocationWriteIntent.Renew
                && ZLinkLocationDescriptorComparison.SameExceptWriteTime(
                    WithCurrentPlacementCapacity(current!),
                    WithCurrentPlacementCapacity(descriptor)
                )
            )
                return ZLinkLocationWriteResult.Stored(last, current!.UpdatedAt);
            if (isNewClaim && currentOwnerLive)
                return ZLinkLocationWriteResult.RejectedConflict;
            if (
                isNewClaim
                && exists
                && !_ownerLeaseReleaseWait.HasElapsed(
                    key,
                    new ZLinkLocationOwnerToken(current!.OwnerId, current.LeaseGeneration),
                    _ownerLeaseFencingMargin
                )
            )
                return ZLinkLocationWriteResult.ReleaseWaitPending;
            if (
                intent == ZLinkLocationWriteIntent.FixedRidNewClaim
                && !exists
                && !_ownerLeaseReleaseWait.HasElapsed(key, null, _ownerLeaseFencingMargin)
            )
                return ZLinkLocationWriteResult.ReleaseWaitPending;
            if (intent == ZLinkLocationWriteIntent.Takeover && currentOwnerLive)
                return ZLinkLocationWriteResult.IgnoredStale;
            if (intent == ZLinkLocationWriteIntent.Renew)
            {
                if (
                    !exists
                    || current!.OwnerId != descriptor.OwnerId
                    || current.LeaseGeneration > descriptor.LeaseGeneration
                    || current.LifecycleGeneration != descriptor.LifecycleGeneration
                    || !MeshNodeImmutableFieldsEqual(current, descriptor)
                    || descriptor.DescriptorRevision <= current.DescriptorRevision
                )
                    return ZLinkLocationWriteResult.IgnoredStale;
            }
            var generation = intent == ZLinkLocationWriteIntent.Renew ? last : checked(last + 1);
            _meshNodes.Generations[key] = generation;
            _meshNodes.Rows[key] = WithCurrentPlacementCapacity(
                descriptor with
                {
                    UpdatedAt = now,
                }
            );
            BumpMeshNodeStamp(descriptor.MeshName);
            _ownerLeaseReleaseWait.ForgetIfTokenMatches(key, releaseWaitToken);
            return ZLinkLocationWriteResult.Stored(generation, now);
        });
    }

    public ValueTask<ZLinkLocationWriteStatus> RemoveMeshNodeAsync(
        ZLinkMeshNodeDescriptorKey key,
        ZLinkLocationOwnerToken owner,
        CancellationToken cancellationToken = default
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var canonicalKey = ZLinkLocationKeyCodec.EncodeMeshNodeKey(key);
        return _lane.RunAsync<ZLinkLocationWriteStatus>(() =>
        {
            if (
                !_meshNodes.Rows.TryGetValue(canonicalKey, out var row)
                || row.OwnerId != owner.OwnerId
                || row.LeaseGeneration != owner.LeaseGeneration
            )
                return ZLinkLocationWriteStatus.IgnoredStale;

            _meshNodes.Rows.Remove(canonicalKey);
            BumpMeshNodeStamp(key.MeshName);
            _ownerLeaseReleaseWait.ForgetIfTokenMatches(
                canonicalKey,
                new ZLinkLocationOwnerToken(row.OwnerId, row.LeaseGeneration)
            );
            return ZLinkLocationWriteStatus.Stored;
        });
    }

    public ValueTask<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> ListMeshNodesAsync(
        string meshName,
        ZLinkPageRequest page,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshName);
        var pageSize = ZLinkPageRequestPolicy.Normalize(page).PageSize;
        var offset =
            page.ContinuationToken is { } token
            && int.TryParse(token, NumberStyles.None, CultureInfo.InvariantCulture, out var parsed)
            && parsed >= 0
                ? parsed
            : page.ContinuationToken is null ? 0
            : throw new ArgumentException(
                "The MeshNode continuation token is invalid.",
                nameof(page)
            );
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkLocationPage<ZLinkMeshNodeDescriptor>>(() =>
        {
            var rows = _meshNodes
                .Rows.Values.Where(row =>
                    string.Equals(row.MeshName, meshName, StringComparison.Ordinal)
                )
                .Select(WithCurrentPlacementCapacity)
                .OrderBy(static row => row.Rid.ToString(), StringComparer.Ordinal)
                .ToArray();
            var items = rows.Skip(offset).Take(pageSize).ToArray();
            var nextOffset = offset + items.Length;
            return new ZLinkLocationPage<ZLinkMeshNodeDescriptor>(
                items,
                nextOffset < rows.Length ? nextOffset.ToString(CultureInfo.InvariantCulture) : null
            );
        });
    }

    public ValueTask<ZLinkLocationWriteResult> UpdateClientServerAsync(
        ZLinkClientServerServerDescriptor descriptor,
        ZLinkLocationWriteIntent intent,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(descriptor.ChannelName);
        ArgumentException.ThrowIfNullOrWhiteSpace(descriptor.Endpoint);
        ArgumentException.ThrowIfNullOrWhiteSpace(descriptor.OwnerId);
        if (
            descriptor.ServerRid.Size == 0
            || descriptor.LifecycleGeneration == 0
            || descriptor.DescriptorRevision == 0
            || descriptor.Weight is < 0 or > ZLinkSocketConfig.MaximumPeerWeight
        )
            throw new ArgumentOutOfRangeException(nameof(descriptor));
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkLocationWriteResult>(() =>
        {
            var now = _time.GetUtcNow();
            var owner = new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration);
            if (!MatchesLiveOwnerLease(owner, now))
                return ZLinkLocationWriteResult.IgnoredStale;

            var key = ClientServerKey(descriptor.ChannelName, descriptor.ServerRid);
            var exists = _clientServers.Rows.TryGetValue(key, out var current);
            var currentOwnerLive =
                exists
                && MatchesLiveOwnerLease(
                    new ZLinkLocationOwnerToken(current!.OwnerId, current.LeaseGeneration),
                    now
                );
            if (intent == ZLinkLocationWriteIntent.NewClaim && currentOwnerLive)
                return ZLinkLocationWriteResult.RejectedConflict;
            if (intent == ZLinkLocationWriteIntent.Takeover && currentOwnerLive)
                return ZLinkLocationWriteResult.IgnoredStale;
            if (
                intent == ZLinkLocationWriteIntent.Renew
                && (
                    !exists
                    || current!.OwnerId != descriptor.OwnerId
                    || current.LeaseGeneration > descriptor.LeaseGeneration
                    || current.LifecycleGeneration != descriptor.LifecycleGeneration
                    || current.Endpoint != descriptor.Endpoint
                    || current.SecurityIdentity != descriptor.SecurityIdentity
                    || descriptor.DescriptorRevision <= current.DescriptorRevision
                )
            )
                return ZLinkLocationWriteResult.IgnoredStale;

            _clientServers.Generations.TryGetValue(key, out var last);
            var generation = intent == ZLinkLocationWriteIntent.Renew ? last : checked(last + 1);
            _clientServers.Generations[key] = generation;
            _clientServers.Rows[key] = descriptor with { UpdatedAt = now };
            return ZLinkLocationWriteResult.Stored(generation, now);
        });
    }

    public ValueTask<ZLinkLocationWriteStatus> RemoveClientServerAsync(
        ZLinkClientServerServerDescriptorKey key,
        ZLinkLocationOwnerToken owner,
        CancellationToken cancellationToken = default
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkLocationWriteStatus>(() =>
        {
            var encoded = ClientServerKey(key.ChannelName, key.ServerRid);
            if (
                !_clientServers.Rows.TryGetValue(encoded, out var current)
                || current.OwnerId != owner.OwnerId
                || current.LeaseGeneration != owner.LeaseGeneration
            )
                return ZLinkLocationWriteStatus.IgnoredStale;
            _clientServers.Rows.Remove(encoded);
            return ZLinkLocationWriteStatus.Stored;
        });
    }

    public ValueTask<ZLinkLocationPage<ZLinkClientServerServerDescriptor>> ListClientServersAsync(
        string channelName,
        ZLinkPageRequest page,
        CancellationToken cancellationToken = default
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkLocationPage<ZLinkClientServerServerDescriptor>>(() =>
        {
            var pageSize = ZLinkPageRequestPolicy.Normalize(page).PageSize;
            var offset =
                page.ContinuationToken is { } token && int.TryParse(token, out var parsed)
                    ? parsed
                    : 0;
            var rows = _clientServers
                .Rows.Values.Where(row =>
                    StringComparer.Ordinal.Equals(row.ChannelName, channelName)
                )
                .OrderBy(static row => row.ServerRid, ZLinkRoutingIdOrder.Instance)
                .ToArray();
            var items = rows.Skip(offset).Take(pageSize).ToArray();
            var next =
                offset + items.Length < rows.Length
                    ? (offset + items.Length).ToString(CultureInfo.InvariantCulture)
                    : null;
            return new ZLinkLocationPage<ZLinkClientServerServerDescriptor>(items, next);
        });
    }

    private static string ClientServerKey(string channelName, RoutingId rid) =>
        $"{channelName}\u001f{rid.ToHex()}";

    public ValueTask<ZLinkLocationWriteResult> UpdateFanoutPublisherAsync(
        ZLinkFanoutPublisherDescriptor descriptor,
        ZLinkLocationWriteIntent intent,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(descriptor.ChannelName);
        ArgumentException.ThrowIfNullOrWhiteSpace(descriptor.Endpoint);
        ArgumentException.ThrowIfNullOrWhiteSpace(descriptor.OwnerId);
        if (
            descriptor.PublisherRid.Size == 0
            || descriptor.LifecycleGeneration == 0
            || descriptor.DescriptorRevision == 0
        )
            throw new ArgumentOutOfRangeException(nameof(descriptor));
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkLocationWriteResult>(() =>
        {
            var now = _time.GetUtcNow();
            var owner = new ZLinkLocationOwnerToken(descriptor.OwnerId, descriptor.LeaseGeneration);
            if (!MatchesLiveOwnerLease(owner, now))
                return ZLinkLocationWriteResult.IgnoredStale;

            var key = FanoutKey(descriptor.ChannelName, descriptor.PublisherRid);
            var exists = _fanoutPublishers.Rows.TryGetValue(key, out var current);
            var currentOwnerLive =
                exists
                && MatchesLiveOwnerLease(
                    new ZLinkLocationOwnerToken(current!.OwnerId, current.LeaseGeneration),
                    now
                );
            if (intent == ZLinkLocationWriteIntent.NewClaim && currentOwnerLive)
                return ZLinkLocationWriteResult.RejectedConflict;
            if (intent == ZLinkLocationWriteIntent.Takeover && currentOwnerLive)
                return ZLinkLocationWriteResult.IgnoredStale;
            if (
                intent == ZLinkLocationWriteIntent.Renew
                && (
                    !exists
                    || current!.OwnerId != descriptor.OwnerId
                    || current.LeaseGeneration > descriptor.LeaseGeneration
                    || current.LifecycleGeneration != descriptor.LifecycleGeneration
                    || current.Endpoint != descriptor.Endpoint
                    || current.SecurityIdentity != descriptor.SecurityIdentity
                    || descriptor.DescriptorRevision <= current.DescriptorRevision
                )
            )
                return ZLinkLocationWriteResult.IgnoredStale;

            _fanoutPublishers.Generations.TryGetValue(key, out var last);
            var generation = intent == ZLinkLocationWriteIntent.Renew ? last : checked(last + 1);
            _fanoutPublishers.Generations[key] = generation;
            _fanoutPublishers.Rows[key] = descriptor with { UpdatedAt = now };
            return ZLinkLocationWriteResult.Stored(generation, now);
        });
    }

    public ValueTask<ZLinkLocationWriteStatus> RemoveFanoutPublisherAsync(
        ZLinkFanoutPublisherDescriptorKey key,
        ZLinkLocationOwnerToken owner,
        CancellationToken cancellationToken = default
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkLocationWriteStatus>(() =>
        {
            var encoded = FanoutKey(key.ChannelName, key.PublisherRid);
            if (
                !_fanoutPublishers.Rows.TryGetValue(encoded, out var current)
                || current.OwnerId != owner.OwnerId
                || current.LeaseGeneration != owner.LeaseGeneration
            )
                return ZLinkLocationWriteStatus.IgnoredStale;
            _fanoutPublishers.Rows.Remove(encoded);
            return ZLinkLocationWriteStatus.Stored;
        });
    }

    public ValueTask<ZLinkLocationPage<ZLinkFanoutPublisherDescriptor>> ListFanoutPublishersAsync(
        string channelName,
        ZLinkPageRequest page,
        CancellationToken cancellationToken = default
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkLocationPage<ZLinkFanoutPublisherDescriptor>>(() =>
        {
            var pageSize = ZLinkPageRequestPolicy.Normalize(page).PageSize;
            var offset =
                page.ContinuationToken is { } token && int.TryParse(token, out var parsed)
                    ? parsed
                    : 0;
            var rows = _fanoutPublishers
                .Rows.Values.Where(row =>
                    StringComparer.Ordinal.Equals(row.ChannelName, channelName)
                )
                .OrderBy(static row => row.PublisherRid, ZLinkRoutingIdOrder.Instance)
                .ToArray();
            var items = rows.Skip(offset).Take(pageSize).ToArray();
            var next =
                offset + items.Length < rows.Length
                    ? (offset + items.Length).ToString(CultureInfo.InvariantCulture)
                    : null;
            return new ZLinkLocationPage<ZLinkFanoutPublisherDescriptor>(items, next);
        });
    }

    private static string FanoutKey(string channelName, RoutingId rid) =>
        $"{channelName}\u001f{rid.ToHex()}";

    private ZLinkMeshNodeDescriptor WithCurrentPlacementCapacity(ZLinkMeshNodeDescriptor descriptor)
    {
        var key = new ZLinkMeshNodeDescriptorKey(descriptor.MeshName, descriptor.Rid);
        var actorActive = PlacementCapacityUsage(
            _activePlacementCapacity,
            key,
            ZLinkPlacementObjectKind.Actor
        );
        var actorReserved = PlacementCapacityUsage(
            _pendingPlacementCapacity,
            key,
            ZLinkPlacementObjectKind.Actor
        );
        var spotActive = PlacementCapacityUsage(
            _activePlacementCapacity,
            key,
            ZLinkPlacementObjectKind.UserSpot,
            ZLinkPlacementObjectKind.InstanceSpot
        );
        var spotReserved = PlacementCapacityUsage(
            _pendingPlacementCapacity,
            key,
            ZLinkPlacementObjectKind.UserSpot,
            ZLinkPlacementObjectKind.InstanceSpot
        );
        var spotTypes = descriptor
            .ObjectCapabilities.Where(static capability =>
                capability.ObjectKind
                    is ZLinkPlacementObjectKind.UserSpot
                        or ZLinkPlacementObjectKind.InstanceSpot
            )
            .Select(capability =>
            {
                var typeKey = new PlacementCapacityKey(
                    key,
                    capability.ObjectKind,
                    capability.StableType
                );
                return new ZLinkSpotTypeCapacity(
                    capability.ObjectKind,
                    capability.StableType,
                    checked((int)_activePlacementCapacity.GetValueOrDefault(typeKey)),
                    checked((int)_pendingPlacementCapacity.GetValueOrDefault(typeKey)),
                    capability.Limit
                );
            })
            .ToArray();
        return descriptor with
        {
            Capacity = new ZLinkPlacementCapacity(
                descriptor.Capacity.Actors with
                {
                    Active = checked((int)actorActive),
                    Reserved = checked((int)actorReserved),
                },
                descriptor.Capacity.Spots with
                {
                    Active = checked((int)spotActive),
                    Reserved = checked((int)spotReserved),
                },
                spotTypes
            ),
        };
    }

    private static bool MeshNodeImmutableFieldsEqual(
        ZLinkMeshNodeDescriptor current,
        ZLinkMeshNodeDescriptor incoming
    ) =>
        current.MeshName == incoming.MeshName
        && current.Rid == incoming.Rid
        && current.LifecycleGeneration == incoming.LifecycleGeneration
        && (
            current.Endpoint == incoming.Endpoint
            || current.State == ZLinkFrameworkRuntimeState.Preparing
                && current.Endpoint.Length == 0
                && incoming.Endpoint.Length > 0
        )
        && current.SecurityIdentity == incoming.SecurityIdentity
        && current.OwnerId == incoming.OwnerId
        && current.LeaseGeneration <= incoming.LeaseGeneration
        && current.ApplicationVersion == incoming.ApplicationVersion
        && current.ObjectRole == incoming.ObjectRole
        && current
            .ChannelWeights.Keys.ToHashSet(StringComparer.Ordinal)
            .SetEquals(incoming.ChannelWeights.Keys)
        && current.ObjectCapabilities.SequenceEqual(incoming.ObjectCapabilities)
        && current.Capacity.Actors.Limit == incoming.Capacity.Actors.Limit
        && current.Capacity.Spots.Limit == incoming.Capacity.Spots.Limit;

    private static ZLinkMeshNodeDescriptor CanonicalizeMeshNodeDescriptor(
        ZLinkMeshNodeDescriptor descriptor
    ) =>
        descriptor with
        {
            ChannelWeights = descriptor
                .ChannelWeights.OrderBy(static pair => pair.Key, Utf8StringComparer.Instance)
                .ToDictionary(
                    static pair => pair.Key,
                    static pair => pair.Value,
                    StringComparer.Ordinal
                ),
            ObjectCapabilities = descriptor
                .ObjectCapabilities.OrderBy(static capability => capability.ObjectKind)
                .ThenBy(static capability => capability.StableType, Utf8StringComparer.Instance)
                .ToArray(),
        };

    private static void ValidateMeshNodeDescriptor(ZLinkMeshNodeDescriptor descriptor)
    {
        ArgumentNullException.ThrowIfNull(descriptor);
        ValidateUtf8Value(descriptor.MeshName, nameof(descriptor.MeshName));
        if (
            descriptor.Rid.IsEmpty
            || descriptor.LifecycleGeneration == 0
            || descriptor.DescriptorRevision == 0
            || descriptor.ApplicationVersion < 0
            || descriptor.ChannelWeights is null
            || string.IsNullOrWhiteSpace(descriptor.OwnerId)
            || descriptor.LeaseGeneration <= 0
            || !Enum.IsDefined(descriptor.State)
            || !Enum.IsDefined(descriptor.ObjectRole)
            || descriptor.PlacementWeight
                is < 0
                    or > ZLinkSpotNodeRegistration.MaximumPlacementWeight
            || !IsValidCapacity(descriptor.Capacity.Actors)
            || !IsValidCapacity(descriptor.Capacity.Spots)
            || descriptor.Capacity.SpotTypes is null
            || descriptor.ActivationConcurrency is not { Active: >= 0, Limit: > 0 }
            || descriptor.ActivationConcurrency.Active > descriptor.ActivationConcurrency.Limit
            || descriptor.ObjectCapabilities is null
            || descriptor.ObjectCapabilities.Count
                > ServiceWireValidator.BOUNDS.statefulCapabilityVectorItemsMax
            || descriptor.ObjectRole != ZLinkMeshNodeObjectRole.Server
                && descriptor.ObjectCapabilities.Count != 0
        )
            throw new ArgumentException("The MeshNode descriptor is invalid.", nameof(descriptor));
        foreach (var (channelName, weight) in descriptor.ChannelWeights)
        {
            ValidateUtf8Value(channelName, "ChannelName");
            if (weight is < 0 or > ZLinkSocketConfig.MaximumPeerWeight)
                throw new ArgumentOutOfRangeException(
                    nameof(descriptor),
                    $"Channel weight must be non-negative and at most {ZLinkSocketConfig.MaximumPeerWeight}."
                );
        }
        if (descriptor.MaintenanceWave is { } wave)
            ValidateUtf8Value(wave, nameof(descriptor.MaintenanceWave));
        if (descriptor.ObjectRole == ZLinkMeshNodeObjectRole.Server)
            ValidateUtf8Value(
                descriptor.EntrySpotId
                    ?? throw new ArgumentException(
                        "Object Server descriptor EntrySpotId is required.",
                        nameof(descriptor)
                    ),
                nameof(descriptor.EntrySpotId)
            );
        else if (descriptor.EntrySpotId is not null)
            throw new ArgumentException(
                "Only an Object Server descriptor can publish EntrySpotId.",
                nameof(descriptor)
            );
        var identities = new HashSet<(ZLinkPlacementObjectKind, string)>();
        foreach (var capability in descriptor.ObjectCapabilities)
        {
            if (
                capability is null
                || !Enum.IsDefined(capability.ObjectKind)
                || !Enum.IsDefined(capability.Policy)
                || !identities.Add((capability.ObjectKind, capability.StableType))
                || capability.Policy == ZLinkObjectMaintenancePolicyKind.Snapshot
                    != capability.HasSnapshotAdapter
                || capability.Limit < 0
                || capability.ObjectKind == ZLinkPlacementObjectKind.Actor && capability.Limit != 0
                || capability.ObjectKind != ZLinkPlacementObjectKind.Actor
                    && capability.EntryAccepted
            )
                throw new ArgumentException(
                    "The MeshNode object capabilities are invalid.",
                    nameof(descriptor)
                );
            ValidateUtf8Value(capability.StableType, nameof(capability.StableType));
        }
        var expectedSpotTypes = descriptor
            .ObjectCapabilities.Where(static capability =>
                capability.ObjectKind
                    is ZLinkPlacementObjectKind.UserSpot
                        or ZLinkPlacementObjectKind.InstanceSpot
            )
            .Select(static capability =>
                (capability.ObjectKind, capability.StableType, capability.Limit)
            )
            .ToArray();
        if (descriptor.Capacity.SpotTypes.Count != expectedSpotTypes.Length)
            throw new ArgumentException(
                "The MeshNode Spot type capacity projection is invalid.",
                nameof(descriptor)
            );
        for (var index = 0; index < expectedSpotTypes.Length; index++)
        {
            var capacity = descriptor.Capacity.SpotTypes[index];
            var expected = expectedSpotTypes[index];
            if (
                capacity.ObjectKind != expected.ObjectKind
                || capacity.StableType != expected.StableType
                || capacity.Limit != expected.Limit
                || capacity.Active < 0
                || capacity.Reserved < 0
                || capacity.Limit > 0 && capacity.Active + (long)capacity.Reserved > capacity.Limit
            )
                throw new ArgumentException(
                    "The MeshNode Spot type capacity projection is invalid.",
                    nameof(descriptor)
                );
        }
    }

    private static bool IsValidCapacity(ZLinkPopulationCapacity capacity) =>
        capacity is { Active: >= 0, Reserved: >= 0, Limit: >= 0 }
        && (capacity.Limit == 0 || capacity.Active + (long)capacity.Reserved <= capacity.Limit);

    private static void ValidateUtf8Value(string value, string name)
    {
        var size = System.Text.Encoding.UTF8.GetByteCount(value);
        if (size is < 1 or > byte.MaxValue || value.Contains('\0'))
            throw new ArgumentException(
                $"{name} must be non-empty UTF-8 text of at most {byte.MaxValue} bytes without NUL.",
                name
            );
    }

    private sealed class Utf8StringComparer : IComparer<string>
    {
        internal static Utf8StringComparer Instance { get; } = new();

        public int Compare(string? left, string? right)
        {
            if (ReferenceEquals(left, right))
                return 0;
            if (left is null)
                return -1;
            if (right is null)
                return 1;
            return System
                .Text.Encoding.UTF8.GetBytes(left)
                .AsSpan()
                .SequenceCompareTo(System.Text.Encoding.UTF8.GetBytes(right));
        }
    }

    public ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
        string ownerId,
        TimeSpan leaseTtl,
        CancellationToken cancellationToken = default
    )
    {
        ValidateOwnerLeaseArguments(ownerId, leaseTtl);
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkOwnerLeaseClaimResult>(() =>
        {
            var now = _time.GetUtcNow();
            if (_leases.TryGetValue(ownerId, out var current) && current.LeaseExpiresAt > now)
                return new ZLinkOwnerLeaseClaimResult.Conflict();
            if (_ownerLeaseGeneration == long.MaxValue)
                return new ZLinkOwnerLeaseClaimResult.GenerationExhausted();

            var token = new ZLinkLocationOwnerToken(ownerId, ++_ownerLeaseGeneration);
            var expiresAt = now + leaseTtl;
            _leases[ownerId] = new ZLinkOwnerLease(ownerId, default, expiresAt, now)
            {
                LeaseGeneration = token.LeaseGeneration,
            };
            return new ZLinkOwnerLeaseClaimResult.Claimed(token, expiresAt, now);
        });
    }

    public ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
        string ownerId,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(ownerId);
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkOwnerLeaseReadResult>(() =>
        {
            var now = _time.GetUtcNow();
            if (!_leases.TryGetValue(ownerId, out var lease) || lease.LeaseExpiresAt <= now)
                return new ZLinkOwnerLeaseReadResult.Missing();
            return new ZLinkOwnerLeaseReadResult.Found(
                new ZLinkLocationOwnerToken(ownerId, lease.LeaseGeneration),
                lease.LeaseExpiresAt,
                now
            );
        });
    }

    public ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
        ZLinkLocationOwnerToken token,
        TimeSpan leaseTtl,
        CancellationToken cancellationToken = default
    )
    {
        ValidateOwnerLeaseArguments(token.OwnerId, leaseTtl);
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkOwnerLeaseRenewResult>(() =>
        {
            var now = _time.GetUtcNow();
            if (!MatchesLiveOwnerLease(token, now))
                return new ZLinkOwnerLeaseRenewResult.Stale();
            var current = _leases[token.OwnerId];
            var expiresAt = now + leaseTtl;
            _leases[token.OwnerId] = current with { LeaseExpiresAt = expiresAt, UpdatedAt = now };
            return new ZLinkOwnerLeaseRenewResult.Renewed(expiresAt, now);
        });
    }

    public ValueTask<ZLinkOwnerLeaseReleaseResult> ReleaseOwnerLeaseAsync(
        ZLinkLocationOwnerToken token,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(token.OwnerId);
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkOwnerLeaseReleaseResult>(() =>
        {
            if (!MatchesLiveOwnerLease(token, _time.GetUtcNow()))
                return ZLinkOwnerLeaseReleaseResult.Stale;
            _leases.Remove(token.OwnerId);
            return ZLinkOwnerLeaseReleaseResult.Released;
        });
    }

    public ValueTask<long> RemoveAllByOwnerAsync(
        ZLinkLocationOwnerToken owner,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(owner.OwnerId);
        if (owner.LeaseGeneration <= 0)
            throw new ArgumentOutOfRangeException(nameof(owner));
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<long>(() =>
        {
            if (!MatchesLiveOwnerLease(owner, _time.GetUtcNow()))
                return 0L;
            var owned = _authorities
                .Where(pair =>
                    pair.Value.OwnerId == owner.OwnerId
                    && pair.Value.OwnerLeaseGeneration == owner.LeaseGeneration
                )
                .ToArray();
            foreach (var pair in owned)
            {
                var row = pair.Value;
                AdjustAllocationCapacity(
                    row.Allocation.State == ZLinkPlacementAllocationState.Active
                        ? _activePlacementCapacity
                        : _pendingPlacementCapacity,
                    row.Allocation,
                    -1
                );
                RemoveCreationRequest(row);
                _authorities.Remove(pair.Key);
            }
            var removed = (long)owned.Length;
            return removed;
        });
    }

    public ValueTask<ulong?> GetMeshNodeChangeStampAsync(
        string meshName,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshName);
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ulong?>(() =>
        {
            _meshNodeStamps.TryGetValue(meshName, out var stamp);
            return stamp;
        });
    }

    private bool MatchesLiveOwnerLease(ZLinkLocationOwnerToken token, DateTimeOffset now) =>
        _leases.TryGetValue(token.OwnerId, out var lease)
        && lease.LeaseExpiresAt > now
        && lease.LeaseGeneration == token.LeaseGeneration;

    private static void ValidateOwnerLeaseArguments(string ownerId, TimeSpan leaseTtl)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(ownerId);
        if (leaseTtl <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(leaseTtl));
    }

    private void BumpMeshNodeStamp(string meshName)
    {
        _meshNodeStamps.TryGetValue(meshName, out var stamp);
        _meshNodeStamps[meshName] = stamp + 1;
    }

    private sealed class RowTable<TRow>
        where TRow : class
    {
        public Dictionary<string, TRow> Rows { get; } = [];

        public Dictionary<string, ulong> Generations { get; } = [];
    }
}
