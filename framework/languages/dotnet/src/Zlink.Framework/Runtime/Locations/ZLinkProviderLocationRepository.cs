using System.Globalization;
using System.Runtime.ExceptionServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;

namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// Translates framework-owned location records to the provider's opaque
/// conditional key/value operations.
/// </summary>
internal sealed partial class ZLinkProviderLocationRepository(
    IZLinkLocationStore provider,
    TimeProvider? timeProvider = null,
    TimeSpan? ownerLeaseReleaseWait = null,
    ZLinkStoreLifetime? lifetime = null
) : IZLinkLocationRepository
{
    private readonly ProviderBoundary _provider = new(provider, lifetime);

    public void BindStoreObserver(
        Action<ZLinkStoreId, DateTimeOffset> storeAnswered,
        Action<ZLinkStoreMembership> storeChanged
    ) => _provider.BindStoreObserver(() => _joinedStore?.Id, storeAnswered, storeChanged);

    private void NotifyStoreChanged(JoinedStore store)
    {
        if (ReferenceEquals(_joinedStore, store))
            _provider.NotifyStoreChanged(store.Membership);
    }

    public bool IsStoreReachable => _provider.IsStoreReachable;

    public void RecordStoreUnreachable() => _provider.RecordUnreachable();

    // Successful authority observations are delivered before returning to the caller.
    public Func<ZLinkAuthorityKey, string?, ValueTask>? AuthorityObservedAsync { get; set; }
    public Func<ZLinkAuthorityKey, ValueTask>? AuthorityInvalidatedAsync { get; set; }
    private readonly TimeProvider _time = timeProvider ?? TimeProvider.System;
    private readonly ZLinkOwnerLeaseReleaseWait _ownerLeaseReleaseWait = new(
        timeProvider ?? TimeProvider.System,
        ownerLeaseReleaseWait ?? ZLinkLocationTimeRules.DefaultReleaseWait
    );
    internal ZLinkOwnerLeaseReleaseWait OwnerLeaseReleaseWaitTestAccess => _ownerLeaseReleaseWait;
    private const string Prefix = "zlink:v11:";
    private const long MaximumGeneration = long.MaxValue;
    private const int MaximumDescriptorWriteRetries = 3;
    internal static readonly ZLinkStoreKey OwnerCounterKey = Key($"{Prefix}owner-counter");

    public ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
        string ownerId,
        TimeSpan leaseTtl,
        CancellationToken cancellationToken = default
    ) => ClaimOwnerLeaseAsync(ownerId, leaseTtl, expectedMembership: null, cancellationToken);

    public async ValueTask<ZLinkOwnerLeaseClaimResult> ClaimOwnerLeaseAsync(
        string ownerId,
        TimeSpan leaseTtl,
        ZLinkStoreMembership? expectedMembership,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(ownerId);
        if (leaseTtl <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(leaseTtl));

        JoinedStore store;
        if (expectedMembership is not null)
        {
            var current = _joinedStore;
            if (current is null || !ReferenceEquals(current.Membership, expectedMembership))
                return new ZLinkOwnerLeaseClaimResult.StoreChanged(expectedMembership);
            store = current;
        }
        else
        {
            store = await JoinStoreAsync(cancellationToken).ConfigureAwait(false);
        }
        var ownerKey = OwnerKey(ownerId);
        while (true)
        {
            var owner = await _provider
                .ReadAsync(ownerKey, cancellationToken)
                .ConfigureAwait(false);
            if (owner is ZLinkStoreReadResult.Found)
                return new ZLinkOwnerLeaseClaimResult.Conflict();

            var priorOwnerCounter = store.MaxOwnerCounter;
            var counter = await _provider
                .ReadAsync(OwnerCounterKey, cancellationToken)
                .ConfigureAwait(false);
            var generation = counter switch
            {
                ZLinkStoreReadResult.Missing => 1L,
                ZLinkStoreReadResult.Found found => DecodeOwnerGenerationCounter(found.Value.Bytes),
                _ => throw new InvalidOperationException(),
            };
            // Store §1: only a value read after an earlier observation of the same counter proves regression.
            if (priorOwnerCounter > 0 && generation < priorOwnerCounter)
            {
                NotifyStoreChanged(store);
                return new ZLinkOwnerLeaseClaimResult.StoreChanged(store.Membership);
            }
            if (counter is ZLinkStoreReadResult.Found)
                store.RecordOwnerCounter(generation);
            if (generation == MaximumGeneration)
                return new ZLinkOwnerLeaseClaimResult.GenerationExhausted();

            if (expectedMembership is not null && !ReferenceEquals(_joinedStore, store))
                return new ZLinkOwnerLeaseClaimResult.StoreChanged(expectedMembership);
            var token = new ZLinkLocationOwnerToken(ownerId, generation);
            ZLinkStoreWriteResult result;
            try
            {
                result = await WriteOwnerLeaseAsync(
                        token,
                        new ZLinkStoreWriteRequest(
                            [
                                new ZLinkStoreCondition.Missing(ownerKey),
                                counter switch
                                {
                                    ZLinkStoreReadResult.Missing => new ZLinkStoreCondition.Missing(
                                        OwnerCounterKey
                                    ),
                                    ZLinkStoreReadResult.Found found =>
                                        new ZLinkStoreCondition.Version(
                                            OwnerCounterKey,
                                            found.Value.Version
                                        ),
                                    _ => throw new InvalidOperationException(),
                                },
                                store.Condition,
                            ],
                            [
                                new ZLinkStoreMutation.Put(
                                    ownerKey,
                                    JsonSerializer.SerializeToUtf8Bytes(
                                        new OwnerRecord(ownerId, token.LeaseGeneration)
                                    ),
                                    leaseTtl
                                ),
                                new ZLinkStoreMutation.Put(
                                    OwnerCounterKey,
                                    Encoding.UTF8.GetBytes(
                                        checked(generation + 1).ToString(
                                            CultureInfo.InvariantCulture
                                        )
                                    ),
                                    null
                                ),
                            ]
                        ),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception failure)
                when (failure
                        is not OutOfMemoryException
                            and not StackOverflowException
                            and not AccessViolationException
                )
            {
                try
                {
                    using var deadline = new CancellationTokenSource(
                        AmbiguousReconciliationTimeout
                    );
                    var read = await _provider
                        .ReadAsync(ownerKey, deadline.Token)
                        .AsTask()
                        .WaitAsync(deadline.Token)
                        .ConfigureAwait(false);
                    if (read is ZLinkStoreReadResult.Found found)
                    {
                        var record = DecodeOwner(found.Value.Bytes);
                        if (
                            string.Equals(record.OwnerId, ownerId, StringComparison.Ordinal)
                            && record.LeaseGeneration == token.LeaseGeneration
                            && found.Value.ExpiresAt is { } expiresAt
                            && await ConfirmIsolationAsync(token, deadline.Token)
                                .ConfigureAwait(false)
                        )
                        {
                            HoldWriterLease(token);
                            return new ZLinkOwnerLeaseClaimResult.Claimed(
                                token,
                                expiresAt,
                                found.Value.StoreNow
                            );
                        }
                    }
                }
                catch
                {
                    ExceptionDispatchInfo.Capture(failure).Throw();
                }

                ExceptionDispatchInfo.Capture(failure).Throw();
                throw;
            }
            if (result is ZLinkStoreWriteResult.Conflict)
            {
                if (!await IsStillJoinedAsync(store, cancellationToken).ConfigureAwait(false))
                {
                    NotifyStoreChanged(store);
                    return new ZLinkOwnerLeaseClaimResult.StoreChanged(store.Membership);
                }
                continue;
            }
            var applied = (ZLinkStoreWriteResult.Applied)result;
            store.RecordOwnerCounter(checked(generation + 1));
            HoldWriterLease(token);
            return new ZLinkOwnerLeaseClaimResult.Claimed(
                token,
                applied.StoreNow + leaseTtl,
                applied.StoreNow
            );
        }
    }

    private static long DecodeOwnerGenerationCounter(ReadOnlyMemory<byte> bytes)
    {
        var text = Encoding.UTF8.GetString(bytes.Span);
        if (
            !long.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out var value)
            || value is <= 0 or > MaximumGeneration
            || !string.Equals(
                text,
                value.ToString(CultureInfo.InvariantCulture),
                StringComparison.Ordinal
            )
        )
        {
            throw new InvalidDataException(
                "The Location Store owner generation counter is not canonical decimal."
            );
        }

        return value;
    }

    public async ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseAsync(
        string ownerId,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(ownerId);
        var result = await _provider
            .ReadAsync(OwnerKey(ownerId), cancellationToken)
            .ConfigureAwait(false);
        if (result is ZLinkStoreReadResult.Missing missing)
            return new ZLinkOwnerLeaseReadResult.Missing(missing.StoreNow);
        var found = ((ZLinkStoreReadResult.Found)result).Value;
        var record = DecodeOwner(found.Bytes);
        if (
            !string.Equals(record.OwnerId, ownerId, StringComparison.Ordinal)
            || found.ExpiresAt is null
        )
        {
            throw new InvalidDataException("The Location Store owner lease record is invalid.");
        }
        return new ZLinkOwnerLeaseReadResult.Found(
            new ZLinkLocationOwnerToken(record.OwnerId, record.LeaseGeneration),
            found.ExpiresAt.Value,
            found.StoreNow
        );
    }

    public async ValueTask<ZLinkOwnerLeaseRenewResult> RenewOwnerLeaseAsync(
        ZLinkLocationOwnerToken token,
        TimeSpan leaseTtl,
        CancellationToken cancellationToken = default
    )
    {
        if (leaseTtl <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(nameof(leaseTtl));
        var key = OwnerKey(token.OwnerId);
        var current = await _provider.ReadAsync(key, cancellationToken).ConfigureAwait(false);
        if (current is not ZLinkStoreReadResult.Found found)
            return new ZLinkOwnerLeaseRenewResult.Stale();
        if (DecodeOwner(found.Value.Bytes).LeaseGeneration != token.LeaseGeneration)
            return new ZLinkOwnerLeaseRenewResult.Stale();

        var result = await WriteOwnerLeaseAsync(
                token,
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Version(key, found.Value.Version)],
                    [new ZLinkStoreMutation.Put(key, found.Value.Bytes, leaseTtl)]
                ),
                cancellationToken
            )
            .ConfigureAwait(false);
        if (result is ZLinkStoreWriteResult.Conflict)
            return new ZLinkOwnerLeaseRenewResult.Stale();
        var applied = (ZLinkStoreWriteResult.Applied)result;
        HoldWriterLease(token);
        return new ZLinkOwnerLeaseRenewResult.Renewed(
            applied.StoreNow + leaseTtl,
            applied.StoreNow
        );
    }

    public async ValueTask<ZLinkOwnerLeaseReleaseResult> ReleaseOwnerLeaseAsync(
        ZLinkLocationOwnerToken token,
        CancellationToken cancellationToken = default
    )
    {
        var key = OwnerKey(token.OwnerId);
        while (true)
        {
            var current = await _provider.ReadAsync(key, cancellationToken).ConfigureAwait(false);
            if (current is not ZLinkStoreReadResult.Found found)
                return ZLinkOwnerLeaseReleaseResult.Stale;
            if (DecodeOwner(found.Value.Bytes).LeaseGeneration != token.LeaseGeneration)
                return ZLinkOwnerLeaseReleaseResult.Stale;
            var result = await _provider
                .WriteAsync(
                    new ZLinkStoreWriteRequest(
                        [new ZLinkStoreCondition.Version(key, found.Value.Version)],
                        [new ZLinkStoreMutation.Delete(key)]
                    ),
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (result is ZLinkStoreWriteResult.Applied)
                return ZLinkOwnerLeaseReleaseResult.Released;
            // A concurrent renewal of our own lease advances its version; retry so shutdown
            // does not leave the lease live in the Store until TTL.
            if (result is not ZLinkStoreWriteResult.Conflict)
                return ZLinkOwnerLeaseReleaseResult.Stale;
        }
    }

    public async ValueTask<ZLinkLocationWriteResult> UpdateMeshNodeAsync(
        ZLinkMeshNodeDescriptor descriptor,
        ZLinkLocationWriteIntent intent,
        CancellationToken cancellationToken = default
    )
    {
        _provider.TrackCapacity(CapacityScope(new(descriptor.MeshName, descriptor.Rid)));
        return await UpdateDescriptorAsync(
                MeshKey(descriptor.MeshName, descriptor.Rid),
                descriptor.OwnerId,
                descriptor.LeaseGeneration,
                descriptor.LifecycleGeneration,
                descriptor.DescriptorRevision,
                descriptor,
                intent,
                static value => value.LifecycleGeneration,
                static (_, _) => true,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    public async ValueTask<ZLinkLocationWriteStatus> RemoveMeshNodeAsync(
        ZLinkMeshNodeDescriptorKey key,
        ZLinkLocationOwnerToken owner,
        CancellationToken cancellationToken = default
    )
    {
        var rowKey = MeshKey(key.MeshName, key.Rid);
        var current = await _provider.ReadAsync(rowKey, cancellationToken).ConfigureAwait(false);
        if (current is not ZLinkStoreReadResult.Found found)
            return ZLinkLocationWriteStatus.IgnoredStale;
        var descriptor = DecodeDescriptor<ZLinkMeshNodeDescriptor>(found.Value.Bytes).Descriptor;
        if (
            descriptor.OwnerId != owner.OwnerId
            || descriptor.LeaseGeneration != owner.LeaseGeneration
        )
        {
            return ZLinkLocationWriteStatus.IgnoredStale;
        }
        var result = await _provider
            .WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Version(rowKey, found.Value.Version)],
                    [new ZLinkStoreMutation.Delete(rowKey)]
                ),
                cancellationToken
            )
            .ConfigureAwait(false);
        if (result is ZLinkStoreWriteResult.Applied)
            _provider.ForgetCapacity(CapacityScope(key));
        return result is ZLinkStoreWriteResult.Applied
            ? ZLinkLocationWriteStatus.Stored
            : ZLinkLocationWriteStatus.IgnoredStale;
    }

    public async ValueTask<ZLinkLocationPage<ZLinkMeshNodeDescriptor>> ListMeshNodesAsync(
        string meshName,
        ZLinkPageRequest page,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshName);
        var result = await ListCompleteSnapshotPageAsync(
                MeshPrefix(meshName),
                page,
                static bytes => DecodeDescriptor<ZLinkMeshNodeDescriptor>(bytes).Descriptor,
                cancellationToken
            )
            .ConfigureAwait(false);
        var items = new ZLinkMeshNodeDescriptor[result.Items.Count];
        for (var index = 0; index < items.Length; index++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var descriptor = result.Items[index];
            var scope = CapacityScope(new(descriptor.MeshName, descriptor.Rid));
            var counts = await _provider
                .ReadCapacityAsync(scope, cancellationToken)
                .ConfigureAwait(false);
            items[index] = descriptor with
            {
                Capacity = ProjectCapacity(scope, counts, descriptor.Capacity),
            };
        }
        return result with { Items = items };
    }

    public async ValueTask<IReadOnlyList<ZLinkMeshNodeDescriptor>> ListAllMeshNodeDescriptorsAsync(
        CancellationToken cancellationToken = default
    )
    {
        for (var attempt = 0; attempt < 4; attempt++)
        {
            var items = new List<ZLinkMeshNodeDescriptor>();
            ZLinkStoreScanCursor? cursor = null;
            var expired = false;
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var result = await _provider
                    .ScanAsync(
                        new ZLinkStoreScanRequest(
                            OpaqueRecordPrefix("mesh-node"),
                            cursor,
                            ZLinkPageRequestPolicy.MaximumPageSize
                        ),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (result is ZLinkStoreScanResult.Expired)
                {
                    expired = true;
                    break;
                }
                var page = ((ZLinkStoreScanResult.Page)result).Value;
                foreach (var (_, value) in page.Items)
                    items.Add(DecodeDescriptor<ZLinkMeshNodeDescriptor>(value.Bytes).Descriptor);
                cursor = page.NextCursor;
                if (cursor is null)
                    return items;
            }
            if (!expired)
                break;
        }

        throw new ZLinkLocationSnapshotExpiredException();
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
            descriptor.ServerRid.IsEmpty
            || descriptor.LifecycleGeneration == 0
            || descriptor.DescriptorRevision == 0
            || descriptor.Weight is < 0 or > ZLinkSocketConfig.MaximumPeerWeight
        )
            throw new ArgumentOutOfRangeException(nameof(descriptor));
        return UpdateDescriptorAsync(
            ClientServerKey(descriptor.ChannelName, descriptor.ServerRid),
            descriptor.OwnerId,
            descriptor.LeaseGeneration,
            descriptor.LifecycleGeneration,
            descriptor.DescriptorRevision,
            descriptor,
            intent,
            static d => d.LifecycleGeneration,
            static (current, next) =>
                current.Endpoint == next.Endpoint
                && current.SecurityIdentity == next.SecurityIdentity,
            cancellationToken
        );
    }

    public ValueTask<ZLinkLocationWriteStatus> RemoveClientServerAsync(
        ZLinkClientServerServerDescriptorKey key,
        ZLinkLocationOwnerToken owner,
        CancellationToken cancellationToken = default
    ) =>
        RemoveDescriptorAsync<ZLinkClientServerServerDescriptor>(
            ClientServerKey(key.ChannelName, key.ServerRid),
            owner,
            static descriptor => descriptor.OwnerId,
            static descriptor => descriptor.LeaseGeneration,
            cancellationToken
        );

    public ValueTask<ZLinkLocationPage<ZLinkClientServerServerDescriptor>> ListClientServersAsync(
        string channelName,
        ZLinkPageRequest page,
        CancellationToken cancellationToken = default
    ) =>
        ListDescriptorsAsync<ZLinkClientServerServerDescriptor>(
            ClientServerPrefix(channelName),
            page,
            cancellationToken
        );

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
            descriptor.PublisherRid.IsEmpty
            || descriptor.LifecycleGeneration == 0
            || descriptor.DescriptorRevision == 0
        )
            throw new ArgumentOutOfRangeException(nameof(descriptor));
        return UpdateDescriptorAsync(
            FanoutKey(descriptor.ChannelName, descriptor.PublisherRid),
            descriptor.OwnerId,
            descriptor.LeaseGeneration,
            descriptor.LifecycleGeneration,
            descriptor.DescriptorRevision,
            descriptor,
            intent,
            static d => d.LifecycleGeneration,
            static (current, next) =>
                current.Endpoint == next.Endpoint
                && current.SecurityIdentity == next.SecurityIdentity,
            cancellationToken
        );
    }

    public ValueTask<ZLinkLocationWriteStatus> RemoveFanoutPublisherAsync(
        ZLinkFanoutPublisherDescriptorKey key,
        ZLinkLocationOwnerToken owner,
        CancellationToken cancellationToken = default
    ) =>
        RemoveDescriptorAsync<ZLinkFanoutPublisherDescriptor>(
            FanoutKey(key.ChannelName, key.PublisherRid),
            owner,
            static descriptor => descriptor.OwnerId,
            static descriptor => descriptor.LeaseGeneration,
            cancellationToken
        );

    public ValueTask<ZLinkLocationPage<ZLinkFanoutPublisherDescriptor>> ListFanoutPublishersAsync(
        string channelName,
        ZLinkPageRequest page,
        CancellationToken cancellationToken = default
    ) =>
        ListDescriptorsAsync<ZLinkFanoutPublisherDescriptor>(
            FanoutPrefix(channelName),
            page,
            cancellationToken
        );

    public ValueTask<ulong?> GetMeshNodeChangeStampAsync(
        string meshName,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshName);
        cancellationToken.ThrowIfCancellationRequested();
        return ValueTask.FromResult<ulong?>(null);
    }

    private const int OwnerCleanupMaxBatchSize = 512;

    private sealed record OwnerCleanupActiveItem(
        ZLinkAuthorityKey AuthorityKey,
        ZLinkStoreKey RowKey,
        ZLinkStoreVersion Version,
        ZLinkPlacementAllocation Allocation
    );

    private readonly record struct OwnerCleanupBatchResult(long Removed, bool OwnerInvalid);

    public async ValueTask<long> RemoveAllByOwnerAsync(
        ZLinkLocationOwnerToken owner,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(owner.OwnerId);
        if (owner.LeaseGeneration <= 0)
            throw new ArgumentOutOfRangeException(nameof(owner));

        var removed = 0L;
        var rows = new List<KeyValuePair<ZLinkStoreKey, ZLinkStoreValue>>();
        ZLinkStoreScanCursor? cursor = null;
        do
        {
            cancellationToken.ThrowIfCancellationRequested();
            var scan = await _provider
                .ScanAsync(
                    new ZLinkStoreScanRequest(
                        AuthorityCanonicalPreimagePrefix,
                        cursor,
                        ZLinkPageRequestPolicy.MaximumPageSize
                    ),
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (scan is ZLinkStoreScanResult.Expired)
            {
                rows.Clear();
                cursor = null;
                continue;
            }
            var page = ((ZLinkStoreScanResult.Page)scan).Value;
            rows.AddRange(page.Items);
            cursor = page.NextCursor;
            if (cursor is null)
                break;
        } while (true);

        var pendingActive = new List<OwnerCleanupActiveItem>(
            Math.Min(rows.Count, OwnerCleanupMaxBatchSize)
        );
        StoredOwner? liveOwner = null;
        var formatEnsured = false;

        async ValueTask<OwnerCleanupBatchResult> FlushPendingActiveAsync()
        {
            if (pendingActive.Count == 0)
                return new OwnerCleanupBatchResult(0L, false);
            cancellationToken.ThrowIfCancellationRequested();
            var batch = pendingActive.ToArray();
            pendingActive.Clear();
            if (!formatEnsured)
            {
                await EnsureStoreFormatAsync(cancellationToken).ConfigureAwait(false);
                formatEnsured = true;
            }
            liveOwner ??= await ReadLiveOwnerAsync(owner, cancellationToken).ConfigureAwait(false);
            if (liveOwner is null)
                return new OwnerCleanupBatchResult(0L, true);
            return await FlushActiveOwnerCleanupAsync(liveOwner, batch, cancellationToken)
                .ConfigureAwait(false);
        }

        foreach (var row in rows)
        {
            cancellationToken.ThrowIfCancellationRequested();
            AuthorityMeta? meta;
            try
            {
                // Active batch writes fence every item against isolation markers inside
                // _provider.WriteAsync, so avoid an O(N) per-row isolation read during scan.
                // Corrupt rows still fall back to ReadAuthorityMetaAsync to recheck/isolate.
                meta = ReadAuthorityMeta(row.Key, row.Value.Bytes, false);
            }
            catch (ZLinkFrameworkException error)
                when (error.Kind == ZLinkFrameworkErrorKind.DataLost)
            {
                try
                {
                    meta = await ReadAuthorityMetaAsync(row.Key, row.Value, cancellationToken)
                        .ConfigureAwait(false);
                }
                catch (ZLinkFrameworkException recheckError)
                    when (recheckError.Kind == ZLinkFrameworkErrorKind.DataLost)
                {
                    continue;
                }
            }
            if (
                meta is null
                || meta.OwnerId != owner.OwnerId
                || meta.OwnerLeaseGeneration != owner.LeaseGeneration
                || meta.AggregateFence is not null
            )
                continue;
            var key = DecodeAuthorityKey(row.Key);
            if (meta.Allocation.State == ZLinkPlacementAllocationState.Active)
            {
                pendingActive.Add(
                    new OwnerCleanupActiveItem(key, row.Key, row.Value.Version, meta.Allocation)
                );
                if (pendingActive.Count >= OwnerCleanupMaxBatchSize)
                {
                    var flushed = await FlushPendingActiveAsync().ConfigureAwait(false);
                    removed += flushed.Removed;
                    if (flushed.OwnerInvalid)
                        return removed;
                }
            }
            else if (meta.ReservedCreation is { } pending)
            {
                try
                {
                    await EnsureAuthorityNotIsolatedAsync(IsolationKey(row.Key), cancellationToken)
                        .ConfigureAwait(false);
                }
                catch (ZLinkFrameworkException error)
                    when (error.Kind == ZLinkFrameworkErrorKind.DataLost)
                {
                    continue;
                }
                var flushed = await FlushPendingActiveAsync().ConfigureAwait(false);
                removed += flushed.Removed;
                if (flushed.OwnerInvalid)
                    return removed;
                var reservation = new ZLinkObjectReservation(
                    key,
                    row.Value.Version.Value,
                    meta.ObjectGeneration,
                    meta.AuthorityOwnerGeneration,
                    pending.ReservationId,
                    meta.Allocation.Descriptor,
                    meta.Allocation.DescriptorLifecycleGeneration,
                    owner
                );
                var result = await AbortAsync(reservation, cancellationToken).ConfigureAwait(false);
                if (result is ZLinkObjectAbortResult.Aborted)
                    removed++;
                else if (result is ZLinkObjectAbortResult.Stale)
                {
                    if (
                        await ReleaseEndedReservationAsync(
                                key,
                                row.Value.Version.Value,
                                false,
                                cancellationToken,
                                owner
                            )
                            .ConfigureAwait(false)
                    )
                        removed++;
                }
            }
        }
        var finalFlushed = await FlushPendingActiveAsync().ConfigureAwait(false);
        removed += finalFlushed.Removed;
        return removed;
    }

    private static ZLinkStoreWriteRequest BuildOwnerCleanupBatchRequest(
        StoredOwner liveOwner,
        OwnerCleanupActiveItem[] items,
        int offset,
        int count
    )
    {
        var conditions = new List<ZLinkStoreCondition>(count + 1)
        {
            new ZLinkStoreCondition.Value(OwnerKey(liveOwner.Token.OwnerId), liveOwner.Value),
        };
        var mutations = new List<ZLinkStoreMutation>(count + 4);
        var deltas = new Dictionary<ZLinkStoreKey, long>();
        for (var index = 0; index < count; index++)
        {
            var item = items[offset + index];
            conditions.Add(new ZLinkStoreCondition.Version(item.RowKey, item.Version));
            mutations.Add(new ZLinkStoreMutation.Delete(item.RowKey));
            AccumulateCapacity(
                deltas,
                item.Allocation.Descriptor,
                item.Allocation.Capacity,
                active: -1
            );
        }
        AppendCapacityMutations(mutations, deltas);
        return new ZLinkStoreWriteRequest(conditions, mutations);
    }

    private async ValueTask<OwnerCleanupBatchResult> FlushActiveOwnerCleanupAsync(
        StoredOwner liveOwner,
        OwnerCleanupActiveItem[] items,
        CancellationToken cancellationToken
    )
    {
        var removed = 0L;
        var offset = 0;
        while (offset < items.Length)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var remaining = items.Length - offset;
            var count = remaining;
            if (
                count > 1
                && !FitsProviderBatch(
                    BuildOwnerCleanupBatchRequest(liveOwner, items, offset, count)
                )
            )
            {
                var lo = 1;
                var hi = count - 1;
                while (lo < hi)
                {
                    var mid = lo + (hi - lo + 1) / 2;
                    if (
                        FitsProviderBatch(
                            BuildOwnerCleanupBatchRequest(liveOwner, items, offset, mid)
                        )
                    )
                        lo = mid;
                    else
                        hi = mid - 1;
                }
                count = lo;
            }
            var chunkResult = await DeleteActiveOwnerCleanupChunkAsync(
                    liveOwner,
                    items,
                    offset,
                    count,
                    cancellationToken
                )
                .ConfigureAwait(false);
            removed += chunkResult.Removed;
            if (chunkResult.OwnerInvalid)
                return new OwnerCleanupBatchResult(removed, true);
            offset += count;
        }
        return new OwnerCleanupBatchResult(removed, false);
    }

    private async ValueTask<OwnerCleanupBatchResult> DeleteActiveOwnerCleanupChunkAsync(
        StoredOwner liveOwner,
        OwnerCleanupActiveItem[] items,
        int offset,
        int count,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var request = BuildOwnerCleanupBatchRequest(liveOwner, items, offset, count);
        ZLinkStoreWriteResult result;
        try
        {
            result = await _provider.WriteAsync(request, cancellationToken).ConfigureAwait(false);
        }
        catch (ZLinkFrameworkException error) when (error.Kind == ZLinkFrameworkErrorKind.DataLost)
        {
            if (count == 1)
                return new OwnerCleanupBatchResult(0L, false);
            return await BisectActiveOwnerCleanupChunkAsync(
                    liveOwner,
                    items,
                    offset,
                    count,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        if (result is ZLinkStoreWriteResult.Applied)
        {
            if (AuthorityObservedAsync is { } observed)
            {
                for (var index = 0; index < count; index++)
                    await observed(items[offset + index].AuthorityKey, null).ConfigureAwait(false);
            }
            return new OwnerCleanupBatchResult(count, false);
        }
        cancellationToken.ThrowIfCancellationRequested();
        if (
            await ReadLiveOwnerAsync(liveOwner.Token, cancellationToken).ConfigureAwait(false)
            is null
        )
            return new OwnerCleanupBatchResult(0L, true);
        if (count == 1)
            return new OwnerCleanupBatchResult(0L, false);
        return await BisectActiveOwnerCleanupChunkAsync(
                liveOwner,
                items,
                offset,
                count,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private async ValueTask<OwnerCleanupBatchResult> BisectActiveOwnerCleanupChunkAsync(
        StoredOwner liveOwner,
        OwnerCleanupActiveItem[] items,
        int offset,
        int count,
        CancellationToken cancellationToken
    )
    {
        var mid = count / 2;
        var left = await DeleteActiveOwnerCleanupChunkAsync(
                liveOwner,
                items,
                offset,
                mid,
                cancellationToken
            )
            .ConfigureAwait(false);
        if (left.OwnerInvalid)
            return left;
        var right = await DeleteActiveOwnerCleanupChunkAsync(
                liveOwner,
                items,
                offset + mid,
                count - mid,
                cancellationToken
            )
            .ConfigureAwait(false);
        return new OwnerCleanupBatchResult(left.Removed + right.Removed, right.OwnerInvalid);
    }

    private async ValueTask<ZLinkLocationWriteResult> UpdateDescriptorAsync<T>(
        ZLinkStoreKey rowKey,
        string ownerId,
        long leaseGeneration,
        ulong lifecycleGeneration,
        ulong descriptorRevision,
        T descriptor,
        ZLinkLocationWriteIntent intent,
        Func<T, ulong> lifecycleGenerationOf,
        Func<T, T, bool> immutableFieldsEqual,
        CancellationToken cancellationToken
    )
    {
        var leaseKey = OwnerKey(ownerId);
        var lease = await _provider.ReadAsync(leaseKey, cancellationToken).ConfigureAwait(false);
        if (lease is not ZLinkStoreReadResult.Found liveLease)
            return ZLinkLocationWriteResult.IgnoredStale;
        var liveOwner = DecodeOwner(liveLease.Value.Bytes);
        if (
            !string.Equals(liveOwner.OwnerId, ownerId, StringComparison.Ordinal)
            || liveOwner.LeaseGeneration != leaseGeneration
        )
            return ZLinkLocationWriteResult.IgnoredStale;

        var current = await _provider.ReadAsync(rowKey, cancellationToken).ConfigureAwait(false);
        ZLinkStoreCondition? predecessorOwnerCondition = null;
        ZLinkLocationOwnerToken? predecessorOwnerToken = null;
        if (current is ZLinkStoreReadResult.Found found)
        {
            var record = DecodeDescriptor<T>(found.Value.Bytes);
            var storedOwner = record.OwnerId;
            var storedLeaseGeneration = record.LeaseGeneration;
            var storedOwnerToken = new ZLinkLocationOwnerToken(storedOwner, storedLeaseGeneration);
            var storedOwnerLease = await _provider
                .ReadAsync(OwnerKey(storedOwner), cancellationToken)
                .ConfigureAwait(false);
            var isMeshNodeClaim =
                descriptor is ZLinkMeshNodeDescriptor
                && intent
                    is ZLinkLocationWriteIntent.NewClaim
                        or ZLinkLocationWriteIntent.FixedRidNewClaim;
            var storedOwnerLive = isMeshNodeClaim
                ? IsOwnerLeaseLive(storedOwnerLease, storedOwnerToken)
                : storedOwnerLease is ZLinkStoreReadResult.Found;
            var isMeshNodeRetry =
                descriptor is ZLinkMeshNodeDescriptor
                && intent
                    is ZLinkLocationWriteIntent.NewClaim
                        or ZLinkLocationWriteIntent.FixedRidNewClaim
                        or ZLinkLocationWriteIntent.Renew;
            if (
                (isMeshNodeRetry || intent == ZLinkLocationWriteIntent.NewClaim && storedOwnerLive)
                && ZLinkLocationDescriptorComparison.SameExceptWriteTime(
                    record.Descriptor,
                    descriptor
                )
            )
                return ZLinkLocationWriteResult.Stored(
                    VersionOf(found.Value.Version),
                    found.Value.StoreNow
                );
            if (
                (
                    intent
                    is ZLinkLocationWriteIntent.NewClaim
                        or ZLinkLocationWriteIntent.FixedRidNewClaim
                ) && storedOwnerLive
            )
                return ZLinkLocationWriteResult.RejectedConflict;
            if (isMeshNodeClaim)
            {
                // Location runtime §5.1: the same node lifecycle generation belongs to this
                // process, so re-publishing under a new OwnerId skips the release wait.
                var sameLifecycle =
                    descriptor is ZLinkMeshNodeDescriptor nextMesh
                    && record.Descriptor is ZLinkMeshNodeDescriptor storedMesh
                    && storedMesh.LifecycleGeneration == nextMesh.LifecycleGeneration;
                if (
                    !sameLifecycle
                    && !_ownerLeaseReleaseWait.HasElapsed(
                        storedOwnerToken,
                        StoreNowOf(storedOwnerLease)
                    )
                )
                    return ZLinkLocationWriteResult.ReleaseWaitPending;
                if (storedOwner != ownerId)
                {
                    predecessorOwnerToken = storedOwnerToken;
                    predecessorOwnerCondition = storedOwnerLease switch
                    {
                        ZLinkStoreReadResult.Found storedLease => new ZLinkStoreCondition.Version(
                            OwnerKey(storedOwner),
                            storedLease.Value.Version
                        ),
                        ZLinkStoreReadResult.Missing => new ZLinkStoreCondition.Missing(
                            OwnerKey(storedOwner)
                        ),
                        _ => throw new InvalidOperationException(),
                    };
                }
            }
            if (intent == ZLinkLocationWriteIntent.Takeover && storedOwnerLive)
                return ZLinkLocationWriteResult.IgnoredStale;
            if (
                intent == ZLinkLocationWriteIntent.Renew
                && (
                    storedOwner != ownerId
                    || storedLeaseGeneration > leaseGeneration
                    || lifecycleGenerationOf(record.Descriptor) != lifecycleGeneration
                    || descriptorRevision <= record.DescriptorRevision
                    || !immutableFieldsEqual(record.Descriptor, descriptor)
                )
            )
                return ZLinkLocationWriteResult.IgnoredStale;
        }
        else if (intent == ZLinkLocationWriteIntent.Renew)
            return ZLinkLocationWriteResult.IgnoredStale;

        var encodedDescriptor = JsonSerializer.SerializeToUtf8Bytes(
            new DescriptorRecord<T>(ownerId, leaseGeneration, descriptorRevision, descriptor),
            ZLinkJsonSerializerOptions.Default
        );
        return await WriteDescriptorWithReconciliationAsync(
                leaseKey,
                ownerId,
                leaseGeneration,
                rowKey,
                current,
                encodedDescriptor,
                predecessorOwnerCondition,
                predecessorOwnerToken,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    // The framework no longer keeps its own generation counter inside the
    // descriptor payload (21-location-runtime.md#2.4: "a provider-internal
    // storage-row version counter... isn't added to this canonical JSON,
    // because the opaque record's own... version member already fills that
    // role") -- the Generation this repository hands back to a caller is
    // derived from the provider's own per-key version returned by the write
    // (or, on an idempotent-replay reconciliation, the post-read version of
    // the row actually on the store), the same "version_of" pattern the cpp
    // store closure landed for storeVersion. Every caller of Update*Async's
    // result only ever treats Generation as a "did this write actually get
    // applied" nonzero marker (ZLinkAutoConnectReconciler's _localGeneration
    // gate), never as a real sequence number, so VersionOf below falls back
    // to a stable 1 when the provider's version string isn't a plain
    // decimal integer.
    private static ulong VersionOf(ZLinkStoreVersion version) =>
        ulong.TryParse(
            version.Value,
            NumberStyles.None,
            CultureInfo.InvariantCulture,
            out var parsed
        )
        && parsed != 0
            ? parsed
            : 1;

    private async ValueTask<ZLinkLocationWriteResult> WriteDescriptorWithReconciliationAsync(
        ZLinkStoreKey leaseKey,
        string ownerId,
        long leaseGeneration,
        ZLinkStoreKey rowKey,
        ZLinkStoreReadResult predecessor,
        ReadOnlyMemory<byte> encodedDescriptor,
        ZLinkStoreCondition? predecessorOwnerCondition,
        ZLinkLocationOwnerToken? predecessorOwnerToken,
        CancellationToken cancellationToken
    )
    {
        var currentRow = predecessor;
        var expectedLease = Encode(new OwnerRecord(ownerId, leaseGeneration));
        var retriesRemaining = MaximumDescriptorWriteRetries;
        while (true)
        {
            ZLinkStoreCondition rowCondition = currentRow switch
            {
                ZLinkStoreReadResult.Found found => new ZLinkStoreCondition.Version(
                    rowKey,
                    found.Value.Version
                ),
                ZLinkStoreReadResult.Missing => new ZLinkStoreCondition.Missing(rowKey),
                _ => throw new InvalidOperationException(),
            };
            var conditions = new List<ZLinkStoreCondition>
            {
                new ZLinkStoreCondition.Value(leaseKey, expectedLease),
                rowCondition,
            };
            if (predecessorOwnerCondition is not null)
                conditions.Add(predecessorOwnerCondition);
            var request = new ZLinkStoreWriteRequest(
                conditions,
                [new ZLinkStoreMutation.Put(rowKey, encodedDescriptor, null)]
            );

            ZLinkStoreWriteResult result;
            try
            {
                result = await _provider
                    .WriteAsync(request, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception failure)
                when (failure
                        is not OutOfMemoryException
                            and not StackOverflowException
                            and not AccessViolationException
                )
            {
                try
                {
                    using var deadline = new CancellationTokenSource(
                        AmbiguousReconciliationTimeout
                    );
                    var read = await _provider
                        .ReadAsync(rowKey, deadline.Token)
                        .AsTask()
                        .WaitAsync(deadline.Token)
                        .ConfigureAwait(false);
                    if (
                        read is ZLinkStoreReadResult.Found found
                        && found.Value.Bytes.Span.SequenceEqual(encodedDescriptor.Span)
                    )
                    {
                        return ZLinkLocationWriteResult.Stored(
                            VersionOf(found.Value.Version),
                            found.Value.StoreNow
                        );
                    }
                }
                catch
                {
                    ExceptionDispatchInfo.Capture(failure).Throw();
                }

                ExceptionDispatchInfo.Capture(failure).Throw();
                throw;
            }

            if (result is ZLinkStoreWriteResult.Applied applied)
            {
                return ZLinkLocationWriteResult.Stored(
                    VersionOf(applied.PutVersions[rowKey]),
                    applied.StoreNow
                );
            }

            if (retriesRemaining == 0)
                return ZLinkLocationWriteResult.IgnoredStale;
            retriesRemaining--;

            var refreshedLease = await _provider
                .ReadAsync(leaseKey, cancellationToken)
                .ConfigureAwait(false);
            if (refreshedLease is not ZLinkStoreReadResult.Found foundLease)
                return ZLinkLocationWriteResult.IgnoredStale;
            var refreshedOwner = DecodeOwner(foundLease.Value.Bytes);
            if (
                !string.Equals(refreshedOwner.OwnerId, ownerId, StringComparison.Ordinal)
                || refreshedOwner.LeaseGeneration != leaseGeneration
            )
                return ZLinkLocationWriteResult.IgnoredStale;

            var refreshedRow = await _provider
                .ReadAsync(rowKey, cancellationToken)
                .ConfigureAwait(false);
            if (!IsSameDescriptorPredecessor(predecessor, refreshedRow))
                return ZLinkLocationWriteResult.IgnoredStale;

            if (predecessorOwnerToken is { } predecessorToken)
            {
                var predecessorLeaseKey = OwnerKey(predecessorToken.OwnerId);
                var refreshedPredecessorLease = await _provider
                    .ReadAsync(predecessorLeaseKey, cancellationToken)
                    .ConfigureAwait(false);
                if (IsOwnerLeaseLive(refreshedPredecessorLease, predecessorToken))
                    return ZLinkLocationWriteResult.RejectedConflict;
                predecessorOwnerCondition = refreshedPredecessorLease switch
                {
                    ZLinkStoreReadResult.Found found => new ZLinkStoreCondition.Version(
                        predecessorLeaseKey,
                        found.Value.Version
                    ),
                    ZLinkStoreReadResult.Missing => new ZLinkStoreCondition.Missing(
                        predecessorLeaseKey
                    ),
                    _ => throw new InvalidOperationException(),
                };
            }

            currentRow = refreshedRow;
        }
    }

    private static bool IsSameDescriptorPredecessor(
        ZLinkStoreReadResult expected,
        ZLinkStoreReadResult current
    ) =>
        (expected, current) switch
        {
            (ZLinkStoreReadResult.Missing, ZLinkStoreReadResult.Missing) => true,
            (ZLinkStoreReadResult.Found expectedFound, ZLinkStoreReadResult.Found currentFound) =>
                expectedFound.Value.Bytes.Span.SequenceEqual(currentFound.Value.Bytes.Span),
            _ => false,
        };

    private async ValueTask<ZLinkLocationWriteStatus> RemoveDescriptorAsync<T>(
        ZLinkStoreKey rowKey,
        ZLinkLocationOwnerToken owner,
        Func<T, string> ownerId,
        Func<T, long> leaseGeneration,
        CancellationToken cancellationToken
    )
    {
        var current = await _provider.ReadAsync(rowKey, cancellationToken).ConfigureAwait(false);
        if (current is not ZLinkStoreReadResult.Found found)
            return ZLinkLocationWriteStatus.IgnoredStale;
        var record = DecodeDescriptor<T>(found.Value.Bytes);
        if (
            ownerId(record.Descriptor) != owner.OwnerId
            || leaseGeneration(record.Descriptor) != owner.LeaseGeneration
        )
            return ZLinkLocationWriteStatus.IgnoredStale;
        var result = await _provider
            .WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Version(rowKey, found.Value.Version)],
                    [new ZLinkStoreMutation.Delete(rowKey)]
                ),
                cancellationToken
            )
            .ConfigureAwait(false);
        return result is ZLinkStoreWriteResult.Applied
            ? ZLinkLocationWriteStatus.Stored
            : ZLinkLocationWriteStatus.IgnoredStale;
    }

    private async ValueTask<ZLinkLocationPage<T>> ListDescriptorsAsync<T>(
        string prefix,
        ZLinkPageRequest page,
        CancellationToken cancellationToken
    )
    {
        return await ListCompleteSnapshotPageAsync(
                prefix,
                page,
                static bytes => DecodeDescriptor<T>(bytes).Descriptor,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    // Store keys are shared across providers and languages. Encode each logical
    // key as NUL-delimited UTF-8 without percent-encoding or length framing.
    // The record-kind segments below (mesh-node/owner-lease/
    // client-server/fanout-publisher/authority/creation-terminal) double as
    // scan prefixes: a NUL byte
    // terminates each variable segment, so prefix scans by MeshName/
    // ChannelName below cannot spuriously match a longer name that merely
    // starts with the same characters.
    // Visibility is `internal` (not `private`) on these key builders
    // specifically so StoreRecordGoldenTests can drive the production
    // preimage under conformance test (checklist C-3/C-4 golden fixture),
    // rather than reimplementing preimage construction in the test.
    internal static ZLinkStoreKey OwnerKey(string ownerId) =>
        OpaqueRecordKey("owner-lease", ownerId);

    internal static ZLinkStoreKey MeshKey(string meshName, RoutingId rid) =>
        OpaqueRecordKey("mesh-node", meshName, rid.ToHex());

    internal static string MeshPrefix(string meshName) => OpaqueRecordPrefix("mesh-node", meshName);

    internal static ZLinkStoreKey ClientServerKey(string channelName, RoutingId rid) =>
        OpaqueRecordKey("client-server", channelName, rid.ToHex());

    private static string ClientServerPrefix(string channelName) =>
        OpaqueRecordPrefix("client-server", channelName);

    internal static ZLinkStoreKey FanoutKey(string channelName, RoutingId rid) =>
        OpaqueRecordKey("fanout-publisher", channelName, rid.ToHex());

    private static string FanoutPrefix(string channelName) =>
        OpaqueRecordPrefix("fanout-publisher", channelName);

    private static ZLinkStoreKey OpaqueRecordKey(params string[] segments) =>
        Key(string.Join('\0', segments));

    private static string OpaqueRecordPrefix(params string[] segments) =>
        OpaqueRecordKey(segments).Value + '\0';

    /// <summary>
    /// Test-only accessor (StoreRecordGoldenTests) for the canonical
    /// owner-lease JSON envelope byte encoding.
    /// </summary>
    internal static byte[] EncodeOwnerLeaseRecordForGoldenTest(
        string ownerId,
        long leaseGeneration
    ) => Encode(new OwnerRecord(ownerId, leaseGeneration));

    private static ZLinkStoreKey Key(string value) => new(value);

    private static T Decode<T>(ReadOnlyMemory<byte> bytes) =>
        JsonSerializer.Deserialize<T>(bytes.Span, ZLinkJsonSerializerOptions.Default)
        ?? throw new InvalidDataException("The Location Store record is invalid.");

    // Descriptor records (mesh-node/client-server/fanout-publisher) check
    // recordVersion explicitly (21-location-runtime.md#2.4: "The framework,
    // not the provider, checks this value; on an unrecognized value it
    // fails explicitly instead of guessing how to read it"). The owner-lease
    // record gets the same fail-closed check through DecodeOwner below, and
    // the authority record through DecodeAuthorityMeta in the Authority
    // partial. Writers always emit recordVersion (the DTOs carry it as an
    // always-serialized init property), so validating the deserialized
    // value suffices: a value defaulted from a missing field is 1, which is
    // by construction a record this reader understands.
    private static DescriptorRecord<T> DecodeDescriptor<T>(ReadOnlyMemory<byte> bytes)
    {
        var record = Decode<DescriptorRecord<T>>(bytes);
        if (record.RecordVersion != 1)
            throw new InvalidDataException(
                "The Location Store descriptor record has an unrecognized" + " recordVersion."
            );
        return record;
    }

    // Owner-lease record reader (spec 21 §420-425: every opaque record
    // reader MUST fail on an unrecognized recordVersion instead of
    // guessing how to read it).
    private static OwnerRecord DecodeOwner(ReadOnlyMemory<byte> bytes)
    {
        var record = Decode<OwnerRecord>(bytes);
        if (record.RecordVersion != 1)
            throw new InvalidDataException(
                "The Location Store owner lease record has an unrecognized" + " recordVersion."
            );
        return record;
    }

    // Canonical opaque-record envelope for the owner-lease record
    // (21-location-runtime.md#2.4): recordVersion is currently always 1,
    // and leaseGeneration is a decimal-string 64-bit value per the field
    // table ("integer fields are written as JSON strings rather than JSON
    // numbers... because 64-bit values can exceed JSON number precision").
    private sealed record OwnerRecord(
        [property: JsonPropertyName(ZLinkLocationRecordJsonFields.OwnerId)] string OwnerId,
        [property: JsonPropertyName(ZLinkLocationRecordJsonFields.LeaseGeneration)]
        [property: JsonConverter(
            typeof(Messaging.ZLinkJsonSerializerOptions.FrameworkSigned64JsonConverter)
        )]
            long LeaseGeneration
    )
    {
        [JsonPropertyName(ZLinkLocationRecordJsonFields.RecordVersion)]
        [JsonPropertyOrder(-1)]
        public int RecordVersion { get; init; } = 1;
    }

    internal async ValueTask RefreshCapacityAsync(
        ZLinkMeshNodeDescriptorKey descriptor,
        CancellationToken cancellationToken = default
    )
    {
        var scope = CapacityScope(descriptor);
        _provider.TrackCapacity(scope);
        await _provider.ReadCapacityAsync(scope, cancellationToken).ConfigureAwait(false);
    }

    internal ZLinkPlacementCapacity? ConfirmedCapacity(
        ZLinkMeshNodeDescriptorKey descriptor,
        ZLinkPlacementCapacity limits
    )
    {
        var scope = CapacityScope(descriptor);
        var counts = _provider.ConfirmedCapacity(scope);
        return counts is null ? null : ProjectCapacity(scope, counts, limits);
    }

    private static ZLinkPlacementCapacity ProjectCapacity(
        string scope,
        IReadOnlyDictionary<ZLinkStoreKey, int> counts,
        ZLinkPlacementCapacity limits
    )
    {
        return new(
            new(Count("actors", false), Count("actors", true), limits.Actors.Limit),
            new(Count("spots", false), Count("spots", true), limits.Spots.Limit),
            limits
                .SpotTypes.Select(type =>
                {
                    var dimension = SpotCapacityDimension(type.ObjectKind, type.StableType);
                    return type with
                    {
                        Active = Count(dimension, false),
                        Reserved = Count(dimension, true),
                    };
                })
                .ToArray()
        );

        int Count(string dimension, bool pending) =>
            counts.GetValueOrDefault(CapacityCounterKey(scope, dimension, pending));
    }

    // Canonical opaque-record envelope shared by the mesh-node/
    // client-server/fanout-publisher descriptors (21-location-runtime.md
    // #2.4's general table): {recordVersion, ownerId, leaseGeneration,
    // descriptorRevision, descriptor}. No top-level lifecycleGeneration and
    // no provider-internal generation counter -- both were removed by the
    // C-4f store closure; lifecycleGeneration only lives inside `descriptor`
    // now (callers read it back out via a per-T selector), and the
    // generation this repository reports to a caller is derived from the
    // provider's own opaque version instead (see VersionOf above).
    // Decode records after the SPI boundary, so decode failures retain their own meaning.
    private sealed class ProviderBoundary(
        IZLinkLocationStore provider,
        ZLinkStoreLifetime? lifetime
    ) : IZLinkLocationStore
    {
        private readonly System.Collections.Concurrent.ConcurrentDictionary<
            string,
            CapacityObservation
        > _capacities = new(StringComparer.Ordinal);

        private Func<ZLinkStoreId?>? _joinedStoreId;
        private Action<ZLinkStoreId, DateTimeOffset>? _storeAnswered;
        private Action<ZLinkStoreMembership>? _storeChanged;
        private int _storeReachable = 1;

        internal bool IsStoreReachable => Volatile.Read(ref _storeReachable) != 0;

        internal void RecordUnreachable() => RecordReachable(false);

        internal void BindStoreObserver(
            Func<ZLinkStoreId?> joinedStoreId,
            Action<ZLinkStoreId, DateTimeOffset> storeAnswered,
            Action<ZLinkStoreMembership> storeChanged
        )
        {
            _joinedStoreId = joinedStoreId;
            _storeAnswered = storeAnswered;
            _storeChanged = storeChanged;
        }

        internal void NotifyStoreChanged(ZLinkStoreMembership membership) =>
            _storeChanged?.Invoke(membership);

        private void RecordReachable(bool reachable) =>
            Volatile.Write(ref _storeReachable, reachable ? 1 : 0);

        private void NotifyStoreAnswered(ZLinkStoreId? storeId, DateTimeOffset storeNow)
        {
            if (storeId is { } id)
                _storeAnswered?.Invoke(id, storeNow);
        }

        internal void TrackCapacity(string scope) => _capacities.GetOrAdd(scope, static _ => new());

        internal void ForgetCapacity(string scope) => _capacities.TryRemove(scope, out _);

        internal IReadOnlyDictionary<ZLinkStoreKey, int>? ConfirmedCapacity(string scope) =>
            _capacities.TryGetValue(scope, out var value) ? Volatile.Read(ref value.Counts) : null;

        private sealed class CapacityObservation
        {
            internal IReadOnlyDictionary<ZLinkStoreKey, int>? Counts;
        }

        internal async ValueTask<IReadOnlyDictionary<ZLinkStoreKey, int>> ReadCapacityAsync(
            string scope,
            CancellationToken cancellationToken
        )
        {
            _capacities.TryGetValue(scope, out var observation);
            var counts = new Dictionary<ZLinkStoreKey, int>();
            ZLinkStoreScanCursor? cursor = null;
            do
            {
                var scan = await ScanAsync(
                        new ZLinkStoreScanRequest(
                            scope,
                            cursor,
                            ZLinkPageRequestPolicy.MaximumPageSize
                        ),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (scan is ZLinkStoreScanResult.Expired)
                {
                    counts.Clear();
                    cursor = null;
                    continue;
                }
                var page = ((ZLinkStoreScanResult.Page)scan).Value;
                foreach (var (key, value) in page.Items)
                    counts.Add(key, DecodeCapacityCounter(value.Bytes));
                cursor = page.NextCursor;
                if (cursor is null)
                    break;
            } while (true);

            if (observation is not null)
                Volatile.Write(ref observation.Counts, counts);
            return counts;
        }

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            // Capture the Store ID before sending so a late reply cannot stamp a newer Store.
            var storeId = _joinedStoreId?.Invoke();
            ZLinkStoreReadResult result;
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                result = await (
                    lifetime is null
                        ? provider.ReadAsync(key, cancellationToken)
                        : lifetime.Submit<IZLinkLocationStore, ZLinkStoreKey, ZLinkStoreReadResult>(
                            key,
                            static (target, value, token) => target.ReadAsync(value, token),
                            cancellationToken
                        )
                ).ConfigureAwait(false);
            }
            catch (Exception error)
            {
                Rethrow(error, cancellationToken);
                throw;
            }
            RecordReachable(true);
            NotifyStoreAnswered(
                storeId,
                result switch
                {
                    ZLinkStoreReadResult.Found found => found.Value.StoreNow,
                    ZLinkStoreReadResult.Missing missing => missing.StoreNow,
                    _ => default,
                }
            );
            return result;
        }

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var storeId = _joinedStoreId?.Invoke();
            ZLinkStoreWriteResult result;
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                request = FenceAuthorityMutations(request);
                result = await (
                    lifetime is null
                        ? provider.WriteAsync(request, cancellationToken)
                        : lifetime.Submit<
                            IZLinkLocationStore,
                            ZLinkStoreWriteRequest,
                            ZLinkStoreWriteResult
                        >(
                            request,
                            static (target, value, token) => target.WriteAsync(value, token),
                            cancellationToken
                        )
                ).ConfigureAwait(false);
            }
            catch (Exception error)
            {
                Rethrow(error, cancellationToken);
                throw;
            }
            RecordReachable(true);
            NotifyStoreAnswered(
                storeId,
                result switch
                {
                    ZLinkStoreWriteResult.Applied applied => applied.StoreNow,
                    ZLinkStoreWriteResult.Conflict conflict => conflict.StoreNow,
                    ZLinkStoreWriteResult.Corrupt corrupt => corrupt.StoreNow,
                    _ => default,
                }
            );
            if (result is ZLinkStoreWriteResult.Corrupt)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DataLost,
                    "The Location Store capacity counter is inconsistent."
                );
            return result;
        }

        public async ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var storeId = _joinedStoreId?.Invoke();
            ZLinkStoreScanResult result;
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                result = await (
                    lifetime is null
                        ? provider.ScanAsync(request, cancellationToken)
                        : lifetime.Submit<
                            IZLinkLocationStore,
                            ZLinkStoreScanRequest,
                            ZLinkStoreScanResult
                        >(
                            request,
                            static (target, value, token) => target.ScanAsync(value, token),
                            cancellationToken
                        )
                ).ConfigureAwait(false);
            }
            catch (Exception error)
            {
                Rethrow(error, cancellationToken);
                throw;
            }
            RecordReachable(true);
            if (result is ZLinkStoreScanResult.Page page && page.Value.Items.Count != 0)
                NotifyStoreAnswered(storeId, page.Value.Items[^1].Value.StoreNow);
            return result;
        }

        private void Rethrow(Exception error, CancellationToken cancellationToken)
        {
            if (ZLinkStoreLifetime.IsCallCancellation(error, cancellationToken))
                ExceptionDispatchInfo.Capture(error).Throw();
            if (error is ZLinkFrameworkException frameworkError)
            {
                RecordReachable(frameworkError.Kind != ZLinkFrameworkErrorKind.Unavailable);
                ExceptionDispatchInfo.Capture(error).Throw();
            }
            if (error is ArgumentException)
            {
                RecordReachable(true);
                ExceptionDispatchInfo.Capture(error).Throw();
            }
            RecordReachable(false);
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "Location Store provider is unavailable.",
                innerException: error
            );
        }
    }

    private sealed record DescriptorRecord<T>(
        string OwnerId,
        [property: JsonConverter(
            typeof(Messaging.ZLinkJsonSerializerOptions.FrameworkSigned64JsonConverter)
        )]
            long LeaseGeneration,
        [property: JsonConverter(
            typeof(Messaging.ZLinkJsonSerializerOptions.FrameworkUnsigned64JsonConverter)
        )]
            ulong DescriptorRevision,
        T Descriptor
    )
    {
        [JsonPropertyName(ZLinkLocationRecordJsonFields.RecordVersion)]
        [JsonPropertyOrder(-1)]
        public int RecordVersion { get; init; } = 1;
    }
}
