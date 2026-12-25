using System.Collections.Concurrent;
using System.Globalization;
using System.Text.Json;
using Zlink.Framework.Internal;

namespace Zlink.Framework.Runtime.Locations;

internal sealed partial class ZLinkProviderLocationRepository
{
    private readonly object _isolationCleanupGate = new();
    private Task? _isolationCleanupTask;
    internal Task? IsolationCleanupTask => Volatile.Read(ref _isolationCleanupTask);

    // Remember only unacknowledged tokens actually observed after the release floor.
    // The existing owner wait owns the monotonic observation of invalidity.
    private readonly ConcurrentDictionary<
        (string Generation, ZLinkLocationOwnerToken Owner),
        byte
    > _unconfirmedHolders = new();

    private void ForgetReleasedHolders(IReadOnlyList<IsolationMarker> markers)
    {
        if (_unconfirmedHolders.IsEmpty)
            return;
        var current = markers.Select(marker => marker.IsolationGeneration).ToHashSet();
        foreach (var key in _unconfirmedHolders.Keys)
            if (!current.Contains(key.Generation))
                _unconfirmedHolders.TryRemove(key, out _);
    }

    // Work only on the set for which this heartbeat closed local admission.
    // Re-read the marker and raw record after the lease and acknowledgments commit.
    internal void ScheduleIsolatedAuthorityRelease(
        IsolationScan isolated,
        TimeSpan minimumAge,
        CancellationToken cancellationToken
    )
    {
        lock (_isolationCleanupGate)
        {
            if (_isolationCleanupTask is { IsCompleted: false })
                return;
            _isolationCleanupTask = ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(() =>
                Task.Run(async () =>
                {
                    try
                    {
                        await ReleaseIsolatedAuthoritiesCoreAsync(
                                isolated,
                                minimumAge,
                                cancellationToken
                            )
                            .ConfigureAwait(false);
                    }
                    catch (Exception error)
                    {
                        System.Diagnostics.Trace.TraceWarning(
                            "Authority isolation cleanup scan remains pending: {0}",
                            error.Message
                        );
                    }
                })
            );
        }
    }

    private async ValueTask ReleaseIsolatedAuthoritiesCoreAsync(
        IsolationScan isolated,
        TimeSpan minimumAge,
        CancellationToken cancellationToken
    )
    {
        foreach (var authority in isolated.Keys)
        {
            var rawKey = AuthorityMetaKey(authority);
            try
            {
                await TryReleaseIsolationAsync(
                        rawKey,
                        isolated.StartedAt,
                        minimumAge,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception error)
                when (error
                        is JsonException
                            or InvalidDataException
                            or OverflowException
                            or EndOfStreamException
                    || error is ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.DataLost }
                )
            {
                // Malformed cleanup evidence keeps the marker and cannot invalidate an acknowledged lease.
                ZLinkLocationStoreFailure.ObserveDataLost(authority, error, rawKey.Value);
            }
            catch (Exception error)
                when (ZLinkLocationStoreFailure.IsUnavailable(error, cancellationToken))
            {
                System.Diagnostics.Trace.TraceWarning(
                    "Authority isolation cleanup unavailable for Store key '{0}': {1}",
                    rawKey.Value.Replace("\0", @"\0", StringComparison.Ordinal),
                    error.Message
                );
            }
            catch (Exception error)
            {
                System.Diagnostics.Trace.TraceWarning(
                    "Authority isolation cleanup remains pending for Store key '{0}': {1}",
                    rawKey.Value.Replace("\0", @"\0", StringComparison.Ordinal),
                    error.Message
                );
            }
        }
    }

    private async ValueTask TryReleaseIsolationAsync(
        ZLinkStoreKey rawKey,
        DateTimeOffset scanStartedAt,
        TimeSpan minimumAge,
        CancellationToken cancellationToken
    )
    {
        var markerKey = IsolationKey(rawKey);
        var read = await _provider.ReadAsync(markerKey, cancellationToken).ConfigureAwait(false);
        if (read is not ZLinkStoreReadResult.Found isolated)
            return;
        var marker = DecodeIsolation(markerKey, isolated.Value);
        if (marker.IsolatedAtStoreMs.ValueKind == System.Text.Json.JsonValueKind.Null)
        {
            await RecordIsolationTimeAsync(
                    marker,
                    isolated.Value.Version,
                    isolated.Value.StoreNow,
                    cancellationToken
                )
                .ConfigureAwait(false);
            return;
        }
        var q = IsolationTime(marker);
        // Only a complete scan started after the lower bound can exclude expired
        // generations without a separate history of all lease holders.
        if (scanStartedAt.ToUnixTimeMilliseconds() - q < minimumAge.TotalMilliseconds)
            return;

        var current = await _provider.ReadAsync(rawKey, cancellationToken).ConfigureAwait(false);
        if (
            current is not ZLinkStoreReadResult.Found raw
            || raw.Value.Version.Value != marker.BrokenRawVersion
        )
            throw new InvalidDataException(
                "The isolated raw authority no longer matches its marker."
            );
        var (revisionCondition, revision, _) = await ReadIsolationRevisionAsync(cancellationToken)
            .ConfigureAwait(false);
        if (revisionCondition is not ZLinkStoreCondition.Version)
            throw new InvalidDataException("The isolated authority has no domain revision.");
        var conditions = new List<ZLinkStoreCondition>
        {
            new ZLinkStoreCondition.Version(markerKey, isolated.Value.Version),
            new ZLinkStoreCondition.Version(rawKey, raw.Value.Version),
            revisionCondition,
        };
        var mutations = new List<ZLinkStoreMutation>
        {
            new ZLinkStoreMutation.Delete(rawKey),
            new ZLinkStoreMutation.Delete(markerKey),
            AdvanceIsolationRevision(revision),
        };
        await AddIsolationCleanupAsync(marker, raw.Value, conditions, mutations, cancellationToken)
            .ConfigureAwait(false);
        if (
            !await AddHolderConditionsAsync(marker, conditions, mutations, cancellationToken)
                .ConfigureAwait(false)
        )
            return;
        var batch = new ZLinkStoreWriteRequest(conditions, mutations);
        if (!FitsProviderBatch(batch))
            throw new InvalidDataException("Isolation cleanup exceeds one Location Store batch.");
        await _provider.WriteAsync(batch, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<bool> AddHolderConditionsAsync(
        IsolationMarker marker,
        List<ZLinkStoreCondition> conditions,
        List<ZLinkStoreMutation> mutations,
        CancellationToken cancellationToken
    )
    {
        // Every new claim advances this counter. Fence the complete scan, including a
        // previously unknown owner whose claim could otherwise leave a new ACK behind.
        var counter = await _provider
            .ReadAsync(OwnerCounterKey, cancellationToken)
            .ConfigureAwait(false);
        if (counter is not ZLinkStoreReadResult.Found issued)
            return false;
        conditions.Add(new ZLinkStoreCondition.Version(OwnerCounterKey, issued.Value.Version));
        var acknowledgments = new HashSet<ZLinkLocationOwnerToken>();
        var prefix = OpaqueRecordPrefix(
            "authority-isolation-ack",
            marker.Kind,
            marker.Id,
            marker.IsolationGeneration
        );
        await foreach (
            var (key, value) in ScanIsolationRowsAsync(prefix, cancellationToken)
                .ConfigureAwait(false)
        )
        {
            var ack = Decode<IsolationAck>(value.Bytes);
            if (
                string.IsNullOrEmpty(ack.OwnerId)
                || !long.TryParse(
                    ack.LeaseGeneration,
                    NumberStyles.None,
                    CultureInfo.InvariantCulture,
                    out var generation
                )
                || generation <= 0
            )
                return false;
            var owner = new ZLinkLocationOwnerToken(ack.OwnerId, generation);
            if (key != marker.AckKey(owner) || ack != Acknowledgment(marker, owner))
                return false;
            acknowledgments.Add(owner);
            conditions.Add(new ZLinkStoreCondition.Version(key, value.Version));
            mutations.Add(new ZLinkStoreMutation.Delete(key));
            if (conditions.Count > ZLinkLocationStoreLimits.MaximumUniqueKeys)
                return false;
        }
        var unconfirmed = new HashSet<ZLinkLocationOwnerToken>();
        await foreach (
            var (key, value) in ScanIsolationRowsAsync(
                    OpaqueRecordPrefix("owner-lease"),
                    cancellationToken
                )
                .ConfigureAwait(false)
        )
        {
            var lease = DecodeOwner(value.Bytes);
            var owner = new ZLinkLocationOwnerToken(lease.OwnerId, lease.LeaseGeneration);
            if (
                key != OwnerKey(owner.OwnerId)
                || value.ExpiresAt is null
                || value.ExpiresAt <= value.StoreNow
            )
                return false;
            if (!acknowledgments.Contains(owner))
                unconfirmed.Add(owner);
            conditions.Add(new ZLinkStoreCondition.Version(key, value.Version));
            if (conditions.Count > ZLinkLocationStoreLimits.MaximumUniqueKeys)
                return false;
        }
        // Every scan that sees a live lease without its acknowledgment records the sighting
        // and restarts that lease's release wait.
        foreach (var owner in unconfirmed)
        {
            _ownerLeaseReleaseWait.ForgetAuthority(owner);
            _unconfirmedHolders.TryAdd((marker.IsolationGeneration, owner), 0);
        }
        if (acknowledgments.Count == 0)
            return false;
        if (_unconfirmedHolders.IsEmpty)
            return true;
        var ready = unconfirmed.Count == 0;
        foreach (var holder in _unconfirmedHolders.Keys)
        {
            if (holder.Generation != marker.IsolationGeneration)
                continue;
            var owner = holder.Owner;
            if (acknowledgments.Contains(owner))
            {
                _unconfirmedHolders.TryRemove(holder, out _);
                continue;
            }
            if (unconfirmed.Contains(owner))
                continue;
            var key = OwnerKey(owner.OwnerId);
            var read = await _provider.ReadAsync(key, cancellationToken).ConfigureAwait(false);
            if (IsOwnerLeaseLive(read, owner))
                return false;
            ready &= _ownerLeaseReleaseWait.HasElapsed(owner, _ownerLeaseFencingMargin);
            AddCondition(
                conditions,
                read is ZLinkStoreReadResult.Found current
                    ? new ZLinkStoreCondition.Version(key, current.Value.Version)
                    : new ZLinkStoreCondition.Missing(key)
            );
            if (conditions.Count > ZLinkLocationStoreLimits.MaximumUniqueKeys)
                return false;
        }
        return ready;
    }

    private async ValueTask AddIsolationCleanupAsync(
        IsolationMarker marker,
        ZLinkStoreValue raw,
        List<ZLinkStoreCondition> conditions,
        List<ZLinkStoreMutation> mutations,
        CancellationToken cancellationToken
    )
    {
        var incarnation = await ReadGenerationCounterAsync(
                ObjectGenerationCounterKey(marker.Authority),
                cancellationToken
            )
            .ConfigureAwait(false);
        var owner = await ReadGenerationCounterAsync(
                AuthorityOwnerGenerationCounterKey(marker.Authority),
                cancellationToken
            )
            .ConfigureAwait(false);
        conditions.Add(incarnation.Condition);
        conditions.Add(owner.Condition);
        if (
            incarnation.Condition is ZLinkStoreCondition.Missing
            && owner.Condition is ZLinkStoreCondition.Missing
        )
            return;

        // A malformed envelope cannot supply the release inputs. Only independent
        // canonical fields of a previously issued allocation are usable here.
        var meta = DecodeAuthorityMeta(raw.Bytes);
        var allocation = meta.Allocation;
        var actor = allocation.ObjectKind == ZLinkPlacementObjectKind.Actor;
        var reserved = allocation.State == ZLinkPlacementAllocationState.Reserved;
        if (
            incarnation.Condition is ZLinkStoreCondition.Missing
            || owner.Condition is ZLinkStoreCondition.Missing
            || incarnation.Value <= meta.ObjectGeneration
            || owner.Value <= meta.AuthorityOwnerGeneration
            || meta.Aggregate is not null
            || meta.VisibleStoreVersion is not null
            || reserved != (meta.ReservedCreation is not null)
            || actor != (marker.Kind == "actor")
            || allocation.Capacity is not { } capacity
            || (
                actor
                    ? capacity is not { Actors: 1, Spots: 0, SpotType: null }
                    : capacity is not { Actors: 0, Spots: 1, SpotType.Count: 1 }
                        || capacity.SpotType.ObjectKind != allocation.ObjectKind
                        || capacity.SpotType.StableType != allocation.StableType
            )
            || ZLinkRelocationAuthorityPayloadCodec.TryDecode(meta.Payload, out _)
            || ZLinkLocationStoreFailure.CanReadTypedAuthorityPayload(
                meta.Payload,
                allocation.ObjectKind
            )
        )
            throw new InvalidDataException(
                "The isolated authority lacks independent cleanup inputs."
            );
        if (
            !reserved
            && allocation.ObjectKind == ZLinkPlacementObjectKind.UserSpot
            && (
                await ReadEndedUserSpotMembersAsync(
                        marker.Id,
                        meta.ObjectGeneration,
                        cancellationToken
                    )
                    .ConfigureAwait(false)
            ).Count != 0
        )
            throw new InvalidDataException("The isolated Spot still has members.");

        if (meta.ReservedCreation is { } pending)
        {
            var keepsRecord = ZLinkReservedObjectCreation.KindKeepsRecord(allocation.ObjectKind);
            if (
                string.IsNullOrEmpty(pending.ReservationId)
                || (!keepsRecord && string.IsNullOrEmpty(pending.RequestContentReference))
                || pending.RequestSha256.Length != 32
                || pending.RequestEncodedSize < 0
            )
                throw new InvalidDataException("The isolated reservation is incomplete.");
            if (keepsRecord)
            {
                var key = CreationRequestKey(pending.ReservationId);
                var read = await _provider.ReadAsync(key, cancellationToken).ConfigureAwait(false);
                if (
                    read is ZLinkStoreReadResult.Found foundRequest
                    && !pending.MatchesRequest(foundRequest.Value.Bytes)
                )
                    throw new InvalidDataException(
                        "The creation request does not match the isolated reservation."
                    );
                conditions.Add(
                    read is ZLinkStoreReadResult.Found request
                        ? new ZLinkStoreCondition.Version(key, request.Value.Version)
                        : new ZLinkStoreCondition.Missing(key)
                );
                mutations.Add(new ZLinkStoreMutation.Delete(key));
            }
        }

        var descriptor = MeshKey(allocation.Descriptor.MeshName, allocation.Descriptor.Rid);
        var state = await _provider.ReadAsync(descriptor, cancellationToken).ConfigureAwait(false);
        conditions.Add(
            state is ZLinkStoreReadResult.Found found
                ? new ZLinkStoreCondition.Version(descriptor, found.Value.Version)
                : new ZLinkStoreCondition.Missing(descriptor)
        );
        AddCapacityMutations(
            mutations,
            allocation,
            pending: reserved ? -1 : 0,
            active: reserved ? 0 : -1
        );
    }
}
