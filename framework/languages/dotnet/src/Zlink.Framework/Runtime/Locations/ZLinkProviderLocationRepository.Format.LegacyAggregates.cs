using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using Zlink.Framework.Internal;

namespace Zlink.Framework.Runtime.Locations;

internal sealed partial class ZLinkProviderLocationRepository
{
    private const string LegacyAggregatePrefix = Prefix + "aggregate:";

    private enum LegacyAggregateStatus
    {
        Staging,
        Prepared,
        Committed,
        Aborted,
    }

    private sealed record LegacyAggregateHeader(
        Guid AggregateId,
        ulong AggregateGeneration,
        ZLinkMeshNodeDescriptorKey TargetDescriptor,
        ulong TargetDescriptorLifecycleGeneration,
        ZLinkCapacityVector Capacity,
        ZLinkLocationOwnerToken TargetOwner
    )
    {
        internal ZLinkAggregateFence Fence => new(AggregateId, AggregateGeneration);
    }

    private sealed record LegacyAggregateRoot(
        LegacyAggregateHeader Header,
        int ParticipantCount,
        byte[] RequestFingerprint,
        [property: JsonRequired] LegacyAggregateStatus Status,
        [property: JsonRequired] bool ParticipantsNormalized,
        [property: JsonRequired] bool ParticipantsCleaned
    )
    {
        internal bool NeedsAbort =>
            Status is LegacyAggregateStatus.Staging or LegacyAggregateStatus.Prepared;

        internal bool NeedsCapacityRelease =>
            Status == LegacyAggregateStatus.Prepared && CapacityDimensions(Header.Capacity).Any();

        internal bool NeedsNormalization =>
            Status == LegacyAggregateStatus.Committed && !ParticipantsNormalized;

        internal bool HasAllParticipants =>
            Status == LegacyAggregateStatus.Prepared || NeedsNormalization;
    }

    private sealed record LegacyParticipantMeta(
        int Index,
        string Key,
        string ExpectedStoreVersion,
        ZLinkAuthorityGenerationTransition OwnerTransition,
        byte[] AuthorityPayloadSha256,
        ulong TargetAuthorityOwnerGeneration,
        byte[] RequestFingerprint
    );

    private sealed record LegacyParticipant(
        LegacyParticipantMeta Meta,
        ReadOnlyMemory<byte>? Payload
    );

    private sealed record LegacyAuthorityMarker(
        ZLinkAggregateFence? AggregateFence,
        int? AggregateParticipantIndex,
        string? AggregateExpectedStoreVersion
    );

    private sealed record LegacyAggregateSettlement(
        ZLinkStoreKey Key,
        ZLinkStoreValue Value,
        LegacyAggregateRoot Root,
        IReadOnlyList<KeyValuePair<ZLinkStoreKey, ZLinkStoreValue>> Children,
        Dictionary<ZLinkStoreKey, LegacyParticipant> Participants
    )
    {
        internal List<(ZLinkStoreValue Value, ZLinkStoreMutation.Put Write)> Authorities { get; } =
        [];
    }

    private sealed record LegacyAggregateCapacity(
        ZLinkStoreKey Key,
        ZLinkStoreValue Value,
        JsonObject Record,
        Dictionary<(string Dimension, bool Pending), LegacyCapacityField> Counters
    );

    private async ValueTask SettleLegacyAggregatesAsync(CancellationToken cancellationToken)
    {
        while (
            await _provider.ReadAsync(FormatKey, cancellationToken).ConfigureAwait(false)
            is ZLinkStoreReadResult.Missing
        )
        {
            var rows = await ReadLegacyRowsAsync(LegacyAggregatePrefix, null, cancellationToken)
                .ConfigureAwait(false);
            try
            {
                var plans = await PlanLegacySettlementsAsync(rows, cancellationToken)
                    .ConfigureAwait(false);
                var complete = true;
                foreach (var plan in plans)
                {
                    if (
                        !await SettleLegacyAggregateAsync(plan, cancellationToken)
                            .ConfigureAwait(false)
                    )
                    {
                        complete = false;
                        break;
                    }
                }
                if (complete)
                    return;
            }
            catch (ZLinkConfigurationException)
            {
                // Another converter can change a root while we are reading its capacity
                // and authorities. Only diagnose damage against the same aggregate rows.
                if (
                    await _provider.ReadAsync(FormatKey, cancellationToken).ConfigureAwait(false)
                    is ZLinkStoreReadResult.Found
                )
                    return;
                var current = await ReadLegacyRowsAsync(
                        LegacyAggregatePrefix,
                        null,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (
                    rows.Count == current.Count
                    && rows.All(row =>
                        current.TryGetValue(row.Key, out var value)
                        && value.Version == row.Value.Version
                    )
                )
                    throw;
            }
        }
    }

    private async ValueTask<IReadOnlyList<LegacyAggregateSettlement>> PlanLegacySettlementsAsync(
        Dictionary<ZLinkStoreKey, ZLinkStoreValue> rows,
        CancellationToken cancellationToken
    )
    {
        var plans = new Dictionary<ZLinkAggregateFence, LegacyAggregateSettlement>();
        var capacities = new Dictionary<ZLinkStoreKey, LegacyAggregateCapacity>();
        foreach (var group in rows.GroupBy(row => LegacyRootKey(row.Key)))
        {
            var key = group.Key;
            try
            {
                if (!rows.TryGetValue(key, out var value))
                    throw InvalidLegacyAggregate(key, "the root is missing");
                var root = Decode<LegacyAggregateRoot>(value.Bytes);
                var header = root.Header;
                if (
                    header is null
                    || header.AggregateId == Guid.Empty
                    || header.AggregateGeneration is 0 or > MaximumGeneration
                    || Key(
                        FormattableString.Invariant(
                            $"{LegacyAggregatePrefix}{header.AggregateId:N}:{header.AggregateGeneration}"
                        )
                    ) != key
                    || !Enum.IsDefined(root.Status)
                    || root.ParticipantCount < 1
                    || root.RequestFingerprint?.Length != 32
                    || root.ParticipantsNormalized && root.Status != LegacyAggregateStatus.Committed
                    || root.ParticipantsCleaned
                        && root.Status != LegacyAggregateStatus.Aborted
                        && !root.ParticipantsNormalized
                    || string.IsNullOrWhiteSpace(header.TargetOwner.OwnerId)
                    || header.TargetOwner.LeaseGeneration <= 0
                    || string.IsNullOrWhiteSpace(header.TargetDescriptor.MeshName)
                    || header.TargetDescriptor.Rid.IsEmpty
                    || header.TargetDescriptorLifecycleGeneration == 0
                    || header.Capacity is null
                )
                    throw InvalidLegacyAggregate(key, "the root is invalid");
                if (
                    await ReadLiveOwnerAsync(header.TargetOwner, cancellationToken)
                        .ConfigureAwait(false)
                    is not null
                )
                    throw InvalidLegacyAggregate(key, "the target owner lease is live");

                var children = group.Where(row => row.Key != key).ToArray();
                plans.Add(
                    header.Fence,
                    new(
                        key,
                        value,
                        root,
                        children,
                        ReadLegacyParticipants(key, root, children, rows)
                    )
                );

                if (!root.NeedsCapacityRelease)
                    continue;
                var capacityKey = LegacyAggregateCapacityKey(header);
                if (!capacities.TryGetValue(capacityKey, out var capacity))
                {
                    capacity = await ReadLegacyAggregateCapacityAsync(
                            capacityKey,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    capacities.Add(capacityKey, capacity);
                }
                ReleaseLegacyPendingCapacity(header, capacity);
            }
            catch (Exception error) when (IsInvalidLegacyEncoding(error))
            {
                throw InvalidLegacyAggregate(key, error.Message);
            }
        }

        await PlanLegacyAuthorityWritesAsync(plans, cancellationToken).ConfigureAwait(false);
        return plans.Values.ToArray();
    }

    private static ZLinkStoreKey LegacyRootKey(ZLinkStoreKey key)
    {
        var separator = key.Value.IndexOf(':', LegacyAggregatePrefix.Length);
        var child = separator < 0 ? -1 : key.Value.IndexOf(':', separator + 1);
        return child < 0 ? key : Key(key.Value[..child]);
    }

    private static Dictionary<ZLinkStoreKey, LegacyParticipant> ReadLegacyParticipants(
        ZLinkStoreKey rootKey,
        LegacyAggregateRoot root,
        IReadOnlyList<KeyValuePair<ZLinkStoreKey, ZLinkStoreValue>> children,
        Dictionary<ZLinkStoreKey, ZLinkStoreValue> rows
    )
    {
        var participants = new Dictionary<ZLinkStoreKey, LegacyParticipant>();
        foreach (var row in children)
        {
            var suffix = row.Key.Value[(rootKey.Value.Length + 1)..];
            if (suffix.StartsWith("inventory:", StringComparison.Ordinal))
                continue;
            var parts = suffix.Split(':');
            if (
                parts.Length != 3
                || parts[0] != "participant"
                || parts[2] is not ("meta" or "payload")
                || !int.TryParse(
                    parts[1],
                    NumberStyles.None,
                    CultureInfo.InvariantCulture,
                    out var slot
                )
                || parts[1] != slot.ToString(CultureInfo.InvariantCulture)
                || slot >= root.ParticipantCount
            )
                throw InvalidLegacyAggregate(row.Key, "the child key is invalid");
            if (parts[2] == "payload")
            {
                if (!rows.ContainsKey(Key(row.Key.Value[..^"payload".Length] + "meta")))
                    throw InvalidLegacyAggregate(row.Key, "the participant metadata is missing");
                continue;
            }

            var meta = Decode<LegacyParticipantMeta>(row.Value.Bytes);
            if (
                meta.Index != slot
                || string.IsNullOrWhiteSpace(meta.ExpectedStoreVersion)
                || meta.OwnerTransition
                    is not (
                        ZLinkAuthorityGenerationTransition.Preserve
                        or ZLinkAuthorityGenerationTransition.NewOwner
                    )
                || meta.AuthorityPayloadSha256?.Length != 32
                || meta.RequestFingerprint is null
                || !meta.RequestFingerprint.AsSpan().SequenceEqual(root.RequestFingerprint)
                || root.HasAllParticipants
                    && meta.TargetAuthorityOwnerGeneration is 0 or > MaximumGeneration
            )
                throw InvalidLegacyAggregate(row.Key, "the participant metadata is invalid");

            var authorityKey = AuthorityMetaKey(new(meta.Key));
            var payloadKey = Key(row.Key.Value[..^"meta".Length] + "payload");
            ReadOnlyMemory<byte>? payload = null;
            if (rows.TryGetValue(payloadKey, out var stored))
            {
                if (
                    !SHA256
                        .HashData(stored.Bytes.Span)
                        .AsSpan()
                        .SequenceEqual(meta.AuthorityPayloadSha256)
                )
                    throw InvalidLegacyAggregate(
                        payloadKey,
                        "the participant payload digest differs"
                    );
                payload = stored.Bytes;
            }
            else if (root.HasAllParticipants || root.Status == LegacyAggregateStatus.Staging)
                throw InvalidLegacyAggregate(payloadKey, "the participant payload is missing");
            if (!participants.TryAdd(authorityKey, new(meta, payload)))
                throw InvalidLegacyAggregate(row.Key, "the participant authority occurs twice");
        }
        if (root.HasAllParticipants && participants.Count != root.ParticipantCount)
            throw InvalidLegacyAggregate(rootKey, "the participant list is incomplete");
        return participants;
    }

    private async ValueTask PlanLegacyAuthorityWritesAsync(
        Dictionary<ZLinkAggregateFence, LegacyAggregateSettlement> plans,
        CancellationToken cancellationToken
    )
    {
        var required = plans
            .Values.Where(plan => plan.Root.HasAllParticipants)
            .SelectMany(plan => plan.Participants.Keys)
            .ToHashSet();
        var authorityRows = await ReadLegacyRowsAsync(
                AuthorityCanonicalPreimagePrefix,
                row => required.Contains(row.Key) || HasLegacyAuthorityMarker(row.Value.Bytes.Span),
                cancellationToken
            )
            .ConfigureAwait(false);
        foreach (var row in authorityRows)
        {
            var marker = DecodeLegacyAuthorityMarker(row.Key, row.Value);
            if (marker.AggregateFence is not { } fence)
                continue;
            if (
                !plans.TryGetValue(fence, out var plan)
                || plan.Root.ParticipantsNormalized
                || plan.Root.ParticipantsCleaned
                || !plan.Participants.TryGetValue(row.Key, out var participant)
                || marker.AggregateParticipantIndex != participant.Meta.Index
                || marker.AggregateExpectedStoreVersion != participant.Meta.ExpectedStoreVersion
            )
                throw InvalidLegacyAggregate(
                    row.Key,
                    "the authority marker has no matching participant"
                );

            var meta = ReadLegacyAuthority(row.Key, row.Value);
            var replacement = plan.Root.NeedsNormalization
                ? ProjectLegacyCommittedParticipant(row.Key, meta, plan.Root.Header, participant)
                : meta;
            plan.Authorities.Add((row.Value, new(row.Key, Encode(replacement), null)));
        }

        foreach (var plan in plans.Values.Where(plan => plan.Root.HasAllParticipants))
        {
            var marked = plan.Authorities.Select(write => write.Write.Key).ToHashSet();
            foreach (var (key, participant) in plan.Participants)
            {
                if (marked.Contains(key))
                    continue;
                if (!plan.Root.NeedsNormalization || !authorityRows.TryGetValue(key, out var value))
                    throw InvalidLegacyAggregate(
                        key,
                        "the participant authority or marker is missing"
                    );
                var meta = ReadLegacyAuthority(key, value);
                var transition = participant.Meta.OwnerTransition;
                var header = plan.Root.Header;
                if (
                    DecodeLegacyAuthorityMarker(key, value).AggregateFence is not null
                    || !meta.Payload.AsSpan().SequenceEqual(participant.Payload!.Value.Span)
                    || transition == ZLinkAuthorityGenerationTransition.NewOwner
                        && (
                            meta.AuthorityOwnerGeneration
                                != participant.Meta.TargetAuthorityOwnerGeneration
                            || meta.OwnerId != header.TargetOwner.OwnerId
                            || meta.OwnerLeaseGeneration != header.TargetOwner.LeaseGeneration
                            || meta.Allocation.Descriptor != header.TargetDescriptor
                            || meta.Allocation.DescriptorLifecycleGeneration
                                != header.TargetDescriptorLifecycleGeneration
                        )
                )
                    throw InvalidLegacyAggregate(
                        key,
                        "committed authority differs from its publication"
                    );
            }
        }
    }

    private static bool HasLegacyAuthorityMarker(ReadOnlySpan<byte> bytes)
    {
        return HasNonNullField(bytes, "\"aggregateFence\":"u8)
            || HasNonNullField(bytes, "\"aggregateParticipantIndex\":"u8)
            || HasNonNullField(bytes, "\"aggregateExpectedStoreVersion\":"u8);

        static bool HasNonNullField(ReadOnlySpan<byte> bytes, ReadOnlySpan<byte> field)
        {
            var index = bytes.IndexOf(field);
            return index >= 0 && !bytes[(index + field.Length)..].StartsWith("null"u8);
        }
    }

    private static LegacyAuthorityMarker DecodeLegacyAuthorityMarker(
        ZLinkStoreKey key,
        ZLinkStoreValue value
    )
    {
        try
        {
            var marker = Decode<LegacyAuthorityMarker>(value.Bytes);
            if (
                marker.AggregateFence is null
                && (
                    marker.AggregateParticipantIndex is not null
                    || marker.AggregateExpectedStoreVersion is not null
                )
            )
                throw InvalidLegacyAggregate(key, "the authority marker is incomplete");
            return marker;
        }
        catch (Exception error) when (IsInvalidLegacyEncoding(error))
        {
            throw InvalidLegacyAggregate(key, error.Message);
        }
    }

    private static AuthorityMeta ReadLegacyAuthority(ZLinkStoreKey key, ZLinkStoreValue value)
    {
        try
        {
            var meta = DecodeAuthorityMeta(value.Bytes);
            if (
                meta.Participant is not null
                || meta.Payload is null
                || meta.Allocation is null
                || meta.ReservedCreation is not null
            )
                throw InvalidLegacyAggregate(key, "the legacy authority is invalid");
            return meta;
        }
        catch (Exception error) when (IsInvalidLegacyEncoding(error))
        {
            throw InvalidLegacyAggregate(key, error.Message);
        }
    }

    private static AuthorityMeta ProjectLegacyCommittedParticipant(
        ZLinkStoreKey key,
        AuthorityMeta authority,
        LegacyAggregateHeader target,
        LegacyParticipant participant
    )
    {
        // v0.34.1 staged the final opaque payload, including any relocation envelope.
        // The authority's aggregate.relocation is also carried through unchanged.
        try
        {
            return ApplyCommittedParticipant(
                authority,
                participant.Meta.OwnerTransition,
                participant.Payload!.Value.ToArray(),
                participant.Meta.TargetAuthorityOwnerGeneration,
                target.TargetOwner,
                target.TargetDescriptor,
                target.TargetDescriptorLifecycleGeneration
            );
        }
        catch (ZLinkRelocationDataLostException error)
        {
            throw InvalidLegacyAggregate(key, error.Message);
        }
    }

    private async ValueTask<bool> SettleLegacyAggregateAsync(
        LegacyAggregateSettlement plan,
        CancellationToken cancellationToken
    )
    {
        var root = plan.Root;
        var version = plan.Value.Version;
        if (root.NeedsAbort)
        {
            var aborted = JsonNode.Parse(plan.Value.Bytes.Span)!.AsObject();
            aborted["status"] = (int)LegacyAggregateStatus.Aborted;
            var conditions = new List<ZLinkStoreCondition>();
            var mutations = new List<ZLinkStoreMutation>
            {
                new ZLinkStoreMutation.Put(plan.Key, Encode(aborted), null),
            };
            if (root.NeedsCapacityRelease)
            {
                var capacity = await ReadLegacyAggregateCapacityAsync(
                        LegacyAggregateCapacityKey(root.Header),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                ReleaseLegacyPendingCapacity(root.Header, capacity);
                conditions.Add(
                    new ZLinkStoreCondition.Version(capacity.Key, capacity.Value.Version)
                );
                mutations.Add(
                    new ZLinkStoreMutation.Put(capacity.Key, Encode(capacity.Record), null)
                );
            }
            if (
                !await WriteLegacyAggregateBatchAsync(
                        plan.Key,
                        version,
                        conditions,
                        mutations,
                        cancellationToken
                    )
                    .ConfigureAwait(false)
            )
                return false;
            var current = await _provider
                .ReadAsync(plan.Key, cancellationToken)
                .ConfigureAwait(false);
            if (current is not ZLinkStoreReadResult.Found abortedRoot)
                return true;
            version = abortedRoot.Value.Version;
        }

        foreach (var (value, write) in plan.Authorities)
        {
            if (
                !await WriteLegacyAggregateBatchAsync(
                        plan.Key,
                        version,
                        [new ZLinkStoreCondition.Version(write.Key, value.Version)],
                        [write],
                        cancellationToken
                    )
                    .ConfigureAwait(false)
            )
                return false;
        }
        if (root.NeedsNormalization)
        {
            var normalized = JsonNode.Parse(plan.Value.Bytes.Span)!.AsObject();
            normalized["participantsNormalized"] = true;
            if (
                !await WriteLegacyAggregateBatchAsync(
                        plan.Key,
                        version,
                        [],
                        [new ZLinkStoreMutation.Put(plan.Key, Encode(normalized), null)],
                        cancellationToken
                    )
                    .ConfigureAwait(false)
            )
                return false;
            var current = await _provider
                .ReadAsync(plan.Key, cancellationToken)
                .ConfigureAwait(false);
            if (current is not ZLinkStoreReadResult.Found normalizedRoot)
                return true;
            version = normalizedRoot.Value.Version;
        }

        foreach (
            var chunk in plan
                .Children.OrderBy(static row =>
                    row.Key.Value.EndsWith(":meta", StringComparison.Ordinal)
                )
                // Each batch also names the aggregate root and the Store ID.
                .Chunk(ZLinkLocationStoreLimits.MaximumUniqueKeys - 2)
        )
        {
            if (
                !await WriteLegacyAggregateBatchAsync(
                        plan.Key,
                        version,
                        chunk.Select(row =>
                            (ZLinkStoreCondition)
                                new ZLinkStoreCondition.Version(row.Key, row.Value.Version)
                        ),
                        chunk
                            .Select(row =>
                                (ZLinkStoreMutation)new ZLinkStoreMutation.Delete(row.Key)
                            )
                            .ToArray(),
                        cancellationToken
                    )
                    .ConfigureAwait(false)
            )
                return false;
        }
        return await WriteLegacyAggregateBatchAsync(
                plan.Key,
                version,
                [],
                [new ZLinkStoreMutation.Delete(plan.Key)],
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private ValueTask<bool> WriteLegacyAggregateBatchAsync(
        ZLinkStoreKey root,
        ZLinkStoreVersion version,
        IEnumerable<ZLinkStoreCondition> conditions,
        IReadOnlyList<ZLinkStoreMutation> mutations,
        CancellationToken cancellationToken
    ) =>
        WriteMigrationBatchAsync(
            new([new ZLinkStoreCondition.Version(root, version), .. conditions], mutations),
            cancellationToken
        );

    private static ZLinkStoreKey LegacyAggregateCapacityKey(LegacyAggregateHeader header) =>
        Key(
            $"{LegacyCapacityPrefix}{EncodeLegacyCapacityComponent(header.TargetDescriptor.MeshName)}:{EncodeLegacyCapacityComponent(header.TargetDescriptor.Rid.ToString())}"
        );

    private static string EncodeLegacyCapacityComponent(string value) =>
        Uri.EscapeDataString(value)
            .Replace("%21", "!", StringComparison.Ordinal)
            .Replace("%27", "'", StringComparison.Ordinal)
            .Replace("%28", "(", StringComparison.Ordinal)
            .Replace("%29", ")", StringComparison.Ordinal)
            .Replace("%2A", "*", StringComparison.Ordinal);

    private async ValueTask<LegacyAggregateCapacity> ReadLegacyAggregateCapacityAsync(
        ZLinkStoreKey key,
        CancellationToken cancellationToken
    )
    {
        if (
            await _provider.ReadAsync(key, cancellationToken).ConfigureAwait(false)
            is not ZLinkStoreReadResult.Found found
        )
            throw InvalidLegacyAggregate(key, "the target capacity row is missing");
        var (record, counters) = DecodeLegacyCapacity(key, found.Value.Bytes);
        return new(key, found.Value, record, counters);
    }

    private static void ReleaseLegacyPendingCapacity(
        LegacyAggregateHeader header,
        LegacyAggregateCapacity capacity
    )
    {
        foreach (var (dimension, count) in CapacityDimensions(header.Capacity))
        {
            if (
                !capacity.Counters.TryGetValue((dimension, true), out var field)
                || count <= 0
                || field.Row[field.Name]!.GetValue<long>() < count
            )
                throw InvalidLegacyAggregate(capacity.Key, "the pending capacity is invalid");
            field.Row[field.Name] = field.Row[field.Name]!.GetValue<long>() - count;
        }
    }

    private async ValueTask<Dictionary<ZLinkStoreKey, ZLinkStoreValue>> ReadLegacyRowsAsync(
        string prefix,
        Func<KeyValuePair<ZLinkStoreKey, ZLinkStoreValue>, bool>? include,
        CancellationToken cancellationToken
    )
    {
        var rows = new Dictionary<ZLinkStoreKey, ZLinkStoreValue>();
        ZLinkStoreScanCursor? cursor = null;
        do
        {
            var scan = await ScanMigrationPageAsync(prefix, cursor, cancellationToken)
                .ConfigureAwait(false);
            if (scan is ZLinkStoreScanResult.Expired)
            {
                rows.Clear();
                cursor = null;
                continue;
            }
            var page = ((ZLinkStoreScanResult.Page)scan).Value;
            foreach (var row in page.Items)
                if (include is null || include(row))
                    rows[row.Key] = row.Value;
            cursor = page.NextCursor;
            if (cursor is null)
                return rows;
        } while (true);
    }

    private static bool IsInvalidLegacyEncoding(Exception error) =>
        error is not ZLinkConfigurationException
        && error
            is JsonException
                or InvalidDataException
                or FormatException
                or ArgumentException
                or InvalidOperationException
                or OverflowException;

    private static ZLinkConfigurationException InvalidLegacyAggregate(
        ZLinkStoreKey key,
        string reason
    ) => new($"Cannot settle v11 aggregate record '{key.Value}': {reason}.");
}
