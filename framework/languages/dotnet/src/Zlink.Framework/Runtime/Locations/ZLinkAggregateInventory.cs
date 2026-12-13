using System.Globalization;
using System.Text;
using System.Text.Json;
using Zlink.Framework.Internal;

namespace Zlink.Framework.Runtime.Locations;

internal static class ZLinkAggregateInventory
{
    private const int MaxPageBytes = 1024 * 1024;
    private const int MaxMembershipMutationBytes = 1024 * 1024;
    private const int MaxPageItems = 1024;
    private const int MaxTreeLevels = 32;
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);

    internal static readonly ReadOnlyMemory<byte> NoMembershipMutation = "[]"u8.ToArray();

    // Record properties are declared in RFC 8785 order. All numeric fields are Int32.
    internal sealed record Entry(
        string AuthorityKey,
        string AuthorityPayloadSha256,
        string ExpectedStoreVersion,
        int Index,
        string MembershipMutationSha256,
        string OwnerTransition
    )
    {
        [System.Text.Json.Serialization.JsonIgnore]
        internal ZLinkAuthorityGenerationTransition Transition =>
            OwnerTransition == "newOwner"
                ? ZLinkAuthorityGenerationTransition.NewOwner
                : ZLinkAuthorityGenerationTransition.Preserve;
    }

    private sealed record Reference(
        int EntryCount,
        int Index,
        int Level,
        string Sha256,
        int StartIndex
    );

    private sealed record Page(
        Reference[] Children,
        Entry[] Entries,
        int EntryCount,
        int Index,
        int Level,
        int StartIndex
    );

    private sealed record Root(
        string DigestSha256,
        int TopLevel,
        Reference[] TopPages,
        int TotalCount
    );

    internal sealed record Participant(
        Entry Entry,
        ReadOnlyMemory<byte> Payload,
        ReadOnlyMemory<byte> Mutation
    );

    private sealed record Tree(Root Root, IReadOnlyList<(Page Page, byte[] Bytes)> Pages);

    internal sealed record Aggregate(
        string AggregateGeneration,
        string AggregateId,
        AggregateCapacity Capacity,
        string InventoryDigestSha256,
        int ParticipantCount,
        string State,
        AggregateDescriptor TargetDescriptor,
        string TargetDescriptorLifecycleGeneration,
        AggregateOwner TargetOwner
    );

    internal static Aggregate Describe(ZLinkAggregatePrepareRequest request, string digest) =>
        Describe(
            new(request.AggregateId, request.AggregateGeneration),
            "preparing",
            request.Participants.Count,
            digest,
            request.TargetDescriptor,
            request.TargetDescriptorLifecycleGeneration,
            request.Capacity,
            request.TargetOwner
        );

    internal static Aggregate DecodeAggregate(
        string prefix,
        ZLinkStoreKey key,
        ReadOnlyMemory<byte> bytes
    )
    {
        try
        {
            var aggregate = Decode<Aggregate>(bytes);
            if (
                aggregate.AggregateId is null
                || aggregate.AggregateGeneration is null
                || aggregate.State is not ("preparing" or "prepared" or "committed" or "aborted")
                || aggregate.ParticipantCount < 0
                || !IsHash(aggregate.InventoryDigestSha256)
                || aggregate.TargetOwner is null
                || string.IsNullOrEmpty(aggregate.TargetOwner.OwnerId)
                || aggregate.TargetOwner.OwnerLeaseGeneration is null
                || aggregate.TargetDescriptor is null
                || string.IsNullOrEmpty(aggregate.TargetDescriptor.MeshName)
                || aggregate.TargetDescriptor.RoutingIdHex is null
                || aggregate.TargetDescriptorLifecycleGeneration is null
                || aggregate.Capacity is null
                || aggregate.Capacity.Actors < 0
                || aggregate.Capacity.Spots < 0
                || aggregate.Capacity.SpotType
                    is { Count: <= 0 }
                        or { ObjectKind: null }
                        or { StableType: null or "" }
            )
                throw DataLost(key);
            var fence = Fence(aggregate);
            var request = ToRequest(aggregate, []);
            if (
                fence.AggregateId == Guid.Empty
                || AggregateKey(prefix, fence) != key
                || aggregate.TargetDescriptor.RoutingIdHex != request.TargetDescriptor.Rid.ToHex()
            )
                throw DataLost(key);
            return aggregate;
        }
        catch (Exception error)
            when (error
                    is JsonException
                        or FormatException
                        or ArgumentException
                        or InvalidOperationException
                        or InvalidDataException
                        or OverflowException
            )
        {
            throw DataLost(key);
        }
    }

    internal static bool SameAggregateRequest(Aggregate actual, Aggregate expected) =>
        actual with { State = expected.State } == expected;

    internal static ZLinkAggregateFence Fence(Aggregate aggregate) =>
        new(Guid.ParseExact(aggregate.AggregateId, "D"), Generation(aggregate.AggregateGeneration));

    private static ulong Generation(string text)
    {
        var value = ulong.Parse(text, NumberStyles.None, CultureInfo.InvariantCulture);
        return value != 0 && value.ToString(CultureInfo.InvariantCulture) == text
            ? value
            : throw new FormatException("Invalid aggregate generation.");
    }

    internal static ZLinkAggregatePrepareRequest ToRequest(
        Aggregate aggregate,
        IReadOnlyList<ZLinkAggregateParticipant> participants
    ) =>
        new(
            Fence(aggregate).AggregateId,
            Generation(aggregate.AggregateGeneration),
            participants,
            Convert.FromHexString(aggregate.InventoryDigestSha256),
            new(
                aggregate.TargetDescriptor.MeshName,
                RoutingId.FromHex(aggregate.TargetDescriptor.RoutingIdHex)
            ),
            Generation(aggregate.TargetDescriptorLifecycleGeneration),
            new(
                aggregate.Capacity.Actors,
                aggregate.Capacity.Spots,
                aggregate.Capacity.SpotType is { } spot
                    ? new(
                        spot.ObjectKind switch
                        {
                            "userSpot" => ZLinkPlacementObjectKind.UserSpot,
                            "instanceSpot" => ZLinkPlacementObjectKind.InstanceSpot,
                            _ => throw new FormatException("Invalid aggregate spot type."),
                        },
                        spot.StableType,
                        spot.Count
                    )
                    : null
            ),
            new(
                aggregate.TargetOwner.OwnerId,
                checked((long)Generation(aggregate.TargetOwner.OwnerLeaseGeneration))
            )
        );

    internal sealed record AggregateCapacity(int Actors, AggregateSpotType? SpotType, int Spots);

    internal sealed record AggregateSpotType(int Count, string ObjectKind, string StableType);

    internal sealed record AggregateDescriptor(string MeshName, string RoutingIdHex);

    internal sealed record AggregateOwner(string OwnerId, string OwnerLeaseGeneration);

    internal static ZLinkAggregateFence RelocationFence(Guid relocationId) => new(relocationId, 1);

    internal static string AggregatePrefix(string prefix) => prefix + "aggregate:";

    internal static ZLinkStoreKey AggregateKey(string prefix, ZLinkAggregateFence fence) =>
        new(
            FormattableString.Invariant(
                $"{AggregatePrefix(prefix)}{fence.AggregateId:D}:{fence.AggregateGeneration}"
            )
        );

    internal static Aggregate Describe(
        ZLinkAggregateFence fence,
        string state,
        int participantCount,
        string digest,
        ZLinkMeshNodeDescriptorKey descriptor,
        ulong descriptorLifecycleGeneration,
        ZLinkCapacityVector capacity,
        ZLinkLocationOwnerToken owner
    ) =>
        new(
            fence.AggregateGeneration.ToString(System.Globalization.CultureInfo.InvariantCulture),
            fence.AggregateId.ToString("D"),
            new(
                capacity.Actors,
                capacity.SpotType is { } spotType
                    ? new(
                        spotType.Count,
                        spotType.ObjectKind switch
                        {
                            ZLinkPlacementObjectKind.UserSpot => "userSpot",
                            ZLinkPlacementObjectKind.InstanceSpot => "instanceSpot",
                            _ => throw new ArgumentOutOfRangeException(nameof(capacity)),
                        },
                        spotType.StableType
                    )
                    : null,
                capacity.Spots
            ),
            digest,
            participantCount,
            state,
            new(descriptor.MeshName, descriptor.Rid.ToHex()),
            descriptorLifecycleGeneration.ToString(
                System.Globalization.CultureInfo.InvariantCulture
            ),
            new(
                owner.OwnerId,
                owner.LeaseGeneration.ToString(System.Globalization.CultureInfo.InvariantCulture)
            )
        );

    internal static ZLinkStoreKey RootKey(string prefix, ZLinkAggregateFence fence) =>
        new(KeyPrefix(prefix, fence) + "root");

    internal static string KeyPrefix(string prefix, ZLinkAggregateFence fence) =>
        FormattableString.Invariant(
            $"{prefix}aggregate-inventory:{fence.AggregateId:D}:{fence.AggregateGeneration}:"
        );

    internal static ZLinkStoreKey PageKey(
        string prefix,
        ZLinkAggregateFence fence,
        int level,
        int index
    ) => new(KeyPrefix(prefix, fence) + FormattableString.Invariant($"page:{level}:{index}"));

    internal static ZLinkStoreKey ParticipantKey(
        string prefix,
        ZLinkAggregateFence fence,
        int index,
        bool membership
    ) =>
        new(
            KeyPrefix(prefix, fence)
                + FormattableString.Invariant($"participant:{index}:")
                + (membership ? "membershipMutation" : "authorityPayload")
        );

    internal static Participant[] PreparePublication(
        IReadOnlyList<ZLinkAggregateParticipant> participants
    ) =>
        Prepare(
            participants
                .Select(static participant =>
                    participant.MembershipMutation.IsEmpty
                        ? participant with
                        {
                            MembershipMutation = NoMembershipMutation,
                        }
                        : participant
                )
                .ToArray()
        );

    private static Participant[] Prepare(IReadOnlyList<ZLinkAggregateParticipant> participants) =>
        // Canonical authority keys are ASCII, including percent-encoded identities.
        participants
            .OrderBy(static participant => participant.Key.Value, StringComparer.Ordinal)
            .Select(
                static (participant, index) =>
                {
                    var mutation = participant.MembershipMutation;
                    if (participant.AuthorityPayload.Length > MaxPageBytes)
                        throw new ArgumentOutOfRangeException(
                            nameof(participants),
                            "Invalid authority payload size."
                        );
                    if (!ValidMembershipMutationLength(mutation.Length))
                        throw new ArgumentOutOfRangeException(
                            nameof(participants),
                            "Invalid membership mutation size."
                        );
                    var entry = new Entry(
                        participant.Key.Value,
                        ZLinkRelocationInventoryHash.Compute(participant.AuthorityPayload.Span),
                        participant.ExpectedStoreVersion,
                        index,
                        ZLinkRelocationInventoryHash.Compute(mutation.Span),
                        participant.OwnerTransition == ZLinkAuthorityGenerationTransition.NewOwner
                            ? "newOwner"
                            : "preserve"
                    );
                    if (!IsEntryValid(entry))
                        throw new ArgumentException(
                            "Invalid aggregate inventory participant.",
                            nameof(participants)
                        );
                    return new Participant(entry, participant.AuthorityPayload, mutation);
                }
            )
            .ToArray();

    internal static string Plan(IReadOnlyList<ZLinkAggregateParticipant> participants) =>
        PlanPrepared(Prepare(participants)).Digest;

    internal sealed class PlanData
    {
        private readonly Tree _tree;
        private readonly IReadOnlyList<Participant> _participants;

        internal PlanData(IReadOnlyList<Participant> participants)
        {
            _participants = participants;
            _tree = Build(participants.Select(static participant => participant.Entry).ToArray());
        }

        internal string Digest => _tree.Root.DigestSha256;

        internal ValueTask SealAsync(
            IZLinkLocationStore store,
            string prefix,
            ZLinkAggregateFence fence,
            CancellationToken cancellationToken
        ) => WriteAsync(store, prefix, fence, _tree, _participants, cancellationToken);
    }

    internal static PlanData PlanPrepared(IReadOnlyList<Participant> participants) =>
        new(participants);

    private static Tree Build(IReadOnlyList<Entry> entries)
    {
        for (var index = 1; index < entries.Count; index++)
            if (
                StringComparer.Ordinal.Compare(
                    entries[index - 1].AuthorityKey,
                    entries[index].AuthorityKey
                ) >= 0
            )
                throw new ArgumentException(
                    "Aggregate inventory authority keys must be strictly ordered.",
                    nameof(entries)
                );
        var pages = new List<(Page, byte[])>();
        var level = 0;
        var references = Pack(
            entries.Count,
            (index, start, count) =>
                new Page([], entries.Skip(start).Take(count).ToArray(), count, index, 0, start)
        );
        while (references.Length > 1)
        {
            level++;
            var previous = references;
            references = Pack(
                previous.Length,
                (index, start, count) =>
                {
                    var children = previous.AsSpan(start, count).ToArray();
                    return new Page(
                        children,
                        [],
                        children.Sum(static child => child.EntryCount),
                        index,
                        level,
                        children[0].StartIndex
                    );
                }
            );
        }
        return new Tree(
            new Root(
                RootDigest(level, references, entries.Count),
                level,
                references,
                entries.Count
            ),
            pages
        );

        Reference[] Pack(int itemCount, Func<int, int, int, Page> createPage)
        {
            var result = new List<Reference>();
            for (var start = 0; start < itemCount;)
            {
                var count = Math.Min(MaxPageItems, itemCount - start);
                var page = createPage(result.Count, start, count);
                var bytes = Encode(page);
                if (bytes.Length > MaxPageBytes)
                {
                    var lower = 1;
                    var upper = count - 1;
                    while (lower <= upper)
                    {
                        var candidateCount = lower + (upper - lower) / 2;
                        var candidate = createPage(result.Count, start, candidateCount);
                        var encoded = Encode(candidate);
                        if (encoded.Length <= MaxPageBytes)
                        {
                            page = candidate;
                            bytes = encoded;
                            count = candidateCount;
                            lower = candidateCount + 1;
                        }
                        else
                            upper = candidateCount - 1;
                    }
                    if (bytes.Length > MaxPageBytes)
                        throw new InvalidDataException(
                            "An aggregate inventory page item exceeds 1 MiB."
                        );
                }
                pages.Add((page, bytes));
                result.Add(
                    new Reference(
                        page.EntryCount,
                        page.Index,
                        page.Level,
                        ZLinkRelocationInventoryHash.Compute(bytes),
                        page.StartIndex
                    )
                );
                start += count;
            }
            return result.ToArray();
        }
    }

    private static string RootDigest(int topLevel, Reference[] topPages, int totalCount) =>
        ZLinkRelocationInventoryHash.Compute(
            Encode(
                new
                {
                    topLevel,
                    topPages,
                    totalCount,
                }
            )
        );

    private static IEnumerable<(ZLinkStoreKey Key, ReadOnlyMemory<byte> Bytes)> ParticipantRecords(
        string prefix,
        ZLinkAggregateFence fence,
        IReadOnlyList<Participant> participants
    )
    {
        foreach (var participant in participants)
        {
            yield return (
                ParticipantKey(prefix, fence, participant.Entry.Index, false),
                participant.Payload
            );
            yield return (
                ParticipantKey(prefix, fence, participant.Entry.Index, true),
                participant.Mutation
            );
        }
    }

    internal static async ValueTask<string> SealAsync(
        IZLinkLocationStore store,
        string prefix,
        ZLinkAggregateFence fence,
        IReadOnlyList<ZLinkAggregateParticipant> participants,
        CancellationToken cancellationToken
    )
    {
        var plan = PlanPrepared(Prepare(participants));
        try
        {
            await plan.SealAsync(store, prefix, fence, cancellationToken).ConfigureAwait(false);
        }
        catch (SealConflictException error)
        {
            throw DataLost(error.Key);
        }
        return plan.Digest;
    }

    internal sealed class SealConflictException(ZLinkStoreKey key) : Exception
    {
        internal ZLinkStoreKey Key { get; } = key;
    }

    private static async ValueTask WriteAsync(
        IZLinkLocationStore store,
        string prefix,
        ZLinkAggregateFence fence,
        Tree tree,
        IReadOnlyList<Participant> participants,
        CancellationToken cancellationToken
    )
    {
        var rootKey = RootKey(prefix, fence);
        var rootBytes = Encode(tree.Root);
        var existingRoot = await store.ReadAsync(rootKey, cancellationToken).ConfigureAwait(false);
        var alreadySealed = existingRoot is ZLinkStoreReadResult.Found;
        if (
            existingRoot is ZLinkStoreReadResult.Found foundRoot
            && !foundRoot.Value.Bytes.Span.SequenceEqual(rootBytes)
        )
            throw new SealConflictException(rootKey);

        await WriteBatchesAsync(
                store,
                KeyPrefix(prefix, fence),
                ParticipantRecords(prefix, fence, participants).ToArray(),
                cancellationToken
            )
            .ConfigureAwait(false);

        // Page records follow participants; the root remains the final seal.
        foreach (var (page, bytes) in tree.Pages)
            await WriteBatchesAsync(
                    store,
                    KeyPrefix(prefix, fence),
                    [(PageKey(prefix, fence, page.Level, page.Index), bytes)],
                    cancellationToken
                )
                .ConfigureAwait(false);
        if (!alreadySealed)
            await PutAsync(rootKey, rootBytes, cancellationToken).ConfigureAwait(false);

        async ValueTask PutAsync(
            ZLinkStoreKey key,
            ReadOnlyMemory<byte> bytes,
            CancellationToken token
        )
        {
            if (!alreadySealed)
            {
                var conditions = new List<ZLinkStoreCondition>
                {
                    new ZLinkStoreCondition.Missing(rootKey),
                };
                if (key != rootKey)
                    conditions.Add(new ZLinkStoreCondition.Missing(key));
                var write = await store
                    .WriteAsync(
                        new ZLinkStoreWriteRequest(
                            conditions,
                            [new ZLinkStoreMutation.Put(key, bytes, null)]
                        ),
                        token
                    )
                    .ConfigureAwait(false);
                if (write is ZLinkStoreWriteResult.Applied)
                    return;
            }

            var existing = await store.ReadAsync(key, token).ConfigureAwait(false);
            if (
                existing is not ZLinkStoreReadResult.Found found
                || !found.Value.Bytes.Span.SequenceEqual(bytes.Span)
            )
                throw new SealConflictException(key);
        }
    }

    private static async ValueTask WriteBatchesAsync(
        IZLinkLocationStore store,
        string scanPrefix,
        IReadOnlyList<(ZLinkStoreKey Key, ReadOnlyMemory<byte> Bytes)> records,
        CancellationToken cancellationToken
    )
    {
        var offset = 0;
        while (offset < records.Count)
        {
            var end = offset;
            long encodedBytes = 0;
            while (end < records.Count && end - offset < ZLinkLocationStoreLimits.MaximumUniqueKeys)
            {
                var record = records[end];
                var nextBytes = 2L * Encoding.UTF8.GetByteCount(record.Key.Value) + record.Bytes.Length;
                if (nextBytes > ZLinkLocationStoreLimits.MaximumEncodedBatchBytes)
                    throw new ArgumentException("Aggregate inventory record exceeds the Store batch limit.");
                if (end > offset && encodedBytes + nextBytes > ZLinkLocationStoreLimits.MaximumEncodedBatchBytes)
                    break;
                encodedBytes += nextBytes;
                end++;
            }
            if (end == offset)
                throw new ArgumentException("Aggregate inventory record exceeds the Store batch limit.");
            var batch = records.Skip(offset).Take(end - offset).ToArray();
            if (MeasureBatch(batch) > ZLinkLocationStoreLimits.MaximumEncodedBatchBytes)
                throw new InvalidOperationException("Aggregate inventory batch exceeded its encoded byte bound.");
            await WriteBatchAsync(store, scanPrefix, batch, cancellationToken)
                .ConfigureAwait(false);
            offset = end;
        }
    }

    private static long MeasureBatch(
        IReadOnlyList<(ZLinkStoreKey Key, ReadOnlyMemory<byte> Bytes)> records
    )
    {
        var request = BatchRequest(records);
        return ZLinkStoreBatchKeys.EncodedBytes(
            request,
            records.Select(static record => record.Key),
            records.Select(static record => record.Key)
        );
    }

    private static ZLinkStoreWriteRequest BatchRequest(
        IReadOnlyList<(ZLinkStoreKey Key, ReadOnlyMemory<byte> Bytes)> records
    ) => new(
        records.Select(static record => (ZLinkStoreCondition)new ZLinkStoreCondition.Missing(record.Key)).ToArray(),
        records.Select(static record => (ZLinkStoreMutation)new ZLinkStoreMutation.Put(record.Key, record.Bytes, null)).ToArray()
    );

    private static async ValueTask WriteBatchAsync(
        IZLinkLocationStore store,
        string scanPrefix,
        IReadOnlyList<(ZLinkStoreKey Key, ReadOnlyMemory<byte> Bytes)> records,
        CancellationToken cancellationToken
    )
    {
        while (records.Count != 0)
        {
            var request = BatchRequest(records);
            if (await store.WriteAsync(request, cancellationToken).ConfigureAwait(false) is ZLinkStoreWriteResult.Applied)
                return;

            var expected = records.ToDictionary(static record => record.Key.Value, static record => record.Bytes, StringComparer.Ordinal);
            ZLinkStoreScanCursor? cursor = null;
            do
            {
                var result = await store.ScanAsync(
                    new ZLinkStoreScanRequest(scanPrefix, cursor, ZLinkLocationStoreLimits.MaximumPageItems),
                    cancellationToken
                ).ConfigureAwait(false);
                if (result is not ZLinkStoreScanResult.Page page)
                    throw new SealConflictException(records[0].Key);
                foreach (var item in page.Value.Items)
                {
                    if (!expected.Remove(item.Key.Value, out var bytes))
                        continue;
                    if (!item.Value.Bytes.Span.SequenceEqual(bytes.Span))
                        throw new SealConflictException(item.Key);
                }
                cursor = page.Value.NextCursor;
            } while (cursor is not null && expected.Count != 0);

            records = expected.Select(static pair =>
                (new ZLinkStoreKey(pair.Key), pair.Value)
            ).ToArray();
        }
    }

    private static async ValueTask<Root> ReadRootAsync(
        IZLinkLocationStore store,
        string prefix,
        ZLinkAggregateFence fence,
        string expectedDigest,
        CancellationToken cancellationToken
    )
    {
        var root = await ReadJsonAsync<Root>(store, RootKey(prefix, fence), cancellationToken)
            .ConfigureAwait(false);
        if (
            root.TotalCount < 0
            || root.TopLevel is < 0 or >= MaxTreeLevels
            || root.TopPages is null
            || root.TopPages.Length != (root.TotalCount == 0 ? 0 : 1)
            || (root.TotalCount == 0 && root.TopLevel != 0)
            || (
                root.TopPages.Length != 0
                && root.TopPages[0] is not { Index: 0, StartIndex: 0, Sha256.Length: 64 }
            )
            || (
                root.TopPages.Length != 0
                && (
                    !IsHash(root.TopPages[0].Sha256)
                    || root.TopPages[0].Level != root.TopLevel
                    || root.TopPages[0].EntryCount != root.TotalCount
                )
            )
            || !string.Equals(root.DigestSha256, expectedDigest, StringComparison.Ordinal)
            || root.DigestSha256 != RootDigest(root.TopLevel, root.TopPages, root.TotalCount)
        )
            throw DataLost(RootKey(prefix, fence));
        return root;
    }

    internal static async ValueTask<IReadOnlyList<Participant>> ReadAsync(
        IZLinkLocationStore store,
        string prefix,
        ZLinkAggregateFence fence,
        string expectedDigest,
        CancellationToken cancellationToken
    )
    {
        var entries = await ReadEntriesAsync(
                store,
                prefix,
                fence,
                expectedDigest,
                cancellationToken
            )
            .ConfigureAwait(false);
        var participants = new Participant[entries.Count];
        await Parallel
            .ForEachAsync(
                entries,
                new ParallelOptions
                {
                    MaxDegreeOfParallelism = 64,
                    CancellationToken = cancellationToken,
                },
                async (entry, token) =>
                    participants[entry.Index] = await ReadParticipantAsync(
                            store,
                            prefix,
                            fence,
                            entry,
                            token
                        )
                        .ConfigureAwait(false)
            )
            .ConfigureAwait(false);
        return participants;
    }

    internal static async ValueTask<IReadOnlyList<Entry>> ReadEntriesAsync(
        IZLinkLocationStore store,
        string prefix,
        ZLinkAggregateFence fence,
        string expectedDigest,
        CancellationToken cancellationToken
    )
    {
        var root = await ReadRootAsync(store, prefix, fence, expectedDigest, cancellationToken)
            .ConfigureAwait(false);
        var entries = new List<Entry>();
        foreach (var reference in root.TopPages)
            await ReadEntriesAsync(reference).ConfigureAwait(false);
        if (entries.Count != root.TotalCount || Build(entries).Root.DigestSha256 != expectedDigest)
            throw DataLost(RootKey(prefix, fence));
        return entries;

        async ValueTask ReadEntriesAsync(Reference reference)
        {
            var page = await ReadPageAsync(store, prefix, fence, reference, cancellationToken)
                .ConfigureAwait(false);
            foreach (var entry in page.Entries)
            {
                if (
                    entries.Count != entry.Index
                    || (
                        entries.Count != 0
                        && StringComparer.Ordinal.Compare(
                            entries[^1].AuthorityKey,
                            entry.AuthorityKey
                        ) >= 0
                    )
                )
                    throw DataLost(PageKey(prefix, fence, page.Level, page.Index));
                entries.Add(entry);
            }
            foreach (var child in page.Children)
                await ReadEntriesAsync(child).ConfigureAwait(false);
        }
    }

    private static async ValueTask<Page> ReadPageAsync(
        IZLinkLocationStore store,
        string prefix,
        ZLinkAggregateFence fence,
        Reference reference,
        CancellationToken cancellationToken
    )
    {
        var key = PageKey(prefix, fence, reference.Level, reference.Index);
        var page = await ReadJsonAsync<Page>(store, key, cancellationToken, reference.Sha256)
            .ConfigureAwait(false);
        if (
            page.Level != reference.Level
            || page.Index != reference.Index
            || page.StartIndex != reference.StartIndex
            || page.EntryCount != reference.EntryCount
            || page.EntryCount <= 0
            || page.Entries is null
            || page.Children is null
        )
            throw DataLost(key);
        if (page.Level == 0)
        {
            if (
                page.Children.Length != 0
                || page.Entries.Length != page.EntryCount
                || page.EntryCount > MaxPageItems
            )
                throw DataLost(key);
            for (var offset = 0; offset < page.Entries.Length; offset++)
                if (
                    !IsEntryValid(page.Entries[offset])
                    || page.Entries[offset].Index != (long)page.StartIndex + offset
                )
                    throw DataLost(key);
        }
        else
        {
            if (page.Entries.Length != 0 || page.Children.Length is < 1 or > MaxPageItems)
                throw DataLost(key);
            long next = page.StartIndex;
            foreach (var child in page.Children)
            {
                if (
                    child is null
                    || child.Level != page.Level - 1
                    || child.Index < 0
                    || child.StartIndex != next
                    || child.EntryCount <= 0
                    || !IsHash(child.Sha256)
                )
                    throw DataLost(key);
                next += child.EntryCount;
            }
            if (next != (long)page.StartIndex + page.EntryCount)
                throw DataLost(key);
        }
        return page;
    }

    internal static async ValueTask<Participant> ReadParticipantAsync(
        IZLinkLocationStore store,
        string prefix,
        ZLinkAggregateFence fence,
        Entry entry,
        CancellationToken cancellationToken
    )
    {
        var payload = await ReadPayloadAsync(
                store,
                prefix,
                fence,
                entry.Index,
                entry.AuthorityPayloadSha256,
                cancellationToken
            )
            .ConfigureAwait(false);
        var mutationKey = ParticipantKey(prefix, fence, entry.Index, true);
        var mutation = await ReadBytesAsync(store, mutationKey, cancellationToken)
            .ConfigureAwait(false);
        if (
            !ValidMembershipMutationLength(mutation.Length)
            || ZLinkRelocationInventoryHash.Compute(mutation.Span) != entry.MembershipMutationSha256
        )
            throw DataLost(mutationKey);
        return new Participant(entry, payload, mutation);
    }

    internal static async ValueTask<ReadOnlyMemory<byte>> ReadPayloadAsync(
        IZLinkLocationStore store,
        string prefix,
        ZLinkAggregateFence fence,
        int index,
        string hash,
        CancellationToken cancellationToken
    )
    {
        var key = ParticipantKey(prefix, fence, index, false);
        var payload = await ReadBytesAsync(store, key, cancellationToken).ConfigureAwait(false);
        if (
            payload.Length > MaxPageBytes
            || ZLinkRelocationInventoryHash.Compute(payload.Span) != hash
        )
            throw DataLost(key);
        return payload;
    }

    private static bool ValidMembershipMutationLength(int length) =>
        length is >= 1 and <= MaxMembershipMutationBytes;

    private static async ValueTask<T> ReadJsonAsync<T>(
        IZLinkLocationStore store,
        ZLinkStoreKey key,
        CancellationToken cancellationToken,
        string? expectedHash = null
    )
    {
        var bytes = await ReadBytesAsync(store, key, cancellationToken).ConfigureAwait(false);
        if (
            bytes.Length > MaxPageBytes
            || (
                expectedHash is not null
                && ZLinkRelocationInventoryHash.Compute(bytes.Span) != expectedHash
            )
        )
            throw DataLost(key);
        try
        {
            return Decode<T>(bytes);
        }
        catch (Exception error)
            when (error
                    is JsonException
                        or ArgumentException
                        or InvalidOperationException
                        or InvalidDataException
            )
        {
            throw DataLost(key);
        }
    }

    private static T Decode<T>(ReadOnlyMemory<byte> bytes)
    {
        var record = JsonSerializer.Deserialize<T>(bytes.Span, ZLinkCanonicalJson.Options);
        if (record is null || !bytes.Span.SequenceEqual(Encode(record)))
            throw new InvalidDataException("Aggregate record is not canonical JSON.");
        return record;
    }

    private static async ValueTask<ReadOnlyMemory<byte>> ReadBytesAsync(
        IZLinkLocationStore store,
        ZLinkStoreKey key,
        CancellationToken cancellationToken
    ) =>
        await store.ReadAsync(key, cancellationToken).ConfigureAwait(false)
            is ZLinkStoreReadResult.Found found
            ? found.Value.Bytes
            : throw DataLost(key);

    internal static byte[] Encode<T>(T record) =>
        JsonSerializer.SerializeToUtf8Bytes(record, ZLinkCanonicalJson.Options);

    private static bool IsHash(string? value) =>
        value is { Length: 64 }
        && value.All(static digit => digit is >= '0' and <= '9' or >= 'a' and <= 'f');

    private static bool IsEntryValid(Entry? entry) =>
        entry is not null
        && (
            ZLinkAuthorityKeyCodec.TryDecodeActor(new(entry.AuthorityKey), out _)
            || ZLinkAuthorityKeyCodec.TryDecodeSpot(new(entry.AuthorityKey), out _)
        )
        && !string.IsNullOrEmpty(entry.ExpectedStoreVersion)
        && !entry.ExpectedStoreVersion.Contains('\0')
        && StrictUtf8.GetByteCount(entry.ExpectedStoreVersion) <= 4096
        && entry.OwnerTransition is "preserve" or "newOwner"
        && IsHash(entry.AuthorityPayloadSha256)
        && IsHash(entry.MembershipMutationSha256);

    private static ZLinkRelocationDataLostException DataLost(ZLinkStoreKey key) =>
        new($"Aggregate inventory record '{key.Value}' is missing or invalid.");
}
