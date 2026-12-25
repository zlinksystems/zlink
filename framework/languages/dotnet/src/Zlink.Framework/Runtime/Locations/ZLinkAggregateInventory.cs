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
    private const int MaxScanRestarts = 8;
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
            ParticipantPrefix(prefix, fence)
                + FormattableString.Invariant($"{index}:")
                + (membership ? "membershipMutation" : "authorityPayload")
        );

    private static string ParticipantPrefix(string prefix, ZLinkAggregateFence fence) =>
        KeyPrefix(prefix, fence) + "participant:";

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
            ZLinkStoreCondition.Value writerLease,
            CancellationToken cancellationToken
        ) => WriteAsync(store, prefix, fence, writerLease, _tree, _participants, cancellationToken);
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
            for (var start = 0; start < itemCount; )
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

    internal static async ValueTask<string> SealAsync(
        IZLinkLocationStore store,
        string prefix,
        ZLinkAggregateFence fence,
        ZLinkStoreCondition.Value writerLease,
        IReadOnlyList<ZLinkAggregateParticipant> participants,
        CancellationToken cancellationToken
    )
    {
        var plan = PlanPrepared(Prepare(participants));
        try
        {
            await plan.SealAsync(store, prefix, fence, writerLease, cancellationToken)
                .ConfigureAwait(false);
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
        ZLinkStoreCondition.Value writerLease,
        Tree tree,
        IReadOnlyList<Participant> participants,
        CancellationToken cancellationToken
    )
    {
        var root = new ZLinkStoreMutation.Put(RootKey(prefix, fence), Encode(tree.Root), null);
        if (await MatchesSealedRootAsync(store, root, cancellationToken).ConfigureAwait(false))
            return;

        var scanPrefix = KeyPrefix(prefix, fence);
        ZLinkStoreCondition[] guards = [new ZLinkStoreCondition.Missing(root.Key), writerLease];
        var guardBytes = ZLinkStoreBatchKeys.EncodedBytes(
            new(guards, []),
            [root.Key, writerLease.Key],
            []
        );
        var batch = new List<ZLinkStoreMutation.Put>();
        var batchBytes = guardBytes;
        foreach (var participant in participants)
        {
            var payload = new ZLinkStoreMutation.Put(
                ParticipantKey(prefix, fence, participant.Entry.Index, false),
                participant.Payload,
                null
            );
            var membership = new ZLinkStoreMutation.Put(
                ParticipantKey(prefix, fence, participant.Entry.Index, true),
                participant.Mutation,
                null
            );
            ZLinkStoreKey[] pairKeys = [payload.Key, membership.Key];
            var pairBytes = ZLinkStoreBatchKeys.EncodedBytes(
                BatchRequest([payload, membership], []),
                pairKeys,
                pairKeys
            );
            if (guardBytes + pairBytes > ZLinkLocationStoreLimits.MaximumEncodedBatchBytes)
                throw new ArgumentException(
                    "Aggregate inventory participant exceeds the Store batch limit."
                );
            if (
                batch.Count + 2 + guards.Length > ZLinkLocationStoreLimits.MaximumUniqueKeys
                || batchBytes + pairBytes > ZLinkLocationStoreLimits.MaximumEncodedBatchBytes
            )
            {
                if (
                    await WriteBatchAsync(
                            store,
                            scanPrefix,
                            root,
                            writerLease,
                            batch,
                            cancellationToken
                        )
                        .ConfigureAwait(false)
                )
                    return;
                batch.Clear();
                batchBytes = guardBytes;
            }
            batch.Add(payload);
            batch.Add(membership);
            batchBytes += pairBytes;
        }
        if (
            batch.Count != 0
            && await WriteBatchAsync(store, scanPrefix, root, writerLease, batch, cancellationToken)
                .ConfigureAwait(false)
        )
            return;
        foreach (var (page, bytes) in tree.Pages)
        {
            var put = new ZLinkStoreMutation.Put(
                PageKey(prefix, fence, page.Level, page.Index),
                bytes,
                null
            );
            if (
                await WriteBatchAsync(
                        store,
                        scanPrefix,
                        root,
                        writerLease,
                        [put],
                        cancellationToken
                    )
                    .ConfigureAwait(false)
            )
                return;
        }
        await WriteBatchAsync(store, scanPrefix, root, writerLease, [root], cancellationToken)
            .ConfigureAwait(false);
    }

    private static async ValueTask<bool> MatchesSealedRootAsync(
        IZLinkLocationStore store,
        ZLinkStoreMutation.Put root,
        CancellationToken cancellationToken
    )
    {
        var current = await store.ReadAsync(root.Key, cancellationToken).ConfigureAwait(false);
        if (current is not ZLinkStoreReadResult.Found found)
            return false;
        if (!found.Value.Bytes.Span.SequenceEqual(root.Bytes.Span))
            throw new SealConflictException(root.Key);
        return true;
    }

    private static ZLinkStoreWriteRequest BatchRequest(
        IReadOnlyList<ZLinkStoreMutation.Put> records,
        IReadOnlyList<ZLinkStoreCondition> guards
    )
    {
        var conditions = new List<ZLinkStoreCondition>(records.Count + guards.Count);
        foreach (var record in records)
            conditions.Add(new ZLinkStoreCondition.Missing(record.Key));
        conditions.AddRange(guards);
        return new(conditions, records.ToArray());
    }

    private static async ValueTask<bool> WriteBatchAsync(
        IZLinkLocationStore store,
        string scanPrefix,
        ZLinkStoreMutation.Put root,
        ZLinkStoreCondition.Value writerLease,
        IReadOnlyList<ZLinkStoreMutation.Put> records,
        CancellationToken cancellationToken
    )
    {
        ZLinkStoreCondition[] guards =
            records[0].Key == root.Key
                ? [writerLease]
                : [new ZLinkStoreCondition.Missing(root.Key), writerLease];
        while (records.Count != 0)
        {
            var result = await store
                .WriteAsync(BatchRequest(records, guards), cancellationToken)
                .ConfigureAwait(false);
            if (result is ZLinkStoreWriteResult.Applied)
                return false;
            if (result is ZLinkStoreWriteResult.Corrupt)
                throw DataLost(records[0].Key);
            if (await MatchesSealedRootAsync(store, root, cancellationToken).ConfigureAwait(false))
                return true;
            await ZLinkProviderLocationRepository
                .RequireLiveWriterLeaseAsync(store, writerLease, cancellationToken)
                .ConfigureAwait(false);

            var expected = records.ToDictionary(record => record.Key);
            var matched = new HashSet<ZLinkStoreKey>();
            ZLinkStoreScanCursor? cursor = null;
            var restarts = 0;
            while (true)
            {
                var resultPage = await store
                    .ScanAsync(
                        new(scanPrefix, cursor, ZLinkLocationStoreLimits.MaximumPageItems),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (resultPage is ZLinkStoreScanResult.Expired)
                {
                    if (++restarts > MaxScanRestarts)
                        throw DataLost(records[0].Key);
                    matched.Clear();
                    cursor = null;
                    continue;
                }

                var page = ((ZLinkStoreScanResult.Page)resultPage).Value;
                foreach (var item in page.Items)
                {
                    if (!expected.TryGetValue(item.Key, out var record))
                        continue;
                    if (!item.Value.Bytes.Span.SequenceEqual(record.Bytes.Span))
                        throw new SealConflictException(item.Key);
                    matched.Add(item.Key);
                }
                cursor = page.NextCursor;
                if (cursor is null)
                    break;
            }
            records = records.Where(record => !matched.Contains(record.Key)).ToArray();
        }
        return false;
    }

    private static async ValueTask<Root> ReadRootAsync(
        IZLinkLocationStore store,
        string prefix,
        ZLinkAggregateFence fence,
        string? expectedDigest,
        CancellationToken cancellationToken,
        Dictionary<ZLinkStoreKey, ZLinkStoreVersion>? verifiedRecords
    )
    {
        var key = RootKey(prefix, fence);
        var (root, version) = await ReadJsonAsync<Root>(store, key, cancellationToken)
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
            || (expectedDigest is not null && root.DigestSha256 != expectedDigest)
            || root.DigestSha256 != RootDigest(root.TopLevel, root.TopPages, root.TotalCount)
        )
            throw DataLost(key);
        verifiedRecords?.Add(key, version);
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
        string? expectedDigest,
        CancellationToken cancellationToken,
        Dictionary<ZLinkStoreKey, ZLinkStoreVersion>? verifiedRecords = null
    )
    {
        var root = await ReadRootAsync(
                store,
                prefix,
                fence,
                expectedDigest,
                cancellationToken,
                verifiedRecords
            )
            .ConfigureAwait(false);
        var entries = new List<Entry>();
        foreach (var reference in root.TopPages)
            await ReadEntriesAsync(reference).ConfigureAwait(false);
        if (
            entries.Count != root.TotalCount
            || Build(entries).Root.DigestSha256 != root.DigestSha256
        )
            throw DataLost(RootKey(prefix, fence));
        return entries;

        async ValueTask ReadEntriesAsync(Reference reference)
        {
            var page = await ReadPageAsync(
                    store,
                    prefix,
                    fence,
                    reference,
                    cancellationToken,
                    verifiedRecords
                )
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
        CancellationToken cancellationToken,
        Dictionary<ZLinkStoreKey, ZLinkStoreVersion>? verifiedRecords
    )
    {
        var key = PageKey(prefix, fence, reference.Level, reference.Index);
        var (page, version) = await ReadJsonAsync<Page>(
                store,
                key,
                cancellationToken,
                reference.Sha256
            )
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
        verifiedRecords?.Add(key, version);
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
        var mutation = await ReadParticipantRecordAsync(
                store,
                prefix,
                fence,
                entry.Index,
                membership: true,
                entry.MembershipMutationSha256,
                allowMissing: false,
                cancellationToken
            )
            .ConfigureAwait(false);
        return new Participant(entry, payload, mutation!.Bytes);
    }

    internal static async ValueTask<ReadOnlyMemory<byte>> ReadPayloadAsync(
        IZLinkLocationStore store,
        string prefix,
        ZLinkAggregateFence fence,
        int index,
        string hash,
        CancellationToken cancellationToken
    ) =>
        (
            await ReadParticipantRecordAsync(
                    store,
                    prefix,
                    fence,
                    index,
                    membership: false,
                    hash,
                    allowMissing: false,
                    cancellationToken
                )
                .ConfigureAwait(false)
        )!.Bytes;

    internal static async ValueTask<ReadOnlyMemory<byte>?[]> VerifyParticipantRecordsAsync(
        IZLinkLocationStore store,
        string prefix,
        ZLinkAggregateFence fence,
        IReadOnlyList<Entry> entries,
        int concurrency,
        CancellationToken cancellationToken,
        Dictionary<ZLinkStoreKey, ZLinkStoreVersion> verifiedRecords,
        bool retainPayloads
    )
    {
        var versions = new (ZLinkStoreVersion? Payload, ZLinkStoreVersion? Mutation)[entries.Count];
        ReadOnlyMemory<byte>?[] payloads = retainPayloads
            ? new ReadOnlyMemory<byte>?[entries.Count]
            : [];
        await Parallel
            .ForEachAsync(
                entries,
                new ParallelOptions
                {
                    MaxDegreeOfParallelism = concurrency,
                    CancellationToken = cancellationToken,
                },
                async (entry, token) =>
                {
                    var payload = await ReadParticipantRecordAsync(
                            store,
                            prefix,
                            fence,
                            entry.Index,
                            membership: false,
                            entry.AuthorityPayloadSha256,
                            allowMissing: true,
                            token
                        )
                        .ConfigureAwait(false);
                    var mutation = await ReadParticipantRecordAsync(
                            store,
                            prefix,
                            fence,
                            entry.Index,
                            membership: true,
                            entry.MembershipMutationSha256,
                            allowMissing: true,
                            token
                        )
                        .ConfigureAwait(false);
                    versions[entry.Index] = (payload?.Version, mutation?.Version);
                    if (retainPayloads)
                        payloads[entry.Index] = payload?.Bytes;
                }
            )
            .ConfigureAwait(false);

        for (var index = 0; index < versions.Length; index++)
        {
            var (payload, mutation) = versions[index];
            if (payload is { } payloadVersion)
                verifiedRecords.Add(ParticipantKey(prefix, fence, index, false), payloadVersion);
            if (mutation is { } mutationVersion)
                verifiedRecords.Add(ParticipantKey(prefix, fence, index, true), mutationVersion);
        }
        return payloads;
    }

    private static async ValueTask<ZLinkStoreValue?> ReadParticipantRecordAsync(
        IZLinkLocationStore store,
        string prefix,
        ZLinkAggregateFence fence,
        int index,
        bool membership,
        string hash,
        bool allowMissing,
        CancellationToken cancellationToken
    )
    {
        var key = ParticipantKey(prefix, fence, index, membership);
        if (
            await store.ReadAsync(key, cancellationToken).ConfigureAwait(false)
            is not ZLinkStoreReadResult.Found found
        )
            return allowMissing ? null : throw MissingRecord(key);
        var bytes = found.Value.Bytes;
        if (
            (
                membership
                    ? !ValidMembershipMutationLength(bytes.Length)
                    : bytes.Length > MaxPageBytes
            )
            || ZLinkRelocationInventoryHash.Compute(bytes.Span) != hash
        )
            throw DataLost(key);
        return found.Value;
    }

    private static bool ValidMembershipMutationLength(int length) =>
        length is >= 1 and <= MaxMembershipMutationBytes;

    private static async ValueTask<(T Record, ZLinkStoreVersion Version)> ReadJsonAsync<T>(
        IZLinkLocationStore store,
        ZLinkStoreKey key,
        CancellationToken cancellationToken,
        string? expectedHash = null
    )
    {
        if (
            await store.ReadAsync(key, cancellationToken).ConfigureAwait(false)
            is not ZLinkStoreReadResult.Found found
        )
            throw MissingRecord(key);
        var bytes = found.Value.Bytes;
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
            return (Decode<T>(bytes), found.Value.Version);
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

    internal static ZLinkRelocationDataLostException MissingRecord(ZLinkStoreKey key) =>
        new($"Aggregate inventory record '{key.Value}' is missing.")
        {
            IsMissingInventoryRecord = true,
        };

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
