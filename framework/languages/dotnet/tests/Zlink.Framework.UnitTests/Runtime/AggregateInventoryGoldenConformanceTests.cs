using System.Text.Json;
using Zlink.Framework.Internal;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class AggregateInventoryGoldenConformanceTests
{
    [Fact]
    public async Task SingletonSpotRootMatchesCanonicalWireRegression()
    {
        var path = Common.FrameworkTestEnvironment.GetWirePath(
            "golden/canonical-wire-regressions-v1.json"
        );
        using var fixture = JsonDocument.Parse(File.ReadAllBytes(path));
        var vector = fixture.RootElement.GetProperty("E");
        var input = vector.GetProperty("input");
        var expected = vector.GetProperty("expected");
        var participant = new ZLinkAggregateParticipant(
            new ZLinkAuthorityKey(input.GetProperty("authorityKey").GetString()!),
            input.GetProperty("expectedStoreVersion").GetString()!,
            ZLinkAuthorityGenerationTransition.Preserve,
            Hex(input, "authorityPayloadHex"),
            Hex(input, "membershipMutationHex")
        );
        var store = new ZLinkInMemoryProviderLocationStore();
        var fence = new ZLinkAggregateFence(Guid.Parse("01234567-89ab-cdef-0123-456789abcdef"), 1);
        var digest = await ZLinkAggregateInventory.SealAsync(
            store,
            "golden:",
            fence,
            await store.HoldOwnerLeaseAsync(),
            [participant],
            default
        );
        Assert.Equal(expected.GetProperty("digestSha256").GetString(), digest);
        Assert.Equal(expected.GetProperty("sourceInventorySha256").GetString(), digest);
        var rootKey = ZLinkAggregateInventory.RootKey("golden:", fence);
        var records = Assert.IsType<ZLinkStoreScanResult.Page>(
            await store.ScanAsync(new ZLinkStoreScanRequest("golden:", null, 256))
        );
        var found = Assert.Single(records.Value.Items, item => item.Key == rootKey);
        Assert.Equal(Hex(expected, "rootJcsHex"), found.Value.Bytes.ToArray());
    }

    [Fact]
    public void StandaloneActorCommitMatchesGolden()
    {
        using var fixture = LoadFixture();
        var vector = fixture.RootElement.GetProperty("standaloneActorCommit");
        var input = vector.GetProperty("input");
        var source = input.GetProperty("source");
        var entry = source.GetProperty("entrySpot");
        var actorId = input.GetProperty("actorId").GetString()!;
        var sourcePayload = new ZLinkActorAuthorityPayload(
            ZLinkActorAuthorityState.Ready,
            input.GetProperty("stableType").GetString()!,
            actorId,
            entry.GetProperty("id").GetString()!,
            ulong.Parse(entry.GetProperty("generation").GetString()!),
            ZLinkSpotKind.Entry,
            source.GetProperty("ownerId").GetString()!,
            ulong.Parse(source.GetProperty("ownerLeaseGeneration").GetString()!),
            source.GetProperty("meshName").GetString()!,
            RoutingId.FromHex(source.GetProperty("routingIdHex").GetString()!),
            ulong.Parse(source.GetProperty("nodeGeneration").GetString()!)
        );
        var payload = ZLinkActorAuthorityPayloadCodec.Encode(sourcePayload);
        var digest = ZLinkDirectRelocationInventory.Digest(
            ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId),
            input.GetProperty("expectedStoreVersion").GetString()!,
            payload
        );
        var expected = vector.GetProperty("expected");
        Assert.Equal(
            (
                expected.GetProperty("sourceAuthorityPayloadHex").GetString(),
                expected.GetProperty("digestSha256").GetString()
            ),
            (Convert.ToHexString(payload).ToLowerInvariant(), digest)
        );
    }

    [Fact]
    public void StorageKeysMatchGolden()
    {
        using var fixture = LoadFixture();
        var vector = fixture.RootElement.GetProperty("storageKeys");
        var input = vector.GetProperty("input");
        var expected = vector.GetProperty("expected");
        var prefix = input.GetProperty("prefix").GetString()!;
        var fence = new ZLinkAggregateFence(
            input.GetProperty("aggregateId").GetGuid(),
            ulong.Parse(input.GetProperty("aggregateGeneration").GetString()!)
        );
        var participantIndex = input.GetProperty("participantIndex").GetInt32();

        Assert.Equal(
            expected.GetProperty("aggregate").GetString(),
            ZLinkAggregateInventory.AggregateKey(prefix, fence).Value
        );
        Assert.Equal(
            expected.GetProperty("root").GetString(),
            ZLinkAggregateInventory.RootKey(prefix, fence).Value
        );
        Assert.Equal(
            expected.GetProperty("page").GetString(),
            ZLinkAggregateInventory
                .PageKey(
                    prefix,
                    fence,
                    input.GetProperty("level").GetInt32(),
                    input.GetProperty("pageIndex").GetInt32()
                )
                .Value
        );
        Assert.Equal(
            expected.GetProperty("authorityPayload").GetString(),
            ZLinkAggregateInventory.ParticipantKey(prefix, fence, participantIndex, false).Value
        );
        Assert.Equal(
            expected.GetProperty("membershipMutation").GetString(),
            ZLinkAggregateInventory.ParticipantKey(prefix, fence, participantIndex, true).Value
        );
    }

    [Fact]
    public async Task DirectJoinUsesRelocationIdOnInitialSealAndRetry()
    {
        using var fixture = LoadFixture();
        var vector = fixture.RootElement.GetProperty("directJoin");
        var id = vector.GetProperty("relocationId").GetGuid();
        var fence = ZLinkAggregateInventory.RelocationFence(id);
        var store = new ZLinkInMemoryProviderLocationStore();
        var participants = Participants(vector);

        for (var attempt = 0; attempt < 2; attempt++)
            Assert.Equal(
                Digest(vector),
                await ZLinkAggregateInventory.SealAsync(
                    store,
                    "golden:",
                    fence,
                    await store.HoldOwnerLeaseAsync(),
                    participants,
                    default
                )
            );

        var changed = participants[0] with { AuthorityPayload = new byte[] { 0xff } };
        await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
            await ZLinkAggregateInventory.SealAsync(
                store,
                "golden:",
                fence,
                await store.HoldOwnerLeaseAsync(),
                [changed],
                default
            )
        );

        var expected = Records(vector);
        var keys = vector.GetProperty("participantKeys")[0];
        Assert.Contains(keys.GetProperty("authorityPayload").GetString()!, expected.Keys);
        Assert.Contains(keys.GetProperty("membershipMutation").GetString()!, expected.Keys);
        var records = Assert.IsType<ZLinkStoreScanResult.Page>(
            await store.ScanAsync(new ZLinkStoreScanRequest("golden:", null, 256))
        );
        Assert.Equal(expected.Count, records.Value.Items.Count);
        foreach (var item in records.Value.Items)
            Assert.Equal(expected[item.Key.Value], item.Value.Bytes.ToArray());
    }

    public static IEnumerable<object[]> GoldenCases()
    {
        using var fixture = LoadFixture();
        foreach (var vector in fixture.RootElement.GetProperty("cases").EnumerateArray())
            yield return [vector.GetProperty("name").GetString()!];
    }

    [Theory]
    [MemberData(nameof(GoldenCases))]
    public async Task SourceInventoryMatchesGolden(string name)
    {
        using var fixture = LoadFixture();
        var vector = Find(fixture.RootElement, "cases", name);
        var store = new ZLinkInMemoryProviderLocationStore();
        var fence = Fence(vector);
        var participants = Participants(vector);
        var digest = await ZLinkAggregateInventory.SealAsync(
            store,
            "golden:",
            fence,
            await store.HoldOwnerLeaseAsync(),
            participants,
            default
        );
        Assert.Equal(Digest(vector), digest);
        var aggregate = vector.GetProperty("aggregate");
        var decoded = aggregate.GetProperty("decoded");
        var target = decoded.GetProperty("targetDescriptor");
        var owner = decoded.GetProperty("targetOwner");
        var capacity = decoded.GetProperty("capacity");
        var aggregateBody = ZLinkAggregateInventory.Describe(
            fence,
            decoded.GetProperty("state").GetString()!,
            participants.Length,
            digest,
            new ZLinkMeshNodeDescriptorKey(
                target.GetProperty("meshName").GetString()!,
                RoutingId.FromHex(target.GetProperty("routingIdHex").GetString()!)
            ),
            ulong.Parse(decoded.GetProperty("targetDescriptorLifecycleGeneration").GetString()!),
            new ZLinkCapacityVector(
                capacity.GetProperty("actors").GetInt32(),
                capacity.GetProperty("spots").GetInt32(),
                null
            ),
            new ZLinkLocationOwnerToken(
                owner.GetProperty("ownerId").GetString()!,
                long.Parse(owner.GetProperty("ownerLeaseGeneration").GetString()!)
            )
        );
        Assert.Equal(
            aggregate.GetProperty("key").GetString(),
            ZLinkAggregateInventory.AggregateKey("golden:", fence).Value
        );
        Assert.Equal(Hex(aggregate, "jcsHex"), ZLinkAggregateInventory.Encode(aggregateBody));
        var expected = Records(vector);
        var seen = 0;
        ZLinkStoreScanCursor? cursor = null;
        do
        {
            var scanned = Assert.IsType<ZLinkStoreScanResult.Page>(
                await store.ScanAsync(new ZLinkStoreScanRequest("golden:", cursor, 256))
            );
            seen += scanned.Value.Items.Count;
            foreach (var item in scanned.Value.Items)
                Assert.Equal(expected[item.Key.Value], item.Value.Bytes.ToArray());
            cursor = scanned.Value.NextCursor;
        } while (cursor is not null);
        Assert.Equal(expected.Count, seen);
        var restored = await ZLinkAggregateInventory.ReadAsync(
            store,
            "golden:",
            fence,
            digest,
            default
        );
        Assert.Equal(participants.Length, restored.Count);
    }

    [Theory]
    [InlineData("missing-page")]
    [InlineData("missing-participant")]
    [InlineData("damaged-participant")]
    [InlineData("damaged-page")]
    [InlineData("reordered-leaf-entries")]
    [InlineData("reordered-page-index")]
    public async Task TargetRejectsDamagedGolden(string name)
    {
        using var fixture = LoadFixture();
        var rejected = Find(fixture.RootElement, "rejected", name);
        var vector = Find(fixture.RootElement, "cases", rejected.GetProperty("base").GetString()!);
        var records = Records(vector);
        if (rejected.TryGetProperty("removeKeys", out var removed))
            foreach (var key in removed.EnumerateArray())
                Assert.True(records.Remove(key.GetString()!));
        if (rejected.TryGetProperty("replaceRecords", out var replaced))
            foreach (var record in replaced.EnumerateArray())
                records[record.GetProperty("key").GetString()!] = Hex(record, "hex");
        var digest = rejected.TryGetProperty("rootDigestSha256", out var hash)
            ? hash.GetString()!
            : Digest(vector);
        var store = new ZLinkInMemoryProviderLocationStore();
        foreach (var (key, bytes) in records)
            await store.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [],
                    [new ZLinkStoreMutation.Put(new ZLinkStoreKey(key), bytes, null)]
                )
            );
        await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(() =>
            ZLinkAggregateInventory
                .ReadAsync(store, "golden:", Fence(vector), digest, default)
                .AsTask()
        );
    }

    [Theory]
    [InlineData(0, false)]
    [InlineData(1, true)]
    [InlineData(1024 * 1024, true)]
    [InlineData(1024 * 1024 + 1, false)]
    public async Task MembershipMutationSizeAppliesToStoredBody(int length, bool accepted)
    {
        using var fixture = LoadFixture();
        var vector = Find(fixture.RootElement, "cases", "small-3");
        var store = new ZLinkInMemoryProviderLocationStore();
        var fence = Fence(vector);
        var mutation = new byte[length];
        var participants = new[] { Participants(vector)[0] with { MembershipMutation = mutation } };
        if (!accepted)
        {
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
                await ZLinkAggregateInventory.SealAsync(
                    store,
                    "golden:",
                    fence,
                    await store.HoldOwnerLeaseAsync(),
                    participants,
                    default
                )
            );
            return;
        }
        var digest = await ZLinkAggregateInventory.SealAsync(
            store,
            "golden:",
            fence,
            await store.HoldOwnerLeaseAsync(),
            participants,
            default
        );
        var actual = Assert.Single(
            await ZLinkAggregateInventory.ReadAsync(store, "golden:", fence, digest, default)
        );
        Assert.Equal(mutation, actual.Mutation.ToArray());
    }

    private static Dictionary<string, byte[]> Records(JsonElement vector)
    {
        var records = vector
            .GetProperty("pages")
            .EnumerateArray()
            .Append(vector.GetProperty("root"))
            .ToDictionary(
                record => record.GetProperty("key").GetString()!,
                record => Hex(record, "jcsHex")
            );
        var raw = vector.GetProperty("participantHashInputs");
        var payload = Hex(raw, "authorityPayloadHex");
        var mutation = Hex(raw, "membershipMutationHex");
        var rootKey = vector.GetProperty("root").GetProperty("key").GetString()!;
        var count = vector
            .GetProperty("root")
            .GetProperty("decoded")
            .GetProperty("totalCount")
            .GetInt32();
        for (var index = 0; index < count; index++)
        {
            var participant = rootKey[..^"root".Length] + $"participant:{index}:";
            records.Add(participant + "authorityPayload", payload);
            records.Add(participant + "membershipMutation", mutation);
        }
        return records;
    }

    private static ZLinkAggregateFence Fence(JsonElement vector)
    {
        var aggregate = vector.GetProperty("aggregate").GetProperty("decoded");
        return new ZLinkAggregateFence(
            Guid.Parse(aggregate.GetProperty("aggregateId").GetString()!),
            ulong.Parse(aggregate.GetProperty("aggregateGeneration").GetString()!)
        );
    }

    private static byte[] Hex(JsonElement element, string field) =>
        Convert.FromHexString(element.GetProperty(field).GetString()!);

    private static string Digest(JsonElement vector) =>
        vector.GetProperty("root").GetProperty("decoded").GetProperty("digestSha256").GetString()!;

    private static ZLinkAggregateParticipant[] Participants(JsonElement vector)
    {
        var raw = vector.GetProperty("participantHashInputs");
        var payload = Convert.FromHexString(raw.GetProperty("authorityPayloadHex").GetString()!);
        var mutation = Convert.FromHexString(raw.GetProperty("membershipMutationHex").GetString()!);
        return vector
            .GetProperty("pages")
            .EnumerateArray()
            .SelectMany(page => page.GetProperty("decoded").GetProperty("entries").EnumerateArray())
            .Reverse()
            .Select(entry => new ZLinkAggregateParticipant(
                new ZLinkAuthorityKey(entry.GetProperty("authorityKey").GetString()!),
                entry.GetProperty("expectedStoreVersion").GetString()!,
                entry.GetProperty("ownerTransition").GetString() == "newOwner"
                    ? ZLinkAuthorityGenerationTransition.NewOwner
                    : ZLinkAuthorityGenerationTransition.Preserve,
                payload,
                mutation
            ))
            .ToArray();
    }

    private static JsonElement Find(JsonElement root, string group, string name) =>
        root.GetProperty(group)
            .EnumerateArray()
            .Single(item => item.GetProperty("name").GetString() == name);

    internal static JsonDocument LoadFixture() =>
        JsonDocument.Parse(
            File.ReadAllBytes(
                Common.FrameworkTestEnvironment.GetWirePath("golden/aggregate-storage-v1.json")
            )
        );
}

public sealed class AggregateInventoryWriteTests
{
    private const string Prefix = "zlink:v11:";

    [Fact]
    public async Task SealedRetryLeavesPartiallyCleanedRecordsMissing()
    {
        var store = new RecordingStore();
        var fence = new ZLinkAggregateFence(Guid.NewGuid(), 1);
        var participants = Participants(2);
        await ZLinkAggregateInventory.SealAsync(
            store,
            Prefix,
            fence,
            await store.HoldOwnerLeaseAsync(),
            participants,
            default
        );

        var deleted = new[]
        {
            ZLinkAggregateInventory.ParticipantKey(Prefix, fence, 0, false),
            Assert.IsType<ZLinkStoreMutation.Put>(Assert.Single(store.Writes[1].Mutations)).Key,
        };
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [],
                    deleted
                        .Select(key => (ZLinkStoreMutation)new ZLinkStoreMutation.Delete(key))
                        .ToArray()
                )
            )
        );
        Assert.IsType<ZLinkStoreReadResult.Found>(
            await store.ReadAsync(ZLinkAggregateInventory.RootKey(Prefix, fence))
        );

        store.Writes.Clear();
        await ZLinkAggregateInventory.SealAsync(
            store,
            Prefix,
            fence,
            await store.HoldOwnerLeaseAsync(),
            participants,
            default
        );
        foreach (var key in deleted)
            Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(key));
        Assert.Empty(store.Writes);
    }

    [Theory]
    [InlineData(1_025, 1, 2_046, 4)]
    [InlineData(3, 750_000, 4, 2)]
    public async Task SplitsParticipantPairsAtStoreLimits(
        int participantCount,
        int valueBytes,
        int firstBatch,
        int secondBatch
    )
    {
        var store = new RecordingStore();
        var fence = new ZLinkAggregateFence(Guid.NewGuid(), 1);
        await ZLinkAggregateInventory.SealAsync(
            store,
            Prefix,
            fence,
            await store.HoldOwnerLeaseAsync(),
            Participants(participantCount, valueBytes),
            default
        );
        var batches = store.Writes.Where(write =>
            Assert
                .IsType<ZLinkStoreMutation.Put>(write.Mutations[0])
                .Key.Value.Contains(":participant:")
        );
        Assert.Equal(
            new[] { firstBatch, secondBatch },
            batches.Select(write => write.Mutations.Count)
        );
        foreach (var write in store.Writes)
        {
            var conditions = write.Conditions.SelectMany(ZLinkStoreBatchKeys.ForCondition);
            var mutations = write.Mutations.Select(ZLinkStoreBatchKeys.ForMutation);
            Assert.InRange(
                conditions.Union(mutations).Count(),
                1,
                ZLinkLocationStoreLimits.MaximumUniqueKeys
            );
            Assert.InRange(
                ZLinkStoreBatchKeys.EncodedBytes(write, conditions, mutations),
                1,
                ZLinkLocationStoreLimits.MaximumEncodedBatchBytes
            );
        }
    }

    [Fact]
    public async Task Writes10100ParticipantsIn22Requests()
    {
        var store = new RecordingStore();
        var fence = new ZLinkAggregateFence(Guid.NewGuid(), 1);
        await ZLinkAggregateInventory.SealAsync(
            store,
            Prefix,
            fence,
            await store.HoldOwnerLeaseAsync(),
            Participants(10_100),
            default
        );

        Assert.Equal(22, store.Writes.Count);
        Assert.All(
            store.Writes.Take(10),
            write =>
                Assert.All(
                    write.Mutations,
                    mutation =>
                        Assert.Contains(
                            ":participant:",
                            Assert.IsType<ZLinkStoreMutation.Put>(mutation).Key.Value
                        )
                )
        );
        Assert.All(
            store.Writes.Skip(10).Take(11),
            write =>
                Assert.Contains(
                    ":page:",
                    Assert.IsType<ZLinkStoreMutation.Put>(Assert.Single(write.Mutations)).Key.Value
                )
        );
        Assert.Equal(
            ZLinkAggregateInventory.RootKey(Prefix, fence),
            Assert.IsType<ZLinkStoreMutation.Put>(Assert.Single(store.Writes[^1].Mutations)).Key
        );
    }

    [Fact]
    public async Task ConflictsRetryOnlyMissingRecordsAndRestartExpiredScan()
    {
        var store = new RecordingStore { ConflictsToSeed = 2, ExpireNextScan = true };
        var fence = new ZLinkAggregateFence(Guid.NewGuid(), 1);
        await ZLinkAggregateInventory.SealAsync(
            store,
            Prefix,
            fence,
            await store.HoldOwnerLeaseAsync(),
            Participants(3),
            default
        );

        Assert.Equal(
            new[] { 6, 5, 4 },
            store.Writes.Take(3).Select(write => write.Mutations.Count)
        );
        var rootGuard = new ZLinkStoreCondition.Missing(
            ZLinkAggregateInventory.RootKey(Prefix, fence)
        );
        Assert.All(store.Writes.Take(3), write => Assert.Contains(rootGuard, write.Conditions));
        Assert.Equal(3, store.Scans.Count);
        Assert.All(store.Scans, request => Assert.Null(request.Cursor));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DifferentValuesConflictAndCorruptWritesFailAsDataLost(bool corrupt)
    {
        var store = new RecordingStore
        {
            ConflictsToSeed = corrupt ? 0 : 1,
            ReturnCorrupt = corrupt,
            ConflictBytes = new byte[] { 0xff },
        };
        var fence = new ZLinkAggregateFence(Guid.NewGuid(), 1);
        var plan = ZLinkAggregateInventory.PlanPrepared(
            ZLinkAggregateInventory.PreparePublication(Participants(3))
        );
        if (corrupt)
        {
            await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
                await plan.SealAsync(
                    store,
                    Prefix,
                    fence,
                    await store.HoldOwnerLeaseAsync(),
                    default
                )
            );
            Assert.Empty(store.Scans);
        }
        else
        {
            await Assert.ThrowsAsync<ZLinkAggregateInventory.SealConflictException>(async () =>
                await plan.SealAsync(
                    store,
                    Prefix,
                    fence,
                    await store.HoldOwnerLeaseAsync(),
                    default
                )
            );
            Assert.Single(store.Scans);
        }
        Assert.Single(store.Writes);
    }

    private static ZLinkAggregateParticipant[] Participants(int count, int valueBytes = 1)
    {
        var value = new byte[valueBytes];
        return Enumerable
            .Range(0, count)
            .Select(index => new ZLinkAggregateParticipant(
                ZLinkAuthorityKeyCodec.EncodeActor($"actor-{index:D5}"),
                "v1",
                ZLinkAuthorityGenerationTransition.Preserve,
                value,
                value
            ))
            .ToArray();
    }

    private sealed class RecordingStore : IZLinkLocationStore
    {
        private readonly ZLinkInMemoryProviderLocationStore _inner = new();

        internal List<ZLinkStoreWriteRequest> Writes { get; } = [];
        internal List<ZLinkStoreScanRequest> Scans { get; } = [];
        internal int ConflictsToSeed { get; set; }
        internal bool ExpireNextScan { get; set; }
        internal bool ReturnCorrupt { get; init; }
        internal ReadOnlyMemory<byte> ConflictBytes { get; init; }

        // Not one of the writes under test.
        internal ValueTask<ZLinkStoreCondition.Value> HoldOwnerLeaseAsync() =>
            _inner.HoldOwnerLeaseAsync();

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => _inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            Writes.Add(request);
            if (ReturnCorrupt)
                return new ZLinkStoreWriteResult.Corrupt(DateTimeOffset.UnixEpoch);
            if (ConflictsToSeed > 0)
            {
                ConflictsToSeed--;
                var put = Assert.IsType<ZLinkStoreMutation.Put>(request.Mutations[0]);
                if (!ConflictBytes.IsEmpty)
                    put = put with { Bytes = ConflictBytes };
                Assert.IsType<ZLinkStoreWriteResult.Applied>(
                    await _inner.WriteAsync(new([], [put]), cancellationToken)
                );
            }
            return await _inner.WriteAsync(request, cancellationToken);
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        )
        {
            Scans.Add(request);
            if (ExpireNextScan)
            {
                ExpireNextScan = false;
                return ValueTask.FromResult<ZLinkStoreScanResult>(
                    new ZLinkStoreScanResult.Expired()
                );
            }
            return _inner.ScanAsync(request, cancellationToken);
        }
    }
}
