using System.Text.Json;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.Locations.Redis.Tests;

public sealed class RedisAggregateInventoryMatrixTests
{
    private const string Prefix = "zlink:v11:";
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    [SkippableTheory]
    [InlineData("small-3")]
    [InlineData("two-level-1025")]
    [InlineData("direct-join-1")]
    [InlineData("byte-limited-256")]
    [InlineData("no-membership-change-1")]
    [InlineData("missing-page")]
    [InlineData("missing-participant")]
    [InlineData("damaged-participant")]
    [InlineData("damaged-page")]
    [InlineData("reordered-leaf-entries")]
    [InlineData("reordered-page-index")]
    public async Task SharedInventory(string name)
    {
        var mode = Environment.GetEnvironmentVariable("ZLINK_INVENTORY_MATRIX_MODE");
        Skip.If(string.IsNullOrEmpty(mode), "Set the inventory matrix mode and Redis namespace.");
        Assert.Contains(mode, new[] { "write", "read" });
        var keyPrefix = Environment.GetEnvironmentVariable("ZLINK_INVENTORY_MATRIX_PREFIX");
        Assert.False(string.IsNullOrEmpty(keyPrefix));
        var path = Environment.GetEnvironmentVariable("ZLINK_INVENTORY_MATRIX_GOLDEN");
        Assert.False(string.IsNullOrEmpty(path));
        using var golden = JsonDocument.Parse(await File.ReadAllBytesAsync(path));
        var rejected = golden
            .RootElement.GetProperty("rejected")
            .EnumerateArray()
            .SingleOrDefault(item => item.GetProperty("name").GetString() == name);
        var negative = rejected.ValueKind != JsonValueKind.Undefined;
        var baseName = negative ? rejected.GetProperty("base").GetString() : name;
        var direct = baseName == "direct-join-1";
        var vector = direct
            ? golden.RootElement.GetProperty("directJoin")
            : golden
                .RootElement.GetProperty("cases")
                .EnumerateArray()
                .Single(item => item.GetProperty("name").GetString() == baseName);
        var fence = direct
            ? new ZLinkAggregateFence(
                vector.GetProperty("relocationId").GetGuid(),
                ulong.Parse(vector.GetProperty("aggregateGeneration").GetString()!)
            )
            : AggregateFence(vector.GetProperty("aggregate").GetProperty("decoded"));
        var root = vector.GetProperty("root");
        var digest = root.GetProperty("decoded").GetProperty("digestSha256").GetString()!;
        var entries = vector
            .GetProperty("pages")
            .EnumerateArray()
            .SelectMany(page => page.GetProperty("decoded").GetProperty("entries").EnumerateArray())
            .Select(entry => entry.Deserialize<ZLinkAggregateInventory.Entry>(Json)!)
            .ToArray();
        var inputs = vector.GetProperty("participantHashInputs");
        var payload = Hex(inputs, "authorityPayloadHex");
        var mutation = Hex(inputs, "membershipMutationHex");
        var endpoint = Environment.GetEnvironmentVariable("ZLINK_REDIS_TEST_ENDPOINT");
        Assert.False(string.IsNullOrEmpty(endpoint));
        await using var store = new ZLinkRedisLocationStore(
            new ZLinkRedisLocationOptions
            {
                ConnectionString = endpoint,
                KeyPrefix = $"{keyPrefix}:{name}",
            }
        );

        if (mode == "write")
        {
            var participants = entries
                .Reverse()
                .Select(entry => new ZLinkAggregateParticipant(
                    new ZLinkAuthorityKey(entry.AuthorityKey),
                    entry.ExpectedStoreVersion,
                    entry.OwnerTransition == "preserve"
                        ? ZLinkAuthorityGenerationTransition.Preserve
                        : ZLinkAuthorityGenerationTransition.NewOwner,
                    payload,
                    mutation
                ))
                .ToArray();
            var writerLease = new ZLinkStoreCondition.Value(
                ZLinkProviderLocationRepository.OwnerKey("writer"),
                ZLinkProviderLocationRepository.EncodeOwnerLeaseRecordForGoldenTest("writer", 1)
            );
            Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await store.WriteAsync(
                    new(
                        [],
                        [
                            new ZLinkStoreMutation.Put(
                                writerLease.Key,
                                writerLease.Expected,
                                TimeSpan.FromMinutes(5)
                            ),
                        ]
                    )
                )
            );
            Assert.Equal(
                digest,
                await ZLinkAggregateInventory.SealAsync(
                    store,
                    Prefix,
                    fence,
                    writerLease,
                    participants,
                    default
                )
            );
            foreach (var record in vector.GetProperty("pages").EnumerateArray().Prepend(root))
            {
                var key = ProviderKey(record.GetProperty("key"));
                var found = Assert.IsType<ZLinkStoreReadResult.Found>(
                    await store.ReadAsync(new ZLinkStoreKey(key))
                );
                Assert.Equal(Hex(record, "jcsHex"), found.Value.Bytes.ToArray());
            }
            return;
        }

        if (negative)
        {
            var expected = rejected.TryGetProperty("rootDigestSha256", out var replacement)
                ? replacement.GetString()!
                : digest;
            var failure = await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(() =>
                ZLinkAggregateInventory.ReadAsync(store, Prefix, fence, expected, default).AsTask()
            );
            // Order mutations replace the root digest and the page that violates the order.
            var key = rejected.TryGetProperty("removeKeys", out var removed)
                ? removed.EnumerateArray().Single()
                : rejected
                    .GetProperty("replaceRecords")
                    .EnumerateArray()
                    .Select(record => record.GetProperty("key"))
                    .Single(key => key.GetString() != root.GetProperty("key").GetString());
            Assert.Equal(
                $"Aggregate inventory record '{ProviderKey(key)}' is missing or invalid.",
                failure.Message
            );
            return;
        }

        var actual = await ZLinkAggregateInventory.ReadAsync(store, Prefix, fence, digest, default);
        Assert.Equal(entries, actual.Select(participant => participant.Entry));
        Assert.All(
            actual,
            participant =>
            {
                Assert.Equal(payload, participant.Payload.ToArray());
                Assert.Equal(mutation, participant.Mutation.ToArray());
            }
        );
    }

    private static ZLinkAggregateFence AggregateFence(JsonElement aggregate) =>
        new(
            aggregate.GetProperty("aggregateId").GetGuid(),
            ulong.Parse(aggregate.GetProperty("aggregateGeneration").GetString()!)
        );

    private static string ProviderKey(JsonElement key) =>
        Prefix + key.GetString()!["golden:".Length..];

    private static byte[] Hex(JsonElement element, string field) =>
        Convert.FromHexString(element.GetProperty(field).GetString()!);
}
