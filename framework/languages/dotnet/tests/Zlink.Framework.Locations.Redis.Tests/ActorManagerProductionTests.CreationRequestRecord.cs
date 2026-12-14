using System.Security.Cryptography;
using System.Text.Json.Nodes;
using Microsoft.Extensions.DependencyInjection;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.Locations.Redis.Tests;

public sealed partial class ActorManagerProductionTests
{
    private const string CreationRequestKeyPrefix = "creation-request\0";

    /// <summary>
    /// Location runtime section 7: a missing or invalid creation request
    /// record never reaches the factory; the Actor creation completes as one Failed terminal
    /// (ActorCreateFailed), the authority and the record are gone and capacity is returned.
    /// </summary>
    [Theory]
    [InlineData("missing")]
    [InlineData("size")]
    [InlineData("sha256")]
    [InlineData("envelope")]
    [InlineData("reference")]
    public async Task InvalidActorCreationRequestRecordRecordsFailed(string damage)
    {
        TestActorFactory.Reset();
        var inner = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(inner);
        var store = new DamagedCreationRequestLocationStore(inner, damage);
        await using var provider = BuildServer(store, "tcp://127.0.0.1:0");
        var runtime = provider.GetRequiredService<ZLinkFrameworkRuntime>();
        await FrameworkHost(provider).StartAsync(CancellationToken.None);
        try
        {
            var node = runtime.GetSpotNodeRuntime("objects").Node;
            await PublishServerDescriptorAsync(
                repository,
                runtime,
                node.RoutingId,
                Assert.IsType<string>(node.MeshStatus().LocalEndpoint)
            );
            var actors = provider.GetRequiredService<IZLinkActorManager>();
            var actorId = $"invalid-record-{damage}";

            await Assert.ThrowsAnyAsync<Exception>(async () =>
                await actors.GetOrCreate(actorId, "player").Timeout(TimeSpan.FromSeconds(5)).Async()
            );

            Assert.True(store.Damaged);
            Assert.Equal(0, TestActorFactory.CreateCount);
            Assert.Equal(0, TestEntrySpot.CreateCount);
            Assert.IsType<ZLinkAuthorityReadResult.Missing>(
                await repository.ReadAuthorityAsync(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId)
                )
            );
            var terminal = Assert.Single(await ScanItemsAsync(inner, "creation-terminal\0"));
            Assert.True(
                ZLinkActorCreationTerminalCodec.TryDecode(
                    terminal.Value.Bytes,
                    runtime.Registration.Codecs,
                    out var decoded
                )
            );
            Assert.Equal(
                ServiceWireConstants.FrameworkErrorCode.ActorCreateFailed,
                decoded.FailureCode
            );
            Assert.Empty(await ScanItemsAsync(inner, CreationRequestKeyPrefix));
            Assert.Equal(
                (0L, 0L),
                await ReadActorCapacityUsageAsync(
                    inner,
                    new ZLinkMeshNodeDescriptorKey("objects", node.RoutingId)
                )
            );
        }
        finally
        {
            await runtime.StopAsync(CancellationToken.None);
        }
    }

    private static async Task<
        IReadOnlyList<KeyValuePair<ZLinkStoreKey, ZLinkStoreValue>>
    > ScanItemsAsync(IZLinkLocationStore store, string prefix) =>
        Assert
            .IsType<ZLinkStoreScanResult.Page>(
                await store.ScanAsync(new ZLinkStoreScanRequest(prefix, null, 100))
            )
            .Value.Items;

    /// <summary>Damages the creation request record while the reservation batch writes it.</summary>
    private sealed class DamagedCreationRequestLocationStore(
        IZLinkLocationStore inner,
        string damage
    ) : IZLinkLocationStore
    {
        public bool Damaged { get; private set; }

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => inner.ReadAsync(key, cancellationToken);

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);

        public ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var record = request
                .Mutations.OfType<ZLinkStoreMutation.Put>()
                .FirstOrDefault(put =>
                    put.Key.Value.StartsWith(CreationRequestKeyPrefix, StringComparison.Ordinal)
                );
            if (record is null)
                return inner.WriteAsync(request, cancellationToken);

            Damaged = true;
            var changed = record.Bytes.ToArray();
            if (damage is "sha256" or "envelope")
                changed[0] ^= 0xFF;
            else if (damage == "size")
                changed = [.. changed, 0];
            var conditions =
                damage == "missing"
                    ? request.Conditions.Where(condition => !TargetsRecord(condition, record.Key))
                    : request.Conditions;
            var mutations = request.Mutations.Select(mutation =>
            {
                if (mutation == record)
                    return damage == "missing"
                        ? null
                        : new ZLinkStoreMutation.Put(record.Key, changed, record.Retention);
                if (
                    damage is "reference" or "envelope"
                    && mutation is ZLinkStoreMutation.Put authority
                    && authority.Key.Value.StartsWith("authority\0", StringComparison.Ordinal)
                )
                {
                    var json = JsonNode.Parse(authority.Bytes.Span)!;
                    var pending = json["pendingCreation"]!;
                    if (damage == "reference")
                        pending["requestContentReference"] = "unknown";
                    else
                        pending["requestSha256"] = Convert
                            .ToHexString(SHA256.HashData(changed))
                            .ToLowerInvariant();
                    return new ZLinkStoreMutation.Put(
                        authority.Key,
                        System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(json),
                        authority.Retention
                    );
                }
                return mutation;
            });
            return inner.WriteAsync(
                new ZLinkStoreWriteRequest(
                    conditions.ToArray(),
                    mutations.OfType<ZLinkStoreMutation>().ToArray()
                ),
                cancellationToken
            );
        }

        private static bool TargetsRecord(ZLinkStoreCondition condition, ZLinkStoreKey key) =>
            condition is ZLinkStoreCondition.Missing missing && missing.Key == key;
    }
}
