using System.Text.Json.Nodes;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.Locations.Redis.Tests;

public sealed partial class ActorManagerProductionTests
{
    private const string CreationRequestKeyPrefix = "creation-request\0";

    /// <summary>
    /// Location runtime §3.4 / §7: target-owned creation writes no creation-request record, and
    /// any extra field in pendingCreation makes the authority record unreadable (DataLost).
    /// </summary>
    [Fact]
    public async Task TargetOwnedCreationWritesNoCreationRequestAndRejectsExtraPendingFields()
    {
        TestActorFactory.Reset();
        var inner = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(inner);
        await using var provider = BuildServer(inner, "tcp://127.0.0.1:0");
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
            var actorId = "target-owned-no-request-record";

            var created = await actors
                .GetOrCreate(actorId, "player")
                .Timeout(TimeSpan.FromSeconds(5))
                .Async();
            Assert.IsType<ZLinkActorCreateResult.Created>(created);
            Assert.Empty(await ScanItemsAsync(inner, CreationRequestKeyPrefix));

            var corruptedId = "extra-pending-field";
            var authorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(corruptedId);
            var authorityItem = Assert.Single(await ScanItemsAsync(inner, "authority\0"));
            var json = JsonNode.Parse(authorityItem.Value.Bytes.Span)!;
            json["pendingCreation"] = new JsonObject
            {
                ["reservationId"] = "r1",
                ["requestContentReference"] = "record-v1",
            };
            var corruptedKey = ZLinkProviderLocationRepository.AuthorityMetaKey(authorityKey);
            var put = await inner.WriteAsync(
                new ZLinkStoreWriteRequest(
                    [new ZLinkStoreCondition.Missing(corruptedKey)],
                    [
                        new ZLinkStoreMutation.Put(
                            corruptedKey,
                            System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(json),
                            null
                        ),
                    ]
                )
            );
            Assert.IsType<ZLinkStoreWriteResult.Applied>(put);

            var readError = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await repository.ReadAuthorityAsync(authorityKey)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DataLost, readError.Kind);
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
}
