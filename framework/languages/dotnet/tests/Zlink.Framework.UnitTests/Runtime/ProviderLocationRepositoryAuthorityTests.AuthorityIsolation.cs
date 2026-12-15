using Zlink.Framework.Internal;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed partial class ProviderLocationRepositoryAuthorityTests
{
    [Fact]
    public async Task UnreadableAuthorityIsIsolatedOnceWithItsRawVersionAndDomainRevision()
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(store);
        var owner = await ClaimAsync(repository, "isolation-owner");
        var descriptor = Descriptor("isolation-node", owner);
        await repository.UpdateMeshNodeAsync(descriptor, ZLinkLocationWriteIntent.NewClaim);

        // The shared key is the domain revision. Each kind needs its own marker for this ID.
        var actor = await IsolateAsync(ZLinkPlacementObjectKind.Actor);
        var spot = await IsolateAsync(ZLinkPlacementObjectKind.UserSpot);
        var revision = Assert.Single(actor.Versions.Keys.Intersect(spot.Versions.Keys));
        Assert.NotEqual(actor.Versions[revision], spot.Versions[revision]);
        foreach (var (batch, versions) in new[] { actor, spot })
        {
            var marker = Assert.Single(versions.Keys, key => key != revision);
            Assert.Contains(new ZLinkStoreCondition.Missing(marker), batch.Conditions);
            Assert.Contains(
                batch.Mutations,
                item => item is ZLinkStoreMutation.Put put && put.Key == marker
            );
        }

        async Task<(
            ZLinkStoreWriteRequest Batch,
            Dictionary<ZLinkStoreKey, ZLinkStoreVersion> Versions
        )> IsolateAsync(ZLinkPlacementObjectKind kind)
        {
            var request = Reservation("same-id", descriptor, owner, kind);
            Assert.IsType<ZLinkObjectReserveResult.Reserved>(
                await repository.ReserveAsync(request)
            );
            var key = ZLinkProviderLocationRepository.AuthorityMetaKey(request.Key);
            var original = await ReadAsync(key);
            var writes = new List<ZLinkStoreWriteRequest>();
            var observed = new InspectAuthorityBatchLocationStore(store)
            {
                Inspect = write =>
                {
                    writes.Add(write);
                    return Task.CompletedTask;
                },
            };
            var reader = new ZLinkProviderLocationRepository(observed);
            Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await reader.ReadTypedAuthorityAsync(request.Key)
            );
            Assert.Empty(writes);

            var corrupt = "{"u8.ToArray();
            var written = Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await store.WriteAsync(
                    new(
                        [new ZLinkStoreCondition.Version(key, original.Version)],
                        [new ZLinkStoreMutation.Put(key, corrupt, null)]
                    )
                )
            );
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                reader.ReadTypedAuthorityAsync(request.Key).AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);
            var batch = Assert.Single(writes);
            Assert.Contains(
                new ZLinkStoreCondition.Version(key, written.PutVersions[key]),
                batch.Conditions
            );
            var versions = new Dictionary<ZLinkStoreKey, ZLinkStoreVersion>();
            foreach (var changed in batch.Mutations.Select(ZLinkStoreBatchKeys.ForMutation))
            {
                Assert.NotEqual(key, changed);
                versions.Add(changed, (await ReadAsync(changed)).Version);
            }
            var other = new ZLinkProviderLocationRepository(observed);
            var repeated = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
                other.ReadTypedAuthorityAsync(request.Key).AsTask()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DataLost, repeated.Kind);
            foreach (var (changed, version) in versions)
                Assert.Equal(version, (await ReadAsync(changed)).Version);
            var retained = await ReadAsync(key);
            Assert.Equal(written.PutVersions[key], retained.Version);
            Assert.Equal(corrupt, retained.Bytes.ToArray());
            return (batch, versions);
        }

        async Task<ZLinkStoreValue> ReadAsync(ZLinkStoreKey key) =>
            Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(key)).Value;
    }
}
