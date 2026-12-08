using System.Globalization;
using System.IO;
using System.Text;
using System.Text.Json;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class AggregateStorageAuthorityReadGoldenTests
{
    [Fact]
    public async Task AuthorityReadCases_project_the_committed_aggregate_authority()
    {
        var path = Common.FrameworkTestEnvironment.GetWirePath("golden/aggregate-storage-v1.json");
        using var fixture = JsonDocument.Parse(File.ReadAllText(path));
        foreach (
            var testCase in fixture.RootElement.GetProperty("authorityReadCases").EnumerateArray()
        )
        {
            var authorityKey = new ZLinkAuthorityKey(
                testCase.GetProperty("authorityKey").GetString()!
            );
            Assert.True(ZLinkAuthorityKeyCodec.TryDecodeActor(authorityKey, out var actorId));
            var key = ZLinkProviderLocationRepository.AuthorityMetaKey(
                ZLinkAuthorityKeyCodec.EncodeActor(actorId)
            );
            var participant = testCase.GetProperty("participantRow");
            var aggregate = testCase.GetProperty("aggregateRow");
            var payload = testCase.GetProperty("participantPayloadRow");
            var provider = new ZLinkInMemoryProviderLocationStore();
            Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await provider.WriteAsync(
                    new ZLinkStoreWriteRequest(
                        [],
                        [
                            new ZLinkStoreMutation.Put(
                                key,
                                Encoding.UTF8.GetBytes(
                                    participant.GetProperty("record").GetRawText()
                                ),
                                null
                            ),
                            new ZLinkStoreMutation.Put(
                                new ZLinkStoreKey(aggregate.GetProperty("key").GetString()!),
                                Convert.FromHexString(aggregate.GetProperty("jcsHex").GetString()!),
                                null
                            ),
                            new ZLinkStoreMutation.Put(
                                new ZLinkStoreKey(payload.GetProperty("key").GetString()!),
                                Convert.FromHexString(payload.GetProperty("hex").GetString()!),
                                null
                            ),
                        ]
                    )
                )
            );
            var repository = new ZLinkProviderLocationRepository(provider);
            var found = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(authorityKey)
            );
            var physical = Assert.IsType<ZLinkStoreReadResult.Found>(await provider.ReadAsync(key));
            Assert.Equal(physical.Value.Version.Value, found.Snapshot.StoreVersion);
            var expected = testCase.GetProperty("expected");
            Assert.Equal(expected.GetProperty("ownerId").GetString(), found.Snapshot.OwnerId);
            Assert.Equal(
                long.Parse(
                    expected.GetProperty("ownerLeaseGeneration").GetString()!,
                    CultureInfo.InvariantCulture
                ),
                found.Snapshot.OwnerLeaseGeneration
            );
            Assert.Equal(
                ulong.Parse(
                    expected.GetProperty("authorityOwnerGeneration").GetString()!,
                    CultureInfo.InvariantCulture
                ),
                found.Snapshot.AuthorityOwnerGeneration
            );
            var relocation = Assert.IsType<ZLinkAuthorityRelocation>(found.Snapshot.Relocation);
            Assert.Equal("Committed", relocation.Phase.ToString());
            Assert.Equal(2UL, relocation.Target!.AttemptGeneration);
            Assert.Equal(
                Convert.FromHexString(expected.GetProperty("payload").GetString()!),
                found.Snapshot.Payload.ToArray()
            );
            var aggregateKey = new ZLinkStoreKey(aggregate.GetProperty("key").GetString()!);
            var bytes = Encoding.UTF8.GetString(
                Convert.FromHexString(aggregate.GetProperty("jcsHex").GetString()!)
            );
            Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await provider.WriteAsync(
                    new(
                        [],
                        [
                            new ZLinkStoreMutation.Put(
                                aggregateKey,
                                Encoding.UTF8.GetBytes(
                                    bytes.Replace(
                                        "\"committed\"",
                                        "\"aborted\"",
                                        StringComparison.Ordinal
                                    )
                                ),
                                null
                            ),
                        ]
                    )
                )
            );
            var aborted = Assert.IsType<ZLinkAuthorityReadResult.Found>(
                await repository.ReadAuthorityAsync(authorityKey)
            );
            Assert.Equal(
                participant.GetProperty("record").GetProperty("ownerId").GetString(),
                aborted.Snapshot.OwnerId
            );
            Assert.Equal(physical.Value.Version.Value, aborted.Snapshot.StoreVersion);
        }
    }
}
