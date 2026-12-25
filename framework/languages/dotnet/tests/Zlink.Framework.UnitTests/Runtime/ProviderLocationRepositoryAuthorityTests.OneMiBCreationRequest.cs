// SPDX-License-Identifier: Elastic-2.0

using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed partial class ProviderLocationRepositoryAuthorityTests
{
    /// <summary>
    /// Location runtime section 4: the whole encoded authority record (base64 payload included)
    /// must fit the Store value limit; a larger one is a caller error and nothing is written.
    /// Location runtime section 7: creation request bytes are not stored in the Location Store.
    /// </summary>
    [Fact]
    public async Task ReserveRejectsAuthorityPayloadWhoseEncodedRecordExceedsStoreLimit()
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(store);
        var owner = await ClaimAsync(repository, "oversize-owner");
        var node = Descriptor("source", owner);
        _ = await repository.UpdateMeshNodeAsync(node, ZLinkLocationWriteIntent.NewClaim);
        var template = Reservation("oversize-actor", node, owner);

        Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(
                template with
                {
                    Key = Reservation("fits-actor", node, owner).Key,
                    CreatingPayload = new byte[700_000],
                }
            )
        );
        // 800,000 payload bytes are below 1 MiB, but base64 makes the record exceed it.
        await Assert.ThrowsAsync<ArgumentException>(async () =>
            await repository.ReserveAsync(template with { CreatingPayload = new byte[800_000] })
        );

        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await repository.ReadAuthorityAsync(template.Key)
        );
        Assert.Empty(await ScanKeysAsync(store, "creation-request\0"));
    }
}
