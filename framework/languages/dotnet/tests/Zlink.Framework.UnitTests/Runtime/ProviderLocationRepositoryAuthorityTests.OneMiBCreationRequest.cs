using System.Security.Cryptography;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests;

public sealed partial class ProviderLocationRepositoryAuthorityTests
{
    /// <summary>#19: a creation request of exactly 1 MiB, carried as
    /// inline-v1:{base64url} in pendingCreation.requestContentReference, must
    /// be storable as an authority record (reserve, read, commit).</summary>
    [Fact]
    public async Task ReserveStoresOneMiBCreationRequestInAuthorityRecord()
    {
        var repository = new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore());
        var owner = await ClaimAsync(repository, "one-mib-owner");
        var node = Descriptor("source", owner);
        _ = await repository.UpdateMeshNodeAsync(node, ZLinkLocationWriteIntent.NewClaim);

        var request = new byte[1024 * 1024];
        new Random(19).NextBytes(request);
        var template = Reservation("one-mib-actor", node, owner);
        var create = template with
        {
            CreationIntentReference = ZLinkInlineCreationIntentCodec.Encode(request),
            CreationIntentHash = SHA256.HashData(request),
            CreationIntentEncodedSize = request.Length,
        };
        Assert.Equal(1048576, create.CreationIntentEncodedSize);

        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(create)
        );
        var read = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await repository.ReadAuthorityAsync(create.Key)
        );
        Assert.Equal(1048576, read.Snapshot.ReservedCreation!.RequestEncodedSize);
        Assert.Equal(create.CreationIntentReference, read.Snapshot.ReservedCreation.RequestContentReference);
        Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(
                reserved.Reservation,
                ActorPayload("one-mib-actor", node, owner, ZLinkActorAuthorityState.Ready)
            )
        );
    }
}
