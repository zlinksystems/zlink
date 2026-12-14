using System.Security.Cryptography;
using Zlink.Framework.Internal;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests;

public sealed partial class ProviderLocationRepositoryAuthorityTests
{
    /// <summary>Stores a creation request at the provider value limit.</summary>
    [Fact]
    public async Task ReserveStoresOneMiBCreationRequest()
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderLocationRepository(store);
        var owner = await ClaimAsync(repository, "one-mib-owner");
        var node = Descriptor("source", owner);
        _ = await repository.UpdateMeshNodeAsync(node, ZLinkLocationWriteIntent.NewClaim);

        var request = new byte[ZLinkLocationStoreLimits.MaximumValueBytes];
        new Random(19).NextBytes(request);
        var template = Reservation("one-mib-actor", node, owner);
        var create = template with { CreationRequest = request };
        Assert.Equal(ZLinkLocationStoreLimits.MaximumValueBytes, create.CreationRequest.Length);

        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(create)
        );
        var read = Assert.IsType<ZLinkAuthorityReadResult.Found>(
            await repository.ReadAuthorityAsync(create.Key)
        );
        var pending = Assert.IsType<ZLinkReservedObjectCreation>(read.Snapshot.ReservedCreation);
        Assert.Equal(ZLinkLocationStoreLimits.MaximumValueBytes, pending.RequestEncodedSize);
        Assert.Equal("record-v1", pending.RequestContentReference);
        Assert.Equal(reserved.Reservation.ReservationVersion, pending.ReservationId);
        var requestKey = ZLinkProviderLocationRepository.CreationRequestKey(pending.ReservationId);
        var stored = Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(requestKey));
        Assert.Equal(request, stored.Value.Bytes.ToArray());
        Assert.Equal(ZLinkLocationStoreLimits.MaximumValueBytes, stored.Value.Bytes.Length);
        Assert.Equal(SHA256.HashData(request), pending.RequestSha256.ToArray());
        var decoded = await pending.ReadRecordAsync(repository, CancellationToken.None);
        Assert.True(decoded.HasValue);
        Assert.Equal(request, decoded.Value.ToArray());
        Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(
                reserved.Reservation,
                ActorPayload("one-mib-actor", node, owner, ZLinkActorAuthorityState.Ready)
            )
        );
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(requestKey));
    }

    /// <summary>Location runtime section 3.4 table: key preimage creation-request NUL id.</summary>
    [Fact]
    public void CreationRequestKeyIsTheOpaqueRecordPreimage()
    {
        Assert.Equal(
            "creation-request\0reservation-1",
            ZLinkProviderLocationRepository.CreationRequestKey("reservation-1").Value
        );
    }

    /// <summary>
    /// Location runtime section 4: the whole encoded authority record (base64 payload included)
    /// must fit the Store value limit; a larger one is a caller error and nothing is written.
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
        Assert.Single(await ScanKeysAsync(store, "creation-request\0"));
    }

    [Theory]
    [InlineData("commit")]
    [InlineData("created")]
    [InlineData("rejected")]
    [InlineData("failed")]
    [InlineData("abort")]
    [InlineData("reclaim")]
    [InlineData("owner")]
    [InlineData("owner-ended")]
    public async Task CreationRequestIsDeletedByEachReservationExit(string exit)
    {
        var store = new ZLinkInMemoryProviderLocationStore();
        var provider = new InspectAuthorityBatchLocationStore(store);
        var repository = new ZLinkProviderLocationRepository(provider);
        var owner = await ClaimAsync(repository, "exit-owner");
        var node = Descriptor("source", owner);
        await repository.UpdateMeshNodeAsync(node, ZLinkLocationWriteIntent.NewClaim);
        var request = Reservation("exit-actor", node, owner);
        var reservation = Assert
            .IsType<ZLinkObjectReserveResult.Reserved>(await repository.ReserveAsync(request))
            .Reservation;
        var requestKey = ZLinkProviderLocationRepository.CreationRequestKey(
            reservation.ReservationVersion
        );
        Assert.Equal([requestKey.Value], await ScanKeysAsync(store, "creation-request\0"));
        var writes = new List<ZLinkStoreWriteRequest>();
        provider.Inspect = write =>
        {
            writes.Add(write);
            return Task.CompletedTask;
        };
        var ready = ActorPayload("exit-actor", node, owner, ZLinkActorAuthorityState.Ready);
        var terminal = new ZLinkCreationTerminalPublication(
            new ZLinkCreationOperationId(node.Rid, node.LifecycleGeneration, 0, 1),
            new byte[] { 1 },
            DateTimeOffset.UtcNow.AddMinutes(5)
        );

        switch (exit)
        {
            case "commit":
                Assert.IsType<ZLinkObjectCommitResult.Committed>(
                    await repository.CommitAsync(reservation, ready)
                );
                break;
            case "created":
                Assert.IsType<ZLinkObjectCreationCompleteResult.Created>(
                    await repository.CompleteCreationAsync(
                        reservation,
                        new ZLinkObjectCreationCompletion.Created(ready, terminal)
                    )
                );
                break;
            case "rejected":
                Assert.IsType<ZLinkObjectCreationCompleteResult.Rejected>(
                    await repository.CompleteCreationAsync(
                        reservation,
                        new ZLinkObjectCreationCompletion.Rejected(terminal)
                    )
                );
                break;
            case "failed":
                Assert.IsType<ZLinkObjectCreationCompleteResult.Failed>(
                    await repository.CompleteCreationAsync(
                        reservation,
                        new ZLinkObjectCreationCompletion.Failed(terminal)
                    )
                );
                break;
            case "abort":
                Assert.IsType<ZLinkObjectAbortResult.Aborted>(
                    await repository.AbortAsync(reservation)
                );
                break;
            case "reclaim":
                Assert.Equal(
                    ZLinkLocationWriteStatus.Stored,
                    await repository.RemoveMeshNodeAsync(request.TargetDescriptor, owner)
                );
                Assert.True(
                    await repository.ReleaseEndedReservationAsync(
                        request.Key,
                        reservation.StoreVersion
                    )
                );
                break;
            case "owner-ended":
                Assert.Equal(
                    ZLinkLocationWriteStatus.Stored,
                    await repository.RemoveMeshNodeAsync(request.TargetDescriptor, owner)
                );
                Assert.Equal(
                    ZLinkLocationWriteStatus.Stored,
                    (
                        await repository.UpdateMeshNodeAsync(
                            node with
                            {
                                LifecycleGeneration = node.LifecycleGeneration + 1,
                            },
                            ZLinkLocationWriteIntent.NewClaim
                        )
                    ).Status
                );
                Assert.Equal(1, await repository.RemoveAllByOwnerAsync(owner));
                break;
            case "owner":
                Assert.Equal(1, await repository.RemoveAllByOwnerAsync(owner));
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(exit));
        }

        var authorityKey = ZLinkProviderLocationRepository.AuthorityMetaKey(request.Key);
        var batch = Assert.Single(
            writes,
            write => write.Mutations.Contains(new ZLinkStoreMutation.Delete(requestKey))
        );
        if (exit is "commit" or "created")
            Assert.Contains(
                batch.Mutations.OfType<ZLinkStoreMutation.Put>(),
                put => put.Key == authorityKey
            );
        else
            Assert.Contains(new ZLinkStoreMutation.Delete(authorityKey), batch.Mutations);
        Assert.Empty(await ScanKeysAsync(store, "creation-request\0"));
    }
}
