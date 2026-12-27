using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed partial class ProviderLocationRepositoryAuthorityTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PreparedAggregateAcceptsNextAttemptForSameTarget(bool provider)
    {
        var backing = new InspectAuthorityBatchLocationStore(
            new ZLinkInMemoryProviderLocationStore()
        );
        IZLinkLocationRepository repository = provider
            ? new ZLinkProviderLocationRepository(backing)
            : new ZLinkInMemoryLocationStore();
        var sourceOwner = await ClaimAsync(repository, "attempt-source");
        var targetOwner = await ClaimAsync(repository, "attempt-target");
        var source = Descriptor("attempt-source", sourceOwner);
        var target = Descriptor("attempt-target", targetOwner);
        _ = await repository.UpdateMeshNodeAsync(source, ZLinkLocationWriteIntent.NewClaim);
        _ = await repository.UpdateMeshNodeAsync(target, ZLinkLocationWriteIntent.NewClaim);
        var create = Reservation("attempt-actor", source, sourceOwner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(create)
        );
        var payload = ActorPayload(
            "attempt-actor",
            source,
            sourceOwner,
            ZLinkActorAuthorityState.Ready
        );
        var created = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(reserved.Reservation, payload)
        );
        var participant = new ZLinkAggregateParticipant(
            create.Key,
            created.Snapshot.StoreVersion,
            ZLinkAuthorityGenerationTransition.NewOwner,
            payload,
            new byte[] { 3 }
        );
        var member = Reservation("attempt-other", source, sourceOwner);
        var memberReservation = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(member)
        );
        var memberPayload = ActorPayload(
            "attempt-other",
            source,
            sourceOwner,
            ZLinkActorAuthorityState.Ready
        );
        var memberCreated = Assert.IsType<ZLinkObjectCommitResult.Committed>(
            await repository.CommitAsync(memberReservation.Reservation, memberPayload)
        );
        var other = participant with
        {
            Key = member.Key,
            ExpectedStoreVersion = memberCreated.Snapshot.StoreVersion,
            AuthorityPayload = memberPayload,
        };
        var request = AggregateRequest([participant, other], target, targetOwner);
        var sourceFence = new ZLinkAuthorityRelocation.Fence(
            source.Rid.ToHex(),
            source.LifecycleGeneration,
            sourceOwner.OwnerId,
            checked((ulong)sourceOwner.LeaseGeneration)
        );
        var coordinator = new ZLinkAuthorityRelocation.CoordinatorFence(
            sourceFence.NodeRid,
            sourceFence.NodeGeneration,
            sourceFence.OwnerId,
            sourceFence.OwnerLeaseGeneration,
            created.Snapshot.StoreVersion
        );
        ZLinkAuthorityRelocation Relocation(ulong attempt) =>
            new(
                request.AggregateId,
                Pb.RelocationPhase.Prepared,
                sourceFence,
                new(
                    target.Rid.ToHex(),
                    target.LifecycleGeneration,
                    targetOwner.OwnerId,
                    checked((ulong)targetOwner.LeaseGeneration),
                    attempt
                ),
                coordinator,
                Convert.ToHexString(request.InventoryDigest.Span).ToLowerInvariant(),
                1
            );
        var first = request with { Relocation = Relocation(1) };
        var firstPrepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(first)
        );
        Assert.IsType<ZLinkAggregatePrepareResult.AlreadyPrepared>(
            await repository.PrepareAggregateAsync(first)
        );
        var memberBefore = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await repository.ReadAuthorityAsync(member.Key))
            .Snapshot;
        var writes = new List<ZLinkStoreWriteRequest>();
        backing.Inspect = write =>
        {
            writes.Add(write);
            return Task.CompletedTask;
        };
        var second = first with { Relocation = Relocation(2) };
        Assert.IsType<ZLinkAggregatePrepareResult.AlreadyPrepared>(
            await repository.PrepareAggregateAsync(second)
        );
        if (provider)
        {
            var replacement = Assert.Single(writes);
            var changed = Assert.IsType<ZLinkStoreMutation.Put>(
                Assert.Single(replacement.Mutations)
            );
            Assert.Equal(ZLinkProviderLocationRepository.AuthorityMetaKey(create.Key), changed.Key);
            Assert.Contains(
                replacement.Conditions,
                condition =>
                    condition is ZLinkStoreCondition.Version version && version.Key == changed.Key
            );
        }
        var memberAfter = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await repository.ReadAuthorityAsync(member.Key))
            .Snapshot;
        Assert.Equal(memberBefore.StoreVersion, memberAfter.StoreVersion);
        Assert.Equal(memberBefore.Relocation, memberAfter.Relocation);
        var prepared = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await repository.ReadAuthorityAsync(create.Key))
            .Snapshot;
        Assert.Equal(2UL, prepared.Relocation?.Target?.AttemptGeneration);
        Assert.Equal(sourceOwner.OwnerId, prepared.OwnerId);
        Assert.IsType<ZLinkAggregatePrepareResult.AlreadyPrepared>(
            await repository.PrepareAggregateAsync(second)
        );
        Assert.IsType<ZLinkAggregatePrepareResult.Conflict>(
            await repository.PrepareAggregateAsync(first)
        );
        Assert.Equal(
            ZLinkAggregateCommitResult.Stale,
            await repository.CommitAggregateAsync(
                firstPrepared.Fence,
                [],
                default,
                new(create.Key, 1)
            )
        );
        Assert.Equal(
            ZLinkAggregateCommitResult.Stale,
            await repository.CommitAggregateAsync(firstPrepared.Fence)
        );
        Assert.Equal(
            ZLinkAggregateCommitResult.Committed,
            await repository.CommitAggregateAsync(
                firstPrepared.Fence,
                [],
                default,
                new(create.Key, 2)
            )
        );
        var committed = Assert
            .IsType<ZLinkAuthorityReadResult.Found>(await repository.ReadAuthorityAsync(create.Key))
            .Snapshot;
        Assert.Equal(2UL, committed.Relocation?.Target?.AttemptGeneration);
        Assert.Equal(targetOwner.OwnerId, committed.OwnerId);
        Assert.IsType<ZLinkAggregatePrepareResult.AlreadyPrepared>(
            await repository.PrepareAggregateAsync(second)
        );
        Assert.IsType<ZLinkAggregatePrepareResult.Conflict>(
            await repository.PrepareAggregateAsync(
                second with
                {
                    Relocation = Relocation(2) with { ApplicationVersion = 2 },
                }
            )
        );
        Assert.Equal(
            ZLinkAggregateCommitResult.Stale,
            await repository.CommitAggregateAsync(
                firstPrepared.Fence,
                [],
                default,
                new(create.Key, 1)
            )
        );
        Assert.Equal(
            ZLinkAggregateCommitResult.AlreadyCommitted,
            await repository.CommitAggregateAsync(
                firstPrepared.Fence,
                [],
                default,
                new(create.Key, 2)
            )
        );
        var (ready, row) = await repository.NormalizeParticipantAsync(
            create.Key,
            firstPrepared.Fence,
            committed,
            static () => true,
            default
        );
        Assert.True(ready);
        var current = Assert.IsType<ZLinkAuthoritySnapshot>(row);
        Assert.Equal(committed.Relocation, current.Relocation);
        var steady = Assert.IsType<ZLinkAuthorityCompareExchangeResult.Stored>(
            await repository.CompareExchangeAuthorityAsync(
                create.Key,
                current.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    current.Payload,
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                )
                {
                    ClearRelocation = true,
                }
            )
        );
        Assert.Null(steady.Snapshot.Relocation);
        Assert.Equal(
            ZLinkAggregateCommitResult.AlreadyCommitted,
            await repository.CommitAggregateAsync(
                firstPrepared.Fence,
                [],
                default,
                new(create.Key, 2)
            )
        );
    }
}
