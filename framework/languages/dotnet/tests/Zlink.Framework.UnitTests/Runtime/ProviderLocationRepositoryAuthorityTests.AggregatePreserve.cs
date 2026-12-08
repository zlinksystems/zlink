using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed partial class ProviderLocationRepositoryAuthorityTests
{
    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    [InlineData(true, true)]
    public async Task Aggregate_commit_requires_preserved_payload_to_match_target(
        bool provider,
        bool matchesTarget
    )
    {
        IZLinkLocationRepository repository = provider
            ? new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore())
            : new ZLinkInMemoryLocationStore();
        const string actorId = "preserved-actor";
        var owner = await ClaimAsync(repository, "preserved-owner");
        var target = Descriptor("preserved-target", owner);
        _ = await repository.UpdateMeshNodeAsync(target, ZLinkLocationWriteIntent.NewClaim);
        var creation = Reservation(actorId, target, owner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(creation)
        );
        var sourcePayload = ActorPayload(actorId, target, owner, ZLinkActorAuthorityState.Ready);
        var initial = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reserved.Reservation, sourcePayload)
            )
            .Snapshot;
        var participantPayload = matchesTarget
            ? sourcePayload
            : ActorPayload(
                actorId,
                target with
                {
                    LifecycleGeneration = target.LifecycleGeneration + 1,
                },
                owner,
                ZLinkActorAuthorityState.Ready
            );
        var request = AggregateRequest(
            [
                new ZLinkAggregateParticipant(
                    creation.Key,
                    initial.StoreVersion,
                    ZLinkAuthorityGenerationTransition.Preserve,
                    participantPayload,
                    ReadOnlyMemory<byte>.Empty
                ),
            ],
            target,
            owner
        ) with
        {
            Capacity = new ZLinkCapacityVector(0, 0, null),
        };
        var prepared = Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await repository.PrepareAggregateAsync(request)
        );

        if (matchesTarget)
        {
            Assert.Equal(
                ZLinkAggregateCommitResult.Committed,
                await repository.CommitAggregateAsync(prepared.Fence)
            );
            var committed = await ReadAuthorityAsync();
            Assert.Equal(sourcePayload, committed.Payload.ToArray());
            Assert.Equal(initial.AuthorityOwnerGeneration, committed.AuthorityOwnerGeneration);
            return;
        }

        var beforeCommit = await ReadAuthorityAsync();
        await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(() =>
            repository.CommitAggregateAsync(prepared.Fence).AsTask()
        );
        var afterCommit = await ReadAuthorityAsync();
        Assert.Equal(beforeCommit.StoreVersion, afterCommit.StoreVersion);
        Assert.Equal(beforeCommit.Payload.ToArray(), afterCommit.Payload.ToArray());
        Assert.Equal(beforeCommit.Allocation, afterCommit.Allocation);
        Assert.Equal(beforeCommit.AuthorityOwnerGeneration, afterCommit.AuthorityOwnerGeneration);
        Assert.Equal(beforeCommit.OwnerId, afterCommit.OwnerId);
        Assert.Equal(beforeCommit.OwnerLeaseGeneration, afterCommit.OwnerLeaseGeneration);
        Assert.Equal(
            ZLinkAggregateAbortResult.Aborted,
            await repository.AbortAggregateAsync(prepared.Fence)
        );

        async Task<ZLinkAuthoritySnapshot> ReadAuthorityAsync() =>
            Assert
                .IsType<ZLinkAuthorityReadResult.Found>(
                    await repository.ReadAuthorityAsync(creation.Key)
                )
                .Snapshot;
    }
}
