using System.Text.Json.Nodes;
using Zlink.Framework.Internal;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed partial class ProviderLocationRepositoryAuthorityTests
{
    private const string V11AggregatePrefix = "zlink:v11:aggregate:";

    [Fact]
    public async Task ReclaimsAbandonedAggregateOnFirstUse()
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var abandoned = await SeedRuntimeStagingAggregateAsync(inner);
        var fence = new ZLinkAggregateFence(abandoned.AggregateId, abandoned.AggregateGeneration);
        var repository = new ZLinkProviderLocationRepository(inner);
        Assert.Equal(
            ZLinkOwnerLeaseReleaseResult.Released,
            await repository.ReleaseOwnerLeaseAsync(abandoned.TargetOwner)
        );
        Assert.IsType<ZLinkAggregatePrepareResult.Conflict>(
            await repository.PrepareAggregateAsync(abandoned with { AggregateId = Guid.NewGuid() })
        );
        var row = Assert.IsType<ZLinkStoreReadResult.Found>(
            await inner.ReadAsync(new(AggregatePrefix(fence)))
        );
        Assert.Equal("aborted", JsonNode.Parse(row.Value.Bytes.Span)!["state"]!.GetValue<string>());
        Assert.IsType<ZLinkStoreReadResult.Missing>(
            await inner.ReadAsync(new(InventoryPrefix(AggregatePrefix(fence)) + "root"))
        );
        Assert.DoesNotContain(
            await ScanKeysAsync(inner, AggregatePrefix(fence)),
            static key => key.Contains(":participant:", StringComparison.Ordinal)
        );
        Assert.Equal(
            ZLinkAggregateCommitResult.Stale,
            await repository.CommitAggregateAsync(fence)
        );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AggregatePrepareRestartsAfterInterruptedPublication(bool interruptAtClaim)
    {
        var clock = new ManualTimeProvider();
        var inner = new ZLinkInMemoryProviderLocationStore(clock);
        var provider = new ApplyThenThrowLocationStore(inner);
        var repository = new ZLinkProviderLocationRepository(provider, clock);
        var abandoned = await CreateRuntimeAggregateRequestAsync(
            repository,
            TimeSpan.FromSeconds(30)
        );
        var key = AggregatePrefix(new(abandoned.AggregateId, abandoned.AggregateGeneration));
        var nextOwner = await ClaimAsync(repository, "next-owner");
        var nextDescriptor = Descriptor("next", nextOwner);
        _ = await repository.UpdateMeshNodeAsync(nextDescriptor, ZLinkLocationWriteIntent.NewClaim);

        provider.ThrowAfterNextWrite = true;
        provider.BlockWritesAfterThrownResponse = true;
        provider.WriteToInterrupt = write =>
            write
                .Mutations.OfType<ZLinkStoreMutation.Put>()
                .Any(put =>
                    interruptAtClaim
                        ? put.Key.Value == key
                        : put.Key.Value.StartsWith(
                            InventoryPrefix(key) + "page:",
                            StringComparison.Ordinal
                        )
                );

        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.PrepareAggregateAsync(abandoned)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.True(provider.BlockWrites);
        clock.Advance(TimeSpan.FromMinutes(1));
        var restarted = await StartedRepositoryAsync(inner, clock);
        var next = AggregateRequest(abandoned.Participants, nextDescriptor, nextOwner);
        Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await restarted.PrepareAggregateAsync(next)
        );

        if (interruptAtClaim)
        {
            var record = Assert.IsType<ZLinkStoreReadResult.Found>(await inner.ReadAsync(new(key)));
            Assert.Equal(
                "aborted",
                JsonNode.Parse(record.Value.Bytes.Span)!["state"]!.GetValue<string>()
            );
            Assert.Equal([key], await ScanKeysAsync(inner, key));
        }
        else
        {
            Assert.IsType<ZLinkStoreReadResult.Missing>(await inner.ReadAsync(new(key)));
            Assert.NotEmpty(await ScanKeysAsync(inner, key));
            Assert.IsType<ZLinkStoreReadResult.Missing>(
                await inner.ReadAsync(new(InventoryPrefix(key) + "root"))
            );
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AggregatePrepareConflictsWithDifferentRequestForSameFence(bool raceClaim)
    {
        var inner = new ZLinkInMemoryProviderLocationStore();
        var provider = new ApplyThenThrowLocationStore(inner);
        var repository = new ZLinkProviderLocationRepository(provider);
        var competitor = await StartedRepositoryAsync(inner);
        var request = await CreateRuntimeAggregateRequestAsync(repository);
        var key = AggregatePrefix(new(request.AggregateId, request.AggregateGeneration));
        var changed = request with
        {
            Participants =
            [
                request.Participants[0] with
                {
                    MembershipMutation = new byte[] { 0x94 },
                },
            ],
        };
        if (!raceClaim)
        {
            Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
                await repository.PrepareAggregateAsync(request)
            );
            Assert.IsType<ZLinkAggregatePrepareResult.Conflict>(
                await competitor.PrepareAggregateAsync(changed)
            );
            return;
        }

        var claiming = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        provider.BeforeWrite = async write =>
        {
            if (
                !write
                    .Conditions.OfType<ZLinkStoreCondition.Missing>()
                    .Any(condition => condition.Key.Value == key)
            )
                return;
            claiming.SetResult();
            await resume.Task.WaitAsync(deadline.Token);
        };

        var pending = repository.PrepareAggregateAsync(request, deadline.Token).AsTask();
        ZLinkAggregatePrepareResult raced;
        try
        {
            await claiming.Task.WaitAsync(deadline.Token);
            raced = await competitor.PrepareAggregateAsync(changed, deadline.Token);
        }
        finally
        {
            resume.SetResult();
            await pending;
        }
        Assert.IsType<ZLinkAggregatePrepareResult.Conflict>(raced);
        Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(await pending);
        Assert.IsType<ZLinkAggregatePrepareResult.AlreadyPrepared>(
            await repository.PrepareAggregateAsync(request)
        );
    }

    private static async Task<ZLinkAggregatePrepareRequest> SeedRuntimeStagingAggregateAsync(
        IZLinkLocationStore inner
    )
    {
        var provider = new ApplyThenThrowLocationStore(inner);
        var repository = new ZLinkProviderLocationRepository(provider);
        var abandoned = (await CreateRuntimeAggregateRequestAsync(repository)) with
        {
            AggregateId = Guid.Parse("00000000-0000-4000-8000-000000000001"),
        };
        provider.ThrowAfterNextWrite = true;
        // Interrupt before the first authority marker can be installed.
        provider.SkipWritesBeforeThrow = 4;
        provider.BlockWritesAfterThrownResponse = true;
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await repository.PrepareAggregateAsync(abandoned)
        );
        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, failure.Kind);
        Assert.IsType<IOException>(failure.InnerException);
        provider.BlockWrites = false;
        return abandoned;
    }

    private static async Task<ZLinkAggregatePrepareRequest> CreateRuntimeAggregateRequestAsync(
        ZLinkProviderLocationRepository repository,
        TimeSpan? targetLease = null
    )
    {
        var sourceOwner = await ClaimAsync(repository, "source-owner");
        var targetOwner = await ClaimAsync(repository, "target-owner", targetLease);
        var sourceDescriptor = Descriptor("source", sourceOwner);
        var targetDescriptor = Descriptor("target", targetOwner);
        _ = await repository.UpdateMeshNodeAsync(
            sourceDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        _ = await repository.UpdateMeshNodeAsync(
            targetDescriptor,
            ZLinkLocationWriteIntent.NewClaim
        );
        var create = Reservation("actor:staging-recovery", sourceDescriptor, sourceOwner);
        var reserved = Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await repository.ReserveAsync(create)
        );
        var created = Assert
            .IsType<ZLinkObjectCommitResult.Committed>(
                await repository.CommitAsync(reserved.Reservation, new byte[] { 0x91 })
            )
            .Snapshot;
        var participant = new ZLinkAggregateParticipant(
            create.Key,
            created.StoreVersion,
            ZLinkAuthorityGenerationTransition.NewOwner,
            new byte[] { 0x92 },
            new byte[] { 0x93 }
        );
        return AggregateRequest([participant], targetDescriptor, targetOwner);
    }
}
