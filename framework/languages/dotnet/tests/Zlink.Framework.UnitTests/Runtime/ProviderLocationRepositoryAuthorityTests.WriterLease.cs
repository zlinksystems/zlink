using System.Collections.Concurrent;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

/// <summary>
/// Location runtime §6.1: a batch that creates a record holds the lease of the writing host.
/// </summary>
public sealed partial class ProviderLocationRepositoryAuthorityTests
{
    [Fact]
    public async Task AReservationOnAnotherHostRequiresTheLeasesOfBoth()
    {
        var fixture = await WriterLeaseFixture.CreateAsync();
        var requester = await ClaimAsync(fixture.Requester, "requester");

        Assert.IsType<ZLinkObjectReserveResult.Reserved>(await fixture.ReserveAsync());

        var batch = fixture.Batches[^1];
        Assert.Equal(1, LeaseConditions(batch, requester));
        Assert.Equal(1, LeaseConditions(batch, fixture.TargetOwner));
    }

    [Fact]
    public async Task AReservationOnThisHostRequiresItsLeaseOnce()
    {
        var fixture = await WriterLeaseFixture.CreateAsync();

        Assert.IsType<ZLinkObjectReserveResult.Reserved>(
            await fixture.ReserveAsync(fixture.Target)
        );

        Assert.Equal(1, LeaseConditions(fixture.Batches[^1], fixture.TargetOwner));
    }

    [Fact]
    public async Task AHostWithoutALeaseReservesNothing()
    {
        var fixture = await WriterLeaseFixture.CreateAsync();
        await fixture.AssertReservesNothingAsync();
        Assert.Empty(fixture.Batches);
    }

    [Fact]
    public async Task ALeaseThatEndsBeforeTheBatchRefusesTheReservation()
    {
        var fixture = await WriterLeaseFixture.CreateAsync();
        var requester = await ClaimAsync(fixture.Requester, "requester");
        fixture.BeforeNextWrite = async () =>
            Assert.Equal(
                ZLinkOwnerLeaseReleaseResult.Released,
                await fixture.Target.ReleaseOwnerLeaseAsync(requester)
            );
        await fixture.AssertReservesNothingAsync();
        // The refused batch is not sent again without the lease.
        Assert.Single(fixture.Batches, batch => LeaseConditions(batch, requester) == 1);
    }

    [Fact]
    public async Task AConfirmedClaimIsTheLeaseOfTheWriter()
    {
        var fixture = await WriterLeaseFixture.CreateAsync();
        var requester = await ClaimAsync(fixture.Target, "requester");
        Assert.IsType<ZLinkOwnerLeaseRenewResult.Renewed>(
            await fixture.Requester.RenewOwnerLeaseAsync(requester, TimeSpan.FromMinutes(1))
        );

        Assert.IsType<ZLinkObjectReserveResult.Reserved>(await fixture.ReserveAsync());

        Assert.Equal(1, LeaseConditions(fixture.Batches[^1], requester));
    }

    /// <summary>Every new record of a prepared aggregate carries the condition.</summary>
    [Theory]
    [InlineData(1)]
    [InlineData(600)]
    public async Task EveryNewAggregateRecordRequiresTheLeaseOfTheWriter(int participants)
    {
        var (store, seed, request) = await SeedInventoryFixtureAsync(participants);
        var observed = new InspectAuthorityBatchLocationStore(store);
        var writer = new ZLinkProviderLocationRepository(observed);
        var owner = await ClaimAsync(writer, "aggregate-writer", TimeSpan.FromMinutes(15));
        // Inventory batches are written at the same time.
        var created = new ConcurrentQueue<ZLinkStoreWriteRequest>();
        observed.Inspect = batch =>
        {
            created.Enqueue(batch);
            return Task.CompletedTask;
        };

        Assert.IsType<ZLinkAggregatePrepareResult.Prepared>(
            await writer.PrepareAggregateAsync(request)
        );

        var withoutReadRecord = created
            .Where(batch => !batch.Conditions.OfType<ZLinkStoreCondition.Version>().Any())
            .ToArray();
        // Two or more inventory batches, the inventory root and the staging record.
        Assert.True(withoutReadRecord.Length >= 3);
        Assert.All(withoutReadRecord, batch => Assert.Equal(1, LeaseConditions(batch, owner)));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public async Task AnAggregateWriterThatLostItsLeaseCreatesNoFurtherRecord(int batchesBefore)
    {
        var (store, seed, request) = await SeedInventoryFixtureAsync(1);
        var observed = new InspectAuthorityBatchLocationStore(store);
        var writer = new ZLinkProviderLocationRepository(observed);
        var owner = await ClaimAsync(writer, "aggregate-writer", TimeSpan.FromMinutes(15));
        var fence = new ZLinkAggregateFence(request.AggregateId, request.AggregateGeneration);
        var sent = 0;
        observed.Inspect = async _ =>
        {
            if (sent++ == batchesBefore)
                await seed.ReleaseOwnerLeaseAsync(owner);
        };

        var refused = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
            await writer.PrepareAggregateAsync(request)
        );

        Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, refused.Kind);
        Assert.Equal(batchesBefore + 1, sent);
        Assert.IsType<ZLinkStoreReadResult.Missing>(
            await store.ReadAsync(new(AggregatePrefix(fence)))
        );
    }

    private static int LeaseConditions(
        ZLinkStoreWriteRequest batch,
        ZLinkLocationOwnerToken owner
    ) =>
        batch
            .Conditions.OfType<ZLinkStoreCondition.Value>()
            .Count(condition =>
                condition.Key == ZLinkProviderLocationRepository.OwnerKey(owner.OwnerId)
                && condition.Expected.Span.SequenceEqual(
                    ZLinkProviderLocationRepository.EncodeOwnerLeaseRecordForGoldenTest(
                        owner.OwnerId,
                        owner.LeaseGeneration
                    )
                )
            );

    /// <summary>Two hosts on one Store, one of which publishes a placement target.</summary>
    private sealed class WriterLeaseFixture
    {
        private readonly ZLinkInMemoryProviderLocationStore _store = new();
        private ZLinkObjectReservationRequest? _request;

        private WriterLeaseFixture()
        {
            Target = new(_store);
            var observed = new InspectAuthorityBatchLocationStore(_store)
            {
                Inspect = async batch =>
                {
                    // Only the batches that create an authority are under test.
                    if (
                        !batch
                            .Conditions.OfType<ZLinkStoreCondition.Missing>()
                            .Any(condition => condition.Key == AuthorityKey)
                    )
                        return;
                    Batches.Add(batch);
                    if (BeforeNextWrite is { } before)
                    {
                        BeforeNextWrite = null;
                        await before();
                    }
                },
            };
            Requester = new(observed);
            ObservedTarget = new(observed);
        }

        private ZLinkStoreKey AuthorityKey =>
            ZLinkProviderLocationRepository.AuthorityMetaKey(_request!.Key);

        private ZLinkProviderLocationRepository ObservedTarget { get; }
        internal ZLinkProviderLocationRepository Requester { get; }
        internal ZLinkProviderLocationRepository Target { get; }
        internal ZLinkLocationOwnerToken TargetOwner { get; private set; }
        internal List<ZLinkStoreWriteRequest> Batches { get; } = [];
        internal Func<Task>? BeforeNextWrite { get; set; }

        internal static async Task<WriterLeaseFixture> CreateAsync()
        {
            var fixture = new WriterLeaseFixture();
            fixture.TargetOwner = await ClaimAsync(fixture.Target, "target");
            var descriptor = Descriptor("target-node", fixture.TargetOwner);
            await PublishAsync(fixture.Target, descriptor, ZLinkLocationWriteIntent.NewClaim);
            fixture._request = Reservation("actor", descriptor, fixture.TargetOwner);
            return fixture;
        }

        internal async Task<ZLinkObjectReserveResult> ReserveAsync(
            ZLinkProviderLocationRepository? host = null
        )
        {
            if (host == Target)
            {
                host = ObservedTarget;
                Assert.IsType<ZLinkOwnerLeaseRenewResult.Renewed>(
                    await host.RenewOwnerLeaseAsync(TargetOwner, TimeSpan.FromMinutes(1))
                );
            }
            return await (host ?? Requester).ReserveAsync(_request!);
        }

        internal async Task AssertReservesNothingAsync()
        {
            var refused = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await ReserveAsync()
            );
            Assert.Equal(ZLinkFrameworkErrorKind.Unavailable, refused.Kind);
            Assert.IsType<ZLinkStoreReadResult.Missing>(await _store.ReadAsync(AuthorityKey));
        }
    }
}
