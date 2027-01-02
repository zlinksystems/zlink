using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

/// <summary>Location runtime §3.5: when the record of an isolated authority is deleted.</summary>
public sealed partial class ProviderLocationRepositoryAuthorityTests
{
    private static readonly TimeSpan ShortReleaseWait = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AnIsolatedRecordWaitsForTheStoreTimeAndTheMonotonicClock(bool storeTimeFirst)
    {
        await using var isolated = await IsolatedRecord.CreateAsync();
        await isolated.RenewAfterAsync(TimeSpan.FromSeconds(5));

        // The first renewal scanned the leases. One clock alone passes the wait.
        if (storeTimeFirst)
            isolated.Time.AdjustUtc(ShortReleaseWait);
        else
            isolated.Time.AdvanceMonotonic(ShortReleaseWait);
        await isolated.RenewAsync();
        Assert.True(await isolated.ExistsAsync());

        if (storeTimeFirst)
            isolated.Time.AdvanceMonotonic(ShortReleaseWait);
        else
            isolated.Time.AdjustUtc(ShortReleaseWait);
        await isolated.RenewAsync();
        Assert.False(await isolated.ExistsAsync());
    }

    [Fact]
    public async Task ALeaseThatAppearsWithoutConfirmingKeepsTheIsolatedRecord()
    {
        await using var isolated = await IsolatedRecord.CreateAsync();
        await isolated.RenewAfterAsync(TimeSpan.FromSeconds(5));
        // The first scan did not see it, so only the last scan can.
        await isolated.PutLeaseAsync("silent", TimeSpan.FromSeconds(20));

        await isolated.RenewAfterAsync(ShortReleaseWait);
        Assert.True(await isolated.ExistsAsync());

        // The scan at 15 sees the unconfirmed lease expiring at 25, so it waits until 35.
        await isolated.RenewAfterAsync(TimeSpan.FromSeconds(20) - TimeSpan.FromTicks(1));
        Assert.True(await isolated.ExistsAsync());
        await isolated.RenewAfterAsync(TimeSpan.FromTicks(1));
        Assert.False(await isolated.ExistsAsync());
    }

    [Fact]
    public async Task ARenewedUnconfirmedLeaseKeepsTheIsolatedRecord()
    {
        await using var isolated = await IsolatedRecord.CreateAsync();
        await isolated.PutLeaseAsync("silent", TimeSpan.FromSeconds(10));
        await isolated.RenewAfterAsync(TimeSpan.FromSeconds(5));
        // The scan at 5 saw the expiry at 10, so the record waits until 20.
        await isolated.PutLeaseAsync("silent", TimeSpan.FromSeconds(30));
        await isolated.RenewAfterAsync(TimeSpan.FromSeconds(15));
        Assert.True(await isolated.ExistsAsync());

        // The scan at 20 sees the renewed lease expiring at 35, so it waits until 45.
        await isolated.RenewAfterAsync(TimeSpan.FromSeconds(25) - TimeSpan.FromTicks(1));
        Assert.True(await isolated.ExistsAsync());
        await isolated.RenewAfterAsync(TimeSpan.FromTicks(1));
        Assert.False(await isolated.ExistsAsync());
    }

    [Fact]
    public async Task ForgettingTheStoreMeasuresTheReleaseOfAnIsolatedRecordAgain()
    {
        await using var isolated = await IsolatedRecord.CreateAsync();
        await isolated.RenewAfterAsync(TimeSpan.FromSeconds(5));
        isolated.Repository.ForgetStore();

        await isolated.RenewAfterAsync(ShortReleaseWait);
        Assert.True(await isolated.ExistsAsync());
        await isolated.RenewAfterAsync(ShortReleaseWait);
        Assert.False(await isolated.ExistsAsync());
    }

    /// <summary>One broken authority record and one host that confirmed its isolation.</summary>
    private sealed class IsolatedRecord : IAsyncDisposable
    {
        private static readonly ZLinkAuthorityKey Authority = ZLinkAuthorityKeyCodec.EncodeActor(
            "broken"
        );
        private static readonly ZLinkStoreKey Raw =
            ZLinkProviderLocationRepository.AuthorityMetaKey(Authority);

        private readonly ZLinkInMemoryLocationStore _store;
        private readonly ZLinkLocationRuntime _runtime;

        private IsolatedRecord()
        {
            _store = new(new StoreWallClockTimeProvider(Time));
            Repository = new(_store, Time, ShortReleaseWait);
            // The lease outlives a wall clock that jumps by the release wait.
            _runtime = new(
                new ZLinkLocationOptions { OwnerLeaseTtl = TimeSpan.FromMinutes(10) },
                Repository,
                Time
            );
        }

        internal ControllableTimeProvider Time { get; } = new();
        internal ZLinkProviderLocationRepository Repository { get; }

        internal static async Task<IsolatedRecord> CreateAsync()
        {
            var isolated = new IsolatedRecord();
            Assert.True(await isolated._runtime.RenewOwnerLeaseOnceAsync());
            await isolated._store.WriteAsync(
                new([], [new ZLinkStoreMutation.Put(Raw, "{"u8.ToArray(), null)])
            );
            var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                await isolated.Repository.ReadTypedAuthorityAsync(Authority)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);
            return isolated;
        }

        internal Task RenewAfterAsync(TimeSpan elapsed)
        {
            Time.Advance(elapsed);
            return RenewAsync();
        }

        internal async Task RenewAsync()
        {
            Assert.True(await _runtime.RenewOwnerLeaseOnceAsync());
            await AwaitIsolationCleanupAsync(Repository);
        }

        /// <summary>The lease of a host that confirms nothing.</summary>
        internal async Task PutLeaseAsync(string owner, TimeSpan retention) =>
            Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await _store.WriteAsync(
                    new(
                        [],
                        [
                            new ZLinkStoreMutation.Put(
                                ZLinkProviderLocationRepository.OwnerKey(owner),
                                ZLinkProviderLocationRepository.EncodeOwnerLeaseRecordForGoldenTest(
                                    owner,
                                    100
                                ),
                                retention
                            ),
                        ]
                    )
                )
            );

        internal async Task<bool> ExistsAsync() =>
            await _store.ReadAsync(Raw) is ZLinkStoreReadResult.Found;

        public ValueTask DisposeAsync() => _runtime.DisposeAsync();
    }
}
