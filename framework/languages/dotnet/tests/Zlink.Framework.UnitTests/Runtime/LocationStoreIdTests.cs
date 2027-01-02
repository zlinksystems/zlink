using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Locations;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed class LocationStoreIdTests
{
    private static readonly ZLinkStoreKey StoreIdKey = new("store-id");
    private static readonly TimeSpan LeaseTtl = TimeSpan.FromSeconds(30);
    private readonly ManualTimeProvider _clock = new();

    [Fact]
    public async Task ReadingTheStoreIdNeverCreatesIt()
    {
        var store = NewStore();
        var repository = new ZLinkProviderLocationRepository(store, _clock);

        Assert.Null(await repository.ReadStoreIdAsync(default));
        Assert.Empty(store.Writes);

        var created = await repository.ReadOrCreateStoreIdAsync(default);
        Assert.Equal(created, await repository.ReadStoreIdAsync(default));
        var stored = await ReadAsync(store, StoreIdKey);
        Assert.Equal(created.ToBytes(), stored.Bytes.ToArray());
        Assert.Equal(16, stored.Bytes.Length);
        Assert.Null(stored.ExpiresAt);
    }

    [Fact]
    public async Task HostsThatStartTogetherJoinOneStoreId()
    {
        const int hosts = 8;
        var store = NewStore();
        var everyHostRead = new TaskCompletionSource(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        var arrived = 0;
        store.BeforeWrite = async request =>
        {
            if (!Writes(request, StoreIdKey))
                return;
            if (Interlocked.Increment(ref arrived) == hosts)
                everyHostRead.SetResult();
            await everyHostRead.Task;
        };

        var joined = await Task.WhenAll(
            Enumerable
                .Range(0, hosts)
                .Select(async _ =>
                    await new ZLinkProviderLocationRepository(store, _clock).PrepareStoreAsync(
                        default
                    )
                )
        );

        var stored = ZLinkStoreId.Read((await ReadAsync(store, StoreIdKey)).Bytes.Span);
        Assert.All(
            joined,
            result =>
                Assert.Equal(
                    stored,
                    Assert.IsType<ZLinkStorePreparationResult.Ready>(result).StoreId
                )
        );
    }

    [Fact]
    public async Task ACreatedStoreIdWhoseResponseWasLostIsKept()
    {
        var store = NewStore();
        store.AfterWrite = request =>
            Writes(request, StoreIdKey)
                ? throw new IOException("lost response")
                : Task.CompletedTask;
        var repository = new ZLinkProviderLocationRepository(store, _clock);

        var created = await repository.ReadOrCreateStoreIdAsync(default);

        Assert.Equal(created, await repository.ReadStoreIdAsync(default));
        Assert.Single(store.Writes, request => Writes(request, StoreIdKey));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(15)]
    [InlineData(17)]
    public async Task AStoreIdOfAnotherLengthIsDamage(int length)
    {
        var store = NewStore();
        await PutAsync(store, StoreIdKey, new byte[length]);
        var repository = new ZLinkProviderLocationRepository(store, _clock);

        foreach (
            var use in new Func<Task>[]
            {
                async () => await repository.ReadStoreIdAsync(default),
                async () => await repository.PrepareStoreAsync(default),
                async () => await repository.ClaimOwnerLeaseAsync("owner", LeaseTtl),
            }
        )
            Assert.Equal(
                ZLinkFrameworkErrorKind.DataLost,
                (await Assert.ThrowsAsync<ZLinkFrameworkException>(use)).Kind
            );
        Assert.Equal(length, (await ReadAsync(store, StoreIdKey)).Bytes.Length);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AClaimInAReplacedStoreIsNamedAndWritesNothing(bool anotherHostJoinedFirst)
    {
        var store = NewStore();
        var repository = new ZLinkProviderLocationRepository(store, _clock);
        await repository.PrepareStoreAsync(default);
        await ClaimAsync(repository, "owner");

        store.Replace(_clock);
        if (anotherHostJoinedFirst)
            await new ZLinkProviderLocationRepository(store, _clock).PrepareStoreAsync(default);
        var before = await KeysAsync(store);

        Assert.IsType<ZLinkOwnerLeaseClaimResult.StoreChanged>(
            await repository.ClaimOwnerLeaseAsync("owner", LeaseTtl)
        );
        Assert.Equal(before, await KeysAsync(store));
        Assert.DoesNotContain("owner-lease\0owner", before);
    }

    [Fact]
    public async Task AFormatBatchThatReachesAReplacedStoreIsNamedAndWritesNothing()
    {
        var store = NewStore();
        var repository = new ZLinkProviderLocationRepository(store, _clock);
        await PutAsync(store, StoreIdKey, ZLinkStoreId.Create().ToBytes());
        store.BeforeWrite = _ =>
        {
            store.BeforeWrite = null;
            store.Replace(_clock);
            return Task.CompletedTask;
        };

        Assert.IsType<ZLinkStorePreparationResult.StoreChanged>(
            await repository.PrepareStoreAsync(default)
        );
        Assert.Empty(await KeysAsync(store));

        // The process still remembers the old value, so it neither creates nor accepts another one.
        Assert.IsType<ZLinkStorePreparationResult.StoreChanged>(
            await repository.PrepareStoreAsync(default)
        );
        Assert.Empty(await KeysAsync(store));
        Assert.Equal(
            ZLinkFrameworkErrorKind.Unavailable,
            (
                await Assert.ThrowsAsync<ZLinkFrameworkException>(async () =>
                    await repository.EnsureStoreFormatAsync(default)
                )
            ).Kind
        );
    }

    [Fact]
    public async Task AProcessThatForgotTheStoreJoinsTheNewOne()
    {
        var store = NewStore();
        var repository = new ZLinkProviderLocationRepository(store, _clock);
        var first = Assert.IsType<ZLinkStorePreparationResult.Ready>(
            await repository.PrepareStoreAsync(default)
        );
        store.Replace(_clock);
        await PutAsync(store, new("zlink:v12:generation-floor"), "7"u8.ToArray());

        repository.ForgetStore();
        var second = Assert.IsType<ZLinkStorePreparationResult.Ready>(
            await repository.PrepareStoreAsync(default)
        );

        Assert.NotEqual(first.StoreId, second.StoreId);
        Assert.Equal(1, (await ClaimAsync(repository, "new-owner")).LeaseGeneration);
        Assert.Equal(
            "7"u8.ToArray(),
            (await ReadAsync(store, new("zlink:v12:generation-floor"))).Bytes.ToArray()
        );
    }

    [Fact]
    public async Task AClaimConflictInTheSameStoreIsTriedAgain()
    {
        var store = NewStore();
        var repository = new ZLinkProviderLocationRepository(store, _clock);
        await repository.PrepareStoreAsync(default);
        store.BeforeWrite = async _ =>
        {
            store.BeforeWrite = null;
            await ClaimAsync(new ZLinkProviderLocationRepository(store, _clock), "faster-owner");
        };

        Assert.Equal(2, (await ClaimAsync(repository, "owner")).LeaseGeneration);
    }

    [Fact]
    public async Task OnlyFormatAndClaimBatchesHoldTheStoreId()
    {
        var store = NewStore();
        var repository = new ZLinkProviderLocationRepository(store, _clock);
        var ready = Assert.IsType<ZLinkStorePreparationResult.Ready>(
            await repository.PrepareStoreAsync(default)
        );
        Assert.True(store.Writes.Count > 1);
        Assert.All(store.Writes.Skip(1), HoldsStoreId);

        store.Writes.Clear();
        var token = await ClaimAsync(repository, "owner");
        HoldsStoreId(Assert.Single(store.Writes));

        store.Writes.Clear();
        Assert.IsType<ZLinkOwnerLeaseRenewResult.Renewed>(
            await repository.RenewOwnerLeaseAsync(token, LeaseTtl)
        );
        Assert.Equal(
            ZLinkOwnerLeaseReleaseResult.Released,
            await repository.ReleaseOwnerLeaseAsync(token)
        );
        Assert.Equal(2, store.Writes.Count);
        Assert.DoesNotContain(
            store.Writes.SelectMany(write => write.Conditions),
            condition => condition is ZLinkStoreCondition.Value value && value.Key == StoreIdKey
        );

        void HoldsStoreId(ZLinkStoreWriteRequest request) =>
            Assert.Equal(
                ready.StoreId.ToBytes(),
                Assert
                    .Single(
                        request.Conditions.OfType<ZLinkStoreCondition.Value>(),
                        condition => condition.Key == StoreIdKey
                    )
                    .Expected.ToArray()
            );
    }

    [Fact]
    public async Task AHostWhoseStoreWasReplacedRejoinsWithANewOwnerId()
    {
        var store = NewStore();
        var repository = new ZLinkProviderLocationRepository(store, _clock);
        await using var runtime = new ZLinkLocationRuntime(
            new ZLinkLocationOptions(),
            repository,
            timeProvider: _clock
        );
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var previousOwnerId = runtime.OwnerId;

        store.Replace(_clock);
        Assert.False(await runtime.RenewOwnerLeaseOnceAsync());
        Assert.NotEqual(previousOwnerId, runtime.OwnerId);
        Assert.Empty(await KeysAsync(store));

        // Step 2 (§5.1): automatic rejoin uses the new OwnerId; the old OwnerId never writes.
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync());
        var keys = await KeysAsync(store);
        Assert.DoesNotContain($"owner-lease\0{previousOwnerId}", keys);
        Assert.Contains($"owner-lease\0{runtime.OwnerId}", keys);
        Assert.Contains(StoreIdKey.Value, keys);
    }

    private ReplaceableStore NewStore() =>
        new(ZLinkInMemoryLocationStore.CreateEmptyForTesting(_clock));

    private static bool Writes(ZLinkStoreWriteRequest request, ZLinkStoreKey key) =>
        request.Mutations.OfType<ZLinkStoreMutation.Put>().Any(put => put.Key == key);

    private static async Task<ZLinkLocationOwnerToken> ClaimAsync(
        ZLinkProviderLocationRepository repository,
        string ownerId
    ) =>
        Assert
            .IsType<ZLinkOwnerLeaseClaimResult.Claimed>(
                await repository.ClaimOwnerLeaseAsync(ownerId, LeaseTtl)
            )
            .Token;

    private static async Task PutAsync(ReplaceableStore store, ZLinkStoreKey key, byte[] value) =>
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.Inner.WriteAsync(new([], [new ZLinkStoreMutation.Put(key, value, null)]))
        );

    private static async Task<ZLinkStoreValue> ReadAsync(
        ReplaceableStore store,
        ZLinkStoreKey key
    ) => Assert.IsType<ZLinkStoreReadResult.Found>(await store.Inner.ReadAsync(key)).Value;

    private static async Task<string[]> KeysAsync(ReplaceableStore store) =>
        Assert
            .IsType<ZLinkStoreScanResult.Page>(
                await store.Inner.ScanAsync(new ZLinkStoreScanRequest("", null, 1000))
            )
            .Value.Items.Select(item => item.Key.Value)
            .ToArray();

    private sealed class ReplaceableStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        internal IZLinkLocationStore Inner { get; private set; } = inner;

        internal List<ZLinkStoreWriteRequest> Writes { get; } = [];

        internal Func<ZLinkStoreWriteRequest, Task>? BeforeWrite { get; set; }

        internal Func<ZLinkStoreWriteRequest, Task>? AfterWrite { get; set; }

        internal void Replace(TimeProvider clock) =>
            Inner = ZLinkInMemoryLocationStore.CreateEmptyForTesting(clock);

        public ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        ) => Inner.ReadAsync(key, cancellationToken);

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            lock (Writes)
                Writes.Add(request);
            if (BeforeWrite is { } before)
                await before(request);
            var result = await Inner.WriteAsync(request, cancellationToken);
            if (AfterWrite is { } after)
                await after(request);
            return result;
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => Inner.ScanAsync(request, cancellationToken);
    }
}
