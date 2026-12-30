using System.Text.Json;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Locations.Etcd;
using Zlink.Framework.Locations.Postgresql;
using Zlink.Framework.Locations.Redis.Tests;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Tests;
using Zlink.Framework.UnitTests;

namespace Zlink.Framework.ContractTests.Locations;

public sealed class AuthorityIsolationContracts
{
    [Fact]
    public Task InMemory()
    {
        var time = new ControllableTimeProvider();
        return VerifyAsync(new ZLinkInMemoryProviderLocationStore(time), time);
    }

    [SkippableFact]
    public async Task Redis()
    {
        var fixture = new RedisTestFixture();
        await fixture.InitializeAsync();
        Skip.IfNot(fixture.RedisAvailable, fixture.SkipReason);
        try
        {
            await using var store = fixture.CreateStore();
            await VerifyAsync(store);
        }
        finally
        {
            await fixture.DisposeAsync();
        }
    }

    [SkippableFact]
    public async Task Postgresql()
    {
        var skip = PostgresqlTestDatabase.SkipReason;
        Skip.If(skip is not null, skip ?? string.Empty);
        await using var database = await PostgresqlTestDatabase.CreateAsync();
        await using var admin = database.StartClockProcess();
        await using var store = new ZLinkPostgresqlLocationStore(database.Options());
        await VerifyAsync(store);
    }

    [SkippableFact]
    public Task Etcd() =>
        EtcdTestNamespace.RunAsync(
            async (ns, endpoints, _) =>
            {
                await using var store = new ZLinkEtcdLocationStore(options =>
                {
                    options.Namespace = ns;
                    foreach (var endpoint in endpoints)
                        options.Endpoints.Add(endpoint);
                });
                await VerifyAsync(store);
            }
        );

    private static async Task VerifyAsync(
        IZLinkLocationStore store,
        ControllableTimeProvider? time = null
    )
    {
        var options = new ZLinkLocationOptions
        {
            OwnerLeaseRenewInterval = TimeSpan.FromMilliseconds(500),
            OwnerLeaseTtl = TimeSpan.FromSeconds(3),
            OwnerLeaseFencingMargin = TimeSpan.FromMilliseconds(200),
        };
        var repository = new ZLinkProviderLocationRepository(
            store,
            time,
            ownerLeaseReleaseWait: TimeSpan.FromMilliseconds(600)
        );
        await using var runtime = new ZLinkLocationRuntime(options, repository, time);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(12));
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync(deadline.Token));
        await AwaitCleanupAsync();
        var key = ZLinkAuthorityKeyCodec.EncodeActor("lost");
        var raw = ZLinkProviderLocationRepository.AuthorityMetaKey(key);
        var marker = new ZLinkStoreKey("authority-isolation\0actor\0lost");
        var broken = Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [new ZLinkStoreCondition.Missing(raw)],
                    [new ZLinkStoreMutation.Put(raw, "{"u8.ToArray(), null)]
                )
            )
        );
        var failure = await Assert.ThrowsAsync<ZLinkFrameworkException>(() =>
            repository.ReadTypedAuthorityAsync(key).AsTask()
        );
        Assert.Equal(ZLinkFrameworkErrorKind.DataLost, failure.Kind);
        Assert.Equal(broken.PutVersions[raw], (await ReadAsync(raw)).Version);
        using var record = JsonDocument.Parse((await ReadAsync(marker)).Bytes);
        var generation = record.RootElement.GetProperty("isolationGeneration").GetString();
        Assert.Equal(
            broken.PutVersions[raw].Value,
            record.RootElement.GetProperty("brokenRawVersion").GetString()
        );
        // Exercise the lease boundary without a wall-clock delay.
        time?.Advance(options.OwnerLeaseTtl);
        Assert.True(await runtime.RenewOwnerLeaseOnceAsync(deadline.Token));
        var owner = runtime.OwnerToken;
        await AwaitCleanupAsync();
        var ack = new ZLinkStoreKey(
            $"authority-isolation-ack\0actor\0lost\0{generation}\0{owner.OwnerId}\0{owner.LeaseGeneration}"
        );
        using var confirmation = JsonDocument.Parse((await ReadAsync(ack)).Bytes);
        Assert.Equal(
            broken.PutVersions[raw].Value,
            confirmation.RootElement.GetProperty("brokenRawVersion").GetString()
        );

        while (await store.ReadAsync(marker, deadline.Token) is ZLinkStoreReadResult.Found)
        {
            if (time is null)
                await Task.Delay(options.OwnerLeaseRenewInterval, deadline.Token);
            else
                time.Advance(options.OwnerLeaseRenewInterval);
            Assert.True(await runtime.RenewOwnerLeaseOnceAsync(deadline.Token));
            await AwaitCleanupAsync();
        }
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(raw));
        Assert.IsType<ZLinkStoreReadResult.Missing>(await store.ReadAsync(ack));
        Assert.IsType<ZLinkAuthorityReadResult.Missing>(
            await repository.ReadTypedAuthorityAsync(key)
        );

        async Task AwaitCleanupAsync()
        {
            if (repository.IsolationCleanupTask is { } cleanup)
                await cleanup.WaitAsync(deadline.Token);
        }

        async Task<ZLinkStoreValue> ReadAsync(ZLinkStoreKey storeKey) =>
            Assert.IsType<ZLinkStoreReadResult.Found>(await store.ReadAsync(storeKey)).Value;
    }
}
