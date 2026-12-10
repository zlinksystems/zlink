using Zlink.Framework.Tests;

namespace Zlink.Framework.Locations.Redis.Tests;

[Collection(RedisTestCollection.Name)]
public sealed class RedisLocationStoreCounterTests(RedisTestFixture fixture)
{
    [SkippableTheory]
    [InlineData("counter.atomicity")]
    public Task CounterSpi(string id) =>
        new RedisProviderSpiContractTests(fixture).RunLocation(
            id,
            test => LocationStoreCounterContract.VerifyAtomicityAsync(test.Store)
        );

    [SkippableFact]
    public async Task ConcurrentBatchesUpdateTheSameCounterWithoutConflicts()
    {
        Skip.IfNot(fixture.RedisAvailable, fixture.SkipReason);
        await using var store = fixture.CreateStore();
        await LocationStoreCounterContract.VerifyConcurrentBatchesAsync(store);
    }
}
