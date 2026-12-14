using Zlink.Framework.Tests;

namespace Zlink.Framework.Locations.Redis.Tests;

[Collection(RedisTestCollection.Name)]
public sealed class RedisProviderSpiContractTests(RedisTestFixture fixture)
{
    [SkippableFact]
    public async Task LocationSpi()
    {
        Skip.IfNot(fixture.RedisAvailable, fixture.SkipReason);
        await using var store = fixture.CreateStore();
        await ProviderSpiContract.LocationAsync(store);
    }

    [SkippableFact]
    public async Task RelocationSpi()
    {
        Skip.IfNot(fixture.RedisAvailable, fixture.SkipReason);
        await using var store = fixture.CreateRelocationStore();
        await ProviderSpiContract.RelocationAsync(store);
    }
}
