using Xunit;
using Zlink.Framework.Locations.Postgresql;
using Zlink.Framework.Tests;

namespace Zlink.Framework.Locations.Postgresql.Tests;

[Collection("postgresql")]
public sealed class PostgresqlProviderSpiContractTests
{
    private static ZLinkPostgresqlLocationOptions Options() => new()
    {
        ConnectionString = Environment.GetEnvironmentVariable("ZLINK_POSTGRESQL_CONNECTION_STRING")!,
        Namespace = "p6841i-test",
        OperationTimeout = TimeSpan.FromSeconds(20)
    };

    [Fact]
    public async Task LocationSpi()
    {
        await using var store = new ZLinkPostgresqlLocationStore(Options());
        await ProviderSpiContract.LocationAsync(store);
    }

    [Fact]
    public async Task RelocationSpi()
    {
        await using var store = new ZLinkPostgresqlRelocationStore(Options());
        await ProviderSpiContract.RelocationAsync(store);
    }
}
