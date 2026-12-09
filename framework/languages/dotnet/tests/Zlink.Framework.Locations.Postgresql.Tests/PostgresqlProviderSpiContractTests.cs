using Xunit;
using Zlink.Framework.LocationProvider;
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

    // .NET provider failure is any exception other than ArgumentException and
    // OperationCanceledException (interfaces/08-authority-relocation.ko.md:251). A host that
    // cannot be resolved surfaces as SocketException; a refused port surfaces as
    // NpgsqlException wrapping it. Both must end the operation once as a provider failure.
    [Theory]
    [InlineData("zlink-provider-unreachable.invalid", null)]
    [InlineData("127.0.0.1", 0)]
    public async Task UnreachableDatabaseIsOneProviderFailure(string host, int? port)
    {
        var options = Options();
        var builder = new Npgsql.NpgsqlConnectionStringBuilder(options.ConnectionString)
        {
            Host = host,
            Timeout = 2,
        };
        if (port is not null)
        {
            // A port that was just released refuses the connection.
            var listener = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0);
            listener.Start();
            builder.Port = ((System.Net.IPEndPoint)listener.LocalEndpoint).Port;
            listener.Stop();
        }
        options.ConnectionString = builder.ConnectionString;
        await using var store = new ZLinkPostgresqlLocationStore(options);
        var failure = await Record.ExceptionAsync(
            () => store.ReadAsync(new ZLinkStoreKey("unreachable")).AsTask()
        );
        Assert.NotNull(failure);
        Assert.False(failure is ArgumentException or OperationCanceledException);
    }
}
