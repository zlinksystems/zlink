using System.Diagnostics.Tracing;
using System.Net;
using System.Net.Sockets;
using Npgsql;
using Xunit;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Locations.Postgresql;
using Zlink.Framework.Tests;

namespace Zlink.Framework.Locations.Postgresql.Tests;

[Collection("postgresql")]
public sealed class PostgresqlProviderSpiContractTests : PostgresqlTestBase
{
    [PostgresqlFact]
    public async Task LocationSpi()
    {
        await using var adminRun = Database.StartClockProcess();
        await using var store = new ZLinkPostgresqlLocationStore(Options());
        await ProviderSpiContract.LocationAsync(store);
    }

    [PostgresqlFact]
    public async Task RelocationSpi()
    {
        await using var adminRun = Database.StartClockProcess();
        await using var store = new ZLinkPostgresqlRelocationStore(Options());
        await ProviderSpiContract.RelocationAsync(store);
    }

    // .NET interfaces/08-authority-relocation.ko.md:251 and 08-location-store-postgresql.ko.md:328,333-338.
    [PostgresqlTheory]
    [InlineData("zlink-provider-unreachable.invalid", false)]
    [InlineData("127.0.0.1", true)]
    public async Task UnreachableDatabaseIsOneProviderFailure(string host, bool refused)
    {
        var options = Options();
        var builder = new NpgsqlConnectionStringBuilder(options.ConnectionString)
        {
            Host = host,
            Timeout = 2,
        };
        using var socket = new Socket(
            AddressFamily.InterNetwork,
            SocketType.Stream,
            ProtocolType.Tcp
        );
        if (refused)
        {
            // Reserve the port without listening so another process cannot claim it.
            socket.Bind(new IPEndPoint(IPAddress.Loopback, 0));
            builder.Port = ((IPEndPoint)socket.LocalEndPoint!).Port;
        }
        options.ConnectionString = builder.ConnectionString;
        await using var store = new ZLinkPostgresqlLocationStore(options);
        using var attempts = new ConnectionAttempts(
            socket.LocalEndPoint?.Serialize().ToString() ?? host
        );
        var failure = await Record.ExceptionAsync(() =>
            store.ReadAsync(new ZLinkStoreKey("unreachable")).AsTask()
        );
        Assert.NotNull(failure);
        Assert.False(failure is ArgumentException or OperationCanceledException);
        Assert.IsType<IOException>(failure);
        Assert.Null(failure.InnerException);
        Assert.Equal(1, attempts.Count);
    }

    private sealed class ConnectionAttempts(string endpoint) : EventListener
    {
        private int count;

        internal int Count => Volatile.Read(ref count);

        protected override void OnEventSourceCreated(EventSource source)
        {
            if (source.Name is "System.Net.NameResolution" or "System.Net.Sockets")
                EnableEvents(source, EventLevel.Informational);
        }

        protected override void OnEventWritten(EventWrittenEventArgs args)
        {
            if (
                args.EventName is "ResolutionStart" or "ConnectStart"
                && args.Payload?[0] is string address
                && address == endpoint
            )
                Interlocked.Increment(ref count);
        }
    }
}
