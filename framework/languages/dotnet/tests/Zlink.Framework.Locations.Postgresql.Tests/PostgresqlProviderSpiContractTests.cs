global using static Zlink.Framework.Internal.ZLinkLocationStoreLimits;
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

    public static TheoryData<string> LocationCases => new(ProviderSpiContract.LocationCases.Keys);
    public static TheoryData<string> RelocationCases =>
        new(ProviderSpiContract.RelocationCases.Keys);

    [PostgresqlTheory]
    [MemberData(nameof(LocationCases))]
    public Task LocationSpiCase(string id) =>
        RunLocation(Database, id, test => ProviderSpiContract.LocationCases[id](test));

    [PostgresqlFact]
    public Task LocationCloseDrainsAtDeadline() =>
        RunLocation(
            Database,
            ProviderSpiContract.CloseDrainsCase,
            ProviderSpiContract.CloseDrainsAtDeadline
        );

    internal static Task RunLocation(
        PostgresqlTestDatabase database,
        string id,
        Func<ProviderSpiContract.LocationCase, Task> test
    ) =>
        Run(
            database,
            id,
            async (direct, proxied, clock, proxy) =>
            {
                await using var observer = new ZLinkPostgresqlLocationStore(direct);
                await using var store = new ZLinkPostgresqlLocationStore(proxied);
                await test(new(store, observer, clock, proxy));
            }
        );

    [PostgresqlTheory]
    [MemberData(nameof(RelocationCases))]
    public Task RelocationSpiCase(string id) =>
        RunRelocation(id, test => ProviderSpiContract.RelocationCases[id](test));

    [PostgresqlFact]
    public Task RelocationCloseDrainsAtDeadline() =>
        RunRelocation(
            ProviderSpiContract.CloseDrainsCase,
            ProviderSpiContract.CloseDrainsAtDeadline
        );

    private Task RunRelocation(string id, Func<ProviderSpiContract.RelocationCase, Task> test) =>
        Run(
            Database,
            id,
            async (direct, proxied, clock, proxy) =>
            {
                await using var observer = new ZLinkPostgresqlRelocationStore(direct);
                await using var store = new ZLinkPostgresqlRelocationStore(proxied);
                await test(new(store, observer, clock, proxy));
            }
        );

    private static async Task Run(
        PostgresqlTestDatabase database,
        string id,
        Func<
            ZLinkPostgresqlLocationOptions,
            ZLinkPostgresqlLocationOptions,
            Func<DateTimeOffset, Task>,
            ProviderResponseProxy?,
            Task
        > test
    )
    {
        var direct = database.Options();
        var connectionString = new NpgsqlConnectionStringBuilder(direct.ConnectionString)
        {
            // Keep each fixture pool below the default PostgreSQL connection limit.
            MaxPoolSize = 32,
        };
        direct.ConnectionString = connectionString.ConnectionString;
        direct.OperationTimeout = ProviderSpiContract.OperationTimeout;
        await using var connection = new NpgsqlConnection(direct.ConnectionString);
        await connection.OpenAsync();
        await AdvanceClock(DateTimeOffset.FromUnixTimeMilliseconds(1000));

        // Hold the read's RowDescription after any pool reset or BEGIN response.
        // Npgsql waits for those earlier replies before it can send CancelRequest.
        await using var proxy = ProviderSpiContract.NeedsProxy(id)
            ? new ProviderResponseProxy(
                connectionString.Host!,
                connectionString.Port,
                "COMMIT\0"u8.ToArray(),
                readResponse: "expires_ms\0"u8.ToArray(),
                // Length 16 followed by PostgreSQL's CancelRequest code (80877102).
                releaseRequest: [0, 0, 0, 16, 4, 210, 22, 46]
            )
            : null;
        var proxied = database.Options();
        proxied.OperationTimeout = direct.OperationTimeout;
        if (proxy is not null)
        {
            connectionString.Host = "127.0.0.1";
            connectionString.Port = proxy.Port;
            connectionString.SslMode = SslMode.Disable;
        }
        proxied.ConnectionString = connectionString.ConnectionString;
        await test(direct, proxied, AdvanceClock, proxy);

        async Task AdvanceClock(DateTimeOffset target)
        {
            await using var command = new NpgsqlCommand(
                $"UPDATE \"{database.Schema}\".zlink_store_clock SET now_ms=@ms,clock_revision=clock_revision+1 WHERE namespace=@ns",
                connection
            );
            command.Parameters.AddWithValue("ns", database.Namespace);
            command.Parameters.AddWithValue("ms", target.ToUnixTimeMilliseconds());
            await command.ExecuteNonQueryAsync();
        }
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
