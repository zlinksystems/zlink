using System.Diagnostics;
using System.Globalization;
using Npgsql;
using Xunit;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Locations.Postgresql;
using Zlink.Framework.Tests;

namespace Zlink.Framework.Locations.Postgresql.Tests;

[Collection("postgresql")]
[Trait("Category", "PostgresqlFailover")]
public sealed class PostgresqlFailoverTests
{
    [SkippableFact]
    public async Task PromotionRetainsAcknowledgedVersionAndSequence()
    {
        await using var cluster = await FailoverCluster.StartAsync();
        await using var database = await cluster.CreateDatabaseAsync();
        await using var primary = new ZLinkPostgresqlLocationStore(database.Options());
        var key = new ZLinkStoreKey("failover/committed");
        var version = Assert
            .IsType<ZLinkStoreWriteResult.Applied>(
                await primary.WriteAsync(
                    new([], [new ZLinkStoreMutation.Put(key, "committed"u8.ToArray(), null)])
                )
            )
            .PutVersions[key];

        await cluster.ControlAsync("stop-primary");
        await cluster.ControlAsync("promote-standby");

        await using var promoted = new ZLinkPostgresqlLocationStore(
            cluster.StandbyOptions(database)
        );
        var found = Assert.IsType<ZLinkStoreReadResult.Found>(await promoted.ReadAsync(key));
        Assert.Equal("committed"u8.ToArray(), found.Value.Bytes.ToArray());
        Assert.Equal(version, found.Value.Version);

        var nextKey = new ZLinkStoreKey("failover/after-promotion");
        var nextVersion = Assert
            .IsType<ZLinkStoreWriteResult.Applied>(
                await promoted.WriteAsync(
                    new([], [new ZLinkStoreMutation.Put(nextKey, "new"u8.ToArray(), null)])
                )
            )
            .PutVersions[nextKey];
        Assert.True(VersionNumber(nextVersion) > VersionNumber(version));
    }

    [SkippableFact]
    public async Task PrimaryKilledWhileCommitAwaitsApplyReturnsUnknown()
    {
        await using var cluster = await FailoverCluster.StartAsync();
        await using var database = await cluster.CreateDatabaseAsync();
        await cluster.ControlAsync("pause-standby");

        var options = database.Options();
        options.OperationTimeout = TimeSpan.FromSeconds(15);
        const string application = "zlink-failover-pending-commit";
        options.ConnectionString = new NpgsqlConnectionStringBuilder(options.ConnectionString)
        {
            ApplicationName = application,
        }.ConnectionString;
        await using var primary = new ZLinkPostgresqlLocationStore(options);
        await using var observer = new NpgsqlConnection(cluster.Primary);
        await observer.OpenAsync();
        await using var waiting = new NpgsqlCommand(
            "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE application_name=@app AND wait_event='SyncRep' AND query='COMMIT')",
            observer
        );
        waiting.Parameters.AddWithValue("app", application);
        await using var sequence = new NpgsqlCommand(
            $"SELECT last_value FROM \"{database.Schema}\".zlink_location_version",
            observer
        );

        var key = new ZLinkStoreKey("failover/unknown");
        var payload = "unknown"u8.ToArray();
        var started = Stopwatch.StartNew();
        var write = primary
            .WriteAsync(new([], [new ZLinkStoreMutation.Put(key, payload, null)]))
            .AsTask();
        using var deadline = new CancellationTokenSource(options.OperationTimeout);
        while (await waiting.ExecuteScalarAsync(deadline.Token) is not true)
        {
            Assert.False(
                write.IsCompleted,
                "The write ended before COMMIT waited for synchronous apply."
            );
            await Task.Delay(20, deadline.Token);
        }
        var candidate = new ZLinkStoreVersion(
            "p1:"
                + ((long)(await sequence.ExecuteScalarAsync(deadline.Token))!).ToString(
                    CultureInfo.InvariantCulture
                )
        );
        Assert.False(write.IsCompleted);

        await cluster.ControlAsync("stop-primary");
        await Assert.ThrowsAsync<IOException>(() => write);
        Assert.True(
            started.Elapsed < options.OperationTimeout,
            "The failure must follow primary loss before the deadline."
        );
        await cluster.ControlAsync("promote-standby");

        await using var promoted = new ZLinkPostgresqlLocationStore(
            cluster.StandbyOptions(database)
        );
        var observed = await promoted.ReadAsync(key);
        var condition = new ZLinkStoreCondition.Version(key, candidate);
        var replacement = new ZLinkStoreMutation.Put(key, "verified"u8.ToArray(), null);
        if (observed is ZLinkStoreReadResult.Found found)
        {
            Assert.Equal(payload, found.Value.Bytes.ToArray());
            Assert.Equal(candidate, found.Value.Version);
            var updated = Assert.IsType<ZLinkStoreWriteResult.Applied>(
                await promoted.WriteAsync(new([condition], [replacement]))
            );
            var verified = Assert.IsType<ZLinkStoreReadResult.Found>(await promoted.ReadAsync(key));
            Assert.Equal("verified"u8.ToArray(), verified.Value.Bytes.ToArray());
            Assert.Equal(updated.PutVersions[key], verified.Value.Version);
        }
        else
        {
            Assert.IsType<ZLinkStoreReadResult.Missing>(observed);
            Assert.IsType<ZLinkStoreWriteResult.Conflict>(
                await promoted.WriteAsync(new([condition], [replacement]))
            );
            Assert.IsType<ZLinkStoreReadResult.Missing>(await promoted.ReadAsync(key));
        }
    }

    [SkippableFact]
    public async Task StandbyAndReadOnlyServerRejectAllOperations()
    {
        await using var cluster = await FailoverCluster.StartAsync();
        await using var database = await cluster.CreateDatabaseAsync();
        await using var standby = new NpgsqlConnection(cluster.Standby);
        await standby.OpenAsync();
        await using var recovery = new NpgsqlCommand("SELECT pg_is_in_recovery()", standby);
        Assert.Equal(true, await recovery.ExecuteScalarAsync());
        await PostgresqlStoreTests.VerifyReadOnlyOperations(cluster.StandbyOptions(database));

        var readOnly = database.Options();
        readOnly.ConnectionString = new NpgsqlConnectionStringBuilder(readOnly.ConnectionString)
        {
            Options = "-c default_transaction_read_only=on",
        }.ConnectionString;
        await PostgresqlStoreTests.VerifyReadOnlyOperations(readOnly);

        await database.WriteConfigAsync(cluster.Standby);
        foreach (var command in new[] { "init", "cleanup", "run" })
        {
            using var timeout = new CancellationTokenSource(PostgresqlAdminProcess.WaitTimeout);
            var result = await database.RunAsync(command, cancellationToken: timeout.Token);
            Assert.Equal(4, result.ExitCode);
        }
    }

    [SkippableFact]
    public async Task DisconnectedSynchronousStandbyTimesOut()
    {
        await using var cluster = await FailoverCluster.StartAsync();
        await using var database = await cluster.CreateDatabaseAsync();
        await cluster.ControlAsync("disconnect-standby");

        var options = database.Options();
        options.OperationTimeout = TimeSpan.FromSeconds(2);
        options.ConnectionString = new NpgsqlConnectionStringBuilder(options.ConnectionString)
        {
            CommandTimeout = 1,
        }.ConnectionString;
        await using var primary = new ZLinkPostgresqlLocationStore(options);
        var key = new ZLinkStoreKey("failover/timeout");
        var elapsed = Stopwatch.StartNew();
        await Assert.ThrowsAsync<IOException>(() =>
            primary
                .WriteAsync(new([], [new ZLinkStoreMutation.Put(key, "x"u8.ToArray(), null)]))
                .AsTask()
        );
        Assert.True(
            elapsed.Elapsed >= options.OperationTimeout,
            "The write must wait for synchronous apply until the deadline."
        );
        var observed = await primary.ReadAsync(key);
        if (observed is ZLinkStoreReadResult.Found found)
        {
            Assert.Equal("x"u8.ToArray(), found.Value.Bytes.ToArray());
            Assert.True(VersionNumber(found.Value.Version) > 0);
        }
        else
        {
            Assert.IsType<ZLinkStoreReadResult.Missing>(observed);
        }
    }

    private static long VersionNumber(ZLinkStoreVersion version)
    {
        Assert.StartsWith("p1:", version.Value);
        return long.Parse(version.Value.AsSpan(3), CultureInfo.InvariantCulture);
    }

    private sealed class FailoverCluster(string control, string name) : IAsyncDisposable
    {
        private const string ClusterPrefix = "zlink-pgfo-";
        private static readonly TimeSpan ControlTimeout = TimeSpan.FromMinutes(1);
        internal string Primary { get; private set; } = null!;
        internal string Standby { get; private set; } = null!;

        internal static async Task<FailoverCluster> StartAsync()
        {
            var control = Environment.GetEnvironmentVariable("ZLINK_POSTGRESQL_FAILOVER_CONTROL");
            Skip.If(
                string.IsNullOrWhiteSpace(control),
                "No PostgreSQL failover control command configured."
            );
            var cluster = new FailoverCluster(
                control!,
                ClusterPrefix + Guid.NewGuid().ToString("N")
            );
            try
            {
                var connections = await cluster.ControlAsync("reset");
                var endpoints = connections.Split(
                    '\n',
                    StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries
                );
                Assert.Equal(2, endpoints.Length);
                cluster.Primary = endpoints[0];
                cluster.Standby = endpoints[1];
                return cluster;
            }
            catch
            {
                await cluster.DisposeAsync();
                throw;
            }
        }

        internal Task<PostgresqlTestDatabase> CreateDatabaseAsync() =>
            // Cluster teardown removes data even when the original primary is gone.
            PostgresqlTestDatabase.CreateAsync(Primary, dropSchemaOnDispose: false);

        internal ZLinkPostgresqlLocationOptions StandbyOptions(PostgresqlTestDatabase database)
        {
            var options = database.Options();
            options.ConnectionString = Standby;
            return options;
        }

        internal async Task<string> ControlAsync(string command)
        {
            var start = new ProcessStartInfo(control)
            {
                UseShellExecute = false,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                ArgumentList = { command },
            };
            start.Environment["ZLINK_POSTGRESQL_FAILOVER_CLUSTER"] = name;
            using var process =
                Process.Start(start)
                ?? throw new InvalidOperationException("Could not start failover control.");
            var stdout = process.StandardOutput.ReadToEndAsync();
            var stderr = process.StandardError.ReadToEndAsync();
            try
            {
                // Reset provisions two stores before the failover scenario starts.
                const int containerSetupSeconds = 60;
                var timeout = ControlTimeout;
                if (command == "reset")
                    timeout += TimeSpan.FromSeconds(2 * containerSetupSeconds);
                await process.WaitForExitAsync().WaitAsync(timeout);
                Assert.True(
                    process.ExitCode == 0,
                    $"Failover control {command} exited {process.ExitCode}: {await stderr}"
                );
                return await stdout;
            }
            finally
            {
                if (!process.HasExited)
                {
                    process.Kill(entireProcessTree: true);
                    await process.WaitForExitAsync();
                }
            }
        }

        public async ValueTask DisposeAsync() => await ControlAsync("destroy");
    }
}
