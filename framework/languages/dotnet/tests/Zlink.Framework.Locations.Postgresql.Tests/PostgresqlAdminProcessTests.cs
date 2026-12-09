using System.Diagnostics;
using System.Text.Json;
using Npgsql;
using Xunit;

namespace Zlink.Framework.Locations.Postgresql.Tests;

[Collection("postgresql")]
public sealed class PostgresqlAdminProcessTests
{
    private static readonly string ConnectionString =
        Environment.GetEnvironmentVariable("ZLINK_POSTGRESQL_CONNECTION_STRING") ?? string.Empty;

    // Bound for waiting on the admin process; longer than a few §4.1 update periods.
    private static readonly TimeSpan ProcessWait = TimeSpan.FromSeconds(8);

    // §4.1 (08-location-store-postgresql.ko.md:148-163): one update advances the Store time by at most 1.01 s.
    private const long MaximumClockStepMs = 1010;

    private sealed class Scope : IAsyncDisposable
    {
        public string Schema { get; } = "admin_" + Guid.NewGuid().ToString("N");
        public string Namespace { get; } = "ns_" + Guid.NewGuid().ToString("N");
        public string DirectoryPath { get; } =
            Path.Combine(Path.GetTempPath(), "zlink-admin-test-" + Guid.NewGuid().ToString("N"));
        public string ConfigPath => Path.Combine(DirectoryPath, "config.json");

        public Scope()
        {
            Directory.CreateDirectory(DirectoryPath);
        }

        public async Task WriteConfigAsync(string? connectionString = null)
        {
            await File.WriteAllTextAsync(
                ConfigPath,
                JsonSerializer.Serialize(
                    new
                    {
                        connectionString = connectionString ?? ConnectionString,
                        schema = Schema,
                        @namespace = Namespace,
                        operationTimeout = 5000,
                    }
                )
            );
        }

        public async Task<ProcessResult> RunAsync(
            string command,
            string? configPath = null,
            string configFlag = "--config",
            CancellationToken cancellationToken = default
        )
        {
            var start = new ProcessStartInfo("dotnet")
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
            };
            start.ArgumentList.Add(
                Path.Combine(
                    AppContext.BaseDirectory,
                    "admin-tool",
                    "Zlink.Framework.Locations.Postgresql.Admin.dll"
                )
            );
            start.ArgumentList.Add(command);
            start.ArgumentList.Add(configFlag);
            start.ArgumentList.Add(configPath ?? ConfigPath);
            using var process =
                Process.Start(start)
                ?? throw new InvalidOperationException("Could not start PostgreSQL admin tool.");
            var stdout = process.StandardOutput.ReadToEndAsync(cancellationToken);
            var stderr = process.StandardError.ReadToEndAsync(cancellationToken);
            await process.WaitForExitAsync(cancellationToken);
            return new(process.ExitCode, await stdout, await stderr);
        }

        public async ValueTask DisposeAsync()
        {
            if (!string.IsNullOrEmpty(ConnectionString))
            {
                await using var connection = new NpgsqlConnection(ConnectionString);
                await connection.OpenAsync();
                await using var drop = new NpgsqlCommand(
                    $"DROP SCHEMA IF EXISTS \"{Schema}\" CASCADE",
                    connection
                );
                await drop.ExecuteNonQueryAsync();
            }
            Directory.Delete(DirectoryPath, recursive: true);
        }
    }

    private sealed record ProcessResult(int ExitCode, string StandardOutput, string StandardError);

    private static Scope NewScope()
    {
        Skip.If(
            string.IsNullOrWhiteSpace(ConnectionString),
            "ZLINK_POSTGRESQL_CONNECTION_STRING is required."
        );
        return new Scope();
    }

    // §4.2: init creates absent §3.1 tables and the namespace Store clock, then exits with code 0.
    [SkippableFact]
    public async Task InitCreatesSchemaTablesAndClockAndExitsZero()
    {
        await using var scope = NewScope();
        await scope.WriteConfigAsync();
        var result = await scope.RunAsync("init");
        Assert.Equal(0, result.ExitCode);
        await using var connection = new NpgsqlConnection(ConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            "SELECT to_regclass(@clock) IS NOT NULL AND to_regclass(@record) IS NOT NULL AND to_regclass(@blob) IS NOT NULL AND to_regclass(@version) IS NOT NULL AND EXISTS(SELECT 1 FROM \""
                + scope.Schema
                + "\".zlink_store_clock WHERE namespace=@namespace)",
            connection
        );
        command.Parameters.AddWithValue("clock", scope.Schema + ".zlink_store_clock");
        command.Parameters.AddWithValue("record", scope.Schema + ".zlink_location_record");
        command.Parameters.AddWithValue("blob", scope.Schema + ".zlink_relocation_blob");
        command.Parameters.AddWithValue("version", scope.Schema + ".zlink_location_version");
        command.Parameters.AddWithValue("namespace", scope.Namespace);
        Assert.True((bool)(await command.ExecuteScalarAsync() ?? false));
    }

    // §4.2, §4: init with an existing namespace row writes nothing and exits with code 2.
    [SkippableFact]
    public async Task InitRejectsExistingNamespaceWithExitCodeTwo()
    {
        await using var scope = NewScope();
        await scope.WriteConfigAsync();
        Assert.Equal(0, (await scope.RunAsync("init")).ExitCode);
        var result = await scope.RunAsync("init");
        Assert.Equal(2, result.ExitCode);
    }

    // §4.1 and etcd §4.1: run's clock increases monotonically and each observed step is at most 1,010 ms.
    [SkippableFact]
    public async Task RunAdvancesClockWithinPerUpdateBoundAndStopsOnSigintWithZero()
    {
        await using var scope = NewScope();
        await scope.WriteConfigAsync();
        Assert.Equal(0, (await scope.RunAsync("init")).ExitCode);
        await using (var connection = new NpgsqlConnection(ConnectionString))
        {
            await connection.OpenAsync();
            await using var observe = new NpgsqlCommand(
                $"""
                CREATE TABLE "{scope.Schema}".clock_observation(old_ms bigint NOT NULL,new_ms bigint NOT NULL);
                CREATE FUNCTION "{scope.Schema}".observe_clock_update() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN INSERT INTO "{scope.Schema}".clock_observation VALUES(OLD.now_ms,NEW.now_ms); RETURN NEW; END $$;
                CREATE TRIGGER observe_clock_update AFTER UPDATE OF now_ms ON "{scope.Schema}".zlink_store_clock
                FOR EACH ROW EXECUTE FUNCTION "{scope.Schema}".observe_clock_update();
                """,
                connection
            );
            await observe.ExecuteNonQueryAsync();
        }
        foreach (var signal in new[] { "INT", "TERM" })
        {
            var baseline = await ReadObservationCountAsync(scope);
            using var process = StartRunProcess(scope);
            try
            {
                await WaitUntilAsync(
                    async () => await ReadObservationCountAsync(scope) >= baseline + 2,
                    ProcessWait
                );
            }
            finally
            {
                if (!process.HasExited)
                    SendSignal(process.Id, signal);
                await process.WaitForExitAsync().WaitAsync(ProcessWait);
            }
            Assert.Equal(0, process.ExitCode);
        }
        var updates = await ReadClockObservationsAsync(scope);
        Assert.NotEmpty(updates);
        Assert.All(
            updates,
            update => Assert.InRange(update.New - update.Old, 1, MaximumClockStepMs)
        );
        Assert.True(updates.Zip(updates.Skip(1)).All(pair => pair.Second.New > pair.First.New));
    }

    // §8: cleanup performs one cleanup pass; §13:47: expired record/blob rows disappear and renewed rows survive.
    [SkippableFact]
    public async Task CleanupDeletesExpiredRowsAndPreservesRowsRenewedImmediatelyBeforeIt()
    {
        await using var scope = NewScope();
        await scope.WriteConfigAsync();
        Assert.Equal(0, (await scope.RunAsync("init")).ExitCode);
        await using var connection = new NpgsqlConnection(ConnectionString);
        await connection.OpenAsync();
        var key = new byte[] { 0x70, 0x67, 0x61, 0x31 };
        var expiredKey = new byte[] { 0x65, 0x78, 0x70 };
        var reference = new byte[] { 0x62, 0x6c, 0x6f, 0x62 };
        var expiredReference = new byte[] { 0x65, 0x78, 0x70 };
        await using (
            var seed = new NpgsqlCommand(
                $"""
                INSERT INTO "{scope.Schema}".zlink_location_record(namespace,key,value,version,expires_ms)
                VALUES(@ns,@key,@value,1,0),(@ns,@expiredKey,@value,1,0);
                INSERT INTO "{scope.Schema}".zlink_relocation_blob(namespace,reference,payload,expires_ms)
                VALUES(@ns,@reference,@payload,0),(@ns,@expiredReference,@payload,0)
                """,
                connection
            )
        )
        {
            seed.Parameters.AddWithValue("ns", scope.Namespace);
            seed.Parameters.AddWithValue("key", key);
            seed.Parameters.AddWithValue("expiredKey", expiredKey);
            seed.Parameters.AddWithValue("value", new byte[] { 1 });
            seed.Parameters.AddWithValue("reference", reference);
            seed.Parameters.AddWithValue("expiredReference", expiredReference);
            seed.Parameters.AddWithValue("payload", new byte[] { 2 });
            await seed.ExecuteNonQueryAsync();
        }
        await using (
            var renew = new NpgsqlCommand(
                $"""
                UPDATE "{scope.Schema}".zlink_location_record SET expires_ms=NULL,version=2 WHERE namespace=@ns AND key=@key;
                UPDATE "{scope.Schema}".zlink_relocation_blob SET expires_ms=9223372036854775807 WHERE namespace=@ns AND reference=@reference;
                """,
                connection
            )
        )
        {
            renew.Parameters.AddWithValue("ns", scope.Namespace);
            renew.Parameters.AddWithValue("key", key);
            renew.Parameters.AddWithValue("reference", reference);
            await renew.ExecuteNonQueryAsync();
        }
        var result = await scope.RunAsync("cleanup");
        Assert.Equal(0, result.ExitCode);
        await using var verify = new NpgsqlCommand(
            $"""
            SELECT (SELECT count(*) FROM "{scope.Schema}".zlink_location_record WHERE namespace=@ns AND key=@key),
                   (SELECT count(*) FROM "{scope.Schema}".zlink_relocation_blob WHERE namespace=@ns AND reference=@reference),
                   (SELECT count(*) FROM "{scope.Schema}".zlink_location_record WHERE namespace=@ns AND key=@expiredKey),
                   (SELECT count(*) FROM "{scope.Schema}".zlink_relocation_blob WHERE namespace=@ns AND reference=@expiredReference)
            """,
            connection
        );
        verify.Parameters.AddWithValue("ns", scope.Namespace);
        verify.Parameters.AddWithValue("key", key);
        verify.Parameters.AddWithValue("reference", reference);
        verify.Parameters.AddWithValue("expiredKey", expiredKey);
        verify.Parameters.AddWithValue("expiredReference", expiredReference);
        await using var reader = await verify.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        Assert.Equal(1L, reader.GetInt64(0));
        Assert.Equal(1L, reader.GetInt64(1));
        Assert.Equal(0L, reader.GetInt64(2));
        Assert.Equal(0L, reader.GetInt64(3));
    }

    // §4.2: malformed config and missing config file return only the specified invalid-input code 1.
    [SkippableFact]
    public async Task InvalidConfigAndMissingFileExitOne()
    {
        await using var scope = NewScope();
        await File.WriteAllTextAsync(scope.ConfigPath, "{");
        Assert.Equal(1, (await scope.RunAsync("init")).ExitCode);
        Assert.Equal(
            1,
            (
                await scope.RunAsync("init", Path.Combine(scope.DirectoryPath, "missing.json"))
            ).ExitCode
        );
        Assert.Equal(1, (await scope.RunAsync("init", scope.ConfigPath, "--wrong")).ExitCode);
    }

    // §4.2: database connection failure returns the specified database error code 4.
    [SkippableFact]
    public async Task UnreachableDatabaseExitsFour()
    {
        await using var scope = NewScope();
        var builder = new NpgsqlConnectionStringBuilder(ConnectionString)
        {
            Host = "zlink-admin-unreachable.invalid",
            Timeout = 1,
        };
        await scope.WriteConfigAsync(builder.ConnectionString);
        Assert.Equal(4, (await scope.RunAsync("init")).ExitCode);
    }

    private static Process StartRunProcess(Scope scope)
    {
        var start = new ProcessStartInfo("dotnet") { UseShellExecute = false };
        start.ArgumentList.Add(
            Path.Combine(
                AppContext.BaseDirectory,
                "admin-tool",
                "Zlink.Framework.Locations.Postgresql.Admin.dll"
            )
        );
        start.ArgumentList.Add("run");
        start.ArgumentList.Add("--config");
        start.ArgumentList.Add(scope.ConfigPath);
        return Process.Start(start)
            ?? throw new InvalidOperationException("Could not start PostgreSQL admin tool.");
    }

    private static async Task<long> ReadObservationCountAsync(Scope scope)
    {
        await using var connection = new NpgsqlConnection(ConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            $"SELECT count(*) FROM \"{scope.Schema}\".clock_observation",
            connection
        );
        return (long)(await command.ExecuteScalarAsync() ?? 0L);
    }

    private static async Task<List<(long Old, long New)>> ReadClockObservationsAsync(Scope scope)
    {
        await using var connection = new NpgsqlConnection(ConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            $"SELECT old_ms,new_ms FROM \"{scope.Schema}\".clock_observation ORDER BY ctid",
            connection
        );
        await using var reader = await command.ExecuteReaderAsync();
        var updates = new List<(long Old, long New)>();
        while (await reader.ReadAsync())
            updates.Add((reader.GetInt64(0), reader.GetInt64(1)));
        return updates;
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> condition, TimeSpan timeout)
    {
        var deadline =
            Stopwatch.GetTimestamp() + (long)(timeout.TotalSeconds * Stopwatch.Frequency);
        while (!await condition())
        {
            if (Stopwatch.GetTimestamp() >= deadline)
                throw new TimeoutException("Condition was not met before its deadline.");
            await Task.Delay(50);
        }
    }

    private static void SendSignal(int processId, string signal)
    {
        using var sender =
            Process.Start(
                new ProcessStartInfo("kill")
                {
                    ArgumentList = { "-" + signal, processId.ToString() },
                    UseShellExecute = false,
                }
            ) ?? throw new InvalidOperationException("Could not send shutdown signal.");
        sender.WaitForExit();
        Assert.Equal(0, sender.ExitCode);
    }
}
