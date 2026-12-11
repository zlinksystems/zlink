using System.Diagnostics;
using Npgsql;
using Xunit;
using Zlink.Framework.Tests;

namespace Zlink.Framework.Locations.Postgresql.Tests;

[Collection("postgresql")]
public sealed class PostgresqlAdminProcessTests
{
    private static readonly string ConnectionString =
        Environment.GetEnvironmentVariable("ZLINK_POSTGRESQL_CONNECTION_STRING") ?? string.Empty;

    // Bound for waiting on the admin process; longer than a few §4.1 update periods.
    private static readonly TimeSpan ProcessWait = PostgresqlAdminProcess.WaitTimeout;

    // §4.1 (08-location-store-postgresql.ko.md:148-163): one update advances the Store time by at most 1.01 s.
    private const long MaximumClockStepMs = 1010;

    private static async Task<PostgresqlTestDatabase> NewScope()
    {
        Skip.If(
            string.IsNullOrWhiteSpace(ConnectionString),
            "ZLINK_POSTGRESQL_CONNECTION_STRING is required."
        );
        return await PostgresqlTestDatabase.CreateAsync(ConnectionString, initialize: false);
    }

    // §4.2: init creates absent §3.1 tables and the namespace Store clock, then exits with code 0.
    [SkippableFact]
    public async Task InitCreatesSchemaTablesAndClockAndExitsZero()
    {
        await using var scope = await NewScope();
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

    // 08-location-store-postgresql.ko.md:181-183,195.
    [SkippableFact]
    public async Task InitRejectsExistingNamespaceWithExitCodeTwo()
    {
        await using var scope = await NewScope();
        await scope.WriteConfigAsync();
        Assert.Equal(0, (await scope.RunAsync("init")).ExitCode);
        var before = await ReadNamespaceAsync(scope);
        Assert.Equal(1L, before.ClockRows);
        var result = await scope.RunAsync("init");
        Assert.Equal(2, result.ExitCode);
        Assert.Equal(before, await ReadNamespaceAsync(scope));
    }

    // 08-location-store-postgresql.ko.md:181-183,195.
    [SkippableTheory]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task InitRejectsRecordOrBlobWithoutClockAndWritesNothing(bool record, bool blob)
    {
        await using var scope = await NewScope();
        await scope.WriteConfigAsync();
        Assert.Equal(0, (await scope.RunAsync("init")).ExitCode);
        await using var connection = new NpgsqlConnection(ConnectionString);
        await connection.OpenAsync();
        await using var seed = new NpgsqlCommand(
            $"""
            DELETE FROM "{scope.Schema}".zlink_store_clock WHERE namespace=@ns;
            INSERT INTO "{scope.Schema}".zlink_location_record(namespace,key,value,version)
                SELECT @ns,decode('01','hex'),decode('02','hex'),1 WHERE @record;
            INSERT INTO "{scope.Schema}".zlink_relocation_blob(namespace,reference,payload,expires_ms)
                SELECT @ns,decode('01','hex'),decode('02','hex'),0 WHERE @blob;
            """,
            connection
        );
        seed.Parameters.AddWithValue("ns", scope.Namespace);
        seed.Parameters.AddWithValue("record", record);
        seed.Parameters.AddWithValue("blob", blob);
        await seed.ExecuteNonQueryAsync();

        var before = await ReadNamespaceAsync(scope);
        Assert.Equal((0L, record ? 1L : 0L, blob ? 1L : 0L, (long?)null, (long?)null), before);
        Assert.Equal(2, (await scope.RunAsync("init")).ExitCode);
        Assert.Equal(before, await ReadNamespaceAsync(scope));
    }

    // 08-location-store-postgresql.ko.md:181-183,193,195.
    [SkippableFact]
    public async Task ConcurrentInitSucceedsExactlyOnce()
    {
        await using var scope = await NewScope();
        await scope.WriteConfigAsync();
        await using var blocker = new NpgsqlConnection(ConnectionString);
        await blocker.OpenAsync();
        await using var gate = await blocker.BeginTransactionAsync();
        await using var hold = new NpgsqlCommand(
            "SELECT pg_advisory_xact_lock(0, hashtext(CAST(@schema AS name)::text))",
            blocker,
            gate
        );
        hold.Parameters.AddWithValue("schema", scope.Schema);
        await hold.ExecuteNonQueryAsync();

        await using var first = scope.StartProcess("init");
        await using var second = scope.StartProcess("init");
        await using var third = scope.StartProcess("init");
        var processes = new[] { first.Child, second.Child, third.Child };
        await WaitUntilAsync(
            async () =>
                await CountBlockedSessionsAsync(ConnectionString, blocker.ProcessID)
                == processes.Length,
            ProcessWait
        );
        await gate.CommitAsync();
        await Task.WhenAll(processes.Select(process => process.WaitForExitAsync()))
            .WaitAsync(ProcessWait);
        Assert.Equal(new[] { 0, 2, 2 }, processes.Select(process => process.ExitCode).Order());
        Assert.Equal(1L, (await ReadNamespaceAsync(scope)).ClockRows);
    }

    // 08-location-store-postgresql.ko.md:184-186,196.
    [SkippableTheory]
    [InlineData("run")]
    [InlineData("cleanup")]
    public async Task MissingClockExitsThree(string command)
    {
        await using var scope = await NewScope();
        await scope.WriteConfigAsync();
        Assert.Equal(0, (await scope.RunAsync("init")).ExitCode);
        await using var connection = new NpgsqlConnection(ConnectionString);
        await connection.OpenAsync();
        await using var delete = new NpgsqlCommand(
            $"DELETE FROM \"{scope.Schema}\".zlink_store_clock WHERE namespace=@ns",
            connection
        );
        delete.Parameters.AddWithValue("ns", scope.Namespace);
        Assert.Equal(1, await delete.ExecuteNonQueryAsync());
        using var timeout = new CancellationTokenSource(ProcessWait);
        Assert.Equal(3, (await scope.RunAsync(command, cancellationToken: timeout.Token)).ExitCode);
        Assert.Equal(0L, (await ReadNamespaceAsync(scope)).ClockRows);
    }

    // 08-location-store-postgresql.ko.md:197,321-324.
    [SkippableTheory]
    [InlineData("init")]
    [InlineData("cleanup")]
    [InlineData("run")]
    public async Task StandbyInRecoveryExitsFour(string command)
    {
        var standby = Environment.GetEnvironmentVariable(
            "ZLINK_POSTGRESQL_STANDBY_CONNECTION_STRING"
        );
        Skip.If(
            string.IsNullOrWhiteSpace(standby),
            "A PostgreSQL standby in recovery is required."
        );
        await using var standbyConnection = new NpgsqlConnection(standby);
        await standbyConnection.OpenAsync();
        await using var check = new NpgsqlCommand("SELECT pg_is_in_recovery()", standbyConnection);
        Assert.Equal(true, await check.ExecuteScalarAsync());
        await using var scope = await NewScope();
        await scope.WriteConfigAsync(standby);
        using var timeout = new CancellationTokenSource(ProcessWait);
        var result = await scope.RunAsync(command, cancellationToken: timeout.Token);
        Assert.Equal(4, result.ExitCode);
    }

    // 08-location-store-postgresql.ko.md:187-189.
    [SkippableFact]
    public async Task RunReportsDatabaseDisconnectAndResumesClockUpdates()
    {
        await using var owner = await NewScope();
        await using var connection = new NpgsqlConnection(ConnectionString);
        await connection.OpenAsync();
        var database = owner.Schema;
        var builder = new NpgsqlConnectionStringBuilder(ConnectionString)
        {
            Database = database,
            Pooling = false,
        };
        await ExecuteAsync(connection, $"CREATE DATABASE \"{database}\"");
        try
        {
            await using var scope = await PostgresqlTestDatabase.CreateAsync(
                builder.ConnectionString
            );
            builder.Pooling = true;
            await scope.WriteConfigAsync(builder.ConnectionString);
            await using var admin = scope.StartProcess("run");
            await WaitUntilAsync(
                async () => (await ReadNamespaceAsync(scope)).Revision > 0,
                ProcessWait
            );
            await ExecuteAsync(
                connection,
                $"ALTER DATABASE \"{database}\" WITH ALLOW_CONNECTIONS false"
            );
            try
            {
                await using var disconnect = new NpgsqlCommand(
                    "SELECT pg_terminate_backend(pid, 5000) FROM pg_stat_activity WHERE datname=@db",
                    connection
                );
                disconnect.Parameters.AddWithValue("db", database);
                Assert.Equal(true, await disconnect.ExecuteScalarAsync());
                using var timeout = new CancellationTokenSource(ProcessWait);
                for (var attempt = 0; attempt < 2; attempt++)
                {
                    Assert.False(
                        string.IsNullOrEmpty(
                            await admin.Child.StandardError.ReadLineAsync(timeout.Token)
                        )
                    );
                    Assert.False(admin.Child.HasExited);
                }
            }
            finally
            {
                await ExecuteAsync(
                    connection,
                    $"ALTER DATABASE \"{database}\" WITH ALLOW_CONNECTIONS true"
                );
            }
            var recovered = await ReadNamespaceAsync(scope);
            await WaitUntilAsync(
                async () =>
                {
                    var current = await ReadNamespaceAsync(scope);
                    return current.Revision > recovered.Revision && current.Now > recovered.Now;
                },
                ProcessWait
            );
            Assert.False(admin.Child.HasExited);
        }
        finally
        {
            await ExecuteAsync(connection, $"DROP DATABASE \"{database}\" WITH (FORCE)");
        }
    }

    // §4.1 and etcd §4.1: run's clock increases monotonically and each observed step is at most 1,010 ms.
    [SkippableFact]
    public async Task RunAdvancesClockWithinPerUpdateBoundAndStopsOnSigintWithZero()
    {
        Skip.If(
            OperatingSystem.IsWindows(),
            "SIGINT and SIGTERM process testing requires POSIX signals."
        );
        await using var scope = await NewScope();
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
            await using var admin = scope.StartProcess("run");
            await WaitUntilAsync(
                async () => await ReadObservationCountAsync(scope) >= baseline + 2,
                ProcessWait
            );
            await admin.StopAsync(signal);
            Assert.Equal(0, admin.Child.ExitCode);
        }
        var updates = await ReadClockObservationsAsync(scope);
        Assert.NotEmpty(updates);
        Assert.All(
            updates,
            update => Assert.InRange(update.New - update.Old, 1, MaximumClockStepMs)
        );
        Assert.True(updates.Zip(updates.Skip(1)).All(pair => pair.Second.New > pair.First.New));
    }

    // 08-location-store-postgresql.ko.md:112-115,281-285,403.
    [SkippableFact]
    public async Task CleanupDeletesExpiredRowsAndPreservesRowsRewrittenDuringCleanup()
    {
        await using var scope = await NewScope();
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
        await using var recordWriter = new NpgsqlConnection(ConnectionString);
        await recordWriter.OpenAsync();
        await using var recordTransaction = await recordWriter.BeginTransactionAsync();
        await using var holdRecord = new NpgsqlCommand(
            "SELECT pg_advisory_xact_lock(@lock)",
            recordWriter,
            recordTransaction
        );
        holdRecord.Parameters.AddWithValue(
            "lock",
            PostgresqlStorageFormat.LockNumber(scope.Namespace, key)
        );
        await holdRecord.ExecuteNonQueryAsync();

        await using var blobWriter = new NpgsqlConnection(ConnectionString);
        await blobWriter.OpenAsync();
        await using var blobTransaction = await blobWriter.BeginTransactionAsync();
        await using var holdBlob = new NpgsqlCommand(
            $"SELECT 1 FROM \"{scope.Schema}\".zlink_relocation_blob WHERE namespace=@ns AND reference=@reference FOR UPDATE",
            blobWriter,
            blobTransaction
        );
        holdBlob.Parameters.AddWithValue("ns", scope.Namespace);
        holdBlob.Parameters.AddWithValue("reference", reference);
        Assert.Equal(1, await holdBlob.ExecuteScalarAsync());

        await using var cleanup = scope.StartProcess("cleanup");
        // The key lock is acquired after the page is read, so cleanup holds the old version.
        await WaitUntilAsync(
            async () =>
                await CountBlockedSessionsAsync(ConnectionString, recordWriter.ProcessID) == 1,
            ProcessWait
        );
        await using var rewrite = new NpgsqlCommand(
            $"UPDATE \"{scope.Schema}\".zlink_location_record SET value=@value,version=2 WHERE namespace=@ns AND key=@key",
            recordWriter,
            recordTransaction
        );
        var rewrittenValue = new byte[] { 3 };
        rewrite.Parameters.AddWithValue("value", rewrittenValue);
        rewrite.Parameters.AddWithValue("ns", scope.Namespace);
        rewrite.Parameters.AddWithValue("key", key);
        Assert.Equal(1, await rewrite.ExecuteNonQueryAsync());
        // Leave expires_ms unchanged and expired so only the version predicate protects it.
        await recordTransaction.CommitAsync();

        // DELETE found the expired blob and is waiting to lock it. It must recheck expiry after renewal.
        await WaitUntilAsync(
            async () =>
                await CountBlockedSessionsAsync(ConnectionString, blobWriter.ProcessID) == 1,
            ProcessWait
        );
        await using var renew = new NpgsqlCommand(
            $"UPDATE \"{scope.Schema}\".zlink_relocation_blob SET expires_ms=@expiry WHERE namespace=@ns AND reference=@reference",
            blobWriter,
            blobTransaction
        );
        renew.Parameters.AddWithValue("ns", scope.Namespace);
        renew.Parameters.AddWithValue("reference", reference);
        renew.Parameters.AddWithValue("expiry", PostgresqlStorageFormat.MaxTime);
        Assert.Equal(1, await renew.ExecuteNonQueryAsync());
        await blobTransaction.CommitAsync();

        await cleanup.Child.WaitForExitAsync().WaitAsync(ProcessWait);
        Assert.Equal(0, cleanup.Child.ExitCode);
        await using var verify = new NpgsqlCommand(
            $"""
            SELECT (SELECT count(*) FROM "{scope.Schema}".zlink_location_record WHERE namespace=@ns AND key=@key),
                   (SELECT count(*) FROM "{scope.Schema}".zlink_relocation_blob WHERE namespace=@ns AND reference=@reference),
                   (SELECT count(*) FROM "{scope.Schema}".zlink_location_record WHERE namespace=@ns AND key=@expiredKey),
                   (SELECT count(*) FROM "{scope.Schema}".zlink_relocation_blob WHERE namespace=@ns AND reference=@expiredReference),
                   (SELECT version FROM "{scope.Schema}".zlink_location_record WHERE namespace=@ns AND key=@key),
                   (SELECT value FROM "{scope.Schema}".zlink_location_record WHERE namespace=@ns AND key=@key),
                   (SELECT expires_ms FROM "{scope.Schema}".zlink_relocation_blob WHERE namespace=@ns AND reference=@reference)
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
        Assert.Equal(2L, reader.GetInt64(4));
        Assert.Equal(rewrittenValue, reader.GetFieldValue<byte[]>(5));
        Assert.Equal(PostgresqlStorageFormat.MaxTime, reader.GetInt64(6));
    }

    // 08-location-store-postgresql.ko.md:194.
    [SkippableFact]
    public async Task InvalidFlagExitsOneBeforeConnecting()
    {
        await using var scope = await NewScope();
        await scope.WriteConfigAsync(UnreachableConnectionString());
        Assert.Equal(1, (await scope.RunAsync("init", configFlag: "--wrong")).ExitCode);
    }

    // 08-location-store-postgresql.ko.md:177-179,194.
    [SkippableFact]
    public async Task MalformedConfigExitsOneBeforeConnecting()
    {
        await using var scope = await NewScope();
        await scope.WriteConfigAsync(UnreachableConnectionString());
        var config = await File.ReadAllTextAsync(scope.ConfigPath);
        await File.WriteAllTextAsync(scope.ConfigPath, config[..^1]);
        Assert.Equal(1, (await scope.RunAsync("init")).ExitCode);
    }

    // 08-location-store-postgresql.ko.md:177-179,194.
    [SkippableFact]
    public async Task MissingConfigFileExitsOne()
    {
        await using var scope = await NewScope();
        Assert.Equal(
            1,
            (
                await scope.RunAsync("init", Path.Combine(scope.DirectoryPath, "missing.json"))
            ).ExitCode
        );
    }

    // §4.2: database connection failure returns the specified database error code 4.
    [SkippableFact]
    public async Task UnreachableDatabaseExitsFour()
    {
        await using var scope = await NewScope();
        await scope.WriteConfigAsync(UnreachableConnectionString());
        Assert.Equal(4, (await scope.RunAsync("init")).ExitCode);
    }

    private static string UnreachableConnectionString() =>
        new NpgsqlConnectionStringBuilder(ConnectionString)
        {
            Host = "zlink-admin-unreachable.invalid",
            Timeout = 1,
        }.ConnectionString;

    private static async Task ExecuteAsync(NpgsqlConnection connection, string sql)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync();
    }

    private static async Task<long> CountBlockedSessionsAsync(
        string connectionString,
        int blockerPid
    )
    {
        await using var connection = new NpgsqlConnection(connectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            "SELECT count(*) FROM pg_stat_activity WHERE @blocker=ANY(pg_blocking_pids(pid))",
            connection
        );
        command.Parameters.AddWithValue("blocker", blockerPid);
        return (long)(await command.ExecuteScalarAsync() ?? 0L);
    }

    private static async Task<(
        long ClockRows,
        long RecordRows,
        long BlobRows,
        long? Now,
        long? Revision
    )> ReadNamespaceAsync(PostgresqlTestDatabase scope)
    {
        await using var connection = new NpgsqlConnection(scope.ConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            $"""
            SELECT (SELECT count(*) FROM "{scope.Schema}".zlink_store_clock WHERE namespace=@ns),
                   (SELECT count(*) FROM "{scope.Schema}".zlink_location_record WHERE namespace=@ns),
                   (SELECT count(*) FROM "{scope.Schema}".zlink_relocation_blob WHERE namespace=@ns),
                   (SELECT now_ms FROM "{scope.Schema}".zlink_store_clock WHERE namespace=@ns),
                   (SELECT clock_revision FROM "{scope.Schema}".zlink_store_clock WHERE namespace=@ns)
            """,
            connection
        );
        command.Parameters.AddWithValue("ns", scope.Namespace);
        await using var reader = await command.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        return (
            reader.GetInt64(0),
            reader.GetInt64(1),
            reader.GetInt64(2),
            reader.IsDBNull(3) ? null : reader.GetInt64(3),
            reader.IsDBNull(4) ? null : reader.GetInt64(4)
        );
    }

    private static async Task<long> ReadObservationCountAsync(PostgresqlTestDatabase scope)
    {
        await using var connection = new NpgsqlConnection(ConnectionString);
        await connection.OpenAsync();
        await using var command = new NpgsqlCommand(
            $"SELECT count(*) FROM \"{scope.Schema}\".clock_observation",
            connection
        );
        return (long)(await command.ExecuteScalarAsync() ?? 0L);
    }

    private static async Task<List<(long Old, long New)>> ReadClockObservationsAsync(
        PostgresqlTestDatabase scope
    )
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
}
