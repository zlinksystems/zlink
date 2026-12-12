using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using Npgsql;
using Zlink.Framework.Locations.Postgresql;
using static Zlink.Framework.Locations.Postgresql.PostgresqlStorageFormat;

if (args.Length != 3 || args[1] != "--config" || args[0] is not ("init" or "run" or "cleanup"))
{
    Console.Error.WriteLine("Invalid command or arguments.");
    return 1;
}
Config config;
try
{
    config =
        JsonSerializer.Deserialize<Config>(
            File.ReadAllText(args[2], new UTF8Encoding(false, true)),
            new JsonSerializerOptions { PropertyNameCaseInsensitive = true }
        ) ?? throw new ArgumentException();
    var builder = ValidateOptions(
        config.ConnectionString,
        config.Schema,
        config.Namespace,
        TimeSpan.FromTicks(checked(config.OperationTimeout * TimeSpan.TicksPerMillisecond))
    );
    if (config.PasswordFile is not null)
        builder.Password = File.ReadAllText(config.PasswordFile).TrimEnd('\r', '\n');
    config = config with { ConnectionString = builder.ConnectionString };
}
catch (Exception e)
    when (e
            is ArgumentException
                or IOException
                or UnauthorizedAccessException
                or JsonException
                or OverflowException
                or NpgsqlException
                or System.Security.SecurityException
    )
{
    Console.Error.WriteLine("Invalid configuration.");
    return 1;
}
var tables = new PostgresqlTables(config.Schema);
using var shutdown = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    shutdown.Cancel();
};
using var interrupt = OperatingSystem.IsWindows()
    ? null
    : PosixSignalRegistration.Create(
        PosixSignal.SIGINT,
        context =>
        {
            context.Cancel = true;
            shutdown.Cancel();
        }
    );
using var terminate = OperatingSystem.IsWindows()
    ? null
    : PosixSignalRegistration.Create(
        PosixSignal.SIGTERM,
        context =>
        {
            context.Cancel = true;
            shutdown.Cancel();
        }
    );
try
{
    await using var dataSource = NpgsqlDataSource.Create(config.ConnectionString);
    if (args[0] == "init")
        return await Init();
    if (args[0] == "cleanup")
        return await Cleanup();
    return await Run();

    async Task<NpgsqlConnection> Open(NpgsqlDataSource source, CancellationToken token)
    {
        var connection = await source.OpenConnectionAsync(token);
        try
        {
            if (!await IsWritablePrimary(connection, token))
                throw new NotWritablePrimary();
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }
    async Task<(long Now, long Revision)> ReadClock(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        CancellationToken token
    )
    {
        await using var command = Command(
            connection,
            transaction,
            $"SELECT now_ms,clock_revision FROM {tables.Clock} WHERE namespace=@p0",
            config.Namespace
        );
        await using var reader = await command.ExecuteReaderAsync(token);
        if (!await reader.ReadAsync(token))
            throw new MissingClock();
        var now = reader.GetInt64(0);
        var revision = reader.GetInt64(1);
        if (now is < 0 or > MaxTime || revision < 0)
            throw new InvalidOperationException();
        return (now, revision);
    }
    CancellationTokenSource Timeout()
    {
        var deadline = new CancellationTokenSource();
        if (config.OperationTimeout <= int.MaxValue)
            deadline.CancelAfter((int)config.OperationTimeout);
        return deadline;
    }
    async Task<int> Init()
    {
        using var timeout = Timeout();
        await using var connection = await Open(dataSource, timeout.Token);
        await using var transaction = await connection.BeginTransactionAsync(timeout.Token);
        // Key by the actual PostgreSQL schema name, including identifier truncation.
        await using (
            var lockCommand = Command(
                connection,
                transaction,
                "SELECT pg_advisory_xact_lock(0, hashtext(CAST(@p0 AS name)::text))",
                config.Schema
            )
        )
            await lockCommand.ExecuteNonQueryAsync(timeout.Token);
        await using (
            var ddl = Command(
                connection,
                transaction,
                $"""
                CREATE SCHEMA IF NOT EXISTS {tables.Schema};
                CREATE TABLE IF NOT EXISTS {tables.Clock}(namespace text PRIMARY KEY,now_ms bigint NOT NULL,clock_revision bigint NOT NULL);
                CREATE TABLE IF NOT EXISTS {tables.Records}(namespace text NOT NULL,key bytea NOT NULL,value bytea NOT NULL,version bigint NOT NULL,expires_ms bigint NULL,PRIMARY KEY(namespace,key));
                CREATE INDEX IF NOT EXISTS zlink_location_record_expiry ON {tables.Records}(namespace,expires_ms) WHERE expires_ms IS NOT NULL;
                CREATE TABLE IF NOT EXISTS {tables.Blobs}(namespace text NOT NULL,reference bytea NOT NULL,payload bytea NOT NULL,expires_ms bigint NOT NULL,PRIMARY KEY(namespace,reference));
                CREATE INDEX IF NOT EXISTS zlink_relocation_blob_expiry ON {tables.Blobs}(namespace,expires_ms);
                CREATE SEQUENCE IF NOT EXISTS {tables.Versions} AS bigint MINVALUE 1 NO CYCLE;
                """
            )
        )
            await ddl.ExecuteNonQueryAsync(timeout.Token);
        await using (
            var check = Command(
                connection,
                transaction,
                $"SELECT EXISTS(SELECT 1 FROM {tables.Clock} WHERE namespace=@p0) OR EXISTS(SELECT 1 FROM {tables.Records} WHERE namespace=@p0) OR EXISTS(SELECT 1 FROM {tables.Blobs} WHERE namespace=@p0)",
                config.Namespace
            )
        )
            if ((bool)(await check.ExecuteScalarAsync(timeout.Token) ?? true))
                return 2;
        await using (
            var insert = Command(
                connection,
                transaction,
                $"INSERT INTO {tables.Clock}(namespace,now_ms,clock_revision) VALUES(@p0,@p1,0)",
                config.Namespace,
                DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()
            )
        )
            await insert.ExecuteNonQueryAsync(timeout.Token);
        await transaction.CommitAsync(timeout.Token);
        return 0;
    }
    async Task<int> Run()
    {
        // Cleanup must not consume the clock updater's last pooled connection.
        await using var cleanupSource = NpgsqlDataSource.Create(config.ConnectionString);
        Task<CleanupPhase?>? pending = null;
        var lastCleanup = Stopwatch.GetTimestamp();
        CleanupPhase? phase = null;
        try
        {
            while (!shutdown.IsCancellationRequested)
            {
                try
                {
                    using var timeout = Timeout();
                    await using var connection = await Open(dataSource, timeout.Token);
                    var (now, revision) = await ReadClock(connection, null, timeout.Token);
                    var started = Stopwatch.GetTimestamp();
                    await Task.Delay(TimeSpan.FromSeconds(1), shutdown.Token);
                    using var checkTimeout = Timeout();
                    var (_, currentRevision) = await ReadClock(
                        connection,
                        null,
                        checkTimeout.Token
                    );
                    if (shutdown.IsCancellationRequested)
                        break;
                    if (revision == currentRevision)
                    {
                        var elapsed =
                            Stopwatch.GetElapsedTime(started).Ticks / TimeSpan.TicksPerMillisecond;
                        var increment = Math.Min(elapsed, 1000);
                        var wall = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                        if (wall > now + increment)
                            increment = Math.Min(increment + 10, wall - now);
                        if (increment > 0 && now <= MaxTime - increment)
                        {
                            using var updateTimeout = Timeout();
                            await using var update = Command(
                                connection,
                                null,
                                $"UPDATE {tables.Clock} SET now_ms=@p1,clock_revision=@p2 WHERE namespace=@p0 AND clock_revision=@p3",
                                config.Namespace,
                                now + increment,
                                revision + 1,
                                revision
                            );
                            await update.ExecuteNonQueryAsync(updateTimeout.Token);
                        }
                    }
                    if (pending is { IsCompleted: true })
                    {
                        var completed = pending;
                        pending = null;
                        phase = await completed;
                    }
                    if (
                        phase is null
                        && Stopwatch.GetElapsedTime(lastCleanup) >= TimeSpan.FromSeconds(60)
                    )
                    {
                        lastCleanup = Stopwatch.GetTimestamp();
                        phase = CleanupPhase.Records;
                    }
                    if (pending is null && phase is { } next && !shutdown.IsCancellationRequested)
                        pending = RunCleanupPage(cleanupSource, next);
                }
                catch (MissingClock)
                {
                    Console.Error.WriteLine("Store clock is missing.");
                    return 3;
                }
                catch (OperationCanceledException) when (shutdown.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception e) when (IsOperationFailure(e))
                {
                    if (shutdown.IsCancellationRequested)
                        break;
                    Console.Error.WriteLine("PostgreSQL Store operation failed.");
                    try
                    {
                        await Task.Delay(TimeSpan.FromSeconds(1), shutdown.Token);
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }
                }
            }
            return 0;
        }
        finally
        {
            if (pending is not null)
                await pending;
        }
    }

    async Task<CleanupPhase?> RunCleanupPage(NpgsqlDataSource source, CleanupPhase phase)
    {
        try
        {
            return await CleanupPage(source, phase);
        }
        catch (Exception e) when (IsOperationFailure(e))
        {
            Console.Error.WriteLine("PostgreSQL Store operation failed.");
            return phase;
        }
    }

    async Task<int> Cleanup()
    {
        CleanupPhase? phase = CleanupPhase.Records;
        while (phase is { } next)
            phase = await CleanupPage(dataSource, next);
        return 0;
    }

    async Task<CleanupPhase?> CleanupPage(NpgsqlDataSource source, CleanupPhase phase)
    {
        using var timeout = Timeout();
        var token = timeout.Token;
        await using var connection = await Open(source, token);
        var (now, _) = await ReadClock(connection, null, token);
        if (phase == CleanupPhase.Records)
            return await CleanupRecordPage(connection, now, token)
                ? CleanupPhase.Records
                : CleanupPhase.Blobs;

        await using var delete = Command(
            connection,
            null,
            $"DELETE FROM {tables.Blobs} WHERE namespace=@p0 AND reference IN (SELECT reference FROM {tables.Blobs} WHERE namespace=@p0 AND expires_ms<=@p1 LIMIT 1000) AND expires_ms<=@p1",
            config.Namespace,
            now
        );
        return await delete.ExecuteNonQueryAsync(token) == 1000 ? CleanupPhase.Blobs : null;
    }

    async Task<bool> CleanupRecordPage(
        NpgsqlConnection connection,
        long now,
        CancellationToken token
    )
    {
        var batch = new List<(byte[] Key, long Version)>();
        await using (
            var find = Command(
                connection,
                null,
                $"SELECT key,version FROM {tables.Records} WHERE namespace=@p0 AND expires_ms<=@p1 ORDER BY expires_ms LIMIT 1000",
                config.Namespace,
                now
            )
        )
        await using (var reader = await find.ExecuteReaderAsync(token))
            while (await reader.ReadAsync(token))
                batch.Add((reader.GetFieldValue<byte[]>(0), reader.GetInt64(1)));
        if (batch.Count == 0)
            return false;
        await using var transaction = await connection.BeginTransactionAsync(token);
        var locks = PostgresqlStorageFormat.OrderedUniqueLocks(
            batch.Select(row => PostgresqlStorageFormat.LockNumber(config.Namespace, row.Key))
        );
        await using (
            var acquire = Command(
                connection,
                transaction,
                PostgresqlStorageFormat.AcquireLocksSql,
                locks
            )
        )
            await acquire.ExecuteNonQueryAsync(token);
        await using (
            var delete = Command(
                connection,
                transaction,
                $"DELETE FROM {tables.Records} AS record USING unnest(@p1::bytea[],@p2::bigint[]) AS expired(key,version) "
                    + "WHERE record.namespace=@p0 AND record.key=expired.key AND record.version=expired.version AND record.expires_ms<=@p3",
                config.Namespace,
                batch.Select(row => row.Key).ToArray(),
                batch.Select(row => row.Version).ToArray(),
                now
            )
        )
            await delete.ExecuteNonQueryAsync(token);
        await transaction.CommitAsync(token);
        return batch.Count == 1000;
    }
}
catch (MissingClock)
{
    Console.Error.WriteLine("Store clock is missing.");
    return 3;
}
catch (Exception e) when (e is NotWritablePrimary || IsOperationFailure(e))
{
    Console.Error.WriteLine("PostgreSQL Store operation failed.");
    return 4;
}

static bool IsOperationFailure(Exception e) =>
    e
        is NpgsqlException
            or IOException
            or TimeoutException
            or OperationCanceledException
            or InvalidOperationException
            or System.Net.Sockets.SocketException;

internal enum CleanupPhase
{
    Records,
    Blobs,
}

internal sealed record Config
{
    public string ConnectionString { get; init; } = string.Empty;
    public string Schema { get; init; } = DefaultSchema;
    public string Namespace { get; init; } = string.Empty;
    public long OperationTimeout { get; init; } = DefaultOperationTimeoutMs;
    public string? PasswordFile { get; init; }
}

internal sealed class MissingClock : Exception;

internal sealed class NotWritablePrimary : Exception;
