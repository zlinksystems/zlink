using System.Diagnostics;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using Npgsql;
using Zlink.Framework.Locations.Postgresql;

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
    if (
        string.IsNullOrWhiteSpace(config.ConnectionString)
        || string.IsNullOrEmpty(config.Namespace)
        || PostgresqlStorageFormat.Utf8.GetByteCount(config.Namespace) > 64
        || config.Namespace.Contains('\0')
        || string.IsNullOrEmpty(config.Schema)
        || config.Schema.Contains('\0')
        || config.OperationTimeout <= 0
        || config.OperationTimeout > TimeSpan.MaxValue.Ticks / TimeSpan.TicksPerMillisecond
    )
        throw new ArgumentException();
    var builder = new NpgsqlConnectionStringBuilder(config.ConnectionString);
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
                or NpgsqlException
                or System.Security.SecurityException
    )
{
    Console.Error.WriteLine("Invalid configuration.");
    return 1;
}
var schema = "\"" + config.Schema.Replace("\"", "\"\"") + "\"";
var clock = schema + ".zlink_store_clock";
var records = schema + ".zlink_location_record";
var blobs = schema + ".zlink_relocation_blob";
var versions = schema + ".zlink_location_version";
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

    async Task<NpgsqlConnection> Open(CancellationToken token)
    {
        var connection = await dataSource.OpenConnectionAsync(token);
        try
        {
            await using var command = Command(
                connection,
                null,
                "SELECT pg_is_in_recovery(),current_setting('transaction_read_only')"
            );
            await using var reader = await command.ExecuteReaderAsync(token);
            if (
                !await reader.ReadAsync(token)
                || reader.GetBoolean(0)
                || reader.GetString(1) != "off"
            )
                throw new NotWritablePrimary();
            return connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }
    NpgsqlCommand Command(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string sql,
        params object[] values
    )
    {
        var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = 0 };
        for (var i = 0; i < values.Length; i++)
            command.Parameters.AddWithValue("p" + i, values[i]);
        return command;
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
            $"SELECT now_ms,clock_revision FROM {clock} WHERE namespace=@p0",
            config.Namespace
        );
        await using var reader = await command.ExecuteReaderAsync(token);
        if (!await reader.ReadAsync(token))
            throw new MissingClock();
        var now = reader.GetInt64(0);
        var revision = reader.GetInt64(1);
        if (now is < 0 or > PostgresqlStorageFormat.MaxTime || revision < 0)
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
        await using var connection = await Open(timeout.Token);
        await using var transaction = await connection.BeginTransactionAsync(timeout.Token);
        await using (
            var lockCommand = Command(
                connection,
                transaction,
                "SELECT pg_advisory_xact_lock(hashtextextended(@p0,0))",
                config.Namespace
            )
        )
            await lockCommand.ExecuteNonQueryAsync(timeout.Token);
        await using (
            var ddl = Command(
                connection,
                transaction,
                $"""
                CREATE SCHEMA IF NOT EXISTS {schema};
                CREATE TABLE IF NOT EXISTS {clock}(namespace text PRIMARY KEY,now_ms bigint NOT NULL,clock_revision bigint NOT NULL);
                CREATE TABLE IF NOT EXISTS {records}(namespace text NOT NULL,key bytea NOT NULL,value bytea NOT NULL,version bigint NOT NULL,expires_ms bigint NULL,PRIMARY KEY(namespace,key));
                CREATE INDEX IF NOT EXISTS zlink_location_record_expiry ON {records}(namespace,expires_ms) WHERE expires_ms IS NOT NULL;
                CREATE TABLE IF NOT EXISTS {blobs}(namespace text NOT NULL,reference bytea NOT NULL,payload bytea NOT NULL,expires_ms bigint NOT NULL,PRIMARY KEY(namespace,reference));
                CREATE INDEX IF NOT EXISTS zlink_relocation_blob_expiry ON {blobs}(namespace,expires_ms);
                CREATE SEQUENCE IF NOT EXISTS {versions} AS bigint MINVALUE 1 NO CYCLE;
                """
            )
        )
            await ddl.ExecuteNonQueryAsync(timeout.Token);
        await using (
            var check = Command(
                connection,
                transaction,
                $"SELECT EXISTS(SELECT 1 FROM {clock} WHERE namespace=@p0) OR EXISTS(SELECT 1 FROM {records} WHERE namespace=@p0) OR EXISTS(SELECT 1 FROM {blobs} WHERE namespace=@p0)",
                config.Namespace
            )
        )
            if ((bool)(await check.ExecuteScalarAsync(timeout.Token) ?? true))
                return 2;
        await using (
            var insert = Command(
                connection,
                transaction,
                $"INSERT INTO {clock}(namespace,now_ms,clock_revision) VALUES(@p0,@p1,0)",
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
        var lastCleanup = Stopwatch.GetTimestamp();
        while (!shutdown.IsCancellationRequested)
        {
            try
            {
                using var timeout = Timeout();
                await using var connection = await Open(timeout.Token);
                var (now, revision) = await ReadClock(connection, null, timeout.Token);
                var started = Stopwatch.GetTimestamp();
                await Task.Delay(TimeSpan.FromSeconds(1), shutdown.Token);
                using var checkTimeout = Timeout();
                var (current, currentRevision) = await ReadClock(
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
                    if (increment > 0 && now <= PostgresqlStorageFormat.MaxTime - increment)
                    {
                        using var updateTimeout = Timeout();
                        await using var update = Command(
                            connection,
                            null,
                            $"UPDATE {clock} SET now_ms=@p1,clock_revision=@p2 WHERE namespace=@p0 AND clock_revision=@p3",
                            config.Namespace,
                            now + increment,
                            revision + 1,
                            revision
                        );
                        await update.ExecuteNonQueryAsync(updateTimeout.Token);
                    }
                }
                if (
                    !shutdown.IsCancellationRequested
                    && Stopwatch.GetElapsedTime(lastCleanup) >= TimeSpan.FromSeconds(60)
                )
                {
                    using var cleanupTimeout = Timeout();
                    await CleanupPage(connection, cleanupTimeout.Token);
                    lastCleanup = Stopwatch.GetTimestamp();
                }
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
            catch (Exception e)
                when (e
                        is NpgsqlException
                            or IOException
                            or TimeoutException
                            or OperationCanceledException
                            or InvalidOperationException
                            or System.Net.Sockets.SocketException
                )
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
    async Task<int> Cleanup()
    {
        using var timeout = Timeout();
        await using var connection = await Open(timeout.Token);
        await CleanupPage(connection, timeout.Token);
        return 0;
    }
    async Task CleanupPage(NpgsqlConnection connection, CancellationToken token)
    {
        var (now, _) = await ReadClock(connection, null, token);
        while (true)
        {
            var batch = new List<(byte[] Key, long Version)>();
            await using (
                var find = Command(
                    connection,
                    null,
                    $"SELECT key,version FROM {records} WHERE namespace=@p0 AND expires_ms<=@p1 ORDER BY expires_ms LIMIT 1000",
                    config.Namespace,
                    now
                )
            )
            await using (var reader = await find.ExecuteReaderAsync(token))
                while (await reader.ReadAsync(token))
                    batch.Add((reader.GetFieldValue<byte[]>(0), reader.GetInt64(1)));
            if (batch.Count == 0)
                break;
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
                    $"DELETE FROM {records} AS record USING unnest(@p1::bytea[],@p2::bigint[]) AS expired(key,version) "
                        + "WHERE record.namespace=@p0 AND record.key=expired.key AND record.version=expired.version AND record.expires_ms<=@p3",
                    config.Namespace,
                    batch.Select(row => row.Key).ToArray(),
                    batch.Select(row => row.Version).ToArray(),
                    now
                )
            )
                await delete.ExecuteNonQueryAsync(token);
            await transaction.CommitAsync(token);
            if (batch.Count < 1000)
                break;
        }
        while (true)
        {
            await using var delete = Command(
                connection,
                null,
                $"DELETE FROM {blobs} WHERE namespace=@p0 AND reference IN (SELECT reference FROM {blobs} WHERE namespace=@p0 AND expires_ms<=@p1 LIMIT 1000) AND expires_ms<=@p1",
                config.Namespace,
                now
            );
            if (await delete.ExecuteNonQueryAsync(token) < 1000)
                break;
        }
    }
}
catch (MissingClock)
{
    Console.Error.WriteLine("Store clock is missing.");
    return 3;
}
catch (Exception e)
    when (e
            is NotWritablePrimary
                or NpgsqlException
                or IOException
                or TimeoutException
                or OperationCanceledException
                or InvalidOperationException
                or System.Net.Sockets.SocketException
    )
{
    Console.Error.WriteLine("PostgreSQL Store operation failed.");
    return 4;
}

internal sealed record Config
{
    public string ConnectionString { get; init; } = string.Empty;
    public string Schema { get; init; } = "zlink";
    public string Namespace { get; init; } = string.Empty;
    public long OperationTimeout { get; init; } = 5000;
    public string? PasswordFile { get; init; }
}

internal sealed class MissingClock : Exception;

internal sealed class NotWritablePrimary : Exception;
