using System.Diagnostics;
using System.Globalization;
using System.Text;
using Npgsql;
using Zlink.Framework.LocationProvider;

namespace Zlink.Framework.Locations.Postgresql;

public sealed class ZLinkPostgresqlLocationOptions
{
    public string ConnectionString { get; set; } = string.Empty;
    public string Schema { get; set; } = "zlink";
    public string Namespace { get; set; } = string.Empty;
    public TimeSpan OperationTimeout { get; set; } = TimeSpan.FromSeconds(5);
}

internal sealed class PostgresqlStore : IAsyncDisposable
{
    internal const long MaxTime = PostgresqlStorageFormat.MaxTime;
    internal const int MaxPageBytes = 4 * 1024 * 1024;
    internal static readonly UTF8Encoding Utf8 = PostgresqlStorageFormat.Utf8;
    internal readonly NpgsqlDataSource Source;
    internal readonly string Namespace;
    internal readonly string Schema;
    private readonly TimeSpan timeout;
    private readonly object lifetime = new();
    private int active;
    private TaskCompletionSource? drained;
    private Task? disposal;
    internal Func<Task>? BeforeDispose;

    internal PostgresqlStore(ZLinkPostgresqlLocationOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        int namespaceBytes;
        try
        {
            namespaceBytes = Utf8.GetByteCount(options.Namespace);
            _ = Utf8.GetByteCount(options.Schema);
        }
        catch (EncoderFallbackException e)
        {
            throw new ArgumentException(
                "Invalid PostgreSQL Store option encoding.",
                nameof(options),
                e
            );
        }
        if (
            string.IsNullOrWhiteSpace(options.ConnectionString)
            || string.IsNullOrEmpty(options.Namespace)
            || options.Namespace.Contains('\0')
            || namespaceBytes > 64
            || string.IsNullOrEmpty(options.Schema)
            || options.Schema.Contains('\0')
            || options.OperationTimeout <= TimeSpan.Zero
        )
            throw new ArgumentException("Invalid PostgreSQL Store options.", nameof(options));
        try
        {
            Source = NpgsqlDataSource.Create(options.ConnectionString);
        }
        catch (Exception e) when (e is ArgumentException or NpgsqlException)
        {
            throw new ArgumentException(
                "Invalid PostgreSQL connection string.",
                nameof(options),
                e
            );
        }
        Namespace = options.Namespace;
        Schema = "\"" + options.Schema.Replace("\"", "\"\"") + "\"";
        timeout = options.OperationTimeout;
    }

    internal static ZLinkPostgresqlLocationOptions Configure(
        Action<ZLinkPostgresqlLocationOptions> configure
    )
    {
        ArgumentNullException.ThrowIfNull(configure);
        var options = new ZLinkPostgresqlLocationOptions();
        configure(options);
        return options;
    }

    internal void CheckDisposed()
    {
        lock (lifetime)
            ObjectDisposedException.ThrowIf(disposal is not null, this);
    }

    internal static IOException Failure() => new("PostgreSQL Store failure.");

    internal static IOException PrimaryFailure(NpgsqlConnection connection)
    {
        Discard(connection);
        return Failure();
    }

    internal static void Discard(NpgsqlConnection connection) =>
        NpgsqlConnection.ClearPool(connection);

    internal static async Task CheckPrimary(NpgsqlConnection connection, CancellationToken token)
    {
        await using var command = Command(connection, null, "SELECT " + PrimaryPredicate);
        if (await command.ExecuteScalarAsync(token) is not true)
            throw PrimaryFailure(connection);
    }

    internal static string Version(long value) =>
        "p1:" + value.ToString(CultureInfo.InvariantCulture);

    internal static DateTimeOffset Time(long value) =>
        value is >= 0 and <= MaxTime
            ? DateTimeOffset.FromUnixTimeMilliseconds(value)
            : throw Failure();

    internal static long Expiry(long now, TimeSpan retention)
    {
        var milliseconds = Zlink.Framework.Internal.ZLinkStoreRetention.ToMilliseconds(retention);
        if (milliseconds > MaxTime - now)
            throw new ArgumentException("Store expiry exceeds its range.");
        return now + milliseconds;
    }

    internal static byte[] Key(string value, int maximum = 1024, bool empty = false)
    {
        if (value is null)
            throw new ArgumentException("Store key is required.");
        byte[] bytes;
        try
        {
            bytes = Utf8.GetBytes(value);
        }
        catch (EncoderFallbackException e)
        {
            throw new ArgumentException("Invalid Store key encoding.", e);
        }
        if (bytes.Length > maximum || (!empty && bytes.Length == 0))
            throw new ArgumentException("Invalid Store key length.");
        return bytes;
    }

    internal Task<T> Run<T>(
        CancellationToken cancellationToken,
        Func<NpgsqlConnection, CancellationToken, Task<T>> work
    ) =>
        RunOperation(
            cancellationToken,
            async token =>
            {
                await using var connection = await Source.OpenConnectionAsync(token);
                return await work(connection, token);
            }
        );

    internal async Task<T> RunOperation<T>(
        CancellationToken cancellationToken,
        Func<CancellationToken, Task<T>> work
    )
    {
        lock (lifetime)
        {
            ObjectDisposedException.ThrowIf(disposal is not null, this);
            cancellationToken.ThrowIfCancellationRequested();
            active++;
        }
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        if (timeout.Ticks <= TimeSpan.FromMilliseconds(int.MaxValue).Ticks)
            deadline.CancelAfter(timeout);
        try
        {
            var result = await work(deadline.Token);
            deadline.Token.ThrowIfCancellationRequested();
            return result;
        }
        catch (Exception e)
            when (e is NpgsqlException or TimeoutException or System.Net.Sockets.SocketException
                || e is OperationCanceledException && !cancellationToken.IsCancellationRequested
            )
        {
            throw Failure();
        }
        finally
        {
            lock (lifetime)
                if (--active == 0)
                    drained?.TrySetResult();
        }
    }

    internal static NpgsqlCommand Command(
        NpgsqlConnection connection,
        NpgsqlTransaction? transaction,
        string sql,
        params object[] args
    )
    {
        var command = new NpgsqlCommand(sql, connection, transaction) { CommandTimeout = 0 };
        for (var i = 0; i < args.Length; i++)
            command.Parameters.AddWithValue("p" + i, args[i]);
        return command;
    }

    internal string Clock => Schema + ".zlink_store_clock";
    internal string Records => Schema + ".zlink_location_record";
    internal string Blobs => Schema + ".zlink_relocation_blob";
    internal string Versions => Schema + ".zlink_location_version";
    internal const string PrimaryPredicate =
        "NOT pg_is_in_recovery() AND current_setting('transaction_read_only')='off'";

    internal async Task<long> Now(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        CancellationToken token,
        bool share = false,
        bool checkPrimary = false
    )
    {
        await using var command = Command(
            connection,
            transaction,
            $"SELECT now_ms FROM {Clock} WHERE namespace=@p0"
                + (checkPrimary ? $" AND {PrimaryPredicate}" : "")
                + (share ? " FOR SHARE" : ""),
            Namespace
        );
        var value = await command.ExecuteScalarAsync(token);
        return value is long now
            ? (Time(now), now).Item2
            : throw (checkPrimary ? PrimaryFailure(connection) : Failure());
    }

    public ValueTask DisposeAsync()
    {
        lock (lifetime)
        {
            if (disposal is not null)
                return new(disposal);
            drained = new(TaskCreationOptions.RunContinuationsAsynchronously);
            if (active == 0)
                drained.SetResult();
            disposal = DisposeAfter(drained.Task);
            return new(disposal);
        }
    }

    private async Task DisposeAfter(Task pending)
    {
        await pending;
        if (BeforeDispose is { } cleanup)
            await cleanup();
        await Source.DisposeAsync();
    }
}
