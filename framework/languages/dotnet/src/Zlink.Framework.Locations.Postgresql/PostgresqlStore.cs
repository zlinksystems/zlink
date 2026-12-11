using System.Diagnostics;
using System.Globalization;
using System.Text;
using Npgsql;
using Zlink.Framework.LocationProvider;
using static Zlink.Framework.Locations.Postgresql.PostgresqlStorageFormat;

namespace Zlink.Framework.Locations.Postgresql;

public sealed class ZLinkPostgresqlLocationOptions
{
    public string ConnectionString { get; set; } = string.Empty;
    public string Schema { get; set; } = DefaultSchema;
    public string Namespace { get; set; } = string.Empty;
    public TimeSpan OperationTimeout { get; set; } =
        TimeSpan.FromMilliseconds(DefaultOperationTimeoutMs);
}

internal sealed class PostgresqlStore : IAsyncDisposable
{
    internal const int MaxPageBytes = 4 * 1024 * 1024;
    internal readonly NpgsqlDataSource Source;
    internal readonly string Namespace;
    internal readonly PostgresqlTables Tables;
    private readonly TimeSpan timeout;
    private readonly object lifetime = new();
    private int active;
    private TaskCompletionSource? drained;
    private Task? disposal;
    internal Func<Task>? BeforeDispose;

    internal PostgresqlStore(ZLinkPostgresqlLocationOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        try
        {
            var connection = ValidateOptions(
                options.ConnectionString,
                options.Schema,
                options.Namespace,
                options.OperationTimeout
            );
            Source = NpgsqlDataSource.Create(connection.ConnectionString);
        }
        catch (Exception e) when (e is ArgumentException or NpgsqlException)
        {
            throw new ArgumentException("Invalid PostgreSQL Store options.", nameof(options), e);
        }
        Namespace = options.Namespace;
        Tables = new(options.Schema);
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
        if (!await IsWritablePrimary(connection, token))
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
            $"SELECT now_ms FROM {Tables.Clock} WHERE namespace=@p0"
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
