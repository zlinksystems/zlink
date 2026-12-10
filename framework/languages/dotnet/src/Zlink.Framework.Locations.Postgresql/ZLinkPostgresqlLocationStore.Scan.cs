using System.Data;
using System.Diagnostics;
using System.Text;
using Npgsql;
using Zlink.Framework.LocationProvider;
using static Zlink.Framework.Locations.Postgresql.PostgresqlStore;

namespace Zlink.Framework.Locations.Postgresql;

public sealed partial class ZLinkPostgresqlLocationStore
{
    private sealed class Snapshot(
        NpgsqlConnection connection,
        NpgsqlTransaction transaction,
        string prefix,
        long now,
        long started
    )
    {
        internal readonly NpgsqlConnection Connection = connection;
        internal readonly NpgsqlTransaction Transaction = transaction;
        internal readonly string Prefix = prefix;
        internal readonly long Now = now;
        internal readonly long Started = started;
        internal readonly SemaphoreSlim Gate = new(1, 1);
        internal readonly CancellationTokenSource Expiration = new();
        internal int Closed;
    }

    private readonly Dictionary<string, Snapshot> snapshots = new();
    private readonly SemaphoreSlim scanGate = new(1, 1);

    public ValueTask<ZLinkStoreScanResult> ScanAsync(
        ZLinkStoreScanRequest request,
        CancellationToken cancellationToken = default
    )
    {
        store.CheckDisposed();
        ArgumentNullException.ThrowIfNull(request);
        Key(request.Prefix, 1024, empty: true);
        if (request.Limit is < 1 or > 1000)
            throw new ArgumentException("Invalid Store page limit.");
        if (
            request.Cursor is { } cursor
            && (string.IsNullOrEmpty(cursor.Value) || Utf8.GetByteCount(cursor.Value) > 4096)
        )
            throw new ArgumentException("Invalid Store cursor.");
        return new(store.RunOperation(cancellationToken, token => Scan(request, token)));
    }

    private async Task<ZLinkStoreScanResult> Scan(
        ZLinkStoreScanRequest request,
        CancellationToken token
    )
    {
        var started = Stopwatch.GetTimestamp();
        var last = Array.Empty<byte>();
        Snapshot? snapshot = null;
        string id;
        if (request.Cursor is { } cursor)
        {
            var split = cursor.Value.IndexOf(':');
            if (split < 0)
                return new ZLinkStoreScanResult.Expired();
            id = cursor.Value[..split];
            try
            {
                last = Convert.FromBase64String(cursor.Value[(split + 1)..]);
            }
            catch (FormatException)
            {
                return new ZLinkStoreScanResult.Expired();
            }
            await scanGate.WaitAsync(token);
            try
            {
                if (
                    !snapshots.TryGetValue(id, out snapshot)
                    || snapshot.Prefix != request.Prefix
                    || Stopwatch.GetElapsedTime(snapshot.Started) >= TimeSpan.FromMinutes(5)
                )
                {
                    if (snapshot is not null)
                    {
                        snapshots.Remove(id);
                        await Close(snapshot);
                    }
                    return new ZLinkStoreScanResult.Expired();
                }
            }
            finally
            {
                scanGate.Release();
            }
        }
        else
        {
            id = Guid.NewGuid().ToString("N");
            await scanGate.WaitAsync(token);
            try
            {
                foreach (
                    var stale in snapshots
                        .Where(pair =>
                            Stopwatch.GetElapsedTime(pair.Value.Started) >= TimeSpan.FromMinutes(5)
                        )
                        .ToArray()
                )
                {
                    snapshots.Remove(stale.Key);
                    await Close(stale.Value);
                }
                if (snapshots.Count >= 4)
                    throw Failure();
                var connection = await store.Source.OpenConnectionAsync(token);
                try
                {
                    await CheckPrimary(connection, token);
                    var transaction = await connection.BeginTransactionAsync(
                        IsolationLevel.RepeatableRead,
                        token
                    );
                    await using (
                        var readOnly = store.Command(
                            connection,
                            transaction,
                            "SET TRANSACTION READ ONLY"
                        )
                    )
                        await readOnly.ExecuteNonQueryAsync(token);
                    var now = await store.Now(connection, transaction, token);
                    snapshot = new(connection, transaction, request.Prefix, now, started);
                    snapshots.Add(id, snapshot);
                    _ = Expire(id, snapshot);
                }
                catch
                {
                    await connection.DisposeAsync();
                    throw;
                }
            }
            finally
            {
                scanGate.Release();
            }
        }
        await snapshot!.Gate.WaitAsync(token);
        try
        {
            await scanGate.WaitAsync(token);
            bool current;
            try
            {
                current =
                    snapshots.TryGetValue(id, out var registered)
                    && ReferenceEquals(registered, snapshot);
            }
            finally
            {
                scanGate.Release();
            }
            if (!current || Stopwatch.GetElapsedTime(snapshot.Started) >= TimeSpan.FromMinutes(5))
                return new ZLinkStoreScanResult.Expired();
            var prefix = Key(request.Prefix, 1024, empty: true);
            var selected = new List<KeyValuePair<ZLinkStoreKey, ZLinkStoreValue>>();
            var size = 0;
            var more = false;
            byte[] position = last;
            byte[]? upper = prefix.ToArray();
            var bound = upper.Length - 1;
            while (bound >= 0 && upper[bound] == byte.MaxValue)
                bound--;
            if (bound < 0)
                upper = null;
            else
            {
                upper = upper[..(bound + 1)];
                upper[bound]++;
            }
            while (true)
            {
                var sql =
                    $"SELECT key,value,version,expires_ms FROM {store.Records} WHERE namespace=@p0 AND key>=@p1 AND key>@p2"
                    + (upper is null ? "" : " AND key<@p3")
                    + (upper is null ? " ORDER BY key LIMIT @p3" : " ORDER BY key LIMIT @p4");
                object[] args = upper is null
                    ? [store.Namespace, prefix, position, request.Limit + 1]
                    : [store.Namespace, prefix, position, upper, request.Limit + 1];
                var rows = 0;
                await using var command = store.Command(
                    snapshot.Connection,
                    snapshot.Transaction,
                    sql,
                    args
                );
                await using var reader = await command.ExecuteReaderAsync(token);
                while (await reader.ReadAsync(token))
                {
                    rows++;
                    var key = reader.GetFieldValue<byte[]>(0);
                    var value = reader.GetFieldValue<byte[]>(1);
                    var version = reader.GetInt64(2);
                    long? expiry = reader.IsDBNull(3) ? null : reader.GetInt64(3);
                    if (version < 1 || key.Length is < 1 or > 1024 || value.Length > 1024 * 1024)
                        throw Failure();
                    if (expiry is { } time)
                        Time(time);
                    if (expiry <= snapshot.Now)
                    {
                        position = key;
                        continue;
                    }
                    var itemSize = key.Length + value.Length + Version(version).Length + 128;
                    if (selected.Count == request.Limit || size + itemSize > MaxPageBytes)
                    {
                        more = true;
                        break;
                    }
                    var name = Utf8.GetString(key);
                    selected.Add(
                        new(
                            new(name),
                            new(
                                value,
                                new(Version(version)),
                                expiry is null ? null : Time(expiry.Value),
                                Time(snapshot.Now)
                            )
                        )
                    );
                    size += itemSize;
                    position = key;
                }
                if (more || rows < request.Limit + 1)
                    break;
            }
            if (Stopwatch.GetElapsedTime(snapshot.Started) >= TimeSpan.FromMinutes(5))
                return new ZLinkStoreScanResult.Expired();
            var next = more
                ? new ZLinkStoreScanCursor(id + ":" + Convert.ToBase64String(position))
                : (ZLinkStoreScanCursor?)null;
            if (!more)
            {
                await scanGate.WaitAsync(token);
                try
                {
                    snapshots.Remove(id);
                }
                finally
                {
                    scanGate.Release();
                }
            }
            return new ZLinkStoreScanResult.Page(new(selected, next, Time(snapshot.Now)));
        }
        catch (Exception e)
            when (e is InvalidOperationException
                || (e is NpgsqlException && e is not PostgresException)
                || (
                    e is PostgresException pg
                    && (
                        pg.SqlState is "57P01" or "57P02" or "57P03" || pg.SqlState.StartsWith("08")
                    )
                )
            )
        {
            await scanGate.WaitAsync(CancellationToken.None);
            try
            {
                snapshots.Remove(id);
            }
            finally
            {
                scanGate.Release();
            }
            return new ZLinkStoreScanResult.Expired();
        }
        catch (Exception e) when (e is PostgresException or DecoderFallbackException)
        {
            await scanGate.WaitAsync(CancellationToken.None);
            try
            {
                snapshots.Remove(id);
            }
            finally
            {
                scanGate.Release();
            }
            throw Failure();
        }
        finally
        {
            snapshot.Gate.Release();
            await scanGate.WaitAsync(CancellationToken.None);
            bool removed;
            try
            {
                removed = !snapshots.ContainsKey(id);
            }
            finally
            {
                scanGate.Release();
            }
            if (removed)
                await Close(snapshot);
        }
    }

    private async Task Expire(string id, Snapshot snapshot)
    {
        try
        {
            var remaining = TimeSpan.FromMinutes(5) - Stopwatch.GetElapsedTime(snapshot.Started);
            if (remaining > TimeSpan.Zero)
                await Task.Delay(remaining, snapshot.Expiration.Token);
            await scanGate.WaitAsync(snapshot.Expiration.Token);
            try
            {
                snapshots.Remove(id);
            }
            finally
            {
                scanGate.Release();
            }
            await snapshot.Gate.WaitAsync(snapshot.Expiration.Token);
            try
            {
                await Close(snapshot);
            }
            finally
            {
                snapshot.Gate.Release();
            }
        }
        catch (OperationCanceledException) { }
    }

    private static async Task Close(Snapshot snapshot)
    {
        if (Interlocked.Exchange(ref snapshot.Closed, 1) != 0)
            return;
        snapshot.Expiration.Cancel();
        await snapshot.Transaction.DisposeAsync();
        await snapshot.Connection.DisposeAsync();
        snapshot.Expiration.Dispose();
    }

    private async Task CloseSnapshots()
    {
        await scanGate.WaitAsync();
        try
        {
            foreach (var snapshot in snapshots.Values)
                await Close(snapshot);
            snapshots.Clear();
        }
        finally
        {
            scanGate.Release();
        }
    }
}
