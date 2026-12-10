using System.Data;
using System.Diagnostics;
using System.Text;
using Npgsql;
using Zlink.Framework.LocationProvider;
using static Zlink.Framework.Internal.ZLinkLocationStoreLimits;
using static Zlink.Framework.Locations.Postgresql.PostgresqlStorageFormat;
using static Zlink.Framework.Locations.Postgresql.PostgresqlStore;

namespace Zlink.Framework.Locations.Postgresql;

public sealed partial class ZLinkPostgresqlLocationStore
{
    private static readonly TimeSpan SnapshotLifetime = TimeSpan.FromMinutes(5);
    private const int MaxOpenSnapshots = 4;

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
        internal bool Closed;

        internal TimeSpan Remaining => SnapshotLifetime - Stopwatch.GetElapsedTime(Started);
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
        Key(request.Prefix, MaximumKeyBytes, empty: true);
        if (request.Limit is < 1 or > MaximumPageItems)
            throw new ArgumentException("Invalid Store page limit.");
        if (
            request.Cursor is { } cursor
            && (
                string.IsNullOrEmpty(cursor.Value)
                || Utf8.GetByteCount(cursor.Value) > MaximumCursorBytes
            )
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
                if (!snapshots.TryGetValue(id, out snapshot) || snapshot.Prefix != request.Prefix)
                    return new ZLinkStoreScanResult.Expired();
            }
            finally
            {
                scanGate.Release();
            }
        }
        else
        {
            id = Guid.NewGuid().ToString("N");
            snapshot = await OpenSnapshot(id, request.Prefix, started, token);
        }

        await snapshot.Gate.WaitAsync(token);
        try
        {
            if (snapshot.Closed)
                return new ZLinkStoreScanResult.Expired();
            if (snapshot.Remaining <= TimeSpan.Zero)
            {
                await Close(id, snapshot);
                return new ZLinkStoreScanResult.Expired();
            }
            var prefix = Key(request.Prefix, MaximumKeyBytes, empty: true);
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
                    $"SELECT key,value,version,expires_ms FROM {store.Tables.Records} WHERE namespace=@p0 AND key>=@p1 AND key>@p2"
                    + (upper is null ? "" : " AND key<@p3")
                    + (upper is null ? " ORDER BY key LIMIT @p3" : " ORDER BY key LIMIT @p4");
                object[] args = upper is null
                    ? [store.Namespace, prefix, position, request.Limit + 1]
                    : [store.Namespace, prefix, position, upper, request.Limit + 1];
                var rows = 0;
                await using var command = Command(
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
                    if (
                        version < 1
                        || key.Length is < 1 or > MaximumKeyBytes
                        || value.Length > MaximumSpiValueBytes
                    )
                        throw Failure();
                    if (expiry is { } time)
                        Time(time);
                    if (expiry <= snapshot.Now)
                    {
                        position = key;
                        continue;
                    }
                    var itemSize = PageItemSize(key.Length, value.Length);
                    if (
                        selected.Count == request.Limit
                        || size + itemSize > MaximumEncodedPageBytes
                    )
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
            if (snapshot.Remaining <= TimeSpan.Zero)
            {
                await Close(id, snapshot);
                return new ZLinkStoreScanResult.Expired();
            }
            var next = more
                ? new ZLinkStoreScanCursor(id + ":" + Convert.ToBase64String(position))
                : (ZLinkStoreScanCursor?)null;
            if (!more)
                await Close(id, snapshot);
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
            await Close(id, snapshot);
            return new ZLinkStoreScanResult.Expired();
        }
        catch (Exception e) when (e is PostgresException or DecoderFallbackException)
        {
            await Close(id, snapshot);
            throw Failure();
        }
        finally
        {
            snapshot.Gate.Release();
        }
    }

    private async Task<Snapshot> OpenSnapshot(
        string id,
        string prefix,
        long started,
        CancellationToken token
    )
    {
        while (true)
        {
            KeyValuePair<string, Snapshot> stale;
            await scanGate.WaitAsync(token);
            try
            {
                stale = snapshots.FirstOrDefault(pair => pair.Value.Remaining <= TimeSpan.Zero);
                if (stale.Value is null)
                {
                    if (snapshots.Count >= MaxOpenSnapshots)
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
                            var readOnly = Command(
                                connection,
                                transaction,
                                "SET TRANSACTION READ ONLY"
                            )
                        )
                            await readOnly.ExecuteNonQueryAsync(token);
                        var now = await store.Now(connection, transaction, token);
                        var snapshot = new Snapshot(connection, transaction, prefix, now, started);
                        snapshots.Add(id, snapshot);
                        _ = Expire(id, snapshot);
                        return snapshot;
                    }
                    catch
                    {
                        await connection.DisposeAsync();
                        throw;
                    }
                }
            }
            finally
            {
                scanGate.Release();
            }
            await CloseWithGate(stale.Key, stale.Value, token);
        }
    }

    private async Task Expire(string id, Snapshot snapshot)
    {
        var token = snapshot.Expiration.Token;
        try
        {
            var remaining = snapshot.Remaining;
            if (remaining > TimeSpan.Zero)
                await Task.Delay(remaining, token);
            await CloseWithGate(id, snapshot, token);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested) { }
    }

    private async Task CloseWithGate(string id, Snapshot snapshot, CancellationToken token)
    {
        await snapshot.Gate.WaitAsync(token);
        try
        {
            await Close(id, snapshot);
        }
        finally
        {
            snapshot.Gate.Release();
        }
    }

    // The caller holds snapshot.Gate. Keep the slot registered until resources are released.
    private async Task Close(string id, Snapshot snapshot)
    {
        if (snapshot.Closed)
            return;
        snapshot.Closed = true;
        snapshot.Expiration.Cancel();
        try
        {
            await snapshot.Transaction.DisposeAsync();
        }
        finally
        {
            try
            {
                await snapshot.Connection.DisposeAsync();
            }
            finally
            {
                snapshot.Expiration.Dispose();
                await scanGate.WaitAsync();
                try
                {
                    snapshots.Remove(id);
                }
                finally
                {
                    scanGate.Release();
                }
            }
        }
    }

    private async Task CloseSnapshots()
    {
        KeyValuePair<string, Snapshot>[] opened;
        await scanGate.WaitAsync();
        try
        {
            opened = snapshots.ToArray();
        }
        finally
        {
            scanGate.Release();
        }
        foreach (var snapshot in opened)
            await CloseWithGate(snapshot.Key, snapshot.Value, CancellationToken.None);
    }
}
