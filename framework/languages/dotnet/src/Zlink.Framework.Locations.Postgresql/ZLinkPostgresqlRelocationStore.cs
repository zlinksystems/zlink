using Npgsql;
using Zlink.Framework.LocationProvider;
using static Zlink.Framework.Locations.Postgresql.PostgresqlStorageFormat;
using static Zlink.Framework.Locations.Postgresql.PostgresqlStore;

namespace Zlink.Framework.Locations.Postgresql;

public sealed class ZLinkPostgresqlRelocationStore : IZLinkRelocationStore, IAsyncDisposable
{
    private const int MaximumBlobSize = 64 * 1024 * 1024 + 23;
    private readonly PostgresqlStore store;

    public ZLinkPostgresqlRelocationStore(ZLinkPostgresqlLocationOptions options)
    {
        store = new(options);
    }

    public ValueTask DisposeAsync() => store.DisposeAsync();

    public ZLinkPostgresqlRelocationStore(Action<ZLinkPostgresqlLocationOptions> configure)
        : this(Configure(configure)) { }

    public ValueTask<ZLinkBlobPutResult> PutAsync(
        ZLinkBlobReference reference,
        ReadOnlyMemory<byte> payload,
        TimeSpan retention,
        CancellationToken cancellationToken = default
    )
    {
        store.CheckDisposed();
        var key = Key(reference.Value, 4096);
        if (payload.Length > MaximumBlobSize)
            throw new ArgumentException("Relocation blob exceeds its bound.");
        if (retention <= TimeSpan.Zero)
            throw new ArgumentException("Retention must be positive.");
        return new(
            store.Run(
                cancellationToken,
                (connection, token) => Put(connection, key, payload.ToArray(), retention, token)
            )
        );
    }

    private async Task<ZLinkBlobPutResult> Put(
        NpgsqlConnection connection,
        byte[] key,
        byte[] payload,
        TimeSpan retention,
        CancellationToken token
    )
    {
        while (true)
        {
            token.ThrowIfCancellationRequested();
            await using var transaction = await connection.BeginTransactionAsync(token);
            var now = await store.Now(connection, transaction, token, checkPrimary: true);
            var expires = Expiry(now, retention);
            await using (
                var insert = Command(
                    connection,
                    transaction,
                    $"INSERT INTO {store.Tables.Blobs}(namespace,reference,payload,expires_ms) VALUES(@p0,@p1,@p2,@p3) ON CONFLICT DO NOTHING",
                    store.Namespace,
                    key,
                    payload,
                    expires
                )
            )
            {
                if (await insert.ExecuteNonQueryAsync(token) == 1)
                {
                    await transaction.CommitAsync(token);
                    return new ZLinkBlobPutResult.Stored(Time(expires), Time(now));
                }
            }
            byte[] existing;
            long originalExpiry;
            await using (
                var query = Command(
                    connection,
                    transaction,
                    $"SELECT payload,expires_ms FROM {store.Tables.Blobs} WHERE namespace=@p0 AND reference=@p1 FOR UPDATE",
                    store.Namespace,
                    key
                )
            )
            await using (var reader = await query.ExecuteReaderAsync(token))
            {
                if (!await reader.ReadAsync(token))
                    continue;
                existing = reader.GetFieldValue<byte[]>(0);
                originalExpiry = reader.GetInt64(1);
                Time(originalExpiry);
            }
            if (originalExpiry > now && !existing.AsSpan().SequenceEqual(payload))
                return new ZLinkBlobPutResult.Conflict(Time(now));
            if (originalExpiry <= now)
            {
                await using var update = Command(
                    connection,
                    transaction,
                    $"UPDATE {store.Tables.Blobs} SET payload=@p2,expires_ms=@p3 WHERE namespace=@p0 AND reference=@p1",
                    store.Namespace,
                    key,
                    payload,
                    expires
                );
                await update.ExecuteNonQueryAsync(token);
            }
            else
            {
                await using var update = Command(
                    connection,
                    transaction,
                    $"UPDATE {store.Tables.Blobs} SET expires_ms=@p2 WHERE namespace=@p0 AND reference=@p1",
                    store.Namespace,
                    key,
                    expires
                );
                await update.ExecuteNonQueryAsync(token);
            }
            if (
                originalExpiry > now
                && await store.Now(connection, transaction, token, share: true) >= originalExpiry
            )
                continue;
            await transaction.CommitAsync(token);
            return originalExpiry <= now
                ? new ZLinkBlobPutResult.Stored(Time(expires), Time(now))
                : new ZLinkBlobPutResult.AlreadyStored(Time(expires), Time(now));
        }
    }

    public ValueTask<ZLinkBlobReadResult> ReadAsync(
        ZLinkBlobReference reference,
        CancellationToken cancellationToken = default
    )
    {
        store.CheckDisposed();
        var key = Key(reference.Value, 4096);
        return new(
            store.Run(
                cancellationToken,
                async (connection, token) =>
                {
                    await using var transaction = await connection.BeginTransactionAsync(token);
                    await using var command = Command(
                        connection,
                        transaction,
                        $"SELECT c.now_ms,b.payload,b.expires_ms FROM {store.Tables.Clock} c LEFT JOIN {store.Tables.Blobs} b ON b.namespace=c.namespace AND b.reference=@p1 WHERE c.namespace=@p0 AND {PrimaryPredicate}",
                        store.Namespace,
                        key
                    );
                    await using var reader = await command.ExecuteReaderAsync(token);
                    if (!await reader.ReadAsync(token))
                        throw PrimaryFailure(connection);
                    var now = reader.GetInt64(0);
                    var storeNow = Time(now);
                    var expiry = reader.IsDBNull(2)
                        ? (DateTimeOffset?)null
                        : Time(reader.GetInt64(2));
                    if (reader.IsDBNull(1) || expiry is null || expiry <= storeNow)
                        return (ZLinkBlobReadResult)new ZLinkBlobReadResult.Missing(storeNow);
                    var value = reader.GetFieldValue<byte[]>(1);
                    if (value.Length > MaximumBlobSize)
                        throw Failure();
                    return new ZLinkBlobReadResult.Found(value, expiry.Value, storeNow);
                }
            )
        );
    }

    public ValueTask<ZLinkBlobRenewResult> RenewAsync(
        ZLinkBlobReference reference,
        TimeSpan retention,
        CancellationToken cancellationToken = default
    )
    {
        store.CheckDisposed();
        var key = Key(reference.Value, 4096);
        if (retention <= TimeSpan.Zero)
            throw new ArgumentException("Retention must be positive.");
        return new(
            store.Run(
                cancellationToken,
                (connection, token) => Renew(connection, key, retention, token)
            )
        );
    }

    private async Task<ZLinkBlobRenewResult> Renew(
        NpgsqlConnection connection,
        byte[] key,
        TimeSpan retention,
        CancellationToken token
    )
    {
        while (true)
        {
            token.ThrowIfCancellationRequested();
            await using var transaction = await connection.BeginTransactionAsync(token);
            var now = await store.Now(connection, transaction, token, checkPrimary: true);
            long? original = null;
            await using (
                var query = Command(
                    connection,
                    transaction,
                    $"SELECT expires_ms FROM {store.Tables.Blobs} WHERE namespace=@p0 AND reference=@p1 FOR UPDATE",
                    store.Namespace,
                    key
                )
            )
            {
                var result = await query.ExecuteScalarAsync(token);
                if (result is long value)
                    original = value;
            }
            if (original is { } expiryValue)
                Time(expiryValue);
            if (original is null || original <= now)
                return new ZLinkBlobRenewResult.Missing(Time(now));
            var expires = Expiry(now, retention);
            await using (
                var update = Command(
                    connection,
                    transaction,
                    $"UPDATE {store.Tables.Blobs} SET expires_ms=@p2 WHERE namespace=@p0 AND reference=@p1 AND expires_ms>@p3",
                    store.Namespace,
                    key,
                    expires,
                    now
                )
            )
                await update.ExecuteNonQueryAsync(token);
            if (await store.Now(connection, transaction, token, share: true) >= original)
                continue;
            await transaction.CommitAsync(token);
            return new ZLinkBlobRenewResult.Renewed(Time(expires), Time(now));
        }
    }

    public ValueTask DeleteAsync(
        ZLinkBlobReference reference,
        CancellationToken cancellationToken = default
    )
    {
        store.CheckDisposed();
        var key = Key(reference.Value, 4096);
        return new(
            store.Run(
                cancellationToken,
                async (connection, token) =>
                {
                    await using var transaction = await connection.BeginTransactionAsync(token);
                    _ = await store.Now(connection, transaction, token, checkPrimary: true);
                    await using var command = Command(
                        connection,
                        transaction,
                        $"DELETE FROM {store.Tables.Blobs} WHERE namespace=@p0 AND reference=@p1",
                        store.Namespace,
                        key
                    );
                    await command.ExecuteNonQueryAsync(token);
                    await transaction.CommitAsync(token);
                    return true;
                }
            )
        );
    }
}
