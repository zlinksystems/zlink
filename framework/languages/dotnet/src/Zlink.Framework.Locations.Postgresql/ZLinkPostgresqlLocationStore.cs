using System.Data;
using System.Text;
using Npgsql;
using Zlink.Framework.Internal;
using Zlink.Framework.LocationProvider;
using static Zlink.Framework.Internal.ZLinkLocationStoreLimits;
using static Zlink.Framework.Internal.ZLinkStoreRetention;
using static Zlink.Framework.Locations.Postgresql.PostgresqlStorageFormat;
using static Zlink.Framework.Locations.Postgresql.PostgresqlStore;

namespace Zlink.Framework.Locations.Postgresql;

public sealed partial class ZLinkPostgresqlLocationStore : IZLinkLocationStore, IAsyncDisposable
{
    private readonly PostgresqlStore store;
    private readonly Func<ZLinkStoreKey, long>? lockNumber;

    public ZLinkPostgresqlLocationStore(ZLinkPostgresqlLocationOptions options)
    {
        store = new(options);
        store.BeforeDispose = CloseSnapshots;
    }

    internal ZLinkPostgresqlLocationStore(
        ZLinkPostgresqlLocationOptions options,
        Func<ZLinkStoreKey, long> lockNumber
    )
        : this(options)
    {
        this.lockNumber = lockNumber;
    }

    public ValueTask DisposeAsync() => store.DisposeAsync();

    public ZLinkPostgresqlLocationStore(Action<ZLinkPostgresqlLocationOptions> configure)
        : this(Configure(configure)) { }

    public ValueTask<ZLinkStoreReadResult> ReadAsync(
        ZLinkStoreKey key,
        CancellationToken cancellationToken = default
    )
    {
        store.CheckDisposed();
        var bytes = Key(key.Value);
        return new(
            store.Run(
                cancellationToken,
                async (connection, token) =>
                {
                    await using var command = Command(
                        connection,
                        null,
                        $"SELECT c.now_ms,r.value,r.version,r.expires_ms FROM {store.Tables.Clock} c LEFT JOIN {store.Tables.Records} r ON r.namespace=c.namespace AND r.key=@p1 WHERE c.namespace=@p0 AND {PrimaryPredicate}",
                        store.Namespace,
                        bytes
                    );
                    await using var reader = await command.ExecuteReaderAsync(token);
                    if (!await reader.ReadAsync(token))
                        throw PrimaryFailure(connection);
                    var now = reader.GetInt64(0);
                    var storeNow = Time(now);
                    var expires = reader.IsDBNull(3)
                        ? (DateTimeOffset?)null
                        : Time(reader.GetInt64(3));
                    if (reader.IsDBNull(1) || (expires is { } time && time <= storeNow))
                        return (ZLinkStoreReadResult)new ZLinkStoreReadResult.Missing(storeNow);
                    var version = reader.GetInt64(2);
                    if (version < 1)
                        throw Failure();
                    var value = reader.GetFieldValue<byte[]>(1);
                    if (value.Length > MaximumSpiValueBytes)
                        throw Failure();
                    return new ZLinkStoreReadResult.Found(
                        new(value, new(Version(version)), expires, storeNow)
                    );
                }
            )
        );
    }

    private sealed record Row(byte[] Value, long Version, long? Expires)
    {
        internal bool Live(long now) => Expires is null || Expires > now;
    }

    public ValueTask<ZLinkStoreWriteResult> WriteAsync(
        ZLinkStoreWriteRequest request,
        CancellationToken cancellationToken = default
    )
    {
        store.CheckDisposed();
        var longestRetention = Validate(request);
        return new(
            store.Run(
                cancellationToken,
                (connection, token) => Write(connection, request, longestRetention, token)
            )
        );
    }

    private static long Validate(ZLinkStoreWriteRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.Conditions is null || request.Mutations is null)
            throw new ArgumentException("Store batch lists are required.");
        var conditions = new HashSet<ZLinkStoreKey>();
        var mutations = new HashSet<ZLinkStoreKey>();
        foreach (var condition in request.Conditions)
        {
            foreach (var key in ZLinkStoreBatchKeys.ForCondition(condition))
            {
                Key(key.Value);
                if (!conditions.Add(key))
                    throw new ArgumentException("Duplicate condition key.");
            }
            if (
                condition is ZLinkStoreCondition.Version version
                && (
                    string.IsNullOrEmpty(version.Expected.Value)
                    || Utf8.GetByteCount(version.Expected.Value) > MaximumVersionBytes
                )
            )
                throw new ArgumentException("Invalid Store version.");
            if (
                condition is ZLinkStoreCondition.Value value
                && value.Expected.Length > MaximumSpiValueBytes
            )
                throw new ArgumentException("Store value exceeds its bound.");
        }
        long longestRetention = 0;
        foreach (var mutation in request.Mutations)
        {
            var key = ZLinkStoreBatchKeys.ForMutation(mutation);
            Key(key.Value);
            if (!mutations.Add(key))
                throw new ArgumentException("Duplicate mutation key.");
            if (mutation is ZLinkStoreMutation.Put put)
            {
                if (put.Bytes.Length > MaximumSpiValueBytes)
                    throw new ArgumentException("Invalid Store value.");
                if (put.Retention is { } retention)
                    longestRetention = Math.Max(longestRetention, ToMilliseconds(retention));
            }
        }
        if (
            conditions.Union(mutations).Count() > MaximumUniqueKeys
            || ZLinkStoreBatchKeys.EncodedBytes(request, conditions, mutations)
                > MaximumEncodedBatchBytes
        )
            throw new ArgumentException("Store batch exceeds its bound.");
        return Expiry(0, longestRetention);
    }

    private async Task<ZLinkStoreWriteResult> Write(
        NpgsqlConnection connection,
        ZLinkStoreWriteRequest request,
        long longestRetention,
        CancellationToken token
    )
    {
        await CheckPrimary(connection, token);
        var keys = request
            .Conditions.SelectMany(ZLinkStoreBatchKeys.ForCondition)
            .Concat(request.Mutations.Select(ZLinkStoreBatchKeys.ForMutation))
            .Distinct()
            .ToArray();
        var locks = LockNumbers(keys);
        while (true)
        {
            token.ThrowIfCancellationRequested();
            await using var transaction = await connection.BeginTransactionAsync(
                IsolationLevel.ReadCommitted,
                token
            );
            if (locks.Length != 0)
            {
                await using var command = Command(
                    connection,
                    transaction,
                    PostgresqlStorageFormat.AcquireLocksSql,
                    locks
                );
                await command.ExecuteNonQueryAsync(token);
            }
            var rows = new Dictionary<ZLinkStoreKey, Row>();
            long now;
            if (keys.Length == 0)
                now = await store.Now(connection, transaction, token);
            else
            {
                var sql = new StringBuilder("WITH keys(key) AS (VALUES ");
                for (var i = 0; i < keys.Length; i++)
                {
                    if (i != 0)
                        sql.Append(',');
                    sql.Append("(@p").Append(i + 1).Append("::bytea)");
                }
                sql.Append(
                    $") SELECT c.now_ms,k.key,r.value,r.version,r.expires_ms FROM {store.Tables.Clock} c CROSS JOIN keys k LEFT JOIN {store.Tables.Records} r ON r.namespace=c.namespace AND r.key=k.key WHERE c.namespace=@p0"
                );
                var args = new object[keys.Length + 1];
                args[0] = store.Namespace;
                for (var i = 0; i < keys.Length; i++)
                    args[i + 1] = Key(keys[i].Value);
                await using var command = Command(connection, transaction, sql.ToString(), args);
                await using var reader = await command.ExecuteReaderAsync(token);
                long? observed = null;
                while (await reader.ReadAsync(token))
                {
                    observed = reader.GetInt64(0);
                    if (reader.IsDBNull(2))
                        continue;
                    var version = reader.GetInt64(3);
                    if (version < 1)
                        throw Failure();
                    long? expiry = reader.IsDBNull(4) ? null : reader.GetInt64(4);
                    if (expiry is { } value)
                        Time(value);
                    rows.Add(
                        new(Utf8.GetString(reader.GetFieldValue<byte[]>(1))),
                        new(reader.GetFieldValue<byte[]>(2), version, expiry)
                    );
                }
                now = observed ?? throw Failure();
                Time(now);
            }
            _ = Expiry(now, longestRetention);
            var storeNow = Time(now);
            Row? Live(ZLinkStoreKey key) =>
                rows.TryGetValue(key, out var row) && row.Live(now) ? row : null;
            ReadOnlyMemory<byte>? Counter(ZLinkStoreKey key)
            {
                var row = Live(key);
                return row is null ? (ReadOnlyMemory<byte>?)null : row.Value.AsMemory();
            }
            foreach (var condition in request.Conditions)
            {
                if (condition is ZLinkStoreCondition.SumAtMost sum)
                {
                    if (!ZLinkStoreCounter.TrySumWithinLimit(sum, Counter, out var within))
                        return new ZLinkStoreWriteResult.Corrupt(storeNow);
                    if (!within)
                        return new ZLinkStoreWriteResult.Conflict(storeNow);
                    continue;
                }
                var row = Live(ZLinkStoreBatchKeys.ForCondition(condition)[0]);
                var matches = condition switch
                {
                    ZLinkStoreCondition.Missing => row is null,
                    ZLinkStoreCondition.Version version => row is not null
                        && version.Expected.Value == Version(row.Version),
                    ZLinkStoreCondition.Value value => row is not null
                        && row.Value.AsSpan().SequenceEqual(value.Expected.Span),
                    _ => false,
                };
                if (!matches)
                    return new ZLinkStoreWriteResult.Conflict(storeNow);
            }
            var versions = new Dictionary<ZLinkStoreKey, ZLinkStoreVersion>();
            var putKeys = new List<byte[]>();
            var putValues = new List<byte[]>();
            var putExpiries = new List<long>();
            var deleteKeys = new List<byte[]>();
            foreach (var mutation in request.Mutations)
            {
                var key = ZLinkStoreBatchKeys.ForMutation(mutation);
                var put = mutation as ZLinkStoreMutation.Put;
                if (
                    mutation is ZLinkStoreMutation.Add add
                    && !ZLinkStoreCounter.TryAdd(add, Counter(key), out put)
                )
                    return new ZLinkStoreWriteResult.Corrupt(storeNow);
                if (put is not null)
                {
                    putKeys.Add(Key(key.Value));
                    putValues.Add(put.Bytes.ToArray());
                    putExpiries.Add(
                        put.Retention is { } retention ? now + ToMilliseconds(retention) : -1
                    );
                }
                else
                    deleteKeys.Add(Key(key.Value));
            }
            if (putKeys.Count != 0)
            {
                await using var command = Command(
                    connection,
                    transaction,
                    $"INSERT INTO {store.Tables.Records}(namespace,key,value,version,expires_ms) "
                        + "SELECT @p0,key,value,nextval(@p4::regclass),NULLIF(expiry,-1) "
                        + "FROM unnest(@p1::bytea[],@p2::bytea[],@p3::bigint[]) AS input(key,value,expiry) "
                        + "ON CONFLICT(namespace,key) DO UPDATE SET value=EXCLUDED.value,version=EXCLUDED.version,expires_ms=EXCLUDED.expires_ms RETURNING key,version",
                    store.Namespace,
                    putKeys.ToArray(),
                    putValues.ToArray(),
                    putExpiries.ToArray(),
                    store.Tables.Versions
                );
                await using var reader = await command.ExecuteReaderAsync(token);
                while (await reader.ReadAsync(token))
                    versions.Add(
                        new(Utf8.GetString(reader.GetFieldValue<byte[]>(0))),
                        new(Version(reader.GetInt64(1)))
                    );
                if (versions.Count != putKeys.Count)
                    throw Failure();
            }
            if (deleteKeys.Count != 0)
            {
                await using var command = Command(
                    connection,
                    transaction,
                    $"DELETE FROM {store.Tables.Records} WHERE namespace=@p0 AND key=ANY(@p1::bytea[])",
                    store.Namespace,
                    deleteKeys.ToArray()
                );
                await command.ExecuteNonQueryAsync(token);
            }
            var appliedNow = await store.Now(connection, transaction, token, share: true);
            if (
                request.Conditions.Any(condition =>
                    condition is ZLinkStoreCondition.Version or ZLinkStoreCondition.Value
                    && Live(ZLinkStoreBatchKeys.ForCondition(condition)[0])?.Expires is { } expiry
                    && expiry <= appliedNow
                )
            )
                continue;
            await transaction.CommitAsync(token);
            return new ZLinkStoreWriteResult.Applied(versions, storeNow);
        }
    }

    internal long[] LockNumbers(IEnumerable<ZLinkStoreKey> keys) =>
        PostgresqlStorageFormat.OrderedUniqueLocks(
            keys.Select(key =>
                lockNumber is null
                    ? PostgresqlStorageFormat.LockNumber(store.Namespace, Key(key.Value))
                    : lockNumber(key)
            )
        );
}
