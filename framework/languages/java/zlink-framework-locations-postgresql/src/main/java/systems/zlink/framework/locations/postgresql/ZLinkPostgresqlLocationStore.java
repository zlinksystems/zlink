package systems.zlink.framework.locations.postgresql;

import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.*;
import static systems.zlink.framework.locations.postgresql.PostgresqlStorageFormat.*;
import static systems.zlink.framework.locations.postgresql.PostgresqlStore.PRIMARY;
import static systems.zlink.framework.locations.postgresql.PostgresqlStore.failure;

import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.BatchRetention;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.ToLongFunction;

public final class ZLinkPostgresqlLocationStore implements ZLinkLocationStore, AutoCloseable {
    private final PostgresqlStore store;
    private final PostgresqlScan scan;
    private final ToLongFunction<ZLinkStoreKey> lockNumber;

    public ZLinkPostgresqlLocationStore(ZLinkPostgresqlLocationOptions options) {
        this(options, null);
    }

    ZLinkPostgresqlLocationStore(
            ZLinkPostgresqlLocationOptions options, ToLongFunction<ZLinkStoreKey> lockNumber) {
        this(options, lockNumber, System::nanoTime, task -> {});
    }

    ZLinkPostgresqlLocationStore(
            ZLinkPostgresqlLocationOptions options,
            ToLongFunction<ZLinkStoreKey> lockNumber,
            LongSupplier monotonicNanos,
            Consumer<Runnable> expiryScheduled) {
        store = new PostgresqlStore(options, this::clearSnapshots);
        scan = new PostgresqlScan(store, monotonicNanos, expiryScheduled);
        this.lockNumber =
                lockNumber == null
                        ? key -> lockNumber(store.namespaceBytes, validateKey(key))
                        : lockNumber;
    }

    @Override
    public CompletionStage<ZLinkStoreReadResult> read(
            ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
        byte[] bytes = validateKey(key);
        return store.run(
                cancellation,
                (operation, connection) ->
                        operation.query(
                                connection,
                                "SELECT c.now_ms,r.value,r.version,r.expires_ms FROM "
                                        + store.clock
                                        + " c LEFT JOIN "
                                        + store.records
                                        + " r ON r.namespace=c.namespace AND r.key=? WHERE"
                                        + " c.namespace=? AND "
                                        + PRIMARY,
                                rows -> {
                                    if (!rows.next()) throw failure();
                                    Instant now = time(rows.getLong(1));
                                    byte[] value = rows.getBytes(2);
                                    Long expiry = rows.getObject(4, Long.class);
                                    Instant expiresAt = expiry == null ? null : time(expiry);
                                    if (value == null
                                            || expiresAt != null && !expiresAt.isAfter(now)) {
                                        return new ZLinkStoreReadMissing(now);
                                    }
                                    if (value.length > MAXIMUM_VALUE_BYTES) throw failure();
                                    return new ZLinkStoreReadFound(
                                            new ZLinkStoreValue(
                                                    value,
                                                    new ZLinkStoreVersion(version(rows.getLong(3))),
                                                    expiresAt,
                                                    now));
                                },
                                bytes,
                                store.namespace));
    }

    @Override
    public CompletionStage<ZLinkStoreWriteResult> write(
            ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
        var keys = validateWrite(request);
        var retention = BatchRetention.normalize(request.mutations());
        return store.run(
                cancellation,
                (operation, connection) -> write(operation, connection, request, keys, retention));
    }

    private record Row(byte[] value, String version, Long expiry) {
        boolean live(long now) {
            return expiry == null || expiry > now;
        }
    }

    private record Observation(long now, Map<ZLinkStoreKey, Row> rows) {
        Row live(ZLinkStoreKey key) {
            var row = rows.get(key);
            return row != null && row.live(now) ? row : null;
        }

        byte[] counter(ZLinkStoreKey key) {
            var row = live(key);
            return row == null ? null : row.value();
        }
    }

    private ZLinkStoreWriteResult write(
            PostgresqlStore.Operation operation,
            Connection connection,
            ZLinkStoreWriteRequest request,
            Set<ZLinkStoreKey> keys,
            BatchRetention retention)
            throws IOException, SQLException {
        store.checkPrimary(operation, connection);
        long[] locks = keys.stream().mapToLong(lockNumber).distinct().sorted().toArray();
        PostgresqlStore.beginWrite(connection);
        while (true) {
            if (locks.length != 0) {
                operation.query(connection, ACQUIRE_LOCKS, rows -> null, (Object) locks);
            }
            var observed = observe(operation, connection, keys);
            var now = time(observed.now());
            retention.validateAt(observed.now());
            for (var condition : request.conditions()) {
                try {
                    if (!matches(condition, observed)) return new ZLinkStoreWriteConflict(now);
                } catch (ArithmeticException corrupt) {
                    return new ZLinkStoreWriteCorrupt(now);
                }
            }

            var putKeys = new ArrayList<byte[]>();
            var putValues = new ArrayList<byte[]>();
            var mutations = request.mutations();
            long[] putExpiries = null;
            var deleteKeys = new ArrayList<byte[]>();
            for (int index = 0; index < mutations.size(); index++) {
                var mutation = mutations.get(index);
                var key = mutation.key();
                byte[] bytes = validateKey(key);
                if (mutation instanceof ZLinkStoreDelete) {
                    deleteKeys.add(bytes);
                    continue;
                }
                ZLinkStorePut put;
                try {
                    put =
                            mutation instanceof ZLinkStoreAdd add
                                    ? add.resolve(observed.counter(key))
                                    : (ZLinkStorePut) mutation;
                } catch (ArithmeticException corrupt) {
                    return new ZLinkStoreWriteCorrupt(now);
                }
                if (putExpiries == null) putExpiries = new long[mutations.size()];
                putExpiries[putKeys.size()] = retention.expiryAt(index, observed.now(), -1);
                putKeys.add(bytes);
                putValues.add(put.bytes());
            }

            Map<ZLinkStoreKey, ZLinkStoreVersion> versions = new HashMap<>();
            if (!putKeys.isEmpty()) {
                operation.query(
                        connection,
                        "INSERT INTO "
                                + store.records
                                + "(namespace,key,value,version,expires_ms) SELECT"
                                + " ?,key,value,nextval(?::regclass),NULLIF(expiry,-1) FROM"
                                + " unnest(?::bytea[],?::bytea[],?::bigint[]) AS"
                                + " input(key,value,expiry) ON CONFLICT(namespace,key) DO UPDATE"
                                + " SET value=EXCLUDED.value,version=EXCLUDED.version,expires_ms=EXCLUDED.expires_ms"
                                + " RETURNING key,version",
                        rows -> {
                            while (rows.next()) {
                                versions.put(
                                        new ZLinkStoreKey(decodeKey(rows.getBytes(1))),
                                        new ZLinkStoreVersion(version(rows.getLong(2))));
                            }
                            return null;
                        },
                        store.namespace,
                        store.versions,
                        putKeys.toArray(byte[][]::new),
                        putValues.toArray(byte[][]::new),
                        deleteKeys.isEmpty()
                                ? putExpiries
                                : Arrays.copyOf(putExpiries, putKeys.size()));
                if (versions.size() != putKeys.size()) throw failure();
            }
            if (!deleteKeys.isEmpty()) {
                operation.execute(
                        connection,
                        "DELETE FROM "
                                + store.records
                                + " WHERE namespace=? AND key=ANY(?::bytea[])",
                        store.namespace,
                        deleteKeys.toArray(byte[][]::new));
            }
            long appliedNow = store.now(operation, connection, true, false);
            if (request.conditions().stream()
                    .anyMatch(condition -> expiryPassed(condition, observed, appliedNow))) {
                operation.execute(connection, "ROLLBACK");
                operation.retry();
                continue;
            }
            operation.execute(connection, "COMMIT");
            return new ZLinkStoreWriteApplied(versions, now);
        }
    }

    private Observation observe(
            PostgresqlStore.Operation operation, Connection connection, Set<ZLinkStoreKey> keys)
            throws IOException, SQLException {
        if (keys.isEmpty())
            return new Observation(store.now(operation, connection, false, false), Map.of());
        var sql = new StringBuilder("WITH keys(key) AS (VALUES ");
        var args = new Object[keys.size() + 1];
        int position = 0;
        for (var key : keys) {
            if (position > 0) sql.append(',');
            sql.append("(?::bytea)");
            args[position++] = validateKey(key);
        }
        args[position] = store.namespace;
        sql.append(") SELECT c.now_ms,k.key,r.value,r.version,r.expires_ms FROM ")
                .append(store.clock)
                .append(" c CROSS JOIN keys k LEFT JOIN ")
                .append(store.records)
                .append(" r ON r.namespace=c.namespace AND r.key=k.key WHERE c.namespace=?");
        return operation.query(
                connection,
                sql.toString(),
                rows -> {
                    if (!rows.next()) throw failure();
                    long now = rows.getLong(1);
                    var records = new HashMap<ZLinkStoreKey, Row>();
                    do {
                        var value = rows.getBytes(3);
                        if (value == null) continue;
                        if (value.length > MAXIMUM_VALUE_BYTES) throw failure();
                        Long expiry = rows.getObject(5, Long.class);
                        if (expiry != null) time(expiry);
                        records.put(
                                new ZLinkStoreKey(decodeKey(rows.getBytes(2))),
                                new Row(value, version(rows.getLong(4)), expiry));
                    } while (rows.next());
                    return new Observation(now, records);
                },
                args);
    }

    private static boolean matches(ZLinkStoreCondition condition, Observation observed) {
        return switch (condition) {
            case ZLinkStoreMissingCondition missing -> observed.live(missing.key()) == null;
            case ZLinkStoreVersionCondition version -> {
                var row = observed.live(version.key());
                yield row != null && row.version().equals(version.expected().value());
            }
            case ZLinkStoreValueCondition value ->
                    Arrays.equals(observed.counter(value.key()), value.expected());
            case ZLinkStoreSumAtMostCondition sum -> sum.matches(observed::counter);
        };
    }

    private static boolean expiryPassed(
            ZLinkStoreCondition condition, Observation observed, long appliedNow) {
        if (!(condition instanceof ZLinkStoreVersionCondition
                || condition instanceof ZLinkStoreValueCondition)) return false;
        var row = observed.live(condition.keys().getFirst());
        return row.expiry() != null && row.expiry() <= appliedNow;
    }

    @Override
    public CompletionStage<ZLinkStoreScanResult> scan(
            ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
        return scan.scan(request, cancellation);
    }

    @Override
    public void close() {
        store.close();
    }

    private void clearSnapshots() {
        scan.clearSnapshots();
    }
}
