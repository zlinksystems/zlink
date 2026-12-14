package systems.zlink.framework.locations.postgresql;

import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.MAX_ENCODED_BLOB_BYTES;
import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.relocationReferenceBytes;
import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.retentionExpiry;
import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.retentionMillis;
import static systems.zlink.framework.locations.postgresql.PostgresqlStorageFormat.*;
import static systems.zlink.framework.locations.postgresql.PostgresqlStore.PRIMARY;
import static systems.zlink.framework.locations.postgresql.PostgresqlStore.failure;

import systems.zlink.framework.locationprovider.*;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.CompletionStage;

public final class ZLinkPostgresqlRelocationStore implements ZLinkRelocationStore, AutoCloseable {
    private final PostgresqlStore store;

    public ZLinkPostgresqlRelocationStore(ZLinkPostgresqlLocationOptions options) {
        store = new PostgresqlStore(options);
    }

    @Override
    public CompletionStage<ZLinkBlobPutResult> put(
            ZLinkBlobReference reference,
            byte[] payload,
            Duration retention,
            ZLinkStoreCancellation cancellation) {
        byte[] key = relocationReferenceBytes(reference);
        if (payload == null || payload.length > MAX_ENCODED_BLOB_BYTES)
            throw new IllegalArgumentException("Invalid relocation blob size");
        long millis = retentionMillis(retention);
        return store.run(
                cancellation,
                (operation, connection) -> put(operation, connection, key, payload, millis));
    }

    private record Blob(byte[] payload, long expiry) {}

    private ZLinkBlobPutResult put(
            PostgresqlStore.Operation operation,
            Connection connection,
            byte[] key,
            byte[] payload,
            long retention)
            throws IOException, SQLException {
        PostgresqlStore.beginWrite(connection);
        while (true) {
            long now = store.now(operation, connection, false, true);
            long expires = retentionExpiry(now, retention);
            int inserted =
                    operation.execute(
                            connection,
                            "INSERT INTO "
                                    + store.blobs
                                    + "(namespace,reference,payload,expires_ms) VALUES(?,?,?,?) ON"
                                    + " CONFLICT DO NOTHING",
                            store.namespace,
                            key,
                            payload,
                            expires);
            if (inserted == 1) {
                operation.execute(connection, "COMMIT");
                return new ZLinkBlobStored(time(expires), time(now));
            }
            var existing =
                    operation.query(
                            connection,
                            "SELECT payload,expires_ms FROM "
                                    + store.blobs
                                    + " WHERE namespace=? AND reference=? FOR UPDATE",
                            rows ->
                                    rows.next()
                                            ? new Blob(rows.getBytes(1), rows.getLong(2))
                                            : null,
                            store.namespace,
                            key);
            if (existing == null) {
                operation.execute(connection, "ROLLBACK");
                operation.retry();
                continue;
            }
            time(existing.expiry());
            boolean live = existing.expiry() > now;
            if (live && !Arrays.equals(existing.payload(), payload))
                return new ZLinkBlobConflict(time(now));
            if (live) {
                operation.execute(
                        connection,
                        "UPDATE "
                                + store.blobs
                                + " SET expires_ms=? WHERE namespace=? AND reference=?",
                        expires,
                        store.namespace,
                        key);
                if (store.now(operation, connection, true, false) >= existing.expiry()) {
                    operation.execute(connection, "ROLLBACK");
                    operation.retry();
                    continue;
                }
            } else {
                operation.execute(
                        connection,
                        "UPDATE "
                                + store.blobs
                                + " SET payload=?,expires_ms=? WHERE namespace=? AND reference=?",
                        payload,
                        expires,
                        store.namespace,
                        key);
            }
            operation.execute(connection, "COMMIT");
            return live
                    ? new ZLinkBlobAlreadyStored(time(expires), time(now))
                    : new ZLinkBlobStored(time(expires), time(now));
        }
    }

    @Override
    public CompletionStage<ZLinkBlobReadResult> read(
            ZLinkBlobReference reference, ZLinkStoreCancellation cancellation) {
        byte[] key = relocationReferenceBytes(reference);
        return store.run(
                cancellation,
                (operation, connection) ->
                        operation.query(
                                connection,
                                "SELECT c.now_ms,b.payload,b.expires_ms FROM "
                                        + store.clock
                                        + " c LEFT JOIN "
                                        + store.blobs
                                        + " b ON b.namespace=c.namespace AND b.reference=? WHERE"
                                        + " c.namespace=? AND "
                                        + PRIMARY,
                                rows -> {
                                    if (!rows.next()) throw failure();
                                    var now = time(rows.getLong(1));
                                    byte[] value = rows.getBytes(2);
                                    Long expires = rows.getObject(3, Long.class);
                                    var expiry = expires == null ? null : time(expires);
                                    if (value == null || expiry == null || !expiry.isAfter(now))
                                        return new ZLinkBlobMissing(now);
                                    if (value.length > MAX_ENCODED_BLOB_BYTES) throw failure();
                                    return new ZLinkBlobFound(value, expiry, now);
                                },
                                key,
                                store.namespace));
    }

    @Override
    public CompletionStage<ZLinkBlobRenewResult> renew(
            ZLinkBlobReference reference, Duration retention, ZLinkStoreCancellation cancellation) {
        byte[] key = relocationReferenceBytes(reference);
        long millis = retentionMillis(retention);
        return store.run(
                cancellation,
                (operation, connection) -> {
                    PostgresqlStore.beginWrite(connection);
                    while (true) {
                        long now = store.now(operation, connection, false, true);
                        long expires = retentionExpiry(now, millis);
                        Long original =
                                operation.query(
                                        connection,
                                        "SELECT expires_ms FROM "
                                                + store.blobs
                                                + " WHERE namespace=? AND reference=? FOR UPDATE",
                                        rows -> rows.next() ? rows.getLong(1) : null,
                                        store.namespace,
                                        key);
                        if (original != null) time(original);
                        if (original == null || original <= now)
                            return new ZLinkBlobRenewMissing(time(now));
                        operation.execute(
                                connection,
                                "UPDATE "
                                        + store.blobs
                                        + " SET expires_ms=? WHERE namespace=? AND reference=? AND"
                                        + " expires_ms>?",
                                expires,
                                store.namespace,
                                key,
                                now);
                        if (store.now(operation, connection, true, false) >= original) {
                            operation.execute(connection, "ROLLBACK");
                            operation.retry();
                            continue;
                        }
                        operation.execute(connection, "COMMIT");
                        return new ZLinkBlobRenewed(time(expires), time(now));
                    }
                });
    }

    @Override
    public CompletionStage<Void> delete(
            ZLinkBlobReference reference, ZLinkStoreCancellation cancellation) {
        byte[] key = relocationReferenceBytes(reference);
        return store.run(
                cancellation,
                (operation, connection) -> {
                    PostgresqlStore.beginWrite(connection);
                    store.now(operation, connection, false, true);
                    operation.execute(
                            connection,
                            "DELETE FROM " + store.blobs + " WHERE namespace=? AND reference=?",
                            store.namespace,
                            key);
                    operation.execute(connection, "COMMIT");
                    return null;
                });
    }

    @Override
    public void close() {
        store.close();
    }
}
