package systems.zlink.framework.locations.postgresql;

import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.*;
import static systems.zlink.framework.locations.postgresql.PostgresqlStorageFormat.*;
import static systems.zlink.framework.locations.postgresql.PostgresqlStore.failure;

import systems.zlink.framework.locationprovider.*;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

final class PostgresqlScan {
    // A snapshot connection fetches through a cursor, one round trip per fetch. A page is at most
    // 1,000 items (spec 08-location-store-postgresql §7), so the fetch is the page's limit + 1 rows,
    // capped so one fetch holds at most 64 values of 1 MiB; a 1,000-item page of small values
    // then needs 16 round trips instead of 251 with four rows.
    private static final int MAXIMUM_FETCH_ROWS = 64;
    private static final long LIFETIME_NANOS = SNAPSHOT_LIFETIME.toNanos();
    private final PostgresqlStore store;
    private final ConcurrentHashMap<String, Snapshot> snapshots = new ConcurrentHashMap<>();
    private final Semaphore slots = new Semaphore(MAX_SNAPSHOTS);

    PostgresqlScan(PostgresqlStore store) {
        this.store = store;
    }

    private static final class Snapshot {
        final Connection connection;
        final String prefix;
        final long now;
        final long started;
        final ReentrantLock page = new ReentrantLock();
        volatile ScheduledFuture<?> expiry;
        // Set by the expiry task when a page holds the lock; that page's caller then closes it.
        volatile boolean expired;

        Snapshot(Connection connection, String prefix, long now, long started) {
            this.connection = connection;
            this.prefix = prefix;
            this.now = now;
            this.started = started;
        }

        long remaining() {
            return LIFETIME_NANOS - (System.nanoTime() - started);
        }
    }

    CompletionStage<ZLinkStoreScanResult> scan(
            ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
        if (request == null || request.limit() < 1 || request.limit() > MAXIMUM_SCAN_ITEMS)
            throw new IllegalArgumentException("Invalid Store page limit");
        byte[] prefix = validateKey(request.prefix(), true);
        if (request.cursor() != null) validateCursor(request.cursor().value());
        return store.submit(cancellation, operation -> scan(operation, request, prefix));
    }

    private ZLinkStoreScanResult scan(
            PostgresqlStore.Operation operation, ZLinkStoreScanRequest request, byte[] prefix)
            throws IOException, SQLException {
        String id;
        byte[] last;
        Snapshot snapshot;
        if (request.cursor() == null) {
            id = UUID.randomUUID().toString().replace("-", "");
            last = new byte[0];
            snapshot = open(operation, id, request.prefix());
        } else {
            String cursor = request.cursor().value();
            int split = cursor.indexOf(':');
            if (split < 0) return new ZLinkStoreScanExpired();
            id = cursor.substring(0, split);
            try {
                last = Base64.getDecoder().decode(cursor.substring(split + 1));
            } catch (IllegalArgumentException invalid) {
                return new ZLinkStoreScanExpired();
            }
            snapshot = snapshots.get(id);
            if (snapshot == null) return new ZLinkStoreScanExpired();
            // Only the cursor's own request may end the snapshot; a wrong prefix just gets Expired.
            if (!snapshot.prefix.equals(request.prefix())) return new ZLinkStoreScanExpired();
        }
        boolean locked;
        try {
            locked =
                    snapshot.page.tryLock(Math.max(0, operation.remaining()), TimeUnit.NANOSECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw failure();
        }
        if (!locked) throw failure();
        try {
            if (snapshots.get(id) != snapshot || snapshot.remaining() <= 0) {
                retire(id, snapshot, null);
                return new ZLinkStoreScanExpired();
            }
            var page = page(operation, request, prefix, last, id, snapshot);
            if (snapshot.remaining() <= 0) {
                retire(id, snapshot, null);
                return new ZLinkStoreScanExpired();
            }
            if (page.nextCursor() == null) retire(id, snapshot, operation);
            return new ZLinkStoreScanPageResult(page);
        } catch (SQLException error) {
            retire(id, snapshot, null);
            String state = error.getSQLState();
            if (request.cursor() != null
                    && state != null
                    && (state.startsWith("08")
                            || state.equals("57P01")
                            || state.equals("57P02")
                            || state.equals("57P03"))) {
                return new ZLinkStoreScanExpired();
            }
            throw error;
        } catch (IOException | RuntimeException error) {
            retire(id, snapshot, null);
            throw error;
        } finally {
            snapshot.page.unlock();
            // The expiry task could not take the lock while this page ran.
            if (snapshot.expired) retireExpired(id, snapshot);
        }
    }

    // Closes an expired snapshot only while holding its page lock, so an in-flight page is never
    // aborted. Never waits: the maintenance executor is shared with every operation deadline.
    private void retireExpired(String id, Snapshot snapshot) {
        snapshot.expired = true;
        if (!snapshot.page.tryLock()) return; // the lock holder closes it after its page
        try {
            retire(id, snapshot, null);
        } finally {
            snapshot.page.unlock();
        }
    }

    private Snapshot open(PostgresqlStore.Operation operation, String id, String prefix)
            throws IOException, SQLException {
        if (!slots.tryAcquire()) throw failure();
        Connection connection = null;
        Snapshot snapshot = null;
        try {
            connection = store.acquire(operation);
            store.checkPrimary(operation, connection);
            connection.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            connection.setAutoCommit(false);
            operation.execute(connection, "SET TRANSACTION READ ONLY");
            long now = store.now(operation, connection, false, false);
            snapshot = new Snapshot(connection, prefix, now, operation.started);
            snapshots.put(id, snapshot);
            var pinned = snapshot;
            pinned.expiry =
                    store.maintenance.schedule(
                            () -> retireExpired(id, pinned),
                            pinned.remaining(),
                            TimeUnit.NANOSECONDS);
            return pinned;
        } catch (IOException | SQLException | RuntimeException error) {
            if (snapshot == null) {
                if (connection != null) store.discard(connection);
                slots.release();
            } else {
                retire(id, snapshot, null);
            }
            throw error;
        }
    }

    private void retire(String id, Snapshot snapshot, PostgresqlStore.Operation operation) {
        if (!snapshots.remove(id, snapshot)) return;
        if (snapshot.expiry != null) snapshot.expiry.cancel(false);
        try {
            if (operation == null) store.discard(snapshot.connection);
            else store.release(snapshot.connection, operation, true);
        } finally {
            slots.release();
        }
    }

    private static final class Page {
        final ArrayList<ZLinkStoreScanItem> items = new ArrayList<>();
        byte[] position;
        long bytes;
        boolean more;

        Page(byte[] last) {
            position = last;
        }
    }

    private ZLinkStoreScanPage page(
            PostgresqlStore.Operation operation,
            ZLinkStoreScanRequest request,
            byte[] prefix,
            byte[] last,
            String id,
            Snapshot snapshot)
            throws SQLException, IOException {
        byte[] upper = upperBound(prefix);
        var page = new Page(last);
        int fetch = request.limit() + 1;
        int fetchRows = Math.min(fetch, MAXIMUM_FETCH_ROWS);
        String sql =
                "SELECT key,value,version,expires_ms FROM "
                        + store.records
                        + " WHERE namespace=? AND key>=? AND key>?"
                        + (upper == null
                                ? " ORDER BY key LIMIT ?"
                                : " AND key<? ORDER BY key LIMIT ?");
        var now = time(snapshot.now);
        int scanned;
        do {
            Object[] args =
                    upper == null
                            ? new Object[] {store.namespace, prefix, page.position, fetch}
                            : new Object[] {store.namespace, prefix, page.position, upper, fetch};
            scanned =
                    operation.query(
                            snapshot.connection,
                            sql,
                            fetchRows,
                            rows -> {
                                int count = 0;
                                while (rows.next()) {
                                    count++;
                                    byte[] key = rows.getBytes(1);
                                    byte[] value = rows.getBytes(2);
                                    String version = version(rows.getLong(3));
                                    Long expiry = rows.getObject(4, Long.class);
                                    if (key.length < 1
                                            || key.length > MAXIMUM_KEY_BYTES
                                            || value.length > MAX_VALUE_BYTES) throw failure();
                                    var expiresAt = expiry == null ? null : time(expiry);
                                    if (expiresAt != null && !expiresAt.isAfter(now)) {
                                        page.position = key;
                                        continue;
                                    }
                                    long size = encodedItemBytes(key.length, value.length);
                                    if (page.items.size() == request.limit()
                                            || page.bytes + size > MAXIMUM_ENCODED_PAGE_BYTES) {
                                        page.more = true;
                                        break;
                                    }
                                    page.items.add(
                                            new ZLinkStoreScanItem(
                                                    new ZLinkStoreKey(decodeKey(key)),
                                                    new ZLinkStoreValue(
                                                            value,
                                                            new ZLinkStoreVersion(version),
                                                            expiresAt,
                                                            now)));
                                    page.bytes += size;
                                    page.position = key;
                                }
                                return count;
                            },
                            args);
        } while (!page.more && scanned == fetch);

        var next =
                page.more
                        ? new ZLinkStoreScanCursor(
                                id + ":" + Base64.getEncoder().encodeToString(page.position))
                        : null;
        return new ZLinkStoreScanPage(page.items, next, now);
    }

    private static byte[] upperBound(byte[] prefix) {
        int index = prefix.length - 1;
        while (index >= 0 && prefix[index] == (byte) 0xff) index--;
        if (index < 0) return null;
        byte[] upper = Arrays.copyOf(prefix, index + 1);
        upper[index]++;
        return upper;
    }

    void clearSnapshots() {
        snapshots.clear();
    }
}
