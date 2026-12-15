package systems.zlink.framework.locations.postgresql;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.locations.contract.LocationProviderContract.await;
import static systems.zlink.framework.locations.postgresql.PostgresqlStorageFormat.SNAPSHOT_LIFETIME;
import static systems.zlink.framework.locations.postgresql.PostgresqlStoreTest.*;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locationprovider.*;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

class PostgresqlSnapshotLifetimeTest {
    @Test
    void snapshotExpiresAfterFiveMinutesAndReleasesItsTransaction() throws Exception {
        var monotonic = new AtomicLong(System.nanoTime());
        var expiry = new AtomicReference<Runnable>();
        try (var db = new PostgresqlTestDatabase();
                var store =
                        new ZLinkPostgresqlLocationStore(
                                named(db, "snapshot-lifetime"),
                                null,
                                monotonic::get,
                                expiry::set)) {
            write(
                    store,
                    List.of(),
                    new ZLinkStorePut(new ZLinkStoreKey("a"), new byte[0], null),
                    new ZLinkStorePut(new ZLinkStoreKey("b"), new byte[0], null));
            var cursor = page(store, null).nextCursor();
            assertNotNull(cursor);
            var idleTransaction =
                    "SELECT count(*) FROM pg_stat_activity WHERE"
                            + " application_name='snapshot-lifetime' AND state='idle in transaction'";
            assertEquals(1, db.number(idleTransaction));
            monotonic.addAndGet(SNAPSHOT_LIFETIME.toNanos() + 1);
            assertNotNull(expiry.get());
            expiry.get().run();
            assertEquals(0, db.number(idleTransaction));
            assertInstanceOf(
                    ZLinkStoreScanExpired.class,
                    await(store.scan(new ZLinkStoreScanRequest("", cursor, 1), null)));
        }
    }
}
