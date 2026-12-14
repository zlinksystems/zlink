package systems.zlink.framework.locations.postgresql;

import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import static systems.zlink.framework.locations.contract.LocationProviderContract.await;
import static systems.zlink.framework.locations.postgresql.PostgresqlStorageFormat.SNAPSHOT_LIFETIME;
import static systems.zlink.framework.locations.postgresql.PostgresqlStoreTest.*;
import static systems.zlink.framework.locations.postgresql.PostgresqlTestDatabase.WAIT;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locationprovider.*;

import java.util.List;
import java.util.concurrent.TimeUnit;

class PostgresqlSnapshotLifetimeTest {
    @Test
    void snapshotExpiresAfterFiveMinutesAndReleasesItsTransaction() throws Exception {
        assumeTrue(
                "1".equals(System.getenv("ZLINK_POSTGRESQL_TEST_SNAPSHOT_LIFETIME")),
                "Enable the five-minute integration case");
        try (var db = new PostgresqlTestDatabase();
                var store = new ZLinkPostgresqlLocationStore(named(db, "snapshot-lifetime"))) {
            write(
                    store,
                    List.of(),
                    new ZLinkStorePut(new ZLinkStoreKey("a"), new byte[0], null),
                    new ZLinkStorePut(new ZLinkStoreKey("b"), new byte[0], null));
            long started = System.nanoTime();
            var cursor = page(store, null).nextCursor();
            assertNotNull(cursor);
            var idleTransaction =
                    "SELECT count(*) FROM pg_stat_activity WHERE"
                            + " application_name='snapshot-lifetime' AND state='idle in transaction'";
            assertEquals(1, db.number(idleTransaction));
            long expires = started + SNAPSHOT_LIFETIME.toNanos();
            TimeUnit.NANOSECONDS.sleep(Math.max(0, expires - System.nanoTime()));
            long deadline = expires + WAIT.toNanos();
            while (db.number(idleTransaction) != 0) {
                assertTrue(System.nanoTime() < deadline, "The expired transaction was still open");
                Thread.sleep(10);
            }
            assertInstanceOf(
                    ZLinkStoreScanExpired.class,
                    await(store.scan(new ZLinkStoreScanRequest("", cursor, 1), null)));
        }
    }
}
