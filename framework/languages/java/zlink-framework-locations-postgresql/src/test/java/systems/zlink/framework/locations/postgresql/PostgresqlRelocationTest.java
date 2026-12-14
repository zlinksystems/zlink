package systems.zlink.framework.locations.postgresql;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.MAX_STORE_TIME_MILLIS;
import static systems.zlink.framework.locations.contract.LocationProviderContract.await;
import static systems.zlink.framework.locations.postgresql.PostgresqlStoreTest.named;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locationprovider.*;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ExecutionException;

class PostgresqlRelocationTest {
    private static final ZLinkBlobReference REFERENCE = new ZLinkBlobReference("blob");
    private static final Duration RETENTION = Duration.ofSeconds(1);

    @Test
    void putAndRenewRejectExpiryBeyondStoreTimeLimit() throws Exception {
        // 08-location-store-postgresql.ko.md §3.2: Put and Renew expiry must fit Store time.
        try (var db = new PostgresqlTestDatabase();
                var store = new ZLinkPostgresqlRelocationStore(db.options())) {
            db.advanceTo(Instant.ofEpochMilli(MAX_STORE_TIME_MILLIS - 1000));
            var stored =
                    assertInstanceOf(
                            ZLinkBlobStored.class,
                            await(
                                    store.put(
                                            REFERENCE,
                                            new byte[] {1},
                                            Duration.ofMillis(500),
                                            null)));
            var putError =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    await(
                                            store.put(
                                                    new ZLinkBlobReference("overflow"),
                                                    new byte[] {1},
                                                    Duration.ofMillis(1001),
                                                    null)));
            assertInstanceOf(IllegalArgumentException.class, putError.getCause());
            assertInstanceOf(
                    ZLinkBlobMissing.class,
                    await(store.read(new ZLinkBlobReference("overflow"), null)));
            var renewError =
                    assertThrows(
                            ExecutionException.class,
                            () -> await(store.renew(REFERENCE, Duration.ofMillis(1001), null)));
            assertInstanceOf(IllegalArgumentException.class, renewError.getCause());
            var found = assertInstanceOf(ZLinkBlobFound.class, await(store.read(REFERENCE, null)));
            assertEquals(stored.expiresAt(), found.expiresAt());
        }
    }

    @Test
    void renewingAnObservedBlobRechecksItsExpiryBeforeCommit() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var store = new ZLinkPostgresqlRelocationStore(named(db, "renew-expiry"));
                var blocker = db.connect();
                var sql = blocker.createStatement()) {
            var initial =
                    assertInstanceOf(
                            ZLinkBlobStored.class,
                            await(store.put(REFERENCE, new byte[] {1}, RETENTION, null)));
            pauseUpdates(db);
            blocker.setAutoCommit(false);
            sql.execute("SELECT pg_advisory_xact_lock(987654321)");
            var renewal = store.renew(REFERENCE, RETENTION, null);
            db.awaitActivity("renew-expiry", "advisory");
            db.advanceTo(initial.expiresAt());
            sql.execute("COMMIT");
            assertInstanceOf(ZLinkBlobRenewMissing.class, await(renewal));
            assertInstanceOf(ZLinkBlobMissing.class, await(store.read(REFERENCE, null)));
        }
    }

    @Test
    void identicalPutRechecksExpiredOriginalAndStoresNewBlob() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var store = new ZLinkPostgresqlRelocationStore(named(db, "put-expiry"));
                var blocker = db.connect();
                var sql = blocker.createStatement()) {
            byte[] bytes = {1};
            var initial =
                    assertInstanceOf(
                            ZLinkBlobStored.class,
                            await(store.put(REFERENCE, bytes, RETENTION, null)));
            pauseUpdates(db);
            blocker.setAutoCommit(false);
            sql.execute("SELECT pg_advisory_xact_lock(987654321)");
            var put = store.put(REFERENCE, bytes, RETENTION, null);
            db.awaitActivity("put-expiry", "advisory");
            db.advanceTo(initial.expiresAt());
            sql.execute("COMMIT");
            var replaced = assertInstanceOf(ZLinkBlobStored.class, await(put));
            assertEquals(initial.expiresAt(), replaced.storeNow());
            assertEquals(Instant.ofEpochMilli(3000), replaced.expiresAt());
        }
    }

    private static void pauseUpdates(PostgresqlTestDatabase db) throws Exception {
        db.execute(
                """
                CREATE FUNCTION %1$s.pause_blob_update() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                  PERFORM pg_advisory_xact_lock(987654321);
                  RETURN NEW;
                END $$;
                CREATE TRIGGER pause_blob_update BEFORE UPDATE ON %2$s
                FOR EACH ROW EXECUTE FUNCTION %1$s.pause_blob_update();
                """
                        .formatted(db.quotedSchema(), db.table("relocation_blob")));
    }
}
