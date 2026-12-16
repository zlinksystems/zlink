package systems.zlink.framework.locations.postgresql;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.*;
import static systems.zlink.framework.locations.contract.LocationProviderContract.applied;
import static systems.zlink.framework.locations.contract.LocationProviderContract.assertStoreFailure;
import static systems.zlink.framework.locations.contract.LocationProviderContract.await;
import static systems.zlink.framework.locations.contract.LocationProviderContract.failureTree;
import static systems.zlink.framework.locations.contract.LocationProviderContract.found;
import static systems.zlink.framework.locations.postgresql.PostgresqlStorageFormat.*;
import static systems.zlink.framework.locations.postgresql.PostgresqlTestDatabase.INITIAL_STORE_NOW;
import static systems.zlink.framework.locations.postgresql.PostgresqlTestDatabase.NAMESPACE;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locations.contract.LocationProviderContract;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;

class PostgresqlStoreTest {
    private static final ZLinkStoreKey GUARD = new ZLinkStoreKey("guard");
    private static final int ADVISORY_TEST_LOCK = 123456789;
    private static final ZLinkStoreKey TARGET = new ZLinkStoreKey("target");

    @Test
    void connectionStringRequiresJdbcUrl() {
        var options =
                new ZLinkPostgresqlLocationOptions()
                        .setNamespace("test")
                        .setConnectionString("Host=127.0.0.1;Port=5432;Database=postgres");
        assertThrows(
                IllegalArgumentException.class, () -> new ZLinkPostgresqlLocationStore(options));
        assertThrows(
                IllegalArgumentException.class, () -> new ZLinkPostgresqlRelocationStore(options));
    }

    @Test
    void validatesOptionsBeforeConnecting() {
        var options = new ZLinkPostgresqlLocationOptions();
        assertEquals("zlink", options.schema());
        assertEquals(Duration.ofSeconds(5), options.operationTimeout());
        assertThrows(
                IllegalArgumentException.class, () -> new ZLinkPostgresqlLocationStore(options));
        options.setConnectionString("jdbc:postgresql://127.0.0.1:1/unreachable");
        assertThrows(
                IllegalArgumentException.class, () -> new ZLinkPostgresqlRelocationStore(options));
        options.setNamespace("é".repeat(33));
        assertThrows(
                IllegalArgumentException.class, () -> new ZLinkPostgresqlLocationStore(options));
        options.setNamespace("valid").setSchema("");
        assertThrows(
                IllegalArgumentException.class, () -> new ZLinkPostgresqlLocationStore(options));
        options.setSchema("invalid\0schema");
        assertThrows(
                IllegalArgumentException.class, () -> new ZLinkPostgresqlRelocationStore(options));
        options.setSchema("zlink").setOperationTimeout(Duration.ZERO);
        assertThrows(
                IllegalArgumentException.class, () -> new ZLinkPostgresqlRelocationStore(options));
        options.setOperationTimeout(Duration.ofSeconds(1));
        try (var store = new ZLinkPostgresqlLocationStore(options)) {
            assertNotNull(store);
        }
        options.setConnectionString("not PostgreSQL");
        assertThrows(
                IllegalArgumentException.class, () -> new ZLinkPostgresqlLocationStore(options));
    }

    @Test
    void unreachableDatabaseDoesNotExposeSqlCause() throws Exception {
        try (var port = new java.net.Socket()) {
            port.bind(new java.net.InetSocketAddress("127.0.0.1", 0));
            String host = "127.0.0.1";
            String address = host + ":" + port.getLocalPort();
            String url = "jdbc:postgresql://" + address + "/postgres";
            var options =
                    new ZLinkPostgresqlLocationOptions()
                            .setConnectionString(url)
                            .setNamespace(NAMESPACE);
            try (var store = new ZLinkPostgresqlLocationStore(options)) {
                assertNoSqlDetails(
                        store.read(TARGET, null),
                        "08001",
                        PostgresqlTestDatabase.serverAddresses(url));
            }
        }
    }

    @Test
    void queryFailureDoesNotExposeSqlCause() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var store = new ZLinkPostgresqlLocationStore(db.options())) {
            write(store, List.of(), new ZLinkStorePut(TARGET, new byte[] {1}, null));
            assertArrayEquals(new byte[] {1}, found(store, TARGET).bytes());
            String table = db.table("location_record");
            db.execute("DROP TABLE " + table);
            var addresses = PostgresqlTestDatabase.serverAddresses(db.options().connectionString());
            assertNoSqlDetails(
                    store.read(TARGET, null),
                    "42P01",
                    addresses,
                    db.options().schema(),
                    "zlink_location_record");
        }
    }

    private static void assertNoSqlDetails(
            CompletionStage<?> operation,
            String sqlState,
            List<PostgresqlTestDatabase.ServerAddress> addresses,
            String... identifiers) {
        var failure = assertThrows(ExecutionException.class, () -> await(operation)).getCause();
        assertStoreFailure(failure);
        for (var error : failureTree(failure)) {
            assertFalse(error instanceof SQLException, error::toString);
            if (error.getMessage() != null) {
                String message = error.getMessage().toLowerCase(Locale.ROOT);
                assertFalse(message.contains(sqlState.toLowerCase(Locale.ROOT)), error::toString);
                for (String identifier : identifiers) {
                    assertFalse(
                            message.contains(identifier.toLowerCase(Locale.ROOT)), error::toString);
                }
                for (var server : addresses) {
                    assertFalse(
                            addressToken(Pattern.quote(server.address())).matcher(message).find(),
                            error::toString);
                    String host = server.host();
                    String literal =
                            host.startsWith("[") ? host.substring(1, host.length() - 1) : host;
                    String value =
                            "(?:"
                                    + Pattern.quote(literal)
                                    + "|\\["
                                    + Pattern.quote(literal)
                                    + "\\])";
                    String field =
                            "host\\s*=\\s*(?:" + value + "|'" + value + "'|\"" + value + "\")";
                    assertFalse(addressToken(field).matcher(message).find(), error::toString);
                    if (literal.contains(".")
                            || literal.contains(":")
                            || literal.equalsIgnoreCase("localhost")) {
                        // Addresses and qualified names are identifiable outside a host field.
                        assertFalse(addressToken(value).matcher(message).find(), error::toString);
                    }
                }
            }
        }
    }

    private static Pattern addressToken(String token) {
        return Pattern.compile(
                "(?<![\\w.:%-])" + token + "(?![\\w:%-]|\\.[\\w.])", Pattern.CASE_INSENSITIVE);
    }

    static boolean hasDeadlineCause(Throwable failure) {
        for (var cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof TimeoutException) return true;
        }
        return false;
    }

    @Test
    void quotedSchemaAndClockRowsDefineStorageAndExpiry() throws Exception {
        try (var db = new PostgresqlTestDatabase("quoted \"@p1 " + java.util.UUID.randomUUID());
                var store = new ZLinkPostgresqlLocationStore(db.options())) {
            var put =
                    write(
                            store,
                            List.of(),
                            new ZLinkStorePut(TARGET, new byte[] {0, -1}, Duration.ofNanos(1)));
            var value = found(store, TARGET);
            assertEquals(version(1), put.putVersions().get(TARGET).value());
            assertArrayEquals(new byte[] {0, -1}, value.bytes());
            assertEquals(Instant.ofEpochMilli(INITIAL_STORE_NOW), value.storeNow());
            assertEquals(Instant.ofEpochMilli(1001), value.expiresAt());
            assertEquals(
                    1,
                    db.number(
                            "SELECT version FROM "
                                    + db.table("location_record")
                                    + " WHERE namespace='test' AND value=decode('00ff','hex')"));
            db.advanceTo(value.expiresAt());
            assertEquals(
                    new ZLinkStoreReadMissing(value.expiresAt()), await(store.read(TARGET, null)));
        }
    }

    @Test
    void missingClockFailsLocationAndRelocationOperations() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var location = new ZLinkPostgresqlLocationStore(db.options());
                var relocation = new ZLinkPostgresqlRelocationStore(db.options())) {
            db.execute("DELETE FROM " + db.table("store_clock"));
            assertAllOperationsFail(location, relocation);
        }
    }

    @Test
    void readOnlyServerFailsLocationAndRelocationOperations() throws Exception {
        try (var db = new PostgresqlTestDatabase()) {
            var options = db.options();
            options.setConnectionString(
                    PostgresqlTestDatabase.withParameter(
                            options.connectionString(),
                            "options=-c%20default_transaction_read_only%3Don"));
            try (var location = new ZLinkPostgresqlLocationStore(options);
                    var relocation = new ZLinkPostgresqlRelocationStore(options)) {
                assertAllOperationsFail(location, relocation);
            }
        }
    }

    static void assertAllOperationsFail(
            ZLinkPostgresqlLocationStore location, ZLinkPostgresqlRelocationStore relocation) {
        var reference = new ZLinkBlobReference("blob");
        var retention = Duration.ofSeconds(1);
        failed(location.read(TARGET, null));
        failed(
                location.write(
                        request(List.of(), new ZLinkStorePut(TARGET, new byte[0], null)), null));
        failed(location.scan(new ZLinkStoreScanRequest("", null, 1), null));
        failed(relocation.read(reference, null));
        failed(relocation.put(reference, new byte[0], retention, null));
        failed(relocation.renew(reference, retention, null));
        failed(relocation.delete(reference, null));
    }

    @Test
    void corruptTimesAndMissingTablesAreStoreFailures() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var store = new ZLinkPostgresqlLocationStore(db.options())) {
            write(store, List.of(), new ZLinkStorePut(TARGET, new byte[0], null));
            db.execute(
                    "UPDATE "
                            + db.table("location_record")
                            + " SET expires_ms="
                            + (MAX_STORE_TIME_MILLIS + 1));
            failed(store.read(TARGET, null));
            db.execute("UPDATE " + db.table("store_clock") + " SET now_ms=-1");
            failed(store.read(GUARD, null));
            db.advanceTo(Instant.ofEpochMilli(INITIAL_STORE_NOW));
            db.execute("DROP TABLE " + db.table("location_record"));
            failed(store.read(TARGET, null));
        }
    }

    @Test
    void outOfRangeExpiryDoesNotMutateAnyKey() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var store = new ZLinkPostgresqlLocationStore(db.options())) {
            db.advanceTo(Instant.ofEpochMilli(MAX_STORE_TIME_MILLIS));
            var failedWrite =
                    store.write(
                            request(
                                    List.of(),
                                    new ZLinkStorePut(GUARD, new byte[0], null),
                                    new ZLinkStorePut(TARGET, new byte[0], Duration.ofNanos(1))),
                            null);
            assertInstanceOf(
                    IllegalArgumentException.class,
                    assertThrows(ExecutionException.class, () -> await(failedWrite)).getCause());
            assertEquals(0, db.number("SELECT count(*) FROM " + db.table("location_record")));
        }
    }

    @Test
    void conflictDoesNotConsumeLocationVersion() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var store = new ZLinkPostgresqlLocationStore(db.options())) {
            write(store, List.of(), new ZLinkStorePut(GUARD, new byte[0], null));
            assertInstanceOf(
                    ZLinkStoreWriteConflict.class,
                    await(
                            store.write(
                                    request(
                                            List.of(new ZLinkStoreMissingCondition(GUARD)),
                                            new ZLinkStorePut(TARGET, new byte[0], null)),
                                    null)));
            assertEquals(1, db.number("SELECT last_value FROM " + db.table("location_version")));
            assertInstanceOf(ZLinkStoreReadMissing.class, await(store.read(TARGET, null)));
        }
    }

    @Test
    void conditionIsReevaluatedIfClockPassesExpiryDuringMutation() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var store = new ZLinkPostgresqlLocationStore(named(db, "expiry-pause"));
                var blocker = db.connect();
                var statement = blocker.createStatement()) {
            var old =
                    write(
                            store,
                            List.of(),
                            new ZLinkStorePut(GUARD, new byte[] {1}, Duration.ofSeconds(1)));
            installMutationPause(db, "target");
            blocker.setAutoCommit(false);
            statement.execute("SELECT pg_advisory_xact_lock(" + ADVISORY_TEST_LOCK + ")");
            var pending =
                    store.write(
                            request(
                                    List.of(
                                            new ZLinkStoreVersionCondition(
                                                    GUARD, old.putVersions().get(GUARD))),
                                    new ZLinkStorePut(TARGET, new byte[] {2}, null)),
                            null);
            db.awaitActivity("expiry-pause", "advisory");
            db.advanceTo(Instant.ofEpochMilli(2000));
            blocker.commit();
            assertInstanceOf(ZLinkStoreWriteConflict.class, await(pending));
            assertInstanceOf(ZLinkStoreReadMissing.class, await(store.read(GUARD, null)));
            assertInstanceOf(ZLinkStoreReadMissing.class, await(store.read(TARGET, null)));
        }
    }

    @Test
    void writeUsesReadCommittedWithRepeatableReadSessionDefault() throws Exception {
        try (var db = new PostgresqlTestDatabase()) {
            var url =
                    PostgresqlTestDatabase.withParameter(
                            db.options().connectionString(),
                            "options=-c%20default_transaction_isolation%3Drepeatable%5C%20read");
            try (var check = DriverManager.getConnection(url);
                    var statement = check.createStatement();
                    var rows = statement.executeQuery("SHOW default_transaction_isolation")) {
                assertTrue(rows.next());
                assertEquals("repeatable read", rows.getString(1));
            }
            var options =
                    db.options()
                            .setConnectionString(
                                    PostgresqlTestDatabase.withParameter(
                                            url, "ApplicationName=rr-writer"));
            try (var store = new ZLinkPostgresqlLocationStore(options, key -> ADVISORY_TEST_LOCK);
                    var blocker = db.connect();
                    var statement = blocker.createStatement()) {
                write(store, List.of(), new ZLinkStorePut(GUARD, new byte[] {1}, null));
                blocker.setAutoCommit(false);
                statement.execute("SELECT pg_advisory_xact_lock(" + ADVISORY_TEST_LOCK + ")");
                var pending =
                        store.write(
                                request(
                                        List.of(
                                                new ZLinkStoreValueCondition(
                                                        GUARD, new byte[] {1})),
                                        new ZLinkStorePut(TARGET, new byte[] {2}, null)),
                                null);
                db.awaitActivity("rr-writer", "advisory");
                statement.execute(
                        "UPDATE "
                                + db.table("location_record")
                                + " SET value=decode('03','hex') WHERE namespace='test' AND key=convert_to('guard','UTF8')");
                blocker.commit();
                assertInstanceOf(ZLinkStoreWriteConflict.class, await(pending));
                assertInstanceOf(ZLinkStoreReadMissing.class, await(store.read(TARGET, null)));
            }
        }
    }

    @Test
    void cancellationAfterWriteRetryIsStoreFailure() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var store = new ZLinkPostgresqlLocationStore(named(db, "retry-cancel"));
                var blocker = db.connect();
                var statement = blocker.createStatement()) {
            var old =
                    write(
                            store,
                            List.of(),
                            new ZLinkStorePut(GUARD, new byte[] {1}, Duration.ofSeconds(1)));
            installMutationPause(db, "target");
            blocker.setAutoCommit(false);
            statement.execute("SELECT pg_advisory_xact_lock(" + ADVISORY_TEST_LOCK + ")");
            var retryObserved = new AtomicBoolean();
            ZLinkStoreCancellation cancelAtRetry =
                    () -> {
                        boolean retry =
                                StackWalker.getInstance()
                                        .walk(
                                                frames ->
                                                        frames.anyMatch(
                                                                frame ->
                                                                        frame.getClassName()
                                                                                        .equals(
                                                                                                PostgresqlStore
                                                                                                        .Operation
                                                                                                        .class
                                                                                                        .getName())
                                                                                && frame.getMethodName()
                                                                                        .equals(
                                                                                                "retry")));
                        if (retry) retryObserved.set(true);
                        return retry;
                    };
            var pending =
                    store.write(
                            request(
                                    List.of(
                                            new ZLinkStoreVersionCondition(
                                                    GUARD, old.putVersions().get(GUARD))),
                                    new ZLinkStorePut(TARGET, new byte[] {2}, null)),
                            cancelAtRetry);
            db.awaitActivity("retry-cancel", "advisory");
            db.advanceTo(Instant.ofEpochMilli(2000));
            blocker.commit();
            failed(pending);
            assertTrue(retryObserved.get());
            assertInstanceOf(ZLinkStoreReadMissing.class, await(store.read(TARGET, null)));
        }
    }

    @Test
    void collidingAdvisoryLocksUseSignedNumberOrderAcrossOppositeBatches() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var first =
                        new ZLinkPostgresqlLocationStore(
                                named(db, "first-lock"),
                                key -> key.value().endsWith("a") ? 2 : -1);
                var second =
                        new ZLinkPostgresqlLocationStore(
                                named(db, "second-lock"),
                                key -> key.value().endsWith("b") ? 2 : -1);
                var blocker = db.connect();
                var statement = blocker.createStatement()) {
            var a = new ZLinkStorePut(new ZLinkStoreKey("1a"), new byte[0], null);
            var b = new ZLinkStorePut(new ZLinkStoreKey("1b"), new byte[0], null);
            var c = new ZLinkStorePut(new ZLinkStoreKey("2a"), new byte[0], null);
            var d = new ZLinkStorePut(new ZLinkStoreKey("2b"), new byte[0], null);
            blocker.setAutoCommit(false);
            statement.execute("SELECT pg_advisory_xact_lock(-1)");
            var firstBlocked = first.write(request(List.of(), a, b), null);
            var secondBlocked = second.write(request(List.of(), d, c), null);
            db.awaitActivity("first-lock", "advisory");
            db.awaitActivity("second-lock", "advisory");
            assertEquals(
                    0,
                    db.number(
                            "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a"
                                    + " ON l.pid=a.pid WHERE a.application_name IN ('first-lock','second-lock')"
                                    + " AND l.locktype='advisory' AND l.granted AND l.classid=0 AND l.objid=2"));
            blocker.commit();
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(firstBlocked));
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(secondBlocked));
            for (int i = 0; i < 8; i++) {
                var left = first.write(request(List.of(), a, b), null);
                var right = second.write(request(List.of(), d, c), null);
                assertInstanceOf(ZLinkStoreWriteApplied.class, await(left));
                assertInstanceOf(ZLinkStoreWriteApplied.class, await(right));
            }
        }
    }

    @Test
    void canonicalLockAndCounterAreSharedAcrossStores() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var first = new ZLinkPostgresqlLocationStore(named(db, "counter-writer"));
                var second = new ZLinkPostgresqlLocationStore(db.options());
                var blocker = db.connect();
                var sql = blocker.createStatement()) {
            String lockBytes =
                    HexFormat.of()
                            .formatHex(
                                    (PostgresqlTestDatabase.NAMESPACE + "\0" + TARGET.value())
                                            .getBytes(StandardCharsets.UTF_8));
            long lock =
                    db.number(
                            "SELECT ('x'||substr(encode(sha256(decode('%s','hex')),'hex'),1,16))::bit(64)::bigint"
                                    .formatted(lockBytes));
            blocker.setAutoCommit(false);
            sql.execute("SELECT pg_advisory_xact_lock(" + lock + ")");
            var add =
                    request(
                            List.of(new ZLinkStoreSumAtMostCondition(List.of(TARGET), 1, 1)),
                            new ZLinkStoreAdd(TARGET, 1));
            var left = first.write(add, null);
            db.awaitActivity("counter-writer", "advisory");
            var right = second.write(add, null);
            blocker.commit();
            var results = List.of(await(left), await(right));
            assertEquals(
                    1, results.stream().filter(ZLinkStoreWriteApplied.class::isInstance).count());
            assertEquals(
                    1, results.stream().filter(ZLinkStoreWriteConflict.class::isInstance).count());
            assertArrayEquals(new byte[] {'1'}, found(second, TARGET).bytes());
        }
    }

    @Test
    void maximumBatchLeavesClockAndUnrelatedOwnerRenewalRunnable() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var batch = new ZLinkPostgresqlLocationStore(named(db, "maximum-batch"));
                var owner = new ZLinkPostgresqlLocationStore(db.options());
                var blocker = db.connect();
                var statement = blocker.createStatement()) {
            var lease =
                    write(
                            owner,
                            List.of(),
                            new ZLinkStorePut(GUARD, new byte[] {1}, Duration.ofSeconds(30)));
            installMutationPause(db, "batch/0000");
            blocker.setAutoCommit(false);
            statement.execute("SELECT pg_advisory_xact_lock(" + ADVISORY_TEST_LOCK + ")");
            var puts = new ArrayList<ZLinkStoreMutation>();
            for (int i = 0; i < MAXIMUM_BATCH_KEYS; i++) {
                puts.add(
                        new ZLinkStorePut(
                                new ZLinkStoreKey("batch/%04d".formatted(i)),
                                new byte
                                        [(int) (MAXIMUM_ENCODED_BATCH_BYTES / MAXIMUM_BATCH_KEYS)
                                                - "batch/0000".length()],
                                null));
            }
            var pending = batch.write(new ZLinkStoreWriteRequest(List.of(), puts), null);
            db.awaitActivity("maximum-batch", "advisory");
            assertEquals(1, db.number("SELECT count(*) FROM " + db.table("location_record")));
            try (var bounded = db.connect();
                    var command = bounded.createStatement()) {
                command.execute("SET statement_timeout = '3000ms'");
                command.execute(
                        "UPDATE "
                                + db.table("store_clock")
                                + " SET now_ms=1100, clock_revision=clock_revision+1 WHERE namespace='test'");
            }
            var renewal =
                    owner.write(
                            request(
                                    List.of(
                                            new ZLinkStoreVersionCondition(
                                                    GUARD, lease.putVersions().get(GUARD))),
                                    new ZLinkStorePut(
                                            GUARD, new byte[] {2}, Duration.ofSeconds(30))),
                            null);
            assertInstanceOf(
                    ZLinkStoreWriteApplied.class,
                    renewal.toCompletableFuture().get(3, TimeUnit.SECONDS));
            blocker.commit();
            assertEquals(
                    MAXIMUM_BATCH_KEYS,
                    assertInstanceOf(ZLinkStoreWriteApplied.class, await(pending))
                            .putVersions()
                            .size());
        }
    }

    @Test
    void fourSnapshotsLeaveNormalConnectionCapacityAndFifthFails() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var store = new ZLinkPostgresqlLocationStore(db.options())) {
            write(
                    store,
                    List.of(),
                    new ZLinkStorePut(GUARD, new byte[0], null),
                    new ZLinkStorePut(TARGET, new byte[0], null));
            var cursors = new ArrayList<ZLinkStoreScanCursor>();
            for (int i = 0; i < MAX_SNAPSHOTS; i++) cursors.add(page(store, null).nextCursor());
            failed(store.scan(new ZLinkStoreScanRequest("", null, 1), null));
            found(store, TARGET);
            for (var cursor : cursors) {
                assertNotNull(cursor);
                assertEquals(TARGET, page(store, cursor).items().getFirst().key());
            }
        }
    }

    @Test
    void snapshotWithDisconnectedBackendReturnsExpired() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var store = new ZLinkPostgresqlLocationStore(named(db, "disconnected-snapshot"))) {
            write(
                    store,
                    List.of(),
                    new ZLinkStorePut(GUARD, new byte[0], null),
                    new ZLinkStorePut(TARGET, new byte[0], null));
            var cursor = page(store, null).nextCursor();
            db.execute(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE"
                            + " application_name='disconnected-snapshot' AND state='idle in"
                            + " transaction'");
            assertInstanceOf(
                    ZLinkStoreScanExpired.class,
                    await(store.scan(new ZLinkStoreScanRequest("", cursor, 1), null)));
        }
    }

    @Test
    void cursorWithAnotherPrefixIsExpired() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var store = new ZLinkPostgresqlLocationStore(db.options())) {
            write(
                    store,
                    List.of(),
                    new ZLinkStorePut(GUARD, new byte[0], null),
                    new ZLinkStorePut(TARGET, new byte[0], null));
            var cursor = page(store, null).nextCursor();
            assertNotNull(cursor);
            assertInstanceOf(
                    ZLinkStoreScanExpired.class,
                    await(store.scan(new ZLinkStoreScanRequest("other/", cursor, 1), null)));
        }
    }

    @Test
    void invalidCursorBoundsAreArgumentErrorsAndInvalidContentExpires() throws Exception {
        // 02 §5-6: bounds are caller errors; invalid content within bounds is Expired.
        try (var db = new PostgresqlTestDatabase();
                var store = new ZLinkPostgresqlLocationStore(db.options())) {
            LocationProviderContract.assertArgumentError(
                    () ->
                            await(
                                    store.scan(
                                            new ZLinkStoreScanRequest(
                                                    "", new ZLinkStoreScanCursor(""), 1),
                                            null)));
            LocationProviderContract.assertArgumentError(
                    () ->
                            await(
                                    store.scan(
                                            new ZLinkStoreScanRequest(
                                                    "",
                                                    new ZLinkStoreScanCursor(
                                                            "x".repeat(MAXIMUM_CURSOR_BYTES + 1)),
                                                    1),
                                            null)));
            for (String cursor : List.of("invalid", "x:%%", "x:")) {
                assertInstanceOf(
                        ZLinkStoreScanExpired.class,
                        await(
                                store.scan(
                                        new ZLinkStoreScanRequest(
                                                "", new ZLinkStoreScanCursor(cursor), 1),
                                        null)));
            }
        }
    }

    @Test
    void scanSkipsMoreThanOneFetchOfExpiredRows() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var store = new ZLinkPostgresqlLocationStore(db.options())) {
            db.execute(
                    "INSERT INTO "
                            + db.table("location_record")
                            + " SELECT '"
                            + NAMESPACE
                            + "',convert_to('a'||to_char(i,'FM0000'),'UTF8'),"
                            + "decode('00','hex'),i,"
                            + INITIAL_STORE_NOW
                            + " FROM generate_series(1,"
                            + (MAXIMUM_SCAN_ITEMS + 1)
                            + ") AS i");
            write(store, List.of(), new ZLinkStorePut(TARGET, new byte[] {1}, null));
            var keys = new ArrayList<ZLinkStoreKey>();
            ZLinkStoreScanCursor cursor = null;
            do {
                var page = page(store, cursor);
                page.items().forEach(item -> keys.add(item.key()));
                cursor = page.nextCursor();
            } while (cursor != null);
            assertEquals(List.of(TARGET), keys);
        }
    }

    @Test
    void deadlineCancelsBlockedStatement() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var store =
                        new ZLinkPostgresqlLocationStore(
                                named(db, "deadline").setOperationTimeout(Duration.ofMillis(500)));
                var blocker = db.connect();
                var statement = blocker.createStatement()) {
            installMutationPause(db, "target");
            blocker.setAutoCommit(false);
            statement.execute("SELECT pg_advisory_xact_lock(" + ADVISORY_TEST_LOCK + ")");
            var pending =
                    store.write(
                            request(List.of(), new ZLinkStorePut(TARGET, new byte[0], null)), null);
            long started = System.nanoTime();
            db.awaitActivity("deadline", "advisory");
            failed(pending);
            assertTrue(System.nanoTime() - started < Duration.ofMillis(1500).toNanos());
            assertFalse(blocker.isClosed());
            assertInstanceOf(ZLinkStoreReadMissing.class, await(store.read(TARGET, null)));
        }
    }

    @Test
    void connectionHandshakeUsesTheOperationDeadline() throws Exception {
        try (var server =
                new java.net.ServerSocket(0, 2, java.net.InetAddress.getLoopbackAddress())) {
            var host = server.getInetAddress().getHostAddress();
            if (host.contains(":")) host = "[" + host + "]";
            var options =
                    new ZLinkPostgresqlLocationOptions()
                            .setConnectionString(
                                    "jdbc:postgresql://"
                                            + host
                                            + ":"
                                            + server.getLocalPort()
                                            + "/postgres")
                            .setNamespace(NAMESPACE)
                            .setOperationTimeout(Duration.ofMillis(150));
            try (var store = new ZLinkPostgresqlLocationStore(options)) {
                var pending = store.read(TARGET, null).toCompletableFuture();
                var failure =
                        assertThrows(
                                ExecutionException.class,
                                () -> pending.get(800, TimeUnit.MILLISECONDS));
                assertInstanceOf(IOException.class, failure.getCause());
            }
        }
    }

    @Test
    void cancellationBeforeIoDoesNotCommit() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var store = new ZLinkPostgresqlLocationStore(named(db, "cancel"))) {
            var cancelled = new AtomicBoolean(true);
            var write = request(List.of(), new ZLinkStorePut(TARGET, new byte[0], null));
            assertThrows(
                    java.util.concurrent.CancellationException.class,
                    () -> await(store.write(write, cancelled::get)));
            assertEquals(
                    0,
                    db.number(
                            "SELECT count(*) FROM pg_stat_activity WHERE"
                                    + " application_name='cancel'"));
        }
    }

    private static void installMutationPause(PostgresqlTestDatabase db, String key)
            throws Exception {
        db.execute(
                """
                CREATE FUNCTION %1$s.wait_for_test_lock() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                  IF NEW.key=convert_to('%2$s','UTF8') THEN PERFORM pg_advisory_xact_lock(%4$d); END IF;
                  RETURN NEW;
                END $$;
                CREATE TRIGGER wait_for_test_lock BEFORE INSERT ON %3$s
                FOR EACH ROW EXECUTE FUNCTION %1$s.wait_for_test_lock();
                """
                        .formatted(
                                db.quotedSchema(),
                                key,
                                db.table("location_record"),
                                ADVISORY_TEST_LOCK));
    }

    static ZLinkPostgresqlLocationOptions named(PostgresqlTestDatabase db, String name) {
        var options = db.options();
        return options.setConnectionString(
                PostgresqlTestDatabase.withParameter(
                        options.connectionString(), "ApplicationName=" + name));
    }

    static ZLinkStoreWriteRequest request(
            List<ZLinkStoreCondition> conditions, ZLinkStoreMutation... mutations) {
        return new ZLinkStoreWriteRequest(conditions, List.of(mutations));
    }

    static ZLinkStoreWriteApplied write(
            ZLinkPostgresqlLocationStore store,
            List<ZLinkStoreCondition> conditions,
            ZLinkStoreMutation... mutations)
            throws Exception {
        return applied(store, conditions, List.of(mutations));
    }

    static ZLinkStoreScanPage page(ZLinkPostgresqlLocationStore store, ZLinkStoreScanCursor cursor)
            throws Exception {
        return LocationProviderContract.page(store, "", cursor, 1);
    }

    static void failed(CompletionStage<?> operation) {
        var failure = assertThrows(ExecutionException.class, () -> await(operation));
        assertStoreFailure(failure.getCause());
    }
}
