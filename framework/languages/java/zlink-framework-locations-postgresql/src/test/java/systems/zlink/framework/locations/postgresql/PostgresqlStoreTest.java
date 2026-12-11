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
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.regex.Pattern;

class PostgresqlStoreTest {
    private static final ZLinkStoreKey GUARD = new ZLinkStoreKey("guard");
    private static final int ADVISORY_TEST_LOCK = 123456789;
    private static final ZLinkStoreKey TARGET = new ZLinkStoreKey("target");

    @Test
    void fixtureAcceptsKeywordConnectionStringsAndJdbcUrls() {
        String jdbc = "jdbc:postgresql://127.0.0.1:5432/postgres?user=postgres&password=postgres";
        assertEquals(jdbc, PostgresqlTestDatabase.jdbcUrl(jdbc));
        assertEquals(
                jdbc + "&sslmode=disable",
                PostgresqlTestDatabase.jdbcUrl(
                        "Host=127.0.0.1;Port=5432;Username=postgres;Password=postgres;SSL Mode=Disable"));
        assertEquals(
                "jdbc:postgresql://localhost/my%2Fdb?user=a%26b&password=c%2Bd%3De",
                PostgresqlTestDatabase.jdbcUrl(
                        "Host=localhost;Database=my/db;Username=a&b;Password=c+d=e"));
        assertThrows(
                IllegalArgumentException.class,
                () -> PostgresqlTestDatabase.jdbcUrl("Host=localhost;Unknown=value"));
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

    @Test
    void closeRejectsNewWorkWhileResponseIsHeld() throws Exception {
        var requests = new PostgresqlTestDatabase.QueryRequests();
        try (var db = new PostgresqlTestDatabase();
                var proxy = db.responseProxy(requests::forward);
                var store = new ZLinkPostgresqlLocationStore(db.proxiedOptions(proxy))) {
            var admission = new PostgresqlTestDatabase.Admission(store);
            await(store.read(GUARD, null));
            long beforeProbe = admission.workerSubmissions();
            int sqlBeforeProbe = requests.count();
            assertTrue(sqlBeforeProbe > 0, "The fixture must observe the setup read's SQL");
            var response = new CompletableFuture<Void>();
            var pending = admission.holdResponse(response);
            var closing =
                    new FutureTask<Void>(
                            () -> {
                                store.close();
                                assertTrue(pending.isDone());
                                return null;
                            });
            Thread.ofPlatform().daemon().start(closing);
            try {
                admission.awaitClosed(pending, closing);
                assertFalse(closing.isDone(), "Close returned with the response held");
                assertFalse(pending.isDone(), "The response completed before the admission probe");
                var rejected =
                        assertThrows(ExecutionException.class, () -> await(store.read(GUARD, null)))
                                .getCause();
                assertStoreFailure(rejected);
                assertFalse(pending.isDone(), "The response completed during the admission probe");
                assertEquals(
                        beforeProbe, admission.workerSubmissions(), "The probe submitted work");
                assertEquals(sqlBeforeProbe, requests.count(), "The probe submitted SQL");
            } finally {
                response.complete(null);
            }
            closing.get(PostgresqlTestDatabase.WAIT.toMillis(), TimeUnit.MILLISECONDS);
            proxy.awaitConnectionClosed();
            assertEquals(beforeProbe, admission.workerSubmissions(), "The probe submitted work");
            assertEquals(sqlBeforeProbe, requests.count(), "The probe submitted SQL");
        }
    }

    @Test
    void closeDrainsWhenWriteResponseExceedsDeadline() throws Exception {
        var requests = new PostgresqlTestDatabase.QueryRequests();
        try (var db = new PostgresqlTestDatabase();
                var proxy = db.responseProxy(requests::forward);
                var store =
                        new ZLinkPostgresqlLocationStore(
                                db.proxiedOptions(proxy)
                                        .setOperationTimeout(Duration.ofSeconds(1)))) {
            var admission = new PostgresqlTestDatabase.Admission(store);
            long beforeWrite = admission.workerSubmissions();
            int writeRequests;
            try (var hold = proxy.holdWriteResponse()) {
                var write = request(List.of(), new ZLinkStorePut(TARGET, new byte[] {1}, null));
                var pending = store.write(write, null).toCompletableFuture();
                var closing =
                        new FutureTask<Void>(
                                () -> {
                                    store.close();
                                    assertTrue(pending.isDone());
                                    return null;
                                });
                Thread.ofPlatform().daemon().start(closing);
                hold.awaitHeld();
                writeRequests = requests.count();
                assertTrue(writeRequests > 0, "The fixture must observe the write's SQL");
                var failure = assertThrows(ExecutionException.class, () -> await(pending));
                assertStoreFailure(failure.getCause());
                assertTrue(hasDeadlineCause(failure.getCause()), failure::toString);
                closing.get(PostgresqlTestDatabase.WAIT.toMillis(), TimeUnit.MILLISECONDS);
            }
            proxy.awaitConnectionClosed();
            assertEquals(beforeWrite + 1, admission.workerSubmissions(), "Expected one write task");
            assertEquals(writeRequests, requests.count(), "Expected only the write's SQL");
        }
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
    void collidingAdvisoryLocksUseSignedNumberOrderAcrossOppositeBatches() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var first =
                        new ZLinkPostgresqlLocationStore(
                                db.options(), key -> key.value().endsWith("a") ? 2 : -1);
                var second =
                        new ZLinkPostgresqlLocationStore(
                                db.options(), key -> key.value().endsWith("b") ? -1 : 2)) {
            var a = new ZLinkStorePut(new ZLinkStoreKey("1a"), new byte[0], null);
            var b = new ZLinkStorePut(new ZLinkStoreKey("1b"), new byte[0], null);
            var c = new ZLinkStorePut(new ZLinkStoreKey("2a"), new byte[0], null);
            var d = new ZLinkStorePut(new ZLinkStoreKey("2b"), new byte[0], null);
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
            db.advanceTo(Instant.ofEpochMilli(1100));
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
            assertNotNull(page(store, null).nextCursor());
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
    void cursorWithAnotherPrefixIsExpiredWithoutClosingTheSnapshot() throws Exception {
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
            assertEquals(TARGET, page(store, cursor).items().getFirst().key());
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
    void deadlineCancelsBlockedStatementAndCloseRejectsNewOperations() throws Exception {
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
            db.awaitActivity("deadline", "advisory");
            failed(pending);
            assertFalse(blocker.isClosed());
            assertInstanceOf(ZLinkStoreReadMissing.class, await(store.read(TARGET, null)));

            var interrupted =
                    store.write(
                            request(List.of(), new ZLinkStorePut(TARGET, new byte[0], null)), null);
            db.awaitActivity("deadline", "advisory");
            store.close();
            assertTrue(interrupted.toCompletableFuture().isDone());
            store.close();
            var rejected = store.read(TARGET, null);
            assertInstanceOf(
                    IllegalStateException.class,
                    assertThrows(ExecutionException.class, () -> await(rejected)).getCause());
            failed(interrupted);
        }
    }

    @Test
    void snapshotCleanupFailureStillClosesConnectionsAndExecutor() throws Exception {
        try (var db = new PostgresqlTestDatabase()) {
            var failure = new IllegalStateException("snapshot cleanup failed");
            var store =
                    new PostgresqlStore(
                            db.options(),
                            () -> {
                                throw failure;
                            });
            var connection = await(store.run(null, (operation, pooled) -> pooled));
            var result = assertThrows(CompletionException.class, store::close);
            assertSame(failure, result.getCause());
            assertTrue(store.maintenance.isTerminated());
            assertTrue(connection.isClosed());
        }
    }

    @Test
    void closeDrainsAcceptedWriteBeforeCleaningUp() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var store = new ZLinkPostgresqlLocationStore(named(db, "close-drain"));
                var blocker = db.connect();
                var statement = blocker.createStatement();
                var closer = java.util.concurrent.Executors.newSingleThreadExecutor()) {
            installMutationPause(db, "target");
            blocker.setAutoCommit(false);
            statement.execute("SELECT pg_advisory_xact_lock(" + ADVISORY_TEST_LOCK + ")");
            var pending =
                    store.write(
                            request(List.of(), new ZLinkStorePut(TARGET, new byte[0], null)), null);
            db.awaitActivity("close-drain", "advisory");
            var closed = closer.submit(store::close);
            try {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                var rejectedProbe =
                        new ZLinkStoreScanRequest("", new ZLinkStoreScanCursor("invalid"), 1);
                while (true) {
                    try {
                        await(store.scan(rejectedProbe, null));
                    } catch (ExecutionException error) {
                        assertInstanceOf(IllegalStateException.class, error.getCause());
                        break;
                    }
                    assertTrue(System.nanoTime() < deadline);
                    Thread.sleep(10);
                }
                assertFalse(closed.isDone());
            } finally {
                blocker.commit();
            }
            closed.get(5, TimeUnit.SECONDS);
            assertInstanceOf(ZLinkStoreWriteApplied.class, await(pending));
            assertInstanceOf(
                    IllegalStateException.class,
                    assertThrows(ExecutionException.class, () -> await(store.read(TARGET, null)))
                            .getCause());
        }
    }

    // load≤16에서 70건 최대 621 ms(약 8배 여유), 과부하 host(WAL fsync 지연·같은 key 직렬 commit)
    // 결과는 환경 — 근거 NAS logs/start/pgj14/queue-{low,high}.log
    @Test
    void queuesWritesWhileAllWorkersAreBusy() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var store = new ZLinkPostgresqlLocationStore(named(db, "queue"));
                var blocker = db.connect();
                var statement = blocker.createStatement()) {
            installMutationPause(db, "target");
            blocker.setAutoCommit(false);
            statement.execute("SELECT pg_advisory_xact_lock(" + ADVISORY_TEST_LOCK + ")");
            var request = request(List.of(), new ZLinkStorePut(TARGET, new byte[0], null));
            var pending = new ArrayList<CompletionStage<ZLinkStoreWriteResult>>();
            try {
                for (int i = 0; i < 70; i++) pending.add(store.write(request, null));
                db.awaitActivity("queue", "advisory");
                assertFalse(pending.getLast().toCompletableFuture().isDone());
            } finally {
                blocker.commit();
            }
            for (var write : pending) assertInstanceOf(ZLinkStoreWriteApplied.class, await(write));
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
    void cancellationBeforeIoAndAtStatementBoundaryDoesNotCommit() throws Exception {
        try (var db = new PostgresqlTestDatabase();
                var store = new ZLinkPostgresqlLocationStore(named(db, "cancel"));
                var blocker = db.connect();
                var statement = blocker.createStatement()) {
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
            installMutationPause(db, "target");
            blocker.setAutoCommit(false);
            statement.execute("SELECT pg_advisory_xact_lock(" + ADVISORY_TEST_LOCK + ")");
            cancelled.set(false);
            var pending = store.write(write, cancelled::get);
            db.awaitActivity("cancel", "advisory");
            cancelled.set(true);
            blocker.commit();
            assertThrows(java.util.concurrent.CancellationException.class, () -> await(pending));
            assertInstanceOf(ZLinkStoreReadMissing.class, await(store.read(TARGET, null)));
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
        assertInstanceOf(IOException.class, failure.getCause());
    }
}
