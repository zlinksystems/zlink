package systems.zlink.framework.locations.contract;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.*;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locationprovider.*;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

public abstract class LocationProviderContract {
    public static final ZLinkStoreCancellation NEVER = () -> false;

    static final Duration EXPIRY_RETENTION = Duration.ofSeconds(3);

    // PM 결정 2026-12-09: 직접 연결·load≤16에서 PostgreSQL·etcd·Redis 각 30회 모두 deadline 안(PM 결정 A) —
    // /mnt/nas/work/logs/start/pgm3/
    private static final int UNCONDITIONAL_ADD_COUNT = 16;

    protected interface Fixture extends AutoCloseable {
        ZLinkLocationStore store();

        void advanceTo(Instant time) throws Exception;

        WriteResponseHold holdWriteResponse() throws Exception;

        void awaitTransportClosed() throws Exception;
    }

    protected abstract Fixture openLocation(Instant clock) throws Exception;

    private Fixture openLocation() throws Exception {
        return openLocation(null);
    }

    @Test
    void closeFromCompletion() throws Exception {
        exerciseClose(true);
    }

    @Test
    void closeDrains() throws Exception {
        exerciseClose(false);
    }

    private void exerciseClose(boolean fromCompletion) throws Exception {
        var fixture = openLocation();
        try (AutoCloseable cleanup = () -> StoreCloseContract.closeFixture(fixture)) {
            var store = fixture.store();
            var key = key("close");
            var write =
                    new ZLinkStoreWriteRequest(
                            List.of(), List.of(new ZLinkStorePut(key, new byte[] {1}, null)));
            StoreCloseContract.verify(
                    fromCompletion,
                    (AutoCloseable) store,
                    fixture.holdWriteResponse(),
                    () -> store.write(write, NEVER),
                    () -> store.read(key, NEVER),
                    ZLinkStoreWriteApplied.class,
                    fixture::awaitTransportClosed);
        }
    }

    @Test
    void exactReadObservation() throws Exception {
        // spi.exact-read-observation
        try (var fixture = openLocation()) {
            var store = fixture.store();
            var key = key("one");
            var absent =
                    assertInstanceOf(ZLinkStoreReadMissing.class, await(store.read(key, NEVER)));
            assertNotNull(absent.storeNow());
            byte[] bytes = {0, -1};
            var retention = Duration.ofMinutes(5).plusNanos(1);
            var write =
                    applied(
                            store,
                            List.of(new ZLinkStoreMissingCondition(key)),
                            List.of(new ZLinkStorePut(key, bytes, retention)));
            var value = found(store, key);
            assertArrayEquals(bytes, value.bytes());
            assertEquals(write.putVersions().get(key), value.version());
            assertEquals(write.storeNow().plusMillis(retention.toMillis() + 1), value.expiresAt());
            assertFalse(value.storeNow().isBefore(write.storeNow()));
            put(store, key, bytes, null);
            assertNull(found(store, key).expiresAt());
        }
    }

    @Test
    void retentionUpperBound() throws Exception {
        // spi.retention-upper-bound — Location SPI §3 Retention and §10.
        var limit = Instant.ofEpochMilli(MAX_STORE_TIME_MILLIS);
        var clock = limit.minus(Duration.ofHours(2));
        try (var fixture = openLocation(clock)) {
            var store = fixture.store();
            var accepted = key("at-limit");
            var rejected = key("above-limit");
            var payload = new byte[] {1};
            var retention = Duration.between(clock, limit);
            put(store, accepted, payload, retention);
            assertEquals(limit, found(store, accepted).expiresAt());
            var request =
                    new ZLinkStoreWriteRequest(
                            List.of(),
                            List.of(new ZLinkStorePut(rejected, payload, retention.plusMillis(1))));
            assertArgumentError(() -> await(store.write(request, NEVER)));
            missing(store, rejected);
        }
    }

    @Test
    void retentionUpperBoundPrecedesConflictAndCorrupt() throws Exception {
        var clock = Instant.ofEpochMilli(MAX_STORE_TIME_MILLIS).minus(Duration.ofHours(2));
        try (var fixture = openLocation(clock)) {
            verifyRetentionUpperBoundOrder(fixture.store(), clock);
        }
    }

    public static void verifyRetentionUpperBoundOrder(ZLinkLocationStore store, Instant clock)
            throws Exception {
        var updated = key("updated");
        var rejected = key("above-limit");
        var counter = key("counter");
        var initial =
                applied(
                        store,
                        List.of(),
                        List.of(
                                new ZLinkStorePut(updated, new byte[] {1}, Duration.ofHours(1)),
                                new ZLinkStorePut(rejected, new byte[] {2}, null),
                                new ZLinkStorePut(counter, new byte[] {'x'}, null)));
        var overflow =
                Duration.between(clock, Instant.ofEpochMilli(MAX_STORE_TIME_MILLIS)).plusMillis(1);
        var valid = new ZLinkStorePut(updated, new byte[] {3}, null);
        var invalid = new ZLinkStorePut(rejected, new byte[] {4}, overflow);
        var add = new ZLinkStoreAdd(counter, 1);
        var falseCondition = new ZLinkStoreMissingCondition(updated);
        var corruptCondition = new ZLinkStoreSumAtMostCondition(List.of(counter), 1, 1);
        var requests =
                List.of(
                        new ZLinkStoreWriteRequest(
                                List.of(falseCondition), List.of(valid, invalid)),
                        new ZLinkStoreWriteRequest(
                                List.of(corruptCondition), List.of(valid, invalid)),
                        new ZLinkStoreWriteRequest(List.of(), List.of(valid, add, invalid)));

        var initialExpiry = initial.storeNow().plus(Duration.ofHours(1));
        for (var request : requests) {
            assertAll(
                    () ->
                            assertArgumentError(
                                    () -> {
                                        var result = await(store.write(request, NEVER));
                                        fail(
                                                "Expected retention argument error, received "
                                                        + result);
                                    }),
                    () -> assertUnchanged(store, updated, initial, new byte[] {1}, initialExpiry),
                    () -> assertUnchanged(store, rejected, initial, new byte[] {2}, null),
                    () -> assertUnchanged(store, counter, initial, new byte[] {'x'}, null));
        }
    }

    private static void assertUnchanged(
            ZLinkLocationStore store,
            ZLinkStoreKey key,
            ZLinkStoreWriteApplied initial,
            byte[] bytes,
            Instant expiresAt)
            throws Exception {
        var value = found(store, key);
        assertArrayEquals(bytes, value.bytes());
        assertEquals(initial.putVersions().get(key), value.version());
        assertEquals(expiresAt, value.expiresAt());
    }

    @Test
    void expiredAndDurable() throws Exception {
        // spi.expired-and-durable
        try (var fixture = openLocation()) {
            var store = fixture.store();
            var expiry = key("expiry");
            var durable = key("durable");
            put(store, expiry, new byte[] {1}, EXPIRY_RETENTION);
            put(store, durable, new byte[] {2}, null);
            fixture.advanceTo(found(store, expiry).expiresAt());
            missing(store, expiry);
            assertArrayEquals(new byte[] {2}, found(store, durable).bytes());
            applied(store, List.of(), List.of(new ZLinkStoreDelete(durable)));
            missing(store, durable);
        }
    }

    @Test
    void atomicConflict() throws Exception {
        // spi.atomic-conflict
        try (var fixture = openLocation()) {
            var store = fixture.store();
            var existing = key("existing");
            var absent = key("absent");
            var version = put(store, existing, new byte[] {1}, null).putVersions().get(existing);
            conflict(
                    store,
                    List.of(
                            new ZLinkStoreMissingCondition(absent),
                            new ZLinkStoreMissingCondition(existing)),
                    List.of(
                            new ZLinkStoreDelete(existing),
                            new ZLinkStorePut(absent, new byte[] {2}, null)));
            assertEquals(version, found(store, existing).version());
            assertArrayEquals(new byte[] {1}, found(store, existing).bytes());
            missing(store, absent);
            var live = put(store, existing, new byte[] {3}, null).putVersions().get(existing);
            var mutations =
                    List.<ZLinkStoreMutation>of(
                            new ZLinkStorePut(existing, new byte[] {4}, null),
                            new ZLinkStorePut(absent, new byte[] {5}, null));
            conflict(store, List.of(new ZLinkStoreVersionCondition(existing, version)), mutations);
            assertEquals(live, found(store, existing).version());
            assertArrayEquals(new byte[] {3}, found(store, existing).bytes());
            missing(store, absent);
            var applied =
                    applied(
                            store,
                            List.of(new ZLinkStoreVersionCondition(existing, live)),
                            mutations);
            assertNotEquals(live, applied.putVersions().get(existing));
        }
    }

    @Test
    void expiredVersionConflict() throws Exception {
        // spi.expired-version-conflict
        try (var fixture = openLocation()) {
            var store = fixture.store();
            var key = key("expiry");
            var other = key("other");
            put(store, key, new byte[] {1}, EXPIRY_RETENTION);
            var value = found(store, key);
            fixture.advanceTo(value.expiresAt());
            conflict(
                    store,
                    List.of(new ZLinkStoreVersionCondition(key, value.version())),
                    List.of(new ZLinkStorePut(other, new byte[] {2}, null)));
            missing(store, key);
            missing(store, other);
            applied(
                    store,
                    List.of(new ZLinkStoreMissingCondition(key)),
                    List.of(new ZLinkStorePut(key, new byte[] {3}, null)));
        }
    }

    @Test
    void valueConditionIdentity() throws Exception {
        // spi.value-condition-identity
        try (var fixture = openLocation()) {
            var store = fixture.store();
            var key = key("source");
            var target = key("target");
            byte[] bytes = {1};
            var before = put(store, key, bytes, null);
            var after = put(store, key, bytes, EXPIRY_RETENTION);
            assertNotEquals(before.putVersions().get(key), after.putVersions().get(key));
            assertNotNull(found(store, key).expiresAt());
            var condition = List.<ZLinkStoreCondition>of(new ZLinkStoreValueCondition(key, bytes));
            var mutation =
                    List.<ZLinkStoreMutation>of(new ZLinkStorePut(target, new byte[] {2}, null));
            var version = applied(store, condition, mutation).putVersions().get(target);
            fixture.advanceTo(found(store, key).expiresAt());
            conflict(store, condition, mutation);
            put(store, key, new byte[] {3}, null);
            conflict(store, condition, mutation);
            applied(store, List.of(), List.of(new ZLinkStoreDelete(key)));
            conflict(store, condition, mutation);
            assertEquals(version, found(store, target).version());
            assertArrayEquals(new byte[] {2}, found(store, target).bytes());
        }
    }

    @Test
    void maximumAtomicBatch() throws Exception {
        // spi.maximum-atomic-batch
        try (var fixture = openLocation()) {
            var store = fixture.store();
            var items = new ArrayList<ZLinkStorePut>();
            int bytesPerKey = (int) (MAXIMUM_ENCODED_BATCH_BYTES / MAXIMUM_BATCH_KEYS);
            for (int i = 0; i < MAXIMUM_BATCH_KEYS; i++) {
                var key = key("batch/%04d".formatted(i));
                var bytes = new byte[bytesPerKey - key.value().length()];
                bytes[0] = (byte) i;
                items.add(new ZLinkStorePut(key, bytes, null));
            }
            var written = applied(store, List.of(), new ArrayList<>(items));
            assertEquals(items.size(), written.putVersions().size());
            var scanned =
                    scanAll(
                            store,
                            "batch/",
                            page(store, "batch/", null, MAXIMUM_SCAN_ITEMS),
                            MAXIMUM_SCAN_ITEMS);
            assertEquals(items.size(), scanned.size());
            for (int i = 0; i < items.size(); i++) {
                var expected = items.get(i);
                var actual = scanned.get(i);
                assertEquals(expected.key(), actual.key());
                assertArrayEquals(expected.bytes(), actual.value().bytes());
                assertEquals(written.putVersions().get(actual.key()), actual.value().version());
            }
        }
    }

    @Test
    void snapshotValidity() throws Exception {
        // spi.snapshot-validity
        try (var fixture = openLocation()) {
            var store = fixture.store();
            put(store, key("scan/a"), new byte[] {1}, null);
            put(store, key("scan/b"), new byte[] {2}, null);
            put(store, key("scan/c"), new byte[] {3}, null);
            var first = page(store, "scan/", null, 1);
            put(store, key("scan/d"), new byte[] {4}, null);
            put(store, key("scan/b"), new byte[] {9}, null);
            applied(store, List.of(), List.of(new ZLinkStoreDelete(key("scan/c"))));
            var items = scanAll(store, "scan/", first, 1);
            assertEquals(
                    List.of(key("scan/a"), key("scan/b"), key("scan/c")),
                    items.stream().map(ZLinkStoreScanItem::key).toList());
            for (int i = 0; i < items.size(); i++)
                assertArrayEquals(new byte[] {(byte) (i + 1)}, items.get(i).value().bytes());
            assertInstanceOf(
                    ZLinkStoreScanExpired.class,
                    await(
                            store.scan(
                                    new ZLinkStoreScanRequest(
                                            "scan/", new ZLinkStoreScanCursor("invalid"), 1),
                                    NEVER)));
        }
    }

    @Test
    void snapshotClock() throws Exception {
        // spi.snapshot-clock
        try (var fixture = openLocation()) {
            var store = fixture.store();
            put(store, key("scan/a"), new byte[] {1}, null);
            var retention = EXPIRY_RETENTION;
            var applied = put(store, key("scan/b"), new byte[] {2}, retention);
            var first = page(store, "scan/", null, 1);
            var expiry = applied.storeNow().plus(retention);
            assertTrue(expiry.isAfter(first.storeNow()));
            fixture.advanceTo(expiry);
            var pages = readPages(store, "scan/", first, 1);
            for (var page : pages) assertEquals(first.storeNow(), page.storeNow());
            var items = flatten(pages);
            assertEquals(
                    List.of(key("scan/a"), key("scan/b")),
                    items.stream().map(ZLinkStoreScanItem::key).toList());
            assertNull(items.getFirst().value().expiresAt());
            assertEquals(expiry, items.getLast().value().expiresAt());
            assertEquals(first.storeNow(), items.getLast().value().storeNow());
        }
    }

    @Test
    void cursorPageBounds() throws Exception {
        // spi.cursor-page-bounds (Location SPI §5:206–216, §10:422–437)
        try (var fixture = openLocation()) {
            var store = fixture.store();
            String maximumPrefix = "é".repeat(MAXIMUM_KEY_BYTES / 2);
            page(store, maximumPrefix, null, 1);
            assertArgumentError(
                    () ->
                            await(
                                    store.scan(
                                            new ZLinkStoreScanRequest(maximumPrefix + "x", null, 1),
                                            NEVER)));
            assertArgumentError(
                    () ->
                            await(
                                    store.scan(
                                            new ZLinkStoreScanRequest(
                                                    "", new ZLinkStoreScanCursor(""), 1),
                                            NEVER)));
            var maximum = new ZLinkStoreScanCursor("x".repeat(MAXIMUM_CURSOR_BYTES));
            assertInstanceOf(
                    ZLinkStoreScanExpired.class,
                    await(store.scan(new ZLinkStoreScanRequest("", maximum, 1), NEVER)));
            var oversized = new ZLinkStoreScanCursor(maximum.value() + "x");
            assertArgumentError(
                    () -> await(store.scan(new ZLinkStoreScanRequest("", oversized, 1), NEVER)));

            String cursorPrefix = "é".repeat(MAXIMUM_KEY_BYTES / 2 - 1) + "/";
            put(store, key(cursorPrefix + "a"), new byte[] {1}, null);
            put(store, key(cursorPrefix + "b"), new byte[] {2}, null);
            var cursorPages = readPages(store, cursorPrefix, page(store, cursorPrefix, null, 1), 1);
            assertTrue(cursorPages.size() > 1);
            assertEquals(
                    List.of(key(cursorPrefix + "a"), key(cursorPrefix + "b")),
                    flatten(cursorPages).stream().map(ZLinkStoreScanItem::key).toList());

            // Three full values and a fourth adjusted to finish one byte below the limit.
            var large = new byte[MAX_VALUE_BYTES];
            for (int i = 0; i < 3; i++) put(store, key("large/" + i), large, null);
            int overhead = encodedItemBytes("large/0".length(), 0);
            int remainder = MAXIMUM_ENCODED_PAGE_BYTES - 1 - 3 * MAX_VALUE_BYTES - 4 * overhead;
            put(store, key("large/3"), new byte[remainder], null);
            put(store, key("large/4"), new byte[] {1}, null);
            var bounded = page(store, "large/", null, MAXIMUM_SCAN_ITEMS);
            var largeItems = scanBounded(store, "large/", bounded);
            assertEquals(
                    List.of(
                            key("large/0"),
                            key("large/1"),
                            key("large/2"),
                            key("large/3"),
                            key("large/4")),
                    largeItems.stream().map(ZLinkStoreScanItem::key).toList());
            put(store, key("large/3"), new byte[remainder + 2], null);
            var smaller = page(store, "large/", null, MAXIMUM_SCAN_ITEMS);
            assertEquals(
                    largeItems.stream().map(ZLinkStoreScanItem::key).toList(),
                    scanBounded(store, "large/", smaller).stream()
                            .map(ZLinkStoreScanItem::key)
                            .toList());

            var small = new ArrayList<ZLinkStoreMutation>();
            var expected = new ArrayList<ZLinkStoreKey>();
            for (int i = 0; i <= MAXIMUM_SCAN_ITEMS; i++) {
                var key = key("small/%04d".formatted(i));
                expected.add(key);
                small.add(new ZLinkStorePut(key, new byte[] {1}, null));
            }
            applied(store, List.of(), small);
            assertEquals(
                    expected,
                    scanBounded(store, "small/", page(store, "small/", null, MAXIMUM_SCAN_ITEMS))
                            .stream()
                            .map(ZLinkStoreScanItem::key)
                            .toList());
        }
    }

    @Test
    void unknownCommitReconstruction() throws Exception {
        // spi.unknown-commit-reconstruction
        try (var fixture = openLocation()) {
            var store = fixture.store();
            var key = key("recover");
            byte[] bytes = {9};
            var version = put(store, key, bytes, null).putVersions().get(key);
            var request =
                    new ZLinkStoreWriteRequest(
                            List.of(new ZLinkStoreVersionCondition(key, version)),
                            List.of(new ZLinkStorePut(key, bytes, null)));
            assertThrows(
                    CancellationException.class, () -> await(store.write(request, () -> true)));
            assertEquals(version, found(store, key).version());
            try (var hold = fixture.holdWriteResponse()) {
                var pending = store.write(request, NEVER);
                hold.awaitHeld();
                assertStoreFailure(
                        assertThrows(ExecutionException.class, () -> await(pending)).getCause());
            }
            var read = found(store, key);
            assertArrayEquals(bytes, read.bytes());
            assertNotEquals(version, read.version());
        }
    }

    @Test
    void counterAtomicity() throws Exception {
        // counter.atomicity, Location SPI §2:147–166
        try (var fixture = openLocation()) {
            var store = fixture.store();
            var key = key("counter");
            var add = new ZLinkStoreAdd(key, 1);
            var limited =
                    new ZLinkStoreWriteRequest(
                            List.of(new ZLinkStoreSumAtMostCondition(List.of(key), 1, 1)),
                            List.of(add));
            var left = store.write(limited, NEVER);
            var right = store.write(limited, NEVER);
            var results = List.of(await(left), await(right));
            assertEquals(
                    1, results.stream().filter(ZLinkStoreWriteApplied.class::isInstance).count());
            assertEquals(
                    1, results.stream().filter(ZLinkStoreWriteConflict.class::isInstance).count());
            assertArrayEquals(new byte[] {'1'}, found(store, key).bytes());

            applied(store, List.of(), List.of(new ZLinkStoreDelete(key)));
            var unrestricted = new ZLinkStoreWriteRequest(List.of(), List.of(add));
            var pending =
                    new ArrayList<CompletionStage<ZLinkStoreWriteResult>>(UNCONDITIONAL_ADD_COUNT);
            for (int i = 0; i < UNCONDITIONAL_ADD_COUNT; i++) {
                pending.add(store.write(unrestricted, NEVER));
            }
            var outcomes = new ArrayList<ZLinkStoreWriteResult>(UNCONDITIONAL_ADD_COUNT);
            for (var write : pending) {
                outcomes.add(await(write));
            }
            assertEquals(
                    0, outcomes.stream().filter(ZLinkStoreWriteConflict.class::isInstance).count());
            assertEquals(
                    UNCONDITIONAL_ADD_COUNT,
                    outcomes.stream().filter(ZLinkStoreWriteApplied.class::isInstance).count());
            assertArrayEquals(
                    Integer.toString(UNCONDITIONAL_ADD_COUNT).getBytes(StandardCharsets.US_ASCII),
                    found(store, key).bytes());

            for (var invalid : List.of(new byte[] {'-', '1'}, new byte[] {'x'})) {
                put(store, key, invalid, null);
                assertInstanceOf(ZLinkStoreWriteCorrupt.class, await(store.write(limited, NEVER)));
                assertInstanceOf(
                        ZLinkStoreWriteCorrupt.class, await(store.write(unrestricted, NEVER)));
            }
        }
    }

    static void assertArgumentError(org.junit.jupiter.api.function.Executable action) {
        var error = assertThrows(Exception.class, action);
        assertInstanceOf(
                IllegalArgumentException.class,
                error instanceof ExecutionException ? error.getCause() : error);
    }

    public static List<Throwable> failureTree(Throwable failure) {
        var errors = new ArrayList<Throwable>();
        var visited = Collections.newSetFromMap(new IdentityHashMap<Throwable, Boolean>());
        var remaining = new ArrayDeque<Throwable>();
        remaining.add(failure);
        while (!remaining.isEmpty()) {
            var error = remaining.removeFirst();
            if (!visited.add(error)) continue;
            errors.add(error);
            if (error.getCause() != null) remaining.add(error.getCause());
            Collections.addAll(remaining, error.getSuppressed());
        }
        return errors;
    }

    public static void assertStoreFailure(Throwable failure) {
        assertInstanceOf(Exception.class, failure);
        assertFalse(failure instanceof IllegalArgumentException);
        assertFalse(failure instanceof CancellationException);
    }

    private static int encodedBytes(ZLinkStoreScanPage page) {
        return page.items().stream()
                .mapToInt(
                        item ->
                                encodedItemBytes(
                                        item.key().value().getBytes(StandardCharsets.UTF_8).length,
                                        item.value().bytes().length))
                .sum();
    }

    private static List<ZLinkStoreScanItem> scanAll(
            ZLinkLocationStore store, String prefix, ZLinkStoreScanPage first, int limit)
            throws Exception {
        return flatten(readPages(store, prefix, first, limit));
    }

    private static List<ZLinkStoreScanItem> flatten(List<ZLinkStoreScanPage> pages) {
        return pages.stream().flatMap(page -> page.items().stream()).toList();
    }

    private static List<ZLinkStoreScanPage> readPages(
            ZLinkLocationStore store, String prefix, ZLinkStoreScanPage first, int limit)
            throws Exception {
        var pages = new ArrayList<ZLinkStoreScanPage>();
        var current = first;
        while (true) {
            pages.add(current);
            var cursor = current.nextCursor();
            if (cursor == null) return pages;
            current = page(store, prefix, cursor, limit);
        }
    }

    private static List<ZLinkStoreScanItem> scanBounded(
            ZLinkLocationStore store, String prefix, ZLinkStoreScanPage first) throws Exception {
        var pages = readPages(store, prefix, first, MAXIMUM_SCAN_ITEMS);
        for (var page : pages) {
            assertTrue(page.items().size() <= MAXIMUM_SCAN_ITEMS);
            assertTrue(encodedBytes(page) <= MAXIMUM_ENCODED_PAGE_BYTES);
        }
        return flatten(pages);
    }

    static ZLinkStoreKey key(String value) {
        return new ZLinkStoreKey(value);
    }

    public static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(15, TimeUnit.SECONDS);
    }

    public static ZLinkStoreValue found(ZLinkLocationStore store, ZLinkStoreKey key)
            throws Exception {
        return assertInstanceOf(ZLinkStoreReadFound.class, await(store.read(key, NEVER))).value();
    }

    private static void missing(ZLinkLocationStore store, ZLinkStoreKey key) throws Exception {
        assertInstanceOf(ZLinkStoreReadMissing.class, await(store.read(key, NEVER)));
    }

    private static ZLinkStoreWriteApplied put(
            ZLinkLocationStore store, ZLinkStoreKey key, byte[] bytes, Duration retention)
            throws Exception {
        return applied(store, List.of(), List.of(new ZLinkStorePut(key, bytes, retention)));
    }

    public static ZLinkStoreWriteApplied applied(
            ZLinkLocationStore store,
            List<ZLinkStoreCondition> conditions,
            List<ZLinkStoreMutation> mutations)
            throws Exception {
        return assertInstanceOf(
                ZLinkStoreWriteApplied.class,
                await(store.write(new ZLinkStoreWriteRequest(conditions, mutations), NEVER)));
    }

    private static void conflict(
            ZLinkLocationStore store,
            List<ZLinkStoreCondition> conditions,
            List<ZLinkStoreMutation> mutations)
            throws Exception {
        assertInstanceOf(
                ZLinkStoreWriteConflict.class,
                await(store.write(new ZLinkStoreWriteRequest(conditions, mutations), NEVER)));
    }

    public static ZLinkStoreScanPage page(
            ZLinkLocationStore store, String prefix, ZLinkStoreScanCursor cursor, int limit)
            throws Exception {
        return assertInstanceOf(
                        ZLinkStoreScanPageResult.class,
                        await(store.scan(new ZLinkStoreScanRequest(prefix, cursor, limit), NEVER)))
                .value();
    }
}
