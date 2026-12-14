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

    protected interface Fixture extends AutoCloseable {
        ZLinkLocationStore store();

        void advanceTo(Instant time) throws Exception;

        WriteResponseHold holdWriteResponse() throws Exception;
    }

    protected abstract Fixture openLocation() throws Exception;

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
    void expiredAndDurable() throws Exception {
        // spi.expired-and-durable
        try (var fixture = openLocation()) {
            var store = fixture.store();
            var expiry = key("expiry");
            var durable = key("durable");
            put(store, expiry, new byte[] {1}, EXPIRY_RETENTION);
            put(store, durable, new byte[] {2}, null);
            fixture.advanceTo(found(store, expiry).expiresAt().plusMillis(1));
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
            fixture.advanceTo(value.expiresAt().plusMillis(1));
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
            fixture.advanceTo(found(store, key).expiresAt().plusMillis(1));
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
            var ordered = scanned.stream().map(ZLinkStoreScanItem::key).toList();
            assertEquals(items.stream().map(ZLinkStorePut::key).toList(), ordered);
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
            assertEquals(List.of(key("scan/a"), key("scan/b"), key("scan/c")), keys(items));
            for (var item : items)
                assertArrayEquals(
                        new byte[] {
                            (byte)
                                    (item.key().value().charAt(item.key().value().length() - 1)
                                            - 'a'
                                            + 1)
                        },
                        item.value().bytes());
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
    protected void snapshotClock() throws Exception {
        // spi.snapshot-clock
        try (var fixture = openLocation()) {
            var store = fixture.store();
            put(store, key("scan/a"), new byte[] {1}, null);
            var retention = EXPIRY_RETENTION;
            var applied = put(store, key("scan/b"), new byte[] {2}, retention);
            var first = page(store, "scan/", null, 1);
            var expiry = applied.storeNow().plus(retention);
            assertTrue(expiry.isAfter(first.storeNow()));
            fixture.advanceTo(expiry.plusMillis(1));
            missing(store, key("scan/b"));
            var pages = readPages(store, "scan/", first, 1);
            for (var page : pages) assertEquals(first.storeNow(), page.storeNow());
            var items = flatten(pages);
            assertEquals(List.of(key("scan/a"), key("scan/b")), keys(items));
            var byKey =
                    items.stream()
                            .collect(
                                    java.util.stream.Collectors.toMap(
                                            ZLinkStoreScanItem::key, item -> item));
            assertNull(byKey.get(key("scan/a")).value().expiresAt());
            assertEquals(expiry, byKey.get(key("scan/b")).value().expiresAt());
            assertEquals(first.storeNow(), byKey.get(key("scan/b")).value().storeNow());
        }
    }

    @Test
    protected void cursorPageBounds() throws Exception {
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
            var maximum = new ZLinkStoreScanCursor("x".repeat(MAXIMUM_CURSOR_BYTES));
            assertInstanceOf(
                    ZLinkStoreScanExpired.class,
                    await(store.scan(new ZLinkStoreScanRequest("", maximum, 1), NEVER)));
            assertArgumentError(
                    () ->
                            await(
                                    store.scan(
                                            new ZLinkStoreScanRequest(
                                                    "", new ZLinkStoreScanCursor(""), 1),
                                            NEVER)));
            assertArgumentError(
                    () ->
                            await(
                                    store.scan(
                                            new ZLinkStoreScanRequest(
                                                    "",
                                                    new ZLinkStoreScanCursor(
                                                            "x".repeat(MAXIMUM_CURSOR_BYTES + 1)),
                                                    1),
                                            NEVER)));

            String cursorPrefix = "é".repeat(MAXIMUM_KEY_BYTES / 2 - 1) + "/";
            put(store, key(cursorPrefix + "a"), new byte[] {1}, null);
            put(store, key(cursorPrefix + "b"), new byte[] {2}, null);
            var cursorPages = readPages(store, cursorPrefix, page(store, cursorPrefix, null, 1), 1);
            assertTrue(cursorPages.size() > 1);
            assertEquals(
                    List.of(key(cursorPrefix + "a"), key(cursorPrefix + "b")),
                    keys(flatten(cursorPages)));

            String byteOrderPrefix = "byte-order/";
            var bmpKey = key(byteOrderPrefix + "\uE000");
            var supplementaryKey = key(byteOrderPrefix + "\uD800\uDC00");
            put(store, supplementaryKey, new byte[] {1}, null);
            put(store, bmpKey, new byte[] {2}, null);
            var byteOrderPages =
                    readPages(store, byteOrderPrefix, page(store, byteOrderPrefix, null, 1), 1);
            assertEquals(List.of(bmpKey, supplementaryKey), keys(flatten(byteOrderPages)));

            // Three full values and a fourth near the page limit.
            var large = new byte[MAXIMUM_VALUE_BYTES];
            for (int i = 0; i < 3; i++) put(store, key("large/" + i), large, null);
            put(store, key("large/3"), new byte[0], null);
            int metadata = 0;
            for (int i = 0; i < 4; i++) {
                var item = found(store, key("large/" + i));
                metadata += ("large/" + i).getBytes(StandardCharsets.UTF_8).length;
                metadata += item.version().value().getBytes(StandardCharsets.UTF_8).length;
            }
            int remainder = MAXIMUM_ENCODED_PAGE_BYTES - 1 - 3 * MAXIMUM_VALUE_BYTES - metadata;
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
                    keys(largeItems));
            put(store, key("large/3"), new byte[remainder + 2], null);
            var smaller = page(store, "large/", null, MAXIMUM_SCAN_ITEMS);
            assertEquals(
                    List.of(
                            key("large/0"),
                            key("large/1"),
                            key("large/2"),
                            key("large/3"),
                            key("large/4")),
                    keys(scanBounded(store, "large/", smaller)));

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
                    keys(
                            scanBounded(
                                    store,
                                    "small/",
                                    page(store, "small/", null, MAXIMUM_SCAN_ITEMS))));
        }
    }

    @Test
    protected void unknownCommitReconstruction() throws Exception {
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
            assertCancelledBeforeStart(store, request, key, version);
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
    protected void cancellationBeforeStartDoesNotWrite() throws Exception {
        // 02 §6: the pre-start rule also applies to in-process stores.
        try (var fixture = openLocation()) {
            var store = fixture.store();
            var key = key("prestart");
            var version = put(store, key, new byte[] {1}, null).putVersions().get(key);
            var request =
                    new ZLinkStoreWriteRequest(
                            List.of(new ZLinkStoreVersionCondition(key, version)),
                            List.of(new ZLinkStorePut(key, new byte[] {2}, null)));
            assertCancelledBeforeStart(store, request, key, version);
        }
    }

    private static void assertCancelledBeforeStart(
            ZLinkLocationStore store,
            ZLinkStoreWriteRequest request,
            ZLinkStoreKey key,
            ZLinkStoreVersion version)
            throws Exception {
        assertThrows(CancellationException.class, () -> await(store.write(request, () -> true)));
        assertEquals(version, found(store, key).version());
    }

    public static void assertArgumentError(org.junit.jupiter.api.function.Executable action) {
        var error = assertThrows(Exception.class, action);
        assertInstanceOf(
                IllegalArgumentException.class,
                error instanceof ExecutionException ? error.getCause() : error);
    }

    private static List<ZLinkStoreKey> keys(List<ZLinkStoreScanItem> items) {
        return items.stream().map(ZLinkStoreScanItem::key).toList();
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
                                item.key().value().getBytes(StandardCharsets.UTF_8).length
                                        + item.value()
                                                .version()
                                                .value()
                                                .getBytes(StandardCharsets.UTF_8)
                                                .length
                                        + item.value().bytes().length)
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
