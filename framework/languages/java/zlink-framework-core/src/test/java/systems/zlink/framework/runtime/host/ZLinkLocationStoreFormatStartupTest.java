package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationStoreFailureException;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreFormatResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreId;
import systems.zlink.framework.testsupport.ZLinkLocationContentionFixture;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

final class ZLinkLocationStoreFormatStartupTest {
    private static final ZLinkStoreKey STORE_ID = new ZLinkStoreKey("store-id");
    private static final ZLinkStoreKey FORMAT = new ZLinkStoreKey("zlink:v12:format");
    private static final ZLinkStoreKey FLOOR = new ZLinkStoreKey("zlink:v12:generation-floor");
    private static final String CURRENT_FORMAT = "single-store";

    @ParameterizedTest
    @ValueSource(
            strings = {
                "emptyStore",
                "currentFormat",
                "earlierVersion",
                "unknownFormat",
                "earlierVersionStartsMeanwhile"
            })
    void decidesTheStoreFormatAccordingToSharedFixture(String name) throws Exception {
        var scenario = ZLinkLocationContentionFixture.scenario("storeFormatCases");
        assertEquals(FORMAT.value(), scenario.required("key").asText());
        assertEquals(CURRENT_FORMAT, scenario.required("value").asText());
        var example = scenario.required("cases").required(name);
        var inner = ZLinkInMemoryLocationStoreTestAccess.createEmpty();
        for (var row : example.required("rows")) {
            put(
                    inner,
                    new ZLinkStoreKey(row.required("key").asText()),
                    row.required("value").asText());
        }
        var seeded = snapshot(inner);
        var meanwhile = example.get("writtenBeforeMarker");
        ZLinkLocationStore store =
                meanwhile == null
                        ? inner
                        : new WrittenBeforeMarkerStore(
                                inner,
                                new ZLinkStoreKey(meanwhile.required("key").asText()),
                                meanwhile.required("value").asText());

        var expected = example.required("expected");
        String format = expected.required("format").asText();
        switch (expected.required("startup").asText()) {
            case "started" -> {
                try (var host = start(store)) {
                    startup(host);
                }
                assertNotNull(value(inner, STORE_ID));
                if (name.equals("emptyStore")) {
                    assertNull(value(inner, FLOOR));
                }
            }
            case "configurationError" -> {
                try (var host = start(store)) {
                    var failure =
                            assertInstanceOf(
                                    ZLinkConfigurationException.class, startupFailure(host));
                    if (format.equals("converted"))
                        assertEquals(
                                scenario.required("earlierVersionError").asText(),
                                failure.getMessage());
                }
                if (meanwhile == null) {
                    // The host found the marker before its first write.
                    var kept = snapshot(inner);
                    assertEquals(seeded.size(), kept.size());
                    for (int i = 0; i < seeded.size(); i++) {
                        assertEquals(seeded.get(i).key(), kept.get(i).key());
                        assertArrayEquals(
                                seeded.get(i).value().bytes(), kept.get(i).value().bytes());
                    }
                    assertNull(value(inner, STORE_ID));
                }
            }
            default -> fail("Unknown fixture outcome: " + expected);
        }
        assertEquals(format, value(inner, FORMAT));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "v11", "SINGLE-STORE", "converted "})
    void unrecognizedFormatValueStopsBeforeAnyWrite(String marker) {
        var store = ZLinkInMemoryLocationStoreTestAccess.createEmpty();
        put(store, FORMAT, marker);
        try (var host = start(store)) {
            assertInstanceOf(ZLinkConfigurationException.class, startupFailure(host));
        }
        assertEquals(marker, value(store, FORMAT));
        assertNull(value(store, STORE_ID));
        assertNull(value(store, FLOOR));
    }

    @Test
    void emptyStoreInitializesOnlyStoreIdAndFormatWithoutScanning() throws Exception {
        var store = new CountingFormatStore();
        var result =
                new ZLinkProviderLocationRepository(store)
                        .convertStoreFormat(store.storeId, () -> false)
                        .toCompletableFuture()
                        .get(10, TimeUnit.SECONDS);

        assertEquals(ZLinkStoreFormatResult.READY, result);
        assertEquals(CURRENT_FORMAT, value(store.inner, FORMAT));
        assertNull(value(store.inner, FLOOR));
        assertEquals(0, store.scans.get());
        assertEquals(List.of(FORMAT), store.writes);
    }

    @ParameterizedTest
    @ValueSource(strings = {"single-store", "converted"})
    void formatWithoutAResponseIsDecidedByTheStoredValue(String stored) throws Exception {
        var store = new FormatWriteStore();
        store.key = FORMAT;
        store.writtenBefore = stored.equals("converted") ? stored : null;
        store.loseResponse = true;
        try (var host = start(store)) {
            if (stored.equals("converted"))
                assertInstanceOf(ZLinkConfigurationException.class, startupFailure(host));
            else startup(host);
        }
        assertEquals(stored, value(store.inner, FORMAT));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void lostFormatWriteInAReplacedStoreReportsStoreChanged(boolean convertedMarkerInNewStore) {
        var store = new CountingFormatStore();
        store.onWrite =
                (request, attempt) -> {
                    delete(store.inner, STORE_ID);
                    put(store.inner, STORE_ID, ZLinkStoreId.random().bytes());
                    if (convertedMarkerInNewStore) put(store.inner, FORMAT, "converted");
                    return CompletableFuture.failedFuture(
                            new IllegalStateException("lost format reply"));
                };

        var result =
                new ZLinkProviderLocationRepository(store)
                        .convertStoreFormat(store.storeId, () -> false)
                        .toCompletableFuture()
                        .orTimeout(10, TimeUnit.SECONDS)
                        .join();

        assertEquals(ZLinkStoreFormatResult.STORE_CHANGED, result);
        assertEquals(1, store.writeCount(FORMAT));
        assertEquals(convertedMarkerInNewStore ? "converted" : null, value(store.inner, FORMAT));
    }

    @Test
    void unwrittenFormatKeyIsWrittenAgain() throws Exception {
        for (boolean lost : new boolean[] {false, true}) {
            var store = new FormatWriteStore();
            store.key = FORMAT;
            store.skipWrite = true;
            store.loseResponse = lost;
            try (var host = start(store)) {
                startup(host);
            }
            assertNull(value(store.inner, FLOOR));
            assertEquals(CURRENT_FORMAT, value(store.inner, FORMAT));
            assertEquals(2, store.written.stream().filter(FORMAT::equals).count());
        }
    }

    @Test
    void repeatedWriteFailureEndsWithOriginalFailure() {
        var injected = new CopyOnWriteArrayList<IllegalStateException>();
        var store = new CountingFormatStore();
        store.onWrite =
                (request, attempt) -> {
                    if (attempt > 2)
                        return CompletableFuture.failedFuture(
                                new IllegalArgumentException("unexpected write " + attempt));
                    var error = new IllegalStateException("write refused " + attempt);
                    injected.add(error);
                    return CompletableFuture.failedFuture(error);
                };
        var failure = formatFailure(store, () -> false);

        assertInstanceOf(ZLinkLocationStoreFailureException.class, failure);
        assertEquals(2, injected.size());
        assertSame(injected.getLast(), failure.getCause());
        assertEquals(2, store.writeCount(FORMAT));
        assertNull(value(store.inner, FORMAT));
    }

    @Test
    void secondWriteFailureEndsTheCheckAlsoAfterAConflict() {
        var store = new CountingFormatStore();
        store.onWrite =
                (request, attempt) ->
                        switch (attempt) {
                            case 1, 3 ->
                                    CompletableFuture.failedFuture(
                                            new IllegalStateException("write refused " + attempt));
                            case 2 ->
                                    CompletableFuture.completedFuture(
                                            new ZLinkStoreWriteConflict(Instant.now()));
                            default -> null;
                        };

        var failure = formatFailure(store, () -> false);

        assertInstanceOf(ZLinkLocationStoreFailureException.class, failure);
        assertEquals("write refused 3", failure.getCause().getMessage());
        assertEquals(3, store.writeCount(FORMAT));
    }

    @Test
    void cancellationAfterConflictStopsBeforeRedecision() {
        var cancelled = new AtomicBoolean();
        var readsAtCancel = new AtomicInteger();
        var scansAtCancel = new AtomicInteger();
        var writesAtCancel = new AtomicInteger();
        var store = new CountingFormatStore();
        store.onWrite =
                (request, attempt) -> {
                    cancelled.set(true);
                    readsAtCancel.set(store.reads.get());
                    scansAtCancel.set(store.scans.get());
                    writesAtCancel.set(store.writes.size());
                    return CompletableFuture.completedFuture(
                            new ZLinkStoreWriteConflict(Instant.now()));
                };
        var failure = formatFailure(store, cancelled::get);

        assertInstanceOf(CancellationException.class, failure);
        assertEquals(1, store.writeCount(FORMAT));
        assertEquals(readsAtCancel.get(), store.reads.get());
        assertEquals(scansAtCancel.get(), store.scans.get());
        assertEquals(writesAtCancel.get(), store.writes.size());
    }

    @Test
    void cancellationDuringRedecisionReadStopsBeforeNextOperation() {
        var cancelled = new AtomicBoolean();
        var writeFailed = new AtomicBoolean();
        var readsAtCancel = new AtomicInteger();
        var scansAtCancel = new AtomicInteger();
        var writesAtCancel = new AtomicInteger();
        var store = new CountingFormatStore();
        store.afterRead =
                readKey -> {
                    if (writeFailed.get()
                            && readKey.equals(FORMAT)
                            && cancelled.compareAndSet(false, true)) {
                        readsAtCancel.set(store.reads.get());
                        scansAtCancel.set(store.scans.get());
                        writesAtCancel.set(store.writes.size());
                    }
                };
        store.onWrite =
                (request, attempt) -> {
                    if (attempt > 1)
                        return CompletableFuture.failedFuture(
                                new IllegalArgumentException("unexpected write " + attempt));
                    writeFailed.set(true);
                    return CompletableFuture.failedFuture(
                            new IllegalStateException("write refused"));
                };
        var failure = formatFailure(store, cancelled::get);

        assertInstanceOf(CancellationException.class, failure);
        assertTrue(cancelled.get());
        assertEquals(1, store.writeCount(FORMAT));
        assertEquals(readsAtCancel.get(), store.reads.get());
        assertEquals(scansAtCancel.get(), store.scans.get());
        assertEquals(writesAtCancel.get(), store.writes.size());
    }

    private static Throwable formatFailure(CountingFormatStore store, BooleanSupplier cancelled) {
        return assertThrows(
                        CompletionException.class,
                        () ->
                                new ZLinkProviderLocationRepository(store)
                                        .convertStoreFormat(store.storeId, cancelled::getAsBoolean)
                                        .toCompletableFuture()
                                        .orTimeout(10, TimeUnit.SECONDS)
                                        .join())
                .getCause();
    }

    /** Another node writes its marker after this host read none and before it writes its own. */
    private static final class WrittenBeforeMarkerStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner;
        private final ZLinkStoreKey key;
        private final String value;
        private boolean written;

        WrittenBeforeMarkerStore(ZLinkLocationStore inner, ZLinkStoreKey key, String value) {
            this.inner = inner;
            this.key = key;
            this.value = value;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return inner.read(key, cancellation);
        }

        @Override
        public synchronized CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            boolean marker =
                    request.mutations().stream()
                            .anyMatch(
                                    mutation ->
                                            mutation instanceof ZLinkStorePut put
                                                    && put.key().equals(key));
            if (marker && !written) {
                written = true;
                put(inner, key, value);
            }
            return inner.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }
    }

    /** Records read/scan/write counts and lets tests intercept writes per key attempt. */
    private static final class CountingFormatStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner = ZLinkInMemoryLocationStoreTestAccess.createEmpty();
        private final ZLinkStoreId storeId = ZLinkStoreId.random();
        private final AtomicInteger reads = new AtomicInteger();
        private final AtomicInteger scans = new AtomicInteger();
        private final List<ZLinkStoreKey> writes = new CopyOnWriteArrayList<>();
        private final Map<ZLinkStoreKey, AtomicInteger> attempts = new ConcurrentHashMap<>();
        private Consumer<ZLinkStoreKey> afterRead = ignored -> {};
        private BiFunction<ZLinkStoreWriteRequest, Integer, CompletionStage<ZLinkStoreWriteResult>>
                onWrite = (request, attempt) -> null;

        CountingFormatStore() {
            put(inner, STORE_ID, storeId.bytes());
        }

        long writeCount(ZLinkStoreKey key) {
            return writes.stream().filter(key::equals).count();
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            reads.incrementAndGet();
            return inner.read(key, cancellation)
                    .thenApply(
                            result -> {
                                afterRead.accept(key);
                                return result;
                            });
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            var keys = request.mutations().stream().map(ZLinkStoreMutation::key).toList();
            writes.addAll(keys);
            int attempt = 0;
            for (var key : keys) {
                attempt =
                        attempts.computeIfAbsent(key, ignored -> new AtomicInteger())
                                .incrementAndGet();
            }
            var intercepted = onWrite.apply(request, attempt);
            return intercepted != null ? intercepted : inner.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            scans.incrementAndGet();
            return inner.scan(request, cancellation);
        }
    }

    /** Controls the first write of the format key and records every key that a host writes. */
    private static final class FormatWriteStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner = ZLinkInMemoryLocationStoreTestAccess.createEmpty();
        private final List<ZLinkStoreKey> written = new CopyOnWriteArrayList<>();
        private final AtomicBoolean controlled = new AtomicBoolean();
        private ZLinkStoreKey key;
        private String writtenBefore;
        private boolean skipWrite;
        private boolean loseResponse;

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            var keys = request.mutations().stream().map(ZLinkStoreMutation::key).toList();
            written.addAll(keys);
            if (key == null || !keys.contains(key) || !controlled.compareAndSet(false, true))
                return inner.write(request, cancellation);
            if (writtenBefore != null) put(inner, key, writtenBefore);
            CompletionStage<ZLinkStoreWriteResult> response =
                    skipWrite
                            ? CompletableFuture.completedFuture(
                                    new ZLinkStoreWriteConflict(Instant.now()))
                            : inner.write(request, cancellation);
            return loseResponse
                    ? response.thenCompose(
                            ignored ->
                                    CompletableFuture.failedFuture(
                                            new IllegalStateException("no response")))
                    : response;
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }
    }

    private static List<ZLinkStoreScanItem> snapshot(ZLinkLocationStore store) {
        var page =
                assertInstanceOf(
                                ZLinkStoreScanPageResult.class,
                                store.scan(new ZLinkStoreScanRequest("", null, 1000), () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .value();
        assertNull(page.nextCursor());
        return page.items();
    }

    private static ZLinkFrameworkRuntime start(ZLinkLocationStore store) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.addRouteMesh("mesh").listen("inproc://format-test-" + UUID.randomUUID());
        return ZLinkFrameworkRuntimeTestAccess.start(options, new ZLinkJavaBackendAdapterFactory());
    }

    private static void startup(ZLinkFrameworkRuntime runtime) throws Exception {
        ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                .toCompletableFuture()
                .get(10, TimeUnit.SECONDS);
    }

    private static Throwable startupFailure(ZLinkFrameworkRuntime runtime) {
        return assertThrows(
                        CompletionException.class,
                        () ->
                                ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                                        .toCompletableFuture()
                                        .orTimeout(10, TimeUnit.SECONDS)
                                        .join())
                .getCause();
    }

    private static String value(ZLinkLocationStore store, ZLinkStoreKey key) {
        var read = store.read(key, () -> false).toCompletableFuture().join();
        return read instanceof ZLinkStoreReadFound found
                ? new String(found.value().bytes(), StandardCharsets.UTF_8)
                : null;
    }

    private static void put(ZLinkLocationStore store, ZLinkStoreKey key, String value) {
        put(store, key, value.getBytes(StandardCharsets.UTF_8));
    }

    private static void put(ZLinkLocationStore store, ZLinkStoreKey key, byte[] bytes) {
        assertInstanceOf(
                ZLinkStoreWriteApplied.class,
                store.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(), List.of(new ZLinkStorePut(key, bytes, null))),
                                () -> false)
                        .toCompletableFuture()
                        .join());
    }

    private static void delete(ZLinkLocationStore store, ZLinkStoreKey key) {
        assertInstanceOf(
                ZLinkStoreWriteApplied.class,
                store.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(), List.of(new ZLinkStoreDelete(key))),
                                () -> false)
                        .toCompletableFuture()
                        .join());
    }
}
