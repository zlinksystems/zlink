package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationStoreFailureException;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreId;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;
import systems.zlink.framework.testsupport.ZLinkLocationContentionFixture;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

final class ZLinkLocationStoreFormatStartupTest {
    private static final ZLinkStoreKey STORE_ID = new ZLinkStoreKey("store-id");
    private static final ZLinkStoreKey FORMAT = new ZLinkStoreKey("zlink:v12:format");
    private static final ZLinkStoreKey FLOOR = new ZLinkStoreKey("zlink:v12:generation-floor");
    private static final String LEGACY_PREFIX = "zlink:v11:capacity:";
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
        var inner = new ZLinkInMemoryProviderLocationStore();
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
    @ValueSource(strings = {"zlink:v12:format", "zlink:v12:generation-floor"})
    void unwrittenConversionKeyIsWrittenAgain(String key) throws Exception {
        for (boolean lost : new boolean[] {false, true}) {
            var store = new FormatWriteStore();
            store.key = new ZLinkStoreKey(key);
            store.skipWrite = true;
            store.loseResponse = lost;
            try (var host = start(store)) {
                startup(host);
            }
            assertEquals("1", value(store.inner, FLOOR));
            assertEquals("single-store", value(store.inner, FORMAT));
            assertEquals(2, store.written.stream().filter(store.key::equals).count());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"zlink:v12:format", "zlink:v12:generation-floor"})
    void repeatedWriteFailureEndsWithOriginalFailure(String key) {
        var target = new ZLinkStoreKey(key);
        var injected = new CopyOnWriteArrayList<IllegalStateException>();
        var store = new CountingConversionStore();
        store.onWrite =
                (request, attempt) -> {
                    if (!request.mutations().stream()
                            .map(ZLinkStoreMutation::key)
                            .anyMatch(target::equals)) return null;
                    if (attempt > 2)
                        return CompletableFuture.failedFuture(
                                new IllegalArgumentException("unexpected write " + attempt));
                    var error = new IllegalStateException("write refused " + attempt);
                    injected.add(error);
                    return CompletableFuture.failedFuture(error);
                };
        var failure = conversionFailure(store, () -> false);

        assertInstanceOf(ZLinkLocationStoreFailureException.class, failure);
        assertEquals(2, injected.size());
        assertSame(injected.getLast(), failure.getCause());
        assertEquals(2, store.writeCount(target));
        if (target.equals(FLOOR)) {
            assertEquals(0, store.writeCount(FORMAT));
        } else {
            assertEquals(1, store.writeCount(FLOOR));
            assertNull(value(store.inner, FORMAT));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"zlink:v12:format", "zlink:v12:generation-floor"})
    void secondWriteFailureEndsTheConversionAlsoAfterAConflict(String key) {
        var target = new ZLinkStoreKey(key);
        var store = new CountingConversionStore();
        store.onWrite =
                (request, attempt) -> {
                    if (!request.mutations().stream()
                            .map(ZLinkStoreMutation::key)
                            .anyMatch(target::equals)) return null;
                    return switch (attempt) {
                        case 1, 3 ->
                                CompletableFuture.failedFuture(
                                        new IllegalStateException("write refused " + attempt));
                        case 2 ->
                                CompletableFuture.completedFuture(
                                        new ZLinkStoreWriteConflict(Instant.now()));
                        default -> null;
                    };
                };

        var failure = conversionFailure(store, () -> false);

        assertInstanceOf(ZLinkLocationStoreFailureException.class, failure);
        assertEquals("write refused 3", failure.getCause().getMessage());
        assertEquals(3, store.writeCount(target));
    }

    @Test
    void failedWritesOfDifferentKeysCountTogether() {
        var store = new CountingConversionStore();
        store.onWrite =
                (request, attempt) -> {
                    boolean floor =
                            request.mutations().stream()
                                    .map(ZLinkStoreMutation::key)
                                    .anyMatch(FLOOR::equals);
                    if (floor) put(store.inner, FLOOR, "1");
                    return CompletableFuture.failedFuture(
                            new IllegalStateException(floor ? "floor" : "format"));
                };

        var failure = conversionFailure(store, () -> false);

        assertInstanceOf(ZLinkLocationStoreFailureException.class, failure);
        assertEquals("format", failure.getCause().getMessage());
        assertEquals(1, store.writeCount(FLOOR));
        assertEquals(1, store.writeCount(FORMAT));
    }

    @Test
    void cancellationDuringTheAggregateScanStaysACancellation() {
        var cancelled = new AtomicBoolean();
        var store = new CountingConversionStore();
        store.onScan =
                request -> {
                    if (cancelled.getAndSet(true))
                        return CompletableFuture.failedFuture(
                                new IllegalArgumentException("unexpected scan"));
                    return CompletableFuture.completedFuture(new ZLinkStoreScanExpired());
                };

        var failure = conversionFailure(store, cancelled::get);

        assertInstanceOf(CancellationException.class, failure);
        assertEquals(1, store.scans.get());
        assertEquals(List.of(), store.writes);
    }

    private static Throwable conversionFailure(
            CountingConversionStore store, BooleanSupplier cancelled) {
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

    @ParameterizedTest
    @ValueSource(strings = {"zlink:v12:format", "zlink:v12:generation-floor"})
    void cancellationAfterConflictStopsBeforeRedecision(String key) {
        var target = new ZLinkStoreKey(key);
        var cancelled = new AtomicBoolean();
        var readsAtCancel = new AtomicInteger();
        var scansAtCancel = new AtomicInteger();
        var writesAtCancel = new AtomicInteger();
        var store = new CountingConversionStore();
        store.onWrite =
                (request, attempt) -> {
                    if (!request.mutations().stream()
                            .map(ZLinkStoreMutation::key)
                            .anyMatch(target::equals)) return null;
                    cancelled.set(true);
                    readsAtCancel.set(store.reads.get());
                    scansAtCancel.set(store.scans.get());
                    writesAtCancel.set(store.writes.size());
                    return CompletableFuture.completedFuture(
                            new ZLinkStoreWriteConflict(Instant.now()));
                };
        var failure = conversionFailure(store, cancelled::get);

        assertInstanceOf(CancellationException.class, failure);
        assertEquals(1, store.writeCount(target));
        assertEquals(readsAtCancel.get(), store.reads.get());
        assertEquals(scansAtCancel.get(), store.scans.get());
        assertEquals(writesAtCancel.get(), store.writes.size());
    }

    @ParameterizedTest
    @ValueSource(strings = {"zlink:v12:format", "zlink:v12:generation-floor"})
    void cancellationDuringRedecisionReadStopsBeforeNextOperation(String key) {
        var target = new ZLinkStoreKey(key);
        var cancelled = new AtomicBoolean();
        var writeFailed = new AtomicBoolean();
        var readsAtCancel = new AtomicInteger();
        var scansAtCancel = new AtomicInteger();
        var writesAtCancel = new AtomicInteger();
        var store = new CountingConversionStore();
        store.afterRead =
                readKey -> {
                    if (writeFailed.get()
                            && readKey.equals(target)
                            && cancelled.compareAndSet(false, true)) {
                        readsAtCancel.set(store.reads.get());
                        scansAtCancel.set(store.scans.get());
                        writesAtCancel.set(store.writes.size());
                    }
                };
        store.onWrite =
                (request, attempt) -> {
                    if (!request.mutations().stream()
                            .map(ZLinkStoreMutation::key)
                            .anyMatch(target::equals)) return null;
                    if (attempt > 1)
                        return CompletableFuture.failedFuture(
                                new IllegalArgumentException("unexpected write " + attempt));
                    writeFailed.set(true);
                    return CompletableFuture.failedFuture(
                            new IllegalStateException("write refused"));
                };
        var failure = conversionFailure(store, cancelled::get);

        assertInstanceOf(CancellationException.class, failure);
        assertTrue(cancelled.get());
        assertEquals(1, store.writeCount(target));
        assertEquals(readsAtCancel.get(), store.reads.get());
        assertEquals(scansAtCancel.get(), store.scans.get());
        assertEquals(writesAtCancel.get(), store.writes.size());
    }

    @Test
    void generationFloorWrittenByAnotherNodeIsValidated() throws Exception {
        for (boolean lost : new boolean[] {false, true}) {
            var store = new FormatWriteStore();
            store.key = FLOOR;
            store.writtenBefore = "0";
            store.loseResponse = lost;
            try (var host = start(store)) {
                assertInstanceOf(ZLinkConfigurationException.class, startupFailure(host));
            }
            assertEquals("0", value(store.inner, FLOOR));
            assertNull(value(store.inner, FORMAT));
        }
    }

    /** Records read/scan/write counts and lets tests intercept writes per key attempt. */
    private static final class CountingConversionStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner = new ZLinkInMemoryProviderLocationStore();
        private final ZLinkStoreId storeId = ZLinkStoreId.random();
        private final AtomicInteger reads = new AtomicInteger();

        CountingConversionStore() {
            put(inner, STORE_ID, storeId.bytes());
        }

        private final AtomicInteger scans = new AtomicInteger();
        private final List<ZLinkStoreKey> writes = new CopyOnWriteArrayList<>();
        private final Map<ZLinkStoreKey, AtomicInteger> attempts =
                new java.util.concurrent.ConcurrentHashMap<>();
        private java.util.function.Consumer<ZLinkStoreKey> afterRead = ignored -> {};
        private java.util.function.BiFunction<
                        ZLinkStoreWriteRequest, Integer, CompletionStage<ZLinkStoreWriteResult>>
                onWrite = (request, attempt) -> null;
        private java.util.function.Function<
                        ZLinkStoreScanRequest, CompletionStage<ZLinkStoreScanResult>>
                onScan = request -> null;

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
            var intercepted = onScan.apply(request);
            return intercepted != null ? intercepted : inner.scan(request, cancellation);
        }
    }

    /** Controls the first write of one conversion key and records every key that a host writes. */
    private static final class FormatWriteStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner = new ZLinkInMemoryProviderLocationStore();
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

    @Test
    void threeHostsConvertTheSameStoreBeforeOtherWrites() throws Exception {
        var scenario = ZLinkLocationContentionFixture.scenario("concurrentStartupConversion");
        var expected = scenario.required("expected");
        var records = scenario.required("records");
        String mesh = scenario.required("mesh").asText();
        int startupCount = scenario.required("startupCount").asInt();
        ProbeStore store = new ProbeStore();
        put(
                store.inner,
                new ZLinkStoreKey("zlink:v11:object-counter"),
                scenario.required("legacyNextObjectGeneration").asText());
        put(
                store.inner,
                new ZLinkStoreKey("zlink:v11:authority-owner-counter"),
                scenario.required("legacyNextAuthorityOwnerGeneration").asText());
        for (var record : records) {
            var descriptor = record.required("descriptorRoutingIdHex");
            if (!descriptor.isNull()) {
                seedDescriptor(
                        store.inner,
                        mesh,
                        RoutingId.fromHex(descriptor.asText()),
                        "v11-owner-" + descriptor.asText());
            }
            String rid =
                    URLEncoder.encode(
                            record.required("legacyRid").asText(), StandardCharsets.UTF_8);
            put(
                    store.inner,
                    legacy(mesh, rid),
                    legacyUsage(
                            "{}",
                            "{}",
                            record.required("activeActorSlots").asInt(),
                            record.required("pendingActorSlots").asInt()));
        }
        byte[] binary = new byte[RoutingId.MAX_LENGTH];
        Arrays.fill(binary, (byte) 0xff);
        RoutingId binaryRid = RoutingId.from(binary);
        seedDescriptor(store.inner, mesh, binaryRid, "v11-owner-binary");
        put(
                store.inner,
                legacy(mesh, URLEncoder.encode(binaryRid.toString(), StandardCharsets.UTF_8)),
                legacyUsage("{}", "{}", 5, 0));
        put(store.inner, legacy(mesh, "%FF%00"), legacyUsage("{}", "{}", 6, 0));
        store.concurrentStartups = startupCount;
        var hosts = new ArrayList<ZLinkFrameworkRuntime>();
        try {
            for (int i = 0; i < startupCount; i++) hosts.add(start(store, mesh));
            for (var host : hosts) startup(host);
        } finally {
            hosts.forEach(ZLinkFrameworkRuntime::close);
        }

        assertEquals(CURRENT_FORMAT, value(store.inner, FORMAT));
        assertEquals(expected.required("generationFloor").asText(), value(store.inner, FLOOR));
        for (var record : records) {
            String hex = record.required("expectedRoutingIdHex").asText();
            assertEquals(
                    record.required("activeActorSlots").asText(),
                    value(store.inner, capacity(mesh, hex, "actors", "active")));
            var pending = record.required("pendingActorSlots");
            assertEquals(
                    pending.asInt() == 0 ? null : pending.asText(),
                    value(store.inner, capacity(mesh, hex, "actors", "pending")));
            assertNull(value(store.inner, capacity(mesh, hex, "spots", "active")));
        }
        assertNull(value(store.inner, capacity(mesh, "31", "actors", "active")));
        assertEquals(
                "5", value(store.inner, capacity(mesh, binaryRid.toHex(), "actors", "active")));
        assertEquals("6", value(store.inner, capacity(mesh, "ff00", "actors", "active")));
        var remaining =
                (ZLinkStoreScanPageResult)
                        store.inner
                                .scan(
                                        new ZLinkStoreScanRequest(LEGACY_PREFIX, null, 1000),
                                        () -> false)
                                .toCompletableFuture()
                                .join();
        assertEquals(
                expected.required("remainingLegacyRecords").asInt(),
                remaining.value().items().size());
        assertEquals(startupCount, store.initialScans.get());
        assertEquals(records.size() + 2, store.moved.get());
        assertEquals(
                expected.required("writesBeforeConversion").asInt(), store.prematureWrites.get());
    }

    @Test
    void resumesAfterOneRecordMovedAndAnInterruptedStartup() throws Exception {
        ProbeStore store = new ProbeStore();
        put(store.inner, legacy("a"), legacyUsage("{}", "{}", 2, 0));
        put(store.inner, legacy("b"), legacyUsage("{}", "{}", 3, 0));
        store.interruptAfterFirstRecord = true;
        try (var host = start(store)) {
            assertInstanceOf(ZLinkConfigurationException.class, startupFailure(host));
        }
        assertNull(value(store.inner, FORMAT));
        assertEquals("1", value(store.inner, FLOOR));
        assertEquals(1, store.moved.get());
        assertEquals(0, store.prematureWrites.get());

        store.interruptAfterFirstRecord = false;
        store.loseNextResponse = true;
        try (var host = start(store)) {
            startup(host);
        }
        assertEquals(CURRENT_FORMAT, value(store.inner, FORMAT));
        assertEquals("1", value(store.inner, FLOOR));
        assertEquals("2", value(store.inner, capacity("61", "actors", "active")));
        assertEquals("3", value(store.inner, capacity("62", "actors", "active")));
        assertEquals(2, store.moved.get());
        assertEquals(0, store.prematureWrites.get());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "pendingV11Aggregate",
                "flatV11Capacity",
                "rawRidV11Capacity",
                "ambiguousRawAndDisplayRid"
            })
    void convertsV11StoreAccordingToSharedFixture(String name) throws Exception {
        var scenario = ZLinkLocationContentionFixture.scenario("v11ConversionCases");
        String mesh = scenario.required("mesh").asText();
        var example = scenario.required("cases").required(name);
        var store = new ZLinkInMemoryProviderLocationStore();
        for (var hex : example.required("descriptorRoutingIdHexes")) {
            seedDescriptor(
                    store, mesh, RoutingId.fromHex(hex.asText()), "v11-owner-" + hex.asText());
        }
        var rows = example.required("rows");
        for (var row : rows) {
            put(
                    store,
                    new ZLinkStoreKey(row.required("key").asText()),
                    row.required("value").asText());
        }

        var expected = example.required("expected");
        switch (expected.required("startup").asText()) {
            case "configurationError" -> {
                try (var host = start(store, mesh)) {
                    assertInstanceOf(ZLinkConfigurationException.class, startupFailure(host));
                }
                assertNull(value(store, FORMAT));
                if (name.equals("pendingV11Aggregate")) assertNull(value(store, FLOOR));
                for (var row : rows) {
                    assertEquals(
                            row.required("value").asText(),
                            value(store, new ZLinkStoreKey(row.required("key").asText())));
                }
            }
            case "converted" -> {
                try (var host = start(store, mesh)) {
                    startup(host);
                }
                assertEquals(CURRENT_FORMAT, value(store, FORMAT));
                for (var row : rows) {
                    assertNull(value(store, new ZLinkStoreKey(row.required("key").asText())));
                }
                for (Map.Entry<String, JsonNode> counter :
                        expected.required("counters").properties()) {
                    assertEquals(
                            counter.getValue().asText(),
                            value(store, new ZLinkStoreKey(counter.getKey())));
                }
                for (var key : expected.required("absentCounters")) {
                    assertNull(value(store, new ZLinkStoreKey(key.asText())));
                }
            }
            default -> fail("Unknown fixture outcome: " + expected);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3})
    void settlesV11AggregateBeforeConvertingCapacity(int state) throws Exception {
        boolean prepared = state == 1;
        var clock = new StoreClock();
        var store = new ZLinkInMemoryProviderLocationStore(clock);
        claimLegacyOwner(store, Duration.ofSeconds(1));
        var aggregate = UUID.fromString("00000000-0000-4000-8000-0000000000a2");
        var aggregateKey = new ZLinkStoreKey("zlink:v11:aggregate:" + aggregate + ":1");
        put(store, aggregateKey, legacyAggregateRecord(aggregate, state));
        put(store, legacy("a"), legacyUsage("{}", "{}", 2, prepared ? 1 : 0));
        clock.now = clock.now.plusSeconds(1);

        try (var host = start(store)) {
            startup(host);
        }
        assertNull(value(store, aggregateKey));
        assertNull(value(store, legacy("a")));
        assertEquals("2", value(store, capacity("61", "actors", "active")));
        assertNull(value(store, capacity("61", "actors", "pending")));
        assertEquals(CURRENT_FORMAT, value(store, FORMAT));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void liveV11AggregateOwnerStopsStartupWithoutChangingStore(int state) throws Exception {
        var store = new ZLinkInMemoryProviderLocationStore();
        claimLegacyOwner(store, Duration.ofMinutes(1));
        var earlier = UUID.fromString("00000000-0000-4000-8000-0000000000a1");
        var live = UUID.fromString("00000000-0000-4000-8000-0000000000a2");
        put(
                store,
                new ZLinkStoreKey("zlink:v11:aggregate:" + earlier + ":1"),
                legacyAggregateRecord(earlier, 0, "expired-owner"));
        put(
                store,
                new ZLinkStoreKey("zlink:v11:aggregate:" + live + ":1"),
                legacyAggregateRecord(live, state));
        put(store, legacy("a"), legacyUsage("{}", "{}", 2, state == 1 ? 1 : 0));
        var before = snapshot(store);

        try (var host = start(store)) {
            assertInstanceOf(ZLinkConfigurationException.class, startupFailure(host));
        }

        var after = snapshot(store);
        assertEquals(
                before.stream().map(ZLinkStoreScanItem::key).toList(),
                after.stream().map(ZLinkStoreScanItem::key).toList());
        for (int i = 0; i < before.size(); i++) {
            var oldValue = before.get(i).value();
            var newValue = after.get(i).value();
            assertEquals(oldValue.version(), newValue.version());
            assertEquals(oldValue.expiresAt(), newValue.expiresAt());
            assertArrayEquals(oldValue.bytes(), newValue.bytes());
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

    private static void claimLegacyOwner(ZLinkLocationStore store, Duration ttl) {
        var repository = new ZLinkProviderLocationRepository(store);
        var lease =
                assertInstanceOf(
                        ZLinkOwnerLeaseClaimed.class,
                        repository.claimOwnerLease("v11-owner", ttl).toCompletableFuture().join());
        assertEquals(1L, lease.token().leaseGeneration());
    }

    private static final class StoreClock extends Clock {
        private Instant now = Instant.now();

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return Clock.fixed(now, zone);
        }

        @Override
        public Instant instant() {
            return now;
        }
    }

    @Test
    void brokenInventoryOfOneV11AggregateDoesNotStopSettlingTheOthers() throws Exception {
        var store = new ZLinkInMemoryProviderLocationStore();
        var brokenId = UUID.fromString("00000000-0000-4000-8000-0000000000a2");
        var healthyId = UUID.fromString("00000000-0000-4000-8000-0000000000a3");
        var brokenKey = new ZLinkStoreKey("zlink:v11:aggregate:" + brokenId + ":1");
        var healthyKey = new ZLinkStoreKey("zlink:v11:aggregate:" + healthyId + ":1");
        var brokenRootKey =
                new ZLinkStoreKey("zlink:v11:aggregate-inventory:" + brokenId + ":1:root");
        byte[] broken = legacyAggregateRecord(brokenId, 0);
        put(store, brokenKey, broken);
        put(store, healthyKey, legacyAggregateRecord(healthyId, 0));
        put(store, brokenRootKey, "{}");

        var logged = new ArrayList<String>();
        var capture =
                new java.util.logging.Handler() {
                    @Override
                    public void publish(java.util.logging.LogRecord record) {
                        logged.add(record.getMessage());
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        var root = java.util.logging.Logger.getLogger("");
        root.addHandler(capture);
        try (var host = start(store)) {
            startup(host);
            ZLinkTelemetryTestFence.awaitIdle();
        } finally {
            root.removeHandler(capture);
        }

        // 01-location-runtime.ko.md:521: every DataLost is logged with the Store key
        assertTrue(
                logged.stream()
                        .anyMatch(message -> message.contains("storeKey=" + brokenKey.value())),
                logged.toString());
        assertNull(value(store, healthyKey));
        assertArrayEquals(broken, bytes(store, brokenKey));
        assertEquals("{}", value(store, brokenRootKey));
    }

    @Test
    void uncompensatablePreparedAggregateStopsBeforeOtherWrites() throws Exception {
        var store = new ZLinkInMemoryProviderLocationStore();
        var stagingId = UUID.fromString("00000000-0000-4000-8000-0000000000a2");
        var preparedId = UUID.fromString("00000000-0000-4000-8000-0000000000a3");
        var stagingKey = new ZLinkStoreKey("zlink:v11:aggregate:" + stagingId + ":1");
        var preparedKey = new ZLinkStoreKey("zlink:v11:aggregate:" + preparedId + ":1");
        byte[] staging = legacyAggregateRecord(stagingId, false);
        byte[] prepared = legacyAggregateRecord(preparedId, true);
        put(store, stagingKey, staging);
        put(store, preparedKey, prepared);
        var capacityKey = legacy("a");
        String capacity = legacyUsage("{}", "{}", 2, 0);
        put(store, capacityKey, capacity);

        try (var host = start(store)) {
            assertInstanceOf(ZLinkConfigurationException.class, startupFailure(host));
        }
        assertArrayEquals(staging, bytes(store, stagingKey));
        assertArrayEquals(prepared, bytes(store, preparedKey));
        assertEquals(capacity, value(store, capacityKey));
        assertNull(value(store, FLOOR));
        assertNull(value(store, FORMAT));
    }

    @Test
    void omitsZeroCountersFromTheBatchAndRejectsAnOversizedBatchAtomically() throws Exception {
        // One batch holds 2048 keys: the Store ID, the old record and 2046 counters.
        ProbeStore fit = new ProbeStore();
        put(fit.inner, legacy("a"), legacyUsage(types(2045, 1), types(20, 0), 1, 0));
        try (var host = start(fit)) {
            startup(host);
        }
        assertEquals(CURRENT_FORMAT, value(fit.inner, FORMAT));
        assertEquals(
                "1", value(fit.inner, capacity("61", "spot-type\0userSpot\0type2044", "active")));
        assertNull(value(fit.inner, capacity("61", "spot-type\0userSpot\0type0", "pending")));
        assertNull(value(fit.inner, legacy("a")));
        assertEquals(1, fit.moved.get());

        ProbeStore oversized = new ProbeStore();
        put(oversized.inner, legacy("a"), legacyUsage(types(2046, 1), "{}", 1, 0));
        try (var host = start(oversized)) {
            var failure = startupFailure(host);
            assertInstanceOf(ZLinkConfigurationException.class, failure);
            assertTrue(failure.getMessage().contains("batch key limit"), failure.toString());
        }
        assertNull(value(oversized.inner, FORMAT));
        assertNotNull(value(oversized.inner, legacy("a")));
        assertNull(value(oversized.inner, capacity("61", "actors", "active")));
        assertEquals(0, oversized.moved.get());
        assertEquals(0, oversized.prematureWrites.get());
    }

    @Test
    void conflictingCounterStopsWithoutChangingEitherRecord() throws Exception {
        ProbeStore store = new ProbeStore();
        String old = legacyUsage("{}", "{}", 2, 0);
        var counter = capacity("61", "actors", "active");
        put(store.inner, legacy("a"), old);
        put(store.inner, counter, "7");
        store.limitConversionAttempts = true;
        try (var host = start(store)) {
            var failure = startupFailure(host);
            assertInstanceOf(ZLinkConfigurationException.class, failure);
            assertTrue(failure.getMessage().contains("counter"), failure.toString());
        }
        assertEquals(old, value(store.inner, legacy("a")));
        assertEquals("7", value(store.inner, counter));
        assertEquals(1, store.conversionAttempts.get());
    }

    @Test
    void zeroCapacityWithLostResponseFinishes() throws Exception {
        ProbeStore store = new ProbeStore();
        put(store.inner, legacy("a"), legacyUsage("{}", "{}", 0, 0));
        store.loseNextResponse = true;
        try (var host = start(store)) {
            startup(host);
        }
        assertNull(value(store.inner, legacy("a")));
        assertEquals(CURRENT_FORMAT, value(store.inner, FORMAT));
    }

    @Test
    void missingOldRecordAfterConflictFinishesEvenWithoutCounter() throws Exception {
        ProbeStore store = new ProbeStore();
        put(store.inner, legacy("a"), legacyUsage("{}", "{}", 2, 0));
        store.deleteBeforeConflict = true;
        try (var host = start(store)) {
            startup(host);
        }
        assertNull(value(store.inner, legacy("a")));
        assertNull(value(store.inner, capacity("61", "actors", "active")));
        assertEquals(CURRENT_FORMAT, value(store.inner, FORMAT));
    }

    @Test
    void unchangedOldRecordWithoutCountersIsRetried() throws Exception {
        ProbeStore store = new ProbeStore();
        put(store.inner, legacy("a"), legacyUsage("{}", "{}", 2, 0));
        store.conflictOnce = true;
        try (var host = start(store)) {
            startup(host);
        }
        assertNull(value(store.inner, legacy("a")));
        assertEquals("2", value(store.inner, capacity("61", "actors", "active")));
        assertEquals(2, store.conversionAttempts.get());
    }

    @Test
    void changedOldRecordIsRetriedWithNewBytes() throws Exception {
        ProbeStore store = new ProbeStore();
        put(store.inner, legacy("a"), legacyUsage("{}", "{}", 2, 0));
        store.replaceBeforeConflict = true;
        try (var host = start(store)) {
            startup(host);
        }
        assertNull(value(store.inner, legacy("a")));
        assertEquals("3", value(store.inner, capacity("61", "actors", "active")));
        assertEquals(2, store.conversionAttempts.get());
    }

    private static ZLinkFrameworkRuntime start(ZLinkLocationStore store) {
        return start(store, "mesh");
    }

    private static ZLinkFrameworkRuntime start(ZLinkLocationStore store, String mesh) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.addRouteMesh(mesh).listen("inproc://format-test-" + UUID.randomUUID());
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

    private static void seedDescriptor(
            ZLinkLocationStore store, String mesh, RoutingId rid, String ownerId) {
        var repository = new ZLinkProviderLocationRepository(store);
        var owner =
                assertInstanceOf(
                        ZLinkOwnerLeaseClaimed.class,
                        repository
                                .claimOwnerLease(ownerId, Duration.ofMinutes(1))
                                .toCompletableFuture()
                                .join());
        var node =
                new ZLinkMeshNodeDescriptor(
                        mesh,
                        rid,
                        1,
                        1,
                        "tcp://127.0.0.1:7100",
                        Map.of(),
                        1,
                        List.of(),
                        ZLinkMeshNodeObjectRole.SERVER,
                        Optional.empty(),
                        100,
                        new ZLinkPlacementCapacity(
                                new ZLinkCapacityUsage(0, 0, 0),
                                new ZLinkCapacityUsage(0, 0, 0),
                                List.of()),
                        new ZLinkActivationConcurrency(0, 8),
                        Optional.empty(),
                        ZLinkFrameworkRuntimeState.SERVING,
                        "seeded-v11",
                        ownerId,
                        owner.token().leaseGeneration(),
                        Instant.now());
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                repository
                        .updateMeshNode(node, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .join()
                        .status());
    }

    private static byte[] legacyAggregateRecord(UUID aggregate, boolean prepared) throws Exception {
        return legacyAggregateRecord(aggregate, prepared ? 1 : 0);
    }

    /** State 0 staging, 1 prepared, 2 committed, 3 aborted (v11 aggregate record layout). */
    private static byte[] legacyAggregateRecord(UUID aggregate, int state) throws Exception {
        return legacyAggregateRecord(aggregate, state, "v11-owner");
    }

    private static byte[] legacyAggregateRecord(UUID aggregate, int state, String owner)
            throws Exception {
        var bytes = new ByteArrayOutputStream();
        try (var record = new DataOutputStream(bytes)) {
            record.writeByte(state);
            record.writeLong(aggregate.getMostSignificantBits());
            record.writeLong(aggregate.getLeastSignificantBits());
            record.writeLong(1);
            record.writeUTF("mesh");
            record.writeUTF("61");
            record.writeLong(1);
            record.writeUTF(owner);
            record.writeLong(1);
            record.writeInt(32);
            record.write(new byte[32]);
            record.writeInt(1);
            record.writeInt(0);
            record.writeBoolean(false);
            record.writeInt(1);
            record.writeInt(32);
            record.write(new byte[32]);
        }
        return bytes.toByteArray();
    }

    private static String types(int count, int value) {
        var fields = new ArrayList<String>();
        for (int i = 0; i < count; i++) fields.add("\"user_spot\\u0000type" + i + "\":" + value);
        return "{" + String.join(",", fields) + "}";
    }

    private static String legacyUsage(
            String activeTypes, String pendingTypes, int active, int pending) {
        return """
        {"active":{"actors":%d,"spots":0,"spotTypes":%s},
         "pending":{"actors":%d,"spots":0,"spotTypes":%s}}
        """
                .formatted(active, activeTypes, pending, pendingTypes);
    }

    private static ZLinkStoreKey legacy(String rid) {
        return legacy("mesh", rid);
    }

    private static ZLinkStoreKey legacy(String mesh, String rid) {
        return new ZLinkStoreKey(LEGACY_PREFIX + mesh + ":" + rid);
    }

    private static ZLinkStoreKey capacity(String hex, String dimension, String state) {
        return capacity("mesh", hex, dimension, state);
    }

    private static ZLinkStoreKey capacity(String mesh, String hex, String dimension, String state) {
        return new ZLinkStoreKey(
                "zlink:v12:capacity\0" + mesh + "\0" + hex + "\0" + dimension + "\0" + state);
    }

    private static String value(ZLinkLocationStore store, ZLinkStoreKey key) {
        byte[] bytes = bytes(store, key);
        return bytes == null ? null : new String(bytes, StandardCharsets.UTF_8);
    }

    private static byte[] bytes(ZLinkLocationStore store, ZLinkStoreKey key) {
        var read = store.read(key, () -> false).toCompletableFuture().join();
        return read instanceof ZLinkStoreReadFound found ? found.value().bytes() : null;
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

    private static final class ProbeStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner = new ZLinkInMemoryProviderLocationStore();
        private final AtomicInteger initialScans = new AtomicInteger();
        private final CompletableFuture<Void> allScanning = new CompletableFuture<>();
        private final AtomicInteger moved = new AtomicInteger();
        private final AtomicInteger prematureWrites = new AtomicInteger();
        private int concurrentStartups;
        private volatile boolean interruptAfterFirstRecord;
        private volatile boolean loseNextResponse;
        private boolean limitConversionAttempts;
        private boolean conflictOnce;
        private boolean deleteBeforeConflict;
        private boolean replaceBeforeConflict;
        private final AtomicInteger conversionAttempts = new AtomicInteger();

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            boolean convertsRecord =
                    request.mutations().stream()
                            .anyMatch(
                                    mutation ->
                                            mutation instanceof ZLinkStoreDelete delete
                                                    && delete.key()
                                                            .value()
                                                            .startsWith(LEGACY_PREFIX));
            if (convertsRecord) {
                int attempt = conversionAttempts.incrementAndGet();
                if (limitConversionAttempts && attempt > 1)
                    return CompletableFuture.failedFuture(
                            new ZLinkConfigurationException("unexpected repeated conversion"));
                if (attempt == 1
                        && (conflictOnce || deleteBeforeConflict || replaceBeforeConflict)) {
                    if (deleteBeforeConflict) {
                        inner.write(
                                        new ZLinkStoreWriteRequest(
                                                List.of(),
                                                List.of(new ZLinkStoreDelete(legacy("a")))),
                                        cancellation)
                                .toCompletableFuture()
                                .join();
                    } else if (replaceBeforeConflict) {
                        put(inner, legacy("a"), legacyUsage("{}", "{}", 3, 0));
                    }
                    return CompletableFuture.completedFuture(
                            new ZLinkStoreWriteConflict(Instant.now()));
                }
            }
            if (convertsRecord && interruptAfterFirstRecord && moved.get() > 0) {
                return CompletableFuture.failedFuture(
                        new ZLinkConfigurationException("injected startup interruption"));
            }
            boolean storeId =
                    request.mutations().size() == 1
                            && request.mutations().getFirst() instanceof ZLinkStorePut put
                            && put.key().equals(STORE_ID);
            boolean formatMetadata =
                    request.mutations().size() == 1
                            && request.mutations().getFirst() instanceof ZLinkStorePut put
                            && (put.key().equals(FLOOR) || put.key().equals(FORMAT));
            if (!convertsRecord && !storeId && !formatMetadata && value(inner, FORMAT) == null) {
                prematureWrites.incrementAndGet();
            }
            return inner.write(request, cancellation)
                    .thenCompose(
                            result -> {
                                if (convertsRecord && result instanceof ZLinkStoreWriteApplied) {
                                    moved.incrementAndGet();
                                    if (loseNextResponse) {
                                        loseNextResponse = false;
                                        return CompletableFuture.failedFuture(
                                                new IllegalStateException(
                                                        "lost conversion response"));
                                    }
                                }
                                return CompletableFuture.completedFuture(result);
                            });
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            var result = inner.scan(request, cancellation);
            if (concurrentStartups > 0
                    && request.prefix().equals(LEGACY_PREFIX)
                    && !allScanning.isDone()) {
                if (initialScans.incrementAndGet() == concurrentStartups) {
                    assertNull(value(inner, FORMAT));
                    assertEquals(0, prematureWrites.get());
                    allScanning.complete(null);
                }
                return allScanning.thenCompose(ignored -> result);
            }
            return result;
        }
    }
}
