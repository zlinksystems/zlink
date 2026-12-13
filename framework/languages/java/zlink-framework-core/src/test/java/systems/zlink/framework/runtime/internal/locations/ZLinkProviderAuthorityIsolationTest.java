package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAggregateCommitTestFixture.withPreparedAttempt;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreDelete;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanCursor;
import systems.zlink.framework.locationprovider.ZLinkStoreScanPageResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Predicate;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

/**
 * Row isolation of malformed authority scan keys (Q01) and verified aggregate cleanup (X01), #66.
 */
final class ZLinkProviderAuthorityIsolationTest {
    private static final systems.zlink.framework.locationprovider.ZLinkStoreCancellation OPEN =
            () -> false;
    private static final ZLinkStoreCancellation REPO_OPEN = () -> false;
    private static final String AGGREGATE_ROWS = "zlink:v11:aggregate";

    @Test
    void malformedAuthorityScanKeyIsObservedAndSkippedWhileValidRowsAndCursorContinue() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(1, UUID.randomUUID(), 1);
        var provider = fixture.store();
        String healthy = fixture.request().participants().getFirst().authorityKey();
        var emptyId = new ZLinkStoreKey("authority\0actor\0");
        var emptySpotId = new ZLinkStoreKey("authority\0spot\0");
        var unknownKind = new ZLinkStoreKey("authority\0thing\0x");
        var noSeparator = new ZLinkStoreKey("authority\0actor");
        byte[] invalid = {'{'};
        var malformed = List.of(emptyId, emptySpotId, unknownKind, noSeparator);
        for (var key : malformed) {
            put(provider, key, invalid);
        }
        var before = snapshot(provider, "authority\0");

        var observed = new ArrayList<String>();
        var capture =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        observed.add(record.getMessage());
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        var root = Logger.getLogger("");
        root.addHandler(capture);
        var seen = new ArrayList<String>();
        try {
            var repository = fixture.repository();
            Optional<ZLinkAuthorityScanCursor> cursor = Optional.empty();
            int pages = 0;
            do {
                var page =
                        assertInstanceOf(
                                ZLinkAuthorityPage.class,
                                repository
                                        .list("", cursor, 1, REPO_OPEN)
                                        .toCompletableFuture()
                                        .join());
                page.items().forEach(item -> seen.add(item.key()));
                cursor = page.nextCursor();
                pages++;
                assertTrue(pages < 20, "scan did not terminate");
            } while (cursor.isPresent());

            assertEquals(List.of(healthy), seen);
            assertEquals(
                    ZLinkAggregateAbortResult.ALREADY_ABORTED,
                    repository
                            .abortAggregate(
                                    new ZLinkAggregateFence(UUID.randomUUID(), 3), REPO_OPEN)
                            .toCompletableFuture()
                            .join());
            repository
                    .removeAllByOwner(new ZLinkLocationOwnerToken("idle-owner", 1))
                    .toCompletableFuture()
                    .join();
            ZLinkTelemetryTestFence.awaitIdle();
        } finally {
            root.removeHandler(capture);
        }

        String all = String.join("\n", observed);
        assertTrue(all.contains("kind=actor id= storeKey=authority\\0actor\\0"), all);
        assertTrue(all.contains("kind=spot id= storeKey=authority\\0spot\\0"), all);
        assertTrue(all.contains("storeKey=authority\\0thing\\0x"), all);
        assertTrue(all.contains("storeKey=authority\\0actor"), all);
        assertEquals(before, snapshot(provider, "authority\0"));
        for (var key : malformed) {
            var found =
                    assertInstanceOf(
                            ZLinkStoreReadFound.class,
                            provider.read(key, OPEN).toCompletableFuture().join());
            assertArrayEquals(invalid, found.value().bytes());
        }
    }

    @Test
    void terminalAbortWithCorruptParticipantEndsOnlyThatAggregateWithDataLostAndKeepsEverything() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(2, UUID.randomUUID(), 1);
        var provider = fixture.store();
        var fence = seal(fixture);
        putAbortedRecord(provider, fixture, fence);
        put(
                provider,
                new ZLinkStoreKey(inventoryPrefix(fence) + "participant:1:authorityPayload"),
                new byte[] {9, 9, 9});
        var before = snapshot(provider, AGGREGATE_ROWS);

        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                fixture.repository()
                                        .abortAggregate(fence, REPO_OPEN)
                                        .toCompletableFuture()
                                        .join());

        assertEquals(
                ZLinkFrameworkErrorKind.DATA_LOST,
                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        assertEquals(before, snapshot(provider, AGGREGATE_ROWS));
    }

    @Test
    void terminalAbortWithoutRootIsCleanupFinishedAndTheRecordGoes() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(2, UUID.randomUUID(), 1);
        var provider = fixture.store();
        var fence = seal(fixture);
        putAbortedRecord(provider, fixture, fence);
        remove(provider, inventoryPrefix(fence) + "root");

        // no root means nothing to verify (01-location-runtime.ko.md:1688); leftover pages and
        // participant records are removed by the ordinary prefix delete
        assertEquals(
                ZLinkAggregateAbortResult.ABORTED,
                fixture.repository().abortAggregate(fence, REPO_OPEN).toCompletableFuture().join());

        assertTrue(snapshot(provider, AGGREGATE_ROWS).isEmpty());
    }

    @Test
    void terminalAbortWithoutRootAndWithoutRowsIsAlreadyCleaned() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(1, UUID.randomUUID(), 1);
        var fence = fenceOf(fixture);
        putAbortedRecord(fixture.store(), fixture, fence);

        assertEquals(
                ZLinkAggregateAbortResult.ABORTED,
                fixture.repository().abortAggregate(fence, REPO_OPEN).toCompletableFuture().join());

        assertTrue(snapshot(fixture.store(), AGGREGATE_ROWS).isEmpty());
        assertInstanceOf(
                ZLinkStoreReadMissing.class,
                fixture.store()
                        .read(ZLinkProviderAuthorityRepository.aggregateKey(fence), OPEN)
                        .toCompletableFuture()
                        .join());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void abortDeletesInventoryPagesAndParticipantsThenRootThenAggregateLast(boolean terminal) {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(2, UUID.randomUUID(), 1);
        var recording = new RecordingStore(fixture.store());
        var repository = new ZLinkProviderAuthorityRepository(recording);
        var fence = terminal ? seal(fixture, repository) : sealAndPrepare(fixture, repository);
        if (terminal) {
            putAbortedRecord(recording, fixture, fence);
        }
        recording.deleted.clear();

        repository.abortAggregate(fence, REPO_OPEN).toCompletableFuture().join();

        String prefix = inventoryPrefix(fence);
        String aggregate = ZLinkProviderAuthorityRepository.aggregateKey(fence).value();
        var order = recording.deleted;
        int aggregateAt = order.indexOf(aggregate);
        int rootAt = order.indexOf(prefix + "root");
        assertTrue(aggregateAt >= 0 && rootAt >= 0, order.toString());
        assertEquals(
                order.size() - 1, aggregateAt, "aggregate record must be deleted last: " + order);
        for (int index = 0; index < order.size(); index++) {
            if (order.get(index).startsWith(prefix) && index != rootAt) {
                assertTrue(index < rootAt, "root must follow pages and participants: " + order);
            }
        }
        // one page, two participants (payload + membership each) and the root
        assertEquals(6, order.stream().filter(key -> key.startsWith(prefix)).count());
        assertTrue(snapshot(recording, AGGREGATE_ROWS).isEmpty());
    }

    private static ZLinkAggregateFence fenceOf(
            ZLinkProviderAuthorityRepositoryTest.AggregateFixture fixture) {
        var request = fixture.request();
        return new ZLinkAggregateFence(request.aggregateId(), request.aggregateGeneration());
    }

    private static ZLinkAggregateFence seal(
            ZLinkProviderAuthorityRepositoryTest.AggregateFixture fixture) {
        return seal(fixture, fixture.repository());
    }

    private static ZLinkAggregateFence seal(
            ZLinkProviderAuthorityRepositoryTest.AggregateFixture fixture,
            ZLinkProviderAuthorityRepository repository) {
        var fence = fenceOf(fixture);
        repository
                .sealAggregateInventory(fence, fixture.request().participants(), REPO_OPEN)
                .toCompletableFuture()
                .join();
        return fence;
    }

    private static ZLinkAggregateFence sealAndPrepare(
            ZLinkProviderAuthorityRepositoryTest.AggregateFixture fixture,
            ZLinkProviderAuthorityRepository repository) {
        var request = fixture.request();
        var fence = seal(fixture, repository);
        var representative =
                request.participants().get(request.representativeIndex()).authorityKey();
        var source =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        repository.read(representative, REPO_OPEN).toCompletableFuture().join());
        assertInstanceOf(
                ZLinkAggregatePrepared.class,
                repository
                        .prepareAggregate(withPreparedAttempt(request, source), REPO_OPEN)
                        .toCompletableFuture()
                        .join());
        return fence;
    }

    /** Writes the aggregate record in the given wire state (0 preparing, 3 aborted). */
    private static void putState(
            ZLinkLocationStore store,
            ZLinkProviderAuthorityRepositoryTest.AggregateFixture fixture,
            ZLinkAggregateFence fence,
            byte state) {
        put(
                store,
                ZLinkProviderAuthorityRepository.aggregateKey(fence),
                ZLinkProviderAuthorityRepository.encodeAggregate(state, fixture.request()));
    }

    private static void putAbortedRecord(
            ZLinkLocationStore store,
            ZLinkProviderAuthorityRepositoryTest.AggregateFixture fixture,
            ZLinkAggregateFence fence) {
        putState(store, fixture, fence, (byte) 3);
    }

    private static String inventoryPrefix(ZLinkAggregateFence fence) {
        return "zlink:v11:aggregate-inventory:"
                + fence.aggregateId()
                + ":"
                + fence.aggregateGeneration()
                + ":";
    }

    /** Pending actor capacity the prepared aggregate holds on its target (0 when no counter). */
    private static long pendingCapacity(
            ZLinkLocationStore store, ZLinkAggregatePrepareRequest request) {
        var key = ZLinkCapacityCounters.key(request.targetDescriptor(), "actors", "pending");
        var read = store.read(key, OPEN).toCompletableFuture().join();
        return read instanceof ZLinkStoreReadFound found
                ? Long.parseLong(new String(found.value().bytes(), StandardCharsets.UTF_8))
                : 0;
    }

    private static String aggregateState(ZLinkLocationStore store, ZLinkAggregateFence fence) {
        var found =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        store.read(ZLinkProviderAuthorityRepository.aggregateKey(fence), OPEN)
                                .toCompletableFuture()
                                .join());
        var text = new String(found.value().bytes(), StandardCharsets.UTF_8);
        return text.contains("\"state\":\"aborted\"")
                ? "aborted"
                : text.contains("\"state\":\"prepared\"")
                        ? "prepared"
                        : text.contains("\"state\":\"preparing\"") ? "preparing" : "other";
    }

    @ParameterizedTest
    @ValueSource(strings = {"prepared", "preparing"})
    void aggregateBeforeCommitWithBrokenInventoryIsDataLostAndKeepsEverything(String state) {
        for (var damage : List.of("root-missing", "page-missing", "all-missing")) {
            var fixture =
                    ZLinkProviderAuthorityRepositoryTest.preparedFixture(2, UUID.randomUUID(), 1);
            var provider = fixture.store();
            var fence =
                    state.equals("prepared")
                            ? sealAndPrepare(fixture, fixture.repository())
                            : seal(fixture);
            if (state.equals("preparing")) {
                putState(provider, fixture, fence, (byte) 0);
            }
            if (damage.equals("all-missing")) {
                for (var key : snapshot(provider, inventoryPrefix(fence)).keySet()) {
                    remove(provider, key);
                }
            } else {
                remove(
                        provider,
                        inventoryPrefix(fence)
                                + (damage.equals("root-missing") ? "root" : "page:0:0"));
            }
            var before = snapshot(provider, AGGREGATE_ROWS);
            long pending = pendingCapacity(provider, fixture.request());

            var failure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    fixture.repository()
                                            .abortAggregate(fence, REPO_OPEN)
                                            .toCompletableFuture()
                                            .join(),
                            state + " " + damage);

            assertEquals(
                    ZLinkFrameworkErrorKind.DATA_LOST,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind(),
                    state + " " + damage);
            assertEquals(before, snapshot(provider, AGGREGATE_ROWS), state + " " + damage);
            assertEquals(state, aggregateState(provider, fence), damage);
            assertEquals(pending, pendingCapacity(provider, fixture.request()), damage);
        }
    }

    @Test
    void crashBeforeAbortedStateWriteLeavesPreparedAggregateAndRetryRedoesEverything() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(2, UUID.randomUUID(), 1);
        long free = pendingCapacity(fixture.store(), fixture.request());
        var fence = sealAndPrepare(fixture, fixture.repository());
        long held = pendingCapacity(fixture.store(), fixture.request());
        assertTrue(held > free, "prepare must hold target capacity");
        String aggregate = ZLinkProviderAuthorityRepository.aggregateKey(fence).value();
        var before = snapshot(fixture.store(), AGGREGATE_ROWS);
        var crash =
                new CrashStore(
                        fixture.store(),
                        request ->
                                request.mutations().stream()
                                        .anyMatch(
                                                m ->
                                                        m instanceof ZLinkStorePut put
                                                                && put.key()
                                                                        .value()
                                                                        .equals(aggregate)));

        assertThrows(
                CompletionException.class,
                () ->
                        new ZLinkProviderAuthorityRepository(crash)
                                .abortAggregate(fence, REPO_OPEN)
                                .toCompletableFuture()
                                .join());

        assertEquals(before, snapshot(fixture.store(), AGGREGATE_ROWS));
        assertEquals("prepared", aggregateState(fixture.store(), fence));
        assertEquals(held, pendingCapacity(fixture.store(), fixture.request()));
        assertEquals(
                ZLinkAggregateAbortResult.ABORTED,
                fixture.repository().abortAggregate(fence, REPO_OPEN).toCompletableFuture().join());
        assertTrue(snapshot(fixture.store(), AGGREGATE_ROWS).isEmpty());
        assertEquals(free, pendingCapacity(fixture.store(), fixture.request()));
    }

    @Test
    void crashAfterAbortedStateWriteContinuesCleanupEvenWhenPagesAreAlreadyGone() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(2, UUID.randomUUID(), 1);
        long free = pendingCapacity(fixture.store(), fixture.request());
        var fence = sealAndPrepare(fixture, fixture.repository());
        String prefix = inventoryPrefix(fence);
        var crash =
                new CrashStore(
                        fixture.store(),
                        request ->
                                request.mutations().stream()
                                        .anyMatch(
                                                m ->
                                                        m instanceof ZLinkStoreDelete delete
                                                                && delete.key()
                                                                        .value()
                                                                        .startsWith(prefix)));

        assertThrows(
                CompletionException.class,
                () ->
                        new ZLinkProviderAuthorityRepository(crash)
                                .abortAggregate(fence, REPO_OPEN)
                                .toCompletableFuture()
                                .join());

        assertEquals("aborted", aggregateState(fixture.store(), fence));
        assertEquals(free, pendingCapacity(fixture.store(), fixture.request()));
        assertTrue(snapshot(fixture.store(), prefix).containsKey(prefix + "root"));
        // a cleanup that already removed a page before it stopped
        remove(fixture.store(), prefix + "page:0:0");
        assertEquals(
                ZLinkAggregateAbortResult.ABORTED,
                fixture.repository().abortAggregate(fence, REPO_OPEN).toCompletableFuture().join());
        assertTrue(snapshot(fixture.store(), AGGREGATE_ROWS).isEmpty());
        assertEquals(free, pendingCapacity(fixture.store(), fixture.request()));
    }

    @Test
    void crashBeforeAggregateRecordDeleteLeavesAbortedWithoutRootAndRetryFinishes() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(2, UUID.randomUUID(), 1);
        long free = pendingCapacity(fixture.store(), fixture.request());
        var fence = sealAndPrepare(fixture, fixture.repository());
        String aggregate = ZLinkProviderAuthorityRepository.aggregateKey(fence).value();
        var crash =
                new CrashStore(
                        fixture.store(),
                        request ->
                                request.mutations().stream()
                                        .anyMatch(
                                                m ->
                                                        m instanceof ZLinkStoreDelete delete
                                                                && delete.key()
                                                                        .value()
                                                                        .equals(aggregate)));

        assertThrows(
                CompletionException.class,
                () ->
                        new ZLinkProviderAuthorityRepository(crash)
                                .abortAggregate(fence, REPO_OPEN)
                                .toCompletableFuture()
                                .join());

        var rows = snapshot(fixture.store(), AGGREGATE_ROWS);
        assertEquals(Set.of(aggregate), rows.keySet());
        assertEquals("aborted", aggregateState(fixture.store(), fence));
        assertEquals(free, pendingCapacity(fixture.store(), fixture.request()));
        assertEquals(
                ZLinkAggregateAbortResult.ABORTED,
                fixture.repository().abortAggregate(fence, REPO_OPEN).toCompletableFuture().join());
        assertTrue(snapshot(fixture.store(), AGGREGATE_ROWS).isEmpty());
        assertEquals(free, pendingCapacity(fixture.store(), fixture.request()));
    }

    @Test
    void withoutAggregateRecordCleanupDeletesPrefixAndRootLastEvenWhenAPageIsMissing() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(2, UUID.randomUUID(), 1);
        var recording = new RecordingStore(fixture.store());
        var repository = new ZLinkProviderAuthorityRepository(recording);
        var fence = seal(fixture, repository);
        String prefix = inventoryPrefix(fence);
        int deletable = snapshot(recording, prefix).size();
        remove(recording, prefix + "page:0:0");
        recording.deleted.clear();

        repository.deleteAggregateInventory(fence, REPO_OPEN).toCompletableFuture().join();

        assertTrue(snapshot(recording, prefix).isEmpty());
        assertEquals(prefix + "root", recording.deleted.getLast());
        assertEquals(deletable - 1, recording.deleted.size());
    }

    @Test
    void withoutAggregateRecordACorruptedParticipantDoesNotBlockCleanup() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(2, UUID.randomUUID(), 1);
        var fence = seal(fixture);
        String prefix = inventoryPrefix(fence);
        put(
                fixture.store(),
                new ZLinkStoreKey(prefix + "participant:1:authorityPayload"),
                new byte[] {9, 9, 9});

        // nothing owns these records, so there is no sealed digest to compare against
        fixture.repository()
                .deleteAggregateInventory(fence, REPO_OPEN)
                .toCompletableFuture()
                .join();

        assertTrue(snapshot(fixture.store(), prefix).isEmpty());
    }

    private static void putCommittedRecord(
            ZLinkLocationStore store,
            ZLinkProviderAuthorityRepositoryTest.AggregateFixture fixture,
            ZLinkAggregateFence fence) {
        putState(store, fixture, fence, (byte) 2);
    }

    private static String aggregateVersion(ZLinkLocationStore store, ZLinkAggregateFence fence) {
        return assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        store.read(ZLinkProviderAuthorityRepository.aggregateKey(fence), OPEN)
                                .toCompletableFuture()
                                .join())
                .value()
                .version()
                .value();
    }

    @Test
    void committedCleanupDeletesInventoryThenRootThenTheAggregateRecordLast() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(2, UUID.randomUUID(), 1);
        var recording = new RecordingStore(fixture.store());
        var repository = new ZLinkProviderAuthorityRepository(recording);
        var fence = seal(fixture, repository);
        putCommittedRecord(recording, fixture, fence);
        String version = aggregateVersion(recording, fence);
        recording.deleted.clear();

        assertTrue(
                repository
                        .removeAggregateProgress(fence, version, REPO_OPEN)
                        .toCompletableFuture()
                        .join());

        String prefix = inventoryPrefix(fence);
        String aggregate = ZLinkProviderAuthorityRepository.aggregateKey(fence).value();
        var order = recording.deleted;
        assertEquals(aggregate, order.getLast(), order.toString());
        assertEquals(prefix + "root", order.get(order.size() - 2), order.toString());
        assertTrue(snapshot(recording, AGGREGATE_ROWS).isEmpty());
    }

    @Test
    void committedCleanupCrashAfterInventoryDeleteConvergesOnRetry() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(2, UUID.randomUUID(), 1);
        var fence = seal(fixture);
        putCommittedRecord(fixture.store(), fixture, fence);
        String version = aggregateVersion(fixture.store(), fence);
        String aggregate = ZLinkProviderAuthorityRepository.aggregateKey(fence).value();
        var crash =
                new CrashStore(
                        fixture.store(),
                        request ->
                                request.mutations().stream()
                                        .anyMatch(
                                                m ->
                                                        m instanceof ZLinkStoreDelete delete
                                                                && delete.key()
                                                                        .value()
                                                                        .equals(aggregate)));

        assertThrows(
                CompletionException.class,
                () ->
                        new ZLinkProviderAuthorityRepository(crash)
                                .removeAggregateProgress(fence, version, REPO_OPEN)
                                .toCompletableFuture()
                                .join());

        // the aggregate record is the last thing to go: only it remains
        assertEquals(Set.of(aggregate), snapshot(fixture.store(), AGGREGATE_ROWS).keySet());
        assertTrue(
                fixture.repository()
                        .removeAggregateProgress(fence, version, REPO_OPEN)
                        .toCompletableFuture()
                        .join());
        assertTrue(snapshot(fixture.store(), AGGREGATE_ROWS).isEmpty());
    }

    @Test
    void committedAggregateWithACorruptedInventoryIsDataLostAndNothingIsWritten() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(2, UUID.randomUUID(), 1);
        var fence = seal(fixture);
        putCommittedRecord(fixture.store(), fixture, fence);
        put(
                fixture.store(),
                new ZLinkStoreKey(inventoryPrefix(fence) + "participant:1:authorityPayload"),
                new byte[] {9, 9, 9});
        var before = snapshot(fixture.store(), AGGREGATE_ROWS);

        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                fixture.repository()
                                        .readAggregateProgress(fence, REPO_OPEN)
                                        .toCompletableFuture()
                                        .join());

        assertEquals(
                ZLinkFrameworkErrorKind.DATA_LOST,
                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        assertEquals(before, snapshot(fixture.store(), AGGREGATE_ROWS));
    }

    @ParameterizedTest
    @ValueSource(strings = {"participant:7:authorityPayload", "page:3:3", "stray"})
    void terminalAbortWithARecordOutsideTheSealedInventoryIsDataLostAndNothingIsDeleted(
            String extra) {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(2, UUID.randomUUID(), 1);
        var fence = seal(fixture);
        putAbortedRecord(fixture.store(), fixture, fence);
        put(
                fixture.store(),
                new ZLinkStoreKey(inventoryPrefix(fence) + extra),
                new byte[] {1, 2, 3});
        var before = snapshot(fixture.store(), AGGREGATE_ROWS);

        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                fixture.repository()
                                        .abortAggregate(fence, REPO_OPEN)
                                        .toCompletableFuture()
                                        .join());

        assertEquals(
                ZLinkFrameworkErrorKind.DATA_LOST,
                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        assertEquals(before, snapshot(fixture.store(), AGGREGATE_ROWS));
    }

    private static final class CrashStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private final Predicate<ZLinkStoreWriteRequest> crashOn;

        CrashStore(ZLinkLocationStore delegate, Predicate<ZLinkStoreWriteRequest> crashOn) {
            this.delegate = delegate;
            this.crashOn = crashOn;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            if (crashOn.test(request)) {
                return CompletableFuture.failedFuture(new IllegalStateException("simulated crash"));
            }
            return delegate.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }

    private static void put(ZLinkLocationStore store, ZLinkStoreKey key, byte[] bytes) {
        assertInstanceOf(
                ZLinkStoreWriteApplied.class,
                store.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(), List.of(new ZLinkStorePut(key, bytes, null))),
                                OPEN)
                        .toCompletableFuture()
                        .join());
    }

    private static void remove(ZLinkLocationStore store, String key) {
        assertInstanceOf(
                ZLinkStoreWriteApplied.class,
                store.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(),
                                        List.of(new ZLinkStoreDelete(new ZLinkStoreKey(key)))),
                                OPEN)
                        .toCompletableFuture()
                        .join());
    }

    /** Key to "version:hex(bytes)" for every row under the prefix. */
    private static Map<String, String> snapshot(ZLinkLocationStore store, String prefix) {
        Map<String, String> rows = new TreeMap<>();
        ZLinkStoreScanCursor cursor = null;
        do {
            var page =
                    ((ZLinkStoreScanPageResult)
                                    store.scan(
                                                    new ZLinkStoreScanRequest(
                                                            prefix, cursor, 1_000),
                                                    OPEN)
                                            .toCompletableFuture()
                                            .join())
                            .value();
            for (var item : page.items()) {
                rows.put(
                        item.key().value(),
                        item.value().version().value()
                                + ":"
                                + HexFormat.of().formatHex(item.value().bytes()));
            }
            cursor = page.nextCursor();
        } while (cursor != null);
        return rows;
    }

    private static final class RecordingStore implements ZLinkLocationStore {
        final ZLinkLocationStore delegate;
        final List<String> deleted = new ArrayList<>();

        RecordingStore(ZLinkLocationStore delegate) {
            this.delegate = delegate;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.write(request, cancellation)
                    .thenApply(
                            result -> {
                                if (result instanceof ZLinkStoreWriteApplied) {
                                    for (var mutation : request.mutations()) {
                                        if (mutation instanceof ZLinkStoreDelete delete) {
                                            deleted.add(delete.key().value());
                                        }
                                    }
                                }
                                return result;
                            });
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }
}
