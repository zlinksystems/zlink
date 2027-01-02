package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAggregateCommitTestFixture.withPreparedAttempt;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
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
import systems.zlink.framework.locationprovider.ZLinkStoreVersionCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteConflict;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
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

    private static final Duration ELIGIBLE = Duration.ofMinutes(65);
    private static final Duration RELEASE_WAIT = Duration.ofSeconds(35);

    private static void isolate(
            ZLinkProviderCreationTerminalTest.Fixture fixture, String key, byte[] bytes) {
        put(fixture.provider.delegate, ZLinkAuthorityKeyCodec.storeKey(key), bytes);
        var lost =
                assertThrows(
                        CompletionException.class,
                        () -> fixture.repository.read(key, REPO_OPEN).toCompletableFuture().join());
        assertEquals(
                ZLinkFrameworkErrorKind.DATA_LOST,
                assertInstanceOf(ZLinkFrameworkException.class, lost.getCause()).kind());
    }

    private static void acknowledge(ZLinkProviderCreationTerminalTest.Fixture fixture) {
        assertInstanceOf(
                ZLinkOwnerLeaseRenewed.class,
                fixture.repository
                        .renewOwnerLease(
                                fixture.owner,
                                Duration.ofHours(2),
                                isolated -> CompletableFuture.completedFuture(null))
                        .toCompletableFuture()
                        .join());
    }

    private static boolean cleanup(ZLinkProviderCreationTerminalTest.Fixture fixture, String key) {
        return fixture.repository.cleanupIsolation(key, REPO_OPEN).toCompletableFuture().join();
    }

    @Test
    void liveLeaseWithoutAnAcknowledgmentKeepsTheIsolation() {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = ZLinkAuthorityKeyCodec.actor("unconfirmed");
        isolate(fixture, key, new byte[] {'{'});
        assertEquals(
                false,
                fixture.repository.cleanupIsolation(key, REPO_OPEN).toCompletableFuture().join());
        assertEquals(1, snapshot(fixture.provider, "authority-isolation\0").size());
        assertThrows(
                CompletionException.class,
                () ->
                        fixture.repository
                                .confirmOwnerLease(
                                        fixture.owner.ownerId(),
                                        ignored -> CompletableFuture.completedFuture(null))
                                .toCompletableFuture()
                                .join());
        acknowledge(fixture);
        assertInstanceOf(
                ZLinkOwnerLeaseFound.class,
                fixture.repository
                        .confirmOwnerLease(
                                fixture.owner.ownerId(),
                                ignored -> CompletableFuture.completedFuture(null))
                        .toCompletableFuture()
                        .join());
    }

    @Test
    void existingIsolationAcknowledgmentIsNotRewritten() throws Exception {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = ZLinkAuthorityKeyCodec.actor("ack-reuse");
        isolate(fixture, key, new byte[] {'{'});
        acknowledge(fixture);
        fixture.provider.writes.clear();

        acknowledge(fixture);

        assertTrue(
                fixture.provider.writes.stream()
                        .flatMap(batch -> batch.mutations().stream())
                        .noneMatch(
                                mutation ->
                                        mutation.key()
                                                .value()
                                                .startsWith("authority-isolation-ack\0")));
    }

    @Test
    void malformedIsolationTimestampDoesNotBlockRenewAndIsDataLostOnCleanup() throws Exception {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var id = "bad-q";
        var key = ZLinkOpaqueRecordKey.of("authority-isolation", "actor", id);
        var marker =
                new com.fasterxml.jackson.databind.ObjectMapper()
                        .createObjectNode()
                        .put("recordVersion", 1)
                        .put("kind", "actor")
                        .put("id", id)
                        .put("isolationGeneration", "00112233445566778899aabbccddeeff")
                        .put("brokenRawVersion", "17")
                        .put("isolatedAtStoreMs", "invalid");
        put(
                fixture.provider.delegate,
                key,
                new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsBytes(marker));

        acknowledge(fixture);

        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                fixture.repository
                                        .cleanupIsolation(
                                                ZLinkAuthorityKeyCodec.actor(id), REPO_OPEN)
                                        .toCompletableFuture()
                                        .join());
        assertEquals(
                ZLinkFrameworkErrorKind.DATA_LOST,
                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
    }

    @ParameterizedTest
    @ValueSource(ints = {2045, 2046, 2047, 2048, 2049})
    void leaseAcknowledgmentBatchLimitBoundary(int count) throws Exception {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        putIsolationMarkers(fixture, count);
        acknowledge(fixture);

        var acknowledgmentBatches =
                fixture.provider.writes.stream()
                        .filter(
                                batch ->
                                        batch.mutations().stream()
                                                .anyMatch(
                                                        mutation ->
                                                                mutation.key()
                                                                        .value()
                                                                        .startsWith(
                                                                                "authority-isolation-ack\0")))
                        .toList();
        assertEquals(count < 2048 ? 1 : 2, acknowledgmentBatches.size());
        assertEquals(
                count,
                acknowledgmentBatches.stream()
                        .flatMap(batch -> batch.mutations().stream())
                        .filter(
                                mutation ->
                                        mutation.key()
                                                .value()
                                                .startsWith("authority-isolation-ack\0"))
                        .count());
        assertEquals(count <= 2046 ? 1 : count == 2047 ? 2 : 3, fixture.provider.writes.size());
        assertTrue(
                acknowledgmentBatches.stream()
                        .allMatch(
                                batch ->
                                        batch.conditions().stream()
                                                .anyMatch(
                                                        condition ->
                                                                condition.keys().stream()
                                                                        .anyMatch(
                                                                                key ->
                                                                                        key.value()
                                                                                                .equals(
                                                                                                        "authority-isolation-revision")))));
    }

    private static void putIsolationMarkers(
            ZLinkProviderCreationTerminalTest.Fixture fixture, int count) throws Exception {
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        for (int index = 0; index < count; index++) {
            var id = "bulk:" + index;
            var marker =
                    json.createObjectNode()
                            .put("recordVersion", 1)
                            .put("kind", "actor")
                            .put("id", id)
                            .put("isolationGeneration", String.format("%032x", index + 1))
                            .put("brokenRawVersion", "17");
            marker.putNull("isolatedAtStoreMs");
            put(
                    fixture.provider.delegate,
                    ZLinkOpaqueRecordKey.of("authority-isolation", "actor", id),
                    json.writeValueAsBytes(marker));
        }
    }

    @Test
    void aGenerationThatExpiredBeforeTheFirstScanStillKeepsTheReleaseWait() throws Exception {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = fixture.reservation.authorityKey();
        var row = ZLinkAuthorityKeyCodec.storeKey(key);
        var raw =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        fixture.provider.read(row, OPEN).toCompletableFuture().join());
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        var fields =
                (com.fasterxml.jackson.databind.node.ObjectNode) json.readTree(raw.value().bytes());
        fields.put("payload", "AA==");
        isolate(fixture, key, json.writeValueAsBytes(fields));
        fixture.clock.advance(ELIGIBLE);
        var host = new CleaningHost(fixture);
        assertFalse(host.cleanup(key));
        host.advance(RELEASE_WAIT);
        assertTrue(host.cleanup(key));
        assertInstanceOf(
                ZLinkStoreReadMissing.class,
                fixture.provider.read(row, OPEN).toCompletableFuture().join());
    }

    @Test
    void anUnacknowledgedLeaseCountsFromItsExpiryOnBothClocks() {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = ZLinkAuthorityKeyCodec.spot("unacknowledged");
        isolate(fixture, key, new byte[] {'{'});
        var host = new CleaningHost(fixture);
        assertFalse(host.cleanup(key));
        var lease = Duration.ofHours(1);

        host.advance(lease.plus(RELEASE_WAIT).minusMillis(1));
        assertFalse(host.cleanup(key));
        host.advanceStore(Duration.ofMillis(1));
        assertFalse(host.cleanup(key), "The own clock did not reach the wait");
        host.advanceMonotonic(Duration.ofMillis(1).minusNanos(1));
        assertFalse(host.cleanup(key), "The own clock is one nanosecond short");
        host.advanceMonotonic(Duration.ofNanos(1));
        assertTrue(host.cleanup(key));
    }

    @Test
    void storeTimeMustReachTheDeadlineEvenAfterTheOwnClockDid() {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = ZLinkAuthorityKeyCodec.actor("stopped-store");
        isolate(fixture, key, new byte[] {'{'});
        acknowledge(fixture);
        var host = new CleaningHost(fixture);
        assertFalse(host.cleanup(key));

        host.advanceMonotonic(Duration.ofDays(1));
        host.advanceStore(RELEASE_WAIT.minusMillis(1));
        assertFalse(host.cleanup(key));
        host.advanceStore(Duration.ofMillis(1));
        assertTrue(host.cleanup(key));
    }

    @Test
    void aLiveLeaseWithoutAnAcknowledgmentKeepsTheIsolationAfterTheWait() {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = ZLinkAuthorityKeyCodec.actor("late-holder");
        isolate(fixture, key, new byte[] {'{'});
        var host = new CleaningHost(fixture);
        assertFalse(host.cleanup(key));
        host.advance(Duration.ofHours(1).plus(RELEASE_WAIT));
        // A row that bypassed the claim protocol stands for any live lease without its record.
        fixture.provider
                .delegate
                .write(
                        new ZLinkStoreWriteRequest(
                                List.of(),
                                List.of(
                                        new ZLinkStorePut(
                                                ZLinkOwnerLeaseRecordCodec.key("late"),
                                                ZLinkOwnerLeaseRecordCodec.encode("late", 99),
                                                Duration.ofMinutes(1)))),
                        OPEN)
                .toCompletableFuture()
                .join();

        assertFalse(host.cleanup(key));
        assertEquals(1, snapshot(fixture.provider, "authority-isolation\0").size());
        // That scan showed the lease, so the wait counts again from the end of the lease.
        host.advance(Duration.ofMinutes(1).plus(RELEASE_WAIT).minusMillis(1));
        assertFalse(host.cleanup(key));
        host.advance(Duration.ofMillis(1));
        assertTrue(host.cleanup(key));
    }

    @Test
    void anAcknowledgmentThatIsPutOffDoesNotHoldTheLeaseBack() {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = ZLinkAuthorityKeyCodec.actor("put-off");
        isolate(fixture, key, new byte[] {'{'});
        var before =
                assertInstanceOf(
                        ZLinkOwnerLeaseFound.class,
                        fixture.repository
                                .readOwnerLease(fixture.owner.ownerId())
                                .toCompletableFuture()
                                .join());
        fixture.clock.advance(Duration.ofSeconds(1));
        assertInstanceOf(
                ZLinkOwnerLeaseRenewed.class,
                fixture.repository
                        .renewOwnerLease(
                                fixture.owner,
                                Duration.ofHours(2),
                                isolated -> CompletableFuture.completedFuture(isolated))
                        .toCompletableFuture()
                        .join());
        var renewed =
                assertInstanceOf(
                        ZLinkOwnerLeaseFound.class,
                        fixture.repository
                                .readOwnerLease(fixture.owner.ownerId())
                                .toCompletableFuture()
                                .join());
        assertTrue(renewed.leaseExpiresAt().isAfter(before.leaseExpiresAt()));
        assertEquals(0, snapshot(fixture.provider, "authority-isolation-ack\0").size());

        acknowledge(fixture);
        assertEquals(1, snapshot(fixture.provider, "authority-isolation-ack\0").size());
    }

    @Test
    void aRestartedHostScansAndWaitsAgain() {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = ZLinkAuthorityKeyCodec.actor("restart");
        isolate(fixture, key, new byte[] {'{'});
        acknowledge(fixture);
        var first = new CleaningHost(fixture);
        assertFalse(first.cleanup(key));
        first.advance(RELEASE_WAIT);

        var restarted = new CleaningHost(fixture);
        assertFalse(restarted.cleanup(key));
        restarted.advance(RELEASE_WAIT);
        assertTrue(restarted.cleanup(key));
    }

    /** A Store that went back shows leases from before the isolation. */
    @Test
    void aLeaseScanFromBeforeTheIsolationDoesNotStartTheWait() {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = ZLinkAuthorityKeyCodec.actor("store-went-back");
        isolate(fixture, key, new byte[] {'{'});
        acknowledge(fixture);
        var host = new CleaningHost(fixture);
        fixture.clock.goBack(Duration.ofMinutes(1));
        assertFalse(host.cleanup(key));

        host.advance(Duration.ofMinutes(1).plus(RELEASE_WAIT));
        assertFalse(host.cleanup(key), "The first scan after the isolation starts the wait");
        host.advance(RELEASE_WAIT);
        assertTrue(host.cleanup(key));
    }

    /** A second host whose Store clock and own clock move separately. */
    private static final class CleaningHost {
        private final ZLinkProviderCreationTerminalTest.Fixture fixture;
        private final AtomicLong monotonicNanos = new AtomicLong();
        private final ZLinkProviderLocationRepository repository;

        CleaningHost(ZLinkProviderCreationTerminalTest.Fixture fixture) {
            this.fixture = fixture;
            repository =
                    new ZLinkProviderLocationRepository(
                            fixture.provider, monotonicNanos::get, RELEASE_WAIT);
        }

        boolean cleanup(String key) {
            return repository.cleanupIsolation(key, REPO_OPEN).toCompletableFuture().join();
        }

        void advance(Duration elapsed) {
            advanceStore(elapsed);
            advanceMonotonic(elapsed);
        }

        void advanceStore(Duration elapsed) {
            fixture.clock.advance(elapsed);
        }

        void advanceMonotonic(Duration elapsed) {
            monotonicNanos.addAndGet(elapsed.toNanos());
        }
    }

    @Test
    void isolationStartsWithNullAndRecordsTheCommitTimeUnderTheReturnedVersion() throws Exception {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = ZLinkAuthorityKeyCodec.actor("delayed");
        var marker = ZLinkOpaqueRecordKey.of("authority-isolation", "actor", "delayed");
        var store = fixture.provider;
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        store.beforeNextWrite =
                batch -> {
                    fixture.clock.advance(Duration.ofSeconds(5));
                    store.beforeNextWrite =
                            stamp -> {
                                var raw =
                                        assertInstanceOf(
                                                        ZLinkStoreReadFound.class,
                                                        store.read(marker, OPEN)
                                                                .toCompletableFuture()
                                                                .join())
                                                .value();
                                assertEquals(
                                        List.of(
                                                new systems.zlink.framework.locationprovider
                                                        .ZLinkStoreVersionCondition(
                                                        marker, raw.version())),
                                        stamp.conditions());
                                fixture.clock.advance(Duration.ofSeconds(7));
                            };
                };
        var expected = fixture.clock.instant().plusSeconds(5).toEpochMilli();
        isolate(fixture, key, new byte[] {'{'});
        var initial =
                store.writes.getFirst().mutations().stream()
                        .filter(m -> m.key().equals(marker))
                        .findFirst()
                        .orElseThrow();
        assertTrue(
                json.readTree(((ZLinkStorePut) initial).bytes())
                        .path("isolatedAtStoreMs")
                        .isNull());
        var recorded =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        store.read(marker, OPEN).toCompletableFuture().join());
        assertEquals(
                expected,
                json.readTree(recorded.value().bytes()).get("isolatedAtStoreMs").longValue());
    }

    @Test
    void hostsCanAcknowledgeAnUnstampedMarkerButCannotDeleteIt() throws Exception {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = ZLinkAuthorityKeyCodec.actor("pending-time");
        var marker = ZLinkOpaqueRecordKey.of("authority-isolation", "actor", "pending-time");
        fixture.provider.beforeNextWrite =
                initial ->
                        fixture.provider.beforeNextWrite =
                                stamp -> {
                                    throw new IllegalStateException(
                                            "The timestamp write did not reach the provider");
                                };
        isolate(fixture, key, new byte[] {'{'});
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        var raw =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        fixture.provider.read(marker, OPEN).toCompletableFuture().join());
        assertTrue(json.readTree(raw.value().bytes()).path("isolatedAtStoreMs").isNull());
        acknowledge(fixture);
        assertEquals(1, snapshot(fixture.provider, "authority-isolation-ack\0").size());
        fixture.clock.advance(ELIGIBLE);
        assertEquals(false, cleanup(fixture, key));
        var stamped =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        fixture.provider.read(marker, OPEN).toCompletableFuture().join());
        assertEquals(
                fixture.clock.instant().toEpochMilli(),
                json.readTree(stamped.value().bytes()).get("isolatedAtStoreMs").longValue());
        fixture.clock.advance(ELIGIBLE);
        assertTrue(cleanup(fixture, key));
    }

    @Test
    void lostMarkerReplyDoesNotChangeTheExactReadDataLossOrStartAnotherGeneration()
            throws Exception {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = ZLinkAuthorityKeyCodec.actor("lost-reply");
        fixture.provider.beforeNextWrite =
                request -> {
                    assertInstanceOf(
                            ZLinkStoreWriteApplied.class,
                            fixture.provider
                                    .delegate
                                    .write(request, OPEN)
                                    .toCompletableFuture()
                                    .join());
                    fixture.clock.advance(Duration.ofSeconds(7));
                    throw new IllegalStateException("Lost isolation reply");
                };
        isolate(fixture, key, new byte[] {'{'});
        var original = snapshot(fixture.provider, "authority-isolation\0");
        assertEquals(1, original.size());
        assertThrows(
                CompletionException.class,
                () -> fixture.repository.read(key, REPO_OPEN).toCompletableFuture().join());
        assertEquals(original, snapshot(fixture.provider, "authority-isolation\0"));
        assertEquals(2, fixture.provider.writes.size());
        var saved =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        fixture.provider
                                .read(
                                        ZLinkOpaqueRecordKey.of(
                                                "authority-isolation", "actor", "lost-reply"),
                                        OPEN)
                                .toCompletableFuture()
                                .join());
        assertEquals(
                fixture.clock.instant().toEpochMilli(),
                new com.fasterxml.jackson.databind.ObjectMapper()
                        .readTree(saved.value().bytes())
                        .get("isolatedAtStoreMs")
                        .longValue());
    }

    @Test
    void unallocatedAuthorityEndsOnlyAfterTheReleaseWaitAndWithBothCountersMissing() {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = ZLinkAuthorityKeyCodec.actor("unallocated");
        isolate(fixture, key, new byte[] {'{'});
        acknowledge(fixture);
        var host = new CleaningHost(fixture);
        assertFalse(host.cleanup(key));
        host.advance(RELEASE_WAIT.minusMillis(1));
        assertFalse(host.cleanup(key));
        host.advance(Duration.ofMillis(1));
        assertTrue(host.cleanup(key));
        var batch = fixture.provider.writes.getLast();
        for (String counter : List.of("object-counter", "authority-owner-counter"))
            assertTrue(
                    batch.conditions()
                            .contains(
                                    new systems.zlink.framework.locationprovider
                                            .ZLinkStoreMissingCondition(
                                            ZLinkOpaqueRecordKey.of(
                                                    "zlink:v12:" + counter,
                                                    "actor",
                                                    "unallocated"))));
        assertInstanceOf(
                ZLinkStoreReadMissing.class,
                fixture.provider
                        .read(ZLinkAuthorityKeyCodec.storeKey(key), OPEN)
                        .toCompletableFuture()
                        .join());
        assertTrue(snapshot(fixture.provider, "authority-isolation\0").isEmpty());
        assertTrue(snapshot(fixture.provider, "authority-isolation-ack\0").isEmpty());
    }

    @ParameterizedTest
    @ValueSource(strings = {"object-counter", "authority-owner-counter"})
    void eitherPermanentCounterFencesUnrecoverableJson(String counter) {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = ZLinkAuthorityKeyCodec.spot("ambiguous");
        isolate(fixture, key, new byte[] {'{'});
        acknowledge(fixture);
        fixture.clock.advance(ELIGIBLE);
        fixture.provider.beforeNextWrite =
                batch ->
                        put(
                                fixture.provider.delegate,
                                ZLinkOpaqueRecordKey.of(
                                        "zlink:v12:" + counter, "spot", "ambiguous"),
                                new byte[] {'2'});
        assertEquals(false, cleanup(fixture, key));
        assertInstanceOf(
                ZLinkStoreReadFound.class,
                fixture.provider
                        .read(ZLinkAuthorityKeyCodec.storeKey(key), OPEN)
                        .toCompletableFuture()
                        .join());
        assertEquals(1, snapshot(fixture.provider, "authority-isolation\0").size());
    }

    @Test
    void newOwnerGenerationAfterHolderScanPreventsDeletion() {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = ZLinkAuthorityKeyCodec.actor("holder-race");
        isolate(fixture, key, new byte[] {'{'});
        acknowledge(fixture);
        fixture.clock.advance(ELIGIBLE);
        var counter = ZLinkProviderOwnerLeaseRepository.OWNER_COUNTER;
        var value =
                assertInstanceOf(
                                ZLinkStoreReadFound.class,
                                fixture.provider.read(counter, OPEN).toCompletableFuture().join())
                        .value();
        fixture.provider.beforeNextWrite =
                batch -> put(fixture.provider.delegate, counter, value.bytes());
        assertEquals(false, cleanup(fixture, key));
        assertEquals(1, snapshot(fixture.provider, "authority-isolation\0").size());
        assertTrue(cleanup(fixture, key));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void malformedMarkerOrChangedRawVersionReportsDataLost(boolean corruptMarker) {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = ZLinkAuthorityKeyCodec.actor("invalid-marker");
        isolate(fixture, key, new byte[] {'{'});
        if (corruptMarker) {
            put(
                    fixture.provider.delegate,
                    ZLinkOpaqueRecordKey.of("authority-isolation", "actor", "invalid-marker"),
                    new byte[] {'{'});
        } else {
            put(fixture.provider.delegate, ZLinkAuthorityKeyCodec.storeKey(key), new byte[] {'['});
        }
        var failure =
                assertThrows(
                        CompletionException.class,
                        () -> fixture.repository.read(key, REPO_OPEN).toCompletableFuture().join());
        assertEquals(
                ZLinkFrameworkErrorKind.DATA_LOST,
                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        assertEquals(1, snapshot(fixture.provider, "authority-isolation\0").size());
    }

    @Test
    void rawReplacementBetweenReadAndDeleteKeepsBothReplacementAndIsolation() {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = ZLinkAuthorityKeyCodec.actor("replace");
        var row = ZLinkAuthorityKeyCodec.storeKey(key);
        isolate(fixture, key, new byte[] {'{'});
        acknowledge(fixture);
        fixture.clock.advance(ELIGIBLE);
        byte[] replacement = {'n', 'e', 'w'};
        fixture.provider.beforeNextWrite =
                batch -> put(fixture.provider.delegate, row, replacement);
        assertEquals(false, cleanup(fixture, key));
        assertArrayEquals(
                replacement,
                assertInstanceOf(
                                ZLinkStoreReadFound.class,
                                fixture.provider.read(row, OPEN).toCompletableFuture().join())
                        .value()
                        .bytes());
        assertEquals(1, snapshot(fixture.provider, "authority-isolation\0").size());
    }

    private static void isolateEnvelope(
            ZLinkProviderCreationTerminalTest.Fixture fixture,
            java.util.function.Consumer<com.fasterxml.jackson.databind.node.ObjectNode> alter)
            throws Exception {
        var key = fixture.reservation.authorityKey();
        var row = ZLinkAuthorityKeyCodec.storeKey(key);
        var original =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        fixture.provider.read(row, OPEN).toCompletableFuture().join());
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        var fields =
                (com.fasterxml.jackson.databind.node.ObjectNode)
                        json.readTree(original.value().bytes());
        fields.put("payload", "AA==");
        alter.accept(fields);
        isolate(fixture, key, json.writeValueAsBytes(fields));
        acknowledge(fixture);
        fixture.clock.advance(ELIGIBLE);
    }

    @Test
    void onlyTheZlauChecksumIsDamagedAndRenewalStillPermitsCleanup() throws Exception {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = fixture.reservation.authorityKey();
        var row = ZLinkAuthorityKeyCodec.storeKey(key);
        var original =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        fixture.provider.read(row, OPEN).toCompletableFuture().join());
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        var fields =
                (com.fasterxml.jackson.databind.node.ObjectNode)
                        json.readTree(original.value().bytes());
        var payload = fields.required("payload").binaryValue();
        assertEquals("ZLAU", new String(payload, 0, 4, StandardCharsets.US_ASCII));
        payload[payload.length - 1] ^= 1;
        fields.put("payload", payload);
        isolate(fixture, key, json.writeValueAsBytes(fields));
        acknowledge(fixture);
        fixture.clock.advance(ELIGIBLE);
        assertTrue(cleanup(fixture, key));
        assertInstanceOf(
                ZLinkStoreReadMissing.class,
                fixture.provider.read(row, OPEN).toCompletableFuture().join());
        assertEquals(0, fixture.creationRequestCount());
    }

    @Test
    void isolationWritesTheSharedStoreKeysAndCanonicalValues() throws Exception {
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        var golden =
                json.readTree(
                        java.nio.file.Files.readString(
                                systems.zlink.framework.testfixtures.ZLinkWireFiles.golden(
                                        "store-record-v1.json")));
        var keys = new TreeMap<String, ZLinkStoreKey>();
        for (var entry : golden.required("keyDerivation"))
            keys.put(
                    entry.required("record").asText(),
                    new ZLinkStoreKey(
                            new String(
                                    HexFormat.of().parseHex(entry.required("preimageHex").asText()),
                                    StandardCharsets.UTF_8)));
        var values = new TreeMap<String, byte[]>();
        for (var entry : golden.required("valueVectors").required("genericOpaqueRecord"))
            values.put(
                    entry.required("name").asText(),
                    HexFormat.of().parseHex(entry.required("jsonBytesHex").asText()));

        var revision = keys.get("authority-isolation-revision");
        var marker = keys.get("authority-isolation");
        var pending = values.get("authorityIsolationMarker-pending");
        var confirmed = values.get("authorityIsolationMarker-confirmed");
        var ack = values.get("authorityIsolationAck");
        var fields = json.readTree(confirmed);
        var authority = ZLinkAuthorityKeyCodec.actor(fields.required("id").asText());
        var now = java.time.Instant.ofEpochMilli(fields.required("isolatedAtStoreMs").longValue());
        var rawStore =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.createEmpty(
                        java.time.Clock.fixed(now, java.time.ZoneOffset.UTC));
        var store = new BareSequenceVersionStore(rawStore);
        var isolation = new ZLinkAuthorityIsolation(store);
        var row = ZLinkAuthorityKeyCodec.storeKey(authority);
        // Advance the provider version to the vector's raw version before isolating the row.
        put(
                store,
                revision,
                "{\"recordVersion\":1,\"revision\":\"2\"}".getBytes(StandardCharsets.UTF_8));
        for (int version = 2; version <= fields.required("brokenRawVersion").asInt(); version++)
            put(store, row, new byte[] {'{'});
        var raw =
                assertInstanceOf(
                                ZLinkStoreReadFound.class,
                                store.read(row, OPEN).toCompletableFuture().join())
                        .value();
        assertTrue(isolation.isolate(authority, raw, OPEN).toCompletableFuture().join());
        assertArrayEquals(
                values.get("authorityIsolationRevision"),
                assertInstanceOf(
                                ZLinkStoreReadFound.class,
                                store.read(revision, OPEN).toCompletableFuture().join())
                        .value()
                        .bytes());
        // Replay a peer's pending marker with the fixture generation and recover q by exact read.
        put(store, marker, pending);
        assertTrue(isolation.isolate(authority, raw, OPEN).toCompletableFuture().join());
        assertArrayEquals(
                confirmed,
                assertInstanceOf(
                                ZLinkStoreReadFound.class,
                                store.read(marker, OPEN).toCompletableFuture().join())
                        .value()
                        .bytes());
        var owner = json.readTree(ack);
        put(
                store,
                new ZLinkStoreKey("zlink:v11:owner-counter"),
                owner.required("leaseGeneration").asText().getBytes(StandardCharsets.UTF_8));
        var claimant = new ZLinkProviderLocationRepository(store);
        assertInstanceOf(
                ZLinkOwnerLeaseClaimed.class,
                claimant.claimOwnerLease(
                                owner.required("ownerId").asText(),
                                Duration.ofSeconds(30),
                                claimant.readOrCreateStoreId(REPO_OPEN)
                                        .toCompletableFuture()
                                        .join(),
                                ignored -> CompletableFuture.completedFuture(null))
                        .toCompletableFuture()
                        .join());
        assertArrayEquals(
                ack,
                assertInstanceOf(
                                ZLinkStoreReadFound.class,
                                store.read(keys.get("authority-isolation-ack"), OPEN)
                                        .toCompletableFuture()
                                        .join())
                        .value()
                        .bytes());
    }

    private static final class BareSequenceVersionStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private volatile String versionPrefix;

        private BareSequenceVersionStore(ZLinkLocationStore delegate) {
            this.delegate = delegate;
        }

        private systems.zlink.framework.locationprovider.ZLinkStoreVersion strip(
                systems.zlink.framework.locationprovider.ZLinkStoreVersion version) {
            String value = version.value();
            int colon = value.indexOf(':');
            if (colon <= 0) return version;
            versionPrefix = value.substring(0, colon + 1);
            return new systems.zlink.framework.locationprovider.ZLinkStoreVersion(
                    value.substring(colon + 1));
        }

        private systems.zlink.framework.locationprovider.ZLinkStoreVersion restore(
                systems.zlink.framework.locationprovider.ZLinkStoreVersion version) {
            String prefix = versionPrefix;
            if (prefix == null || version.value().contains(":")) return version;
            return new systems.zlink.framework.locationprovider.ZLinkStoreVersion(
                    prefix + version.value());
        }

        private systems.zlink.framework.locationprovider.ZLinkStoreValue stripValue(
                systems.zlink.framework.locationprovider.ZLinkStoreValue value) {
            return new systems.zlink.framework.locationprovider.ZLinkStoreValue(
                    value.bytes(), strip(value.version()), value.expiresAt(), value.storeNow());
        }

        @Override
        public java.util.concurrent.CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.read(key, cancellation)
                    .thenApply(
                            result ->
                                    result instanceof ZLinkStoreReadFound found
                                            ? new ZLinkStoreReadFound(stripValue(found.value()))
                                            : result);
        }

        @Override
        public java.util.concurrent.CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            var mappedConditions =
                    request.conditions().stream()
                            .map(
                                    condition ->
                                            condition instanceof ZLinkStoreVersionCondition ver
                                                    ? new ZLinkStoreVersionCondition(
                                                            ver.key(), restore(ver.expected()))
                                                    : condition)
                            .toList();
            return delegate.write(
                            new ZLinkStoreWriteRequest(mappedConditions, request.mutations()),
                            cancellation)
                    .thenApply(
                            result -> {
                                if (!(result instanceof ZLinkStoreWriteApplied applied))
                                    return result;
                                var mapped =
                                        new java.util.LinkedHashMap<
                                                ZLinkStoreKey,
                                                systems.zlink.framework.locationprovider
                                                        .ZLinkStoreVersion>();
                                applied.putVersions()
                                        .forEach((key, version) -> mapped.put(key, strip(version)));
                                return new ZLinkStoreWriteApplied(
                                        java.util.Map.copyOf(mapped), applied.storeNow());
                            });
        }

        @Override
        public java.util.concurrent.CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation)
                    .thenApply(
                            result -> {
                                if (!(result instanceof ZLinkStoreScanPageResult pageResult))
                                    return result;
                                var page = pageResult.value();
                                var items =
                                        page.items().stream()
                                                .map(
                                                        item ->
                                                                new systems.zlink.framework
                                                                        .locationprovider
                                                                        .ZLinkStoreScanItem(
                                                                        item.key(),
                                                                        stripValue(item.value())))
                                                .toList();
                                return new ZLinkStoreScanPageResult(
                                        new systems.zlink.framework.locationprovider
                                                .ZLinkStoreScanPage(
                                                items, page.nextCursor(), page.storeNow()));
                            });
        }
    }

    private static ZLinkStoreKey actorCounter(String name) {
        return ZLinkOpaqueRecordKey.of("zlink:v12:" + name, "actor", "actor");
    }

    @Test
    void missingCountersDoNotReleaseCapacityOrRequestsEvenWithReadableAllocation()
            throws Exception {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        isolateEnvelope(fixture, fields -> {});
        for (var name : List.of("object-counter", "authority-owner-counter"))
            remove(fixture.provider.delegate, actorCounter(name).value());
        assertTrue(cleanup(fixture, fixture.reservation.authorityKey()));
        var batch = fixture.provider.writes.getLast();
        for (var name : List.of("object-counter", "authority-owner-counter"))
            assertTrue(
                    batch.conditions()
                            .contains(
                                    new systems.zlink.framework.locationprovider
                                            .ZLinkStoreMissingCondition(actorCounter(name))));
        assertArrayEquals(
                new byte[] {'1'},
                assertInstanceOf(
                                ZLinkStoreReadFound.class,
                                fixture.provider
                                        .read(fixture.capacityKey("pending"), OPEN)
                                        .toCompletableFuture()
                                        .join())
                        .value()
                        .bytes());
        assertEquals(0, fixture.creationRequestCount());
    }

    @ParameterizedTest
    @ValueSource(strings = {"object-counter", "authority-owner-counter"})
    void incompleteOrContradictoryIssuanceKeepsTheAllocationIsolated(String name) throws Exception {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        isolateEnvelope(fixture, fields -> {});
        var counter = actorCounter(name);
        var key = fixture.reservation.authorityKey();
        remove(fixture.provider.delegate, counter.value());
        assertEquals(false, cleanup(fixture, key));
        put(fixture.provider.delegate, counter, new byte[] {'1'});
        assertEquals(false, cleanup(fixture, key));
        put(fixture.provider.delegate, counter, new byte[] {'x'});
        assertEquals(false, cleanup(fixture, key));
        assertEquals(0, fixture.creationRequestCount());
        assertEquals(1, snapshot(fixture.provider, "authority-isolation\0").size());
    }

    @ParameterizedTest
    @ValueSource(strings = {"object-counter", "authority-owner-counter", "descriptor"})
    void allocationEvidenceChangesBeforeDeleteKeepTheIsolation(String name) throws Exception {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        isolateEnvelope(fixture, fields -> {});
        var evidence =
                switch (name) {
                    case "descriptor" ->
                            ZLinkProviderDescriptorRepository.meshKey(
                                    fixture.descriptor.meshName(), fixture.descriptor.rid());
                    default -> actorCounter(name);
                };
        var original =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        fixture.provider.read(evidence, OPEN).toCompletableFuture().join());
        fixture.provider.beforeNextWrite =
                batch -> put(fixture.provider.delegate, evidence, original.value().bytes());
        assertEquals(false, cleanup(fixture, fixture.reservation.authorityKey()));
        assertTrue(
                fixture.provider
                        .writes
                        .getLast()
                        .conditions()
                        .contains(
                                new systems.zlink.framework.locationprovider
                                        .ZLinkStoreVersionCondition(
                                        evidence, original.value().version())));
        assertEquals(0, fixture.creationRequestCount());
        assertEquals(1, snapshot(fixture.provider, "authority-isolation\0").size());
    }

    @Test
    void anInvalidReferenceAloneCannotAuthorizeCapacityRelease() throws Exception {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var key = fixture.reservation.authorityKey();
        var row = ZLinkAuthorityKeyCodec.storeKey(key);
        var original =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        fixture.provider.read(row, OPEN).toCompletableFuture().join());
        var json = new com.fasterxml.jackson.databind.ObjectMapper();
        var fields = json.readTree(original.value().bytes());
        fields.withObject("/pendingCreation").put("requestContentReference", "");
        isolate(fixture, key, json.writeValueAsBytes(fields));
        acknowledge(fixture);
        fixture.clock.advance(ELIGIBLE);
        assertEquals(false, cleanup(fixture, key));
        assertEquals(0, fixture.creationRequestCount());
    }

    @ParameterizedTest
    @EnumSource(ZLinkPlacementObjectKind.class)
    void allocationMustMatchOneObjectAndItsSpotType(ZLinkPlacementObjectKind kind)
            throws Exception {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture(kind);
        isolateEnvelope(
                fixture,
                fields -> {
                    var allocation = fields.withObject("/allocation");
                    if (kind == ZLinkPlacementObjectKind.ACTOR)
                        allocation.withObject("/capacity").put("actors", 0);
                    else if (kind == ZLinkPlacementObjectKind.USER_SPOT)
                        allocation.put("stableType", "other");
                    else allocation.put("objectKind", "userSpot");
                });
        assertEquals(false, cleanup(fixture, fixture.reservation.authorityKey()));
        assertEquals(1, snapshot(fixture.provider, "authority-isolation\0").size());
    }

    @ParameterizedTest
    @CsvSource({
        "ACTOR,true",
        "ACTOR,false",
        "USER_SPOT,true",
        "USER_SPOT,false",
        "INSTANCE_SPOT,true",
        "INSTANCE_SPOT,false"
    })
    void malformedEnvelopeReleasesOnlyIndependentlyValidatedCapacity(
            ZLinkPlacementObjectKind kind, boolean active) throws Exception {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture(kind);
        if (active)
            fixture.repository
                    .commit(fixture.reservation, fixture.readyPayload(), REPO_OPEN)
                    .toCompletableFuture()
                    .join();
        var key = fixture.reservation.authorityKey();
        isolateEnvelope(fixture, fields -> {});
        assertTrue(cleanup(fixture, key));
        var capacity = fixture.capacityKey(active ? "active" : "pending");
        assertArrayEquals(
                new byte[] {'0'},
                assertInstanceOf(
                                ZLinkStoreReadFound.class,
                                fixture.provider.read(capacity, OPEN).toCompletableFuture().join())
                        .value()
                        .bytes());
        assertEquals(0, fixture.creationRequestCount());
        assertInstanceOf(
                ZLinkObjectReserved.class,
                fixture.repository
                        .reserve(fixture.request("actor"), REPO_OPEN)
                        .toCompletableFuture()
                        .join());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 2048})
    void renewalRescansWhenIsolationStartsBeforeLeaseOrSplitAcknowledgmentWrite(int existing)
            throws Exception {
        var fixture = new ZLinkProviderCreationTerminalTest.Fixture();
        var store = fixture.provider;
        putIsolationMarkers(fixture, existing);
        var lease = snapshot(store, "owner-lease\0");
        var committed = new TreeMap<String, String>();
        var key = ZLinkAuthorityKeyCodec.actor("race");
        put(store.delegate, ZLinkAuthorityKeyCodec.storeKey(key), new byte[] {'{'});
        var stopped = new ArrayList<Set<String>>();
        java.util.function.Consumer<ZLinkStoreWriteRequest> isolate =
                request -> {
                    var rejected =
                            assertThrows(
                                    CompletionException.class,
                                    () ->
                                            fixture.repository
                                                    .read(key, REPO_OPEN)
                                                    .toCompletableFuture()
                                                    .join());
                    assertEquals(
                            ZLinkFrameworkErrorKind.DATA_LOST,
                            assertInstanceOf(ZLinkFrameworkException.class, rejected.getCause())
                                    .kind());
                };
        if (existing == 0) {
            store.beforeNextWrite = isolate;
        } else {
            store.beforeNextWrite =
                    first ->
                            store.beforeNextWrite =
                                    second -> {
                                        committed.putAll(
                                                snapshot(store, "authority-isolation-ack\0"));
                                        assertTrue(
                                                !committed.isEmpty()
                                                        && committed.size() < existing);
                                        isolate.accept(second);
                                    };
        }
        assertInstanceOf(
                ZLinkOwnerLeaseRenewed.class,
                fixture.repository
                        .renewOwnerLease(
                                fixture.owner,
                                Duration.ofHours(1),
                                isolated -> {
                                    assertEquals(lease, snapshot(store, "owner-lease\0"));
                                    if (!stopped.isEmpty()) {
                                        assertEquals(
                                                committed,
                                                snapshot(store, "authority-isolation-ack\0"));
                                    }
                                    stopped.add(isolated);
                                    return CompletableFuture.completedFuture(null);
                                })
                        .toCompletableFuture()
                        .join());
        assertEquals(2, stopped.size());
        assertEquals(existing, stopped.getFirst().size());
        var expected = new java.util.HashSet<>(stopped.getFirst());
        assertTrue(expected.add(key));
        assertEquals(expected, stopped.getLast());
        var acknowledgments = snapshot(store, "authority-isolation-ack\0");
        assertEquals(existing + 1, acknowledgments.size());
        assertTrue(acknowledgments.entrySet().containsAll(committed.entrySet()));
        var writes = store.writes.getLast();
        var revisionKey = new ZLinkStoreKey("authority-isolation-revision");
        var revision =
                assertInstanceOf(
                                ZLinkStoreReadFound.class,
                                store.read(revisionKey, OPEN).toCompletableFuture().join())
                        .value();
        assertTrue(
                writes.conditions()
                        .contains(
                                new systems.zlink.framework.locationprovider
                                        .ZLinkStoreVersionCondition(
                                        revisionKey, revision.version())));
        assertEquals(1, snapshot(store, "authority-isolation-ack\0actor\0race\0").size());
        assertEquals(
                fixture.owner,
                assertInstanceOf(
                                ZLinkOwnerLeaseFound.class,
                                fixture.repository
                                        .readOwnerLease(fixture.owner.ownerId())
                                        .toCompletableFuture()
                                        .join())
                        .token());
    }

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

    @Test
    void abortedCleanupClearsMarkersBeforeInventoryAndDeletesAggregateLast() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(2, UUID.randomUUID(), 1);
        var recording = new RecordingStore(fixture.store());
        var repository = new ZLinkProviderAuthorityRepository(recording);
        var fence = sealAndPrepare(fixture, repository);
        putAbortedRecord(recording, fixture, fence);
        recording.clearWrites();

        assertEquals(
                ZLinkAggregateAbortResult.ABORTED,
                repository.abortAggregate(fence, REPO_OPEN).toCompletableFuture().join());

        String prefix = inventoryPrefix(fence);
        String aggregate = ZLinkProviderAuthorityRepository.aggregateKey(fence).value();
        int markerClear = recording.firstAuthorityPut();
        int firstInventoryDelete = recording.firstEvent("delete", prefix);
        assertTrue(markerClear >= 0, recording.events.toString());
        assertTrue(firstInventoryDelete >= 0, recording.events.toString());
        assertTrue(
                markerClear < firstInventoryDelete,
                "participant markers must be removed before inventory: " + recording.events);
        assertEquals(
                "delete:" + aggregate,
                recording.events.getLast(),
                "aggregate record must be deleted last: " + recording.events);
        for (var request : recording.writes) {
            for (var mutation : request.mutations()) {
                assertTrue(
                        request.conditions().stream()
                                .anyMatch(
                                        condition ->
                                                condition instanceof ZLinkStoreVersionCondition
                                                        && ((ZLinkStoreVersionCondition) condition)
                                                                .key()
                                                                .equals(mutation.key())),
                        "cleanup mutation lacks its StoreVersion condition: " + request);
            }
        }
    }

    @Test
    void abortedCleanupThatCannotClearMarkerReturnsStaleWithoutDeletingInventory() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(2, UUID.randomUUID(), 1);
        var fence = sealAndPrepare(fixture, fixture.repository());
        putAbortedRecord(fixture.store(), fixture, fence);
        String prefix = inventoryPrefix(fence);
        var inventoryBefore = snapshot(fixture.store(), prefix);
        var authoritiesBefore = snapshot(fixture.store(), "authority\0");
        var markerWriteConflicts = new java.util.concurrent.atomic.AtomicInteger();
        var refusingMarkerClear =
                new RecordingStore(
                        fixture.store(),
                        request -> {
                            boolean markerWrite =
                                    request.mutations().stream()
                                            .anyMatch(
                                                    mutation ->
                                                            mutation instanceof ZLinkStorePut put
                                                                    && put.key()
                                                                            .value()
                                                                            .startsWith(
                                                                                    "authority\0"));
                            if (markerWrite) markerWriteConflicts.incrementAndGet();
                            return markerWrite;
                        });

        assertEquals(
                ZLinkAggregateAbortResult.STALE,
                new ZLinkProviderAuthorityRepository(refusingMarkerClear)
                        .abortAggregate(fence, REPO_OPEN)
                        .toCompletableFuture()
                        .join());

        assertTrue(markerWriteConflicts.get() > 0, "marker write was not intercepted");
        assertEquals(inventoryBefore, snapshot(fixture.store(), prefix));
        assertEquals(authoritiesBefore, snapshot(fixture.store(), "authority\0"));
        assertEquals("aborted", aggregateState(fixture.store(), fence));
    }

    @Test
    void ownedStagingCleanupDeletesAggregateRecordAfterMarkersAndInventory() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(2, UUID.randomUUID(), 1);
        var recording = new RecordingStore(fixture.store());
        var repository = new ZLinkProviderAuthorityRepository(recording);
        var staleParticipant = fixture.request().participants().getLast();
        var key = ZLinkAuthorityKeyCodec.storeKey(staleParticipant.authorityKey());
        var current =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        fixture.store().read(key, OPEN).toCompletableFuture().join());
        put(fixture.store(), key, current.value().bytes());
        recording.clearWrites();

        assertInstanceOf(
                ZLinkAggregateConflict.class,
                repository
                        .prepareAggregate(fixture.request(), REPO_OPEN)
                        .toCompletableFuture()
                        .join());

        var fence = fenceOf(fixture);
        String inventoryPrefix = inventoryPrefix(fence);
        String aggregate = ZLinkProviderAuthorityRepository.aggregateKey(fence).value();
        assertTrue(recording.firstAuthorityPut() >= 0, recording.events.toString());
        assertTrue(
                recording.firstEvent("delete", inventoryPrefix) >= 0, recording.events.toString());
        assertEquals(
                "delete:" + aggregate,
                recording.events.getLast(),
                "owned staging must delete its aggregate record last: " + recording.events);
        assertTrue(snapshot(fixture.store(), AGGREGATE_ROWS).isEmpty());
    }

    @Test
    void ownedStagingMarkerConflictRetainsAbortedRecordAndInventoryForRetry() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(2, UUID.randomUUID(), 1);
        var staleParticipant = fixture.request().participants().getLast();
        var staleKey = ZLinkAuthorityKeyCodec.storeKey(staleParticipant.authorityKey());
        var staleRecord =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        fixture.store().read(staleKey, OPEN).toCompletableFuture().join());
        put(fixture.store(), staleKey, staleRecord.value().bytes());
        var markerPuts = new java.util.concurrent.atomic.AtomicInteger();
        var refusingCleanup =
                new RecordingStore(
                        fixture.store(),
                        request -> {
                            boolean markerPut =
                                    request.mutations().stream()
                                            .anyMatch(
                                                    mutation ->
                                                            mutation instanceof ZLinkStorePut put
                                                                    && put.key()
                                                                            .value()
                                                                            .startsWith(
                                                                                    "authority\0"));
                            return markerPut && markerPuts.incrementAndGet() > 1;
                        });
        var repository = new ZLinkProviderAuthorityRepository(refusingCleanup);

        assertInstanceOf(
                ZLinkAggregateConflict.class,
                repository
                        .prepareAggregate(fixture.request(), REPO_OPEN)
                        .toCompletableFuture()
                        .join());

        var fence = fenceOf(fixture);
        assertTrue(markerPuts.get() >= 2, "marker cleanup write was not refused");
        assertEquals("aborted", aggregateState(fixture.store(), fence));
        assertFalse(snapshot(fixture.store(), inventoryPrefix(fence)).isEmpty());
        assertFalse(snapshot(fixture.store(), "authority\0").isEmpty());
    }

    @Test
    void missingAggregateFallbackReturnsStaleAndKeepsInventoryWhenMarkerClearConflicts() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(2, UUID.randomUUID(), 1);
        var fence = sealAndPrepare(fixture, fixture.repository());
        putAbortedRecord(fixture.store(), fixture, fence);
        String aggregate = ZLinkProviderAuthorityRepository.aggregateKey(fence).value();
        String prefix = inventoryPrefix(fence);
        remove(fixture.store(), aggregate);
        var inventoryBefore = snapshot(fixture.store(), prefix);
        var refusingMarkerClear =
                new RecordingStore(
                        fixture.store(),
                        request ->
                                request.mutations().stream()
                                        .anyMatch(
                                                mutation ->
                                                        mutation instanceof ZLinkStorePut put
                                                                && put.key()
                                                                        .value()
                                                                        .startsWith(
                                                                                "authority\0")));

        assertEquals(
                ZLinkAggregateAbortResult.STALE,
                new ZLinkProviderAuthorityRepository(refusingMarkerClear)
                        .abortAggregate(fence, REPO_OPEN)
                        .toCompletableFuture()
                        .join());
        assertEquals(inventoryBefore, snapshot(fixture.store(), prefix));
        assertFalse(snapshot(fixture.store(), "authority\0").isEmpty());
    }

    @Test
    void readAggregateProgressTreatsConcurrentCommittedCleanupAsFinished() throws Exception {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(2, UUID.randomUUID(), 1);
        var delegate = fixture.store();
        var fence = seal(fixture);
        putCommittedRecord(delegate, fixture, fence);
        String root = inventoryPrefix(fence) + "root";
        var gated = new GatedInventoryRootReadStore(delegate, new ZLinkStoreKey(root));
        var repository = new ZLinkProviderAuthorityRepository(gated);
        String version = aggregateVersion(delegate, fence);

        var read = repository.readAggregateProgress(fence, REPO_OPEN).toCompletableFuture();
        assertTrue(gated.rootReadEntered.await(3, TimeUnit.SECONDS), "inventory root was not read");
        try {
            assertTrue(
                    repository
                            .removeAggregateProgress(fence, version, REPO_OPEN)
                            .toCompletableFuture()
                            .join());
        } finally {
            gated.releaseRootRead.complete(null);
        }

        assertTrue(read.join().isEmpty());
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
    void isolatedParticipantPreventsTheInitialPreparingClaim() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(2, UUID.randomUUID(), 1);
        var request = fixture.request();
        var fence = seal(fixture);
        var representative =
                request.participants().get(request.representativeIndex()).authorityKey();
        var source =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        fixture.repository()
                                .read(representative, REPO_OPEN)
                                .toCompletableFuture()
                                .join());
        var key =
                request.participants().stream()
                        .map(ZLinkAggregateParticipant::authorityKey)
                        .filter(candidate -> !candidate.equals(representative))
                        .findFirst()
                        .orElseThrow();
        put(fixture.store(), ZLinkAuthorityKeyCodec.storeKey(key), new byte[] {'{'});
        var lost =
                assertThrows(
                        CompletionException.class,
                        () ->
                                fixture.repository()
                                        .read(key, REPO_OPEN)
                                        .toCompletableFuture()
                                        .join());
        assertEquals(
                ZLinkFrameworkErrorKind.DATA_LOST,
                assertInstanceOf(ZLinkFrameworkException.class, lost.getCause()).kind());
        var blocked =
                assertThrows(
                        CompletionException.class,
                        () ->
                                fixture.repository()
                                        .prepareAggregate(
                                                withPreparedAttempt(request, source), REPO_OPEN)
                                        .toCompletableFuture()
                                        .join());
        assertEquals(
                ZLinkFrameworkErrorKind.DATA_LOST,
                assertInstanceOf(ZLinkFrameworkException.class, blocked.getCause()).kind());
        assertInstanceOf(
                ZLinkStoreReadMissing.class,
                fixture.store()
                        .read(ZLinkProviderAuthorityRepository.aggregateKey(fence), OPEN)
                        .toCompletableFuture()
                        .join());
    }

    @Test
    void isolatedParticipantKeepsPreparedInventoryAndCapacityDuringAbort() {
        var fixture = ZLinkProviderAuthorityRepositoryTest.preparedFixture(2, UUID.randomUUID(), 1);
        var fence = sealAndPrepare(fixture, fixture.repository());
        var key = fixture.request().participants().getLast().authorityKey();
        var held = pendingCapacity(fixture.store(), fixture.request());
        var before = snapshot(fixture.store(), AGGREGATE_ROWS);
        put(fixture.store(), ZLinkAuthorityKeyCodec.storeKey(key), new byte[] {'{'});
        var lost =
                assertThrows(
                        CompletionException.class,
                        () ->
                                fixture.repository()
                                        .read(key, REPO_OPEN)
                                        .toCompletableFuture()
                                        .join());
        assertEquals(
                ZLinkFrameworkErrorKind.DATA_LOST,
                assertInstanceOf(ZLinkFrameworkException.class, lost.getCause()).kind());
        var blocked =
                assertThrows(
                        CompletionException.class,
                        () ->
                                fixture.repository()
                                        .abortAggregate(fence, REPO_OPEN)
                                        .toCompletableFuture()
                                        .join());
        assertEquals(
                ZLinkFrameworkErrorKind.DATA_LOST,
                assertInstanceOf(ZLinkFrameworkException.class, blocked.getCause()).kind());
        assertEquals(before, snapshot(fixture.store(), AGGREGATE_ROWS));
        assertEquals("prepared", aggregateState(fixture.store(), fence));
        assertEquals(held, pendingCapacity(fixture.store(), fixture.request()));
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
        var coordinator =
                new ZLinkAggregateRelocationCoordinator(
                        new ZLinkProviderLocationRepository(fixture.store()), owner -> true);
        coordinator.removeProgress(fence, REPO_OPEN).toCompletableFuture().join();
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
        final List<String> events = new ArrayList<>();
        final List<ZLinkStoreWriteRequest> writes = new ArrayList<>();
        private final Predicate<ZLinkStoreWriteRequest> conflictOn;

        RecordingStore(ZLinkLocationStore delegate) {
            this(delegate, ignored -> false);
        }

        RecordingStore(ZLinkLocationStore delegate, Predicate<ZLinkStoreWriteRequest> conflictOn) {
            this.delegate = delegate;
            this.conflictOn = conflictOn;
        }

        void clearWrites() {
            deleted.clear();
            events.clear();
            writes.clear();
        }

        int firstAuthorityPut() {
            for (int index = 0; index < events.size(); index++) {
                if (events.get(index).startsWith("put:authority\0")) return index;
            }
            return -1;
        }

        int firstEvent(String operation, String keyPrefix) {
            for (int index = 0; index < events.size(); index++) {
                if (events.get(index).startsWith(operation + ":" + keyPrefix)) return index;
            }
            return -1;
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
            if (conflictOn.test(request)) {
                return CompletableFuture.completedFuture(
                        new ZLinkStoreWriteConflict(java.time.Instant.EPOCH));
            }
            return delegate.write(request, cancellation)
                    .thenApply(
                            result -> {
                                if (result instanceof ZLinkStoreWriteApplied) {
                                    writes.add(request);
                                    for (var mutation : request.mutations()) {
                                        if (mutation instanceof ZLinkStoreDelete delete) {
                                            deleted.add(delete.key().value());
                                            events.add("delete:" + delete.key().value());
                                        } else if (mutation instanceof ZLinkStorePut put) {
                                            events.add("put:" + put.key().value());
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

    private static final class GatedInventoryRootReadStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private final ZLinkStoreKey root;
        private final AtomicBoolean gate = new AtomicBoolean();
        final CountDownLatch rootReadEntered = new CountDownLatch(1);
        final CompletableFuture<Void> releaseRootRead = new CompletableFuture<>();

        GatedInventoryRootReadStore(ZLinkLocationStore delegate, ZLinkStoreKey root) {
            this.delegate = delegate;
            this.root = root;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            if (!key.equals(root) || !gate.compareAndSet(false, true)) {
                return delegate.read(key, cancellation);
            }
            var captured = delegate.read(key, cancellation);
            rootReadEntered.countDown();
            return captured.thenCombine(releaseRootRead, (result, ignored) -> result);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }
}
