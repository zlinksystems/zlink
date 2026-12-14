package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

final class ZLinkInMemoryProviderLocationStoreTest {
    private static final ZLinkStoreCancellation ACTIVE = () -> false;

    @Test
    void acceptsMaximumUniqueBatchKeysAndRejectsOneMore() throws Exception {
        var store = new ZLinkInMemoryProviderLocationStore(Clock.systemUTC());
        List<ZLinkStoreMutation> keys =
                IntStream.range(0, ZLinkLocationStoreLimits.MAXIMUM_BATCH_KEYS + 1)
                        .mapToObj(
                                index ->
                                        (ZLinkStoreMutation)
                                                new ZLinkStorePut(
                                                        new ZLinkStoreKey("key-" + index),
                                                        new byte[] {1},
                                                        null))
                        .toList();
        var applied =
                assertInstanceOf(
                        ZLinkStoreWriteApplied.class,
                        store.write(
                                        new ZLinkStoreWriteRequest(
                                                List.of(),
                                                keys.subList(
                                                        0,
                                                        ZLinkLocationStoreLimits
                                                                .MAXIMUM_BATCH_KEYS)),
                                        ACTIVE)
                                .toCompletableFuture()
                                .get());
        assertEquals(ZLinkLocationStoreLimits.MAXIMUM_BATCH_KEYS, applied.putVersions().size());
        var tooManyKeys =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> store.write(new ZLinkStoreWriteRequest(List.of(), keys), ACTIVE));
        assertEquals(
                "write exceeds " + ZLinkLocationStoreLimits.MAXIMUM_BATCH_KEYS + " keys",
                tooManyKeys.getMessage());
    }

    @Test
    void batchCountsVersionConditionBytesAtTheEncodedBatchBoundary() throws Exception {
        var store = new ZLinkInMemoryProviderLocationStore(Clock.systemUTC());
        var versionKeyValue = "v";
        var versionKey = new ZLinkStoreKey(versionKeyValue);
        var seeded =
                assertInstanceOf(
                        ZLinkStoreWriteApplied.class,
                        store.write(
                                        new ZLinkStoreWriteRequest(
                                                List.of(),
                                                List.of(
                                                        new ZLinkStorePut(
                                                                versionKey, new byte[] {1}, null))),
                                        ACTIVE)
                                .toCompletableFuture()
                                .get());
        var version = seeded.putVersions().get(versionKey);
        var condition = new ZLinkStoreVersionCondition(versionKey, version);
        var mutationKeyValues = List.of("a", "b", "c", "d");
        int quarterBatchBytes =
                Math.toIntExact(ZLinkLocationStoreLimits.MAXIMUM_ENCODED_BATCH_BYTES / 4);
        long encodedKeyBytes =
                versionKeyValue.getBytes(StandardCharsets.UTF_8).length
                        + mutationKeyValues.stream()
                                .mapToLong(key -> key.getBytes(StandardCharsets.UTF_8).length)
                                .sum();
        int remainingBytes =
                Math.toIntExact(
                        ZLinkLocationStoreLimits.MAXIMUM_ENCODED_BATCH_BYTES
                                - encodedKeyBytes
                                - version.value().getBytes(StandardCharsets.UTF_8).length
                                - 3L * quarterBatchBytes);
        List<ZLinkStoreMutation> mutations =
                List.of(
                        new ZLinkStorePut(
                                new ZLinkStoreKey(mutationKeyValues.get(0)),
                                new byte[quarterBatchBytes],
                                null),
                        new ZLinkStorePut(
                                new ZLinkStoreKey(mutationKeyValues.get(1)),
                                new byte[quarterBatchBytes],
                                null),
                        new ZLinkStorePut(
                                new ZLinkStoreKey(mutationKeyValues.get(2)),
                                new byte[quarterBatchBytes],
                                null),
                        new ZLinkStorePut(
                                new ZLinkStoreKey(mutationKeyValues.get(3)),
                                new byte[remainingBytes],
                                null));
        assertInstanceOf(
                ZLinkStoreWriteApplied.class,
                store.write(new ZLinkStoreWriteRequest(List.of(condition), mutations), ACTIVE)
                        .toCompletableFuture()
                        .get());

        var oversized = new ArrayList<>(mutations);
        oversized.set(
                3,
                new ZLinkStorePut(
                        new ZLinkStoreKey(mutationKeyValues.get(3)),
                        new byte[remainingBytes + 1],
                        null));
        var tooManyBytes =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                store.write(
                                        new ZLinkStoreWriteRequest(List.of(condition), oversized),
                                        ACTIVE));
        assertTrue(
                tooManyBytes.getMessage().matches("write exceeds [0-9]+ MiB"),
                tooManyBytes.getMessage());
    }

    @Test
    void putAndReadKeepIndependentByteSnapshots() throws Exception {
        var store =
                new ZLinkInMemoryProviderLocationStore(
                        Clock.fixed(Instant.parse("2026-07-29T00:00:00Z"), ZoneOffset.UTC));
        var key = new ZLinkStoreKey("snapshot");
        byte[] input = {1, 2};
        var put = new ZLinkStorePut(key, input, null);
        input[0] = 9;
        byte[] putSnapshot = put.bytes();
        putSnapshot[1] = 9;
        store.write(new ZLinkStoreWriteRequest(List.of(), List.of(put)), ACTIVE)
                .toCompletableFuture()
                .get();

        var first =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        store.read(key, ACTIVE).toCompletableFuture().get());
        byte[] readSnapshot = first.value().bytes();
        assertArrayEquals(new byte[] {1, 2}, readSnapshot);
        readSnapshot[0] = 9;
        assertArrayEquals(new byte[] {1, 2}, first.value().bytes());
        var second =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        store.read(key, ACTIVE).toCompletableFuture().get());
        assertArrayEquals(new byte[] {1, 2}, second.value().bytes());

        assertThrows(
                IllegalArgumentException.class,
                () ->
                        store.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(),
                                        List.of(
                                                new ZLinkStorePut(
                                                        key,
                                                        new byte
                                                                [ZLinkLocationStoreLimits
                                                                                .MAXIMUM_VALUE_BYTES
                                                                        + 1],
                                                        null))),
                                ACTIVE));
    }

    @Test
    void valueConditionUsesCurrentBytesAndExpiryWithoutMutatingOnConflict() throws Exception {
        var clock = new MutableClock(Instant.parse("2026-07-29T00:00:00Z"));
        var store = new ZLinkInMemoryProviderLocationStore(clock);
        var lease = new ZLinkStoreKey("lease");
        var marker = new ZLinkStoreKey("marker");
        byte[] expected = {0, (byte) 0xff};
        var put = new ZLinkStorePut(lease, expected, Duration.ofMinutes(1));
        var first =
                assertInstanceOf(
                        ZLinkStoreWriteApplied.class,
                        store.write(new ZLinkStoreWriteRequest(List.of(), List.of(put)), ACTIVE)
                                .toCompletableFuture()
                                .get());
        var second =
                assertInstanceOf(
                        ZLinkStoreWriteApplied.class,
                        store.write(
                                        new ZLinkStoreWriteRequest(
                                                List.of(
                                                        new ZLinkStoreVersionCondition(
                                                                lease,
                                                                first.putVersions().get(lease))),
                                                List.of(put)),
                                        ACTIVE)
                                .toCompletableFuture()
                                .get());
        var condition = new ZLinkStoreValueCondition(lease, expected);
        var markerWrite =
                assertInstanceOf(
                        ZLinkStoreWriteApplied.class,
                        store.write(
                                        new ZLinkStoreWriteRequest(
                                                List.of(condition),
                                                List.of(
                                                        new ZLinkStorePut(
                                                                marker, new byte[] {1}, null))),
                                        ACTIVE)
                                .toCompletableFuture()
                                .get());
        assertEquals(
                second.putVersions().get(lease),
                ((ZLinkStoreReadFound) store.read(lease, ACTIVE).toCompletableFuture().get())
                        .value()
                        .version());
        for (byte[] replacement : List.of(new byte[] {2}, new byte[] {3})) {
            store.write(
                            new ZLinkStoreWriteRequest(
                                    List.of(),
                                    List.of(
                                            new ZLinkStorePut(
                                                    lease, replacement, Duration.ofMinutes(1)))),
                            ACTIVE)
                    .toCompletableFuture()
                    .get();
            assertInstanceOf(
                    ZLinkStoreWriteConflict.class,
                    store.write(
                                    new ZLinkStoreWriteRequest(
                                            List.of(condition),
                                            List.of(new ZLinkStoreDelete(marker))),
                                    ACTIVE)
                            .toCompletableFuture()
                            .get());
            assertInstanceOf(
                    ZLinkStoreReadFound.class,
                    store.read(marker, ACTIVE).toCompletableFuture().get());
        }
        store.write(
                        new ZLinkStoreWriteRequest(List.of(), List.of(new ZLinkStoreDelete(lease))),
                        ACTIVE)
                .toCompletableFuture()
                .get();
        assertInstanceOf(
                ZLinkStoreWriteConflict.class,
                store.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(condition), List.of(new ZLinkStoreDelete(marker))),
                                ACTIVE)
                        .toCompletableFuture()
                        .get());
        store.write(new ZLinkStoreWriteRequest(List.of(), List.of(put)), ACTIVE)
                .toCompletableFuture()
                .get();
        clock.advance(Duration.ofMinutes(1));
        assertInstanceOf(
                ZLinkStoreWriteConflict.class,
                store.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(condition), List.of(new ZLinkStoreDelete(marker))),
                                ACTIVE)
                        .toCompletableFuture()
                        .get());
        assertInstanceOf(
                ZLinkStoreReadFound.class, store.read(marker, ACTIVE).toCompletableFuture().get());
        assertEquals(
                markerWrite.putVersions().get(marker),
                ((ZLinkStoreReadFound) store.read(marker, ACTIVE).toCompletableFuture().get())
                        .value()
                        .version());
    }

    @Test
    void roundsFractionalMillisecondRetentionUp() throws Exception {
        Instant now = Instant.parse("2026-07-29T00:00:00Z");
        var store = new ZLinkInMemoryProviderLocationStore(Clock.fixed(now, ZoneOffset.UTC));
        var key = new ZLinkStoreKey("fractional");
        store.write(
                        new ZLinkStoreWriteRequest(
                                List.of(),
                                List.of(
                                        new ZLinkStorePut(
                                                key, new byte[] {1}, Duration.ofNanos(1_500_000)))),
                        ACTIVE)
                .toCompletableFuture()
                .get();
        var found =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        store.read(key, ACTIVE).toCompletableFuture().get());
        assertEquals(now.plusMillis(2), found.value().expiresAt());
    }

    @Test
    void conditionalBatchIsAtomicAndScanKeepsItsSnapshot() throws Exception {
        var store = new ZLinkInMemoryProviderLocationStore();
        var first = new ZLinkStoreKey("a/1");
        var second = new ZLinkStoreKey("a/2");
        var applied =
                assertInstanceOf(
                        ZLinkStoreWriteApplied.class,
                        store.write(
                                        new ZLinkStoreWriteRequest(
                                                List.of(new ZLinkStoreMissingCondition(first)),
                                                List.of(
                                                        new ZLinkStorePut(
                                                                first, new byte[] {1}, null),
                                                        new ZLinkStorePut(
                                                                second, new byte[] {2}, null))),
                                        ACTIVE)
                                .toCompletableFuture()
                                .get());

        var page =
                ((ZLinkStoreScanPageResult)
                                store.scan(new ZLinkStoreScanRequest("a/", null, 1), ACTIVE)
                                        .toCompletableFuture()
                                        .get())
                        .value();
        assertEquals(List.of(first), page.items().stream().map(ZLinkStoreScanItem::key).toList());

        assertInstanceOf(
                ZLinkStoreWriteConflict.class,
                store.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(
                                                new ZLinkStoreVersionCondition(
                                                        first, new ZLinkStoreVersion("wrong"))),
                                        List.of(new ZLinkStoreDelete(second))),
                                ACTIVE)
                        .toCompletableFuture()
                        .get());
        assertInstanceOf(
                ZLinkStoreReadFound.class, store.read(second, ACTIVE).toCompletableFuture().get());

        store.write(
                        new ZLinkStoreWriteRequest(
                                List.of(), List.of(new ZLinkStoreDelete(second))),
                        ACTIVE)
                .toCompletableFuture()
                .get();
        var snapshotTail =
                ((ZLinkStoreScanPageResult)
                                store.scan(
                                                new ZLinkStoreScanRequest(
                                                        "a/", page.nextCursor(), 1),
                                                ACTIVE)
                                        .toCompletableFuture()
                                        .get())
                        .value();
        assertEquals(
                List.of(second),
                snapshotTail.items().stream().map(ZLinkStoreScanItem::key).toList());
        assertEquals(2, applied.putVersions().size());
    }

    @Test
    void scanPagesKeepSnapshotClockAndExpiredItems() throws Exception {
        var clock = new MutableClock(Instant.parse("2026-07-29T00:00:00Z"));
        var store = new ZLinkInMemoryProviderLocationStore(clock);
        store.write(
                        new ZLinkStoreWriteRequest(
                                List.of(),
                                List.of(
                                        new ZLinkStorePut(
                                                new ZLinkStoreKey("a"), new byte[] {1}, null),
                                        new ZLinkStorePut(
                                                new ZLinkStoreKey("b"),
                                                new byte[] {2},
                                                Duration.ofSeconds(10)))),
                        ACTIVE)
                .toCompletableFuture()
                .get();
        var first =
                assertInstanceOf(
                                ZLinkStoreScanPageResult.class,
                                store.scan(new ZLinkStoreScanRequest("", null, 1), ACTIVE)
                                        .toCompletableFuture()
                                        .get())
                        .value();
        clock.advance(Duration.ofSeconds(11));
        assertInstanceOf(
                ZLinkStoreReadMissing.class,
                store.read(new ZLinkStoreKey("b"), ACTIVE).toCompletableFuture().get());
        var second =
                assertInstanceOf(
                                ZLinkStoreScanPageResult.class,
                                store.scan(
                                                new ZLinkStoreScanRequest(
                                                        "", first.nextCursor(), 1),
                                                ACTIVE)
                                        .toCompletableFuture()
                                        .get())
                        .value();
        assertEquals(first.storeNow(), second.storeNow());
        assertEquals(first.storeNow(), second.items().get(0).value().storeNow());
        assertEquals(new ZLinkStoreKey("b"), second.items().get(0).key());
    }

    @Test
    void scanSnapshotExpiresAndReleasesItsActiveSlot() throws Exception {
        var clock = new MutableClock(Instant.parse("2026-07-29T00:00:00Z"));
        var store = new ZLinkInMemoryProviderLocationStore(clock);
        store.write(
                        new ZLinkStoreWriteRequest(
                                List.of(),
                                List.of(
                                        new ZLinkStorePut(
                                                new ZLinkStoreKey("scan/1"), new byte[] {1}, null),
                                        new ZLinkStorePut(
                                                new ZLinkStoreKey("scan/2"),
                                                new byte[] {2},
                                                null))),
                        ACTIVE)
                .toCompletableFuture()
                .get();

        var first =
                ((ZLinkStoreScanPageResult)
                                store.scan(new ZLinkStoreScanRequest("scan/", null, 1), ACTIVE)
                                        .toCompletableFuture()
                                        .get())
                        .value();
        clock.advance(Duration.ofMinutes(1));

        assertInstanceOf(
                ZLinkStoreScanExpired.class,
                store.scan(new ZLinkStoreScanRequest("scan/", first.nextCursor(), 1), ACTIVE)
                        .toCompletableFuture()
                        .get());

        // Starting a new scan also performs bounded cleanup.
        assertInstanceOf(
                ZLinkStoreScanPageResult.class,
                store.scan(new ZLinkStoreScanRequest("scan/", null, 1), ACTIVE)
                        .toCompletableFuture()
                        .get());
    }

    @ParameterizedTest
    @ValueSource(strings = {"not-a-number", "2147483648", "1:extra"})
    void malformedOffsetsOfActiveScanReturnExpired(String offset) throws Exception {
        var store = new ZLinkInMemoryProviderLocationStore();
        store.write(
                        new ZLinkStoreWriteRequest(
                                List.of(),
                                List.of(
                                        new ZLinkStorePut(
                                                new ZLinkStoreKey("cursor/1"),
                                                new byte[] {1},
                                                null),
                                        new ZLinkStorePut(
                                                new ZLinkStoreKey("cursor/2"),
                                                new byte[] {2},
                                                null))),
                        ACTIVE)
                .toCompletableFuture()
                .get();
        var first =
                assertInstanceOf(
                                ZLinkStoreScanPageResult.class,
                                store.scan(new ZLinkStoreScanRequest("cursor/", null, 1), ACTIVE)
                                        .toCompletableFuture()
                                        .get())
                        .value();
        String cursor = first.nextCursor().value();
        String snapshot = cursor.substring(0, cursor.lastIndexOf(':') + 1);
        assertInstanceOf(
                ZLinkStoreScanExpired.class,
                store.scan(
                                new ZLinkStoreScanRequest(
                                        "cursor/", new ZLinkStoreScanCursor(snapshot + offset), 1),
                                ACTIVE)
                        .toCompletableFuture()
                        .get());
    }

    @Test
    void activeScanCountIsBounded() throws Exception {
        var store = new ZLinkInMemoryProviderLocationStore();
        store.write(
                        new ZLinkStoreWriteRequest(
                                List.of(),
                                List.of(
                                        new ZLinkStorePut(
                                                new ZLinkStoreKey("bound/1"), new byte[] {1}, null),
                                        new ZLinkStorePut(
                                                new ZLinkStoreKey("bound/2"),
                                                new byte[] {2},
                                                null))),
                        ACTIVE)
                .toCompletableFuture()
                .get();

        for (int index = 0; index < 4096; index++) {
            var page =
                    assertInstanceOf(
                            ZLinkStoreScanPageResult.class,
                            store.scan(new ZLinkStoreScanRequest("bound/", null, 1), ACTIVE)
                                    .toCompletableFuture()
                                    .get());
            assertInstanceOf(ZLinkStoreScanCursor.class, page.value().nextCursor());
        }

        var failure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                store.scan(new ZLinkStoreScanRequest("bound/", null, 1), ACTIVE)
                                        .toCompletableFuture()
                                        .orTimeout(5, java.util.concurrent.TimeUnit.SECONDS)
                                        .join());
        assertInstanceOf(IllegalStateException.class, failure.getCause());
    }

    private static final class MutableClock extends Clock {
        private Instant now;

        private MutableClock(Instant now) {
            this.now = now;
        }

        private void advance(Duration duration) {
            now = now.plus(duration);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }
}
