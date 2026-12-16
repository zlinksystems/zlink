package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locations.*;

import java.time.Duration;

final class ZLinkProviderOwnerLeaseRepositoryTest {
    @Test
    void generationsRemainMonotonicAcrossReleaseAndReclaim() throws Exception {
        var repository =
                new ZLinkProviderOwnerLeaseRepository(
                        new systems.zlink.framework.runtime.locations
                                .ZLinkInMemoryProviderLocationStore());

        var first =
                assertInstanceOf(
                        ZLinkOwnerLeaseClaimed.class,
                        repository
                                .claim("owner-a", Duration.ofMinutes(1))
                                .toCompletableFuture()
                                .get());
        assertEquals(
                ZLinkOwnerLeaseReleaseResult.RELEASED,
                repository.release(first.token()).toCompletableFuture().get());
        var second =
                assertInstanceOf(
                        ZLinkOwnerLeaseClaimed.class,
                        repository
                                .claim("owner-a", Duration.ofMinutes(1))
                                .toCompletableFuture()
                                .get());

        assertEquals(first.token().leaseGeneration() + 1, second.token().leaseGeneration());
    }

    @Test
    void exactLeaseGenerationFencesRenewAndRelease() throws Exception {
        var repository =
                new ZLinkProviderOwnerLeaseRepository(
                        new systems.zlink.framework.runtime.locations
                                .ZLinkInMemoryProviderLocationStore());
        var claimed =
                assertInstanceOf(
                        ZLinkOwnerLeaseClaimed.class,
                        repository
                                .claim("owner-a", Duration.ofMinutes(1))
                                .toCompletableFuture()
                                .get());
        var stale =
                new ZLinkLocationOwnerToken(
                        claimed.token().ownerId(), claimed.token().leaseGeneration() + 1);

        assertInstanceOf(
                ZLinkOwnerLeaseRenewStale.class,
                repository.renew(stale, Duration.ofMinutes(1)).toCompletableFuture().get());
        assertEquals(
                ZLinkOwnerLeaseReleaseResult.STALE,
                repository.release(stale).toCompletableFuture().get());
        assertInstanceOf(
                ZLinkOwnerLeaseFound.class, repository.read("owner-a").toCompletableFuture().get());
    }

    @Test
    void ownerCounterRowIsAUtf8DecimalString() throws Exception {
        // Cross-language contract: dotnet, cpp, and node all read/write
        // "zlink:v11:owner-counter" as a UTF-8 decimal string. The old
        // 8-byte big-endian encoding broke dotnet's decimal parse
        // (FormatException on raw bytes such as 0x0A / "\n").
        var provider =
                new systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore();
        var repository = new ZLinkProviderOwnerLeaseRepository(provider);

        assertInstanceOf(
                ZLinkOwnerLeaseClaimed.class,
                repository.claim("owner-a", Duration.ofMinutes(1)).toCompletableFuture().get());

        var counter =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(new ZLinkStoreKey("zlink:v11:owner-counter"), () -> false)
                                .toCompletableFuture()
                                .get());
        assertArrayEquals(
                "2".getBytes(java.nio.charset.StandardCharsets.UTF_8), counter.value().bytes());
    }

    @Test
    void claimsAgainstPeerWrittenDecimalStringCounter() throws Exception {
        // Mirrors the cpp golden conformance setup: another language
        // pre-seeded the counter with the decimal string "5"; the next
        // java claim must issue leaseGeneration 5 and store "6".
        var provider =
                new systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore();
        var counterKey = new ZLinkStoreKey("zlink:v11:owner-counter");
        assertInstanceOf(
                ZLinkStoreWriteApplied.class,
                provider.write(
                                new ZLinkStoreWriteRequest(
                                        java.util.List.of(
                                                new ZLinkStoreMissingCondition(counterKey)),
                                        java.util.List.of(
                                                new ZLinkStorePut(
                                                        counterKey,
                                                        "5"
                                                                .getBytes(
                                                                        java.nio.charset
                                                                                .StandardCharsets
                                                                                .UTF_8),
                                                        null))),
                                () -> false)
                        .toCompletableFuture()
                        .get());

        var repository = new ZLinkProviderOwnerLeaseRepository(provider);
        var claimed =
                assertInstanceOf(
                        ZLinkOwnerLeaseClaimed.class,
                        repository
                                .claim("owner-a", Duration.ofMinutes(1))
                                .toCompletableFuture()
                                .get());
        assertEquals(5, claimed.token().leaseGeneration());

        var counter =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        provider.read(counterKey, () -> false).toCompletableFuture().get());
        assertArrayEquals(
                "6".getBytes(java.nio.charset.StandardCharsets.UTF_8), counter.value().bytes());
    }

    @Test
    void claimsRejectNonCanonicalOwnerCounterRecords() throws Exception {
        for (String invalid : java.util.List.of("01", "+1", "0", "", " 1")) {
            var provider =
                    new systems.zlink.framework.runtime.locations
                            .ZLinkInMemoryProviderLocationStore();
            var counterKey = new ZLinkStoreKey("zlink:v11:owner-counter");
            provider.write(
                            new ZLinkStoreWriteRequest(
                                    java.util.List.of(),
                                    java.util.List.of(
                                            new ZLinkStorePut(
                                                    counterKey,
                                                    invalid.getBytes(
                                                            java.nio.charset.StandardCharsets
                                                                    .UTF_8),
                                                    null))),
                            () -> false)
                    .toCompletableFuture()
                    .get();

            var failure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () ->
                                    new ZLinkProviderOwnerLeaseRepository(provider)
                                            .claim("owner-a", Duration.ofMinutes(1))
                                            .toCompletableFuture()
                                            .get());
            assertEquals(
                    ZLinkFrameworkErrorKind.DATA_LOST,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        }
    }

    @Test
    void fullRangeU64LeaseGenerationRoundTripsThroughRecordCodec() {
        long leaseGeneration = Long.parseUnsignedLong("18282048283864059584");
        var record =
                ZLinkOwnerLeaseRecordCodec.decode(
                        ZLinkOwnerLeaseRecordCodec.encode("owner-a", leaseGeneration));
        assertEquals("owner-a", record.ownerId());
        assertEquals(leaseGeneration, record.leaseGeneration());
        assertEquals("18282048283864059584", Long.toUnsignedString(record.leaseGeneration()));
    }
}
