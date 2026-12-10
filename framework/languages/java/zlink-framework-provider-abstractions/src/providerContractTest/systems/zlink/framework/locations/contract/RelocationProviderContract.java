package systems.zlink.framework.locations.contract;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.MAXIMUM_REFERENCE_BYTES;
import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.MAX_ENCODED_BLOB_BYTES;
import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.MAX_STORE_TIME_MILLIS;
import static systems.zlink.framework.locations.contract.LocationProviderContract.EXPIRY_RETENTION;
import static systems.zlink.framework.locations.contract.LocationProviderContract.NEVER;
import static systems.zlink.framework.locations.contract.LocationProviderContract.assertArgumentError;
import static systems.zlink.framework.locations.contract.LocationProviderContract.assertStoreFailure;
import static systems.zlink.framework.locations.contract.LocationProviderContract.await;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locationprovider.*;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;

public abstract class RelocationProviderContract {
    private static final ZLinkBlobReference REFERENCE = new ZLinkBlobReference("blob");
    public static final Duration RETENTION = Duration.ofHours(1);

    protected interface Fixture extends AutoCloseable {
        ZLinkRelocationStore store();

        void advanceTo(Instant time) throws Exception;

        record AtExpiry<T>(Instant expiresAt, T result) {}

        interface ExpiryOperations {
            <T> CompletionStage<T> submit(
                    Function<ZLinkRelocationStore, CompletionStage<T>> operation);
        }

        <T> AtExpiry<T> atExpiry(
                ZLinkBlobReference reference,
                byte[] payload,
                Function<ExpiryOperations, CompletionStage<T>> operations)
                throws Exception;

        WriteResponseHold holdWriteResponse() throws Exception;

        void awaitTransportClosed() throws Exception;
    }

    protected abstract Fixture openRelocation(Instant clock) throws Exception;

    private Fixture openRelocation() throws Exception {
        return openRelocation(null);
    }

    @Test
    void retentionUpperBound() throws Exception {
        // relocation.retention-upper-bound — Relocation SPI input contract and §9.
        var limit = Instant.ofEpochMilli(MAX_STORE_TIME_MILLIS);
        var clock = limit.minus(RETENTION.multipliedBy(2));
        try (var fixture = openRelocation(clock)) {
            var store = fixture.store();
            var accepted = new ZLinkBlobReference("at-limit");
            var rejected = new ZLinkBlobReference("above-limit");
            var renewed = new ZLinkBlobReference("renew");
            var payload = new byte[] {1};
            var retention = Duration.between(clock, limit);
            var excessive = retention.plusMillis(1);

            var stored =
                    assertInstanceOf(
                            ZLinkBlobStored.class,
                            await(store.put(accepted, payload, retention, NEVER)));
            assertEquals(limit, stored.expiresAt());
            assertArgumentError(() -> await(store.put(rejected, payload, excessive, NEVER)));
            assertInstanceOf(ZLinkBlobMissing.class, await(store.read(rejected, NEVER)));

            var original =
                    assertInstanceOf(
                            ZLinkBlobStored.class,
                            await(store.put(renewed, payload, RETENTION, NEVER)));
            assertArgumentError(() -> await(store.renew(renewed, excessive, NEVER)));
            var unchanged =
                    assertInstanceOf(ZLinkBlobFound.class, await(store.read(renewed, NEVER)));
            assertEquals(original.expiresAt(), unchanged.expiresAt());
            assertArrayEquals(payload, unchanged.bytes());
            var atLimit =
                    assertInstanceOf(
                            ZLinkBlobRenewed.class, await(store.renew(renewed, retention, NEVER)));
            assertEquals(limit, atLimit.expiresAt());
        }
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
        var fixture = openRelocation();
        try (AutoCloseable cleanup = () -> StoreCloseContract.closeFixture(fixture)) {
            var store = fixture.store();
            StoreCloseContract.verify(
                    fromCompletion,
                    (AutoCloseable) store,
                    fixture.holdWriteResponse(),
                    () -> store.put(REFERENCE, new byte[] {1}, RETENTION, NEVER),
                    () -> store.read(REFERENCE, NEVER),
                    ZLinkBlobStored.class,
                    fixture::awaitTransportClosed);
        }
    }

    @Test
    void putIdentity() throws Exception {
        // relocation.put-identity, Relocation SPI §4.1
        try (var fixture = openRelocation()) {
            var store = fixture.store();
            byte[] payload = {1};
            var stored =
                    assertInstanceOf(
                            ZLinkBlobStored.class,
                            await(store.put(REFERENCE, payload, RETENTION.dividedBy(2), NEVER)));
            assertTrue(stored.expiresAt().isAfter(stored.storeNow()));
            var alreadyStored =
                    assertInstanceOf(
                            ZLinkBlobAlreadyStored.class,
                            await(store.put(REFERENCE, payload, RETENTION, NEVER)));
            var found = assertInstanceOf(ZLinkBlobFound.class, await(store.read(REFERENCE, NEVER)));
            assertInstanceOf(
                    ZLinkBlobConflict.class,
                    await(store.put(REFERENCE, new byte[] {2}, RETENTION, NEVER)));

            var expectedExpiry = alreadyStored.storeNow().plus(RETENTION);
            assertAll(
                    () -> assertEquals(expectedExpiry, alreadyStored.expiresAt()),
                    () -> assertEquals(expectedExpiry, found.expiresAt()));
        }
    }

    @Test
    void referenceBounds() throws Exception {
        // relocation.reference-bounds — Relocation SPI §3, Reference.
        try (var fixture = openRelocation()) {
            var store = fixture.store();
            byte[] payload = {1};
            String prefix = "\0é";
            int prefixBytes = prefix.getBytes(StandardCharsets.UTF_8).length;
            var maximum =
                    new ZLinkBlobReference(
                            prefix + "x".repeat(MAXIMUM_REFERENCE_BYTES - prefixBytes));
            assertInstanceOf(
                    ZLinkBlobStored.class, await(store.put(maximum, payload, RETENTION, NEVER)));
            var found = assertInstanceOf(ZLinkBlobFound.class, await(store.read(maximum, NEVER)));
            assertArrayEquals(payload, found.bytes());
            assertInstanceOf(ZLinkBlobRenewed.class, await(store.renew(maximum, RETENTION, NEVER)));
            await(store.delete(maximum, NEVER));
            assertInstanceOf(ZLinkBlobMissing.class, await(store.read(maximum, NEVER)));

            for (var invalid :
                    new ZLinkBlobReference[] {
                        null,
                        new ZLinkBlobReference(null),
                        new ZLinkBlobReference(""),
                        new ZLinkBlobReference("\uD800"),
                        new ZLinkBlobReference(maximum.value() + "x")
                    }) {
                assertAll(
                        () ->
                                assertThrows(
                                        IllegalArgumentException.class,
                                        () -> store.put(invalid, payload, RETENTION, NEVER)),
                        () ->
                                assertThrows(
                                        IllegalArgumentException.class,
                                        () -> store.read(invalid, NEVER)),
                        () ->
                                assertThrows(
                                        IllegalArgumentException.class,
                                        () -> store.renew(invalid, RETENTION, NEVER)),
                        () ->
                                assertThrows(
                                        IllegalArgumentException.class,
                                        () -> store.delete(invalid, NEVER)));
            }
        }
    }

    @Test
    void maximumBlob() throws Exception {
        // relocation.maximum-blob, Relocation SPI §9:290–309
        // With load ≤16 and a direct connection, 64 MiB put/read took up to 556 ms (4 combinations
        // × 30 trials). The 5 s default allows about 9× that time. The timeouts reflect host
        // overload (NAS logs/start/mbm1/ws1-20261210T081243Z-*).
        try (var fixture = openRelocation()) {
            var store = fixture.store();
            byte[] payload = new byte[MAX_ENCODED_BLOB_BYTES];
            payload[payload.length - 1] = (byte) 0xff;
            assertInstanceOf(
                    ZLinkBlobStored.class, await(store.put(REFERENCE, payload, RETENTION, NEVER)));
            assertArrayEquals(payload, found(store).bytes());
        }
    }

    @Test
    void unknownPutReconstruction() throws Exception {
        // relocation.unknown-put-reconstruction, Relocation SPI §9:290–309
        try (var fixture = openRelocation()) {
            byte[] payload = {1, -1};
            putWithoutResponse(fixture, payload);
            assertArrayEquals(payload, found(fixture.store()).bytes());
        }
    }

    @Test
    void timeoutReconstruction() throws Exception {
        // relocation.timeout-reconstruction, Relocation SPI §9:290–309
        try (var fixture = openRelocation()) {
            byte[] payload = {1, -1};
            putWithoutResponse(fixture, payload);
            assertInstanceOf(
                    ZLinkBlobAlreadyStored.class,
                    await(fixture.store().put(REFERENCE, payload, RETENTION, NEVER)));
        }
    }

    private static void putWithoutResponse(Fixture fixture, byte[] payload) throws Exception {
        try (var hold = fixture.holdWriteResponse()) {
            var pending = fixture.store().put(REFERENCE, payload, RETENTION, NEVER);
            hold.awaitHeld();
            assertStoreFailure(
                    assertThrows(ExecutionException.class, () -> await(pending)).getCause());
        }
    }

    @Test
    void stableReadBytes() throws Exception {
        // relocation.stable-read-bytes, Relocation SPI §9:290–309
        try (var fixture = openRelocation()) {
            var store = fixture.store();
            byte[] payload = {1};
            await(store.put(REFERENCE, payload, RETENTION, NEVER));
            var result = found(store);
            await(store.delete(REFERENCE, NEVER));
            await(store.put(REFERENCE, new byte[] {3}, RETENTION, NEVER));
            assertArrayEquals(payload, result.bytes());
        }
    }

    @Test
    void renewDeleteExpiry() throws Exception {
        // relocation.renew-delete-expiry, Relocation SPI §9:290–309
        try (var fixture = openRelocation()) {
            var store = fixture.store();
            byte[] payload = {1};
            await(store.put(REFERENCE, payload, RETENTION, NEVER));
            for (int i = 0; i < 2; i++) {
                var renewed =
                        assertInstanceOf(
                                ZLinkBlobRenewed.class,
                                await(store.renew(REFERENCE, RETENTION, NEVER)));
                assertArrayEquals(payload, found(store).bytes());
            }
            await(store.delete(REFERENCE, NEVER));
            await(store.delete(REFERENCE, NEVER));
            assertInstanceOf(ZLinkBlobMissing.class, await(store.read(REFERENCE, NEVER)));
            var stored =
                    assertInstanceOf(
                            ZLinkBlobStored.class,
                            await(store.put(REFERENCE, payload, EXPIRY_RETENTION, NEVER)));
            fixture.advanceTo(stored.expiresAt());
            assertInstanceOf(ZLinkBlobMissing.class, await(store.read(REFERENCE, NEVER)));
            assertInstanceOf(
                    ZLinkBlobRenewMissing.class, await(store.renew(REFERENCE, RETENTION, NEVER)));
            assertInstanceOf(
                    ZLinkBlobStored.class, await(store.put(REFERENCE, payload, RETENTION, NEVER)));

            // Relocation SPI §3 StoreNow: expiresAt equal to StoreNow is already expired.
            var readReference = new ZLinkBlobReference("expiry-read");
            var renewReference = new ZLinkBlobReference("expiry-renew");
            var putReference = new ZLinkBlobReference("expiry-put");
            assertAll(
                    "operations at the expiry millisecond",
                    () -> {
                        var read =
                                fixture.atExpiry(
                                        readReference,
                                        payload,
                                        boundary ->
                                                boundary.submit(
                                                        atExpiry ->
                                                                atExpiry.read(
                                                                        readReference, NEVER)));
                        assertEquals(
                                read.expiresAt(),
                                assertInstanceOf(ZLinkBlobMissing.class, read.result()).storeNow());
                    },
                    () -> {
                        var renew =
                                fixture.atExpiry(
                                        renewReference,
                                        payload,
                                        boundary -> {
                                            var renewal =
                                                    boundary.submit(
                                                            atExpiry ->
                                                                    atExpiry.renew(
                                                                            renewReference,
                                                                            RETENTION,
                                                                            NEVER));
                                            var readAfterRenewal =
                                                    boundary.submit(
                                                            atExpiry ->
                                                                    atExpiry.read(
                                                                            renewReference, NEVER));
                                            return renewal.thenCombine(
                                                    readAfterRenewal,
                                                    (result, read) -> {
                                                        var missing =
                                                                assertInstanceOf(
                                                                        ZLinkBlobMissing.class,
                                                                        read);
                                                        assertEquals(
                                                                assertInstanceOf(
                                                                                ZLinkBlobRenewMissing
                                                                                        .class,
                                                                                result)
                                                                        .storeNow(),
                                                                missing.storeNow());
                                                        return result;
                                                    });
                                        });
                        assertEquals(
                                renew.expiresAt(),
                                assertInstanceOf(ZLinkBlobRenewMissing.class, renew.result())
                                        .storeNow());
                    },
                    () -> {
                        var put =
                                fixture.atExpiry(
                                        putReference,
                                        payload,
                                        boundary ->
                                                boundary.submit(
                                                        atExpiry ->
                                                                atExpiry.put(
                                                                        putReference,
                                                                        payload,
                                                                        RETENTION,
                                                                        NEVER)));
                        assertEquals(
                                put.expiresAt(),
                                assertInstanceOf(ZLinkBlobStored.class, put.result()).storeNow());
                    });
        }
    }

    @Test
    void orphanExpiry() throws Exception {
        // relocation.orphan-expiry, Relocation SPI §9:290–309
        try (var fixture = openRelocation()) {
            var store = fixture.store();
            var result =
                    assertInstanceOf(
                            ZLinkBlobStored.class,
                            await(store.put(REFERENCE, new byte[] {1}, EXPIRY_RETENTION, NEVER)));
            fixture.advanceTo(result.expiresAt());
            assertInstanceOf(ZLinkBlobMissing.class, await(store.read(REFERENCE, NEVER)));
        }
    }

    private static ZLinkBlobFound found(ZLinkRelocationStore store) throws Exception {
        return assertInstanceOf(ZLinkBlobFound.class, await(store.read(REFERENCE, NEVER)));
    }
}
