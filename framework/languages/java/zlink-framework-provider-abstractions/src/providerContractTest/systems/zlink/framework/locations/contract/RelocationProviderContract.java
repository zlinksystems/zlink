package systems.zlink.framework.locations.contract;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.MAX_ENCODED_BLOB_BYTES;
import static systems.zlink.framework.locations.contract.LocationProviderContract.EXPIRY_RETENTION;
import static systems.zlink.framework.locations.contract.LocationProviderContract.NEVER;
import static systems.zlink.framework.locations.contract.LocationProviderContract.assertStoreFailure;
import static systems.zlink.framework.locations.contract.LocationProviderContract.await;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locationprovider.*;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ExecutionException;

public abstract class RelocationProviderContract {
    private static final ZLinkBlobReference REFERENCE = new ZLinkBlobReference("blob");
    public static final Duration RETENTION = Duration.ofHours(1);

    protected interface Fixture extends AutoCloseable {
        ZLinkRelocationStore store();

        void advanceTo(Instant time) throws Exception;

        WriteResponseHold holdWriteResponse() throws Exception;
    }

    protected abstract Fixture openRelocation() throws Exception;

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

            assertArrayEquals(payload, found.bytes());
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
            var initial =
                    assertInstanceOf(
                            ZLinkBlobStored.class,
                            await(store.put(REFERENCE, payload, EXPIRY_RETENTION, NEVER)));
            fixture.advanceTo(initial.storeNow().plusMillis(1));
            for (int i = 0; i < 2; i++) {
                var renewed =
                        assertInstanceOf(
                                ZLinkBlobRenewed.class,
                                await(store.renew(REFERENCE, RETENTION, NEVER)));
                assertEquals(renewed.storeNow().plus(RETENTION), renewed.expiresAt());
                assertArrayEquals(payload, found(store).bytes());
            }
            fixture.advanceTo(initial.expiresAt().plusMillis(1));
            assertArrayEquals(payload, found(store).bytes());
            await(store.delete(REFERENCE, NEVER));
            await(store.delete(REFERENCE, NEVER));
            assertInstanceOf(ZLinkBlobMissing.class, await(store.read(REFERENCE, NEVER)));
            var stored =
                    assertInstanceOf(
                            ZLinkBlobStored.class,
                            await(store.put(REFERENCE, payload, EXPIRY_RETENTION, NEVER)));
            fixture.advanceTo(stored.expiresAt().plusMillis(1));
            assertInstanceOf(ZLinkBlobMissing.class, await(store.read(REFERENCE, NEVER)));
            assertInstanceOf(
                    ZLinkBlobRenewMissing.class, await(store.renew(REFERENCE, RETENTION, NEVER)));
            assertInstanceOf(
                    ZLinkBlobStored.class, await(store.put(REFERENCE, payload, RETENTION, NEVER)));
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
            fixture.advanceTo(result.expiresAt().plusMillis(1));
            assertInstanceOf(ZLinkBlobMissing.class, await(store.read(REFERENCE, NEVER)));
        }
    }

    private static ZLinkBlobFound found(ZLinkRelocationStore store) throws Exception {
        return assertInstanceOf(ZLinkBlobFound.class, await(store.read(REFERENCE, NEVER)));
    }
}
