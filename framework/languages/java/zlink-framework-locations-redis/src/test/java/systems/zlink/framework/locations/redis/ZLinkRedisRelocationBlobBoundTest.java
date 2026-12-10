package systems.zlink.framework.locations.redis;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.MAX_ENCODED_BLOB_BYTES;
import static systems.zlink.framework.locations.contract.LocationProviderContract.NEVER;
import static systems.zlink.framework.locations.contract.LocationProviderContract.await;
import static systems.zlink.framework.locations.contract.RelocationProviderContract.RETENTION;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.framework.locationprovider.ZLinkBlobReference;
import systems.zlink.framework.locationprovider.ZLinkBlobStored;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

final class ZLinkRedisRelocationBlobBoundTest {
    @Test
    void storesMaximumEncodedBlobBytesInRedis() throws Exception {
        try (var keys = new RedisProviderContractBackend.Keys();
                var store = open(keys.endpoint, keys.prefix)) {
            var reference = new ZLinkBlobReference("chunk-a");
            var stored =
                    assertInstanceOf(
                            ZLinkBlobStored.class,
                            await(store.put(reference, maximumBlob(), RETENTION, NEVER)));
            assertEquals(stored.storeNow().plus(RETENTION), stored.expiresAt());
            byte[] key =
                    (keys.prefix + ":{zlink-relocation-v1}:blob:chunk-a")
                            .getBytes(StandardCharsets.UTF_8);
            byte[] saved = await(await(store.connection.commands()).get(key));
            assertArrayEquals(maximumBlob(), saved);
        }
    }

    @Test
    void rejectsOneByteBeyondEncodedBlobBoundBeforeRedisCommands() throws Exception {
        try (var store = open("redis://127.0.0.1:1", "blob-bound")) {
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            store.put(
                                    new ZLinkBlobReference("chunk-a"),
                                    new byte[MAX_ENCODED_BLOB_BYTES + 1],
                                    RETENTION,
                                    NEVER));
            assertNull(store.connection.connection);
        }
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"\uD800"})
    void rejectsInvalidReferenceBeforeRedisCommands(String reference) throws Exception {
        try (var store = open("redis://127.0.0.1:1", "blob-bound")) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> store.read(new ZLinkBlobReference(reference), NEVER));
            assertNull(store.connection.connection);
        }
    }

    @Test
    void acceptsNulInReference() throws Exception {
        try (var backend = new RedisProviderContractBackend();
                var store = backend.relocationStore(backend.proxy)) {
            var reference = new ZLinkBlobReference("\0");
            assertInstanceOf(
                    ZLinkBlobStored.class,
                    await(store.put(reference, new byte[] {42}, RETENTION, NEVER)));
            byte[] key =
                    (backend.prefix + ":{zlink-relocation-v1}:blob:\0")
                            .getBytes(StandardCharsets.UTF_8);
            assertArrayEquals(new byte[] {42}, await(await(store.connection.commands()).get(key)));
        }
    }

    @Test
    void roundsFractionalMillisecondRetentionUpForStoredExpiry() throws Exception {
        try (var backend = new RedisProviderContractBackend();
                var store = backend.relocationStore(backend.proxy)) {
            var stored =
                    assertInstanceOf(
                            ZLinkBlobStored.class,
                            await(
                                    store.put(
                                            new ZLinkBlobReference("chunk-a"),
                                            new byte[] {42},
                                            Duration.ofNanos(1_500_000),
                                            NEVER)));
            assertEquals(stored.storeNow().plusMillis(2), stored.expiresAt());
        }
    }

    private static byte[] maximumBlob() {
        byte[] payload = new byte[MAX_ENCODED_BLOB_BYTES];
        payload[0] = 42;
        payload[payload.length - 1] = 73;
        return payload;
    }

    private static ZLinkRedisRelocationStore open(String endpoint, String prefix) {
        return new ZLinkRedisRelocationStore(
                new ZLinkRedisRelocationOptions()
                        .setConnectionString(endpoint)
                        .setKeyPrefix(prefix)
                        .setCommandTimeout(RedisProviderContractBackend.COMMAND_TIMEOUT));
    }
}
