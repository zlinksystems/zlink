package systems.zlink.framework.locations.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import static systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits.MAX_STORE_TIME_MILLIS;
import static systems.zlink.framework.locations.contract.LocationProviderContract.applied;
import static systems.zlink.framework.locations.contract.LocationProviderContract.await;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locations.contract.LocationProviderContract;
import systems.zlink.framework.locations.contract.WriteResponseHold;
import systems.zlink.framework.testsupport.ZLinkTestRedis;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ExecutionException;

class RedisLocationProviderContractTest extends LocationProviderContract {
    @Override
    protected Fixture openLocation(Instant clock) throws Exception {
        var backend = new RedisProviderContractBackend(clock);
        ZLinkRedisLocationStore store;
        try {
            store = openStore(backend.proxiedEndpoint(), backend.prefix);
            try {
                if (clock != null) verifyClock(backend, store, clock);
            } catch (Exception | Error failure) {
                try (store) {
                    throw failure;
                }
            }
        } catch (Exception | Error failure) {
            try (backend) {
                throw failure;
            }
        }
        return new Fixture() {
            @Override
            public ZLinkRedisLocationStore store() {
                return store;
            }

            @Override
            public void advanceTo(Instant time) throws InterruptedException {
                backend.advanceTo(time);
            }

            @Override
            public WriteResponseHold holdWriteResponse() throws Exception {
                // Connect and load the write script before withholding the tested write reply.
                await(
                        store.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(),
                                        List.of(
                                                new ZLinkStorePut(
                                                        new ZLinkStoreKey("warmup"),
                                                        new byte[0],
                                                        null))),
                                NEVER));
                return backend.holdWriteResponse();
            }

            @Override
            public void awaitTransportClosed() throws Exception {
                backend.proxy.awaitConnectionClosed();
            }

            @Override
            public void close() throws Exception {
                try (backend;
                        store) {
                    // Close the provider before deleting all fixture keys.
                }
            }
        };
    }

    @Test
    void mixedBatchAboveRetentionLimitLeavesBothKeysUnchanged() throws Exception {
        var clock = Instant.ofEpochMilli(MAX_STORE_TIME_MILLIS - 1);
        try (var fixture = openLocation(clock)) {
            var store = fixture.store();
            var valid = new ZLinkStoreKey("valid");
            var rejected = new ZLinkStoreKey("above-limit");
            var request =
                    new ZLinkStoreWriteRequest(
                            List.of(),
                            List.of(
                                    new ZLinkStorePut(valid, new byte[] {1}, Duration.ofMillis(1)),
                                    new ZLinkStorePut(
                                            rejected, new byte[] {2}, Duration.ofMillis(2))));
            var failure =
                    assertThrows(
                            ExecutionException.class, () -> await(store.write(request, NEVER)));
            assertInstanceOf(IllegalArgumentException.class, failure.getCause());
            for (var key : List.of(valid, rejected)) {
                assertEquals(new ZLinkStoreReadMissing(clock), await(store.read(key, NEVER)));
            }
        }
    }

    private static void verifyClock(
            RedisProviderContractBackend backend, ZLinkRedisLocationStore store, Instant clock)
            throws Exception {
        var key = new ZLinkStoreKey("clock-check");
        var write =
                new ZLinkStoreWriteRequest(
                        List.of(), List.of(new ZLinkStorePut(key, new byte[0], null)));
        // Populate both unmodified scripts in Redis before the fixed-clock calls.
        try (var live = openStore(ZLinkTestRedis.endpoint(), backend.prefix)) {
            await(live.write(write, NEVER));
            await(live.read(key, NEVER));
        }
        assertEquals(
                clock,
                applied(store, write.conditions(), write.mutations()).storeNow(),
                "Fixed-clock Location write");
        var read = assertInstanceOf(ZLinkStoreReadFound.class, await(store.read(key, NEVER)));
        assertEquals(clock, read.value().storeNow(), "Fixed-clock Location read");
    }

    private static ZLinkRedisLocationStore openStore(String endpoint, String prefix) {
        return new ZLinkRedisLocationStore(
                new ZLinkRedisLocationOptions()
                        .setConnectionString(endpoint)
                        .setKeyPrefix(prefix)
                        .setCommandTimeout(RedisProviderContractBackend.COMMAND_TIMEOUT));
    }
}
