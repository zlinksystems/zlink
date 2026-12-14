package systems.zlink.framework.locations.redis;

import static systems.zlink.framework.locations.contract.LocationProviderContract.await;

import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locations.contract.LocationProviderContract;
import systems.zlink.framework.locations.contract.WriteResponseHold;

import java.time.Instant;
import java.util.List;

class RedisLocationProviderContractTest extends LocationProviderContract {
    @Override
    protected Fixture openLocation() throws Exception {
        var backend = new RedisProviderContractBackend();
        ZLinkRedisLocationStore store;
        try {
            store = openStore(backend.proxiedEndpoint(), backend.prefix);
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
            public void close() throws Exception {
                try (backend;
                        store) {
                    // Close the provider before deleting all fixture keys.
                }
            }
        };
    }

    private static ZLinkRedisLocationStore openStore(String endpoint, String prefix) {
        return new ZLinkRedisLocationStore(
                new ZLinkRedisLocationOptions()
                        .setConnectionString(endpoint)
                        .setKeyPrefix(prefix)
                        .setCommandTimeout(RedisProviderContractBackend.COMMAND_TIMEOUT));
    }
}
