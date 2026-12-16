package systems.zlink.framework.locations.redis;

import static systems.zlink.framework.locations.contract.LocationProviderContract.NEVER;
import static systems.zlink.framework.locations.contract.LocationProviderContract.await;

import systems.zlink.framework.locationprovider.ZLinkBlobReference;
import systems.zlink.framework.locations.contract.RelocationProviderContract;
import systems.zlink.framework.locations.contract.WriteResponseHold;

import java.time.Instant;

class RedisRelocationProviderContractTest extends RelocationProviderContract {
    @Override
    protected Fixture openRelocation() throws Exception {
        var backend = new RedisProviderContractBackend();
        ZLinkRedisRelocationStore store;
        try {
            store = backend.relocationStore(backend.proxy);
        } catch (Exception | Error failure) {
            try (backend) {
                throw failure;
            }
        }
        return new Fixture() {
            @Override
            public ZLinkRedisRelocationStore store() {
                return store;
            }

            @Override
            public void advanceTo(Instant time) throws InterruptedException {
                backend.advanceTo(time);
            }

            @Override
            public WriteResponseHold holdWriteResponse() throws Exception {
                // Connect before holding the first Redis reply from the actual put.
                await(store.read(new ZLinkBlobReference("warmup"), NEVER));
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
}
