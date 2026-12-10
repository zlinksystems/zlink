package systems.zlink.framework.locations.redis;

import static systems.zlink.framework.locations.contract.LocationProviderContract.NEVER;
import static systems.zlink.framework.locations.contract.LocationProviderContract.await;

import systems.zlink.framework.locationprovider.ZLinkBlobReference;
import systems.zlink.framework.locationprovider.ZLinkRelocationStore;
import systems.zlink.framework.locations.contract.RelocationProviderContract;
import systems.zlink.framework.locations.contract.WriteResponseHold;

import java.time.Instant;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

class RedisRelocationProviderContractTest extends RelocationProviderContract {
    @Override
    protected Fixture openRelocation(Instant clock) throws Exception {
        var backend = new RedisProviderContractBackend(clock);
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
            public <T> AtExpiry<T> atExpiry(
                    ZLinkBlobReference reference,
                    byte[] payload,
                    Function<ExpiryOperations, CompletionStage<T>> operations)
                    throws Exception {
                var result =
                        RedisRelocationExpiry.atExpiry(
                                backend,
                                reference,
                                payload,
                                (expiryStore, redis, key) ->
                                        operations.apply(
                                                new ExpiryOperations() {
                                                    @Override
                                                    public <R> CompletionStage<R> submit(
                                                            Function<
                                                                            ZLinkRelocationStore,
                                                                            CompletionStage<R>>
                                                                    operation) {
                                                        return operation.apply(expiryStore);
                                                    }
                                                }));
                return new AtExpiry<>(result.expiresAt(), result.result());
            }

            @Override
            public WriteResponseHold holdWriteResponse() throws Exception {
                // Connect before holding the first Redis reply from the actual put.
                await(store.read(new ZLinkBlobReference("warmup"), NEVER));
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
}
