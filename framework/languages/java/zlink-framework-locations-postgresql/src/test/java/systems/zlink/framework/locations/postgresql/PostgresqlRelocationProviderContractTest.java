package systems.zlink.framework.locations.postgresql;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import static systems.zlink.framework.locations.contract.LocationProviderContract.NEVER;
import static systems.zlink.framework.locations.contract.LocationProviderContract.await;

import systems.zlink.framework.locationprovider.ZLinkBlobReference;
import systems.zlink.framework.locationprovider.ZLinkBlobStored;
import systems.zlink.framework.locationprovider.ZLinkRelocationStore;
import systems.zlink.framework.locations.contract.RelocationProviderContract;
import systems.zlink.framework.locations.contract.WriteResponseHold;
import systems.zlink.framework.locations.contract.WriteResponseProxy;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

class PostgresqlRelocationProviderContractTest extends RelocationProviderContract {
    @Override
    protected Fixture openRelocation(Instant clock) throws Exception {
        var database = new PostgresqlTestDatabase();
        WriteResponseProxy proxy;
        try {
            if (clock != null) database.advanceTo(clock);
            proxy = database.responseProxy();
        } catch (Exception | Error failure) {
            try (database) {
                throw failure;
            }
        }
        ZLinkPostgresqlRelocationStore store;
        try {
            store = new ZLinkPostgresqlRelocationStore(database.proxiedOptions(proxy));
        } catch (Exception | Error failure) {
            try (database;
                    proxy) {
                throw failure;
            }
        }
        return new Fixture() {
            @Override
            public ZLinkPostgresqlRelocationStore store() {
                return store;
            }

            @Override
            public void advanceTo(Instant time) throws Exception {
                database.advanceTo(time);
            }

            @Override
            public <T> AtExpiry<T> atExpiry(
                    ZLinkBlobReference reference,
                    byte[] payload,
                    Function<ExpiryOperations, CompletionStage<T>> operations)
                    throws Exception {
                var stored =
                        assertInstanceOf(
                                ZLinkBlobStored.class,
                                await(store.put(reference, payload, RETENTION, NEVER)));
                database.advanceTo(stored.expiresAt());
                var boundary =
                        new ExpiryOperations() {
                            private CompletionStage<?> last =
                                    CompletableFuture.completedFuture(null);

                            @Override
                            public <R> CompletionStage<R> submit(
                                    Function<ZLinkRelocationStore, CompletionStage<R>> operation) {
                                var result = last.thenCompose(ignored -> operation.apply(store));
                                last = result;
                                return result;
                            }
                        };
                return new AtExpiry<>(stored.expiresAt(), await(operations.apply(boundary)));
            }

            @Override
            public WriteResponseHold holdWriteResponse() {
                return proxy.holdWriteResponse();
            }

            @Override
            public void awaitTransportClosed() throws Exception {
                proxy.awaitConnectionClosed();
            }

            @Override
            public void close() throws Exception {
                try (database;
                        proxy;
                        store) {
                    // Initiate Store close before dropping the schema.
                }
            }
        };
    }
}
