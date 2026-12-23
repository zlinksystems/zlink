package systems.zlink.framework.locations.postgresql;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locations.contract.LocationProviderContract;
import systems.zlink.framework.locations.contract.WriteResponseHold;
import systems.zlink.framework.locations.contract.WriteResponseProxy;

import java.time.Duration;
import java.time.Instant;

class PostgresqlLocationProviderContractTest extends LocationProviderContract {
    private Duration operationTimeout = Duration.ofSeconds(5);

    // The Store reports the held response as lost when its operation timeout ends.
    @Test
    @Override
    protected void unknownCommitReconstruction() throws Exception {
        operationTimeout = Duration.ofSeconds(1);
        super.unknownCommitReconstruction();
    }

    @Override
    protected Fixture openLocation() throws Exception {
        var database = new PostgresqlTestDatabase();
        WriteResponseProxy proxy;
        try {
            proxy = database.responseProxy();
        } catch (Exception | Error failure) {
            try (database) {
                throw failure;
            }
        }
        ZLinkPostgresqlLocationStore store;
        try {
            store =
                    new ZLinkPostgresqlLocationStore(
                            database.proxiedOptions(proxy).setOperationTimeout(operationTimeout));
        } catch (Exception | Error failure) {
            try (database;
                    proxy) {
                throw failure;
            }
        }
        return new Fixture() {
            @Override
            public ZLinkPostgresqlLocationStore store() {
                return store;
            }

            @Override
            public void advanceTo(Instant time) throws Exception {
                database.advanceTo(time);
            }

            @Override
            public WriteResponseHold holdWriteResponse() {
                return proxy.holdWriteResponse();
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
