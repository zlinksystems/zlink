package systems.zlink.framework.locations.postgresql;

import systems.zlink.framework.locations.contract.LocationProviderContract;
import systems.zlink.framework.locations.contract.WriteResponseHold;
import systems.zlink.framework.locations.contract.WriteResponseProxy;

import java.time.Instant;

class PostgresqlLocationProviderContractTest extends LocationProviderContract {
    @Override
    protected Fixture openLocation(Instant clock) throws Exception {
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
        ZLinkPostgresqlLocationStore store;
        try {
            store = new ZLinkPostgresqlLocationStore(database.proxiedOptions(proxy));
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
