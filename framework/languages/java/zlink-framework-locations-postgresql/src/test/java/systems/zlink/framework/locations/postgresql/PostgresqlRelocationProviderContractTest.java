package systems.zlink.framework.locations.postgresql;

import systems.zlink.framework.locations.contract.RelocationProviderContract;
import systems.zlink.framework.locations.contract.WriteResponseHold;
import systems.zlink.framework.locations.contract.WriteResponseProxy;

import java.time.Instant;

class PostgresqlRelocationProviderContractTest extends RelocationProviderContract {
    @Override
    protected Fixture openRelocation() throws Exception {
        var database = new PostgresqlTestDatabase();
        WriteResponseProxy proxy;
        try {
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
