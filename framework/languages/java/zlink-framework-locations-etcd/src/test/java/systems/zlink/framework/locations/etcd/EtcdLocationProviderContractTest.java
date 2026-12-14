package systems.zlink.framework.locations.etcd;

import systems.zlink.framework.locations.contract.LocationProviderContract;
import systems.zlink.framework.locations.contract.WriteResponseHold;

import java.time.Instant;

final class EtcdLocationProviderContractTest extends LocationProviderContract {
    @Override
    protected Fixture openLocation() throws Exception {
        var server = new EtcdTestServer();
        var store = new ZLinkEtcdLocationStore(server.options());
        return new Fixture() {
            @Override
            public ZLinkEtcdLocationStore store() {
                return store;
            }

            @Override
            public void advanceTo(Instant time) {
                server.clock(time.toEpochMilli());
            }

            @Override
            public WriteResponseHold holdWriteResponse() {
                throw new UnsupportedOperationException();
            }

            @Override
            public void close() throws Exception {
                try (server;
                        store) {}
            }
        };
    }

    // #28 spi.unknown-commit-reconstruction: the current etcd fixture cannot lose a committed
    // reply.
    @Override
    protected void unknownCommitReconstruction() {}
}
