package systems.zlink.framework.runtime.spots;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.framework.locations.etcd.EtcdTestServer;
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationStore;

final class ZLinkEmptySpotEtcdCloseTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void emptySpotClosesThroughCreatedAndFoundReferences(boolean find) throws Exception {
        try (var etcd = EtcdTestServer.running();
                var store = new ZLinkEtcdLocationStore(etcd.options())) {
            ZLinkSpotCloseConformanceTest.closeEmptySpot(find, store);
        }
    }
}
