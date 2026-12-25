package systems.zlink.samples.deliverydispatch.server.configuration;

import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationOptions;
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationStore;

import java.util.List;

public final class SampleLocationStore {
    private SampleLocationStore() {}

    public static ZLinkEtcdLocationStore create(SampleTopology topology) {
        return new ZLinkEtcdLocationStore(
                new ZLinkEtcdLocationOptions()
                        .setEndpoints(List.of(topology.locationEndpoint()))
                        .setNamespace(topology.locationNamespace()));
    }
}
