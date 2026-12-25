package systems.zlink.samples.shoppingmall.server.configuration;

import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationOptions;
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationStore;

import java.util.List;

public final class SampleLocationStore {
    private SampleLocationStore() {}

    public static ZLinkEtcdLocationStore create(SampleTopology topology) {
        SampleTopology.Location location = topology.location();
        return new ZLinkEtcdLocationStore(
                new ZLinkEtcdLocationOptions()
                        .setEndpoints(List.of(location.endpoint()))
                        .setNamespace(location.namespace()));
    }
}
