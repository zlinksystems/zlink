package systems.zlink.samples.tictactoe.server.configuration;

import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationOptions;
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationStore;

import java.util.List;

public final class SampleLocationStore {
    private SampleLocationStore() {}

    public static ZLinkEtcdLocationStore create(PlaySettings settings) {
        return create(settings.locationEndpoint(), settings.locationNamespace());
    }

    public static ZLinkEtcdLocationStore create(ApiSettings settings) {
        return create(settings.locationEndpoint(), settings.locationNamespace());
    }

    private static ZLinkEtcdLocationStore create(
            String locationEndpoint, String locationNamespace) {
        return new ZLinkEtcdLocationStore(
                new ZLinkEtcdLocationOptions()
                        .setEndpoints(List.of(locationEndpoint))
                        .setNamespace(locationNamespace));
    }
}
