package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.locations.ZLinkLocationRole;

import java.util.List;
import java.util.concurrent.CompletionStage;

public interface ZLinkAutoConnectPeerResolver {
    CompletionStage<List<ZLinkAutoConnectPeer>> listPeers(
            ZLinkAutoConnectType type, String meshName, ZLinkLocationRole role);

    record DiscoveryScan(List<ZLinkAutoConnectPeer> rows, Runnable confirmAbsence) {}

    default CompletionStage<DiscoveryScan> scanPeers(
            ZLinkAutoConnectType type,
            String meshName,
            ZLinkLocationRole role,
            ZLinkStoreCancellation.Admission cancellation) {
        return listPeers(type, meshName, role, cancellation)
                .thenApply(rows -> new DiscoveryScan(rows, () -> {}));
    }

    default CompletionStage<List<ZLinkAutoConnectPeer>> listPeers(
            ZLinkAutoConnectType type,
            String meshName,
            ZLinkLocationRole role,
            ZLinkStoreCancellation.Admission cancellation) {
        return listPeers(type, meshName, role);
    }
}
