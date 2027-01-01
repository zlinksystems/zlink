package systems.zlink.framework.runtime.locations;

import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectPeer;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

interface ZLinkAutoConnectExecutor {
    boolean connect(ZLinkAutoConnectPlanner.Target target);

    boolean disconnect(ZLinkAutoConnectPlanner.Target target);

    default boolean admitted(ZLinkAutoConnectPlanner.Target target) {
        return false;
    }

    default void retireDeferredTarget(ZLinkAutoConnectPlanner.Target target) {}

    /**
     * Cleans up peer tracking during host shutdown. Backends that close their socket immediately
     * afterward can skip per-peer disconnect.
     */
    default boolean disconnectOnShutdown(ZLinkAutoConnectPlanner.Target target) {
        return disconnect(target);
    }

    default CompletionStage<Void> refreshSessionFences(
            java.util.List<ZLinkAutoConnectPeer> descriptors) {
        return CompletableFuture.completedFuture(null);
    }

    default boolean isManual(ZLinkAutoConnectPlanner.Target target) {
        return false;
    }

    default boolean replace(
            ZLinkAutoConnectPlanner.Target current, ZLinkAutoConnectPlanner.Target replacement) {
        return disconnect(current) && connect(replacement);
    }

    default void markNotRequired(ZLinkAutoConnectPlanner.Target target) {}

    default void clearNotRequired(ZLinkAutoConnectPlanner.Target target) {}

    default CompletionStage<Void> observeAdmissionExpectation(
            ZLinkAutoConnectPlanner.Target target) {
        return CompletableFuture.completedFuture(null);
    }

    default CompletionStage<Void> forgetAdmissionExpectation(
            ZLinkAutoConnectPlanner.Target target) {
        return CompletableFuture.completedFuture(null);
    }

    default void updateLiveDiscoveryPeers(
            java.util.Set<systems.zlink.contracts.core.RoutingId> liveNodeRids) {}

    ZLinkAutoConnectExecutor NONE =
            new ZLinkAutoConnectExecutor() {
                @Override
                public boolean connect(ZLinkAutoConnectPlanner.Target target) {
                    return true;
                }

                @Override
                public boolean disconnect(ZLinkAutoConnectPlanner.Target target) {
                    return true;
                }
            };
}
