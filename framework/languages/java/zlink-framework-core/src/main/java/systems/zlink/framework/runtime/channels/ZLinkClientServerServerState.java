package systems.zlink.framework.runtime.channels;

import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;

import java.util.Objects;

/**
 * Single owner of a ClientServer Server channel's effective Core {@code peerWeight}, drain state,
 * fencing state, and router lifecycle boundary.
 */
final class ZLinkClientServerServerState {
    private final String channelName;
    private final ZLinkStateLane stateLane = new ZLinkStateLane();
    private ZLinkBackendRouterSocket router;
    private int configuredWeight;
    private boolean draining;
    private boolean fenced;
    private volatile boolean acceptingWork = true;
    private volatile boolean fencedView;

    ZLinkClientServerServerState(
            String channelName, ZLinkBackendRouterSocket router, int initialWeight) {
        this.channelName = Objects.requireNonNull(channelName, "channelName");
        this.router = Objects.requireNonNull(router, "router");
        this.configuredWeight = initialWeight;
        this.router.setPeerWeight(effectiveWeightCore());
    }

    String channelName() {
        return channelName;
    }

    boolean isAcceptingWork() {
        return acceptingWork;
    }

    boolean isFencedView() {
        return fencedView;
    }

    int configuredWeight() {
        return stateLane.awaitResult(() -> configuredWeight);
    }

    int effectiveWeight() {
        return stateLane.awaitResult(this::effectiveWeightCore);
    }

    boolean isDraining() {
        return stateLane.awaitResult(() -> draining);
    }

    boolean isFenced() {
        return stateLane.awaitResult(() -> fenced);
    }

    void configureWeight(int weight) {
        stateLane.awaitResult(
                () -> {
                    configuredWeight = weight;
                    applyEffectiveWeightCore();
                    return null;
                });
    }

    void markDraining() {
        stateLane.awaitResult(
                () -> {
                    draining = true;
                    acceptingWork = false;
                    applyEffectiveWeightCore();
                    return null;
                });
    }

    void setFenced(boolean fenced) {
        stateLane.runAsync(
                () -> {
                    applyFencedCore(fenced);
                    return null;
                });
    }

    void setFencedSync(boolean fenced) {
        stateLane.awaitResult(
                () -> {
                    applyFencedCore(fenced);
                    return null;
                });
    }

    ZLinkBackendRouterSocket detachRouter() {
        return stateLane.awaitResult(
                () -> {
                    draining = true;
                    acceptingWork = false;
                    ZLinkBackendRouterSocket current = router;
                    router = null;
                    return current;
                });
    }

    private void applyFencedCore(boolean nextFenced) {
        fenced = nextFenced;
        fencedView = nextFenced;
        acceptingWork = !draining && !fenced;
        applyEffectiveWeightCore();
    }

    private int effectiveWeightCore() {
        return (draining || fenced) ? 0 : configuredWeight;
    }

    private void applyEffectiveWeightCore() {
        if (router != null) {
            router.setPeerWeight(effectiveWeightCore());
        }
    }
}
