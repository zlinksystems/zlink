package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitorEvent;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;

import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Single owner of a ClientServer Server channel's effective Core {@code peerWeight}, drain state,
 * fencing state, and router lifecycle boundary.
 */
final class ZLinkClientServerServerState {
    static final String UNKNOWN_ADDRESS = "unknown";

    record PeerAddressEntry(String address, long connectionId) {}

    private final String channelName;
    private final ZLinkStateLane stateLane = new ZLinkStateLane();
    private final ConcurrentHashMap<RoutingId, PeerAddressEntry> peerAddresses =
            new ConcurrentHashMap<>();
    // Written on the lane.
    private volatile ZLinkBackendRouterSocket router;
    private int configuredWeight;
    private boolean draining;
    private boolean fenced;
    private volatile boolean acceptingWork = true;
    private volatile boolean fencedView;
    // Set before the receive loop starts, so every reply finds it.
    private volatile ZLinkClientServerReplyQueue replies;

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

    void openReplies(ZLinkClientServerReplyQueue replies) {
        this.replies = replies;
    }

    /** The replies that wait for send space on this socket; null before the receive loop starts. */
    ZLinkClientServerReplyQueue replies() {
        return replies;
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

    void onMonitorEvent(ZLinkBackendSocketMonitorEvent event) {
        if (event == null || event.eventType() == null || event.routingId().isEmpty()) {
            return;
        }
        RoutingId rid = event.routingId().orElseThrow();
        switch (event.eventType()) {
            case CONNECTION_READY -> {
                String remote = event.remoteAddress();
                if (event.isReadyEdge() && remote != null && !remote.isBlank()) {
                    peerAddresses.put(rid, new PeerAddressEntry(remote, event.connectionId()));
                }
            }
            case DISCONNECTED -> {
                long disconnectedId = event.connectionId();
                peerAddresses.computeIfPresent(
                        rid,
                        (key, current) ->
                                disconnectedId != 0L && current.connectionId() != disconnectedId
                                        ? current
                                        : null);
            }
            default -> {}
        }
    }

    String senderAddress(RoutingId routingId) {
        if (routingId == null) {
            return UNKNOWN_ADDRESS;
        }
        PeerAddressEntry entry = peerAddresses.get(routingId);
        return entry == null ? UNKNOWN_ADDRESS : entry.address();
    }

    /** Read without the lane; null once the host is closing the socket. */
    ZLinkBackendRouterSocket router() {
        return router;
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
