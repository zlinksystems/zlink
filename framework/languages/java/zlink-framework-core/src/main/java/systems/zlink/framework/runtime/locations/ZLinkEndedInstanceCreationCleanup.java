package systems.zlink.framework.runtime.locations;

import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityPage;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityScanCursor;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityScanExpired;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocationState;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Releases ended Instance Spot creation reservations before host admission starts. */
public final class ZLinkEndedInstanceCreationCleanup {
    private static final ZLinkStoreCancellation OPEN = () -> false;

    private final ZLinkLocationRepository store;
    private final Map<String, ZLinkInternalMeshNode> meshNodes;
    private final ZLinkServiceAuthorityPayloadCodec payloadCodec =
            new ZLinkServiceAuthorityPayloadCodec();

    public ZLinkEndedInstanceCreationCleanup(
            ZLinkLocationRepository store, Map<String, ZLinkInternalMeshNode> meshNodes) {
        this.store = Objects.requireNonNull(store, "store");
        this.meshNodes = Map.copyOf(meshNodes);
    }

    public CompletionStage<Void> start() {
        return scan(Optional.empty(), new LinkedHashMap<>()).thenCompose(this::release);
    }

    private CompletionStage<Map<String, String>> scan(
            Optional<ZLinkAuthorityScanCursor> cursor, Map<String, String> endedCreations) {
        return store.list(ZLinkAuthorityKeyCodec.spotPrefix(), cursor, 1000, OPEN)
                .thenCompose(
                        result -> {
                            if (result instanceof ZLinkAuthorityScanExpired) {
                                return CompletableFuture.failedFuture(
                                        new IllegalStateException("authority scan expired"));
                            }
                            ZLinkAuthorityPage page = (ZLinkAuthorityPage) result;
                            for (var entry : page.items()) {
                                if (isEndedCreation(entry.snapshot())) {
                                    endedCreations.put(
                                            entry.key(), entry.snapshot().storeVersion());
                                }
                            }
                            return page.nextCursor().isEmpty()
                                    ? CompletableFuture.completedFuture(endedCreations)
                                    : scan(page.nextCursor(), endedCreations);
                        });
    }

    private boolean isEndedCreation(ZLinkAuthoritySnapshot snapshot) {
        var allocation = snapshot.allocation();
        if (allocation.objectKind() != ZLinkPlacementObjectKind.INSTANCE_SPOT
                || allocation.state() != ZLinkPlacementAllocationState.PENDING
                || snapshot.pendingCreation().isEmpty()) {
            return false;
        }
        var authority = payloadCodec.decode(snapshot.payload()).orElse(null);
        if (authority == null
                || authority.instance().isEmpty()
                || authority.state() != ZLinkServiceAuthorityPayloadCodec.State.CREATING
                || !authority.ownerId().equals(snapshot.ownerId())
                || authority.ownerLeaseGeneration() != snapshot.ownerLeaseGeneration()
                || !authority.meshName().equals(allocation.descriptor().meshName())
                || !authority.nodeRid().equals(allocation.descriptor().rid())
                || authority.nodeGeneration() != allocation.descriptorLifecycleGeneration()) {
            return false;
        }
        var node = meshNodes.get(authority.meshName());
        return node != null
                && (!node.routingId().equals(authority.nodeRid())
                        || node.lifecycleGeneration() != authority.nodeGeneration());
    }

    private CompletionStage<Void> release(Map<String, String> endedCreations) {
        CompletionStage<Void> tail = CompletableFuture.completedFuture(null);
        for (var entry : endedCreations.entrySet()) {
            tail =
                    tail.thenCompose(
                            ignored ->
                                    store.releaseEndedReservation(
                                                    entry.getKey(), entry.getValue(), OPEN)
                                            .thenApply(released -> null));
        }
        return tail;
    }
}
