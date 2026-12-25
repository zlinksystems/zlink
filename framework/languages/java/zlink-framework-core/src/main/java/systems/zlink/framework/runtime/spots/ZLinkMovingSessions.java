package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBoundSessionSequence;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;

/**
 * The bindings that move with one relocation. The work that is queued before the binding is
 * installed and the messages that arrive after it advance the same Session sequence.
 */
class ZLinkMovingSessions {
    static final ZLinkMovingSessions NONE = new ZLinkMovingSessions(null, null, List.of());

    private final ZLinkInternalSpotNode node;
    private final ZLinkSpotRetireControl.StageRequest request;
    private final List<ZLinkSpotRetireControl.SessionRouteFence> routes;
    private final Map<String, ZLinkBoundSessionSequence> sequences = new HashMap<>();

    ZLinkMovingSessions(ZLinkInternalSpotNode node, ZLinkSpotRetireControl.StageRequest request) {
        this(node, request, request.sessionRoutes());
    }

    private ZLinkMovingSessions(
            ZLinkInternalSpotNode node,
            ZLinkSpotRetireControl.StageRequest request,
            List<ZLinkSpotRetireControl.SessionRouteFence> routes) {
        this.node = node;
        this.request = request;
        this.routes = routes;
        for (var route : routes) sequences.put(route.actorId(), new ZLinkBoundSessionSequence());
    }

    /** The moving binding that a bound message names, or {@code null}. */
    static ZLinkSpotRetireControl.SessionRouteFence find(
            List<ZLinkSpotRetireControl.SessionRouteFence> routes,
            String actorId,
            RoutingId sessionRid,
            long bindingGeneration) {
        for (var route : routes) {
            if (route.actorId().equals(actorId)
                    && route.sessionRid().equals(sessionRid)
                    && route.bindingGeneration() == bindingGeneration) return route;
        }
        return null;
    }

    ZLinkBoundSessionSequence sequence(String actorId) {
        return Objects.requireNonNull(sequences.get(actorId), "moving Session of the Actor");
    }

    /** The source accepted this work, so it always runs. Only the last sequence follows it. */
    void queueAccepted(WireRecord record) {
        var message = movingMessage(record);
        if (message != null) sequence(message.actorId()).accept(message.sourceSessionSequence());
    }

    /**
     * Returns whether this message, which waited in the temporary queue, is queued. A message with
     * a stale Session sequence ends here as it does in the ordinary dispatch.
     */
    boolean queueWaiting(
            WireRecord record,
            CompletableFuture<Boolean> confirmation,
            Consumer<Throwable> failure) {
        // The refused confirmation has already ended this message.
        if (confirmation != null && !confirmation.getNow(true)) return true;
        var message = movingMessage(record);
        if (message == null
                || sequence(message.actorId()).accept(message.sourceSessionSequence())) {
            return true;
        }
        if (confirmation == null) rejectStale(message, failure);
        // A confirmation that is refused later reports its own failure.
        else
            confirmation.thenAccept(
                    confirmed -> {
                        if (confirmed) rejectStale(message, failure);
                    });
        return false;
    }

    private void rejectStale(
            ZLinkServiceFrozenRecordCodec.DecodedActor message, Consumer<Throwable> failure) {
        node.rejectStaleSessionSequence(
                message.actorId(),
                message.sourceNodeRid(),
                message.sourceSessionRid(),
                message.packetName(),
                message.replyRouteId().orElse(null),
                message.replyRouteId().isPresent(),
                failure);
    }

    private ZLinkServiceFrozenRecordCodec.DecodedActor movingMessage(WireRecord record) {
        if (routes.isEmpty() || !ZLinkServiceFrozenRecordCodec.isActorRecord(record)) return null;
        var message = ZLinkServiceFrozenRecordCodec.decodeActor(record);
        return message.sourceSessionRid() != null
                        && find(
                                        routes,
                                        message.actorId(),
                                        message.sourceSessionRid(),
                                        message.sourceBindingGeneration())
                                != null
                ? message
                : null;
    }

    CompletionStage<Void> install(Map<String, Long> actorOwnerGenerations) {
        List<CompletableFuture<Void>> installed = new ArrayList<>();
        for (var route : routes) {
            installed.add(
                    node.installRelocatingActorBoundSession(
                                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                            new ZLinkBackendActorRef(
                                                    request.targetNodeRid(),
                                                    route.actorId(),
                                                    route.actorObjectGeneration()),
                                            request.targetNodeGeneration(),
                                            Objects.requireNonNull(
                                                    actorOwnerGenerations.get(route.actorId()),
                                                    "committed Actor owner generation"),
                                            request.targetOwnerLeaseGeneration()),
                                    new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                                            route.sessionOwnerNodeRid(),
                                            route.sessionOwnerNodeGeneration(),
                                            route.sessionOwnerId(),
                                            route.sessionOwnerLeaseGeneration(),
                                            route.sessionRid(),
                                            route.bindingGeneration()),
                                    sequence(route.actorId()))
                            .toCompletableFuture());
        }
        return CompletableFuture.allOf(installed.toArray(CompletableFuture[]::new));
    }
}
