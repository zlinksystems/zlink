package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotOutbound;
import systems.zlink.framework.spots.ZLinkSpotRelocationReadyCall;
import systems.zlink.framework.spots.ZLinkTimer;
import systems.zlink.framework.spots.ZLinkTimerOptions;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

final class ZLinkEntrySpotTimerSurface implements ZLinkSpot<ZLinkActor> {
    private final ZLinkEntrySpotBackedContext context;

    ZLinkEntrySpotTimerSurface(DefaultEntrySpotContext entryContext) {
        this.context = new ZLinkEntrySpotBackedContext(entryContext);
    }

    ZLinkEntrySpot<?> entrySpot() {
        return context.entryContext().entrySpot();
    }

    @Override
    public ZLinkSpotContext context() {
        return context;
    }

    @Override
    public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
            String actorId, ZLinkMessage request) {
        return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.reject());
    }

    @Override
    public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletionStage<Void> onDisconnectActor(ZLinkActor actor) {
        return CompletableFuture.completedFuture(null);
    }
}

record ZLinkEntrySpotBackedContext(DefaultEntrySpotContext entryContext)
        implements ZLinkSpotContext {

    @Override
    public String spotId() {
        return entryContext.spotId();
    }

    @Override
    public long objectGeneration() {
        return entryContext.objectGeneration();
    }

    @Override
    public RoutingId nodeRid() {
        return entryContext.nodeRid();
    }

    @Override
    public ZLinkSpotOutbound outbound() {
        return entryContext.outbound();
    }

    @Override
    public ZLinkSpotRelocationReadyCall relocationReady() {
        return () -> {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    "Entry Spot does not support relocationReady().defer()");
        };
    }

    @Override
    public CompletionStage<Void> leaveActor(ZLinkActor actor) {
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletionStage<Boolean> close() {
        return CompletableFuture.completedFuture(false);
    }

    @Override
    public CompletionStage<ZLinkTimer> addTimer(
            String name, Duration period, Class<?> handlerType, ZLinkTimerOptions options) {
        return entryContext.addTimer(name, period, handlerType, options);
    }
}
