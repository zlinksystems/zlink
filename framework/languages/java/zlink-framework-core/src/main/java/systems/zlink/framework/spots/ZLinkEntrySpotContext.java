package systems.zlink.framework.spots;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;

import java.time.Duration;
import java.util.concurrent.CompletionStage;

public interface ZLinkEntrySpotContext {
    String spotId();

    long objectGeneration();

    RoutingId nodeRid();

    default ZLinkSpotHandlerRegistry handlers() {
        throw new UnsupportedOperationException(
                "SPOT handler registration is only available on runtime-created contexts");
    }

    ZLinkSpotOutbound outbound();

    default <T> ZLinkWorkerCall<T> runCpuWorker(ZLinkWorkerTask<T> work) {
        throw new UnsupportedOperationException(
                "worker offload is only available on runtime-created contexts");
    }

    default <T> ZLinkWorkerCall<T> runIoWorker(ZLinkIoWorkerTask<T> work) {
        throw new UnsupportedOperationException(
                "worker offload is only available on runtime-created contexts");
    }

    /**
     * Destroys an actor of this Entry Spot. The returned stage completes when the actor is recorded
     * as being destroyed, wherever the call is made; the remaining cleanup is not awaited and its
     * failure is only recorded in the diagnostics. The rules are those of {@link
     * systems.zlink.framework.actors.ZLinkActorManager#destroy}.
     */
    CompletionStage<Void> destroyActor(ZLinkActor actor);

    CompletionStage<ZLinkTimer> addTimer(
            String name, Duration period, Class<?> handlerType, ZLinkTimerOptions options);
}
