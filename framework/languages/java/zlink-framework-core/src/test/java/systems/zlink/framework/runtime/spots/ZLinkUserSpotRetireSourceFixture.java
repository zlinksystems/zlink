package systems.zlink.framework.runtime.spots;

import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotRelocationAdapter;
import systems.zlink.framework.spots.ZLinkSpotRelocationReadyCompletion;
import systems.zlink.framework.spots.ZLinkSpotRelocationReadyOutcome;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkUserSpotRetireSourceFixture {
    private ZLinkUserSpotRetireSourceFixture() {}

    public static final class LiveSpot implements ZLinkSpot<ZLinkActor> {
        static final AtomicReference<LiveSpot> last = new AtomicReference<>();
        static final List<String> events = new CopyOnWriteArrayList<>();
        private final ZLinkSpotContext context;

        public LiveSpot(ZLinkSpotContext context) {
            this.context = context;
            last.set(this);
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        final AtomicReference<RuntimeException> readyCompletionFailure = new AtomicReference<>();

        @Override
        public CompletionStage<Void> onRelocationReadyCompleted(
                ZLinkSpotRelocationReadyCompletion completion) {
            events.add(
                    completion.outcome() == ZLinkSpotRelocationReadyOutcome.CONTINUED
                            ? "continued"
                            : "relocated");
            var failure = readyCompletionFailure.getAndSet(null);
            if (failure != null) return CompletableFuture.failedFuture(failure);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class SnapshotAdapter implements ZLinkSpotRelocationAdapter<LiveSpot> {
        static final AtomicReference<LiveSpot> captured = new AtomicReference<>();

        static final AtomicReference<Runnable> captureCheck = new AtomicReference<>();

        @Override
        public CompletionStage<byte[]> capture(
                LiveSpot spot, ZLinkRelocationCancellation cancellation) {
            Runnable check = captureCheck.getAndSet(null);
            if (check != null) check.run();
            captured.set(spot);
            return CompletableFuture.completedFuture(new byte[] {7, 4, 1});
        }

        @Override
        public CompletionStage<Void> restore(
                LiveSpot spot, byte[] state, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(null);
        }
    }
}
