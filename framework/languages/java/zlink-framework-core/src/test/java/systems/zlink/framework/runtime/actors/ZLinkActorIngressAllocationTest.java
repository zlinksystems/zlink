package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.actors.ZLinkActorDispatchSerialsTest.Ingress;
import systems.zlink.framework.testsupport.ChildJvm;
import systems.zlink.framework.testutil.PerCallAllocation;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Reports what the submitting thread allocates for a message to an Actor that already runs on this
 * host. The baseline puts the same message straight into the Actor queue, so the difference is the
 * way to that queue.
 */
public final class ZLinkActorIngressAllocationTest {
    private static final String ACTOR = "actor-1";
    private static final int CALLS = 1_000;
    private static final int WARMUP_CALLS = 2_000;
    private static final CompletionStage<Void> HANDLED = CompletableFuture.completedFuture(null);

    @Test
    void settledActorIngressReportsItsAllocation() throws Exception {
        ChildJvm.runInAllocationJvm(getClass());
    }

    public static void main(String[] args) throws Exception {
        var spot = ZLinkActorDispatchSerialsTest.actorTarget();
        try (var ingress = new Ingress(spot)) {
            var runtime = ingress.runtime;
            // The Spot runtime installs a resolver of this shape.
            runtime.setActorDispatchTargetResolver(
                    actorId ->
                            runtime.localActorAsync(actorId)
                                    .thenApply(actor -> ingress.snapshot(actorId)));
            Supplier<CompletionStage<Void>> handler = () -> HANDLED;
            Runnable release = () -> {};
            var turn = runtime.dispatches.prepareAsync(ACTOR, spot).toCompletableFuture().join();
            var submit = new AtomicBoolean();
            var allocated =
                    PerCallAllocation.<CompletionStage<Void>>minAlternatingWindow(
                            submit::set,
                            () ->
                                    submit.get()
                                            ? runtime.submitActorDispatch(spot, ACTOR, handler)
                                            : runtime.dispatches.enqueue(
                                                    turn, handler, release, null, null, null),
                            handled -> handled.toCompletableFuture().join(),
                            CALLS,
                            WARMUP_CALLS);
            long queued = allocated.baselineBytes();
            long submitted = allocated.measuredBytes();
            System.out.printf(
                    "actorIngress messages=%d submitBytesPerMessage=%d queueBytesPerMessage=%d"
                            + " ingressBytesPerMessage=%d%n",
                    CALLS, submitted / CALLS, queued / CALLS, (submitted - queued) / CALLS);
            assertTrue(queued > 0, "the measurement must see the Actor queue entry");
        }
    }
}
