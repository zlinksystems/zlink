package systems.zlink.framework.runtime.actors;

import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext.QueuedOwnership;

import java.util.ArrayDeque;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Keeps the messages of one Actor in arrival order while the queue of the first one is looked up.
 *
 * <p>Only the message at the head looks its queue up, so a message that waited sees where the Actor
 * is when its turn comes. A failed or cancelled lookup ends that message alone. The line becomes
 * empty only after its last message has entered the Actor queue: a message that finds the line
 * empty may therefore enter the queue directly.
 */
final class ZLinkActorArrivalLine {
    // Later messages must not run with the job, flow or turn of the thread that admitted the first.
    private static final Executor DETACHED = Thread::startVirtualThread;

    // Null while no message waits. The monitor guards the content; the head stays until it entered.
    private volatile ArrayDeque<Arrival> waiting;

    boolean isEmpty() {
        return waiting == null;
    }

    // Dispatch may return before publication, and only the head invokes the resolver.
    synchronized boolean hasFollower() {
        return waiting != null && waiting.size() > 1;
    }

    CompletionStage<Void> add(
            Supplier<CompletionStage<ZLinkActorDispatchTarget.QueuedTurn>> lookup,
            Function<ZLinkActorDispatchTarget.QueuedTurn, CompletionStage<Void>> enqueue) {
        var arrival = new Arrival(lookup, enqueue);
        boolean first;
        synchronized (this) {
            first = waiting == null;
            if (first) waiting = new ArrayDeque<>();
            waiting.addLast(arrival);
        }
        if (first && admitHead(arrival)) DETACHED.execute(this::admitWaiting);
        return arrival.result;
    }

    private void admitWaiting() {
        boolean more = true;
        while (more) {
            Arrival head;
            synchronized (this) {
                head = waiting.getFirst();
            }
            more = admitHead(head);
        }
    }

    /** Returns whether the head has left and the next message is this caller's to admit. */
    private boolean admitHead(Arrival head) {
        var found = head.lookUp();
        if (found.isDone()) return leave(head, found);
        found.whenCompleteAsync(
                (turn, failure) -> {
                    if (leave(head, found)) admitWaiting();
                },
                DETACHED);
        return false;
    }

    private boolean leave(
            Arrival head, CompletableFuture<ZLinkActorDispatchTarget.QueuedTurn> found) {
        head.enter(found);
        synchronized (this) {
            waiting.removeFirst();
            if (!waiting.isEmpty()) return true;
            waiting = null;
            return false;
        }
    }

    private static final class Arrival {
        private final Supplier<CompletionStage<ZLinkActorDispatchTarget.QueuedTurn>> lookup;
        private final Function<ZLinkActorDispatchTarget.QueuedTurn, CompletionStage<Void>> enqueue;
        private final QueuedOwnership ownership = ZLinkApplicationJobContext.transferToQueuedJob();
        private final ZLinkFlowContext.State flow = ZLinkFlowContext.current();
        private final CompletableFuture<Void> result =
                ZLinkCompletionBridge.newCancellationFuture();

        private Arrival(
                Supplier<CompletionStage<ZLinkActorDispatchTarget.QueuedTurn>> lookup,
                Function<ZLinkActorDispatchTarget.QueuedTurn, CompletionStage<Void>> enqueue) {
            this.lookup = lookup;
            this.enqueue = enqueue;
        }

        private CompletableFuture<ZLinkActorDispatchTarget.QueuedTurn> lookUp() {
            if (result.isDone()) return CompletableFuture.failedFuture(new CancellationException());
            try {
                var found = lookup.get().toCompletableFuture();
                // The caller can withdraw the message until its lookup has ended.
                ZLinkCompletionBridge.forwardCancellation(result, found);
                return found;
            } catch (RuntimeException | Error failure) {
                return CompletableFuture.failedFuture(failure);
            }
        }

        /** Never throws: whatever goes wrong belongs to this message, not to the next one. */
        private void enter(CompletableFuture<ZLinkActorDispatchTarget.QueuedTurn> found) {
            CompletionStage<Void> queued;
            try (var ignored = ZLinkApplicationJobContext.enterQueued(ownership)) {
                queued = ZLinkFlowContext.call(flow, () -> enqueue.apply(found.join()));
            } catch (RuntimeException | Error failure) {
                queued = CompletableFuture.failedFuture(failure);
            }
            queued.whenComplete(
                    (done, failure) -> {
                        if (ownership != null) ownership.close();
                        if (failure == null) result.complete(done);
                        else result.completeExceptionally(failure);
                    });
        }
    }
}
