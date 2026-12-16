/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.IntConsumer;
import java.util.function.Predicate;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.SendSubmission;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.perf.PerfErrno;

/** The poller thread submits replies. Admission callbacks only release routes. */
final class PerfMultiRoutedReplyQueue<T> implements AutoCloseable {
    private final HashMap<RoutingId, ArrayDeque<T>> pending = new HashMap<>();
    private final ConcurrentLinkedQueue<RoutingId> ready = new ConcurrentLinkedQueue<>();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final Submitter<T> submitter;
    private final Consumer<T> disposer;
    private final Predicate<Throwable> ignorable;
    private RoutingId full;

    PerfMultiRoutedReplyQueue(Submitter<T> submitter, Consumer<T> disposer,
                              Predicate<Throwable> ignorable) {
        this.submitter = submitter;
        this.disposer = disposer;
        this.ignorable = ignorable;
    }

    @FunctionalInterface
    interface Submitter<T> {
        SendSubmission submit(T reply);
    }

    /** True if the envelope remains in the FIFO and cannot be reused. */
    boolean enqueue(RoutingId route, T reply) {
        var queue = pending.get(route);
        if (queue != null) {
            queue.addLast(reply);
            return true;
        }
        submit(route, reply);
        return full != null;
    }

    /** False leaves the route pending until its next admission. */
    private boolean submit(RoutingId route, T reply) {
        SendSubmission submission;
        try {
            submission = submitter.submit(reply);
        } catch (RuntimeException error) {
            if (error instanceof ZlinkSubmitException rejected
                    && rejected.getResult() == SubmitResult.BACKPRESSURED
                    && (rejected.getNativeErrno() == PerfErrno.EAGAIN
                        || rejected.getNativeErrno() == PerfErrno.EWOULDBLOCK_WIN)) {
                // No admission stage was issued. Keep exactly this attempt
                // until a pending admission frees a reservation.
                full = route;
                pending.computeIfAbsent(route, key -> new ArrayDeque<>()).addFirst(reply);
                return false;
            }
            disposer.accept(reply);
            recordFailure(error);
            return true;
        }
        if (PerfMultiAsyncSendLoop.isBackpressured(submission)) {
            pending.computeIfAbsent(route, key -> new ArrayDeque<>());
            submission.admitted().whenComplete((ignored, error) -> {
                if (error != null) {
                    recordFailure(error);
                }
                ready.add(route);
            });
            return false;
        }
        return true;
    }

    void resume() {
        if (full != null && !ready.isEmpty()) {
            RoutingId route = full;
            full = null;
            resumeRoute(route);
        }
        RoutingId route;
        while (full == null && !hasFailure() && (route = ready.poll()) != null) {
            resumeRoute(route);
        }
    }

    private void resumeRoute(RoutingId route) {
        var queue = pending.get(route);
        while (!queue.isEmpty() && !hasFailure()) {
            if (!submit(route, queue.removeFirst())) {
                return;
            }
        }
        if (queue.isEmpty()) {
            pending.remove(route);
        }
    }

    boolean reservationFull() {
        return full != null;
    }

    boolean hasFailure() {
        return failure.get() != null;
    }

    Throwable failure() {
        return failure.get();
    }

    int pendingCount() {
        return pending.values().stream().mapToInt(ArrayDeque::size).sum();
    }

    boolean sending() {
        return !pending.isEmpty();
    }

    boolean drain(Duration timeout, IntConsumer completionPoller) {
        long deadline = System.nanoTime() + timeout.toNanos();
        resume();
        while (!hasFailure() && sending()) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                break;
            }
            completionPoller.accept((int) Math.min(50, Math.max(1, remaining / 1_000_000L)));
            resume();
        }
        return !sending() && !hasFailure();
    }

    @Override
    public void close() {
        pending.values().forEach(queue -> queue.forEach(disposer));
        pending.clear();
    }

    private void recordFailure(Throwable error) {
        Throwable cause = PerfMultiAsyncSendLoop.completionCause(error);
        if (!ignorable.test(cause)) {
            failure.compareAndSet(null, cause);
        }
    }
}
