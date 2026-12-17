/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.IntConsumer;
import java.util.function.Predicate;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.SendSubmission;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.perf.PerfErrno;

/** The poller owns the single reply for which Core issued no reservation. */
final class PerfMultiRoutedReplyQueue<T> implements AutoCloseable {
    private final AtomicInteger completed = new AtomicInteger();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final Submitter<T> submitter;
    private final Consumer<T> disposer;
    private final Predicate<Throwable> ignorable;
    private int inFlight;
    private T unreserved;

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

    /** True if the relay still owns the envelope and cannot reuse it. */
    boolean submit(T reply) {
        SendSubmission submission;
        try {
            submission = submitter.submit(reply);
        } catch (RuntimeException error) {
            if (error instanceof ZlinkSubmitException rejected
                    && rejected.getResult() == SubmitResult.BACKPRESSURED
                    && (rejected.getNativeErrno() == PerfErrno.EAGAIN
                        || rejected.getNativeErrno() == PerfErrno.EWOULDBLOCK_WIN)) {
                unreserved = reply;
                return true;
            }
            disposer.accept(reply);
            recordFailure(error);
            return false;
        }
        if (PerfMultiAsyncSendLoop.isBackpressured(submission)) {
            inFlight++;
            submission.admitted().whenComplete((ignored, error) -> {
                if (error != null) {
                    recordFailure(error);
                }
                completed.incrementAndGet();
            });
        }
        return false;
    }

    void resume() {
        int settled = completed.getAndSet(0);
        inFlight -= settled;
        if (settled != 0 && unreserved != null && !hasFailure()) {
            T reply = unreserved;
            unreserved = null;
            submit(reply);
        }
    }

    boolean reservationFull() {
        return unreserved != null;
    }

    boolean hasFailure() {
        return failure.get() != null;
    }

    Throwable failure() {
        return failure.get();
    }

    int pendingCount() {
        return inFlight + (reservationFull() ? 1 : 0);
    }

    boolean sending() {
        return pendingCount() != 0;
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
        if (unreserved != null) {
            disposer.accept(unreserved);
            unreserved = null;
        }
    }

    private void recordFailure(Throwable error) {
        Throwable cause = PerfMultiAsyncSendLoop.completionCause(error);
        if (!ignorable.test(cause)) {
            failure.compareAndSet(null, cause);
        }
    }
}
