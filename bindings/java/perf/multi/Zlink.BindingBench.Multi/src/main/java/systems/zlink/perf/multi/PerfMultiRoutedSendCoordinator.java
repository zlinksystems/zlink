/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.messaging.SendSubmission;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.perf.PerfSocketPollSet;

/** Coordinates public send results on one application submit thread. */
final class PerfMultiRoutedSendCoordinator {
    private PerfMultiRoutedSendCoordinator() {
    }

    /** Bounded post-deadline send-admission drain. */
    static Duration sendDrainTimeout() {
        String raw = System.getenv("PERF_MULTI_SEND_DRAIN_TIMEOUT_MS");
        if (raw != null && !raw.isBlank()) {
            try {
                long parsed = Long.parseLong(raw.trim());
                if (parsed > 0) {
                    return Duration.ofMillis(parsed);
                }
            } catch (NumberFormatException ignored) {
                // Fall through to the policy default.
            }
        }
        return Duration.ofMillis(5000L);
    }

    static PhaseStats run(int socketCount,
                          long phaseEnd,
                          PerfSocketPollSet pollSet,
                          Submitter submitter,
                          ReplyDrainer replyDrainer,
                          LongSupplier drainDeadline,
                          String label,
                          PerfMultiPacing.Schedule schedule) {
        var submissions = new BackpressureCoordinator(socketCount, phaseEnd, submitter,
            schedule);
        ReplyDrainer checked = submissions.trackEchoes(replyDrainer, label);
        PacedReplyTurn replyTurn = schedule == null ? null
            : new PacedReplyTurn(submissions::submitRound);

        long received = 0L;
        while (System.nanoTime() < phaseEnd && !submissions.hasFailure()) {
            boolean submitted = submissions.submitRound();
            if (submissions.hasFailure()) {
                break;
            }

            int waitMillis = 0;
            if (!submitted) {
                waitMillis = schedule == null ? pollWaitMillis(phaseEnd)
                    : submissions.pacedWaitMillis();
            }
            received += pollAndDrain(pollSet, checked, waitMillis,
                false, replyTurn);
        }

        System.err.println("CLIENT_DRAIN_DETAIL,enter,pending="
            + submissions.pendingCount() + ",submitted="
            + submissions.submittedCount() + ",admitted="
            + submissions.admittedCount() + ",received=" + received
            + ",outstanding=" + (submissions.admittedCount() - received)
            + ",label=" + label);
        submissions.awaitPendingWhileReceiving(drainDeadline.getAsLong(), label, received,
            waitMillis -> pollAndDrain(pollSet, checked, waitMillis, true, null));
        submissions.throwIfFailed(label);
        return submissions.phaseStats();
    }

    static void drainFences(int socketCount, long deadline, PerfSocketPollSet pollSet,
                            Submitter submitter, ReplyDrainer replyDrainer, String label) {
        var submissions = new BackpressureCoordinator(socketCount, deadline, submitter);
        for (int index = 0; index < socketCount && !submissions.hasFailure(); index++) {
            if (System.nanoTime() >= deadline) {
                throw new IllegalStateException(label + " timed out");
            }
            submissions.submitOnce(index);
        }
        ReplyDrainer checked = submissions.trackEchoes(replyDrainer, label);
        submissions.awaitPendingWhileReceiving(deadline, label, 0L,
            waitMillis -> pollAndDrain(pollSet, checked, waitMillis, true, null));
        submissions.throwIfFailed(label);
        if (System.nanoTime() >= deadline) {
            throw new IllegalStateException(label + " timed out");
        }
    }

    record PhaseStats(long admittedCount, long lateCount) {}

    static PhaseStats runAdmissions(int socketCount,
                              long activeEnd,
                              CompletionPoller completionPoller,
                              Submitter submitter,
                              Duration terminalTimeout,
                              String label) {
        return runAdmissions(socketCount, activeEnd, completionPoller, submitter,
            terminalTimeout, label, null);
    }

    static PhaseStats runAdmissions(int socketCount,
                              long phaseEnd,
                              CompletionPoller completionPoller,
                              Submitter submitter,
                              Duration terminalTimeout,
                              String label,
                              PerfMultiPacing.Schedule schedule) {
        Objects.requireNonNull(completionPoller, "completionPoller");
        Objects.requireNonNull(terminalTimeout, "terminalTimeout");
        BackpressureCoordinator submissions = new BackpressureCoordinator(
            socketCount, phaseEnd, submitter, schedule);

        while (System.nanoTime() < phaseEnd && !submissions.hasFailure()) {
            boolean submitted = submissions.submitRound();
            if (submissions.hasFailure()) {
                break;
            }
            int waitMillis = schedule == null
                ? (submitted ? 0 : pollWaitMillis(phaseEnd))
                : PerfMultiPacing.waitMillis(System.nanoTime(),
                    Math.min(phaseEnd, schedule.dueAt(submissions.admittedCount())));
            completionPoller.poll(waitMillis);
        }

        submissions.awaitPending(terminalTimeout, label, completionPoller);
        submissions.throwIfFailed(label);
        return submissions.phaseStats();
    }

    @FunctionalInterface
    interface CompletionPoller {
        void poll(int timeoutMillis);
    }

    @FunctionalInterface
    interface Submitter {
        SendSubmission submit(int socketIndex);
    }

    /** One bounded receive turn used only by post-deadline echo drain. */
    @FunctionalInterface
    interface TeardownReceiver {
        int receive(int timeoutMillis);
    }

    private static int pollAndDrain(PerfSocketPollSet pollSet,
                                    ReplyDrainer drainer,
                                    int timeoutMillis,
                                    boolean draining,
                                    Runnable onReply) {
        int readyCount = pollSet.poll(timeoutMillis);
        int drained = 0;
        for (int readyOffset = 0; readyOffset < readyCount; readyOffset++) {
            if (!pollSet.readyHasEventAt(readyOffset, PollEventFlags.POLLIN)) {
                continue;
            }
            drained += drainer.drain(pollSet.readyIndexAt(readyOffset), draining, onReply);
        }
        return drained;
    }

    private static int pollWaitMillis(long deadline) {
        return PerfMultiPacing.pollWaitMillis(deadline, PerfMultiPacing.MAX_WAIT_MS);
    }

    @FunctionalInterface
    interface ReplyDrainer {
        /** @return the number of replies consumed from this socket. */
        int drain(int socketIndex, boolean draining, Runnable onReply);
    }

    static final class PacedReplyTurn implements Runnable {
        private final Runnable submitDue;
        private int received;

        PacedReplyTurn(Runnable submitDue) {
            this.submitDue = submitDue;
        }

        @Override
        public void run() {
            if (++received == PerfMultiPacing.MAX_BURST_PER_SENDER) {
                received = 0;
                submitDue.run();
            }
        }
    }

    /**
     * Keeps state only for submissions that actually returned BACKPRESSURED.
     * The caller thread remains the sole submitter; completion callbacks only
     * make their socket available for a later poller turn.
     */
    static final class BackpressureCoordinator {
        private static final int AVAILABLE = 0;
        private static final int BACKPRESSURED = 1;

        private final int socketCount;
        private final long activeEnd;
        private final Submitter submitter;
        private final PerfMultiPacing.Schedule schedule;
        private final AtomicIntegerArray states;
        private final long[] owed;
        private final AtomicInteger pendingCount = new AtomicInteger();
        // The drain uses all admissions because each accepted send may still owe a reply.
        private final AtomicLong admittedCount = new AtomicLong();
        private final AtomicLong postDeadlineActiveAdmissions = new AtomicLong();
        private final AtomicLong lateCount = new AtomicLong();
        private final AtomicReference<Throwable> failure =
            new AtomicReference<>();
        private int roundRobinIndex;
        private int senderBurst;
        private long submittedCount;

        BackpressureCoordinator(int socketCount, long activeEnd,
                                Submitter submitter) {
            this(socketCount, activeEnd, submitter, null);
        }

        BackpressureCoordinator(int socketCount, long activeEnd,
                                Submitter submitter,
                                PerfMultiPacing.Schedule schedule) {
            if (socketCount <= 0) {
                throw new IllegalArgumentException(
                    "socketCount must be greater than zero");
            }
            this.socketCount = socketCount;
            this.activeEnd = activeEnd;
            this.schedule = schedule;
            this.submitter = Objects.requireNonNull(submitter, "submitter");
            this.owed = new long[socketCount];
            this.states = new AtomicIntegerArray(socketCount);
        }

        boolean submitRound() {
            boolean submitted = false;
            for (int visited = 0; visited < socketCount && !hasFailure();) {
                long now = System.nanoTime();
                if (now >= activeEnd || (schedule != null && now < schedule.dueAt(admittedCount()))) {
                    break;
                }
                int index = roundRobinIndex;
                if (states.get(index) != AVAILABLE) {
                    advanceSender();
                    visited++;
                    continue;
                }
                SubmitResult result = submitOnce(index);
                if (result == null) {
                    break;
                }
                submitted |= result == SubmitResult.OK;
                if (result == SubmitResult.BACKPRESSURED
                        || ++senderBurst == PerfMultiPacing.MAX_BURST_PER_SENDER) {
                    advanceSender();
                    visited++;
                }
            }
            return submitted;
        }

        private void advanceSender() {
            roundRobinIndex = (roundRobinIndex + 1) % socketCount;
            senderBurst = 0;
        }

        private int pacedWaitMillis() {
            long now = System.nanoTime();
            long due = schedule.dueAt(admittedCount());
            return due <= now ? pollWaitMillis(activeEnd)
                : PerfMultiPacing.waitMillis(now, Math.min(activeEnd, due));
        }

        private SubmitResult submitOnce(int index) {
            SendSubmission submission;
            try {
                submission = Objects.requireNonNull(submitter.submit(index),
                    "async send submission");
            } catch (Throwable error) {
                recordFailure(error);
                return null;
            }
            submittedCount++;
            owed[index]++;
            if (!PerfMultiAsyncSendLoop.isBackpressured(submission)) {
                recordAdmission();
                return SubmitResult.OK;
            }

            states.set(index, BACKPRESSURED);
            pendingCount.incrementAndGet();
            try {
                Objects.requireNonNull(submission.admitted(),
                    "backpressured admission stage")
                    .whenComplete((ignored, error) ->
                        completeAdmission(index, error));
            } catch (Throwable error) {
                completeAdmission(index, error);
            }
            return SubmitResult.BACKPRESSURED;
        }

        private void completeAdmission(int index, Throwable error) {
            if (error != null) {
                recordFailure(error);
            } else {
                recordAdmission();
            }
            states.set(index, AVAILABLE);
            pendingCount.decrementAndGet();
        }

        private void recordAdmission() {
            long admittedAt = System.nanoTime();
            long ordinal = admittedCount.getAndIncrement();
            if (schedule != null) {
                if (PerfMultiPacing.isLate(admittedAt, schedule.dueAt(ordinal))) {
                    lateCount.incrementAndGet();
                }
            } else if (admittedAt >= activeEnd) {
                postDeadlineActiveAdmissions.incrementAndGet();
            }
        }

        PhaseStats phaseStats() {
            return new PhaseStats(admittedCount() - postDeadlineActiveAdmissions.get(),
                lateCount.get());
        }

        boolean hasFailure() {
            return failure.get() != null;
        }

        int pendingCount() {
            return pendingCount.get();
        }

        long submittedCount() {
            return submittedCount;
        }

        long admittedCount() {
            return admittedCount.get();
        }

        void awaitPending(Duration timeout, String label,
                          CompletionPoller completionPoller) {
            long deadline = System.nanoTime() + timeout.toNanos();
            while (pendingCount() > 0 && !hasFailure()) {
                int waitMillis = pollWaitMillis(deadline);
                if (waitMillis == 0) {
                    break;
                }
                completionPoller.poll(waitMillis);
            }
            if (pendingCount() > 0 && !hasFailure()) {
                throw new IllegalStateException(label + " timed out");
            }
        }

        private ReplyDrainer trackEchoes(ReplyDrainer drainer, String label) {
            return (index, draining, onReply) -> {
                int count = drainer.drain(index, draining, onReply);
                if ((owed[index] -= count) < 0) {
                    throw new IllegalStateException(label + " excess echo on socket " + index);
                }
                return count;
            };
        }

        /**
         * Awaits BACKPRESSURED admissions while continuing to consume echo
         * replies. The caller classifies paced samples by their send stamp
         * even when they arrive during this drain.
         */
        long awaitPendingWhileReceiving(long deadline, String label,
                                         long activeReceived,
                                         TeardownReceiver receiver) {
            long drainStart = System.nanoTime();
            long drained = 0L;
            try {
                while (!hasFailure()) {
                    int pending = pendingCount();
                    long outstanding = admittedCount() - activeReceived - drained;
                    if (pending == 0 && outstanding < 0L) {
                        throw new IllegalStateException(label + " excess echo");
                    }
                    if (pending == 0 && outstanding == 0L) {
                        break;
                    }
                    int waitMillis = pollWaitMillis(deadline);
                    if (waitMillis == 0) {
                        throw new IllegalStateException(label + " timed out");
                    }
                    drained += receiver.receive(waitMillis);
                }
            } finally {
                System.err.println("CLIENT_DRAIN_DETAIL,exit,pending=" + pendingCount()
                    + ",drained=" + drained
                    + ",outstanding=" + (admittedCount() - activeReceived - drained)
                    + ",elapsed_ms=" + ((System.nanoTime() - drainStart) / PerfMultiPacing.NS_PER_MS)
                    + ",label=" + label);
            }
            return drained;
        }

        void throwIfFailed(String label) {
            Throwable cause = failure.get();
            if (cause != null) {
                throw new IllegalStateException(label + " failed:"
                    + PerfMultiRoutedRelay.describe(cause), cause);
            }
        }

        private void recordFailure(Throwable error) {
            Throwable cause = PerfMultiAsyncSendLoop.completionCause(error);
            if (System.nanoTime() >= activeEnd
                && cause instanceof ZlinkSubmitException submit
                && (submit.getResult() == SubmitResult.NOT_ADMITTED
                    || submit.getResult() == SubmitResult.NOT_CONNECTED
                    || submit.getResult() == SubmitResult.TERMINATED)) {
                return;
            }
            failure.compareAndSet(null, cause);
        }
    }
}
