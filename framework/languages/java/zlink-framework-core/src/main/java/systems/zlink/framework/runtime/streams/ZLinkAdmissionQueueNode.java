package systems.zlink.framework.runtime.streams;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.AdmitPermit;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.AdmitPermitReply;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.Connection;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.ConnectionRef;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.Delivery;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.Enqueue;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.EnqueueReply;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.NodeReport;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.NodeReportReply;
import systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueMessages.ReleasePermit;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.IntSupplier;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * The STREAM node side of the login admission queue (Authentication Admission §3.4-§3.5.3): ticket
 * check before the authentication handler, the AdmitPermit/ReleasePermit calls of the global limit
 * and the NodeReport the queue Spot budgets from. The report cadence belongs to the STREAM
 * runtime's existing timer owner; it also schedules the earliest enqueue deadline.
 */
final class ZLinkAdmissionQueueNode {
    static final String QUEUE_REQUIRED_METADATA = "$zlink.admission.queueRequired";
    private static final int MAX_ENQUEUES = 16;
    private static final Base64.Encoder ENCODER = Base64.getUrlEncoder().withoutPadding();

    /** The Spot calls of §3.5.3; the runtime binds them to the queue Instance Spot. */
    interface SpotLink {
        CompletionStage<NodeReportReply> report(NodeReport report);

        CompletionStage<EnqueueReply> enqueue(Enqueue enqueue, Duration timeout);

        CompletionStage<AdmitPermitReply> admitPermit(AdmitPermit request);

        void releasePermit(ReleasePermit release);
    }

    /** Node owner lease recorded with each permit (§3.5.3). */
    record OwnerLease(String ownerId, long leaseGeneration) {}

    record Identity(byte[] nodeRid, long nodeLifecycleGeneration) {}

    /** AdmitPermit outcome; {@link Granted#permitId()} is 0 when no global limit is set. */
    sealed interface PermitOutcome permits Granted, Denied, Unavailable {}

    record Granted(long permitId) implements PermitOutcome {}

    record Denied() implements PermitOutcome {}

    record Unavailable(Throwable cause) implements PermitOutcome {}

    private final ZLinkAdmissionTickets tickets;
    private final Integer globalLimit;
    private final Identity identity;
    private final String nodeRid;
    private final Supplier<OwnerLease> owner;
    private final IntSupplier stageOneLimit;
    private final IntSupplier stageOneInFlight;
    private final Consumer<Delivery> pushSink;
    private final SpotLink link;
    private final LongSupplier wallClockMs;

    private final Object lock = new Object();
    private volatile Long reportedEpoch;
    private long nextRequestSeq = 1;
    private final TreeSet<Long> pendingRequests = new TreeSet<>();
    private final Set<Long> heldPermits = new LinkedHashSet<>();
    private final Set<ConnectionRef> used = new LinkedHashSet<>();
    private final Set<ConnectionRef> ended = new LinkedHashSet<>();
    private boolean reporting;

    interface Scheduler {
        /** Schedule a callback and return its cancellation action. */
        Runnable schedule(Runnable callback, long delayNanos);
    }

    // One FIFO position per session, including while its Spot request is outstanding.
    private static final class Submission {
        final ConnectionRef session;
        final BooleanSupplier disconnected;
        final TreeSet<Caller> callers = new TreeSet<>(CALLER_ORDER);

        Submission(ConnectionRef session, BooleanSupplier disconnected) {
            this.session = session;
            this.disconnected = disconnected;
        }
    }

    private record Caller(
            Submission submission,
            long deadline,
            long sequence,
            CompletableFuture<EnqueueReply> result) {}

    private static final Comparator<Caller> CALLER_ORDER =
            Comparator.comparingLong(Caller::deadline).thenComparingLong(Caller::sequence);

    private final long timeoutNanos;
    private final LongSupplier nanoTime;
    private final Scheduler scheduler;
    private final Object enqueueLock = new Object();
    private final Map<ConnectionRef, Submission> bySession = new HashMap<>();
    private final TreeSet<Caller> deadlines = new TreeSet<>(CALLER_ORDER);
    private final Set<Submission> waiting = new LinkedHashSet<>();
    private final Set<Submission> inFlight = new LinkedHashSet<>();
    private Caller watched;
    private Runnable cancelTimer;
    private volatile Submission submitting;
    private volatile boolean closed;
    private long nextCallerSequence;

    ZLinkAdmissionQueueNode(
            ZLinkAdmissionTickets tickets,
            Integer globalLimit,
            Identity identity,
            Supplier<OwnerLease> owner,
            IntSupplier stageOneLimit,
            IntSupplier stageOneInFlight,
            Consumer<Delivery> pushSink,
            SpotLink link,
            LongSupplier wallClockMs,
            Duration timeout,
            LongSupplier nanoTime,
            Scheduler scheduler) {
        this.tickets = tickets;
        this.globalLimit = globalLimit;
        this.identity = identity;
        this.nodeRid = ENCODER.encodeToString(identity.nodeRid());
        this.owner = owner;
        this.stageOneLimit = stageOneLimit;
        this.stageOneInFlight = stageOneInFlight;
        this.pushSink = pushSink;
        this.link = link;
        this.wallClockMs = wallClockMs;
        this.timeoutNanos = timeout.toNanos();
        this.nanoTime = nanoTime;
        this.scheduler = scheduler;
    }

    int indexedSessionCount() {
        synchronized (enqueueLock) {
            return bySession.size();
        }
    }

    int waitingCount() {
        synchronized (enqueueLock) {
            return waiting.size();
        }
    }

    int deadlineCount() {
        synchronized (enqueueLock) {
            return deadlines.size();
        }
    }

    int inFlightCount() {
        synchronized (enqueueLock) {
            return inFlight.size();
        }
    }

    boolean hasGlobalLimit() {
        return globalLimit != null;
    }

    Long reportedEpoch() {
        return reportedEpoch;
    }

    /**
     * Ticket check that runs once, before the stage-one decision and the handler (§3.5.2). A node
     * that has no report Response yet accepts no ticket (§3.5.1).
     */
    boolean ticketAccepted(String streamName, byte[] sessionRid, String ticket) {
        Long epoch = reportedEpoch;
        if (epoch == null || ticket == null) {
            return false;
        }
        return tickets.verifies(
                ticket,
                new ZLinkAdmissionTickets.TicketConnection(
                        identity.nodeRid(),
                        identity.nodeLifecycleGeneration(),
                        streamName,
                        sessionRid),
                epoch,
                wallClockMs.getAsLong());
    }

    /**
     * One AdmitPermit per authentication before the handler (§3.5.3). Waits for the Framework Spot
     * request default timeout through {@link SpotLink}; no extra timer here.
     */
    CompletionStage<PermitOutcome> acquirePermit(String streamName, byte[] sessionRid) {
        if (globalLimit == null) {
            return CompletableFuture.completedFuture(new Granted(0));
        }
        Long epoch = reportedEpoch;
        if (epoch == null) {
            return CompletableFuture.completedFuture(new Denied());
        }
        long requestSeq;
        OwnerLease lease;
        try {
            lease = owner.get();
        } catch (RuntimeException failure) {
            return CompletableFuture.completedFuture(new Unavailable(failure));
        }
        synchronized (lock) {
            requestSeq = nextRequestSeq++;
            pendingRequests.add(requestSeq);
        }
        CompletionStage<AdmitPermitReply> call;
        try {
            call =
                    link.admitPermit(
                            new AdmitPermit(
                                    nodeRid,
                                    identity.nodeLifecycleGeneration(),
                                    lease.ownerId(),
                                    lease.leaseGeneration(),
                                    streamName,
                                    ENCODER.encodeToString(sessionRid),
                                    epoch,
                                    requestSeq));
        } catch (RuntimeException failure) {
            call = CompletableFuture.failedFuture(failure);
        }
        return call.handle(
                (reply, failure) -> {
                    synchronized (lock) {
                        pendingRequests.remove(requestSeq);
                        if (failure == null && reply != null && reply.granted()) {
                            heldPermits.add(reply.permitId());
                        }
                    }
                    if (failure != null || reply == null) {
                        return new Unavailable(failure);
                    }
                    return reply.granted()
                            ? new Granted(reply.permitId())
                            : (PermitOutcome) new Denied();
                });
    }

    /** The handler ended (success, failure or cancellation): give the permit back (§3.5.3). */
    void releasePermit(long permitId) {
        if (permitId == 0) {
            return;
        }
        synchronized (lock) {
            heldPermits.remove(permitId);
        }
        link.releasePermit(
                new ReleasePermit(nodeRid, identity.nodeLifecycleGeneration(), permitId));
    }

    /** A handler ran with a ticket: the next report names the connection as used (§3.5.3). */
    void ticketUsed(String streamName, byte[] sessionRid) {
        synchronized (lock) {
            used.add(new ConnectionRef(streamName, ENCODER.encodeToString(sessionRid)));
        }
    }

    /** A connection ended: the next report names it so the Spot drops its waiter (§3.5.3). */
    void sessionEnded(String streamName, byte[] sessionRid) {
        ConnectionRef session = new ConnectionRef(streamName, ENCODER.encodeToString(sessionRid));
        List<Caller> cancelled;
        synchronized (enqueueLock) {
            cancelled = detach(bySession.get(session));
        }
        synchronized (lock) {
            ended.add(session);
        }
        cancel(cancelled);
    }

    CompletionStage<EnqueueReply> enqueue(
            String streamName, byte[] sessionRid, BooleanSupplier disconnected) {
        long arrival = nanoTime.getAsLong();
        var session = new ConnectionRef(streamName, ENCODER.encodeToString(sessionRid));
        var result = new CompletableFuture<EnqueueReply>();
        synchronized (enqueueLock) {
            if (closed || disconnected.getAsBoolean()) {
                result.cancel(false);
                return result;
            }
            var submission = bySession.get(session);
            if (submission == null) {
                submission = new Submission(session, disconnected);
                bySession.put(session, submission);
                waiting.add(submission);
            }
            var caller =
                    new Caller(submission, arrival + timeoutNanos, ++nextCallerSequence, result);
            submission.callers.add(caller);
            deadlines.add(caller);
            watchFirst();
            result.whenComplete(
                    (reply, failure) -> {
                        if (result.isCancelled()) {
                            synchronized (enqueueLock) {
                                remove(caller);
                                watchFirst();
                            }
                        }
                    });
        }
        submitWaiting();
        return result;
    }

    private void remove(Caller caller) {
        if (deadlines.remove(caller)) {
            var submission = caller.submission();
            submission.callers.remove(caller);
            if (submission.callers.isEmpty()) {
                waiting.remove(submission);
                bySession.remove(submission.session, submission);
            }
        }
    }

    private List<Caller> detach(Submission submission) {
        if (submission == null) {
            return List.of();
        }
        var callers = new ArrayList<>(submission.callers);
        callers.forEach(this::remove);
        watchFirst();
        return callers;
    }

    private void watchFirst() {
        var first = deadlines.isEmpty() ? null : deadlines.iterator().next();
        if (first == watched) {
            return;
        }
        if (cancelTimer != null) {
            cancelTimer.run();
            cancelTimer = null;
        }
        watched = first;
        if (first != null) {
            long delay = Math.max(0, first.deadline() - nanoTime.getAsLong());
            cancelTimer = scheduler.schedule(() -> expire(first), delay);
        }
    }

    private void expire(Caller first) {
        List<Caller> expired = new ArrayList<>();
        synchronized (enqueueLock) {
            if (first != watched) {
                return;
            }
            watched = null;
            cancelTimer = null;
            long now = nanoTime.getAsLong();
            while (!deadlines.isEmpty()) {
                var caller = deadlines.iterator().next();
                if (caller.deadline() - now > 0) {
                    break;
                }
                remove(caller);
                expired.add(caller);
            }
            watchFirst();
        }
        expired.forEach(ZLinkAdmissionQueueNode::timeout);
    }

    private static void timeout(Caller caller) {
        caller.result()
                .completeExceptionally(
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                                "Admission enqueue deadline expired.",
                                new TimeoutException("Admission enqueue deadline expired.")));
    }

    private static void cancel(List<Caller> callers) {
        callers.forEach(caller -> caller.result().cancel(false));
    }

    // One caller submits in FIFO order. Inline completions leave the loop to that caller.
    private void submitWaiting() {
        while (true) {
            Submission submission;
            synchronized (enqueueLock) {
                if (submitting != null || waiting.isEmpty() || inFlight.size() >= MAX_ENQUEUES) {
                    return;
                }
                submission = waiting.iterator().next();
                submitting = submission;
            }

            boolean disconnected = submission.disconnected.getAsBoolean();
            long remaining;
            List<Caller> cancelled = null;
            List<Caller> expired = null;
            synchronized (enqueueLock) {
                if (closed || !waiting.contains(submission)) {
                    submitting = null;
                    continue;
                }
                remaining = submission.callers.last().deadline() - nanoTime.getAsLong();
                if (disconnected) {
                    cancelled = detach(submission);
                    submitting = null;
                } else if (remaining <= 0) {
                    expired = new ArrayList<>(submission.callers);
                    expired.forEach(this::remove);
                    watchFirst();
                    submitting = null;
                } else {
                    waiting.remove(submission);
                    inFlight.add(submission);
                }
            }
            if (cancelled != null) {
                cancel(cancelled);
                continue;
            }
            if (remaining <= 0) {
                expired.forEach(ZLinkAdmissionQueueNode::timeout);
                continue;
            }
            boolean disconnectedBeforeSubmit = submission.disconnected.getAsBoolean();
            synchronized (enqueueLock) {
                if (closed || !inFlight.contains(submission) || submission.callers.isEmpty()) {
                    inFlight.remove(submission);
                    submitting = null;
                    continue;
                }
                if (disconnectedBeforeSubmit) {
                    cancelled = detach(submission);
                    inFlight.remove(submission);
                    submitting = null;
                } else {
                    remaining = submission.callers.last().deadline() - nanoTime.getAsLong();
                    if (remaining <= 0) {
                        expired = new ArrayList<>(submission.callers);
                        expired.forEach(this::remove);
                        inFlight.remove(submission);
                        watchFirst();
                        submitting = null;
                    }
                }
            }
            if (cancelled != null) {
                cancel(cancelled);
                continue;
            }
            if (remaining <= 0) {
                if (expired != null) {
                    expired.forEach(ZLinkAdmissionQueueNode::timeout);
                }
                continue;
            }
            CompletionStage<EnqueueReply> call;
            try {
                call =
                        link.enqueue(
                                new Enqueue(connection(submission.session)),
                                Duration.ofNanos(remaining));
            } catch (RuntimeException failure) {
                call = CompletableFuture.failedFuture(failure);
            }
            call.whenComplete((reply, failure) -> finish(submission, reply, failure));
            submitting = null;
        }
    }

    private void finish(Submission submission, EnqueueReply reply, Throwable failure) {
        List<Caller> callers;
        List<Caller> expired = new ArrayList<>();
        long now;
        boolean retry;
        synchronized (enqueueLock) {
            now = nanoTime.getAsLong();
            inFlight.remove(submission);
            while (!submission.callers.isEmpty()
                    && submission.callers.first().deadline() - now <= 0) {
                var caller = submission.callers.first();
                remove(caller);
                expired.add(caller);
            }
            retry = isDeadlineExceeded(failure) && !closed && !submission.callers.isEmpty();
            if (retry) {
                addFirst(waiting, submission);
                callers = List.of();
            } else {
                callers = detach(submission);
            }
        }
        expired.forEach(ZLinkAdmissionQueueNode::timeout);
        if (retry) {
            submitWaiting();
            return;
        }
        for (var caller : callers) {
            if (caller.deadline() - now <= 0) {
                timeout(caller);
            } else if (failure != null) {
                caller.result().completeExceptionally(failure);
            } else {
                caller.result().complete(reply);
            }
        }
        submitWaiting();
    }

    private static void addFirst(Set<Submission> submissions, Submission submission) {
        var ordered = new LinkedHashSet<Submission>();
        ordered.add(submission);
        ordered.addAll(submissions);
        submissions.clear();
        submissions.addAll(ordered);
    }

    private static boolean isDeadlineExceeded(Throwable failure) {
        while (failure instanceof CompletionException || failure instanceof ExecutionException) {
            failure = failure.getCause();
        }
        return failure instanceof ZLinkFrameworkException frameworkFailure
                && frameworkFailure.kind() == ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED;
    }

    private Connection connection(ConnectionRef session) {
        return new Connection(
                nodeRid,
                identity.nodeLifecycleGeneration(),
                session.streamName(),
                session.sessionRid());
    }

    void close() {
        List<Caller> cancelled;
        synchronized (enqueueLock) {
            closed = true;
            cancelled = new ArrayList<>(deadlines);
            bySession.values().forEach(submission -> submission.callers.clear());
            deadlines.clear();
            watchFirst();
            waiting.clear();
            bySession.clear();
            inFlight.clear();
        }
        cancel(cancelled);
    }

    /** The NodeReport for the current state, without sending it. */
    NodeReport buildReport() {
        synchronized (lock) {
            // A disconnect during a synchronous submission belongs to the next report.
            var current = submitting;
            var sessions =
                    current == null
                            ? List.copyOf(ended)
                            : ended.stream().filter(ref -> !ref.equals(current.session)).toList();
            return new NodeReport(
                    nodeRid,
                    identity.nodeLifecycleGeneration(),
                    stageOneLimit.getAsInt(),
                    stageOneInFlight.getAsInt(),
                    List.copyOf(used),
                    sessions,
                    List.copyOf(heldPermits),
                    pendingRequests.isEmpty() ? nextRequestSeq - 1 : pendingRequests.first() - 1);
        }
    }

    /** Sends one report; a report still waiting for its Response suppresses the next one. */
    CompletionStage<Void> reportOnce() {
        NodeReport report;
        synchronized (lock) {
            if (reporting) {
                return CompletableFuture.completedFuture(null);
            }
            reporting = true;
        }
        try {
            report = buildReport();
        } catch (RuntimeException failure) {
            synchronized (lock) {
                reporting = false;
            }
            return CompletableFuture.failedFuture(failure);
        }
        CompletionStage<NodeReportReply> call;
        try {
            call = link.report(report);
        } catch (RuntimeException failure) {
            call = CompletableFuture.failedFuture(failure);
        }
        return call.handle(
                (reply, failure) -> {
                    synchronized (lock) {
                        reporting = false;
                        if (failure == null && reply != null) {
                            used.removeAll(report.usedTickets());
                            ended.removeAll(report.endedSessions());
                            Long previous = reportedEpoch;
                            if (previous != null && !previous.equals(reply.epoch())) {
                                // A new queue incarnation counts none of the old permits (§3.5.3).
                                heldPermits.clear();
                            }
                            reportedEpoch = reply.epoch();
                        }
                    }
                    if (failure == null && reply != null) {
                        List<Delivery> pushes = new ArrayList<>(reply.deliveries());
                        pushes.forEach(pushSink);
                    }
                    return null;
                });
    }
}
