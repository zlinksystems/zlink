package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.messaging.Received;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitorEvent;
import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkReceiveBatchBudget;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

final class ZLinkChannelReceiveLoops implements AutoCloseable {
    private static final Logger LOGGER = Logger.getLogger(ZLinkChannelReceiveLoops.class.getName());
    private static final Duration RECEIVE_POLL_TIMEOUT = Duration.ofMillis(250);
    private static final long[] LOOP_FAILURE_BACKOFF_MILLIS = {10L, 20L, 50L, 100L};
    private static final long REPLY_RETRY_MILLIS =
            ZLinkClientServerReplyQueue.RETRY_INTERVAL.toMillis();
    private static final long NO_RECORD = -1L;
    private final ZLinkApplicationJobQueue applicationJobQueue;
    private final Object backoffMonitor = new Object();
    private volatile boolean closed;
    private final ConcurrentLinkedQueue<ReceiveLoop> receiveLoops = new ConcurrentLinkedQueue<>();
    private final ExecutorService executor =
            Executors.newCachedThreadPool(
                    task -> {
                        Thread thread =
                                new Thread(
                                        ZLinkBlockingCalls.infrastructureTask(task),
                                        "zlink-java-channel-runtime");
                        thread.setDaemon(true);
                        return thread;
                    });

    ZLinkChannelReceiveLoops(ZLinkApplicationJobQueue applicationJobQueue) {
        this.applicationJobQueue =
                java.util.Objects.requireNonNull(applicationJobQueue, "applicationJobQueue");
    }

    interface RequestHandler {
        /**
         * Handles one received record with its reserved permit. Returns {@code true} when ownership
         * of both {@code received} and {@code permit} transferred to a queued record.
         */
        boolean handle(Received received, ZLinkApplicationJobQueue.Permit permit);

        /** Flushes any records staged during the current receive batch. */
        default void flushBatch() {}
    }

    void startRequest(
            ZLinkBackendRouterSocket router,
            RequestHandler dispatch,
            Consumer<Throwable> reportFailure) {
        startRequest(router, null, null, dispatch, reportFailure);
    }

    void startRequest(
            ZLinkBackendRouterSocket router,
            Consumer<ZLinkBackendSocketMonitorEvent> onMonitorEvent,
            RequestHandler dispatch,
            Consumer<Throwable> reportFailure) {
        startRequest(router, null, onMonitorEvent, dispatch, reportFailure);
    }

    /** {@code replies} are the replies of this socket that wait for send space, or null. */
    void startRequest(
            ZLinkBackendRouterSocket router,
            ZLinkClientServerReplyQueue replies,
            Consumer<ZLinkBackendSocketMonitorEvent> onMonitorEvent,
            RequestHandler dispatch,
            Consumer<Throwable> reportFailure) {
        ReceiveLoop loop =
                new ReceiveLoop(reportFailure) {
                    private Received spare = new Received();

                    private void drainMonitor() {
                        if (onMonitorEvent == null) {
                            return;
                        }
                        ZLinkBackendSocketMonitorEvent event;
                        while ((event = router.recvMonitorDontWait()) != null) {
                            try {
                                onMonitorEvent.accept(event);
                            } catch (RuntimeException failure) {
                                reportFailureSafely(failure);
                            }
                        }
                    }

                    @Override
                    boolean waitForReadable() {
                        boolean ready =
                                router.waitForReadable(
                                        replies == null
                                                ? RECEIVE_POLL_TIMEOUT
                                                : replies.pollTimeout(RECEIVE_POLL_TIMEOUT));
                        if (router.monitorReady()) {
                            drainMonitor();
                        }
                        retryReplies();
                        if (replies != null) {
                            replies.refreshArrival();
                        }
                        return ready;
                    }

                    @Override
                    void batchBoundary() {
                        dispatch.flushBatch();
                    }

                    @Override
                    boolean repliesWait() {
                        return replies != null && replies.hasWaiting();
                    }

                    @Override
                    void retryReplies() {
                        if (replies != null) {
                            replies.retry(router.sendReady());
                        }
                    }

                    @Override
                    void setReadableEnabled(boolean enabled) {
                        router.setReadableEnabled(enabled);
                    }

                    @Override
                    void endPoll() {
                        router.wakeReceiveOwner();
                    }

                    @Override
                    void flushPending() {
                        dispatch.flushBatch();
                    }

                    @Override
                    boolean usesDirectPermit() {
                        return true;
                    }

                    @Override
                    long receiveOne(ZLinkApplicationJobQueue.Permit permit) {
                        assertReceiveOwner();
                        if (!router.recv(spare, ZLinkBackendRecvMode.DONT_WAIT)) {
                            permit.abandonReservation();
                            return NO_RECORD;
                        }
                        Received current = spare;
                        long bytes =
                                current.isSinglePart()
                                        ? current.singlePartOrThrow().size()
                                        : ZLinkReceiveBatchBudget.bytesOf(current.parts());
                        permit.setPayloadBytes(bytes);
                        boolean transferred = false;
                        try {
                            transferred = dispatch.handle(current, permit);
                            if (transferred) {
                                spare = new Received();
                            }
                            return bytes;
                        } finally {
                            if (!transferred) {
                                current.close();
                                permit.abandonReservation();
                            }
                        }
                    }

                    @Override
                    long receiveOne() {
                        throw new AssertionError("direct permit loop uses receiveOne(Permit)");
                    }

                    @Override
                    void onTurnClosed() {
                        spare.close();
                    }
                };
        if (replies != null) {
            replies.onFirstWaiting(loop::replyBeganToWait);
        }
        start(loop);
    }

    void startRoute(
            ZLinkBackendRouterSocket router,
            Object socketLock,
            Runnable drainBridge,
            Consumer<ZLinkBackendReceived> dispatch,
            Consumer<Throwable> reportFailure) {
        start(
                new ReceiveLoop(reportFailure) {
                    private Received spare = new Received();

                    @Override
                    boolean waitForReadable() {
                        return router.waitForReadable(RECEIVE_POLL_TIMEOUT);
                    }

                    @Override
                    void batchBoundary() {
                        drainBridge.run();
                    }

                    @Override
                    long receiveOne() {
                        ZLinkBackendReceived received;
                        synchronized (socketLock) {
                            assertReceiveOwner();
                            if (!router.recv(spare, ZLinkBackendRecvMode.DONT_WAIT)) {
                                return NO_RECORD;
                            }
                            Received current = spare;
                            spare = new Received();
                            received = ZLinkBackendReceived.fromReceived(current);
                        }
                        long bytes =
                                ZLinkReceiveBatchBudget.bytesOf(
                                        received.parts(),
                                        received.applicationMetadataSize(),
                                        received.acceptedJournalRecordSize());
                        ZLinkApplicationJobContext.current()
                                .ifPresent(permit -> permit.setPayloadBytes(bytes));
                        dispatch.accept(received);
                        return bytes;
                    }

                    @Override
                    void onTurnClosed() {
                        spare.close();
                    }
                });
    }

    @Override
    public void close() {
        closed = true;
        synchronized (backoffMonitor) {
            backoffMonitor.notifyAll();
        }
        receiveLoops.forEach(
                loop -> ZLinkApplicationJobQueue.cancelPendingAcquire(loop.pendingAcquire));
        executor.shutdownNow();
    }

    void awaitTermination() {
        boolean interrupted = false;
        while (!executor.isTerminated()) {
            try {
                executor.awaitTermination(
                        Long.MAX_VALUE, java.util.concurrent.TimeUnit.NANOSECONDS);
            } catch (InterruptedException interruption) {
                interrupted = true;
                executor.shutdownNow();
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void start(ReceiveLoop loop) {
        receiveLoops.add(loop);
        loop.execute(loop);
    }

    /**
     * One socket's receive owner. It runs as a sequence of turns on {@link #executor}; exactly one
     * turn runs at a time. A turn ends when no permit is free: the Application Job Queue grant
     * starts the next turn with that permit, so no thread waits for capacity.
     *
     * <p>Replies that wait for send space still need the owner while it has no permit, because they
     * can be what holds the job memory at its limit. They get a turn of their own that receives
     * nothing and ends when the permit arrives.
     */
    private abstract class ReceiveLoop implements Runnable, Executor {
        private final Consumer<Throwable> reportFailure;
        private final AtomicReference<CompletableFuture<ZLinkApplicationJobQueue.Permit>>
                pendingAcquire = new AtomicReference<>();
        // Turns that follow the running one. Guarded by itself, with turnRunning.
        private final ArrayDeque<Runnable> nextTurns = new ArrayDeque<>();
        private boolean turnRunning;
        // The last receive turn ended without a permit. Pairs with the count of waiting replies:
        // this turn writes the flag and then reads the count, a reply does the reverse.
        private volatile boolean parked;
        private Thread ownerThread;

        private ReceiveLoop(Consumer<Throwable> reportFailure) {
            this.reportFailure = reportFailure;
        }

        /** Runs the turns of this owner one after the other. */
        @Override
        public final void execute(Runnable turn) {
            synchronized (nextTurns) {
                if (turnRunning) {
                    nextTurns.addLast(turn);
                } else {
                    executor.execute(() -> runTurns(turn));
                    turnRunning = true;
                    return;
                }
            }
            // The running turn may poll for the waiting replies.
            if (repliesWait()) {
                endPoll();
            }
        }

        private void runTurns(Runnable first) {
            Runnable turn = first;
            while (turn != null) {
                try {
                    turn.run();
                } catch (RuntimeException failure) {
                    reportFailureSafely(failure);
                }
                synchronized (nextTurns) {
                    turn = nextTurns.pollFirst();
                    turnRunning = turn != null;
                }
            }
        }

        /** Called by the thread whose reply is the first to wait. */
        final void replyBeganToWait() {
            endPoll();
            synchronized (backoffMonitor) {
                backoffMonitor.notifyAll();
            }
            if (parked) {
                startReplyTurn();
            }
        }

        private void startReplyTurn() {
            try {
                execute(this::runReplyTurn);
            } catch (RejectedExecutionException closing) {
                // The channel runtime drops the waiting replies after this owner ended.
            }
        }

        private void runReplyTurn() {
            ownerThread = Thread.currentThread();
            if (!waitsForPermit() || !repliesWait()) {
                return;
            }
            int consecutiveFailures = 0;
            setReadableEnabled(false);
            try {
                while (!closed && waitsForPermit() && repliesWait()) {
                    try {
                        waitForReadable();
                        consecutiveFailures = 0;
                    } catch (RuntimeException error) {
                        if (closed) {
                            return;
                        }
                        reportFailureSafely(error);
                        consecutiveFailures =
                                Math.min(
                                        consecutiveFailures + 1,
                                        LOOP_FAILURE_BACKOFF_MILLIS.length);
                        backoffAfterFailure(consecutiveFailures);
                    }
                }
            } finally {
                setReadableEnabled(true);
            }
        }

        private boolean waitsForPermit() {
            var acquisition = pendingAcquire.get();
            return acquisition != null && !acquisition.isDone();
        }

        @Override
        public final void run() {
            if (ownerThread != null) {
                throw new IllegalStateException("socket receive loop already has an owner thread");
            }
            runTurn(null);
        }

        private void runTurn(ZLinkApplicationJobQueue.Permit granted) {
            // The previous turn handed ownership over through the queue grant and the executor,
            // and it touches nothing after it returned the permit wait to the queue.
            ownerThread = Thread.currentThread();
            parked = false;
            ZLinkApplicationJobQueue.Permit first = granted;
            int consecutiveFailures = 0;
            try {
                while (!closed) {
                    try {
                        if (first == null && !waitForReadable()) {
                            consecutiveFailures = 0;
                            if (Thread.currentThread().isInterrupted()) {
                                return;
                            }
                            continue;
                        }
                        ZLinkApplicationJobQueue.Permit batchFirst = first;
                        first = null;
                        if (!receiveBatch(batchFirst)) {
                            parked = true;
                            if (repliesWait()) {
                                startReplyTurn();
                            }
                            return;
                        }
                        consecutiveFailures = 0;
                    } catch (RuntimeException error) {
                        if (ZLinkChannelRuntime.isNoDataReceive(error)) {
                            consecutiveFailures = 0;
                            continue;
                        }
                        if (closed) {
                            return;
                        }
                        reportFailureSafely(error);
                        consecutiveFailures =
                                Math.min(
                                        consecutiveFailures + 1,
                                        LOOP_FAILURE_BACKOFF_MILLIS.length);
                        backoffAfterFailure(consecutiveFailures);
                    }
                }
            } finally {
                if (first != null) {
                    first.abandonReservation();
                }
                if (closed) {
                    onTurnClosed();
                }
            }
        }

        final void reportFailureSafely(Throwable error) {
            try {
                reportFailure.accept(error);
            } catch (RuntimeException secondary) {
                LOGGER.log(Level.WARNING, "receive loop failure reporter threw", secondary);
            }
        }

        private void backoffAfterFailure(int consecutiveFailures) {
            long delayMs =
                    LOOP_FAILURE_BACKOFF_MILLIS[
                            Math.min(
                                    consecutiveFailures - 1,
                                    LOOP_FAILURE_BACKOFF_MILLIS.length - 1)];
            long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(delayMs);
            long remainingMs = delayMs;
            while (remainingMs > 0L) {
                synchronized (backoffMonitor) {
                    if (closed) {
                        return;
                    }
                    try {
                        backoffMonitor.wait(
                                repliesWait()
                                        ? Math.min(remainingMs, REPLY_RETRY_MILLIS)
                                        : remainingMs);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
                retryReplies();
                remainingMs = TimeUnit.NANOSECONDS.toMillis(end - System.nanoTime());
            }
        }

        /** Returns false when this turn ended: the permit wait or a closed queue owns the loop. */
        private boolean receiveBatch(ZLinkApplicationJobQueue.Permit first) {
            boolean handedOff = false;
            try {
                batchBoundary();
                ZLinkReceiveBatchBudget batch =
                        new ZLinkReceiveBatchBudget(
                                ZLinkReceiveBatchBudget.DEFAULT_MAX_MESSAGES,
                                ZLinkReceiveBatchBudget.DEFAULT_MAX_BYTES,
                                ZLinkReceiveBatchBudget.DEFAULT_MAX_ELAPSED_NANOS);
                while (!closed && batch.canReceiveNext()) {
                    ZLinkApplicationJobQueue.Permit permit = first;
                    first = null;
                    if (permit == null) {
                        permit =
                                applicationJobQueue.reserveAvailable(
                                        ZLinkApplicationJobQueue.Origin.REMOTE);
                        if (permit == null) {
                            // Flush any staged records before handing ownership to the queue wait,
                            // because a concurrent grant can immediately start the next turn.
                            flushPending();
                            first = reserveBeforeReceive(this);
                            if (first == null) {
                                handedOff = true;
                                return false;
                            }
                            permit = first;
                            first = null;
                        }
                    }
                    long bytes;
                    if (usesDirectPermit()) {
                        bytes = receiveOne(permit);
                    } else {
                        try (var ignored = ZLinkApplicationJobContext.enter(permit)) {
                            bytes = receiveOne();
                        } finally {
                            permit.abandonReservation();
                        }
                    }
                    if (bytes == NO_RECORD) {
                        break;
                    }
                    batch.record(bytes);
                }
                batchBoundary();
                return true;
            } finally {
                try {
                    if (!handedOff) {
                        flushPending();
                    }
                } finally {
                    if (first != null) {
                        first.abandonReservation();
                    }
                }
            }
        }

        final void assertReceiveOwner() {
            if (Thread.currentThread() != ownerThread) {
                throw new IllegalStateException(
                        "socket receive must run on its receive-loop owner thread");
            }
        }

        boolean usesDirectPermit() {
            return false;
        }

        long receiveOne(ZLinkApplicationJobQueue.Permit permit) {
            return receiveOne();
        }

        void onTurnClosed() {}

        boolean repliesWait() {
            return false;
        }

        void retryReplies() {}

        void setReadableEnabled(boolean enabled) {}

        void endPoll() {}

        abstract boolean waitForReadable();

        /** Receives and dispatches one record, returning its budget bytes or NO_RECORD. */
        abstract long receiveOne();

        void batchBoundary() {}

        void flushPending() {}
    }

    private ZLinkApplicationJobQueue.Permit reserveBeforeReceive(ReceiveLoop loop) {
        ZLinkApplicationJobQueue.Permit permit =
                applicationJobQueue.acquireOrResume(
                        loop,
                        loop::runTurn,
                        loop.pendingAcquire,
                        systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue
                                .Origin.REMOTE);
        if (closed) {
            ZLinkApplicationJobQueue.cancelPendingAcquire(loop.pendingAcquire);
            if (permit != null) {
                permit.abandonReservation();
            }
            return null;
        }
        return permit;
    }

    static int utf8Length(String value) {
        return ZLinkReceiveBatchBudget.utf8Length(value);
    }
}
