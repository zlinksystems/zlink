package systems.zlink.framework.runtime.internal.execution;

import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;
import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Single-owner execution lane for a component's mutable state.
 *
 * <p>Every read and write of a component's state runs through one lane turn. The lane runs at most
 * one turn at a time, so its state can use ordinary, unsynchronized collections. This is
 * intentionally separate from {@link ZLinkSerialExecutionQueue}, which owns application execution,
 * relocation, and lifecycle admission.
 *
 * <p>A lane is not reentrant. Reentering it from one of its turns would wait behind that turn and
 * hang, so {@link #runAsync(Supplier)} throws at the reentrant call site instead. Java {@link
 * ThreadLocal} values do not automatically flow through arbitrary {@link CompletionStage}
 * continuations; work that schedules an asynchronous continuation on an executor must use {@link
 * #propagateCurrent(Executor)} to retain this diagnostic ownership marker.
 */
public final class ZLinkStateLane {
    private static final int DRAIN_BATCH_LIMIT = 100;
    private static final int CLOSED = Integer.MIN_VALUE;
    private static final boolean TRACE_TURNS =
            "1".equals(System.getenv("ZLINK_DEBUG_FRAMEWORK_RELOCATION"));
    // A private mailbox signal, never returned as an operation's completion result.
    private static final CompletableFuture<Void> TURN_FINISHED =
            CompletableFuture.completedFuture(null);
    private static final ThreadLocal<ZLinkStateLane> CURRENT = new ThreadLocal<>();
    // Lane identity and FIFO belong to the mailbox, not to an executor.
    // In particular, a request-scoped handler owner needs no private executor.
    private static final ExecutorService DEFAULT_EXECUTOR =
            Executors.newVirtualThreadPerTaskExecutor();

    private static final VarHandle MAILBOX;
    private static final VarHandle SCHEDULED;
    private static final VarHandle ADMISSION;
    private static final VarHandle COMPLETED;

    static {
        try {
            var lookup = MethodHandles.lookup();
            MAILBOX =
                    lookup.findVarHandle(
                            ZLinkStateLane.class, "mailbox", ConcurrentLinkedQueue.class);
            SCHEDULED = lookup.findVarHandle(ZLinkStateLane.class, "scheduled", int.class);
            ADMISSION = lookup.findVarHandle(ZLinkStateLane.class, "admission", int.class);
            COMPLETED =
                    lookup.findVarHandle(
                            ZLinkStateLane.class, "completed", CompletableFuture.class);
        } catch (ReflectiveOperationException error) {
            throw new ExceptionInInitializerError(error);
        }
    }

    volatile ConcurrentLinkedQueue<WorkItem> mailbox;
    private volatile int scheduled;
    // The sign bit seals admission; the remaining bits count submissions still publishing a turn.
    private volatile int admission;
    private volatile CompletableFuture<Void> completed;
    private volatile ActiveTurn activeTurn;
    final Executor executor;

    public ZLinkStateLane() {
        this(DEFAULT_EXECUTOR);
    }

    public ZLinkStateLane(Executor executor) {
        this(executor, null);
    }

    /** Creates an independent FIFO that uses this lane's executor. */
    public ZLinkStateLane newSiblingLane() {
        return new ZLinkStateLane(executor);
    }

    ZLinkStateLane(ConcurrentLinkedQueue<WorkItem> mailbox) {
        this(DEFAULT_EXECUTOR, mailbox);
    }

    ZLinkStateLane(Executor executor, ConcurrentLinkedQueue<WorkItem> mailbox) {
        this.executor = Objects.requireNonNull(executor, "executor");
        this.mailbox = mailbox;
    }

    int queuedTurnCountForTest() {
        var queue = mailbox;
        return queue == null ? 0 : queue.size();
    }

    ActiveTurn activeTurnForTest() {
        return activeTurn;
    }

    boolean sharesExecutorWith(ZLinkStateLane other) {
        return executor == other.executor;
    }

    public static ZLinkStateLane current() {
        return CURRENT.get();
    }

    /** Assertion-only check for a synchronous wait on infrastructure or serial execution. */
    public static boolean assertMayBlock() {
        ZLinkBlockingCalls.requireMayBlock();
        return true;
    }

    public boolean isOnLane() {
        return CURRENT.get() == this;
    }

    public <T> CompletionStage<T> runAsync(Supplier<T> work) {
        return publishOutsideLane(submit(work, false));
    }

    public <T> CompletionStage<T> runNowOrQueue(Supplier<T> work) {
        return publishOutsideLane(submit(work, true));
    }

    /** Synchronous registration boundary; the caller executes its own turn. */
    public <T> T awaitTurn(Supplier<T> work) {
        Objects.requireNonNull(work, "work");
        throwIfReentrant();
        if (!tryAdmit()) throw new IllegalStateException("state lane is closed");
        WaitingTurn turn;
        try {
            if (tryClaimInlineTurn()) return runSynchronousTurn(work);
            turn = new WaitingTurn();
            mailbox().add(turn);
            scheduleDrain();
        } finally {
            releaseAdmission();
        }
        ZLinkCompletionBridge.await(turn);
        return runSynchronousTurn(work);
    }

    /** Waits for a registration that may hand work to a separate FIFO. */
    public <T> T awaitRegistrationTurn(Supplier<T> registration) {
        throwIfReentrant();
        var grant = reserveRegistrationTurn();
        if (grant != null) ZLinkCompletionBridge.await(grant);
        return runRegistrationTurn(registration);
    }

    /**
     * Reserves a registration turn without waiting for a busy owner. The operation begins after the
     * registration turn releases its claim, including with an inline executor.
     */
    public <T, R> CompletionStage<R> runAfterTurn(
            Supplier<T> registration,
            Function<T, CompletionStage<R>> operation,
            Runnable discarded) {
        CompletableFuture<Void> grant;
        try {
            throwIfReentrant();
            grant = reserveRegistrationTurn();
        } catch (RuntimeException | Error failure) {
            discardRegistration(discarded, failure);
            throw failure;
        }
        if (grant == null) {
            return runAfterRegistration(registration, operation, discarded);
        }
        // Publication can be cancelled by the caller. The private grant must still be run.
        return grant.thenComposeAsync(
                        ignored -> runAfterRegistration(registration, operation, discarded),
                        DEFAULT_EXECUTOR)
                .copy();
    }

    private <T, R> CompletionStage<R> runAfterRegistration(
            Supplier<T> registration,
            Function<T, CompletionStage<R>> operation,
            Runnable discarded) {
        T registered;
        try {
            registered = runRegistrationTurn(registration);
        } catch (RuntimeException | Error failure) {
            discardRegistration(discarded, failure);
            throw failure;
        }
        return operation.apply(registered);
    }

    private static void discardRegistration(Runnable discard, Throwable failure) {
        try {
            discard.run();
        } catch (RuntimeException | Error cleanupFailure) {
            if (cleanupFailure != failure) failure.addSuppressed(cleanupFailure);
        }
    }

    private <T> T runRegistrationTurn(Supplier<T> registration) {
        try {
            return runSynchronousWork(registration);
        } finally {
            try {
                releaseInlineTurn();
            } catch (RejectedExecutionException rejected) {
                // The registration may already have handed work to another FIFO.
                scheduleHandoff();
            }
        }
    }

    private CompletableFuture<Void> reserveRegistrationTurn() {
        if (!tryAdmit()) throw new IllegalStateException("state lane is closed");
        try {
            if (tryClaimInlineTurn()) return null;
            var turn = new WaitingTurn();
            var queue = mailbox();
            queue.add(turn);
            try {
                scheduleDrain();
            } catch (RuntimeException failure) {
                // Another drain may have transferred the grant after the dispatch failed.
                if (queue.remove(turn)) throw failure;
            }
            return turn;
        } finally {
            releaseAdmission();
        }
    }

    /** Registers external invocations on a sibling used exclusively for this FIFO. */
    public void enqueueExternalWork(ExternalWork<?>... work) {
        throwIfReentrant();
        if (!tryAdmit()) throw new IllegalStateException("state lane is closed");
        try {
            var queue = mailbox();
            for (var item : work) queue.add(item);
            scheduleDrain();
        } finally {
            releaseAdmission();
        }
    }

    public boolean isIdle() {
        return scheduled == 0 && admission == 0 && mailboxEmpty();
    }

    /** The socket owner serializes permission transfer and close snapshots. */
    public void collectStartedExternalReturn(List<CompletableFuture<?>> returns) {
        var queue = mailbox;
        if (queue != null
                && queue.peek() instanceof ExternalWork<?> head
                && head.result.work == null
                && !head.result.isDone()) {
            returns.add(head.result);
        }
    }

    /** Tests pending invocations for this FIFO only, including its current head. */
    public boolean hasExternalWork(Predicate<Supplier<?>> matches) {
        var queue = mailbox;
        if (queue != null) {
            for (var item : queue) {
                if (item instanceof ExternalWork<?> external && matches.test(external.invocation()))
                    return true;
            }
        }
        return false;
    }

    public void releaseExternalWork() {
        mailbox().poll();
        releaseInlineTurn();
    }

    /** The grant and invocation result have different lifetimes. Keep both on one mailbox item. */
    public static final class ExternalWork<T> extends CompletableFuture<Void> implements WorkItem {
        private final ResultWork<T> result;

        public ExternalWork(Supplier<T> invocation) {
            result = new ResultWork<>(invocation);
        }

        public Supplier<T> invocation() {
            return result.work;
        }

        public Supplier<T> takeInvocation() {
            return result.takeInvocation();
        }

        public T invoke(ZLinkStateLane owner, Supplier<T> invocation) {
            completeWork(owner, invocation, result);
            return ZLinkCompletionBridge.await(result);
        }

        @Override
        public CompletionStage<Void> run(ZLinkStateLane owner) {
            return this;
        }
    }

    /**
     * Dispatches a queued external turn without running it on the previous turn's completion stack.
     * The returned stage fails if dispatch fails.
     */
    public <T> CompletionStage<T> dispatchExternalTurn(
            CompletableFuture<Void> grant, Supplier<T> work) {
        return grant.thenComposeAsync(
                ignored -> CompletableFuture.supplyAsync(work, executor), DEFAULT_EXECUTOR);
    }

    /**
     * Returns after the owner finishes the work. A busy owner uses its existing result drain; the
     * caller waits for the private result before observing the registration boundary.
     */
    public <T> T awaitResult(Supplier<T> work) {
        Objects.requireNonNull(work, "work");
        throwIfReentrant();
        if (!tryAdmit()) throw new IllegalStateException("state lane is closed");
        CompletableFuture<T> result;
        try {
            if (tryClaimInlineTurn()) return runSynchronousTurn(work);
            result = enqueueResult(work);
        } finally {
            releaseAdmission();
        }
        return ZLinkCompletionBridge.await(result);
    }

    private <T> T runSynchronousTurn(Supplier<T> work) {
        try {
            return runSynchronousWork(work);
        } finally {
            releaseInlineTurn();
        }
    }

    private <T> T runSynchronousWork(Supplier<T> work) {
        try {
            return runTurn(work);
        } catch (CompletionException failure) {
            // Preserve the synchronous boundary's existing failure unwrapping.
            return ZLinkCompletionBridge.await(CompletableFuture.failedFuture(failure));
        }
    }

    private <T> CompletableFuture<T> submit(Supplier<T> work, boolean runIdleTurnNow) {
        Objects.requireNonNull(work, "work");
        throwIfReentrant();
        if (!tryAdmit()) throw new IllegalStateException("state lane is closed");
        CompletableFuture<T> result;
        try {
            if (runIdleTurnNow && (result = tryRunInline(work)) != null) {
                return result;
            }
            result = enqueueResult(work);
        } finally {
            releaseAdmission();
        }
        return result;
    }

    private <T> CompletableFuture<T> enqueueResult(Supplier<T> work) {
        var queued = new ResultWork<>(work);
        mailbox().add(queued);
        scheduleDrain();
        return queued;
    }

    private static <T> CompletionStage<T> publishOutsideLane(CompletableFuture<T> result) {
        // No caller can observe the private result before submission returns.
        // A completed turn needs no completion task; a pending turn must still
        // publish outside the lane so a dependent can reenter it and wait.
        if (result.isDone()) {
            return result;
        }
        // Observers may hold a source gate while waiting for this completion. Keep its
        // publication on infrastructure execution, independent of the observation dispatcher.
        return result.handleAsync((value, error) -> result.join(), DEFAULT_EXECUTOR);
    }

    /** Registers the publication itself so a raced terminal cannot inline it in an owner turn. */
    public static <T> void publishOutsideLane(
            CompletableFuture<T> result, BiConsumer<? super T, ? super Throwable> publication) {
        if (result.isDone() && CURRENT.get() == null) result.whenComplete(publication);
        else result.whenCompleteAsync(publication, DEFAULT_EXECUTOR);
    }

    /** Returns null when the owner is busy; a returned stage has already run its turn. */
    public <T> CompletionStage<T> tryRunNow(Supplier<T> work) {
        Objects.requireNonNull(work, "work");
        throwIfReentrant();
        if (!tryAdmit()) throw new IllegalStateException("state lane is closed");
        try {
            return tryRunInline(work);
        } finally {
            releaseAdmission();
        }
    }

    private static final class ResultWork<T> extends CompletableFuture<T> implements WorkItem {
        private Supplier<T> work;

        private ResultWork(Supplier<T> work) {
            this.work = work;
        }

        private Supplier<T> takeInvocation() {
            Supplier<T> invocation = work;
            // The completed result must not retain the invocation or its payload captures.
            work = null;
            return invocation;
        }

        @Override
        public CompletionStage<Void> run(ZLinkStateLane owner) {
            completeWork(owner, takeInvocation(), this);
            return TURN_FINISHED;
        }
    }

    private static <T> void completeWork(
            ZLinkStateLane owner, Supplier<T> work, CompletableFuture<T> result) {
        try {
            result.complete(owner.runTurn(work));
        } catch (RuntimeException | Error error) {
            result.completeExceptionally(
                    error instanceof CompletionException ? error : new CompletionException(error));
        }
    }

    private <T> CompletableFuture<T> tryRunInline(Supplier<T> work) {
        if (!tryClaimInlineTurn()) return null;
        try {
            var result = new CompletableFuture<T>();
            completeWork(this, work, result);
            return result;
        } finally {
            releaseInlineTurn();
        }
    }

    private boolean tryClaimInlineTurn() {
        if (!SCHEDULED.compareAndSet(this, 0, 1)) return false;
        if (!mailboxEmpty()) {
            releaseInlineTurn();
            return false;
        }
        return true;
    }

    public CompletionStage<Void> runAsync(Runnable work) {
        Objects.requireNonNull(work, "work");
        return runAsync(
                () -> {
                    work.run();
                    return null;
                });
    }

    private void releaseInlineTurn() {
        clearTurnObservation();
        scheduled = 0;
        if (!mailboxEmpty()) {
            scheduleDrain();
            return;
        }
        completeCloseIfDrained();
    }

    public boolean tryPost(Supplier<? extends CompletionStage<Void>> work) {
        Objects.requireNonNull(work, "work");
        if (!tryAdmit()) return false;
        try {
            mailbox().add(owner -> owner.runPostedWork(work));
            scheduleDrain();
            return true;
        } finally {
            releaseAdmission();
        }
    }

    /** Posts the socket close turn that waits for already-started external invocations. */
    public CompletionStage<Void> postExternalDrain(Supplier<? extends CompletionStage<Void>> work) {
        throwIfReentrant();
        Objects.requireNonNull(work, "work");
        if (!tryAdmit()) throw new IllegalStateException("state lane is closed");
        try {
            var item = new ExternalDrain(work);
            var queue = mailbox();
            queue.add(item);
            try {
                scheduleDrain();
            } catch (RejectedExecutionException rejected) {
                // Dispatch may have failed on an earlier mailbox item.
                if (queue.remove(item)) {
                    scheduleHandoff();
                    throw rejected;
                }
            }
            return item;
        } finally {
            releaseAdmission();
        }
    }

    private CompletionStage<Void> runPostedWork(Supplier<? extends CompletionStage<Void>> work) {
        try {
            return runTurn(() -> Objects.requireNonNull(work.get(), "work result"));
        } catch (RuntimeException | Error error) {
            return CompletableFuture.failedFuture(error);
        }
    }

    private static final class ExternalDrain extends CompletableFuture<Void> implements WorkItem {
        private final Supplier<? extends CompletionStage<Void>> work;

        private ExternalDrain(Supplier<? extends CompletionStage<Void>> work) {
            this.work = work;
        }

        @Override
        public CompletionStage<Void> run(ZLinkStateLane owner) {
            return owner.runPostedWork(work).whenComplete(
                    (ignored, failure) -> {
                        if (failure == null) complete(null);
                        else completeExceptionally(failure);
                    });
        }
    }

    public void throwIfReentrant() {
        if (isOnLane()) {
            throw new IllegalStateException(
                    "This code already runs on the state lane it is trying to enter. Call the"
                            + " component's private state method directly instead of re-entering its"
                            + " public surface.");
        }
    }

    public CompletionStage<Void> closeAsync() {
        CompletableFuture<Void> completion = completed;
        if (completion == null) {
            completion = new CompletableFuture<>();
            if (!COMPLETED.compareAndSet(this, null, completion)) completion = completed;
        }
        ADMISSION.getAndBitwiseOr(this, CLOSED);
        completeCloseIfDrained();
        return completion;
    }

    public static Executor propagateCurrent(Executor executor) {
        Objects.requireNonNull(executor, "executor");
        return command -> {
            ZLinkStateLane lane = CURRENT.get();
            executor.execute(() -> runWithCurrent(lane, command));
        };
    }

    /** Resumes an asynchronous turn while its claim is still held. */
    public Executor continueTurnOn(Executor executor) {
        return command -> executor.execute(() -> runWithCurrent(this, command));
    }

    private boolean tryAdmit() {
        int state = admission;
        while (state >= 0) {
            if (ADMISSION.compareAndSet(this, state, state + 1)) return true;
            state = admission;
        }
        return false;
    }

    private void releaseAdmission() {
        ADMISSION.getAndAdd(this, -1);
        completeCloseIfDrained();
    }

    private void completeCloseIfDrained() {
        CompletableFuture<Void> completion = completed;
        if (completion != null && admission == CLOSED && scheduled == 0 && mailboxEmpty()) {
            completion.complete(null);
        }
    }

    private ConcurrentLinkedQueue<WorkItem> mailbox() {
        ConcurrentLinkedQueue<WorkItem> queue = mailbox;
        if (queue == null) {
            queue = new ConcurrentLinkedQueue<>();
            if (!MAILBOX.compareAndSet(this, null, queue)) queue = mailbox;
        }
        return queue;
    }

    private boolean mailboxEmpty() {
        ConcurrentLinkedQueue<WorkItem> queue = mailbox;
        return queue == null || queue.isEmpty();
    }

    private void scheduleDrain() {
        if (SCHEDULED.compareAndSet(this, 0, 1)) {
            try {
                dispatchNext(0);
            } catch (RuntimeException rejected) {
                scheduled = 0;
                throw rejected;
            }
        }
    }

    private void scheduleHandoff() {
        if (!mailboxEmpty() && SCHEDULED.compareAndSet(this, 0, 1)) {
            DEFAULT_EXECUTOR.execute(() -> runNext(0));
        }
    }

    private void dispatchNext(int processed) {
        var head = mailbox().peek();
        if (grantWaitingTurn(head)) return;
        try {
            executor.execute(() -> runNext(processed));
        } catch (RejectedExecutionException rejected) {
            if (!(head instanceof ExternalDrain drain) || !mailbox().remove(drain)) throw rejected;
            // Preserve the claim for following work, and never run the failed close.
            drain.completeExceptionally(rejected);
            DEFAULT_EXECUTOR.execute(() -> runNext(processed));
        }
    }

    // Only the scheduled owner examines/removes the head. Completing the private grant
    // transfers that same claim to the waiting caller; never touch it after completion.
    private boolean grantWaitingTurn(WorkItem work) {
        if (work instanceof WaitingTurn turn) {
            mailbox().poll();
            clearTurnObservation();
            turn.complete(null);
            return true;
        }
        if (work instanceof ExternalWork<?> external) {
            // Close and other registrants must see this head until its terminal.
            external.complete(null);
            return true;
        }
        return false;
    }

    private void runNext(int processed) {
        // Keep a suspended turn visible until the scheduled drain begins to run.
        clearTurnObservation();
        while (processed < DRAIN_BATCH_LIMIT) {
            WorkItem work = mailbox().peek();
            if (work == null) break;
            if (grantWaitingTurn(work)) return;
            mailbox().poll();
            CompletionStage<Void> execution;
            try {
                execution = work.run(this);
            } catch (RuntimeException | Error error) {
                execution = CompletableFuture.failedFuture(error);
            }
            processed++;
            if (!execution.toCompletableFuture().isDone()) {
                int next = processed;
                execution.whenComplete(
                        (ignored, error) -> resumeDrain(next, work instanceof ExternalDrain));
                return;
            }
            clearTurnObservation();
        }
        releaseInlineTurn();
    }

    private void resumeDrain(int processed, boolean externalDrain) {
        try {
            dispatchNext(processed);
        } catch (RuntimeException rejected) {
            if (externalDrain && rejected instanceof RejectedExecutionException) {
                DEFAULT_EXECUTOR.execute(() -> runNext(processed));
                return;
            }
            clearTurnObservation();
            scheduled = 0;
            if (admission < 0) completed.completeExceptionally(rejected);
        }
    }

    private <T> T runTurn(Supplier<T> command) {
        if (TRACE_TURNS) {
            long startedNanos = System.nanoTime();
            boolean application =
                    ZLinkSuspendInvocationContext.currentApplicationExecution() != null
                            || ZLinkSuspendInvocationContext.currentSerialExecutionTurn() != null
                            || ZLinkApplicationJobContext.current().isPresent();
            activeTurn = new ActiveTurn(application, startedNanos);
        }
        return callWithCurrent(this, command);
    }

    private void clearTurnObservation() {
        if (TRACE_TURNS) activeTurn = null;
    }

    private static void runWithCurrent(ZLinkStateLane lane, Runnable command) {
        callWithCurrent(
                lane,
                () -> {
                    command.run();
                    return null;
                });
    }

    private static <T> T callWithCurrent(ZLinkStateLane lane, Supplier<T> command) {
        ZLinkStateLane previous = CURRENT.get();
        CURRENT.set(lane);
        try {
            return command.get();
        } finally {
            // Keep the thread's diagnostic slot, without retaining an inactive owner.
            CURRENT.set(previous);
        }
    }

    private static final class WaitingTurn extends CompletableFuture<Void> implements WorkItem {
        // grantWaitingTurn consumes this item before the asynchronous execution path.
        @Override
        public CompletionStage<Void> run(ZLinkStateLane owner) {
            return this;
        }
    }

    record ActiveTurn(boolean application, long startedNanos) {}

    @FunctionalInterface
    interface WorkItem {
        CompletionStage<Void> run(ZLinkStateLane owner);
    }
}
