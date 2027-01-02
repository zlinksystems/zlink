package systems.zlink.framework.execution;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.execution.ZLinkConfirmedReplay;
import systems.zlink.framework.runtime.internal.execution.ZLinkHandlerTurn;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext.ApplicationTurn;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRetainedSerialQueueCommit;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceCompletionDispatcher;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin;

import zlink.framework.service.v1.ServiceWireV1;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.time.Duration;
import java.util.AbstractList;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.RandomAccess;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Serializes one logical owner's work. Host-shared application-job permits and Core byte HWM
 * control admission; this queue only orders accepted work.
 */
public final class ZLinkSerialExecutionQueue {
    static {
        ZLinkSpotCloseCallAccess.registerAccess(
                new ZLinkSpotCloseCallAccess.SpotCloseCallAccess() {
                    @Override
                    public CompletionStage<Void> awaitWorkers(ZLinkWorkerPool pool) {
                        return pool.awaitWorkers();
                    }

                    @Override
                    public void collectWorkers(ZLinkWorkerPool pool, List<String> items) {
                        pool.collectRunning(items);
                    }

                    @Override
                    public void collectRunning(
                            ZLinkSerialExecutionQueue queue, List<String> items, String owner) {
                        var active = queue.active;
                        var lifecycle = queue.suspendedLifecycle;
                        if (active != null) active.turnOrigin().describe(items, owner);
                        if (lifecycle != null
                                && (active == null || active.turnOrigin() != lifecycle))
                            lifecycle.describe(items, owner);
                    }

                    public CompletionStage<Void> enqueueMessage(
                            ZLinkSerialExecutionQueue queue,
                            Object message,
                            Predicate<Object> retains,
                            Supplier<WireRecord> acceptedRecord,
                            Supplier<CompletionStage<Void>> operation,
                            Runnable release,
                            CompletableFuture<Void> admission) {
                        return queue.enqueueMessageWire(
                                message, retains, acceptedRecord, operation, release, admission);
                    }

                    public CompletionStage<Void> enqueueRelocatable(
                            ZLinkSerialExecutionQueue queue,
                            WireRecord record,
                            Supplier<CompletionStage<Void>> operation,
                            Runnable relocationRelease,
                            CompletableFuture<Void> admission) {
                        return queue.enqueueRelocatableWire(
                                record, operation, relocationRelease, admission);
                    }

                    public CompletionStage<Void> enqueueRelocatableLazyRecord(
                            ZLinkSerialExecutionQueue queue,
                            Supplier<WireRecord> record,
                            long recordSizeHint,
                            Supplier<CompletionStage<Void>> operation,
                            Runnable relocationRelease,
                            CompletableFuture<Void> admission) {
                        return queue.enqueueRelocatableLazyRecordWire(
                                record, recordSizeHint, operation, relocationRelease, admission);
                    }

                    public CompletionStage<Void> enqueueActorRelocatableLazyRecord(
                            ZLinkSerialExecutionQueue queue,
                            Supplier<WireRecord> record,
                            long recordSizeHint,
                            Supplier<CompletionStage<Void>> operation,
                            Runnable relocationRelease,
                            CompletableFuture<Void> admission) {
                        return queue.enqueueActorRelocatableLazyRecordWire(
                                record, recordSizeHint, operation, relocationRelease, admission);
                    }

                    public boolean tryEnqueueRelocatable(
                            ZLinkSerialExecutionQueue queue,
                            WireRecord record,
                            Supplier<CompletionStage<Void>> operation) {
                        return queue.tryEnqueueRelocatableWire(record, operation);
                    }

                    public boolean tryEnqueueRelocatableLazyRecord(
                            ZLinkSerialExecutionQueue queue,
                            Supplier<WireRecord> record,
                            Supplier<CompletionStage<Void>> operation,
                            Runnable relocationRelease) {
                        return queue.tryEnqueueLazyRecord(record, operation, relocationRelease);
                    }

                    public CompletionStage<Optional<ZLinkQueuedWireRecord.Seal>> trySealRelocation(
                            ZLinkSerialExecutionQueue queue,
                            ZLinkSerialExecutionQueue.RelocationBoundary boundary) {
                        return queue.trySealRelocationWire(boundary);
                    }

                    @Override
                    public CompletionStage<Boolean> withdrawRelocationBoundary(
                            ZLinkSerialExecutionQueue.RelocationBoundary boundary) {
                        return boundary.withdrawBeforeTurn();
                    }

                    @Override
                    public ZLinkSpotCloseCallAccess.SharedBoundaryReservation
                            reserveSharedSpotBoundary(
                                    ZLinkSerialExecutionQueue.SharedSpotGate gate,
                                    List<ZLinkSerialExecutionQueue> mailboxes) {
                        return gate.reserveCancellableBoundary(mailboxes);
                    }

                    public CompletionStage<Optional<ZLinkQueuedWireRecord.Seal>>
                            trySealActiveRelocation(
                                    ZLinkSerialExecutionQueue queue,
                                    ZLinkSerialExecutionQueue.ActiveTurnSealHandle handle) {
                        return queue.trySealActiveRelocationWire(handle);
                    }

                    public CompletionStage<Optional<ZLinkQueuedWireRecord.Seal>>
                            relocationPreparationSeal(ZLinkSerialExecutionQueue queue) {
                        return queue.relocationPreparationSealWire();
                    }

                    public CompletionStage<Boolean> abortRelocation(
                            ZLinkSerialExecutionQueue queue,
                            ZLinkQueuedWireRecord.Seal seal,
                            Runnable beforeDispatch) {
                        return queue.abortRelocationWire(seal, beforeDispatch);
                    }

                    public CompletionStage<Optional<List<ZLinkQueuedWireRecord>>>
                            freezeRelocationIngress(
                                    ZLinkSerialExecutionQueue queue,
                                    ZLinkQueuedWireRecord.Seal seal) {
                        return queue.freezeRelocationIngressWire(seal);
                    }

                    public CompletionStage<Optional<List<ZLinkQueuedWireRecord>>> commitRelocation(
                            ZLinkSerialExecutionQueue queue, ZLinkQueuedWireRecord.Seal seal) {
                        return queue.commitRelocationWire(seal);
                    }

                    public Optional<List<ZLinkQueuedWireRecord>> commitRelocationOnGate(
                            ZLinkSerialExecutionQueue queue, ZLinkQueuedWireRecord.Seal seal) {
                        return queue.commitRelocationOnGateWire(seal);
                    }

                    public void ensureAllowed(ZLinkSerialExecutionQueue queue) {
                        queue.ensureSpotCloseCallAllowed();
                    }

                    public boolean isLifecycleCurrent(ZLinkSerialExecutionQueue queue) {
                        return queue.isLifecycleCurrent();
                    }

                    public void executionPolicy(
                            ZLinkSerialExecutionQueue queue,
                            ZLinkSpotCloseCallAccess.ExecutionPolicy policy) {
                        queue.executionPolicy(policy);
                    }

                    public void requireExecution(
                            ZLinkSerialExecutionQueue queue, boolean application) {
                        queue.requireExecution(application);
                    }

                    public void requireStartedExecution(
                            ZLinkSerialExecutionQueue queue, boolean application) {
                        queue.requireStartedExecution(application);
                    }

                    public ZLinkSpotCloseCallAccess.StartOutcome tryStartExecution(
                            ZLinkSerialExecutionQueue queue, boolean application) {
                        return queue.tryStartExecution(application);
                    }

                    public CompletionStage<Void> admitIngress(
                            ZLinkSerialExecutionQueue queue,
                            Supplier<CompletionStage<Void>> admission,
                            boolean rejectRelocated) {
                        return queue.admitIngress(admission, rejectRelocated);
                    }

                    public CompletionStage<Void> enqueueClosing(
                            ZLinkSerialExecutionQueue queue,
                            Supplier<CompletionStage<Void>> operation) {
                        return queue.enqueueClosing(operation);
                    }

                    public void closeInfrastructure(
                            ZLinkSerialExecutionQueue infrastructure,
                            ZLinkSerialExecutionQueue owner) {
                        // An arrival may still be waiting to publish to the Spot's application
                        // queue.
                        if (relocated(owner)) {
                            synchronized (infrastructure) {
                                infrastructure.relocated = true;
                            }
                        }
                        infrastructure.close();
                    }

                    public boolean relocated(ZLinkSerialExecutionQueue queue) {
                        synchronized (queue) {
                            return queue.relocated;
                        }
                    }

                    public boolean relocating(ZLinkSerialExecutionQueue queue) {
                        return queue.relocating();
                    }

                    public boolean sealActorDestroyAdmission(
                            ZLinkSerialExecutionQueue queue, CompletableFuture<Void> attempt) {
                        return queue.trySealClosingAdmission(attempt);
                    }

                    public void reopenActorDestroyAdmission(
                            ZLinkSerialExecutionQueue queue, CompletableFuture<Void> attempt) {
                        queue.reopenActorDestroyAdmission(attempt);
                    }

                    public ZLinkHandlerTurn currentHandlerTurn() {
                        return ZLinkSerialExecutionQueue.currentHandlerTurn();
                    }

                    public <T> CompletionStage<T> manageOneWayInTurn(CompletionStage<T> stage) {
                        return ZLinkSerialExecutionQueue.manageOneWayInTurn(stage);
                    }

                    public CompletionStage<Void> enqueueApplication(
                            ZLinkSerialExecutionQueue queue,
                            Supplier<CompletionStage<Void>> operation,
                            CompletableFuture<Void> admission) {
                        return queue.enqueueApplication(operation, admission);
                    }

                    public CompletionStage<Void> enqueueActor(
                            ZLinkSerialExecutionQueue queue,
                            Supplier<CompletionStage<Void>> operation,
                            Runnable release,
                            CompletableFuture<Void> admission) {
                        return queue.enqueueActor(operation, release, admission);
                    }

                    public CompletionStage<Void> enqueueActorDisconnect(
                            ZLinkSerialExecutionQueue queue,
                            Supplier<CompletionStage<Void>> operation) {
                        return queue.enqueueActorDisconnect(operation);
                    }

                    public CompletionStage<List<CompletableFuture<Void>>> admitDurablePrefix(
                            ZLinkSerialExecutionQueue queue,
                            List<ZLinkQueuedWireRecord> records,
                            java.util.function.BiFunction<
                                            ZLinkQueuedWireRecord,
                                            CompletableFuture<Void>,
                                            Supplier<CompletionStage<Void>>>
                                    replay,
                            systems.zlink.framework.runtime.internal.dispatch
                                            .ZLinkApplicationJobQueue
                                    jobs) {
                        return queue.admitDurablePrefix(records, replay, jobs);
                    }
                });
    }

    private static final CompletableFuture<Void> CLOSING_SEAL =
            CompletableFuture.completedFuture(null);
    private static final VarHandle OUTSTANDING;
    private static final VarHandle YIELD_ADMITTED;

    static {
        try {
            OUTSTANDING =
                    MethodHandles.lookup()
                            .findVarHandle(
                                    ZLinkSerialExecutionQueue.class, "outstanding", long.class);
            YIELD_ADMITTED =
                    MethodHandles.lookup()
                            .findVarHandle(Entry.class, "yieldAdmitted", boolean.class);
        } catch (ReflectiveOperationException failure) {
            throw new ExceptionInInitializerError(failure);
        }
    }

    public static final int DEFAULT_LIFECYCLE_BURST_LIMIT = 8;
    public static final Duration DEFAULT_OWNER_TIME_BUDGET = Duration.ofMillis(10);
    private static final ThreadLocal<SerialTurn> CURRENT = new ThreadLocal<>();
    private final Executor executor;
    private final ExecutorService ownedExecutor;
    private final ZLinkExecutionLanePolicy lanePolicy;
    private final ZLinkSerialExecutionQueue timerOwner;
    private final int lifecycleBurstLimit;
    private final long ownerTimeBudgetNanos;
    final Deque<Entry> applicationPending;
    // Written by the owning gate, read by ingress under the producer monitor.
    private volatile boolean pendingApplicationTailDurable;
    // A resumed application turn is kept separate so it can pass a relocation
    // boundary without inserting at the front of the application FIFO.
    private final ArrayDeque<Entry> continuationPending = new ArrayDeque<>();
    private final ArrayDeque<Entry> lifecyclePending;
    // Only producers append here. The shared gate moves the published prefix into the
    // corresponding owner lane before selecting a record.
    ConcurrentLinkedDeque<Entry> publishedApplication;
    private ConcurrentLinkedQueue<Entry> publishedContinuation;
    private ConcurrentLinkedQueue<Entry> publishedLifecycle;
    private SharedSpotGate sharedSpotGate;
    private int lifecycleStreak;
    private volatile long outstanding;

    private void incrementOutstanding() {
        if (sharedSpotGate == null) outstanding++;
        else OUTSTANDING.getAndAdd(this, 1L);
    }

    private void decrementOutstanding() {
        if (sharedSpotGate == null) outstanding--;
        else OUTSTANDING.getAndAdd(this, -1L);
    }

    // Package-private so the same-package test access can drive sequence exhaustion without
    // reflection; guarded by this queue's monitor.
    long nextSequence = 1L;
    private long nextRelocationSerial = 1L;
    volatile Entry active;
    private volatile Entry suspendedLifecycle;
    private volatile ActivationPreparation<?> activationPreparation;
    private boolean drainScheduled;
    private volatile int suspendedApplicationContinuations;
    private volatile int suspendedLifecycleContinuations;
    private long turnClaimedAtNanos;
    volatile RelocationState relocation;
    // Null admits work. A destroy attempt seals with the result of its Closing CAS and undoes the
    // seal when the CAS fails; a completed seal is permanent.
    private volatile CompletableFuture<Void> closingAdmissionSeal;
    private boolean relocated;
    private final List<QuiescenceWaiter> quiescenceWaiters = new ArrayList<>();

    /** Binds a Spot and its Actor mailboxes to one execution authority before admission starts. */
    public void bindSharedSpotGate(SharedSpotGate gate) {
        if (sharedSpotGate != null || nextSequence != 1 || active != null) {
            throw new IllegalStateException("shared gate must be bound before queue admission");
        }
        sharedSpotGate = Objects.requireNonNull(gate, "gate");
        publishedApplication = new ConcurrentLinkedDeque<>();
        publishedContinuation = new ConcurrentLinkedQueue<>();
        publishedLifecycle = new ConcurrentLinkedQueue<>();
    }

    /** One logical turn authority for a Spot and its member Actor mailboxes. */
    public static final class SharedSpotGate {
        private static final ThreadLocal<SharedSpotGate> CURRENT_CONTROL = new ThreadLocal<>();
        private final ZLinkSerialExecutionQueue spot;
        private final ConcurrentLinkedQueue<SharedTurn> ready = new ConcurrentLinkedQueue<>();
        private final AtomicInteger owned = new AtomicInteger();
        private ZLinkSerialExecutionQueue pausedMailbox;
        private volatile BoundarySet pendingBoundary;

        private record BoundarySet(
                java.util.Map<ZLinkSerialExecutionQueue, RelocationBoundary> members) {}

        private record SharedTurn(
                Supplier<CompletionStage<Void>> run, Consumer<RuntimeException> reject) {}

        public SharedSpotGate(ZLinkSerialExecutionQueue spot) {
            this.spot = Objects.requireNonNull(spot, "spot");
            spot.bindSharedSpotGate(this);
        }

        public CompletionStage<java.util.Map<ZLinkSerialExecutionQueue, RelocationBoundary>>
                reserveBoundary(List<ZLinkSerialExecutionQueue> mailboxes) {
            return controlAsync(() -> reserveBoundaryOnGate(mailboxes));
        }

        boolean hasQueuedWork() {
            return pendingBoundary != null || !ready.isEmpty();
        }

        ZLinkSpotCloseCallAccess.SharedBoundaryReservation reserveCancellableBoundary(
                List<ZLinkSerialExecutionQueue> mailboxes) {
            java.util.concurrent.atomic.AtomicBoolean claimed =
                    new java.util.concurrent.atomic.AtomicBoolean();
            CompletableFuture<java.util.Map<ZLinkSerialExecutionQueue, RelocationBoundary>>
                    reserved = new CompletableFuture<>();
            controlAsync(
                            () -> {
                                if (!claimed.compareAndSet(false, true)) {
                                    return java.util.Map
                                            .<ZLinkSerialExecutionQueue, RelocationBoundary>of();
                                }
                                return reserveBoundaryOnGate(mailboxes);
                            })
                    .whenComplete(
                            (map, failure) -> {
                                if (failure != null) reserved.completeExceptionally(failure);
                                else reserved.complete(map);
                            });
            return new ZLinkSpotCloseCallAccess.SharedBoundaryReservation(
                    reserved,
                    () -> {
                        if (claimed.compareAndSet(false, true)) {
                            reserved.complete(java.util.Map.of());
                            return CompletableFuture.completedFuture(true);
                        }
                        return reserved.handle(
                                        (map, failure) ->
                                                map == null
                                                        ? java.util.Map
                                                                .<ZLinkSerialExecutionQueue,
                                                                        RelocationBoundary>
                                                                        of()
                                                        : map)
                                .thenCompose(
                                        map ->
                                                map.isEmpty()
                                                        ? CompletableFuture.completedFuture(false)
                                                        : controlAsync(
                                                                () -> withdrawBoundaryOnGate(map)));
                    });
        }

        private boolean isPendingBoundaryMember(
                ZLinkSerialExecutionQueue mailbox, RelocationBoundary boundary) {
            BoundarySet current = pendingBoundary;
            return current != null && current.members().get(mailbox) == boundary;
        }

        private boolean withdrawBoundaryOnGate(
                java.util.Map<ZLinkSerialExecutionQueue, RelocationBoundary> target) {
            BoundarySet current = pendingBoundary;
            if (current == null || !current.members().equals(target)) {
                return false;
            }
            for (RelocationBoundary member : current.members().values()) {
                if (member.reached.isDone()) {
                    return false;
                }
            }
            pendingBoundary = null;
            boolean withdrawn = false;
            for (RelocationBoundary member : current.members().values()) {
                withdrawn |= member.withdrawOnGate();
            }
            return withdrawn;
        }

        private java.util.Map<ZLinkSerialExecutionQueue, RelocationBoundary> reserveBoundaryOnGate(
                List<ZLinkSerialExecutionQueue> mailboxes) {
            if (pendingBoundary != null) {
                throw new IllegalStateException("shared Spot boundary already reserved");
            }
            java.util.LinkedHashMap<ZLinkSerialExecutionQueue, RelocationBoundary> reserved =
                    new java.util.LinkedHashMap<>();
            for (ZLinkSerialExecutionQueue mailbox : mailboxes) {
                if (mailbox.sharedSpotGate != this) {
                    throw new IllegalArgumentException("mailbox belongs to another Spot gate");
                }
                Optional<RelocationBoundary> boundary;
                synchronized (mailbox) {
                    boundary = mailbox.reserveBoundaryLocked();
                }
                if (boundary.isEmpty()) {
                    reserved.values().forEach(RelocationBoundary::release);
                    reserved.keySet().forEach(this::post);
                    return java.util.Map.of();
                }
                reserved.put(mailbox, boundary.orElseThrow());
            }
            pendingBoundary =
                    new BoundarySet(
                            java.util.Collections.unmodifiableMap(
                                    new java.util.LinkedHashMap<>(reserved)));
            reserved.keySet().forEach(this::post);
            return java.util.Collections.unmodifiableMap(reserved);
        }

        private CompletionStage<Void> reachBoundaryIfReady() {
            BoundarySet reserved = pendingBoundary;
            if (reserved == null) return null;
            for (var member : reserved.members().entrySet()) {
                ZLinkSerialExecutionQueue mailbox = member.getKey();
                synchronized (mailbox) {
                    mailbox.materializePublished();
                    if (mailbox.active != null
                            || mailbox.suspendedLifecycle != null
                            || mailbox.suspendedContinuations() != 0
                            || !mailbox.continuationPending.isEmpty()
                            || mailbox.lifecyclePending.peekFirst() == null
                            || mailbox.lifecyclePending.peekFirst().relocationBoundary
                                    != member.getValue()) {
                        return null;
                    }
                }
            }
            for (var member : reserved.members().entrySet()) {
                Entry entry = member.getKey().takeNextForDrainLocked();
                if (entry == null || entry.relocationBoundary != member.getValue()) {
                    throw new IllegalStateException("shared Spot boundary selection changed");
                }
            }
            CompletableFuture<?>[] released =
                    reserved.members().values().stream()
                            .map(boundary -> boundary.reach().toCompletableFuture())
                            .toArray(CompletableFuture[]::new);
            CompletableFuture.allOf(released)
                    .whenComplete(
                            (ignored, failure) ->
                                    post(
                                            () -> {
                                                pendingBoundary = null;
                                                for (ZLinkSerialExecutionQueue mailbox :
                                                        reserved.members().keySet()) {
                                                    mailbox.finishShared(mailbox.active);
                                                }
                                            }));
            return CompletableFuture.completedFuture(null);
        }

        private void post(ZLinkSerialExecutionQueue mailbox) {
            ready.add(new SharedTurn(() -> mailbox.runSharedHead(spot), mailbox::rejectSharedHead));
            if (owned.compareAndSet(0, 1)) schedule();
        }

        private void post(Runnable turn) {
            ready.add(
                    new SharedTurn(
                            () -> {
                                turn.run();
                                return CompletableFuture.completedFuture(null);
                            },
                            ignored -> turn.run()));
            if (owned.compareAndSet(0, 1)) schedule();
        }

        private void schedule() {
            spot.submitWorker(this::drain, this::rejectReady);
        }

        private void rejectReady(RuntimeException failure) {
            BoundarySet boundary = pendingBoundary;
            if (boundary != null) {
                pendingBoundary = null;
                boundary.members()
                        .values()
                        .forEach(
                                member -> {
                                    member.reached.completeExceptionally(failure);
                                    member.released.complete(null);
                                });
            }
            SharedTurn turn;
            while ((turn = ready.poll()) != null) turn.reject().accept(failure);
            owned.set(0);
            if (!ready.isEmpty() && owned.compareAndSet(0, 1)) schedule();
        }

        private void drain() {
            long startedAtNanos = System.nanoTime();
            while (true) {
                SharedTurn turn = ready.poll();
                if (turn == null) {
                    owned.set(0);
                    if (!ready.isEmpty() && owned.compareAndSet(0, 1)) schedule();
                    return;
                }
                CompletionStage<Void> stage;
                SharedSpotGate previous = CURRENT_CONTROL.get();
                CURRENT_CONTROL.set(this);
                try {
                    stage = turn.run().get();
                } catch (RuntimeException | Error failure) {
                    owned.set(0);
                    throw failure;
                } finally {
                    if (previous == null) CURRENT_CONTROL.remove();
                    else CURRENT_CONTROL.set(previous);
                }
                if (!stage.toCompletableFuture().isDone()) {
                    continueAfter(stage);
                    return;
                }
                if (pausedMailbox != null) {
                    ZLinkSerialExecutionQueue mailbox = pausedMailbox;
                    pausedMailbox = null;
                    owned.set(0);
                    // Only the gate owner may inspect the materialized lanes. A racing owner
                    // must receive the retry through the concurrent ready queue instead.
                    if (!owned.compareAndSet(0, 1)) {
                        post(mailbox);
                        return;
                    }
                    mailbox.materializePublished();
                    if (mailbox.nextCandidate() != null) post(mailbox);
                }
                if (spot.ownerTimeBudgetNanos > 0
                        && System.nanoTime() - startedAtNanos >= spot.ownerTimeBudgetNanos) {
                    schedule();
                    return;
                }
            }
        }

        private void continueAfter(CompletionStage<Void> stage) {
            stage.whenComplete((ignored, failure) -> schedule());
        }

        private boolean isCurrentControlTurn() {
            return CURRENT_CONTROL.get() == this || spot.isCurrent();
        }

        public <T> CompletionStage<T> controlAsync(Supplier<T> operation) {
            Objects.requireNonNull(operation, "operation");
            if (isCurrentControlTurn()) return runNow(operation);
            CompletableFuture<T> result = new CompletableFuture<>();
            ready.add(
                    new SharedTurn(
                            () -> {
                                try {
                                    result.complete(operation.get());
                                } catch (RuntimeException | Error failure) {
                                    result.completeExceptionally(failure);
                                }
                                return CompletableFuture.completedFuture(null);
                            },
                            result::completeExceptionally));
            if (owned.compareAndSet(0, 1)) schedule();
            return result;
        }
    }

    public <T> CompletionStage<T> underSharedSpotGateAsync(Supplier<T> operation) {
        return sharedSpotGate == null ? runNow(operation) : sharedSpotGate.controlAsync(operation);
    }

    private static <T> CompletionStage<T> runNow(Supplier<T> operation) {
        try {
            return CompletableFuture.completedFuture(operation.get());
        } catch (RuntimeException | Error failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private void takeDurable(Entry entry) {
        if (entry.applicationJobOwnership != null) entry.applicationJobOwnership.takeDurable();
    }

    private void watchDurableCancellation(Entry entry) {
        entry.result.whenComplete(
                (ignored, failure) -> {
                    if (entry.result.isCancelled())
                        underSharedSpotGateAsync(
                                () -> {
                                    cancelPending(entry);
                                    return null;
                                });
                });
    }

    private void cancelPending(Entry entry) {
        boolean schedule;
        synchronized (this) {
            if (active == entry) return;
            materializePublished();
            boolean removed = applicationPending.remove(entry);
            updatePendingApplicationTailDurable();
            if (relocation != null)
                removed |= relocation.captured.remove(entry) | relocation.held.remove(entry);
            if (!removed) return;
            decrementOutstanding();
            schedule = requestDrainLocked();
        }
        try {
            release(entry);
            entry.relocationRelease.run();
        } finally {
            scheduleDrainIfNeeded(schedule, null);
        }
    }

    private synchronized void publish(Entry entry) {
        if (entry.ownerMailbox == null) entry.ownerMailbox = this;
        if (entry.lane == Lane.APPLICATION && !entry.continuation) {
            Entry tail = sharedSpotGate == null ? null : publishedApplication.peekLast();
            boolean durable =
                    tail == null
                            ? pendingApplicationTailDurable
                            : tail.applicationJobOwnership != null
                                    && tail.applicationJobOwnership.isDurable();
            if (durable) takeDurable(entry);
        }
        if (sharedSpotGate == null) {
            switch (entry.lane) {
                case APPLICATION -> appendApplicationPending(entry);
                case LIFECYCLE -> lifecyclePending.addLast(entry);
            }
            return;
        }
        if (entry.continuation) {
            publishedContinuation.add(entry);
        } else if (entry.lane == Lane.LIFECYCLE) {
            publishedLifecycle.add(entry);
        } else {
            publishedApplication.add(entry);
        }
    }

    // The owning gate mutates pending; the monitor publishes its resulting tail to ingress.
    private void updatePendingApplicationTailDurable() {
        Entry tail = applicationPending.peekLast();
        pendingApplicationTailDurable =
                tail != null
                        && tail.applicationJobOwnership != null
                        && tail.applicationJobOwnership.isDurable();
    }

    // A standalone queue calls this under its monitor; a shared Actor FIFO belongs to its gate.
    private void appendApplicationPending(Entry entry) {
        applicationPending.addLast(entry);
        updatePendingApplicationTailDurable();
    }

    // Observed only while the caller owns the queue's execution turn.
    List<ZLinkApplicationJobContext.QueuedOwnership> applicationPendingSnapshot() {
        return applicationPending.stream().map(entry -> entry.applicationJobOwnership).toList();
    }

    List<ZLinkApplicationJobContext.QueuedOwnership> publishedApplicationSnapshot() {
        return publishedApplication.stream().map(entry -> entry.applicationJobOwnership).toList();
    }

    void materializePublished() {
        if (sharedSpotGate == null) return;
        Entry entry;
        while ((entry = publishedApplication.peekFirst()) != null) {
            // Ingress reads the published tail, then this projection: the projection already
            // holds the moving tail's durability before the entry leaves the published tail.
            pendingApplicationTailDurable =
                    entry.applicationJobOwnership != null
                            && entry.applicationJobOwnership.isDurable();
            publishedApplication.pollFirst();
            applicationPending.addLast(entry);
        }
        while ((entry = publishedContinuation.poll()) != null) continuationPending.addLast(entry);
        while ((entry = publishedLifecycle.poll()) != null) lifecyclePending.addLast(entry);
    }

    private CompletionStage<Void> runSharedHead(ZLinkSerialExecutionQueue gateOwner) {
        materializePublished();
        preparePendingHead();
        SharedSpotGate.BoundarySet sharedBoundary = sharedSpotGate.pendingBoundary;
        if (sharedBoundary != null && sharedBoundary.members().containsKey(this)) {
            CompletionStage<Void> reached = sharedSpotGate.reachBoundaryIfReady();
            if (reached != null) return reached;
            if (continuationPending.isEmpty()
                    && !lifecyclePending.isEmpty()
                    && lifecyclePending.peekFirst().relocationBoundary
                            == sharedBoundary.members().get(this)) {
                return CompletableFuture.completedFuture(null);
            }
        }
        Entry entry = takeNextForDrainLocked();
        if (entry == null) {
            return CompletableFuture.completedFuture(null);
        }
        entry.ownerMailbox = entry.origin == null ? this : entry.origin.ownerMailbox;
        CompletionStage<Void> turn =
                gateOwner.invokeInline(
                        entry,
                        this == gateOwner
                                ? null
                                : () -> sharedSpotGate.post(() -> finish(entry, false)));
        if (turn == PAUSED_INVOCATION) {
            restorePaused(entry);
            return CompletableFuture.completedFuture(null);
        }
        if (this == gateOwner) {
            return turn.whenComplete(
                    (ignored, failure) -> {
                        if (entry.lane == Lane.LIFECYCLE && !entry.result.isDone()) {
                            suspendLifecycle(entry);
                        } else {
                            finish(entry, false);
                        }
                    });
        }
        return turn;
    }

    private void rejectSharedHead(RuntimeException failure) {
        materializePublished();
        Entry entry = takeNextForDrainLocked(false);
        if (entry == null) return;
        rejectUnstarted(entry, failure);
        finishShared(entry);
    }

    public synchronized void sealClosingAdmission() {
        trySealClosingAdmission(CLOSING_SEAL);
    }

    /**
     * The seal ends when the retained entries leave for the target, but the relocation does not:
     * until it settles, an abort can still give them back to this queue.
     */
    private synchronized boolean relocating() {
        return relocation != null || relocated;
    }

    private synchronized boolean trySealClosingAdmission(CompletableFuture<Void> seal) {
        if (relocation != null || relocated) {
            return false;
        }
        if (closingAdmissionSeal == null || seal == CLOSING_SEAL) {
            closingAdmissionSeal = seal;
        }
        return true;
    }

    private synchronized void reopenActorDestroyAdmission(CompletableFuture<Void> attempt) {
        if (closingAdmissionSeal == attempt) {
            closingAdmissionSeal = null;
        }
    }

    /**
     * Spec 03-spot-actor/04-actor-model §6.8: until the destroy attempt holding the seal publishes
     * Closing, a failed CAS reopens admission and the Actor stays Ready, so a request in that
     * window is retryable.
     */
    private boolean actorDestroyClosingPendingLocked() {
        return closingAdmissionSeal != null && !closingAdmissionSeal.isDone();
    }

    /**
     * Close step 3 (spec 03-spot-actor/06-spot-address-messaging §7) under this queue's admission
     * lock: a retained message already waiting behind the Close keeps retained admission open for
     * the next incarnation; otherwise the Closing seal ends it in the same decision, so a retained
     * message arriving later is refused before admission.
     *
     * @return whether a retained message waits behind the Close
     */
    public CompletionStage<Boolean> retainsPendingOrSealClosingAdmission() {
        return underSharedSpotGateAsync(this::retainsPendingOrSealClosingAdmissionDirect);
    }

    private synchronized boolean retainsPendingOrSealClosingAdmissionDirect() {
        materializePublished();
        LifecycleTransition transition = lifecycleTransitionLocked();
        if (transition != null
                && applicationPending.stream()
                        .anyMatch(
                                entry ->
                                        entry.message != null
                                                && transition.retains.test(entry.message))) {
            return true;
        }
        sealClosingAdmission();
        return false;
    }

    /**
     * The one admission decision of this queue (spec 03-spot-actor/06-spot-address-messaging §7): a
     * Closing seal rejects new work, a relocated owner reports the post-cut arrival, and otherwise
     * the queue accepts. A relocation seal is not a rejection; the caller holds the work.
     */
    private CompletionStage<Void> applicationAdmissionFailureLocked() {
        var rejection = admissionFailureLocked();
        if (rejection != null) return rejection;
        try {
            requireMailboxExecution(true);
            return null;
        } catch (systems.zlink.framework.errors.ZLinkFrameworkException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private CompletionStage<Void> admissionFailureLocked() {
        return admissionFailureLocked(null, ignored -> false, ZLinkFrameworkErrorKind.REJECTED);
    }

    private CompletionStage<Void> admissionFailureLocked(
            Object message, Predicate<Object> retains, ZLinkFrameworkErrorKind sealedKind) {
        return admissionFailureLocked(message, retains, sealedKind, true);
    }

    private CompletionStage<Void> admissionFailureLocked(
            Object message,
            Predicate<Object> retains,
            ZLinkFrameworkErrorKind sealedKind,
            boolean rejectRelocated) {
        // RelocationOut cleanup can also seal the queue. The old owner still owes Message Follow.
        if (rejectRelocated && relocated)
            return CompletableFuture.failedFuture(new RelocatedOwnerException());
        LifecycleTransition transition = lifecycleTransitionLocked();
        boolean closing = transition != null && transition.committed.getAsBoolean();
        boolean retainedMessage =
                (closingAdmissionSeal != null || closing) && retains.test(message);
        if (closingAdmissionSeal != null || closing && !retainedMessage) {
            if (lanePolicy instanceof ZLinkExecutionLanePolicy.Session) {
                return CompletableFuture.failedFuture(sessionShutdownFailure());
            }
            try {
                requireMailboxExecution(false);
            } catch (systems.zlink.framework.errors.ZLinkFrameworkException failure) {
                return CompletableFuture.failedFuture(failure);
            }
            if (retainedMessage) {
                return CompletableFuture.failedFuture(
                        ZLinkFrameworkErrorOrigin.ownerFenceRefusal(
                                "The Instance Spot incarnation released its authority."));
            }
            return CompletableFuture.failedFuture(
                    ZLinkFrameworkErrorOrigin.closingSpot(
                            closing
                                    ? ZLinkFrameworkErrorKind.NOT_FOUND
                                    : actorDestroyClosingPendingLocked()
                                            ? ZLinkFrameworkErrorKind.UNAVAILABLE
                                            : sealedKind));
        }
        return null;
    }

    private LifecycleTransition lifecycleTransitionLocked() {
        Entry owner = suspendedLifecycle == null ? active : suspendedLifecycle;
        return owner != null && owner.operation instanceof LifecycleTransition transition
                ? transition
                : null;
    }

    /**
     * Keeps accepted messages in this owner's FIFO while a lifecycle operation replaces its
     * incarnation.
     */
    public CompletionStage<Void> enqueueLifecycleTransition(
            Supplier<CompletionStage<Void>> operation,
            Function<Object, CompletionStage<Void>> dispatch,
            BooleanSupplier committed,
            Predicate<Object> retains) {
        return enqueueBarrierNext(
                new LifecycleTransition(operation, dispatch, committed, retains), null);
    }

    /**
     * Enqueues a Spot {@code Close} transition, refusing immediately with {@code UNAVAILABLE} when
     * a source relocation seal is active or already committed (spec 05-host-relocation-flow §12,
     * 06-spot-address-messaging §7).
     */
    public CompletionStage<Void> enqueueCloseTransition(
            Supplier<CompletionStage<Void>> operation,
            Function<Object, CompletionStage<Void>> dispatch,
            BooleanSupplier committed,
            Predicate<Object> retains) {
        EnqueueResult result;
        synchronized (this) {
            if (sourceRelocationSealedLocked()) {
                return CompletableFuture.failedFuture(sealedForRelocationFailure());
            }
            Supplier<CompletionStage<Void>> guarded =
                    () -> {
                        synchronized (ZLinkSerialExecutionQueue.this) {
                            if (sourceRelocationSealedLocked() && !committed.getAsBoolean()) {
                                return CompletableFuture.failedFuture(sealedForRelocationFailure());
                            }
                        }
                        return operation.get();
                    };
            result =
                    enqueueBarrierNextLocked(
                            new LifecycleTransition(guarded, dispatch, committed, retains), null);
        }
        scheduleDrainIfNeeded(result);
        return result.result();
    }

    /**
     * True when a source relocation seal or completed relocation owns this queue. A target staging
     * queue keeps {@link #activationPreparation} active so a pre-Ready {@code Close} waits behind
     * the staging seal until Ready (spec 06-spot-address-messaging §7).
     */
    private boolean sourceRelocationSealedLocked() {
        return relocated || (relocation != null && activationPreparation == null);
    }

    private static RuntimeException sealedForRelocationFailure() {
        return ZLinkFrameworkErrorOrigin.framework(
                ZLinkFrameworkErrorKind.UNAVAILABLE, "Spot is sealed for relocation");
    }

    /**
     * The original message is retained; its old handler closure is never replayed. The message's
     * retention intent remains available for admission after the Close transition has ended.
     */
    public CompletionStage<Void> enqueueMessage(
            Object message,
            Predicate<Object> retains,
            Supplier<CompletionStage<Void>> operation,
            Runnable release,
            CompletableFuture<Void> admission) {
        return enqueueMessageWire(message, retains, null, operation, release, admission);
    }

    /**
     * Enqueues a message whose accepted record bytes are supplied only if relocation captures it.
     */
    public CompletionStage<Void> enqueueMessage(
            Object message,
            Predicate<Object> retains,
            Supplier<byte[]> acceptedRecord,
            Supplier<CompletionStage<Void>> operation,
            Runnable release,
            CompletableFuture<Void> admission) {
        return enqueueMessageWire(
                message, retains, adaptPublicRecord(acceptedRecord), operation, release, admission);
    }

    private CompletionStage<Void> enqueueMessageWire(
            Object message,
            Predicate<Object> retains,
            Supplier<WireRecord> acceptedRecord,
            Supplier<CompletionStage<Void>> operation,
            Runnable release,
            CompletableFuture<Void> admission) {
        EnqueueResult result;
        synchronized (this) {
            Objects.requireNonNull(message, "message");
            CompletionStage<Void> rejected =
                    admissionFailureLocked(message, retains, ZLinkFrameworkErrorKind.NOT_FOUND);
            if (rejected != null) {
                if (admission != null)
                    rejected.whenComplete(
                            (ignored, failure) -> admission.completeExceptionally(failure));
                return rejected;
            }
            result =
                    enqueueAcceptedRecord(
                            null, acceptedRecord, operation, release, message, admission, null);
        }
        scheduleDrainIfNeeded(result);
        return result.result();
    }

    public CompletionStage<List<Object>> pendingMessages() {
        return underSharedSpotGateAsync(this::pendingMessagesDirect);
    }

    private synchronized List<Object> pendingMessagesDirect() {
        materializePublished();
        return applicationPending.stream()
                .map(entry -> entry.message)
                .filter(Objects::nonNull)
                .toList();
    }

    private final class LifecycleTransition implements Supplier<CompletionStage<Void>> {
        private final Supplier<CompletionStage<Void>> operation;
        private final Function<Object, CompletionStage<Void>> dispatch;
        private final BooleanSupplier committed;
        private final Predicate<Object> retains;
        private final CompletionStage<Void> preparationTerminal;

        private LifecycleTransition(
                Supplier<CompletionStage<Void>> operation,
                Function<Object, CompletionStage<Void>> dispatch,
                BooleanSupplier committed,
                Predicate<Object> retains) {
            this.operation = Objects.requireNonNull(operation, "operation");
            this.dispatch = Objects.requireNonNull(dispatch, "dispatch");
            this.committed = Objects.requireNonNull(committed, "committed");
            this.retains = Objects.requireNonNull(retains, "retains");
            ActivationPreparation<?> preparation = activationPreparation;
            preparationTerminal =
                    preparation == null
                            ? CompletableFuture.completedFuture(null)
                            : preparation.terminal;
        }

        @Override
        public CompletionStage<Void> get() {
            CompletionStage<Void> execution =
                    manageCurrentInTurn(
                            preparationTerminal.thenCompose(ignored -> operation.get()));
            // manageCurrentInTurn resumes completion on the owning gate. In shared mode
            // that gate owns pending entries; the monitor serializes nonshared queues.
            // The rewrite precedes application dispatch when this lifecycle item completes.
            return execution.whenComplete((ignored, failure) -> rewritePending(failure));
        }

        private void rewritePending(Throwable failure) {
            if (!committed.getAsBoolean()) return;
            if (failure != null) {
                failPendingApplications(failure);
                return;
            }
            synchronized (ZLinkSerialExecutionQueue.this) {
                materializePublished();
                for (Entry entry : applicationPending) {
                    entry.operation = () -> dispatchPending(entry);
                }
            }
        }

        private void commit() {
            List<Entry> discarded;
            synchronized (ZLinkSerialExecutionQueue.this) {
                materializePublished();
                discarded =
                        applicationPending.stream()
                                .filter(
                                        entry ->
                                                entry.message == null
                                                        || !retains.test(entry.message))
                                .toList();
                applicationPending.removeAll(discarded);
                updatePendingApplicationTailDurable();
                for (Entry entry : applicationPending) {
                    entry.operation = () -> dispatchPending(entry);
                }
                discarded.forEach(
                        entry -> {
                            release(entry);
                            decrementOutstanding();
                        });
            }
            for (Entry entry : discarded) {
                entry.relocationRelease.run();
                if (entry.message != null || entry.hasRelocationRecord()) {
                    entry.result.completeExceptionally(
                            ZLinkFrameworkErrorOrigin.closedSpot(
                                    ZLinkFrameworkErrorKind.NOT_FOUND));
                } else entry.result.complete(null);
            }
        }

        private CompletionStage<Void> dispatchPending(Entry entry) {
            if (entry.message != null) return dispatch.apply(entry.message);
            entry.relocationRelease.run();
            return entry.hasRelocationRecord()
                    ? CompletableFuture.failedFuture(
                            ZLinkFrameworkErrorOrigin.closedSpot(ZLinkFrameworkErrorKind.NOT_FOUND))
                    : CompletableFuture.completedFuture(null);
        }
    }

    /**
     * Reports a failure to accepted work that will never run. It starts no handler, so it needs
     * neither an application turn nor an execution that is open.
     */
    private void failPendingApplications(Throwable failure) {
        List<Entry> pending;
        List<CompletableFuture<Void>> quiescent;
        synchronized (this) {
            closingAdmissionSeal = CLOSING_SEAL;
            materializePublished();
            pending = new ArrayList<>(applicationPending);
            applicationPending.clear();
            updatePendingApplicationTailDurable();
            pending.forEach(entry -> decrementOutstanding());
            quiescent = takeQuiescenceWaitersIfReady();
        }
        rejectDiscarded(pending, failure, quiescent);
    }

    private void rejectDiscarded(
            List<Entry> discarded, Throwable failure, List<CompletableFuture<Void>> quiescent) {
        for (Entry entry : discarded) {
            release(entry);
            rejectUnstarted(entry, failure);
        }
        quiescent.forEach(waiter -> waiter.complete(null));
    }

    public CompletionStage<Void> commitLifecycleTransition() {
        return underSharedSpotGateAsync(
                () -> {
                    commitLifecycleTransitionDirect();
                    return null;
                });
    }

    private void commitLifecycleTransitionDirect() {
        LifecycleTransition transition;
        synchronized (this) {
            transition = lifecycleTransitionLocked();
        }
        if (transition == null)
            throw new IllegalStateException("lifecycle transition is not active");
        transition.commit();
    }

    public synchronized CompletionStage<Void> admitIngress(
            Supplier<CompletionStage<Void>> admission) {
        return admitIngress(admission, true);
    }

    private synchronized CompletionStage<Void> admitIngress(
            Supplier<CompletionStage<Void>> admission, boolean rejectRelocated) {
        Objects.requireNonNull(admission, "admission");
        CompletionStage<Void> rejection =
                admissionFailureLocked(
                        null, ignored -> false, ZLinkFrameworkErrorKind.REJECTED, rejectRelocated);
        return rejection == null ? admission.get() : rejection;
    }

    public ZLinkSerialExecutionQueue() {
        this(ZLinkExecutionLanePolicy.generic());
    }

    public ZLinkSerialExecutionQueue(ZLinkExecutionLanePolicy lanePolicy) {
        this(null, lanePolicy, DEFAULT_LIFECYCLE_BURST_LIMIT, DEFAULT_OWNER_TIME_BUDGET);
    }

    public ZLinkSerialExecutionQueue(Executor executor, ZLinkExecutionLanePolicy lanePolicy) {
        this(executor, lanePolicy, DEFAULT_LIFECYCLE_BURST_LIMIT, DEFAULT_OWNER_TIME_BUDGET);
    }

    public ZLinkSerialExecutionQueue(
            Executor executor,
            ZLinkExecutionLanePolicy lanePolicy,
            int lifecycleBurstLimit,
            Duration ownerTimeBudget) {
        this(
                executor,
                lanePolicy,
                lifecycleBurstLimit,
                ownerTimeBudget,
                (ZLinkSerialExecutionQueue) null);
    }

    private ZLinkSerialExecutionQueue(
            Executor executor,
            ZLinkExecutionLanePolicy lanePolicy,
            int lifecycleBurstLimit,
            Duration ownerTimeBudget,
            ZLinkSerialExecutionQueue timerOwner) {
        this(
                executor,
                lanePolicy,
                lifecycleBurstLimit,
                ownerTimeBudget,
                timerOwner,
                ArrayDeque::new);
    }

    ZLinkSerialExecutionQueue(
            Executor executor,
            ZLinkExecutionLanePolicy lanePolicy,
            Supplier<? extends ArrayDeque<Entry>> lifecyclePendingFactory) {
        this(
                executor,
                lanePolicy,
                DEFAULT_LIFECYCLE_BURST_LIMIT,
                DEFAULT_OWNER_TIME_BUDGET,
                null,
                lifecyclePendingFactory);
    }

    ZLinkSerialExecutionQueue(
            Executor executor,
            ZLinkExecutionLanePolicy lanePolicy,
            int lifecycleBurstLimit,
            Duration ownerTimeBudget,
            Deque<Entry> applicationPending) {
        this(
                executor,
                lanePolicy,
                lifecycleBurstLimit,
                ownerTimeBudget,
                null,
                ArrayDeque::new,
                applicationPending);
    }

    private ZLinkSerialExecutionQueue(
            Executor executor,
            ZLinkExecutionLanePolicy lanePolicy,
            int lifecycleBurstLimit,
            Duration ownerTimeBudget,
            ZLinkSerialExecutionQueue timerOwner,
            Supplier<? extends ArrayDeque<Entry>> lifecyclePendingFactory) {
        this(
                executor,
                lanePolicy,
                lifecycleBurstLimit,
                ownerTimeBudget,
                timerOwner,
                lifecyclePendingFactory,
                new ArrayDeque<>());
    }

    private ZLinkSerialExecutionQueue(
            Executor executor,
            ZLinkExecutionLanePolicy lanePolicy,
            int lifecycleBurstLimit,
            Duration ownerTimeBudget,
            ZLinkSerialExecutionQueue timerOwner,
            Supplier<? extends ArrayDeque<Entry>> lifecyclePendingFactory,
            Deque<Entry> applicationPending) {
        this.applicationPending = Objects.requireNonNull(applicationPending, "applicationPending");
        this.lifecyclePending =
                Objects.requireNonNull(lifecyclePendingFactory.get(), "lifecyclePending");
        if (lifecycleBurstLimit <= 0
                || ownerTimeBudget == null
                || ownerTimeBudget.isNegative()
                || ownerTimeBudget.isZero()) {
            throw new IllegalArgumentException("serial queue limits are invalid");
        }
        if (executor == null) {
            this.ownedExecutor = Executors.newVirtualThreadPerTaskExecutor();
            this.executor = ownedExecutor;
        } else {
            this.ownedExecutor = null;
            this.executor = executor;
        }
        this.lanePolicy = Objects.requireNonNull(lanePolicy, "lanePolicy");
        this.timerOwner = timerOwner;
        this.lifecycleBurstLimit = lifecycleBurstLimit;
        this.ownerTimeBudgetNanos = ownerTimeBudget.toNanos();
    }

    public CompletionStage<Optional<RelocationSeal>> relocationPreparationSeal() {
        return relocationPreparationSealWire()
                .thenApply(result -> result.map(ZLinkSerialExecutionQueue::publicSeal));
    }

    private CompletionStage<Optional<ZLinkQueuedWireRecord.Seal>> relocationPreparationSealWire() {
        return underSharedSpotGateAsync(
                () -> {
                    synchronized (this) {
                        return relocation == null ? Optional.empty() : Optional.of(relocation.seal);
                    }
                });
    }

    /** Creates a timer queue whose current turn can be identified by its owning Spot queue. */
    public static ZLinkSerialExecutionQueue spotTimer(
            Executor executor, ZLinkSerialExecutionQueue owner) {
        return new ZLinkSerialExecutionQueue(
                executor,
                ZLinkExecutionLanePolicy.spot(),
                DEFAULT_LIFECYCLE_BURST_LIMIT,
                DEFAULT_OWNER_TIME_BUDGET,
                Objects.requireNonNull(owner, "owner"));
    }

    public synchronized boolean steady() {
        return !relocating() && closingAdmissionSeal == null && lifecycleTransitionLocked() == null;
    }

    private volatile ZLinkSpotCloseCallAccess.ExecutionPolicy executionPolicy;

    void executionPolicy(ZLinkSpotCloseCallAccess.ExecutionPolicy policy) {
        executionPolicy = policy;
        if (policy
                instanceof
                systems.zlink.framework.runtime.internal.execution.ZLinkExecutionAvailability
                        availability) availability.onResume(this::resumePending);
    }

    private static final CompletableFuture<Void> PAUSED_INVOCATION =
            CompletableFuture.completedFuture(null);

    void requireExecution(boolean application) {
        ZLinkSpotCloseCallAccess.ExecutionPolicy policy = executionPolicy;
        if (policy != null) policy.check(application);
    }

    void requireStartedExecution(boolean application) {
        ZLinkSpotCloseCallAccess.ExecutionPolicy policy = executionPolicy;
        if (policy != null) policy.checkStarted(application);
    }

    ZLinkSpotCloseCallAccess.StartOutcome tryStartExecution(boolean application) {
        ZLinkSpotCloseCallAccess.ExecutionPolicy policy = executionPolicy;
        return policy == null
                ? ZLinkSpotCloseCallAccess.StartOutcome.ALLOW
                : policy.tryStart(application);
    }

    private ZLinkSpotCloseCallAccess.StartOutcome tryStartEntryExecution(Entry entry) {
        if (entry == null) return ZLinkSpotCloseCallAccess.StartOutcome.ALLOW;
        ZLinkSerialExecutionQueue mailbox = entry.ownerMailbox == null ? this : entry.ownerMailbox;
        return mailbox.tryStartMailboxExecution(!isLifecycleTurn(entry));
    }

    private ZLinkSpotCloseCallAccess.StartOutcome tryStartMailboxExecution(boolean application) {
        boolean paused =
                tryStartExecution(application) == ZLinkSpotCloseCallAccess.StartOutcome.PAUSED;
        if (timerOwner != null
                && timerOwner.tryStartExecution(application)
                        == ZLinkSpotCloseCallAccess.StartOutcome.PAUSED) {
            paused = true;
        }
        return paused
                ? ZLinkSpotCloseCallAccess.StartOutcome.PAUSED
                : ZLinkSpotCloseCallAccess.StartOutcome.ALLOW;
    }

    private void requireEntryExecution(Entry entry) {
        if (entry == null) return;
        ZLinkSerialExecutionQueue mailbox = entry.ownerMailbox == null ? this : entry.ownerMailbox;
        mailbox.requireMailboxExecution(!isLifecycleTurn(entry));
    }

    private void requireStartedEntryExecution(Entry entry) {
        if (entry == null) return;
        ZLinkSerialExecutionQueue mailbox = entry.ownerMailbox == null ? this : entry.ownerMailbox;
        mailbox.requireStartedMailboxExecution(!isLifecycleTurn(entry));
    }

    private void requireMailboxExecution(boolean application) {
        requireExecution(application);
        if (timerOwner != null) timerOwner.requireExecution(application);
    }

    private void requireStartedMailboxExecution(boolean application) {
        requireStartedExecution(application);
        if (timerOwner != null) timerOwner.requireStartedExecution(application);
    }

    private void restorePaused(Entry entry) {
        if (sharedSpotGate != null) {
            if (active != entry) return;
            active = null;
            if (!entry.continuation) entry.started = 0L;
            turnClaimedAtNanos = 0;
            if (entry.continuation) {
                continuationPending.addFirst(entry);
            } else {
                applicationPending.addFirst(entry);
                updatePendingApplicationTailDurable();
            }
            sharedSpotGate.pausedMailbox = this;
            return;
        }
        boolean schedule;
        synchronized (this) {
            if (active != entry) return;
            active = null;
            if (!entry.continuation) entry.started = 0L;
            turnClaimedAtNanos = 0;
            if (entry.continuation) {
                continuationPending.addFirst(entry);
            } else {
                applicationPending.addFirst(entry);
                updatePendingApplicationTailDurable();
            }
            schedule = requestDrainLocked();
        }
        scheduleDrainIfNeeded(schedule, null);
    }

    /** Cancel accepted application work using the queue's existing ownership/release path. */
    public CompletionStage<Void> discardApplications() {
        if (lanePolicy instanceof ZLinkExecutionLanePolicy.Session) {
            // Both STREAM lanes run application callbacks.
            discardSessionTurns();
            return CompletableFuture.completedFuture(null);
        }
        return underSharedSpotGateAsync(
                () -> {
                    List<Entry> pending;
                    List<CompletableFuture<Void>> quiescent;
                    boolean schedule;
                    synchronized (this) {
                        closingAdmissionSeal = CLOSING_SEAL;
                        materializePublished();
                        // Owner discard (Location runtime §5.1) releases the target hold so
                        // OnClosing can proceed (Host relocation §14, Location runtime §8.3).
                        if (relocation != null && relocation.retained == null) {
                            restoreRelocationLocked();
                        }
                        pending = new ArrayList<>(applicationPending);
                        applicationPending.clear();
                        updatePendingApplicationTailDurable();
                        var continuations =
                                continuationPending.stream()
                                        .filter(entry -> !isLifecycleTurn(entry))
                                        .toList();
                        continuationPending.removeAll(continuations);
                        pending.addAll(continuations);
                        pending.forEach(entry -> decrementOutstanding());
                        quiescent = takeQuiescenceWaitersIfReady();
                        schedule = requestDrainLocked();
                    }
                    for (Entry entry : pending) {
                        release(entry);
                        entry.relocationRelease.run();
                        completeDiscardedApplication(entry);
                    }
                    quiescent.forEach(waiter -> waiter.complete(null));
                    scheduleDrainIfNeeded(schedule, null);
                    return null;
                });
    }

    /** Seals a STREAM session queue and releases both lanes' unstarted turns. */
    private void discardSessionTurns() {
        List<Entry> discarded;
        List<CompletableFuture<Void>> quiescent;
        synchronized (this) {
            closingAdmissionSeal = CLOSING_SEAL;
            discarded = new ArrayList<>(applicationPending);
            discarded.addAll(lifecyclePending);
            discarded.addAll(continuationPending);
            applicationPending.clear();
            updatePendingApplicationTailDurable();
            lifecyclePending.clear();
            continuationPending.clear();
            discarded.forEach(entry -> decrementOutstanding());
            quiescent = takeQuiescenceWaitersIfReady();
        }
        rejectDiscarded(discarded, sessionShutdownFailure(), quiescent);
    }

    private static RuntimeException sessionShutdownFailure() {
        return ZLinkFrameworkErrorOrigin.framework(
                ZLinkFrameworkErrorKind.SHUTTING_DOWN, "STREAM session is shutting down");
    }

    private void completeDiscardedApplication(Entry entry) {
        try {
            requireEntryExecution(entry);
        } catch (systems.zlink.framework.errors.ZLinkFrameworkException failure) {
            entry.result.completeExceptionally(failure);
            return;
        }
        entry.result.cancel(false);
    }

    public void close() {
        assert assertRelocationBoundariesFinished();
        sealClosingAdmission();
        if (ownedExecutor != null) {
            ownedExecutor.shutdown();
        }
    }

    private boolean assertRelocationBoundariesFinished() {
        if (sharedSpotGate != null && !sharedSpotGate.isCurrentControlTurn()) {
            // drain() rethrows AssertionError from this posted turn on the gate worker.
            sharedSpotGate.post(() -> assertRelocationBoundariesFinishedDirect());
            return true;
        }
        return assertRelocationBoundariesFinishedDirect();
    }

    private synchronized boolean assertRelocationBoundariesFinishedDirect() {
        materializePublished();
        List<String> pending = new ArrayList<>();
        if (active != null
                && active.relocationBoundary != null
                && !active.relocationBoundary.finished.isDone()) {
            pending.add("relocation boundary:" + active.sequence);
        }
        if (suspendedLifecycle != null
                && suspendedLifecycle.relocationBoundary != null
                && !suspendedLifecycle.relocationBoundary.finished.isDone()) {
            pending.add("relocation boundary:" + suspendedLifecycle.sequence);
        }
        for (Entry entry : lifecyclePending) {
            if (entry.relocationBoundary != null && !entry.relocationBoundary.finished.isDone()) {
                pending.add("relocation boundary:" + entry.sequence);
            }
        }
        if (!pending.isEmpty()) {
            throw new AssertionError("incomplete drain work: " + pending);
        }
        return true;
    }

    /**
     * Rejection raised when a turn reaches this queue after its relocation cut finished. The typed
     * form lets the ingress owner tell a post-cut arrival apart from an ordinary admission failure
     * and re-route it through the relocation forward instead of dropping it (spec
     * server/03-spot-actor/08-routing.ko.md:222).
     */
    public static final class RelocatedOwnerException extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        public RelocatedOwnerException() {
            super("queue owner has relocated");
        }
    }

    /** Enqueues accepted work, holding it while execution authority is paused. */
    public CompletionStage<Void> enqueue(
            Supplier<CompletionStage<Void>> operation, CompletableFuture<Void> admission) {
        return enqueueResult(operation, () -> {}, admission, this::admissionFailureLocked)
                .reportAdmissionRejection(admission);
    }

    /** Rejects new application operations without execution authority (Location runtime §5). */
    CompletionStage<Void> enqueueApplication(
            Supplier<CompletionStage<Void>> operation, CompletableFuture<Void> admission) {
        return enqueueResult(
                        operation, () -> {}, admission, this::applicationAdmissionFailureLocked)
                .reportAdmissionRejection(admission);
    }

    /** Enqueues work whose admission was already decided by its owner queue. */
    public CompletionStage<Void> enqueuePreviouslyAccepted(
            Supplier<CompletionStage<Void>> operation) {
        EnqueueResult result;
        synchronized (this) {
            result = enqueueAccepted(null, operation);
        }
        scheduleDrainIfNeeded(result);
        return result.result();
    }

    /** Returns an Actor candidate rejection without completing the public admission. */
    CompletionStage<Void> enqueueActor(
            Supplier<CompletionStage<Void>> operation,
            Runnable release,
            CompletableFuture<Void> admission) {
        return enqueueResult(operation, release, admission, this::applicationAdmissionFailureLocked)
                .result();
    }

    /**
     * Enqueues the disconnect notification of this queue's Actor. A Closing seal decides it by its
     * result (spec 03-spot-actor/04-actor-model §6.8): while the CAS runs, the notification keeps
     * its FIFO position without starting. The Actor that a failed CAS keeps receives it before any
     * later message; an Actor that ends receives none.
     */
    CompletionStage<Void> enqueueActorDisconnect(Supplier<CompletionStage<Void>> operation) {
        EnqueueResult result;
        synchronized (this) {
            CompletableFuture<Void> seal = closingAdmissionSeal;
            if (seal == null) {
                CompletionStage<Void> rejection = applicationAdmissionFailureLocked();
                if (rejection != null) return rejection;
                result = enqueueAccepted(null, operation);
            } else if (seal.isDone()) {
                return CompletableFuture.completedFuture(null);
            } else {
                var actorKept = seal.handle((closing, refused) -> refused != null);
                result = enqueueAccepted(null, ZLinkConfirmedReplay.after(actorKept, operation));
            }
        }
        scheduleDrainIfNeeded(result);
        return result.result();
    }

    private EnqueueResult enqueueResult(
            Supplier<CompletionStage<Void>> operation,
            Runnable release,
            CompletableFuture<Void> admission,
            Supplier<CompletionStage<Void>> admissionCheck) {
        EnqueueResult result;
        synchronized (this) {
            CompletionStage<Void> rejection = admissionCheck.get();
            if (rejection != null) return new EnqueueResult(rejection, false, null);
            result = enqueueAccepted(null, operation, release, null, admission);
        }
        scheduleDrainIfNeeded(result);
        return result;
    }

    /** Enforces execution gate §6 before a public Spot Close submits work. */
    void ensureSpotCloseCallAllowed() {
        if (isLifecycleCurrent()) {
            throw ZLinkFrameworkErrorOrigin.framework(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    "A Spot cannot close itself from its lifecycle callback.");
        }
    }

    /** Returns whether this queue currently owns the calling thread's lifecycle serial turn. */
    boolean isLifecycleCurrent() {
        SerialTurn turn = currentTurn();
        return isCurrent() && turn != null && isLifecycleTurn(turn.entry());
    }

    /**
     * Returns whether this queue currently owns the calling thread's serial turn. Internal dispatch
     * composition uses this to avoid waiting on a turn that was enqueued behind the operation
     * currently executing on this queue.
     */
    public boolean isCurrent() {
        SerialTurn turn = currentTurn();
        return turn != null
                && (turn.queue() == this
                        || turn.entry() != null && turn.entry().ownerMailbox == this);
    }

    /**
     * Internal lifecycle barrier that runs immediately after the active turn and before previously
     * queued application turns.
     */
    public CompletionStage<Void> enqueueBarrierNext(
            Supplier<CompletionStage<Void>> operation, CompletableFuture<Void> admission) {
        EnqueueResult result;
        RuntimeException failure = null;
        synchronized (this) {
            if (relocated) {
                failure = new RelocatedOwnerException();
            } else if (closingAdmissionSeal != null
                    && lanePolicy instanceof ZLinkExecutionLanePolicy.Session) {
                failure = sessionShutdownFailure();
            }
            result = failure == null ? enqueueBarrierNextLocked(operation, admission) : null;
        }
        if (failure != null) {
            if (admission != null) admission.completeExceptionally(failure);
            return CompletableFuture.failedFuture(failure);
        }
        scheduleDrainIfNeeded(result);
        return result.result();
    }

    /** Holds one lifecycle item from initialization through local publication. */
    public <T> CompletionStage<T> prepareActivation(Supplier<CompletionStage<T>> initialize) {
        ActivationPreparation<T> preparation = new ActivationPreparation<>(initialize);
        synchronized (this) {
            if (activationPreparation != null)
                throw new IllegalStateException("activation preparation already owned");
            activationPreparation = preparation;
        }
        enqueueLifecycleBarrier(preparation)
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null) {
                                preparation.prepared.completeExceptionally(failure);
                                preparation.continued.completeExceptionally(failure);
                            }
                        });
        return preparation.prepared.minimalCompletionStage();
    }

    public CompletionStage<Void> openActivationPreparationAdmission(Predicate<Object> firstRecord) {
        return underSharedSpotGateAsync(
                () -> {
                    boolean schedule;
                    synchronized (this) {
                        materializePublished();
                        ActivationPreparation<?> preparation = activationPreparation;
                        if (preparation != null) {
                            for (Entry entry : applicationPending) {
                                if (firstRecord.test(entry.message)) {
                                    applicationPending.remove(entry);
                                    applicationPending.addFirst(entry);
                                    updatePendingApplicationTailDurable();
                                    preparation.admission.complete(entry);
                                    break;
                                }
                            }
                        }
                        schedule = requestDrainLocked();
                    }
                    scheduleDrainIfNeeded(schedule, null);
                    return null;
                });
    }

    public CompletionStage<Void> finishActivationPreparation() {
        return completePreparation(() -> CompletableFuture.completedFuture(null));
    }

    /** Resumes initialization within the preparation's existing lifecycle item. */
    public CompletionStage<Void> continueActivationPreparation(
            Supplier<CompletionStage<Void>> operation) {
        Objects.requireNonNull(operation, "operation");
        return underSharedSpotGateAsync(() -> activationPreparation)
                .thenCompose(
                        preparation -> {
                            if (preparation == null)
                                return CompletableFuture.failedFuture(
                                        new IllegalStateException(
                                                "activation preparation is not owned"));
                            if (!preparation.continuation.complete(operation))
                                return CompletableFuture.failedFuture(
                                        new IllegalStateException(
                                                "activation preparation already resumed"));
                            return preparation.continued.minimalCompletionStage();
                        });
    }

    public CompletionStage<Void> discardActivationPreparation() {
        return discardActivationPreparation(
                new IllegalStateException("Spot activation was discarded"));
    }

    public CompletionStage<Void> discardActivationPreparation(Throwable failure) {
        return completePreparation(
                () ->
                        underSharedSpotGateAsync(
                                () -> {
                                    failPendingApplications(failure);
                                    return null;
                                }));
    }

    private CompletionStage<Void> completePreparation(
            Supplier<CompletionStage<Void>> cleanupAction) {
        return underSharedSpotGateAsync(() -> activationPreparation)
                .thenCompose(
                        preparation -> {
                            if (preparation == null) return CompletableFuture.completedFuture(null);
                            return cleanupAction
                                    .get()
                                    .handle((ignored, cleanupFailure) -> cleanupFailure)
                                    .thenCompose(
                                            terminalFailure ->
                                                    underSharedSpotGateAsync(
                                                            () -> {
                                                                synchronized (this) {
                                                                    if (activationPreparation
                                                                            != preparation)
                                                                        return null;
                                                                    activationPreparation = null;
                                                                }
                                                                if (terminalFailure != null)
                                                                    failPendingApplications(
                                                                            terminalFailure);
                                                                preparation.continuation.complete(
                                                                        () ->
                                                                                CompletableFuture
                                                                                        .completedFuture(
                                                                                                null));
                                                                if (terminalFailure == null)
                                                                    preparation.terminal.complete(
                                                                            null);
                                                                else
                                                                    preparation.terminal
                                                                            .completeExceptionally(
                                                                                    terminalFailure);
                                                                return null;
                                                            }));
                        });
    }

    public void resumePending() {
        boolean schedule;
        synchronized (this) {
            schedule = requestDrainLocked();
        }
        scheduleDrainIfNeeded(schedule, null);
    }

    private static final class ActivationPreparation<T> implements Supplier<CompletionStage<Void>> {
        private final Supplier<CompletionStage<T>> initialize;
        private final CompletableFuture<T> prepared = new CompletableFuture<>();
        private final CompletableFuture<Void> terminal = new CompletableFuture<>();
        private final CompletableFuture<Entry> admission = new CompletableFuture<>();
        private final CompletableFuture<Supplier<CompletionStage<Void>>> continuation =
                new CompletableFuture<>();
        private final CompletableFuture<Void> continued = new CompletableFuture<>();

        private ActivationPreparation(Supplier<CompletionStage<T>> initialize) {
            this.initialize = initialize;
        }

        @Override
        public CompletionStage<Void> get() {
            CompletionStage<T> initialization;
            try {
                initialization = Objects.requireNonNull(initialize.get(), "initialization result");
            } catch (RuntimeException | Error failure) {
                initialization = CompletableFuture.failedFuture(failure);
            }
            return manageCurrentInTurn(initialization)
                    .handle(
                            (value, failure) -> {
                                if (failure == null) prepared.complete(value);
                                else {
                                    prepared.completeExceptionally(failure);
                                }
                                return null;
                            })
                    // Ready publication and the first terminal share this lifecycle item (execution
                    // gate §7).
                    .thenCompose(ignored -> yieldCurrent(continuation))
                    .thenCompose(
                            operation -> {
                                CompletionStage<Void> stage;
                                try {
                                    stage =
                                            Objects.requireNonNull(
                                                    operation.get(), "continuation result");
                                } catch (RuntimeException | Error failure) {
                                    stage = CompletableFuture.failedFuture(failure);
                                }
                                return manageCurrentInTurn(stage)
                                        .handle(
                                                (ignored, failure) -> {
                                                    if (failure == null) continued.complete(null);
                                                    else continued.completeExceptionally(failure);
                                                    return null;
                                                });
                            })
                    .thenCompose(ignored -> yieldCurrent(terminal));
        }
    }

    public CompletionStage<Void> enqueueLifecycleAdmission(
            Supplier<CompletionStage<Void>> operation) {
        EnqueueResult result;
        synchronized (this) {
            Objects.requireNonNull(operation, "operation");
            CompletionStage<Void> rejection = admissionFailureLocked();
            if (rejection != null) {
                return rejection;
            }
            result =
                    enqueueBarrierNextLocked(
                            () -> {
                                CompletionStage<Void> refused;
                                synchronized (ZLinkSerialExecutionQueue.this) {
                                    refused =
                                            admissionFailureLocked(
                                                    null,
                                                    ignored -> false,
                                                    ZLinkFrameworkErrorKind.NOT_FOUND);
                                }
                                return refused == null ? operation.get() : refused;
                            });
        }
        scheduleDrainIfNeeded(result);
        return result.result();
    }

    private EnqueueResult enqueueBarrierNextLocked(Supplier<CompletionStage<Void>> operation) {
        return enqueueBarrierNextLocked(operation, null);
    }

    private EnqueueResult enqueueBarrierNextLocked(
            Supplier<CompletionStage<Void>> operation, CompletableFuture<Void> admission) {
        Objects.requireNonNull(operation, "operation");
        if (nextSequence == Long.MAX_VALUE) {
            throw new IllegalStateException("queue sequence exhausted");
        }
        Entry entry =
                new Entry(
                        nextSequence++,
                        (WireRecord) null,
                        operation,
                        () -> {},
                        new CompletableFuture<>(),
                        ZLinkFlowContext.current(),
                        null,
                        Lane.LIFECYCLE,
                        false,
                        admission,
                        !(lanePolicy instanceof ZLinkExecutionLanePolicy.Session));
        incrementOutstanding();
        if (relocation != null) {
            holdRelocationEntry(entry);
            return new EnqueueResult(entry, false);
        }
        publish(entry);
        return new EnqueueResult(entry, requestDrainLocked(entry));
    }

    /**
     * Internal lifecycle barrier that runs after every application turn accepted before this call.
     * Unlike application admission, this barrier remains available after relocation has committed
     * so the old owner can release local resources.
     */
    public CompletionStage<Void> enqueueLifecycleBarrier(
            Supplier<CompletionStage<Void>> operation) {
        EnqueueResult result;
        synchronized (this) {
            Objects.requireNonNull(operation, "operation");
            if (relocation != null) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("queue relocation is in progress"));
            }
            result = enqueueLifecycleBarrierLocked(operation);
        }
        scheduleDrainIfNeeded(result);
        return result.result();
    }

    /**
     * Enqueues OnClosing (host relocation §14). A sealed queue holds an empty entry that ends with
     * the seal, whether the queue kept or lost its work, and OnClosing follows that entry.
     */
    CompletionStage<Void> enqueueClosing(Supplier<CompletionStage<Void>> operation) {
        EnqueueResult result;
        boolean sealed;
        synchronized (this) {
            sealed = relocation != null;
            result =
                    sealed
                            ? enqueueAccepted(null, () -> CompletableFuture.completedFuture(null))
                            : enqueueLifecycleBarrierLocked(operation);
        }
        scheduleDrainIfNeeded(result);
        return sealed
                ? result.result()
                        .handle((ignored, failure) -> enqueueClosing(operation))
                        .thenCompose(closing -> closing)
                : result.result();
    }

    private EnqueueResult enqueueLifecycleBarrierLocked(Supplier<CompletionStage<Void>> operation) {
        if (nextSequence == Long.MAX_VALUE) {
            throw new IllegalStateException("queue sequence exhausted");
        }
        Entry entry =
                new Entry(
                        nextSequence++,
                        (WireRecord) null,
                        operation,
                        () -> {},
                        new CompletableFuture<>(),
                        ZLinkFlowContext.current(),
                        null,
                        Lane.LIFECYCLE,
                        false,
                        null,
                        !(lanePolicy instanceof ZLinkExecutionLanePolicy.Session));
        incrementOutstanding();
        publish(entry);
        return new EnqueueResult(entry, requestDrainLocked(entry));
    }

    /** Atomically transfers a non-executing relocation prefix into its existing owner FIFO. */
    CompletionStage<java.util.List<CompletableFuture<Void>>> admitDurablePrefix(
            List<ZLinkQueuedWireRecord> records,
            java.util.function.BiFunction<
                            ZLinkQueuedWireRecord,
                            CompletableFuture<Void>,
                            Supplier<CompletionStage<Void>>>
                    replay,
            systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue jobs) {
        return underSharedSpotGateAsync(
                () -> {
                    List<CompletableFuture<Void>> terminals =
                            records.stream().map(record -> new CompletableFuture<Void>()).toList();
                    List<Entry> acceptedEntries = new ArrayList<>(records.size());
                    boolean schedule = false;
                    try {
                        List<Supplier<CompletionStage<Void>>> operations =
                                new ArrayList<>(records.size());
                        for (int index = 0; index < records.size(); index++)
                            operations.add(
                                    Objects.requireNonNull(
                                            replay.apply(records.get(index), terminals.get(index)),
                                            "replay operation"));
                        synchronized (this) {
                            CompletionStage<Void> rejection = admissionFailureLocked();
                            if (rejection != null) rejection.toCompletableFuture().join();
                            if (records.size() > Long.MAX_VALUE - nextSequence)
                                throw new IllegalStateException("queue sequence exhausted");
                            if (relocation != null
                                    && records.size() > Long.MAX_VALUE - relocation.acceptanceEpoch)
                                throw new IllegalStateException(
                                        "relocation ingress epoch exhausted");
                            for (int index = 0; index < records.size(); index++) {
                                var record = records.get(index);
                                EnqueueResult accepted;
                                WireRecord payload = record.payload();
                                try (var scope =
                                        ZLinkApplicationJobContext.enterDurable(
                                                jobs, false, payload.payload().length)) {
                                    accepted =
                                            enqueueAccepted(
                                                    payload,
                                                    operations.get(index),
                                                    () -> {},
                                                    null,
                                                    null,
                                                    terminals.get(index));
                                }
                                schedule |= accepted.scheduleDrain();
                                acceptedEntries.add(accepted.entry());
                            }
                        }
                    } catch (RuntimeException | Error failure) {
                        terminals.forEach(terminal -> terminal.completeExceptionally(failure));
                        throw failure;
                    }
                    for (Entry entry : acceptedEntries) {
                        watchDurableCancellation(entry);
                        settleAdmission(entry);
                    }
                    scheduleDrainIfNeeded(schedule, null);
                    return List.copyOf(terminals);
                });
    }

    public CompletionStage<Void> enqueueRelocatable(
            byte[] record,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        return enqueueRelocatableWire(
                copyPublicRecord(record), operation, relocationRelease, admission);
    }

    private CompletionStage<Void> enqueueRelocatableWire(
            WireRecord record,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        EnqueueResult result;
        CompletionStage<Void> rejection;
        synchronized (this) {
            Objects.requireNonNull(record, "record");
            Objects.requireNonNull(relocationRelease, "relocationRelease");
            rejection = applicationAdmissionFailureLocked();
            result =
                    rejection == null
                            ? enqueueAccepted(record, operation, relocationRelease, null, admission)
                            : null;
        }
        if (rejection != null) {
            if (admission != null) {
                rejection.whenComplete((done, failure) -> admission.completeExceptionally(failure));
            }
            return rejection;
        }
        scheduleDrainIfNeeded(result);
        return result.result();
    }

    /**
     * Enqueues a relocatable turn without materializing its relocation record until a relocation
     * seal captures the turn.
     */
    public CompletionStage<Void> enqueueRelocatableLazyRecord(
            Supplier<byte[]> record,
            long recordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        return enqueueRelocatableLazyRecordWire(
                adaptPublicRecord(record), recordSizeHint, operation, relocationRelease, admission);
    }

    private CompletionStage<Void> enqueueRelocatableLazyRecordWire(
            Supplier<WireRecord> record,
            long recordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        EnqueueResult result =
                enqueueRelocatableLazyRecordResult(
                        record, recordSizeHint, operation, relocationRelease, admission);
        return result.reportAdmissionRejection(admission);
    }

    /** Returns an Actor candidate rejection without completing the public admission. */
    public CompletionStage<Void> enqueueActorRelocatableLazyRecord(
            Supplier<byte[]> record,
            long recordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        return enqueueActorRelocatableLazyRecordWire(
                adaptPublicRecord(record), recordSizeHint, operation, relocationRelease, admission);
    }

    private CompletionStage<Void> enqueueActorRelocatableLazyRecordWire(
            Supplier<WireRecord> record,
            long recordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        return enqueueRelocatableLazyRecordResult(
                        record, recordSizeHint, operation, relocationRelease, admission)
                .result();
    }

    private EnqueueResult enqueueRelocatableLazyRecordResult(
            Supplier<WireRecord> record,
            long recordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        EnqueueResult result = null;
        CompletionStage<Void> immediate = null;
        synchronized (this) {
            Objects.requireNonNull(record, "record");
            Objects.requireNonNull(operation, "operation");
            Objects.requireNonNull(relocationRelease, "relocationRelease");
            if (recordSizeHint < 0) {
                throw new IllegalArgumentException("recordSizeHint must be non-negative");
            }
            immediate = applicationAdmissionFailureLocked();
            if (immediate == null) {
                if (nextSequence == Long.MAX_VALUE) {
                    throw new IllegalStateException("queue sequence exhausted");
                }
                if (relocation != null) {
                    Entry held =
                            holdRelocationIngress(record, operation, relocationRelease, admission);
                    result = new EnqueueResult(held, false);
                    // Account for the held job after leaving the execution gate.
                    immediate = held.result;
                }
            }
            Entry entry =
                    immediate == null
                            ? new Entry(
                                    nextSequence++,
                                    record,
                                    operation,
                                    relocationRelease,
                                    null,
                                    ZLinkFlowContext.current(),
                                    null,
                                    Lane.APPLICATION,
                                    false,
                                    admission)
                            : null;
            if (entry != null) {
                incrementOutstanding();
                publish(entry);
            }
            if (entry != null) result = new EnqueueResult(entry, requestDrainLocked(entry));
        }
        if (result != null) {
            scheduleDrainIfNeeded(result);
            return result;
        }
        return new EnqueueResult(immediate, false, null);
    }

    public boolean tryEnqueue(Supplier<CompletionStage<Void>> operation) {
        return tryEnqueue(operation, () -> {});
    }

    public boolean tryEnqueue(Supplier<CompletionStage<Void>> operation, Runnable release) {
        return tryEnqueueLazyRecord(null, operation, release);
    }

    private boolean tryEnqueueLazyRecord(
            Supplier<WireRecord> record,
            Supplier<CompletionStage<Void>> operation,
            Runnable release) {
        EnqueueResult result;
        synchronized (this) {
            if (admissionFailureLocked() != null) {
                return false;
            }
            result = enqueueAcceptedRecord(null, record, operation, release, null, null, null);
        }
        scheduleDrainIfNeeded(result);
        return true;
    }

    public boolean tryEnqueueRelocatable(byte[] record, Supplier<CompletionStage<Void>> operation) {
        return tryEnqueueRelocatableWire(copyPublicRecord(record), operation);
    }

    private boolean tryEnqueueRelocatableWire(
            WireRecord record, Supplier<CompletionStage<Void>> operation) {
        EnqueueResult result;
        synchronized (this) {
            Objects.requireNonNull(record, "record");
            if (admissionFailureLocked() != null) {
                return false;
            }
            result = enqueueAccepted(record, operation);
        }
        scheduleDrainIfNeeded(result);
        return true;
    }

    // Public queue records carry opaque bytes. Framework records already have a wire header.
    private static WireRecord copyPublicRecord(byte[] bytes) {
        return new WireRecord(
                ServiceWireV1.FrozenRecord.getDefaultInstance(),
                Objects.requireNonNull(bytes, "record").clone());
    }

    private static Supplier<WireRecord> adaptPublicRecord(Supplier<byte[]> record) {
        return record == null
                ? null
                : () -> {
                    byte[] bytes = record.get();
                    return bytes == null ? null : copyPublicRecord(bytes);
                };
    }

    private EnqueueResult enqueueAccepted(
            WireRecord record, Supplier<CompletionStage<Void>> operation) {
        return enqueueAccepted(record, operation, () -> {});
    }

    private EnqueueResult enqueueAccepted(
            WireRecord record,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease) {
        return enqueueAccepted(record, operation, relocationRelease, null, null);
    }

    private EnqueueResult enqueueAccepted(
            WireRecord record,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            Object message,
            CompletableFuture<Void> admission) {
        return enqueueAccepted(record, operation, relocationRelease, message, admission, null);
    }

    private EnqueueResult enqueueAccepted(
            WireRecord record,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            Object message,
            CompletableFuture<Void> admission,
            CompletableFuture<Void> terminal) {
        return enqueueAcceptedRecord(
                record, null, operation, relocationRelease, message, admission, terminal);
    }

    private EnqueueResult enqueueAcceptedRecord(
            WireRecord record,
            Supplier<WireRecord> lazyRecord,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            Object message,
            CompletableFuture<Void> admission,
            CompletableFuture<Void> terminal) {
        Objects.requireNonNull(operation, "operation");
        if (relocated) {
            return new EnqueueResult(
                    CompletableFuture.failedFuture(new RelocatedOwnerException()), false, null);
        }
        if (nextSequence == Long.MAX_VALUE) {
            throw new IllegalStateException("queue sequence exhausted");
        }
        if (relocation != null) {
            return new EnqueueResult(
                    holdRelocationIngressRecord(
                            record,
                            lazyRecord,
                            operation,
                            relocationRelease,
                            message,
                            admission,
                            terminal),
                    false);
        }
        Entry entry =
                new Entry(
                        nextSequence++,
                        record,
                        lazyRecord,
                        operation,
                        relocationRelease,
                        terminal,
                        ZLinkFlowContext.current(),
                        null,
                        Lane.APPLICATION,
                        false,
                        admission);
        incrementOutstanding();
        entry.message = message;
        publish(entry);
        return new EnqueueResult(entry, requestDrainLocked(entry));
    }

    private Entry holdRelocationIngress(
            WireRecord record,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            Object message,
            CompletableFuture<Void> admission) {
        return holdRelocationIngress(
                record, operation, relocationRelease, message, admission, null);
    }

    Entry holdRelocationIngress(
            WireRecord record,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            Object message,
            CompletableFuture<Void> admission,
            CompletableFuture<Void> terminal) {
        return holdRelocationIngressRecord(
                record, null, operation, relocationRelease, message, admission, terminal);
    }

    private Entry holdRelocationIngressRecord(
            WireRecord record,
            Supplier<WireRecord> lazyRecord,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            Object message,
            CompletableFuture<Void> admission,
            CompletableFuture<Void> terminal) {
        Entry entry =
                new Entry(
                        nextSequence++,
                        record,
                        lazyRecord,
                        operation,
                        relocationRelease,
                        terminal,
                        ZLinkFlowContext.current(),
                        null,
                        Lane.APPLICATION,
                        false,
                        admission);
        incrementOutstanding();
        entry.message = message;
        holdRelocationEntry(entry);
        return entry;
    }

    private Entry holdRelocationIngress(
            Supplier<WireRecord> record,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        return holdRelocationIngressRecord(
                null, record, operation, relocationRelease, null, admission, null);
    }

    private void holdRelocationEntry(Entry entry) {
        if (entry.ownerMailbox == null) entry.ownerMailbox = this;
        if (relocation == null) {
            throw new IllegalStateException("relocation ingress requires an active seal");
        }
        if (relocation.acceptanceEpoch == Long.MAX_VALUE) {
            throw new IllegalStateException("relocation ingress epoch exhausted");
        }
        relocation.held.addLast(entry);
        relocation.acceptanceEpoch++;
        if (entry.lane == Lane.APPLICATION && !entry.continuation) takeDurable(entry);
        watchDurableCancellation(entry);
    }

    private void release(Entry entry) {
        if (entry.applicationJobOwnership != null) {
            entry.applicationJobOwnership.close();
        }
    }

    void settleOwnership(Entry entry) {
        if (entry == null || entry.applicationJobOwnership == null) return;
        Object settled = entry.applicationJobOwnership.settleAdmission();
        if (settled != null) wakeHead(entry);
    }

    private void returnCallerAdmission(Entry entry) {
        synchronized (this) {
            entry.applicationJobOwnership.suspendRunnable();
            updatePendingApplicationTailDurable();
        }
        entry.applicationJobOwnership.settleAdmission();
    }

    private Entry preparePendingHead() {
        Entry head;
        if (sharedSpotGate != null) {
            if (active != null) return null;
            head = nextCandidate();
        } else {
            synchronized (this) {
                if (active != null) return null;
                head = nextCandidate();
            }
        }
        if (head == null
                || head.lane != Lane.APPLICATION
                || head.continuation
                || head.applicationJobOwnership == null
                || !head.applicationJobOwnership.isDurable()) return head;
        head.applicationJobOwnership.prepareRunnable(() -> wakeHead(head));
        return head;
    }

    private boolean hasPending() {
        return !applicationPending.isEmpty()
                || !continuationPending.isEmpty()
                || !lifecyclePending.isEmpty();
    }

    private ActivationPreparation<?> activePreparation(ZLinkSerialExecutionQueue owner) {
        Entry lifecycle = suspendedLifecycle == null ? active : suspendedLifecycle;
        return lifecycle != null && lifecycle.operation instanceof ActivationPreparation<?> owned
                ? owned
                : owner.activationPreparation;
    }

    private boolean ownerPaused(ZLinkSerialExecutionQueue owner) {
        return owner.executionPolicy
                        instanceof
                        systems.zlink.framework.runtime.internal.execution
                                        .ZLinkExecutionAvailability
                                availability
                && availability.paused();
    }

    private boolean applicationStartAllowed(Entry candidate) {
        ZLinkSerialExecutionQueue owner = timerOwner == null ? this : timerOwner;
        if (ownerPaused(owner)) return false;
        if (timerOwner != null && owner.relocation != null) return false;
        ActivationPreparation<?> preparation = activePreparation(owner);
        if (preparation != null) {
            return candidate != null
                    && preparation.admission.getNow(null) == candidate.turnOrigin();
        }
        if (hasActiveLifecycleTransition(owner)) return false;
        return owner == this || !hasActiveLifecycleTransition(this);
    }

    private static boolean hasActiveLifecycleTransition(ZLinkSerialExecutionQueue queue) {
        Entry current = queue.active;
        if (current != null && current.operation instanceof LifecycleTransition) return true;
        Entry suspended = queue.suspendedLifecycle;
        return suspended != null && suspended.operation instanceof LifecycleTransition;
    }

    /** One selection rule shared by capacity preparation and dequeue commit. */
    private Entry nextCandidate() {
        Entry application = applicationPending.peekFirst();
        boolean applicationBlocked =
                !applicationStartAllowed(application)
                        || (application != null
                                && !ZLinkConfirmedReplay.ready(application.operation));
        ZLinkSerialExecutionQueue owner = timerOwner == null ? this : timerOwner;
        // The first message admitted by ActivationPreparation completes the preparation that a
        // queued relocation boundary waits for.
        boolean activationFirstReady = !applicationBlocked && activePreparation(owner) != null;
        Entry lifecycleHead = lifecyclePending.peekFirst();
        if (lifecycleHead != null
                && lifecycleHead.relocationBoundary != null
                && suspendedContinuations() != 0
                && continuationPending.isEmpty()
                && !activationFirstReady) return null;
        if (timerOwner != null && applicationBlocked) {
            if (ownerPaused(owner)
                    || owner.relocation != null
                    || activePreparation(owner) != null
                    || (!hasActiveLifecycleTransition(owner)
                            && !hasActiveLifecycleTransition(this))) {
                return null;
            }
            if (!continuationPending.isEmpty()) return continuationPending.peekFirst();
            if (lifecycleHead != null
                    && lifecycleHead.operation instanceof LifecycleTransition
                    && suspendedContinuations() == 0) {
                return lifecycleHead;
            }
            return null;
        }
        if (applicationBlocked) application = null;
        if (suspendedLifecycle != null) {
            Entry ownerContinuation = null;
            Entry applicationContinuation = null;
            for (Entry candidate : continuationPending) {
                if (candidate.origin == suspendedLifecycle) {
                    if (ownerContinuation == null) ownerContinuation = candidate;
                } else if (applicationContinuation == null && applicationStartAllowed(candidate))
                    applicationContinuation = candidate;
                if (ownerContinuation != null && applicationContinuation != null) break;
            }
            if (ownerContinuation != null
                    && (applicationBlocked
                            || applicationContinuation == null && application == null
                            || lifecycleStreak < lifecycleBurstLimit)) return ownerContinuation;
            return applicationContinuation != null || application != null
                    ? nextApplication(applicationContinuation, application)
                    : null;
        }
        // A close or deferred lifecycle transition waits until yielded handler turns finish
        // (06-spot-address-messaging §7), without blocking application turns during an earlier
        // suspended lifecycle operation such as Join.
        if (lifecycleHead != null
                && lifecycleHead.operation instanceof LifecycleTransition
                && suspendedContinuations() != 0
                && continuationPending.isEmpty()
                && !activationFirstReady) return null;
        boolean lifecycleReady = !lifecyclePending.isEmpty();
        boolean continuationReady = !continuationPending.isEmpty();
        Entry continuation = continuationPending.peekFirst();
        boolean applicationContinuationReady =
                continuationReady
                        && !isLifecycleTurn(continuation)
                        && applicationStartAllowed(continuation);
        boolean applicationReady = application != null || applicationContinuationReady;
        if (lifecycleReady
                && (lifecyclePending.peekFirst().relocationBoundary != null
                        || lifecyclePending.peekFirst().operation instanceof LifecycleTransition
                        || lifecyclePending.peekFirst().operation
                                instanceof ActivationPreparation<?>))
            return continuationReady
                    ? continuationPending.peekFirst()
                    : activationFirstReady ? application : lifecyclePending.peekFirst();
        if (lifecycleReady && (!applicationReady || lifecycleStreak < lifecycleBurstLimit))
            return lifecyclePending.peekFirst();
        if (continuationReady && isLifecycleTurn(continuationPending.peekFirst()))
            return continuationPending.peekFirst();
        return applicationReady
                ? nextApplication(applicationContinuationReady ? continuation : null, application)
                : lifecyclePending.peekFirst();
    }

    private Entry takeNext(boolean requireRunnable) {
        Entry entry = nextCandidate();
        if (entry == null) return null;
        if (requireRunnable
                && entry.lane == Lane.APPLICATION
                && !entry.continuation
                && entry.applicationJobOwnership != null
                && entry.applicationJobOwnership.isDurable()
                && !entry.applicationJobOwnership.isRunnable()) return null;
        if (entry.continuation) continuationPending.remove(entry);
        else if (entry.lane == Lane.LIFECYCLE) lifecyclePending.removeFirst();
        else if (sharedSpotGate != null) {
            applicationPending.removeFirst();
            updatePendingApplicationTailDurable();
        } else {
            synchronized (this) {
                applicationPending.removeFirst();
                updatePendingApplicationTailDurable();
            }
        }
        if (suspendedLifecycle != null && entry.origin == suspendedLifecycle) {
            lifecycleStreak++;
        } else if (entry.lane == Lane.LIFECYCLE && !entry.continuation) {
            if (entry.relocationBoundary == null
                    && !(entry.operation instanceof LifecycleTransition)
                    && !(entry.operation instanceof ActivationPreparation<?>)) lifecycleStreak++;
        } else {
            lifecycleStreak = 0;
        }
        return entry;
    }

    private Entry nextApplication(Entry continuation, Entry application) {
        return continuation != null
                        && (application == null || continuation.sequence < application.sequence)
                ? continuation
                : application;
    }

    private void wakeHead(Entry entry) {
        underSharedSpotGateAsync(
                () -> {
                    boolean schedule;
                    if (sharedSpotGate != null) {
                        schedule = applicationPending.peekFirst() == entry;
                    } else {
                        synchronized (this) {
                            schedule =
                                    applicationPending.peekFirst() == entry && requestDrainLocked();
                        }
                    }
                    scheduleDrainIfNeeded(schedule, null);
                    return null;
                });
    }

    private boolean requestDrainLocked() {
        if (sharedSpotGate != null) return true;
        if (drainScheduled || active != null || !hasPending()) {
            return false;
        }
        if (nextCandidate() == null) return false;
        drainScheduled = true;
        return true;
    }

    private boolean requestDrainLocked(Entry published) {
        if (sharedSpotGate == null) return requestDrainLocked();
        if (published.continuation) return publishedContinuation.peek() == published;
        return (published.lane == Lane.LIFECYCLE ? publishedLifecycle : publishedApplication).peek()
                == published;
    }

    private static void completeAdmission(Entry entry) {
        if (entry != null && entry.admission != null) entry.admission.complete(null);
    }

    private void scheduleDrainIfNeeded(EnqueueResult result) {
        scheduleDrainIfNeeded(result.scheduleDrain(), result.entry());
    }

    private void settleAdmission(Entry entry) {
        settleOwnership(entry);
        completeAdmission(entry);
        if (entry != null) {
            var confirmation = ZLinkConfirmedReplay.confirmation(entry.operation);
            if (confirmation != null) {
                confirmation.whenComplete((accepted, failure) -> wakeHead(entry));
            }
        }
    }

    private void scheduleDrainIfNeeded(boolean scheduleDrain, Entry entry) {
        settleAdmission(entry);
        if (!scheduleDrain) {
            return;
        }
        if (sharedSpotGate != null) {
            sharedSpotGate.post(this);
            return;
        }
        submitWorker(
                () -> {
                    Entry next = prepareNextForDrain();
                    if (next != null) drainBatch(next);
                },
                this::rejectDrain);
    }

    /** Keeps the existing drain claim while host acquisition runs outside the monitor. */
    private Entry prepareNextForDrain() {
        while (true) {
            Entry prepared = preparePendingHead();
            synchronized (this) {
                Entry next = takeNextForDrainLocked();
                if (next == null && active == null && nextCandidate() != prepared) continue;
                drainScheduled = false;
                return next;
            }
        }
    }

    private void submitWorker(Runnable work, Consumer<RuntimeException> reject) {
        systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission.submit(
                executor, work, reject);
    }

    private void rejectUnstarted(Entry entry, Throwable failure) {
        try {
            entry.relocationRelease.run();
        } catch (RuntimeException releaseFailure) {
            if (releaseFailure != failure) failure.addSuppressed(releaseFailure);
        }
        entry.result.completeExceptionally(failure);
    }

    private void rejectDrain(RuntimeException rejected) {
        Entry entry;
        synchronized (this) {
            drainScheduled = false;
            entry = takeNextForDrainLocked(false);
        }
        if (entry != null) {
            rejectUnstarted(entry, rejected);
            finish(entry, false);
        }
    }

    private void drainBatch(Entry first) {
        Entry entry = first;
        while (entry != null) {
            CompletableFuture<Void> invocation = invokeInline(entry, null).toCompletableFuture();
            if (invocation == PAUSED_INVOCATION) {
                restorePaused(entry);
                return;
            }
            if (!invocation.isDone()) {
                Entry suspended = entry;
                invocation.whenComplete(
                        (ignored, error) -> {
                            if (suspended.lane == Lane.LIFECYCLE && !suspended.result.isDone()) {
                                suspendLifecycle(suspended);
                            } else {
                                finish(suspended, false);
                            }
                        });
                return;
            }
            if (entry.lane == Lane.LIFECYCLE && !entry.result.isDone()) {
                suspendLifecycle(entry);
                return;
            }
            entry = finish(entry, true);
        }
    }

    private void suspendLifecycle(Entry entry) {
        if (sharedSpotGate != null) {
            if (active != entry || suspendedLifecycle != null) {
                throw new IllegalStateException("lifecycle suspension is inconsistent");
            }
            suspendedLifecycle = entry;
            active = null;
            entry.result.whenComplete(
                    (ignored, failure) ->
                            sharedSpotGate.post(() -> finishSuspendedLifecycle(entry)));
            if (hasPending()
                    || !publishedApplication.isEmpty()
                    || !publishedContinuation.isEmpty()
                    || !publishedLifecycle.isEmpty()) sharedSpotGate.post(this);
            return;
        }
        boolean scheduleDrain;
        synchronized (this) {
            if (active != entry || suspendedLifecycle != null) {
                throw new IllegalStateException("lifecycle suspension is inconsistent");
            }
            suspendedLifecycle = entry;
            active = null;
            scheduleDrain = requestDrainLocked();
        }
        entry.result.whenComplete((ignored, failure) -> finishSuspendedLifecycle(entry));
        scheduleDrainIfNeeded(scheduleDrain, null);
    }

    private void finishSuspendedLifecycle(Entry entry) {
        if (sharedSpotGate != null) {
            if (suspendedLifecycle != entry) return;
            release(entry);
            suspendedLifecycle = null;
            decrementOutstanding();
            if (hasPending()
                    || !publishedApplication.isEmpty()
                    || !publishedContinuation.isEmpty()
                    || !publishedLifecycle.isEmpty()) sharedSpotGate.post(this);
            completeBoundary(entry);
            takeQuiescenceWaitersIfReady().forEach(waiter -> waiter.complete(null));
            notifyLifecycleSettled(entry);
            return;
        }
        release(entry);
        boolean scheduleDrain;
        List<CompletableFuture<Void>> quiescent;
        synchronized (this) {
            if (suspendedLifecycle != entry) {
                return;
            }
            suspendedLifecycle = null;
            decrementOutstanding();
            scheduleDrain = requestDrainLocked();
            quiescent = takeQuiescenceWaitersIfReady();
        }
        scheduleDrainIfNeeded(scheduleDrain, null);
        completeBoundary(entry);
        quiescent.forEach(waiter -> waiter.complete(null));
        notifyLifecycleSettled(entry);
    }

    private Entry takeNextForDrainLocked() {
        return takeNextForDrainLocked(true);
    }

    private Entry takeNextForDrainLocked(boolean requireRunnable) {
        if (active != null || !hasPending()) {
            return null;
        }
        Entry entry = takeNext(requireRunnable);
        if (entry == null) {
            return null;
        }
        if (!entry.continuation) entry.started = System.nanoTime();
        active = entry;
        if (turnClaimedAtNanos == 0) {
            turnClaimedAtNanos = System.nanoTime();
        }
        return entry;
    }

    private Entry finish(Entry entry, boolean continueBatch) {
        if (sharedSpotGate != null) return finishShared(entry);
        release(entry);
        List<CompletableFuture<Void>> quiescent;
        boolean scheduleDrain = false;
        Entry next = null;
        boolean continueDrain = false;
        synchronized (this) {
            if (active != entry) {
                return null;
            }
            active = null;
            decrementOutstanding();
            boolean yieldToExecutor =
                    hasPending()
                            && ownerTimeBudgetNanos > 0
                            && System.nanoTime() - turnClaimedAtNanos >= ownerTimeBudgetNanos;
            if (yieldToExecutor) {
                turnClaimedAtNanos = 0;
            } else if (!hasPending()) {
                turnClaimedAtNanos = 0;
            }
            if (continueBatch && !yieldToExecutor) {
                continueDrain = true;
                drainScheduled = true;
            } else {
                scheduleDrain = requestDrainLocked();
            }
            quiescent = takeQuiescenceWaitersIfReady();
        }
        scheduleDrainIfNeeded(scheduleDrain, null);
        completeBoundary(entry);
        quiescent.forEach(waiter -> waiter.complete(null));
        notifyLifecycleSettled(entry);
        if (continueDrain) next = prepareNextForDrain();
        return next;
    }

    private Entry finishShared(Entry entry) {
        release(entry);
        if (active != entry) return null;
        active = null;
        decrementOutstanding();
        boolean pending =
                hasPending()
                        || !publishedApplication.isEmpty()
                        || !publishedContinuation.isEmpty()
                        || !publishedLifecycle.isEmpty();
        if (!pending
                || ownerTimeBudgetNanos > 0
                        && System.nanoTime() - turnClaimedAtNanos >= ownerTimeBudgetNanos) {
            turnClaimedAtNanos = 0;
        }
        if (pending) {
            sharedSpotGate.post(this);
        }
        completeBoundary(entry);
        takeQuiescenceWaitersIfReady().forEach(waiter -> waiter.complete(null));
        notifyLifecycleSettled(entry);
        return null;
    }

    private void notifyLifecycleSettled(Entry entry) {
        if (entry == null || !(entry.operation instanceof LifecycleTransition)) return;
        notifyLifecycleSettledPolicy();
    }

    private void notifyLifecycleSettledPolicy() {
        ZLinkSpotCloseCallAccess.ExecutionPolicy policy = executionPolicy;
        if (policy != null) policy.lifecycleSettled();
    }

    private static void completeBoundary(Entry entry) {
        if (entry.relocationBoundary != null) {
            entry.relocationBoundary.finished.complete(null);
        }
    }

    /** Which accepted work a quiescence waiter waits for. */
    public enum Quiescence {
        /** Every accepted turn and yielded continuation of both lanes. */
        ALL,
        /**
         * Every accepted application turn and its continuations. Lifecycle work, including the
         * lifecycle item that waits, is not part of this boundary.
         */
        APPLICATION
    }

    /**
     * Completes after every accepted turn and every yielded continuation has reached its terminal
     * boundary. The caller must seal external admission before using this as a lifecycle barrier.
     */
    public CompletionStage<Void> awaitQuiescence() {
        return awaitQuiescence(Quiescence.ALL);
    }

    /**
     * Completes when the accepted work that {@code scope} names has reached its terminal boundary.
     * The caller must seal external admission before using this as a lifecycle barrier.
     */
    public CompletionStage<Void> awaitQuiescence(Quiescence scope) {
        return sharedSpotGate == null
                ? awaitQuiescenceDirect(scope)
                : sharedSpotGate
                        .controlAsync(() -> awaitQuiescenceDirect(scope))
                        .thenCompose(waiter -> waiter);
    }

    private synchronized CompletionStage<Void> awaitQuiescenceDirect(Quiescence scope) {
        materializePublished();
        Objects.requireNonNull(scope, "scope");
        if (isQuiescent(scope)) {
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Void> waiter = new CompletableFuture<>();
        quiescenceWaiters.add(new QuiescenceWaiter(scope, waiter));
        return waiter;
    }

    public CompletionStage<Optional<RelocationSeal>> trySealRelocation() {
        return trySealRelocation((RelocationBoundary) null);
    }

    /**
     * Reserves the next turn boundary without running queued application records. The reservation
     * remains active until {@link RelocationBoundary#release()} is called.
     */
    public Optional<RelocationBoundary> reserveRelocationTurnBoundary() {
        Entry entry;
        Optional<RelocationBoundary> result;
        boolean scheduleDrain;
        synchronized (this) {
            result = reserveBoundaryLocked();
            if (result.isEmpty()) return result;
            entry = result.orElseThrow().entry;
            scheduleDrain = requestDrainLocked(result.orElseThrow().entry);
        }
        scheduleDrainIfNeeded(scheduleDrain, entry);
        return result;
    }

    private Optional<RelocationBoundary> reserveBoundaryLocked() {
        if (relocated || relocation != null) {
            return Optional.empty();
        }
        if (nextSequence == Long.MAX_VALUE) {
            throw new IllegalStateException("queue sequence exhausted");
        }
        RelocationBoundary boundary = new RelocationBoundary(this);
        Entry entry =
                new Entry(
                        nextSequence++,
                        (WireRecord) null,
                        boundary::reach,
                        () -> {},
                        new CompletableFuture<>(),
                        ZLinkFlowContext.current(),
                        boundary,
                        Lane.LIFECYCLE,
                        false);
        boundary.entry = entry;
        incrementOutstanding();
        publish(entry);
        return Optional.of(boundary);
    }

    public SharedSpotGate sharedSpotGate() {
        return sharedSpotGate;
    }

    /**
     * Seals this queue while the supplied lifecycle boundary owns its active turn. Only the exact
     * reservation instance can cross that boundary.
     */
    public CompletionStage<Optional<RelocationSeal>> trySealRelocation(
            RelocationBoundary boundary) {
        return trySealRelocationWire(boundary)
                .thenApply(result -> result.map(ZLinkSerialExecutionQueue::publicSeal));
    }

    private CompletionStage<Optional<ZLinkQueuedWireRecord.Seal>> trySealRelocationWire(
            RelocationBoundary boundary) {
        Supplier<Optional<ZLinkQueuedWireRecord.Seal>> seal =
                () -> settleSeal(trySealRelocationDirect(boundary));
        return boundary != null && holdsSharedSpotGate(boundary)
                ? runNow(seal)
                : underSharedSpotGateAsync(seal);
    }

    /**
     * A boundary reserved on its own keeps the gate until it is released, so a turn queued on that
     * gate would wait for this boundary. A boundary of a set leaves the gate running.
     */
    private boolean holdsSharedSpotGate(RelocationBoundary boundary) {
        if (sharedSpotGate == null) return false;
        SharedSpotGate.BoundarySet set = sharedSpotGate.pendingBoundary;
        return set == null || set.members().get(this) != boundary;
    }

    private synchronized Optional<ZLinkQueuedWireRecord.Seal> trySealRelocationDirect(
            RelocationBoundary boundary) {
        if (relocated || relocation != null) {
            return Optional.empty();
        }
        if (boundary != null
                && (boundary.owner != this
                        || boundary.entry != active
                        || !boundary.reached.isDone()
                        || boundary.released.isDone())) {
            return Optional.empty();
        }
        if (active != null) {
            if (boundary == null) {
                if (!isCurrent()) {
                    return Optional.empty();
                }
            }
        }
        return sealNowLocked(null);
    }

    /**
     * Binds the current logical turn so infrastructure can seal this queue while the turn has
     * yielded. A deferred Actor Join retains its lifecycle FIFO slot until its outcome is settled;
     * reserving another lifecycle boundary inside that operation would wait behind itself.
     */
    public synchronized Optional<ActiveTurnSealHandle> captureActiveTurnSealHandle() {
        if (!isCurrent() || active == null) {
            return Optional.empty();
        }
        return Optional.of(new ActiveTurnSealHandle(this, active));
    }

    /** Captures the queue that owns the calling thread's current lifecycle turn. */
    public static Optional<ActiveTurnSealHandle> captureCurrentActiveTurnSealHandle() {
        SerialTurn turn = currentTurn();
        SerialTurn physical = CURRENT.get();
        ZLinkSerialExecutionQueue current =
                turn != null && turn.entry() != null && turn.entry().ownerMailbox != null
                        ? turn.entry().ownerMailbox
                        : physical == null ? null : physical.queue;
        return current == null ? Optional.empty() : current.captureActiveTurnSealHandle();
    }

    /** Reports whether the calling turn belongs to a timer queue of this Spot. */
    public static boolean isCurrentTimerOf(ZLinkSerialExecutionQueue owner) {
        SerialTurn current = currentTurn();
        return current != null && current.queue.timerOwner == owner;
    }

    /** Seals this queue while the captured logical turn still owns its lifecycle operation. */
    public CompletionStage<Optional<RelocationSeal>> trySealRelocation(
            ActiveTurnSealHandle handle) {
        return trySealActiveRelocationWire(handle)
                .thenApply(result -> result.map(ZLinkSerialExecutionQueue::publicSeal));
    }

    private CompletionStage<Optional<ZLinkQueuedWireRecord.Seal>> trySealActiveRelocationWire(
            ActiveTurnSealHandle handle) {
        return underSharedSpotGateAsync(() -> settleSeal(trySealRelocationDirect(handle)));
    }

    private synchronized Optional<ZLinkQueuedWireRecord.Seal> trySealRelocationDirect(
            ActiveTurnSealHandle handle) {
        if (relocated || relocation != null) {
            return Optional.empty();
        }
        if (handle == null || handle.owner != this || handle.entry.turnOrigin().result.isDone()) {
            return Optional.empty();
        }
        Entry owner = handle.entry.turnOrigin();
        if (active == null ? suspendedLifecycle != owner : active.turnOrigin() != owner) {
            return Optional.empty();
        }
        return sealNowLocked(owner);
    }

    public static final class ActiveTurnSealHandle {
        private final ZLinkSerialExecutionQueue owner;
        private final Entry entry;

        private ActiveTurnSealHandle(ZLinkSerialExecutionQueue owner, Entry entry) {
            this.owner = owner;
            this.entry = entry;
        }
    }

    private Optional<ZLinkQueuedWireRecord.Seal> settleSeal(
            Optional<ZLinkQueuedWireRecord.Seal> seal) {
        List<Entry> captured;
        synchronized (this) {
            captured =
                    seal.isPresent() && matches(seal.orElseThrow())
                            ? List.copyOf(relocation.captured)
                            : List.of();
        }
        captured.forEach(this::settleOwnership);
        captured.forEach(this::watchDurableCancellation);
        return seal;
    }

    private Optional<ZLinkQueuedWireRecord.Seal> sealNowLocked(Entry owner) {
        // Admission and the publication tail are cut by this producer boundary.
        // The shared gate owns the detached prefix and its capture.
        if (closingAdmissionSeal != null) {
            return Optional.empty();
        }
        materializePublished();
        if (suspendedApplicationContinuations != 0
                || (suspendedLifecycleContinuations != 0
                        && (owner == null || owner.lane != Lane.LIFECYCLE))
                || continuationPending.stream().anyMatch(entry -> entry.turnOrigin() != owner)
                || applicationPending.stream()
                        .anyMatch(entry -> !entry.canCaptureRelocationRecord())) {
            return Optional.empty();
        }
        if (nextRelocationSerial == Long.MAX_VALUE) {
            throw new IllegalStateException("relocation serial exhausted");
        }
        ArrayDeque<Entry> captured = new ArrayDeque<>(applicationPending);
        applicationPending.clear();
        updatePendingApplicationTailDurable();
        long serial = nextRelocationSerial++;
        ZLinkQueuedWireRecord.Seal seal =
                new ZLinkQueuedWireRecord.Seal(
                        serial, captured.stream().map(Entry::queuedRecord).toList());
        relocation = new RelocationState(serial, seal, captured);
        captured.forEach(
                entry -> {
                    takeDurable(entry);
                    if (entry.applicationJobOwnership != null)
                        entry.applicationJobOwnership.suspendRunnable();
                });
        return Optional.of(seal);
    }

    public CompletionStage<Boolean> abortRelocation(RelocationSeal seal) {
        return abortRelocationWire(wireSeal(seal), () -> {});
    }

    private CompletionStage<Boolean> abortRelocationWire(
            ZLinkQueuedWireRecord.Seal seal, Runnable beforeDispatch) {
        return underSharedSpotGateAsync(() -> abortRelocationDirect(seal, beforeDispatch))
                .whenComplete(
                        (aborted, failure) -> {
                            if (Boolean.TRUE.equals(aborted)) {
                                notifyLifecycleSettledPolicy();
                            }
                        });
    }

    private boolean abortRelocationDirect(
            ZLinkQueuedWireRecord.Seal seal, Runnable beforeDispatch) {
        boolean scheduleDrain;
        synchronized (this) {
            if (!matches(seal) || relocation.retained != null) {
                return false;
            }
            // A direct executor can replay the backlog as soon as the seal is lifted.
            beforeDispatch.run();
            restoreRelocationLocked();
            scheduleDrain = requestDrainLocked();
        }
        scheduleDrainIfNeeded(scheduleDrain, null);
        return true;
    }

    private void restoreRelocationLocked() {
        relocation.captured.forEach(this::appendApplicationPending);
        for (Entry entry : relocation.held) {
            if (entry.lane == Lane.LIFECYCLE) {
                lifecyclePending.addLast(entry);
            } else if (entry.continuation) {
                continuationPending.addLast(entry);
            } else {
                appendApplicationPending(entry);
            }
        }
        relocation = null;
    }

    /** Captures the current ingress high-water before authority prepare. */
    public CompletionStage<Optional<List<QueuedRecord>>> freezeRelocationIngress(
            RelocationSeal seal) {
        return freezeRelocationIngressWire(wireSeal(seal))
                .thenApply(result -> result.map(ZLinkSerialExecutionQueue::publicRecords));
    }

    private CompletionStage<Optional<List<ZLinkQueuedWireRecord>>> freezeRelocationIngressWire(
            ZLinkQueuedWireRecord.Seal seal) {
        return underSharedSpotGateAsync(() -> freezeRelocationIngressDirect(seal));
    }

    private synchronized Optional<List<ZLinkQueuedWireRecord>> freezeRelocationIngressDirect(
            ZLinkQueuedWireRecord.Seal seal) {
        if (!matches(seal) || relocation.frozen) {
            return Optional.empty();
        }
        relocation.frozen = true;
        return Optional.of(heldRecordsLocked());
    }

    public CompletionStage<Optional<List<QueuedRecord>>> commitRelocation(RelocationSeal seal) {
        return commitRelocationWire(wireSeal(seal))
                .thenApply(result -> result.map(ZLinkSerialExecutionQueue::publicRecords));
    }

    private CompletionStage<Optional<List<ZLinkQueuedWireRecord>>> commitRelocationWire(
            ZLinkQueuedWireRecord.Seal seal) {
        return underSharedSpotGateAsync(() -> commitRelocationOnGateWire(seal));
    }

    /** Internal retained adapter entry, invoked synchronously inside the owning gate turn. */
    public Optional<List<QueuedRecord>> commitRelocationOnGate(RelocationSeal seal) {
        return commitRelocationOnGateWire(wireSeal(seal))
                .map(ZLinkSerialExecutionQueue::publicRecords);
    }

    private Optional<List<ZLinkQueuedWireRecord>> commitRelocationOnGateWire(
            ZLinkQueuedWireRecord.Seal seal) {
        RetainedCommit commit = new RetainedCommit(this);
        List<ZLinkQueuedWireRecord> records;
        synchronized (this) {
            if (!matches(seal) || relocation.retained != null) {
                return Optional.empty();
            }
            //  A retained commit reads its records when they leave for the target, so work whose
            //  record cannot be read is still owned and can be freed or restored.
            if (ZLinkRetainedSerialQueueCommit.capture(commit)) {
                relocation.retained = commit;
                return Optional.of(List.of());
            }
            records = heldRecordsLocked();
            relocation.retained = commit;
            ZLinkRetainedSerialQueueCommit.Cut cut = commit.cut();
            commit.establish(cut);
            commit.finish(cut);
        }
        commit.complete();
        return Optional.of(records);
    }

    private List<ZLinkQueuedWireRecord> heldRecordsLocked() {
        return relocation.held.stream()
                .filter(Entry::canCaptureRelocationRecord)
                .map(Entry::queuedRecord)
                .toList();
    }

    private void completeRelocationCommit(RetainedCommit commit) {
        if (!commit.completed.compareAndSet(false, true)) {
            return;
        }
        if (commit.entries == null) {
            throw new IllegalStateException("serial queue relocation capture is not terminal");
        }
        for (Entry entry : commit.entries) {
            RuntimeException failure = null;
            try {
                entry.relocationRelease.run();
            } catch (RuntimeException error) {
                failure = error;
            } finally {
                release(entry);
                synchronized (this) {
                    decrementOutstanding();
                }
            }
            if (failure == null && entry.operation instanceof LifecycleTransition) {
                failure = new RelocatedOwnerException();
            }
            if (failure == null) {
                entry.result.complete(null);
            } else {
                entry.result.completeExceptionally(failure);
            }
        }
        List<CompletableFuture<Void>> quiescent;
        synchronized (this) {
            quiescent = takeQuiescenceWaitersIfReady();
        }
        quiescent.forEach(waiter -> waiter.complete(null));
    }

    private boolean matches(ZLinkQueuedWireRecord.Seal seal) {
        return seal != null
                && relocation != null
                && relocation.serial == seal.serial()
                && relocation.seal == seal;
    }

    private CompletionStage<Void> invokeInline(Entry entry, Runnable physicalTerminal) {
        CompletableFuture<Void> gate = new CompletableFuture<>();
        boolean releaseGateOnIncompleteStage =
                lanePolicy.releasesGateOnIncompleteStage() && entry.relocationBoundary == null;
        SerialTurn previous = CURRENT.get();
        SerialTurn physical = new SerialTurn(this, gate, entry);
        BiConsumer<Void, Throwable> completion =
                (value, error) -> {
                    try {
                        if (error != null) physical.entry.result.completeExceptionally(error);
                        else physical.entry.result.complete(null);
                    } finally {
                        physical.gate.complete(null);
                        if (physicalTerminal != null) physicalTerminal.run();
                    }
                };
        CURRENT.set(physical);
        try (var serial =
                        systems.zlink.framework.runtime.internal.handlers
                                .ZLinkSuspendInvocationContext.enterSerialExecutionTurn(
                                new SerialTurnCarrier(physical));
                ZLinkFlowContext.Scope ignored =
                        entry.flow == null ? () -> {} : ZLinkFlowContext.enter(entry.flow);
                ZLinkApplicationJobContext.Scope applicationJob =
                        ZLinkApplicationJobContext.enterQueued(entry.applicationJobOwnership)) {
            try {
                if (tryStartEntryExecution(entry) == ZLinkSpotCloseCallAccess.StartOutcome.PAUSED) {
                    return PAUSED_INVOCATION;
                }
                if (entry.applicationJobOwnership != null)
                    entry.applicationJobOwnership.requireRunnable();
            } catch (RuntimeException | Error failure) {
                completeAdmission(entry);
                rejectUnstarted(entry, failure);
                throw failure;
            }
            completeAdmission(entry);
            CompletionStage<Void> execution =
                    Objects.requireNonNull(entry.operation.get(), "operation result");
            execution.whenComplete(completion);
            if (releaseGateOnIncompleteStage) {
                gate.complete(null);
            }
        } catch (RuntimeException | Error error) {
            completion.accept(null, error);
        } finally {
            if (previous == null) {
                CURRENT.remove();
            } else {
                CURRENT.set(previous);
            }
        }
        // The drain observes this gate only after operation.get() and context restoration return.
        return gate;
    }

    /**
     * Returns the caller's stage over a Framework-owned stage: inside a serial turn it resumes on
     * that lane; with no lane to return to it resumes in a completion dispatcher turn (spec 01
     * §11).
     */
    public static <T> CompletionStage<T> manageCurrent(CompletionStage<T> stage) {
        CompletionStage<T> managed = manageCurrentInTurn(stage);
        return managed == stage
                        && !(systems.zlink.framework.runtime.internal.handlers
                                        .ZLinkSuspendInvocationContext.currentSerialExecutionTurn()
                                instanceof ApplicationTurn)
                        && !(stage
                                instanceof
                                ZLinkServiceCompletionDispatcher.SelfDispatchedCompletion)
                ? ZLinkServiceCompletionDispatcher.deliver(stage)
                : managed;
    }

    static <T> CompletionStage<T> manageOneWayInTurn(CompletionStage<T> stage) {
        Objects.requireNonNull(stage, "stage");
        SerialTurn turn = currentTurn();
        if (turn != null && turn.queue.lanePolicy.releasesGateOnIncompleteStage()) {
            return stage;
        }
        return manageCurrentInTurn(stage);
    }

    /**
     * Captures only an existing lane. Request admission uses this before exposing its lazily
     * observed outside-caller view, so an unobserved admission needs no delivery work item.
     */
    public static <T> CompletionStage<T> manageCurrentInTurn(CompletionStage<T> stage) {
        Objects.requireNonNull(stage, "stage");
        SerialTurn turn = currentTurn();
        ZLinkSerialExecutionQueue queue = turn == null ? null : turn.queue;
        if (queue == null) {
            Object context =
                    systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                            .currentSerialExecutionTurn();
            return context instanceof ApplicationTurn applicationTurn
                    ? applicationTurn.manage(stage)
                    : stage;
        }
        ZLinkFlowContext.State flow = ZLinkFlowContext.current();
        var application =
                systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .currentApplicationExecution();
        String actorDispatch =
                systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .currentActorDispatch();
        Object serialContext =
                systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .currentSerialExecutionTurn();
        CompletableFuture<T> managed = new CompletableFuture<>();
        ZLinkCompletionBridge.forwardCancellation(managed, stage);
        if (!queue.lanePolicy.releasesGateOnIncompleteStage()) {
            CompletableFuture<Void> gate = turn.gate;
            stage.whenComplete(
                    (value, error) ->
                            queue.submitWorker(
                                    () -> {
                                        try {
                                            queue.requireStartedEntryExecution(turn.entry);
                                            runWithInvocationContext(
                                                    serialContext,
                                                    application,
                                                    actorDispatch,
                                                    flow,
                                                    () -> {
                                                        if (error != null) {
                                                            managed.completeExceptionally(error);
                                                        } else {
                                                            managed.complete(value);
                                                        }
                                                    });
                                        } catch (RuntimeException | Error failure) {
                                            managed.completeExceptionally(failure);
                                            if (gate != null) gate.complete(null);
                                        }
                                    },
                                    rejected -> {
                                        managed.completeExceptionally(rejected);
                                        if (gate != null) {
                                            gate.complete(null);
                                        }
                                    }));
            return managed;
        }
        queue.suspendContinuation(turn.entry);
        stage.whenComplete(
                (value, error) -> {
                    try {
                        CompletionStage<Void> continuation =
                                queue.enqueueContinuation(
                                        turn.entry,
                                        admissionFailure -> {
                                            updateCarrier(serialContext, currentTurn());
                                            runWithInvocationContext(
                                                    serialContext,
                                                    application,
                                                    actorDispatch,
                                                    flow,
                                                    () ->
                                                            completeContinuation(
                                                                    managed,
                                                                    value,
                                                                    error,
                                                                    admissionFailure));
                                            return CompletableFuture.completedFuture(null);
                                        });
                        continuation.whenComplete(
                                (ignored, continuationFailure) -> {
                                    if (continuationFailure != null) {
                                        managed.completeExceptionally(continuationFailure);
                                        // A suspended managed turn has no continuation left
                                        // to release its gate after admission failure. Release
                                        // the original turn so the queue cannot remain active
                                        // forever when relocation/capacity closes the lane.
                                        if (turn.gate != null) {
                                            turn.gate.complete(null);
                                        }
                                    }
                                });
                    } catch (RuntimeException continuationFailure) {
                        managed.completeExceptionally(continuationFailure);
                        if (turn.gate != null) {
                            turn.gate.complete(null);
                        }
                    }
                });
        return managed;
    }

    /**
     * Returns a stage that completes when the turn running on the current serial queue ends by any
     * path. A turn that yielded ends with its last continuation.
     */
    public static CompletionStage<Void> currentTurnCompletion() {
        ZLinkHandlerTurn turn = currentHandlerTurn();
        if (turn == null) {
            throw new IllegalStateException("operation requires a serial handler turn");
        }
        return turn.ended();
    }

    /**
     * Returns the handler turn that the calling code runs in, or null when it runs in no turn. Code
     * that outlives its turn runs in no turn.
     */
    static ZLinkHandlerTurn currentHandlerTurn() {
        SerialTurn turn = currentTurn();
        return turn == null || turn.entry == null ? null : turn.entry.turnOrigin();
    }

    public static <T> CompletionStage<T> yieldCurrent(CompletionStage<T> stage) {
        Objects.requireNonNull(stage, "stage");
        SerialTurn turn = currentTurn();
        if (turn == null) {
            return stage;
        }
        ZLinkSerialExecutionQueue queue = turn.queue;
        CompletableFuture<Void> gate = turn.gate;
        // An independent ActorDelivery turn owns the Actor mailbox claim, not a shared
        // Spot gate. Keep subsequent Actor records behind the lifecycle result (§7);
        // infrastructure progresses independently of this application claim (§13).
        if (queue.lanePolicy instanceof ZLinkExecutionLanePolicy.ActorDelivery
                && isLifecycleTurn(turn.entry)) {
            return stage;
        }
        ZLinkFlowContext.State flow = ZLinkFlowContext.current();
        var application =
                systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .currentApplicationExecution();
        String actorDispatch =
                systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .currentActorDispatch();
        Object serialContext =
                systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .currentSerialExecutionTurn();
        CompletableFuture<T> managed = new CompletableFuture<>();
        ZLinkCompletionBridge.forwardCancellation(managed, stage);
        queue.suspendContinuation(turn.entry);
        gate.complete(null);
        stage.whenComplete(
                (value, error) -> {
                    try {
                        CompletionStage<Void> continuation =
                                queue.enqueueContinuation(
                                        turn.entry,
                                        admissionFailure -> {
                                            updateCarrier(serialContext, currentTurn());
                                            runWithInvocationContext(
                                                    serialContext,
                                                    application,
                                                    actorDispatch,
                                                    flow,
                                                    () ->
                                                            completeContinuation(
                                                                    managed,
                                                                    value,
                                                                    error,
                                                                    admissionFailure));
                                            // Ordinary awaits retain the resumed turn until
                                            // completion
                                            // or the next Yield.
                                            return turn.entry != null
                                                    ? turn.entry
                                                            .turnOrigin()
                                                            .result
                                                            .handle((ignored, failure) -> null)
                                                    : CompletableFuture.completedFuture(null);
                                        });
                        continuation.whenComplete(
                                (ignored, failure) -> {
                                    if (failure != null) managed.completeExceptionally(failure);
                                });
                    } catch (RuntimeException continuationFailure) {
                        // An inconsistent queue state must still complete the public stage.
                        managed.completeExceptionally(continuationFailure);
                    }
                });
        return managed;
    }

    private static <T> void completeContinuation(
            CompletableFuture<T> managed, T value, Throwable error, Throwable admissionFailure) {
        Throwable failure = admissionFailure == null ? error : admissionFailure;
        if (failure == null) managed.complete(value);
        else managed.completeExceptionally(failure);
    }

    private synchronized void suspendContinuation(Entry turn) {
        if (suspendedContinuations() == Integer.MAX_VALUE) {
            throw new IllegalStateException("suspended continuation count exhausted");
        }
        if (isLifecycleTurn(turn)) {
            suspendedLifecycleContinuations++;
        } else {
            suspendedApplicationContinuations++;
        }
    }

    private int suspendedContinuations() {
        return suspendedApplicationContinuations + suspendedLifecycleContinuations;
    }

    private static boolean isLifecycleTurn(Entry turn) {
        return turn != null && turn.turnOrigin().lane == Lane.LIFECYCLE;
    }

    private CompletionStage<Void> enqueueContinuation(
            Entry origin, Function<Throwable, CompletionStage<Void>> operation) {
        Entry entry;
        CompletionStage<Void> result;
        boolean scheduleDrain = false;
        synchronized (this) {
            boolean lifecycleContinuation = isLifecycleTurn(origin);
            if (lifecycleContinuation) {
                if (suspendedLifecycleContinuations <= 0) {
                    throw new IllegalStateException("suspended continuation count is inconsistent");
                }
            } else {
                if (suspendedApplicationContinuations <= 0) {
                    throw new IllegalStateException("suspended continuation count is inconsistent");
                }
            }
            // A yielded turn already owns its terminal delivery. At exhaustion, the terminal
            // record sorts after all sequenced work and keeps FIFO among other continuations.
            long sequence = nextSequence;
            Throwable admissionFailure =
                    sequence == Long.MAX_VALUE
                            ? new IllegalStateException("queue sequence exhausted")
                            : null;
            if (admissionFailure == null) nextSequence++;
            Entry continuation =
                    new Entry(
                            sequence,
                            (WireRecord) null,
                            () -> operation.apply(admissionFailure),
                            () -> {},
                            new CompletableFuture<>(),
                            ZLinkFlowContext.current(),
                            null,
                            Lane.APPLICATION,
                            true);
            continuation.origin = origin == null ? null : origin.turnOrigin();
            incrementOutstanding();
            if (relocation != null && !lifecycleContinuation) {
                holdRelocationEntry(continuation);
            } else {
                if (sharedSpotGate == null) continuationPending.addLast(continuation);
                else publish(continuation);
                scheduleDrain = requestDrainLocked(continuation);
            }
            if (lifecycleContinuation) suspendedLifecycleContinuations--;
            else suspendedApplicationContinuations--;
            result = continuation.result;
            entry = continuation;
        }
        scheduleDrainIfNeeded(scheduleDrain, entry);
        return result;
    }

    private boolean isQuiescent(Quiescence scope) {
        boolean relocationDrained =
                relocation == null || (relocation.captured.isEmpty() && relocation.held.isEmpty());
        if (scope == Quiescence.ALL) {
            return outstanding == 0
                    && suspendedContinuations() == 0
                    && active == null
                    && !hasPending()
                    && relocationDrained;
        }
        return applicationPending.isEmpty()
                && suspendedApplicationContinuations == 0
                && (active == null || isLifecycleTurn(active))
                && continuationPending.stream().allMatch(ZLinkSerialExecutionQueue::isLifecycleTurn)
                && relocationDrained;
    }

    private List<CompletableFuture<Void>> takeQuiescenceWaitersIfReady() {
        if (quiescenceWaiters.isEmpty()) {
            return java.util.Collections.emptyList();
        }
        List<CompletableFuture<Void>> ready = new ArrayList<>();
        quiescenceWaiters.removeIf(
                waiter -> {
                    if (!isQuiescent(waiter.scope())) {
                        return false;
                    }
                    ready.add(waiter.completion());
                    return true;
                });
        return ready;
    }

    /** Captures the owner queue for callbacks that run in independent application turns. */
    public static Executor captureCurrentCallbackExecutor() {
        Object context =
                systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .currentSerialExecutionTurn();
        if (context instanceof ApplicationTurn applicationTurn) return applicationTurn::execute;
        SerialTurn turn = currentTurn();
        ZLinkSerialExecutionQueue queue = turn == null ? null : turn.queue;
        var application =
                systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .currentApplicationExecution();
        String actorDispatch =
                systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .currentActorDispatch();
        ZLinkFlowContext.State flow = ZLinkFlowContext.current();
        return command -> {
            Objects.requireNonNull(command, "command");
            CompletionStage<Void> completion;
            try {
                if (queue == null) {
                    command.run();
                    completion = CompletableFuture.completedFuture(null);
                } else {
                    completion =
                            queue.enqueue(
                                    () -> {
                                        queue.requireStartedEntryExecution(turn.entry);
                                        runWithInvocationContext(
                                                systems.zlink.framework.runtime.internal.handlers
                                                        .ZLinkSuspendInvocationContext
                                                        .currentSerialExecutionTurn(),
                                                application,
                                                actorDispatch,
                                                flow,
                                                command);
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    null);
                }
            } catch (RuntimeException | Error failure) {
                completion = CompletableFuture.failedFuture(failure);
            }
            completion.whenComplete(
                    (ignored, failure) -> {
                        if (failure != null) {
                            java.util.logging.Logger.getLogger(
                                            ZLinkSerialExecutionQueue.class.getName())
                                    .log(
                                            java.util.logging.Level.SEVERE,
                                            "Framework callback completion failed",
                                            failure);
                        }
                    });
        };
    }

    public static Executor propagateCurrent(Executor executor) {
        Objects.requireNonNull(executor, "executor");
        return command -> {
            Object serialTurn =
                    systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                            .currentSerialExecutionTurn();
            var application =
                    systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                            .currentApplicationExecution();
            String actorDispatch =
                    systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                            .currentActorDispatch();
            ZLinkFlowContext.State flow = ZLinkFlowContext.current();
            executor.execute(
                    () ->
                            runWithInvocationContext(
                                    serialTurn,
                                    application,
                                    actorDispatch,
                                    flow,
                                    () -> {
                                        SerialTurn turn = currentTurn();
                                        try (var job =
                                                serialTurn
                                                                instanceof
                                                                ApplicationTurn applicationTurn
                                                        ? applicationTurn.enterApplicationJob()
                                                        : ZLinkApplicationJobContext.enterQueued(
                                                                turn == null || turn.entry == null
                                                                        ? null
                                                                        : turn.entry
                                                                                .applicationJobOwnership)) {
                                            command.run();
                                        }
                                    }));
        };
    }

    private static void runWithInvocationContext(
            Object serialTurn,
            systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                            .ApplicationExecution
                    application,
            String actorDispatch,
            ZLinkFlowContext.State flow,
            Runnable command) {
        try (var serial =
                        systems.zlink.framework.runtime.internal.handlers
                                .ZLinkSuspendInvocationContext.enterSerialExecutionTurn(
                                serialTurn);
                var actor =
                        systems.zlink.framework.runtime.internal.handlers
                                .ZLinkSuspendInvocationContext.enterActorDispatch(actorDispatch);
                var execution =
                        systems.zlink.framework.runtime.internal.handlers
                                .ZLinkSuspendInvocationContext.enterApplicationExecution(
                                application);
                ZLinkFlowContext.Scope ignored =
                        flow == null ? () -> {} : ZLinkFlowContext.enter(flow)) {
            command.run();
        }
    }

    private static SerialTurn currentTurn() {
        SerialTurn physical = CURRENT.get();
        ZLinkSerialExecutionQueue queue = physical == null ? null : physical.queue;
        CompletableFuture<Void> gate = physical == null ? null : physical.gate;
        Object propagated =
                systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .currentSerialExecutionTurn();
        SerialTurn turn;
        if (queue != null && gate != null) {
            if (propagated instanceof SerialTurnCarrier carrier
                    && carrier.turn.queue == queue
                    && carrier.turn.gate == gate) {
                turn = carrier.turn;
            } else {
                turn = gate.isDone() ? null : new SerialTurn(queue, gate, null);
            }
        } else {
            turn = propagated instanceof SerialTurnCarrier carrier ? carrier.turn : null;
        }
        return turn != null
                        && (turn.gate.isDone()
                                || turn.entry != null && turn.entry.turnOrigin().result.isDone())
                ? null
                : turn;
    }

    private static void updateCarrier(Object context, SerialTurn turn) {
        if (context instanceof SerialTurnCarrier carrier && turn != null) {
            carrier.turn = turn;
        }
    }

    private record QuiescenceWaiter(Quiescence scope, CompletableFuture<Void> completion) {}

    private enum Lane {
        APPLICATION,
        LIFECYCLE
    }

    private record SerialTurn(
            ZLinkSerialExecutionQueue queue, CompletableFuture<Void> gate, Entry entry) {}

    private static final class SerialTurnCarrier
            implements systems.zlink.framework.runtime.internal.handlers
                            .ZLinkSuspendInvocationContext.YieldAdmission,
                    ZLinkSuspendInvocationContext.ShutdownSource {
        private volatile SerialTurn turn;

        private ZLinkSuspendInvocationContext.ShutdownSource shutdownSource() {
            var current = turn;
            return current != null
                            && current.queue.executor
                                    instanceof ZLinkSuspendInvocationContext.ShutdownSource source
                    ? source
                    : null;
        }

        @Override
        public boolean shutdownStarted() {
            var source = shutdownSource();
            return source != null && source.shutdownStarted();
        }

        @Override
        public ZLinkSuspendInvocationContext.Scope onShutdown(
                Runnable cancel,
                java.util.function.Supplier<ZLinkSuspendInvocationContext.ShutdownSignal> signal) {
            var source = shutdownSource();
            return source == null ? () -> {} : source.onShutdown(cancel, signal);
        }

        @Override
        public void requireYieldAllowed(String operation) {
            var application =
                    systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                            .currentApplicationExecution();
            SerialTurn current = currentTurn();
            if (application == null
                    || !application.yieldAllowed()
                    || current == null
                    || current != turn
                    || current.entry == null) {
                throw new systems.zlink.framework.errors.ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.INVALID_OPERATION,
                        operation
                                + " yield requires an active SpotWide User Spot or Instance Spot"
                                + " application turn");
            }
            if (!YIELD_ADMITTED.compareAndSet(current.entry, false, true)) {
                throw new systems.zlink.framework.errors.ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.INVALID_OPERATION,
                        operation + " yield is already accepted in this execution turn");
            }
        }

        private SerialTurnCarrier(SerialTurn turn) {
            this.turn = turn;
        }
    }

    private static final class RetainedCommit implements ZLinkRetainedSerialQueueCommit.Owner {
        private final ZLinkSerialExecutionQueue owner;
        private List<Entry> entries;
        private final AtomicBoolean completed = new AtomicBoolean();

        private RetainedCommit(ZLinkSerialExecutionQueue owner) {
            this.owner = owner;
        }

        @Override
        public Object monitor() {
            return owner;
        }

        @Override
        public SharedSpotGate gate() {
            return owner.sharedSpotGate;
        }

        @Override
        public ZLinkRetainedSerialQueueCommit.Cut cut() {
            synchronized (owner) {
                if (owner.relocation == null || owner.relocation.retained != this) {
                    throw new IllegalStateException(
                            "serial queue retained relocation is not active");
                }
                return ZLinkRetainedSerialQueueCommit.cut(
                        this, owner.relocation.acceptanceEpoch, owner.heldRecordsLocked());
            }
        }

        @Override
        public boolean matches(ZLinkRetainedSerialQueueCommit.Cut cut) {
            synchronized (owner) {
                return cut != null
                        && cut.belongsTo(this)
                        && owner.relocation != null
                        && owner.relocation.retained == this
                        && owner.relocation.acceptanceEpoch == cut.epoch();
            }
        }

        @Override
        public void establish(ZLinkRetainedSerialQueueCommit.Cut cut) {
            synchronized (owner) {
                if (!matches(cut)) {
                    throw new IllegalStateException(
                            "serial queue durable cut is no longer current");
                }
                durableCut = true;
            }
        }

        @Override
        public void finish(ZLinkRetainedSerialQueueCommit.Cut cut) {
            synchronized (owner) {
                if (!matches(cut)) {
                    throw new IllegalStateException(
                            "serial queue relocation cut is no longer current");
                }
                if (!durableCut) {
                    throw new IllegalStateException("serial queue durable cut is not established");
                }
                detach();
            }
        }

        @Override
        public void detach() {
            synchronized (owner) {
                if (owner.relocation == null || owner.relocation.retained != this) return;
                List<Entry> released =
                        new ArrayList<>(
                                owner.relocation.captured.size() + owner.relocation.held.size());
                released.addAll(owner.relocation.captured);
                released.addAll(owner.relocation.held);
                entries = List.copyOf(released);
                owner.relocation = null;
                owner.relocated = true;
            }
        }

        @Override
        public boolean canAbort() {
            synchronized (owner) {
                return !completed.get()
                        && (owner.relocation != null && owner.relocation.retained == this
                                || owner.relocation == null && owner.relocated && entries != null);
            }
        }

        @Override
        public void abort() {
            boolean scheduleDrain;
            synchronized (owner) {
                if (!canAbort()) {
                    throw new IllegalStateException(
                            "serial queue retained relocation cannot be restored");
                }
                List<Entry> restored;
                if (owner.relocation != null) {
                    restored =
                            new ArrayList<>(
                                    owner.relocation.captured.size()
                                            + owner.relocation.held.size());
                    restored.addAll(owner.relocation.captured);
                    restored.addAll(owner.relocation.held);
                    owner.relocation = null;
                } else {
                    restored = entries;
                    owner.relocated = false;
                }
                entries = null;
                durableCut = false;
                for (Entry entry : restored) {
                    if (entry.lane == Lane.LIFECYCLE) {
                        owner.lifecyclePending.addLast(entry);
                    } else if (entry.continuation) {
                        owner.continuationPending.addLast(entry);
                    } else {
                        owner.appendApplicationPending(entry);
                    }
                }
                scheduleDrain = owner.requestDrainLocked();
            }
            owner.scheduleDrainIfNeeded(scheduleDrain, null);
        }

        @Override
        public void complete() {
            owner.completeRelocationCommit(this);
        }

        private boolean durableCut;
    }

    public record QueuedRecord(long sequence, byte[] payload) {
        public QueuedRecord {
            if (sequence <= 0) {
                throw new IllegalArgumentException("queue record sequence must be positive");
            }
            payload = Objects.requireNonNull(payload, "payload").clone();
        }

        @Override
        public byte[] payload() {
            return payload.clone();
        }
    }

    public record RelocationSeal(long serial, List<QueuedRecord> captured) {
        public RelocationSeal(long serial, List<QueuedRecord> captured) {
            if (serial <= 0) {
                throw new IllegalArgumentException("relocation seal serial must be positive");
            }
            this.serial = serial;
            this.captured =
                    captured instanceof PublicCapture view && view.owner == null
                            ? new PublicCapture(this, view.seal, view.records)
                            : List.copyOf(captured);
        }
    }

    private static RelocationSeal publicSeal(ZLinkQueuedWireRecord.Seal seal) {
        return new RelocationSeal(
                seal.serial(), new PublicCapture(null, seal, publicRecords(seal.captured())));
    }

    private static ZLinkQueuedWireRecord.Seal wireSeal(RelocationSeal seal) {
        return seal != null
                        && seal.captured instanceof PublicCapture capture
                        && capture.owner == seal
                ? capture.seal
                : null;
    }

    private static List<QueuedRecord> publicRecords(List<ZLinkQueuedWireRecord> records) {
        return records.stream()
                .map(
                        record -> {
                            byte[] bytes = record.payload().payload();
                            return new QueuedRecord(
                                    record.sequence(), bytes == null ? new byte[0] : bytes);
                        })
                .toList();
    }

    // Binds a public projection to the exact seal. The public constructor copies a
    // list taken from an existing seal, so it cannot create another valid token.
    private static final class PublicCapture extends AbstractList<QueuedRecord>
            implements RandomAccess {
        private final RelocationSeal owner;
        private final ZLinkQueuedWireRecord.Seal seal;
        private final List<QueuedRecord> records;

        private PublicCapture(
                RelocationSeal owner, ZLinkQueuedWireRecord.Seal seal, List<QueuedRecord> records) {
            this.owner = owner;
            this.seal = seal;
            this.records = records;
        }

        @Override
        public QueuedRecord get(int index) {
            return records.get(index);
        }

        @Override
        public int size() {
            return records.size();
        }
    }

    public static final class RelocationBoundary {
        private final ZLinkSerialExecutionQueue owner;
        private final CompletableFuture<Void> reached = new CompletableFuture<>();
        private final CompletableFuture<Void> released = new CompletableFuture<>();
        private final CompletableFuture<Void> finished = new CompletableFuture<>();
        private Entry entry;

        private RelocationBoundary(ZLinkSerialExecutionQueue owner) {
            this.owner = owner;
        }

        /** Withdrawal and dispatch compete for the same lifecycle entry. */
        CompletionStage<Boolean> withdrawBeforeTurn() {
            return owner.underSharedSpotGateAsync(
                    () -> {
                        if (owner.sharedSpotGate != null
                                && owner.sharedSpotGate.isPendingBoundaryMember(owner, this)) {
                            return owner.sharedSpotGate.withdrawBoundaryOnGate(
                                    owner.sharedSpotGate.pendingBoundary.members());
                        }
                        return withdrawOnGate();
                    });
        }

        private boolean withdrawOnGate() {
            List<CompletableFuture<Void>> quiescent;
            boolean schedule;
            synchronized (owner) {
                if (!owner.lifecyclePending.remove(entry)
                        && (owner.sharedSpotGate == null
                                || !owner.publishedLifecycle.remove(entry))) {
                    return false;
                }
                owner.decrementOutstanding();
                quiescent = owner.takeQuiescenceWaitersIfReady();
                schedule = owner.requestDrainLocked();
            }
            release();
            entry.result.complete(null);
            finished.complete(null);
            quiescent.forEach(waiter -> waiter.complete(null));
            owner.scheduleDrainIfNeeded(schedule, null);
            return true;
        }

        private CompletionStage<Void> reach() {
            reached.complete(null);
            return released;
        }

        public CompletionStage<Void> reached() {
            return reached;
        }

        public CompletionStage<Void> finished() {
            return finished;
        }

        public void release() {
            released.complete(null);
        }
    }

    static final class Entry implements ZLinkHandlerTurn {
        private long started;

        private void describe(List<String> items, String owner) {
            if (result.isDone() || started == 0) return;
            var payload = message;
            var callback = operation;
            String name =
                    payload != null
                            ? payload.getClass().getSimpleName()
                            : callback != null
                                    ? callback.getClass().getName()
                                    : Long.toString(sequence);
            items.add(
                    owner
                            + " "
                            + lane
                            + " "
                            + name
                            + " "
                            + java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(
                                    System.nanoTime() - started)
                            + "ms");
        }

        private final long sequence;
        private volatile boolean yieldAdmitted;
        private WireRecord record;
        private final Supplier<WireRecord> lazyRecord;
        private Supplier<CompletionStage<Void>> operation;
        Object message;
        private final Runnable relocationRelease;
        private final CompletableFuture<Void> result;
        private final CompletableFuture<Void> admission;
        private final ZLinkFlowContext.State flow;
        final ZLinkApplicationJobContext.QueuedOwnership applicationJobOwnership;
        private final RelocationBoundary relocationBoundary;
        private final Lane lane;
        private final boolean continuation;
        // The first entry of the turn this continuation resumes; null for that first entry.
        private Entry origin;
        private ZLinkSerialExecutionQueue ownerMailbox;

        private Entry turnOrigin() {
            return origin == null ? this : origin;
        }

        @Override
        public boolean belongsTo(ZLinkSerialExecutionQueue queue) {
            return turnOrigin().ownerMailbox == queue;
        }

        @Override
        public CompletionStage<Void> ended() {
            return turnOrigin().result.handle((ignored, failure) -> null);
        }

        private Entry(
                long sequence,
                WireRecord record,
                Supplier<CompletionStage<Void>> operation,
                Runnable relocationRelease,
                CompletableFuture<Void> result,
                ZLinkFlowContext.State flow,
                RelocationBoundary relocationBoundary,
                Lane lane,
                boolean continuation) {
            this(
                    sequence,
                    record,
                    operation,
                    relocationRelease,
                    result,
                    flow,
                    relocationBoundary,
                    lane,
                    continuation,
                    null);
        }

        private Entry(
                long sequence,
                WireRecord record,
                Supplier<CompletionStage<Void>> operation,
                Runnable relocationRelease,
                CompletableFuture<Void> result,
                ZLinkFlowContext.State flow,
                RelocationBoundary relocationBoundary,
                Lane lane,
                boolean continuation,
                CompletableFuture<Void> admission,
                boolean transferPermit) {
            this(
                    sequence,
                    record,
                    null,
                    operation,
                    relocationRelease,
                    result,
                    flow,
                    relocationBoundary,
                    lane,
                    continuation,
                    admission,
                    transferPermit);
        }

        private Entry(
                long sequence,
                WireRecord record,
                Supplier<CompletionStage<Void>> operation,
                Runnable relocationRelease,
                CompletableFuture<Void> result,
                ZLinkFlowContext.State flow,
                RelocationBoundary relocationBoundary,
                Lane lane,
                boolean continuation,
                CompletableFuture<Void> admission) {
            this(
                    sequence,
                    record,
                    null,
                    operation,
                    relocationRelease,
                    result,
                    flow,
                    relocationBoundary,
                    lane,
                    continuation,
                    admission);
        }

        private Entry(
                long sequence,
                WireRecord record,
                Supplier<WireRecord> lazyRecord,
                Supplier<CompletionStage<Void>> operation,
                Runnable relocationRelease,
                CompletableFuture<Void> result,
                ZLinkFlowContext.State flow,
                RelocationBoundary relocationBoundary,
                Lane lane,
                boolean continuation,
                CompletableFuture<Void> admission) {
            this(
                    sequence,
                    record,
                    lazyRecord,
                    operation,
                    relocationRelease,
                    result,
                    flow,
                    relocationBoundary,
                    lane,
                    continuation,
                    admission,
                    true);
        }

        private Entry(
                long sequence,
                WireRecord record,
                Supplier<WireRecord> lazyRecord,
                Supplier<CompletionStage<Void>> operation,
                Runnable relocationRelease,
                CompletableFuture<Void> result,
                ZLinkFlowContext.State flow,
                RelocationBoundary relocationBoundary,
                Lane lane,
                boolean continuation,
                CompletableFuture<Void> admission,
                boolean transferPermit) {
            this.sequence = sequence;
            this.record = record;
            this.lazyRecord = lazyRecord;
            this.operation = operation;
            this.relocationRelease = relocationRelease;
            this.applicationJobOwnership =
                    transferPermit ? ZLinkApplicationJobContext.transferQueuedOwnership() : null;
            this.result = result == null ? acceptedResult() : result;
            this.admission = admission;
            this.flow = flow;
            this.relocationBoundary = relocationBoundary;
            this.lane = lane;
            this.continuation = continuation;
        }

        private Entry(
                long sequence,
                Supplier<WireRecord> lazyRecord,
                Supplier<CompletionStage<Void>> operation,
                Runnable relocationRelease,
                CompletableFuture<Void> result,
                ZLinkFlowContext.State flow,
                RelocationBoundary relocationBoundary,
                Lane lane,
                boolean continuation) {
            this(
                    sequence,
                    lazyRecord,
                    operation,
                    relocationRelease,
                    result,
                    flow,
                    relocationBoundary,
                    lane,
                    continuation,
                    null);
        }

        private Entry(
                long sequence,
                Supplier<WireRecord> lazyRecord,
                Supplier<CompletionStage<Void>> operation,
                Runnable relocationRelease,
                CompletableFuture<Void> result,
                ZLinkFlowContext.State flow,
                RelocationBoundary relocationBoundary,
                Lane lane,
                boolean continuation,
                CompletableFuture<Void> admission) {
            this(
                    sequence,
                    null,
                    Objects.requireNonNull(lazyRecord, "lazyRecord"),
                    operation,
                    relocationRelease,
                    result,
                    flow,
                    relocationBoundary,
                    lane,
                    continuation,
                    admission);
        }

        private CompletableFuture<Void> acceptedResult() {
            if (applicationJobOwnership == null) return new CompletableFuture<>();
            return ZLinkCompletionBridge.newCancellationFuture(
                    failure -> {
                        if (failure != null) {
                            ownerMailbox.returnCallerAdmission(this);
                        }
                    });
        }

        private boolean hasRelocationRecord() {
            return record != null || lazyRecord != null;
        }

        private boolean canCaptureRelocationRecord() {
            return hasRelocationRecord() && ZLinkConfirmedReplay.capturable(operation);
        }

        private synchronized ZLinkQueuedWireRecord queuedRecord() {
            if (record == null) {
                record =
                        Objects.requireNonNull(
                                lazyRecord.get(), "relocation record supplier returned null");
            }
            return new ZLinkQueuedWireRecord(sequence, record);
        }
    }

    private record EnqueueResult(CompletionStage<Void> result, boolean scheduleDrain, Entry entry) {
        EnqueueResult(Entry entry, boolean scheduleDrain) {
            this(entry.result, scheduleDrain, entry);
        }

        CompletionStage<Void> reportAdmissionRejection(CompletableFuture<Void> admission) {
            if (entry == null && admission != null) {
                result.whenComplete((done, failure) -> admission.completeExceptionally(failure));
            }
            return result;
        }
    }

    private static final class RelocationState {
        private final long serial;
        private final ZLinkQueuedWireRecord.Seal seal;
        private final ArrayDeque<Entry> captured;
        private final ArrayDeque<Entry> held = new ArrayDeque<>();
        private boolean frozen;
        private long acceptanceEpoch;
        private RetainedCommit retained;

        private RelocationState(
                long serial, ZLinkQueuedWireRecord.Seal seal, ArrayDeque<Entry> captured) {
            this.serial = serial;
            this.seal = seal;
            this.captured = captured;
        }
    }
}
