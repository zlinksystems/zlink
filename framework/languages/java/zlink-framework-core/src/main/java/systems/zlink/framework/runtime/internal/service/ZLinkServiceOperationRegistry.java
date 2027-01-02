package systems.zlink.framework.runtime.internal.service;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;
import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkReceiveBatchBudget;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationWireCodec.ReplyRelayAck;

import zlink.framework.service.v1.ServiceWireV1;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.time.Duration;
import java.util.Arrays;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

/** Owns operation correlation, request deadlines, and terminal-once completion. */
public final class ZLinkServiceOperationRegistry implements AutoCloseable {
    private static final boolean REQUEST_DEADLINE_DIAGNOSTICS =
            "1".equals(System.getenv("ZLINK_DEBUG_FRAMEWORK_RELOCATION"));
    private final ThreadFactory maintenanceFactory;
    Thread maintenance;
    // The worker's reserved wheel visit survives removal of the last pending request.
    private volatile long maintenanceTick = -1;
    private final LongSupplier nanoTime;
    private final Supplier<? extends Throwable> timeoutFailure;
    private final ZLinkServiceCompletionDispatcher completions =
            ZLinkServiceCompletionDispatcher.INSTANCE;
    private final ZLinkStateLane owner;
    private final ZLinkTelemetryOwner.Host telemetryHost;
    private final ConcurrentHashMap<UUID, Entry<?>> pending;
    private final Throwable closeFailure;
    // SPOT requests submitted with a caller registry still settle in that registry.
    private final ConcurrentHashMap<UUID, ZLinkServiceOperationRegistry> externalRelocationOwners =
            new ConcurrentHashMap<>();
    private static final long DEADLINE_TICK_NANOS = TimeUnit.MILLISECONDS.toNanos(1);
    private static final int DEADLINE_SLOTS = 256;
    private static final int BITMAP_WORD_BITS = Long.SIZE;
    private final Entry<?>[] deadlineHeads = new Entry<?>[DEADLINE_SLOTS];
    private final Entry<?>[] deadlineTails = new Entry<?>[DEADLINE_SLOTS];
    private final long[] deadlineOccupied = new long[DEADLINE_SLOTS / BITMAP_WORD_BITS];
    private final long deadlineOrigin;
    private long deadlineTick;
    private long maintenanceVisitedTick;
    private long deadlineSweepEndTick = -1;
    private long deadlineNextVisitTick;
    private static final long VISIT_IN_FLIGHT = -2;
    private Entry<?> deadlineCursor;
    private volatile boolean closed;

    long maintenanceTickForTest() {
        return maintenanceTick;
    }

    ZLinkStateLane ownerLaneForTest() {
        return owner;
    }

    Object[] deadlineHeadsForTest() {
        return deadlineHeads.clone();
    }

    Object[] deadlineTailsForTest() {
        return deadlineTails.clone();
    }

    Object deadlineCursorForTest() {
        return deadlineCursor;
    }

    int deadlineEntryCountForTest() {
        int count = 0;
        for (Entry<?> entry : deadlineHeads) {
            while (entry != null) {
                count++;
                entry = entry.deadlineNext;
            }
        }
        return count;
    }

    Object pendingEntryForTest(UUID id) {
        return pending.get(id);
    }

    java.util.Set<UUID> pendingIdsForTest() {
        return java.util.Set.copyOf(pending.keySet());
    }

    Object pendingReceiverForTest() {
        if (pending.size() != 1) throw new IllegalStateException("expected one pending operation");
        return pending.values().iterator().next().completion;
    }

    boolean pendingRegisteredForTest() {
        if (pending.size() != 1) throw new IllegalStateException("expected one pending operation");
        return pending.values().iterator().next().registeredForTest();
    }

    public ZLinkServiceOperationRegistry() {
        this(new IllegalStateException("service runtime is closed"));
    }

    public ZLinkServiceOperationRegistry(Throwable closeFailure) {
        this(closeFailure, () -> new TimeoutException("service operation timed out"));
    }

    ZLinkServiceOperationRegistry(ThreadFactory maintenanceFactory) {
        this(maintenanceFactory, new IllegalStateException("service runtime is closed"));
    }

    ZLinkServiceOperationRegistry(ThreadFactory maintenanceFactory, Throwable closeFailure) {
        this(maintenanceFactory, closeFailure, System::nanoTime);
    }

    public ZLinkServiceOperationRegistry(
            Throwable closeFailure, Supplier<? extends Throwable> timeoutFailure) {
        this(closeFailure, timeoutFailure, System::nanoTime);
    }

    ZLinkServiceOperationRegistry(
            ThreadFactory maintenanceFactory, Throwable closeFailure, LongSupplier nanoTime) {
        this(
                maintenanceFactory,
                closeFailure,
                () -> new TimeoutException("service operation timed out"),
                nanoTime);
    }

    public ZLinkServiceOperationRegistry(
            Throwable closeFailure,
            Supplier<? extends Throwable> timeoutFailure,
            LongSupplier nanoTime) {
        this(
                Thread.ofVirtual().name("zlink-jvm-operation-maintenance").factory(),
                closeFailure,
                timeoutFailure,
                nanoTime);
    }

    ZLinkServiceOperationRegistry(
            ThreadFactory maintenanceFactory,
            Throwable closeFailure,
            Supplier<? extends Throwable> timeoutFailure,
            LongSupplier nanoTime) {
        this(new ZLinkStateLane(), maintenanceFactory, closeFailure, timeoutFailure, nanoTime);
    }

    public ZLinkServiceOperationRegistry(ZLinkStateLane owner, Throwable closeFailure) {
        this(
                owner,
                Thread.ofVirtual().name("zlink-jvm-operation-maintenance").factory(),
                closeFailure,
                () -> new TimeoutException("service operation timed out"),
                System::nanoTime);
    }

    public ZLinkServiceOperationRegistry(
            ZLinkStateLane owner,
            Throwable closeFailure,
            Supplier<? extends Throwable> timeoutFailure,
            LongSupplier nanoTime) {
        this(
                owner,
                Thread.ofVirtual().name("zlink-jvm-operation-maintenance").factory(),
                closeFailure,
                timeoutFailure,
                nanoTime);
    }

    ZLinkServiceOperationRegistry(
            ZLinkStateLane owner,
            ThreadFactory maintenanceFactory,
            Throwable closeFailure,
            Supplier<? extends Throwable> timeoutFailure,
            LongSupplier nanoTime) {
        this(
                owner,
                maintenanceFactory,
                closeFailure,
                timeoutFailure,
                nanoTime,
                new ConcurrentHashMap<>());
    }

    ZLinkServiceOperationRegistry(
            ZLinkStateLane owner,
            ThreadFactory maintenanceFactory,
            Throwable closeFailure,
            Supplier<? extends Throwable> timeoutFailure,
            LongSupplier nanoTime,
            ConcurrentHashMap<UUID, Entry<?>> pending) {
        this(owner, maintenanceFactory, closeFailure, timeoutFailure, nanoTime, pending, null);
    }

    public ZLinkServiceOperationRegistry(
            ZLinkStateLane owner,
            Throwable closeFailure,
            Supplier<? extends Throwable> timeoutFailure,
            LongSupplier nanoTime,
            ZLinkTelemetryOwner.Host telemetryHost) {
        this(
                owner,
                Thread.ofVirtual().name("zlink-jvm-operation-maintenance").factory(),
                closeFailure,
                timeoutFailure,
                nanoTime,
                new ConcurrentHashMap<>(),
                telemetryHost);
    }

    private ZLinkServiceOperationRegistry(
            ZLinkStateLane owner,
            ThreadFactory maintenanceFactory,
            Throwable closeFailure,
            Supplier<? extends Throwable> timeoutFailure,
            LongSupplier nanoTime,
            ConcurrentHashMap<UUID, Entry<?>> pending,
            ZLinkTelemetryOwner.Host telemetryHost) {
        this.pending = Objects.requireNonNull(pending, "pending");
        this.owner = Objects.requireNonNull(owner, "owner");
        this.telemetryHost = telemetryHost;
        this.maintenanceFactory = Objects.requireNonNull(maintenanceFactory, "maintenanceFactory");
        this.closeFailure = Objects.requireNonNull(closeFailure, "closeFailure");
        this.timeoutFailure = Objects.requireNonNull(timeoutFailure, "timeoutFailure");
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
        this.deadlineOrigin = nanoTime.getAsLong();
    }

    public <T> CompletionStage<Operation<T>> register(Duration timeout) {
        return register(timeout, null);
    }

    /** Registers the full identity already carried by the service wire. */
    public <T> CompletionStage<Operation<T>> register(UUID operationId, Duration timeout) {
        return register(timeout, Objects.requireNonNull(operationId, "operationId"));
    }

    private <T> CompletionStage<Operation<T>> register(Duration timeout, UUID suppliedId) {
        long timeoutNanos = timeoutNanos(timeout);
        long deadline = nanoTime.getAsLong() + timeoutNanos;
        return submitOwnerTurn(() -> registerOnOwner(deadline, suppliedId, Kind.REQUEST));
    }

    /** Direct registration for a submission already executing on this registry's owner. */
    public <T> Operation<T> registerOnOwner(Duration timeout) {
        if (!owner.isOnLane())
            throw new IllegalStateException("registration requires its owner turn");
        return registerOnOwner(nanoTime.getAsLong() + timeoutNanos(timeout), null, Kind.REQUEST);
    }

    /** Registers a backpressured send before observing its binding admission terminal. */
    public CompletionStage<Void> submitSend(Supplier<CompletionStage<Void>> admitted) {
        return submitSend(admitted, () -> {});
    }

    /** Releases owned send inputs after transport admission settles or registration is rejected. */
    public CompletionStage<Void> submitSend(
            Supplier<CompletionStage<Void>> admitted, Runnable release) {
        Objects.requireNonNull(admitted, "admitted");
        var completion = new CompletableFuture<Void>();
        CompletionStage<Boolean> registration;
        try {
            registration =
                    submitOwnerTurn(
                            () -> {
                                if (closed) return false;
                                UUID id = ZLinkServiceOperationIds.next();
                                Entry<Void> entry =
                                        registerEntry(0, id, Kind.SEND, completion, null);
                                CompletionStage<Void> transportAdmission;
                                try {
                                    transportAdmission =
                                            Objects.requireNonNull(
                                                    admitted.get(), "binding admission");
                                } catch (RuntimeException | Error failure) {
                                    transportAdmission = CompletableFuture.failedStage(failure);
                                }
                                transportAdmission.whenComplete(
                                        (ignored, failure) -> {
                                            var terminalFailure = releaseSend(release, failure);
                                            if (terminalFailure != null)
                                                completeExceptionally(entry, terminalFailure);
                                            else complete(entry, null);
                                        });
                                return true;
                            },
                            true);
        } catch (RuntimeException | Error failure) {
            registration = CompletableFuture.failedStage(failure);
        }
        registration.whenComplete(
                (accepted, failure) -> {
                    if (failure != null || !accepted) {
                        var rejection =
                                releaseSend(release, failure == null ? closeFailure : failure);
                        ZLinkServiceCompletionDispatcher.deliver(
                                CompletableFuture.failedStage(rejection), completion);
                    }
                });
        // Cancellation ends only this caller's view, never physical send admission.
        return completion.minimalCompletionStage();
    }

    private static Throwable releaseSend(Runnable release, Throwable failure) {
        try {
            release.run();
        } catch (RuntimeException | Error cleanupFailure) {
            if (failure == null || failure == cleanupFailure) return cleanupFailure;
            var combined = new IllegalStateException("failed to release send inputs", failure);
            combined.addSuppressed(cleanupFailure);
            return combined;
        }
        return failure;
    }

    private <T> CompletionStage<T> submitOwnerTurn(Supplier<T> work) {
        return submitOwnerTurn(work, false);
    }

    private <T> CompletionStage<T> submitOwnerTurn(Supplier<T> work, boolean submission) {
        if (owner.isOnLane()) {
            try {
                return CompletableFuture.completedFuture(work.get());
            } catch (RuntimeException | Error failure) {
                return CompletableFuture.failedStage(failure);
            }
        }
        var flow = ZLinkFlowContext.current();
        if (submission && ZLinkBlockingCalls.mayWaitForLaneTurn()) {
            try {
                return CompletableFuture.completedFuture(
                        owner.awaitResult(() -> ZLinkFlowContext.call(flow, work)));
            } catch (RuntimeException | Error failure) {
                return CompletableFuture.failedStage(failure);
            }
        }
        return owner.runAsync(() -> ZLinkFlowContext.call(flow, work));
    }

    public <T> CompletableFuture<T> submit(
            UUID id,
            Duration timeout,
            Supplier<? extends CompletionStage<T>> submission,
            Consumer<? super T> discardValue) {
        return submitUntil(
                id, nanoTime.getAsLong() + timeoutNanos(timeout), submission, discardValue);
    }

    public <T> CompletableFuture<T> submit(
            Operation<T> operation,
            Duration timeout,
            Supplier<? extends CompletionStage<T>> submission,
            Consumer<? super T> discardValue) {
        return submitUntil(
                operation, nanoTime.getAsLong() + timeoutNanos(timeout), submission, discardValue);
    }

    /** Uses the absolute deadline already established before asynchronous preparation. */
    public <T> CompletableFuture<T> submitUntil(
            UUID id,
            long deadline,
            Supplier<? extends CompletionStage<T>> submission,
            Consumer<? super T> discardValue) {
        return submitUntil(prepareOperation(id), deadline, submission, discardValue);
    }

    private <T> CompletableFuture<T> submitUntil(
            Operation<T> completion,
            long deadline,
            Supplier<? extends CompletionStage<T>> submission,
            Consumer<? super T> discardValue) {
        Objects.requireNonNull(submission, "submission");
        submitTerminal(
                completion.id(),
                deadline,
                terminal -> {
                    CompletionStage<T> submitted =
                            Objects.requireNonNull(submission.get(), "submission result");
                    submitted.whenComplete(terminal);
                    return submitted;
                },
                discardValue,
                completion);
        return completion;
    }

    /**
     * Registers an operation whose submission reports its terminal straight to this entry (spec 08
     * §3 E3/E5): the submission receives the entry's terminal callback. Its returned producer stage
     * remains owned by the submission so physical processing can finish after logical terminal. A
     * value that arrives after the entry ended (timeout, cancellation, close) goes to {@code
     * discardValue}.
     */
    public <T> CompletableFuture<T> submitTerminal(
            UUID id,
            Duration timeout,
            Function<BiConsumer<T, Throwable>, CompletionStage<?>> submission,
            Consumer<? super T> discardValue) {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(submission, "submission");
        Objects.requireNonNull(discardValue, "discardValue");
        Operation<T> completion = prepareOperation(id);
        submitTerminal(id, timeout, submission, discardValue, completion);
        return completion;
    }

    /** Uses the caller's pre-created typed receiver as the registered completion destination. */
    public <T> CompletionStage<Boolean> submitTerminal(
            UUID id,
            Duration timeout,
            Function<BiConsumer<T, Throwable>, CompletionStage<?>> submission,
            Consumer<? super T> discardValue,
            Operation<?> completion) {
        return submitTerminal(
                id,
                nanoTime.getAsLong() + timeoutNanos(timeout),
                submission,
                discardValue,
                completion);
    }

    public <T> CompletionStage<Boolean> submitTerminal(
            UUID id,
            long deadline,
            Function<BiConsumer<T, Throwable>, CompletionStage<?>> submission,
            Consumer<? super T> discardValue,
            Operation<?> completion) {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(submission, "submission");
        Objects.requireNonNull(discardValue, "discardValue");
        Objects.requireNonNull(completion, "completion");
        if (!completion.id().equals(id))
            throw new IllegalArgumentException("receiver and operation identities differ");
        if (completion instanceof ObservedOperation<?> observed)
            observed.progress.bindTelemetryHost(telemetryHost);
        var registration =
                submitOwnerTurn(
                        () -> {
                            if (!completion.beginRegistration()) return false;
                            if (closed) {
                                if (!completion.finishRegistration(this)) return false;
                                postRegistrationFailure(completion, closeFailure);
                                return false;
                            }
                            long remaining = deadline - nanoTime.getAsLong();
                            if (remaining <= 0) {
                                if (!completion.finishRegistration(this)) return false;
                                postRegistrationFailure(completion, timeoutFailure.get());
                                return false;
                            }
                            Entry<T> entry =
                                    registerEntry(deadline, Kind.REQUEST, completion, discardValue);
                            if (!completion.finishRegistration(this)) {
                                abandonRegistration(entry);
                                return false;
                            }
                            if (!isPending(id)) return false;
                            submitOnOwner(entry, submission, discardValue);
                            return true;
                        },
                        true);
        registration.whenComplete(
                (accepted, failure) -> {
                    if (failure != null && completion.rejectRegistration(this))
                        postRegistrationFailure(completion, failure);
                });
        return registration;
    }

    private void postRegistrationFailure(Operation<?> completion, Throwable failure) {
        Entry<Object> entry = completion.newEntry(null);
        completions.register(entry);
        entry.completeWithFailure(failure);
        completions.post(entry);
    }

    /** Continues physical work under the original logical registration and deadline. */
    public <T> CompletionStage<Boolean> submitRegistered(
            UUID id,
            Function<BiConsumer<T, Throwable>, CompletionStage<?>> submission,
            Consumer<? super T> discardValue) {
        var continued =
                submitOwnerTurn(
                        () -> {
                            @SuppressWarnings("unchecked")
                            Entry<T> entry = (Entry<T>) pending.get(id);
                            if (entry == null) return false;
                            if (entry.deadlineNanos <= nanoTime.getAsLong()) {
                                completeExceptionally(entry, timeoutFailure.get());
                                return false;
                            }
                            submitOnOwner(entry, submission, discardValue);
                            return true;
                        },
                        true);
        continued.whenComplete(
                (accepted, failure) -> {
                    if (failure != null) completeExceptionally(id, failure);
                });
        return continued;
    }

    private <T> void submitOnOwner(
            Entry<T> entry,
            Function<BiConsumer<T, Throwable>, CompletionStage<?>> submission,
            Consumer<? super T> discardValue) {
        BiConsumer<T, Throwable> terminal =
                (value, failure) -> {
                    if (failure != null) completeExceptionally(entry, failure);
                    else if (!complete(entry, value) && value != null) discardValue.accept(value);
                };
        try {
            submission.apply(terminal);
        } catch (RuntimeException | Error failure) {
            completeExceptionally(entry, failure);
        }
    }

    /** Associates a wire reply route with the already registered requester operation. */
    public <T> void registerRelocationReply(
            ZLinkServiceOperationRegistry operationOwner,
            Operation<T> operation,
            long replyRoute,
            Function<ZLinkServiceRelocationWireCodec.StoredReply, T> decode) {
        UUID id = operation.id();
        @SuppressWarnings("unchecked")
        Entry<T> entry = (Entry<T>) operationOwner.pending.get(id);
        if (closed || entry == null) return;
        if (entry.relocationReplyDecoder != null) {
            throw new IllegalStateException("relocation reply route is already registered");
        }
        if (operationOwner != this) entry.relocationRequester = this;
        entry.relocationReplyRoute = replyRoute;
        entry.relocationReplyDecoder = decode;
        if (operationOwner != this) {
            if (externalRelocationOwners.putIfAbsent(id, operationOwner) != null) {
                throw new IllegalStateException("relocation reply route is already registered");
            }
            // Completion or requester shutdown can race with index insertion.
            if (closed || operationOwner.pending.get(id) != entry) {
                externalRelocationOwners.remove(id, operationOwner);
            }
        }
    }

    /** Removes the reply route of an attempt refused before target admission. */
    public void releaseRelocationReplyAfterRefusal(Operation<?> operation) {
        var entry = pending.get(operation.id());
        if (entry == null) return;
        removeRelocationRequester(entry);
        entry.relocationReplyDecoder = null;
    }

    public CompletionStage<ZLinkServiceRelocationWireCodec.ReplyRelayAck> acceptRelocationReply(
            ZLinkServiceRelocationWireCodec.StoredReply reply,
            ZLinkServiceRelocationWireCodec.RequestSourceFence localSource) {
        var relay = reply.relay();
        UUID id = new UUID(relay.operation().high(), relay.operation().low());
        var operationOwner = this;
        var entry = pending.get(id);
        if (entry == null) {
            var externalOwner = externalRelocationOwners.get(id);
            if (externalOwner != null) {
                operationOwner = externalOwner;
                entry = externalOwner.pending.get(id);
            }
        }
        if (entry != null) {
            if (entry.relocationReplyDecoder == null
                    || entry.relocationReplyRoute != relay.replyRouteId()) {
                if (operationOwner.pending.get(id) == entry) {
                    return CompletableFuture.completedFuture(null);
                }
            } else if (operationOwner.take(entry) != null) {
                var ack =
                        new ReplyRelayAck(
                                relay.relocation(),
                                relay.coordinator(),
                                relay.operation(),
                                relay.replyRouteId(),
                                localSource,
                                ReplyRelayAck.TERMINAL_RECEIVED);
                var received = entry.completion.handle((value, failure) -> ack);
                entry.completeWithRelocationReply(reply);
                deliverResult(entry);
                return received;
            }
        }
        return CompletableFuture.completedFuture(
                new ReplyRelayAck(
                        relay.relocation(),
                        relay.coordinator(),
                        relay.operation(),
                        relay.replyRouteId(),
                        localSource,
                        ReplyRelayAck.ALREADY_TERMINAL));
    }

    public <T> boolean complete(UUID id, T value) {
        @SuppressWarnings("unchecked")
        Entry<T> entry = (Entry<T>) pending.get(Objects.requireNonNull(id, "id"));
        return complete(entry, value);
    }

    /** Validates a one-way terminal against the pending operation before claiming it. */
    public <T> boolean completeMatching(UUID id, T value, Predicate<CompletableFuture<?>> matches) {
        @SuppressWarnings("unchecked")
        Entry<T> entry = (Entry<T>) pending.get(Objects.requireNonNull(id, "id"));
        return entry != null && matches.test(entry.completion) && complete(entry, value);
    }

    private <T> boolean complete(Entry<T> entry, T value) {
        if (entry == null || take(entry) == null) return false;
        entry.completeWithValue(value);
        deliverResult(entry);
        return true;
    }

    public boolean completeExceptionally(UUID id, Throwable failure) {
        Objects.requireNonNull(failure, "failure");
        return completeExceptionally(pending.get(Objects.requireNonNull(id, "id")), failure);
    }

    public boolean failMatching(
            UUID id, Throwable failure, Predicate<CompletableFuture<?>> matches) {
        var entry = pending.get(Objects.requireNonNull(id, "id"));
        return entry != null
                && matches.test(entry.completion)
                && completeExceptionally(entry, failure);
    }

    public int failMatching(Throwable failure, Predicate<CompletableFuture<?>> matches) {
        Objects.requireNonNull(failure, "failure");
        Objects.requireNonNull(matches, "matches");
        int failed = 0;
        for (var entry : pending.values()) {
            if (matches.test(entry.completion) && completeExceptionally(entry, failure)) failed++;
        }
        return failed;
    }

    private boolean completeExceptionally(Entry<?> entry, Throwable failure) {
        if (entry == null || take(entry) == null) return false;
        entry.completeWithFailure(failure);
        deliverResult(entry);
        return true;
    }

    /**
     * Removes an operation whose transport submission was rejected before a request existed. No
     * callback is delivered for such an operation.
     */
    public boolean discard(UUID id) {
        Entry<?> entry = take(Objects.requireNonNull(id, "id"));
        if (entry == null) {
            return false;
        }
        entry.clearCancellation();
        completions.releaseWithoutDispatch(entry);
        return true;
    }

    /** The terminal table alone owns whether a logical request is still pending. */
    public boolean isPending(UUID id) {
        return pending.containsKey(Objects.requireNonNull(id, "id"));
    }

    public int pendingCount() {
        return pending.size();
    }

    /** Reads the one deadline owned by the registered logical request. */
    public Duration remainingTimeout(UUID id) {
        Entry<?> entry = pending.get(Objects.requireNonNull(id, "id"));
        if (entry == null) return Duration.ZERO;
        return Duration.ofNanos(Math.max(0L, entry.deadlineNanos - nanoTime.getAsLong()));
    }

    public boolean isClosed() {
        return closed;
    }

    @Override
    public void close() {
        var closing = submitOwnerTurn(this::closeOnOwner);
        // A handler or lane turn never waits for infrastructure progress.
        if (ZLinkStateLane.current() != null) return;
        Thread worker = ZLinkCompletionBridge.await(closing);
        if (worker != null && worker != Thread.currentThread()) {
            boolean interrupted = false;
            while (worker.isAlive()) {
                try {
                    worker.join();
                } catch (InterruptedException failure) {
                    interrupted = true;
                }
            }
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    public CompletionStage<Void> closeAsync() {
        return submitOwnerTurn(
                () -> {
                    closeOnOwner();
                    return null;
                });
    }

    private Thread closeOnOwner() {
        if (closed) return null;
        closed = true;
        LockSupport.unpark(maintenance);
        externalRelocationOwners.clear();
        cancelPendingOnOwner();
        Arrays.fill(deadlineHeads, null);
        Arrays.fill(deadlineTails, null);
        Arrays.fill(deadlineOccupied, 0);
        deadlineCursor = null;
        return maintenance;
    }

    public CompletionStage<Void> cancelPendingOperations() {
        return submitOwnerTurn(
                () -> {
                    cancelPendingOnOwner();
                    return null;
                });
    }

    private void cancelPendingOnOwner() {
        for (UUID id : pending.keySet()) completeExceptionally(id, closeFailure);
    }

    private Entry<?> take(UUID id) {
        Entry<?> entry = pending.get(id);
        return entry == null ? null : take(entry);
    }

    private Entry<?> take(Entry<?> entry) {
        if (entry.completion instanceof Operation<?> operation
                && !operation.finishRegistration(this)) return null;
        if (!pending.remove(entry.id, entry)) return null;
        removeRelocationRequester(entry);
        return entry;
    }

    private void removeRelocationRequester(Entry<?> entry) {
        var requester = entry.relocationRequester;
        if (requester == null) return;
        requester.externalRelocationOwners.remove(entry.id, this);
        entry.relocationRequester = null;
    }

    private void abandonRegistration(Entry<?> entry) {
        if (!pending.remove(entry.id, entry)) return;
        completions.releaseWithoutDispatch(entry);
    }

    private boolean cancel(UUID id, CompletableFuture<?> caller) {
        Entry<?> entry = pending.get(id);
        if (entry == null || entry.completion != caller || take(entry) == null) return false;
        entry.completeWithCancellation();
        completions.post(entry);
        return true;
    }

    private long nextOccupiedTick() {
        int slot = (int) (deadlineTick & (DEADLINE_SLOTS - 1));
        int firstWord = slot / BITMAP_WORD_BITS;
        int words = deadlineOccupied.length;
        for (int step = 0; step <= words; step++) {
            int word = (firstWord + step) % words;
            long bits = deadlineOccupied[word];
            if (step == 0) bits &= -1L << (slot % BITMAP_WORD_BITS);
            if (step == words) bits &= ~(-1L << (slot % BITMAP_WORD_BITS));
            if (bits != 0) {
                int next = word * BITMAP_WORD_BITS + Long.numberOfTrailingZeros(bits);
                return deadlineTick + ((next - slot) & (DEADLINE_SLOTS - 1));
            }
        }
        return -1;
    }

    private void indexDeadline(Entry<?> entry, long targetTick) {
        long tick = targetTick;
        int slot = (int) (tick & (DEADLINE_SLOTS - 1));
        entry.deadlineSlot = slot;
        entry.deadlineTick = tick;
        entry.deadlinePrevious = deadlineTails[slot];
        if (entry.deadlinePrevious == null) deadlineHeads[slot] = entry;
        else entry.deadlinePrevious.deadlineNext = entry;
        deadlineTails[slot] = entry;
        deadlineOccupied[slot / BITMAP_WORD_BITS] |= 1L << (slot % BITMAP_WORD_BITS);
    }

    private void unindexDeadline(Entry<?> entry) {
        int slot = entry.deadlineSlot;
        Entry<?> previous = entry.deadlinePrevious;
        if (previous == null && deadlineHeads[slot] != entry) return;
        Entry<?> next = entry.deadlineNext;
        if (previous == null) deadlineHeads[slot] = next;
        else previous.deadlineNext = next;
        if (next == null) deadlineTails[slot] = previous;
        else next.deadlinePrevious = previous;
        if (deadlineCursor == entry) {
            deadlineCursor = next;
            if (next == null) deadlineTick++;
        }
        if (deadlineHeads[slot] == null)
            deadlineOccupied[slot / BITMAP_WORD_BITS] &= ~(1L << (slot % BITMAP_WORD_BITS));
        entry.deadlinePrevious = null;
        entry.deadlineNext = null;
    }

    CompletionStage<Integer> expire(long nowNanos) {
        return submitOwnerTurn(() -> expireOnOwner(nowNanos));
    }

    private int expireOnOwner(long nowNanos) {
        Entry<?> expiredHead = null;
        Entry<?> expiredTail = null;
        int expired = 0;
        long startedNanos = nanoTime.getAsLong();
        long nowTick = (nowNanos - deadlineOrigin) / DEADLINE_TICK_NANOS;
        if (deadlineSweepEndTick < 0) {
            maintenanceVisitedTick = nowTick;
            deadlineTick = nowTick;
            deadlineSweepEndTick = nowTick + DEADLINE_SLOTS;
            deadlineNextVisitTick = nowTick + DEADLINE_SLOTS;
        }
        while (nanoTime.getAsLong() - startedNanos
                < ZLinkReceiveBatchBudget.DEFAULT_MAX_ELAPSED_NANOS) {
            if (deadlineCursor == null) {
                long next = nextOccupiedTick();
                if (next < 0 || next >= deadlineSweepEndTick) {
                    deadlineSweepEndTick = -1;
                    if (next >= 0 && nowTick - maintenanceVisitedTick >= DEADLINE_SLOTS) {
                        maintenanceVisitedTick = nowTick;
                        deadlineTick = nowTick;
                        deadlineSweepEndTick = nowTick + DEADLINE_SLOTS;
                        deadlineNextVisitTick = nowTick + DEADLINE_SLOTS;
                        continue;
                    }
                    break;
                }
                deadlineTick = next;
                deadlineCursor = deadlineHeads[(int) (next & (DEADLINE_SLOTS - 1))];
            }
            Entry<?> current = deadlineCursor;
            if (current.deadlineTick > nowTick && pending.get(current.id) == current) {
                deadlineNextVisitTick = Math.min(deadlineNextVisitTick, current.deadlineTick);
                deadlineCursor = current.deadlineNext;
                if (deadlineCursor == null) deadlineTick++;
                continue;
            }
            unindexDeadline(current);
            // E5 already removed completed entries; wheel cleanup does not claim them again.
            if (take(current) == null) continue;
            current.completeExpired(timeoutFailure, deadlineOrigin, nowNanos);
            current.dispatchNext(null);
            if (expiredTail == null) expiredHead = current;
            else expiredTail.dispatchNext(current);
            expiredTail = current;
            expired++;
        }
        completions.postChain(expiredHead, expiredTail);
        return expired;
    }

    private long nextMaintenanceTick() {
        if (nextOccupiedTick() < 0) return -1;
        // The cursor also reduces the next deadline while visiting, within the same budget.
        return deadlineSweepEndTick >= 0 ? maintenanceVisitedTick : deadlineNextVisitTick;
    }

    private void reserveMaintenanceVisit(Entry<?> entry) {
        if (deadlineSweepEndTick >= 0)
            deadlineNextVisitTick = Math.min(deadlineNextVisitTick, entry.deadlineTick);
        // Keep the booked visit even if completion has emptied the index. Only that visit
        // decides whether to stop; a later deadline cannot move it or needs another clock read.
        if (maintenanceTick == VISIT_IN_FLIGHT
                || maintenanceTick >= 0 && entry.deadlineTick >= maintenanceTick) return;
        long nowTick = (nanoTime.getAsLong() - deadlineOrigin) / DEADLINE_TICK_NANOS;
        if (maintenanceTick < 0) maintenanceVisitedTick = nowTick;
        long horizon = maintenanceVisitedTick + DEADLINE_SLOTS;
        long next = Math.min(entry.deadlineTick, horizon);
        if (maintenanceTick < 0 || next < maintenanceTick) {
            maintenanceTick = next;
            LockSupport.unpark(maintenance);
        }
    }

    private void maintainDeadlines() {
        while (!closed) {
            long tick = maintenanceTick;
            if (tick < 0) LockSupport.park(this);
            else {
                long remaining =
                        tick * DEADLINE_TICK_NANOS - (nanoTime.getAsLong() - deadlineOrigin);
                if (remaining > 0) LockSupport.parkNanos(this, remaining);
                else {
                    // Registration wakes must not submit another visit while this one is queued.
                    maintenanceTick = VISIT_IN_FLIGHT;
                    if (!owner.tryPost(
                            () -> {
                                if (!closed) {
                                    long now = nanoTime.getAsLong();
                                    expireOnOwner(now);
                                    maintenanceTick = nextMaintenanceTick();
                                }
                                LockSupport.unpark(maintenance);
                                return CompletableFuture.completedFuture(null);
                            })) return;
                }
            }
            if (Thread.interrupted()) return;
        }
    }

    private <T> Operation<T> registerOnOwner(long deadlineNanos, UUID suppliedId, Kind kind) {
        UUID id = suppliedId == null ? ZLinkServiceOperationIds.next() : suppliedId;
        return registerOnOwner(deadlineNanos, kind, new Operation<>(kind == Kind.REQUEST, id));
    }

    private <T> Operation<T> registerOnOwner(
            long deadlineNanos, Kind kind, Operation<T> operation) {
        operation.beginRegistration();
        Entry<T> entry = registerEntry(deadlineNanos, kind, operation, null);
        if (!operation.finishRegistration(this)) abandonRegistration(entry);
        return operation;
    }

    private <T> Entry<T> registerEntry(
            long deadline, Kind kind, Operation<?> completion, Consumer<? super T> discardValue) {
        return registerEntry(deadline, completion.id(), kind, completion.newEntry(discardValue));
    }

    private <T> Entry<T> registerEntry(
            long deadlineNanos,
            UUID id,
            Kind kind,
            CompletableFuture<?> completion,
            Consumer<? super T> discardValue) {
        return registerEntry(deadlineNanos, id, kind, new Entry<>(id, completion, discardValue));
    }

    private <T> Entry<T> registerEntry(long deadlineNanos, UUID id, Kind kind, Entry<T> entry) {
        if (closed) {
            throw new IllegalStateException("operation registry is closed");
        }
        if ((id.getMostSignificantBits() == 0 && id.getLeastSignificantBits() == 0)
                || pending.containsKey(id)) {
            throw new IllegalArgumentException("operation identity is zero or already pending");
        }
        long targetTick = 0;
        if (kind == Kind.REQUEST) {
            if (maintenance == null) {
                Thread worker = maintenanceFactory.newThread(this::maintainDeadlines);
                worker.start();
                maintenance = worker;
            }
            long now = nanoTime.getAsLong();
            long elapsed = now - deadlineOrigin;
            if (nextOccupiedTick() < 0)
                deadlineTick = Math.max(deadlineTick, elapsed / DEADLINE_TICK_NANOS);
            long remaining = Math.max(0L, deadlineNanos - now);
            targetTick =
                    elapsed / DEADLINE_TICK_NANOS
                            + remaining / DEADLINE_TICK_NANOS
                            + (elapsed % DEADLINE_TICK_NANOS
                                            + remaining % DEADLINE_TICK_NANOS
                                            + DEADLINE_TICK_NANOS
                                            - 1)
                                    / DEADLINE_TICK_NANOS;
        }
        // Each registration keeps its identity while a stale deadline still references it.
        entry.deadlineNanos = deadlineNanos;
        completions.register(entry);
        pending.put(id, entry);
        if (kind == Kind.REQUEST) {
            indexDeadline(entry, targetTick);
            reserveMaintenanceVisit(entry);
        }
        return entry;
    }

    /** Prepares the final receiver; owner registration accepts it before physical submission. */
    public static <T> Operation<T> prepareOperation(UUID id) {
        return new Operation<>(true, Objects.requireNonNull(id, "id"));
    }

    /** Preserves the caller's failure boundary on a request whose values are already decoded. */
    public static <T> Operation<T> prepareOperation(
            UUID id, Function<Throwable, Throwable> failureMapper) {
        Operation<T> operation = prepareOperation(id);
        operation.failureMapper = Objects.requireNonNull(failureMapper, "failureMapper");
        return operation;
    }

    private static <T> Operation<T> prepareOperation(
            UUID id, BiConsumer<CompletableFuture<T>, Throwable> observer) {
        return new Operation<>(true, Objects.requireNonNull(id, "id"), observer);
    }

    /** Selects the request receiver used by both direct and asynchronous owner registration. */
    public static <T> Operation<T> prepareRequestOperation(UUID id) {
        return prepareRequestOperation(id, null);
    }

    private static <T> Operation<T> prepareRequestOperation(
            UUID id, BiConsumer<CompletableFuture<T>, Throwable> observer) {
        return REQUEST_DEADLINE_DIAGNOSTICS
                ? new ObservedOperation<>(Objects.requireNonNull(id, "id"), observer)
                : prepareOperation(id, observer);
    }

    /** Prepares the public receiver and its value conversion before transport submission. */
    public static <V, R> Operation<R> prepareOperation(
            UUID id,
            Function<V, R> receiver,
            Consumer<? super R> discardResult,
            Function<Throwable, Throwable> failureMapper,
            BiConsumer<CompletableFuture<R>, Throwable> observer) {
        return prepareReceiver(
                prepareOperation(id, observer), receiver, discardResult, failureMapper);
    }

    public static <V, R> Operation<R> prepareRequestOperation(
            UUID id,
            Function<V, R> receiver,
            Consumer<? super R> discardResult,
            Function<Throwable, Throwable> failureMapper,
            BiConsumer<CompletableFuture<R>, Throwable> observer) {
        return prepareReceiver(
                prepareRequestOperation(id, observer), receiver, discardResult, failureMapper);
    }

    @SuppressWarnings("unchecked")
    private static <V, R> Operation<R> prepareReceiver(
            Operation<R> result,
            Function<V, R> receiver,
            Consumer<? super R> discardResult,
            Function<Throwable, Throwable> failureMapper) {
        Objects.requireNonNull(receiver, "receiver");
        result.flow = ZLinkFlowContext.current();
        result.receiver = (Function<Object, R>) receiver;
        result.discardResult = discardResult;
        result.failureMapper = Objects.requireNonNull(failureMapper, "failureMapper");
        return result;
    }

    private static long timeoutNanos(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        try {
            return timeout.toNanos();
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
    }

    /** Internal STREAM handoff must enqueue the frame before the next inbound record. */
    public static final class OrderedSessionRequest<T> extends Operation<T> {
        private final long generation;
        private final long sequence;

        public OrderedSessionRequest(UUID id, long generation, long sequence) {
            super(true, id);
            this.generation = generation;
            this.sequence = sequence;
        }

        public boolean matches(ServiceWireV1.BoundSessionReply result) {
            return generation == result.getSourceBindingGeneration()
                    && sequence == result.getSourceSessionSequence();
        }

        public void acceptCore(T result, Throwable failure, BiConsumer<T, Throwable> terminal) {
            // A receipt releases only the Core exchange, retaining the existing deadline.
            if (result != null || failure != null) terminal.accept(result, failure);
        }
    }

    private void deliverResult(Entry<?> entry) {
        if (entry.completion instanceof OrderedSessionRequest<?>) entry.run();
        else completions.post(entry);
    }

    public static class Operation<T> extends ZLinkCompletionBridge.CancellationFuture<T>
            implements ZLinkServiceCompletionDispatcher.SelfDispatchedCompletion {
        private enum SubmissionState {
            NOT_STARTED,
            IN_FLIGHT,
            ACCEPTED,
            REJECTED
        }

        private static final Object UNREGISTERED = new Object();
        private static final Object REGISTERING = new Object();
        private static final Object ENDED = new Object();
        private static final VarHandle OWNER;
        private static final VarHandle SENT;

        static {
            try {
                OWNER =
                        MethodHandles.lookup()
                                .findVarHandle(Operation.class, "owner", Object.class);
                SENT = MethodHandles.lookup().findVarHandle(Operation.class, "sent", Object.class);
            } catch (ReflectiveOperationException failure) {
                throw new ExceptionInInitializerError(failure);
            }
        }

        private volatile Object owner;

        /** Null, the count this request is in, or {@code ENDED} after its terminal. */
        private volatile Object sent;

        /** The operation the application holds, when this request is only one step of it. */
        private Operation<?> application;

        private volatile boolean ended;

        private final UUID id;
        private final AtomicReference<SubmissionState> submissionState =
                new AtomicReference<>(SubmissionState.NOT_STARTED);

        private ZLinkFlowContext.State flow;
        private Function<Object, T> receiver;
        private Consumer<? super T> discardResult;
        private Function<Throwable, Throwable> failureMapper;

        protected Operation(boolean cancellable, UUID id) {
            this(cancellable, id, null);
        }

        private Operation(
                boolean cancellable,
                UUID id,
                BiConsumer<CompletableFuture<T>, Throwable> observer) {
            super(observer);
            this.owner = cancellable ? UNREGISTERED : null;
            this.id = id;
        }

        @Override
        protected void beforeCompletion(Throwable failure) {
            if (failure != null) {
                submissionState.compareAndSet(
                        SubmissionState.NOT_STARTED, SubmissionState.REJECTED);
            }
            observeTerminal(failure);
            if (failure == null) markSubmissionAccepted();
            if (SENT.getAndSet(this, ENDED) instanceof ZLinkSentRequests requests) requests.end();
        }

        /**
         * Makes this request a step of {@code application}: Shutdown waits for the result the
         * application receives, not for the reply that leads to it. Called before submission.
         */
        public void sentFor(Operation<?> application) {
            this.application = Objects.requireNonNull(application, "application");
        }

        /** Counts this request as sent until its terminal, which may have come first. */
        public void beginSent(ZLinkSentRequests requests) {
            if (application != null) {
                application.beginSent(requests);
                return;
            }
            requests.begin();
            if (!SENT.compareAndSet(this, null, requests)) requests.end();
        }

        /** Takes back {@link #beginSent}: the request still waits to be sent. */
        public void retractSent(ZLinkSentRequests requests) {
            if (application != null) {
                application.retractSent(requests);
                return;
            }
            if (SENT.compareAndSet(this, requests, null)) requests.end();
        }

        /** Takes back any active {@link #beginSent}: the request still waits to be sent. */
        public void retractSent() {
            if (application != null) {
                application.retractSent();
                return;
            }
            var current = sent;
            if (current instanceof ZLinkSentRequests requests
                    && SENT.compareAndSet(this, requests, null)) {
                requests.end();
            }
        }

        /**
         * Claims a terminal only while this operation has not crossed the send admission boundary.
         * A concurrent {@link #beginSent(ZLinkSentRequests)} either wins first and preserves the
         * reply wait, or observes {@code ENDED} and retracts its temporary sent count.
         */
        public boolean failBeforeSent(Throwable failure) {
            Objects.requireNonNull(failure, "failure");
            return SENT.compareAndSet(this, null, ENDED) && completeExceptionally(failure);
        }

        <V> Entry<V> newEntry(Consumer<? super V> discardValue) {
            return new Entry<>(id, this, discardValue);
        }

        public ZLinkServiceRequestProgress requestProgress() {
            return ZLinkServiceRequestProgress.NONE;
        }

        /** The registry that admitted this request, or null once it has ended. */
        public ZLinkServiceOperationRegistry registeredOwner() {
            return owner instanceof ZLinkServiceOperationRegistry registry ? registry : null;
        }

        public UUID id() {
            return id;
        }

        public boolean tryMarkSubmissionStarted() {
            return submissionState.compareAndSet(
                    SubmissionState.NOT_STARTED, SubmissionState.IN_FLIGHT);
        }

        public void markSubmissionAccepted() {
            submissionState.set(SubmissionState.ACCEPTED);
        }

        public void markSubmissionRejected() {
            submissionState.compareAndSet(SubmissionState.IN_FLIGHT, SubmissionState.REJECTED);
        }

        public boolean wasDefinitelyNotSubmitted() {
            SubmissionState current = submissionState.get();
            return current == SubmissionState.NOT_STARTED || current == SubmissionState.REJECTED;
        }

        public CompletableFuture<T> completion() {
            return this;
        }

        void markEnded() {
            ended = true;
        }

        /** Whether a terminal decision was recorded, even before completion dispatch finishes. */
        public boolean isEnded() {
            return ended || isDone();
        }

        void clearCancellation() {
            owner = null;
            flow = null;
            receiver = null;
            discardResult = null;
            failureMapper = null;
        }

        /** Rejects submission without retaining a receiver that physical work cannot reach. */
        public boolean rejectSubmission(Throwable failure) {
            Objects.requireNonNull(failure, "failure");
            boolean unsubmitted = OWNER.compareAndSet(this, UNREGISTERED, null);
            try {
                return completeExceptionally(failure);
            } finally {
                if (unsubmitted) clearCancellation();
            }
        }

        private <V> void receiveValue(V value, Consumer<? super V> discardValue) {
            T decoded;
            Consumer<? super T> discard = discardResult;
            try {
                try {
                    decoded = receiver.apply(value);
                } finally {
                    if (value != null && discardValue != null) discardValue.accept(value);
                }
            } catch (RuntimeException | Error failure) {
                completeExceptionally(failure);
                return;
            }
            if (!complete(decoded) && discard != null) discard.accept(decoded);
        }

        private void receiveFailure(Throwable failure) {
            completeExceptionally(failureMapper == null ? failure : failureMapper.apply(failure));
        }

        boolean beginRegistration() {
            return OWNER.compareAndSet(this, UNREGISTERED, REGISTERING);
        }

        boolean finishRegistration(ZLinkServiceOperationRegistry registry) {
            if (owner == registry) return true;
            return OWNER.compareAndSet(this, REGISTERING, registry) || owner == registry;
        }

        boolean rejectRegistration(ZLinkServiceOperationRegistry registry) {
            while (true) {
                Object current = owner;
                if (current == registry) return true;
                if (current != UNREGISTERED && current != REGISTERING) return false;
                if (OWNER.compareAndSet(this, current, registry)) return true;
            }
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            while (true) {
                Object current = owner;
                if (current instanceof ZLinkServiceOperationRegistry registry)
                    return registry.cancel(id, this);
                if (current != UNREGISTERED && current != REGISTERING) return false;
                if (OWNER.compareAndSet(this, current, null)) {
                    boolean cancelled = super.cancel(false);
                    clearCancellation();
                    return cancelled;
                }
            }
        }

        void completeCancellation() {
            super.cancel(false);
        }
    }

    private static final class ObservedOperation<T> extends Operation<T> {
        private final ZLinkServiceRequestProgress.Recording progress =
                new ZLinkServiceRequestProgress.Recording();

        private ObservedOperation(UUID id, BiConsumer<CompletableFuture<T>, Throwable> observer) {
            super(true, id, observer);
        }

        @Override
        <V> Entry<V> newEntry(Consumer<? super V> discardValue) {
            return new ObservedEntry<>(id(), this, discardValue, progress);
        }

        @Override
        public ZLinkServiceRequestProgress requestProgress() {
            return progress;
        }
    }

    private enum Kind {
        REQUEST,
        SEND
    }

    static class Entry<T> extends ZLinkServiceCompletionDispatcher.WorkItem {
        private static final int NONE = 0;
        private static final int VALUE = 1;
        private static final int FAILURE = 2;
        private static final int CANCELLATION = 3;
        private static final int RELOCATION_REPLY = 4;

        private CompletableFuture<?> completion;
        private Consumer<? super T> discardValue;
        private final UUID id;
        private long relocationReplyRoute;
        private volatile Function<ZLinkServiceRelocationWireCodec.StoredReply, T>
                relocationReplyDecoder;
        private volatile ZLinkServiceOperationRegistry relocationRequester;
        private long deadlineTick;
        private long deadlineNanos;
        private int deadlineSlot;
        private Entry<?> deadlinePrevious;
        private Entry<?> deadlineNext;
        private int terminalKind = NONE;
        private Object terminalValue;
        Throwable terminalFailure;

        Entry(UUID id, CompletableFuture<?> completion, Consumer<? super T> discardValue) {
            this.discardValue = discardValue;
            this.id = id;
            this.completion = completion;
        }

        void clearCancellation() {
            if (completion instanceof Operation<?> operation) operation.clearCancellation();
        }

        @Override
        void released() {
            completion = null;
            discardValue = null;
            relocationReplyDecoder = null;
            relocationRequester = null;
        }

        void completeWithValue(Object value) {
            terminalKind = VALUE;
            terminalValue = value;
        }

        void completeWithRelocationReply(ZLinkServiceRelocationWireCodec.StoredReply reply) {
            terminalKind = RELOCATION_REPLY;
            terminalValue = reply;
        }

        void completeWithFailure(Throwable failure) {
            completeWithoutValue(FAILURE, failure);
        }

        void completeExpired(
                Supplier<? extends Throwable> timeoutFailure,
                long deadlineOrigin,
                long ownerVisitNanos) {
            completeWithoutValue(
                    FAILURE, Objects.requireNonNull(timeoutFailure.get(), "timeout failure"));
        }

        void completeWithCancellation() {
            completeWithoutValue(CANCELLATION, null);
        }

        private void completeWithoutValue(int kind, Throwable failure) {
            if (completion instanceof Operation<?> operation) {
                operation.markEnded();
                operation.cancelForwardedWaiter();
            }
            terminalKind = kind;
            terminalFailure = failure;
        }

        @SuppressWarnings("unchecked")
        @Override
        void dispatch() {
            ZLinkFlowContext.State flow =
                    completion instanceof Operation<?> operation
                            ? operation.flow
                            : ZLinkFlowContext.current();
            try (var scope =
                    flow == null && ZLinkFlowContext.current() == null
                            ? null
                            : ZLinkFlowContext.enter(flow)) {
                switch (terminalKind) {
                    case VALUE, RELOCATION_REPLY -> {
                        T value;
                        try {
                            value =
                                    terminalKind == VALUE
                                            ? (T) terminalValue
                                            : relocationReplyDecoder.apply(
                                                    (ZLinkServiceRelocationWireCodec.StoredReply)
                                                            terminalValue);
                        } catch (RuntimeException | Error failure) {
                            ((Operation<?>) completion).receiveFailure(failure);
                            return;
                        }
                        if (completion instanceof Operation<?> operation
                                && operation.receiver != null) {
                            operation.receiveValue(value, discardValue);
                        } else if (!((CompletableFuture<T>) completion).complete(value)
                                && value != null
                                && discardValue != null) {
                            discardValue.accept(value);
                        }
                    }
                    case FAILURE -> {
                        if (completion instanceof Operation<?> operation)
                            operation.receiveFailure(terminalFailure);
                        else completion.completeExceptionally(terminalFailure);
                    }
                    case CANCELLATION -> {
                        if (completion instanceof Operation<?> operation)
                            operation.completeCancellation();
                        else completion.cancel(false);
                    }
                    default ->
                            throw new IllegalStateException(
                                    "completion work item has no terminal outcome");
                }
            } finally {
                clearCancellation();
                terminalValue = null;
                terminalFailure = null;
            }
        }

        void dispatchNext(Entry<?> value) {
            setDispatchNext(value);
        }
    }

    private static final class ObservedEntry<T> extends Entry<T> {
        private final ZLinkServiceRequestProgress.Recording progress;
        private long expired;
        private long scheduledDeadlineNanos;
        private long ownerVisitNanos;

        private ObservedEntry(
                UUID id,
                Operation<?> operation,
                Consumer<? super T> discardValue,
                ZLinkServiceRequestProgress.Recording progress) {
            super(id, operation, discardValue);
            this.progress = progress;
        }

        @Override
        void completeWithFailure(Throwable failure) {
            if (isDeadlineFailure(failure)) expired = progress.elapsed();
            super.completeWithFailure(failure);
        }

        @Override
        void completeExpired(
                Supplier<? extends Throwable> timeoutFailure,
                long deadlineOrigin,
                long ownerVisitNanos) {
            long terminal = progress.elapsed();
            Throwable failure = Objects.requireNonNull(timeoutFailure.get(), "timeout failure");
            if (isDeadlineFailure(failure)) {
                expired = terminal;
                scheduledDeadlineNanos = deadlineOrigin + super.deadlineTick * DEADLINE_TICK_NANOS;
                this.ownerVisitNanos = ownerVisitNanos;
            }
            super.completeWithFailure(failure);
        }

        private static boolean isDeadlineFailure(Throwable failure) {
            return failure instanceof TimeoutException
                    || failure instanceof ZLinkFrameworkException typed
                            && typed.kind() == ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED;
        }

        @Override
        void dispatch() {
            try {
                if (expired != 0) {
                    progress.report(
                            expired, scheduledDeadlineNanos, ownerVisitNanos, System.nanoTime());
                }
            } finally {
                super.dispatch();
            }
        }
    }
}
