package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.messaging.Received;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.drain.ZLinkMeshDrainCoordinator;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.lang.ref.WeakReference;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

/** Process-shared application drains for gate-free owners using the same execution resource. */
final class ZLinkApplicationExecutionScheduler {
    // Weak associations do not retain an executor after its hosts and accepted records are gone.
    // Package-private members are read by ZLinkApplicationExecutionSchedulerTest (same package).
    static final Map<Executor, WeakReference<ZLinkApplicationExecutionScheduler>> SHARED =
            new WeakHashMap<>();

    static ZLinkApplicationExecutionScheduler shared(Executor executor, int workers) {
        synchronized (SHARED) {
            var reference = SHARED.get(executor);
            var scheduler = reference == null ? null : reference.get();
            if (scheduler == null) {
                scheduler = new ZLinkApplicationExecutionScheduler(executor, workers);
                SHARED.put(executor, new WeakReference<>(scheduler));
            }
            return scheduler;
        }
    }

    private final Executor executor;
    Executor executor() {
        return executor;
    }

    final ArrayDeque<Owner> ready = new ArrayDeque<>();
    final ArrayDeque<Slot> idle = new ArrayDeque<>();

    ZLinkApplicationExecutionScheduler(Executor executor, int workers) {
        if (workers < 1) throw new IllegalArgumentException("workers must be positive");
        this.executor = java.util.Objects.requireNonNull(executor);
        for (int i = 0; i < workers; i++) idle.addLast(new Slot());
    }

    Owner register() {
        return new Owner();
    }

    final class Owner {
        private final ArrayDeque<ScheduledRecord> pending = new ArrayDeque<>();
        private boolean closingAdmissionSealed;

        CompletionStage<Void> enqueue(
                Supplier<CompletionStage<Void>> operation, CompletableFuture<Void> admission) {
            var record = offer(operation, admission);
            if (record != null) return record.result;
            var failure = new RejectedExecutionException("application owner admission is sealed");
            if (admission != null) admission.completeExceptionally(failure);
            return CompletableFuture.failedFuture(failure);
        }

        CompletionStage<Void> tryEnqueue(Supplier<CompletionStage<Void>> operation) {
            var record = offer(operation, null);
            return record == null ? null : record.result;
        }

        boolean offerClientServer(ChannelRecord record) {
            List<Slot> wake;
            synchronized (ZLinkApplicationExecutionScheduler.this) {
                if (closingAdmissionSealed) return false;
                if (pending.isEmpty()) ready.addLast(this);
                pending.addLast(record);
                wake = reserveLocked();
            }
            ZLinkApplicationJobQueue.Permit permit = record.currentPermit();
            if (permit != null) permit.queued();
            submit(wake);
            return true;
        }

        private Record offer(
                Supplier<CompletionStage<Void>> operation, CompletableFuture<Void> admission) {
            Record record;
            List<Slot> wake;
            synchronized (ZLinkApplicationExecutionScheduler.this) {
                if (closingAdmissionSealed) return null;
                record = new Record(operation, executor);
                if (pending.isEmpty()) ready.addLast(this);
                pending.addLast(record);
                wake = reserveLocked();
            }
            if (record.ownership != null) record.ownership.settleAdmission();
            if (admission != null) admission.complete(null);
            submit(wake);
            return record;
        }

        void sealClosingAdmission() {
            synchronized (ZLinkApplicationExecutionScheduler.this) {
                closingAdmissionSealed = true;
            }
        }
    }

    // The head moves to exactly one slot. Other workers may claim the next head immediately.
    ScheduledRecord takeLocked() {
        if (ready.isEmpty()) return null;
        Owner owner = ready.removeFirst();
        ScheduledRecord record = owner.pending.removeFirst();
        if (!owner.pending.isEmpty()) ready.addLast(owner);
        return record;
    }

    private List<Slot> reserveLocked() {
        if (ready.isEmpty() || idle.isEmpty()) return List.of();
        var wake = new ArrayList<Slot>();
        do {
            Slot slot = idle.removeFirst();
            slot.record = takeLocked();
            wake.add(slot);
        } while (!ready.isEmpty() && !idle.isEmpty());
        return wake;
    }

    private void submit(List<Slot> wake) {
        for (Slot slot : wake) slot.submit();
    }

    private final class Slot implements Runnable {
        private ScheduledRecord record;
        private final java.util.function.Consumer<RuntimeException> rejection = this::reject;

        void submit() {
            ZLinkExecutionSubmission.submit(executor, this, rejection);
        }

        @Override
        public void run() {
            long started = System.nanoTime();
            do {
                record.run();
                synchronized (ZLinkApplicationExecutionScheduler.this) {
                    record = takeLocked();
                    if (record == null) {
                        idle.addLast(this);
                        return;
                    }
                }
            } while (System.nanoTime() - started
                    < ZLinkSerialExecutionQueue.DEFAULT_OWNER_TIME_BUDGET.toNanos());
            submit();
        }

        // A rejected submission fails only the record it carried; the next record gets its own
        // submission attempt, as the serial queue's rejectDrain does, so a transient rejection
        // does not fail every waiting record. A synchronous rejection continues this loop
        // instead of recursing.
        private void reject(RuntimeException failure) {
            while (true) {
                record.finish(failure);
                synchronized (ZLinkApplicationExecutionScheduler.this) {
                    record = takeLocked();
                    if (record == null) {
                        idle.addLast(this);
                        return;
                    }
                }
                var attempt = new AtomicReference<Object>();
                ZLinkExecutionSubmission.submit(
                        executor,
                        this,
                        rejected -> {
                            if (!attempt.compareAndSet(null, rejected)) reject(rejected);
                        });
                if (attempt.compareAndSet(null, this)) return;
                failure = (RuntimeException) attempt.get();
            }
        }
    }

    private static final java.util.logging.Logger CALLBACK_LOG =
            java.util.logging.Logger.getLogger(ZLinkSerialExecutionQueue.class.getName());

    interface ScheduledRecord {
        void run();

        void finish(Throwable failure);
    }

    /** Direct ClientServer record owning Received, Permit, and drain claim without wrapping. */
    static final class ChannelRecord
            implements ScheduledRecord,
                    ZLinkSuspendInvocationContext.ApplicationTurn,
                    ZLinkApplicationJobContext.DirectPermit {
        private static final VarHandle RECEIVED;
        private static final VarHandle PERMIT;
        private static final VarHandle CLAIM;

        static {
            try {
                MethodHandles.Lookup lookup = MethodHandles.lookup();
                RECEIVED = lookup.findVarHandle(ChannelRecord.class, "received", Received.class);
                PERMIT =
                        lookup.findVarHandle(
                                ChannelRecord.class,
                                "permit",
                                ZLinkApplicationJobQueue.Permit.class);
                CLAIM =
                        lookup.findVarHandle(
                                ChannelRecord.class,
                                "claim",
                                ZLinkMeshDrainCoordinator.Claim.class);
            } catch (ReflectiveOperationException failure) {
                throw new ExceptionInInitializerError(failure);
            }
        }

        private final Function<ChannelRecord, CompletionStage<Void>> operation;
        private final Executor executor;
        private volatile Received received;
        private volatile ZLinkApplicationJobQueue.Permit permit;
        private volatile ZLinkMeshDrainCoordinator.Claim claim;
        private ZLinkFlowContext.State flow;

        ChannelRecord(
                Received received,
                ZLinkApplicationJobQueue.Permit permit,
                ZLinkMeshDrainCoordinator.Claim claim,
                Executor executor,
                Function<ChannelRecord, CompletionStage<Void>> operation) {
            this.received = received;
            this.permit = permit;
            this.claim = claim;
            this.executor = executor;
            this.operation = operation;
        }

        Received received() {
            return received;
        }

        void installFlow(ZLinkFlowContext.State flow) {
            this.flow = flow;
        }

        @Override
        public ZLinkApplicationJobQueue.Permit currentPermit() {
            return permit;
        }

        @Override
        public void releasePermit() {
            ZLinkApplicationJobQueue.Permit current =
                    (ZLinkApplicationJobQueue.Permit) PERMIT.getAndSet(this, null);
            if (current != null) {
                current.close();
            }
        }

        @Override
        public void run() {
            try (var context = ZLinkSuspendInvocationContext.enterSerialExecutionTurn(this);
                    var job = enterApplicationJob()) {
                CompletionStage<Void> completion = operation.apply(this);
                if (completion instanceof CompletableFuture<Void> completed
                        && completed.state() == java.util.concurrent.Future.State.SUCCESS) {
                    finish(null);
                } else {
                    completion.whenComplete((value, failure) -> finish(failure));
                }
            } catch (RuntimeException | Error failure) {
                finish(failure);
            }
        }

        @Override
        public void finish(Throwable failure) {
            try {
                releasePermit();
            } finally {
                try {
                    Received current = (Received) RECEIVED.getAndSet(this, null);
                    if (current != null) {
                        current.close();
                    }
                } finally {
                    ZLinkMeshDrainCoordinator.Claim currentClaim =
                            (ZLinkMeshDrainCoordinator.Claim) CLAIM.getAndSet(this, null);
                    if (currentClaim != null) {
                        currentClaim.close();
                    }
                }
            }
        }

        @Override
        public ZLinkApplicationJobContext.Scope enterApplicationJob() {
            return ZLinkApplicationJobContext.enterDirectPermit(this);
        }

        @Override
        public <T> T call(Supplier<T> operation) {
            ZLinkFlowContext.State currentFlow = flow;
            try (var context = ZLinkSuspendInvocationContext.enterSerialExecutionTurn(this);
                    ZLinkFlowContext.Scope ignored =
                            currentFlow == null ? () -> {} : ZLinkFlowContext.enter(currentFlow);
                    var job = enterApplicationJob()) {
                return operation.get();
            }
        }

        @Override
        public void execute(Runnable command) {
            java.util.Objects.requireNonNull(command, "command");
            ZLinkExecutionSubmission.submit(
                    executor,
                    () -> {
                        try {
                            call(
                                    () -> {
                                        command.run();
                                        return null;
                                    });
                        } catch (RuntimeException | Error failure) {
                            CALLBACK_LOG.log(
                                    java.util.logging.Level.SEVERE,
                                    "Framework callback completion failed",
                                    failure);
                        }
                    },
                    rejected ->
                            CALLBACK_LOG.log(
                                    java.util.logging.Level.SEVERE,
                                    "Framework callback completion failed",
                                    rejected));
        }

        @Override
        public <T> CompletionStage<T> manage(CompletionStage<T> stage) {
            if (stage.toCompletableFuture().isDone()) return stage;
            var managed = new CompletableFuture<T>();
            systems.zlink.framework.runtime.internal.ZLinkCompletionBridge.forwardCancellation(
                    managed, stage);
            stage.whenComplete(
                    (value, failure) ->
                            ZLinkExecutionSubmission.submit(
                                    executor,
                                    () -> {
                                        try {
                                            call(
                                                    () -> {
                                                        if (failure == null)
                                                            managed.complete(value);
                                                        else managed.completeExceptionally(failure);
                                                        return null;
                                                    });
                                        } catch (RuntimeException | Error resumeFailure) {
                                            managed.completeExceptionally(resumeFailure);
                                        }
                                    },
                                    managed::completeExceptionally));
            return managed;
        }
    }

    static final class Record
            implements ScheduledRecord, ZLinkSuspendInvocationContext.ApplicationTurn {
        final Supplier<CompletionStage<Void>> operation;
        private final CompletableFuture<Void> result = new CompletableFuture<>();
        private final ZLinkApplicationJobContext.QueuedOwnership ownership =
                ZLinkApplicationJobContext.transferQueuedOwnership();
        private final ZLinkFlowContext.State flow = ZLinkFlowContext.current();

        private final Executor executor;

        Record(Supplier<CompletionStage<Void>> operation, Executor executor) {
            this.operation = java.util.Objects.requireNonNull(operation);
            this.executor = executor;
        }

        @Override
        public void run() {
            try (var context = ZLinkSuspendInvocationContext.enterSerialExecutionTurn(this);
                    ZLinkFlowContext.Scope ignored =
                            flow == null ? () -> {} : ZLinkFlowContext.enter(flow);
                    var job = enterApplicationJob()) {
                if (ownership != null) ownership.requireRunnable();
                CompletionStage<Void> completion = operation.get();
                if (completion instanceof CompletableFuture<Void> completed
                        && completed.state() == java.util.concurrent.Future.State.SUCCESS) {
                    finish(null);
                } else {
                    completion.whenComplete((value, failure) -> finish(failure));
                }
            } catch (RuntimeException | Error failure) {
                finish(failure);
            }
        }

        @Override
        public void finish(Throwable failure) {
            if (ownership != null) ownership.close();
            if (failure == null) result.complete(null);
            else result.completeExceptionally(failure);
        }

        @Override
        public ZLinkApplicationJobContext.Scope enterApplicationJob() {
            return ZLinkApplicationJobContext.enterQueued(ownership);
        }

        @Override
        public <T> T call(Supplier<T> operation) {
            try (var context = ZLinkSuspendInvocationContext.enterSerialExecutionTurn(this);
                    ZLinkFlowContext.Scope ignored =
                            flow == null ? () -> {} : ZLinkFlowContext.enter(flow);
                    var job = enterApplicationJob()) {
                return operation.get();
            }
        }

        // Continuations leave the completing thread (Core, service or another owner's worker)
        // and resume on the handler executor in this record's context, as the serial lane's
        // submitWorker resume did.
        @Override
        public void execute(Runnable command) {
            java.util.Objects.requireNonNull(command, "command");
            ZLinkExecutionSubmission.submit(
                    executor,
                    () -> {
                        try {
                            call(
                                    () -> {
                                        command.run();
                                        return null;
                                    });
                        } catch (RuntimeException | Error failure) {
                            CALLBACK_LOG.log(
                                    java.util.logging.Level.SEVERE,
                                    "Framework callback completion failed",
                                    failure);
                        }
                    },
                    rejected ->
                            CALLBACK_LOG.log(
                                    java.util.logging.Level.SEVERE,
                                    "Framework callback completion failed",
                                    rejected));
        }

        @Override
        public <T> CompletionStage<T> manage(CompletionStage<T> stage) {
            if (stage.toCompletableFuture().isDone()) return stage;
            var managed = new CompletableFuture<T>();
            systems.zlink.framework.runtime.internal.ZLinkCompletionBridge.forwardCancellation(
                    managed, stage);
            stage.whenComplete(
                    (value, failure) ->
                            ZLinkExecutionSubmission.submit(
                                    executor,
                                    () -> {
                                        try {
                                            call(
                                                    () -> {
                                                        if (failure == null)
                                                            managed.complete(value);
                                                        else managed.completeExceptionally(failure);
                                                        return null;
                                                    });
                                        } catch (RuntimeException | Error resumeFailure) {
                                            managed.completeExceptionally(resumeFailure);
                                        }
                                    },
                                    managed::completeExceptionally));
            return managed;
        }
    }
}
