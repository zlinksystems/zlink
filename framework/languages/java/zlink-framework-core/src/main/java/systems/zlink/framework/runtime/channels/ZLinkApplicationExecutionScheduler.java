package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.messaging.Received;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.drain.ZLinkMeshDrainCoordinator;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.lang.ref.WeakReference;
import java.util.ArrayDeque;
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
        private final RunningCalls running = new RunningCalls();

        void expire() {
            RunningCalls.Call[] active;
            synchronized (ZLinkApplicationExecutionScheduler.this) {
                running.expired = true;
                active = running.slots.toArray(RunningCalls.Call[]::new);
            }
            sealClosingAdmission();
            for (var call : active) call.cancelCoroutine();
        }

        void collectRunning(java.util.List<String> items, String name) {
            synchronized (ZLinkApplicationExecutionScheduler.this) {
                running.collect(items, name);
            }
        }

        private final ArrayDeque<ScheduledRecord> pending = new ArrayDeque<>();
        private boolean closingAdmissionSealed;

        CompletionStage<Void> enqueue(
                Supplier<CompletionStage<Void>> operation, CompletableFuture<Void> admission) {
            return enqueue(operation, admission, null);
        }

        CompletionStage<Void> enqueue(
                Supplier<CompletionStage<Void>> operation,
                CompletableFuture<Void> admission,
                String packetName) {
            var record = offer(operation, admission, packetName);
            if (record != null) return record.result;
            var failure = new RejectedExecutionException("application owner admission is sealed");
            if (admission != null) admission.completeExceptionally(failure);
            return CompletableFuture.failedFuture(failure);
        }

        CompletionStage<Void> tryEnqueue(Supplier<CompletionStage<Void>> operation) {
            return tryEnqueue(operation, null);
        }

        CompletionStage<Void> tryEnqueue(
                Supplier<CompletionStage<Void>> operation, String packetName) {
            var record = offer(operation, null, packetName);
            return record == null ? null : record.result;
        }

        boolean offerClientServer(ChannelRecord record) {
            Slot wake;
            synchronized (ZLinkApplicationExecutionScheduler.this) {
                if (closingAdmissionSealed) return false;
                if (pending.isEmpty()) ready.addLast(this);
                pending.addLast(record);
                wake = reserveOneLocked();
            }
            ZLinkApplicationJobQueue.Permit permit = record.currentPermit();
            if (permit != null) permit.queued();
            if (wake != null) wake.submit();
            return true;
        }

        int offerClientServerBatch(java.util.List<ChannelRecord> records) {
            int count = records.size();
            if (count == 0) return 0;
            Slot wakeHead = null;
            Slot wakeTail = null;
            synchronized (ZLinkApplicationExecutionScheduler.this) {
                if (closingAdmissionSealed) return 0;
                if (pending.isEmpty()) ready.addLast(this);
                for (int i = 0; i < count; i++) {
                    pending.addLast(records.get(i));
                }
                int toWake = Math.min(count, idle.size());
                for (int i = 0; i < toWake; i++) {
                    Slot slot = reserveOneLocked();
                    if (slot == null) break;
                    slot.nextWake = null;
                    if (wakeHead == null) {
                        wakeHead = slot;
                    } else {
                        wakeTail.nextWake = slot;
                    }
                    wakeTail = slot;
                }
            }
            // Account permits and evaluate pressure transitions outside the scheduler monitor so
            // binding receive-flow calls never run while holding the scheduler lock (spec 04 §6).
            for (int i = 0; i < count; i++) {
                ZLinkApplicationJobQueue.Permit permit = records.get(i).currentPermit();
                if (permit != null) permit.queued();
            }
            for (Slot slot = wakeHead; slot != null; ) {
                Slot next = slot.nextWake;
                slot.nextWake = null;
                slot.submit();
                slot = next;
            }
            return count;
        }

        private Record offer(
                Supplier<CompletionStage<Void>> operation,
                CompletableFuture<Void> admission,
                String packetName) {
            Record record;
            Slot wake;
            synchronized (ZLinkApplicationExecutionScheduler.this) {
                if (closingAdmissionSealed) return null;
                record = new Record(operation, executor);
                record.result.packetName = packetName;
                if (pending.isEmpty()) ready.addLast(this);
                pending.addLast(record);
                wake = reserveOneLocked();
            }
            if (record.ownership != null) record.ownership.settleAdmission();
            if (admission != null) admission.complete(null);
            if (wake != null) wake.submit();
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
        owner.running.reserve(record);
        if (!owner.pending.isEmpty()) ready.addLast(owner);
        return record;
    }

    private Slot reserveOneLocked() {
        if (ready.isEmpty() || idle.isEmpty()) return null;
        Slot slot = idle.removeFirst();
        slot.record = takeLocked();
        return slot;
    }

    private final class Slot implements Runnable {
        private ScheduledRecord record;
        private Slot nextWake;
        private final java.util.function.Consumer<RuntimeException> rejection = this::reject;

        void submit() {
            ZLinkExecutionSubmission.submit(executor, this, rejection);
        }

        @Override
        public void run() {
            long started = System.nanoTime();
            long now = started;
            do {
                if (record.start(now)) record.run();
                else
                    record.finish(
                            new systems.zlink.framework.errors.ZLinkFrameworkException(
                                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind
                                            .SHUTTING_DOWN,
                                    "Host is shutting down"));
                synchronized (ZLinkApplicationExecutionScheduler.this) {
                    record = takeLocked();
                    if (record == null) {
                        idle.addLast(this);
                        return;
                    }
                }
            } while ((now = System.nanoTime()) - started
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

    // Reservation and observation run under the scheduler monitor. Completion can
    // happen on any thread. Only the current claim may release a reused slot.
    private static final class RunningCalls {
        private volatile boolean expired;

        private final class Call extends AtomicReference<ScheduledRecord> {
            boolean start(long now) {
                if (expired) return false;
                started = now;
                return true;
            }

            // Only coroutine handlers install a cancellation action. The hook lives on the
            // reusable slot, and is detached before the coroutine completes its stage.
            private Runnable cancellation;

            ZLinkSuspendInvocationContext.Scope onShutdown(ScheduledRecord owner, Runnable cancel) {
                synchronized (this) {
                    if (get() == owner && !expired) {
                        cancellation = cancel;
                        return () -> detach(cancel);
                    }
                }
                cancel.run();
                return () -> {};
            }

            private synchronized void detach(Runnable cancel) {
                if (cancellation == cancel) cancellation = null;
            }

            void cancelCoroutine() {
                Runnable cancel;
                synchronized (this) {
                    cancel = cancellation;
                    cancellation = null;
                }
                if (cancel != null) Thread.startVirtualThread(cancel);
            }

            final Executor executor;
            volatile long started;

            Call(Executor executor) {
                this.executor = executor;
            }
        }

        private final java.util.ArrayList<Call> slots = new java.util.ArrayList<>();
        private int cursor;

        void reserve(ScheduledRecord record) {
            for (int remaining = slots.size(); remaining > 0; --remaining) {
                if (cursor == slots.size()) cursor = 0;
                var slot = slots.get(cursor++);
                if (slot.get() == null) {
                    claim(slot, record);
                    return;
                }
            }
            var slot = new Call(record.executor());
            slots.add(slot);
            claim(slot, record);
        }

        private void claim(Call slot, ScheduledRecord record) {
            slot.started = 0;
            slot.setPlain(record);
            record.execution = slot;
        }

        void collect(java.util.List<String> items, String name) {
            for (var slot : slots) {
                long start = slot.started;
                var record = slot.get();
                if (start == 0 || record == null) continue;
                String packet =
                        record instanceof ChannelRecord channel
                                ? channel.packetName()
                                : ((Record) record).result.packetName;
                items.add(
                        "host handler "
                                + name
                                + (packet == null ? "" : " " + packet)
                                + " "
                                + java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(
                                        System.nanoTime() - start)
                                + "ms");
            }
        }
    }

    abstract static class ScheduledRecord {
        // Before admission the record holds its executor. A claimed slot carries
        // the same executor through any asynchronous continuations.
        private Object execution;

        ScheduledRecord(Executor executor) {
            execution = executor;
        }

        public final ZLinkSuspendInvocationContext.Scope onShutdown(
                Runnable cancel,
                java.util.function.Supplier<ZLinkSuspendInvocationContext.ShutdownSignal> signal) {
            return execution instanceof RunningCalls.Call call
                    ? call.onShutdown(this, cancel)
                    : () -> {};
        }

        final Executor executor() {
            return execution instanceof RunningCalls.Call call
                    ? call.executor
                    : (Executor) execution;
        }

        final boolean start(long now) {
            return !(execution instanceof RunningCalls.Call call) || call.start(now);
        }

        final void returned() {
            if (execution instanceof RunningCalls.Call call && call.compareAndSet(this, null))
                execution = call.executor;
        }

        abstract void run();

        abstract void finish(Throwable failure);
    }

    @FunctionalInterface
    interface FailureHandler {
        void onFailure(ChannelRecord record, Received received, Throwable failure);
    }

    /** Direct ClientServer record owning Received, Permit, and lock-free drain release. */
    static final class ChannelRecord extends ScheduledRecord
            implements ZLinkSuspendInvocationContext.ApplicationTurn,
                    ZLinkApplicationJobContext.DirectPermit,
                    ZLinkClientServerReplyQueue.Origin {
        private static final VarHandle RECEIVED;
        private static final VarHandle PERMIT;
        private static final VarHandle DRAINS;
        private static final VarHandle REPLY_ATTEMPTED;

        static {
            try {
                MethodHandles.Lookup lookup = MethodHandles.lookup();
                RECEIVED = lookup.findVarHandle(ChannelRecord.class, "received", Received.class);
                PERMIT =
                        lookup.findVarHandle(
                                ChannelRecord.class,
                                "permit",
                                ZLinkApplicationJobQueue.Permit.class);
                DRAINS =
                        lookup.findVarHandle(
                                ChannelRecord.class, "drains", ZLinkMeshDrainCoordinator.class);
                REPLY_ATTEMPTED =
                        lookup.findVarHandle(ChannelRecord.class, "replyAttempted", boolean.class);
            } catch (ReflectiveOperationException failure) {
                throw new ExceptionInInitializerError(failure);
            }
        }

        private final Function<ChannelRecord, CompletionStage<Void>> operation;
        private final FailureHandler onFailure;
        private final String drainMesh;
        private volatile Received received;
        private volatile ZLinkApplicationJobQueue.Permit permit;
        private volatile ZLinkMeshDrainCoordinator drains;
        private volatile boolean replyAttempted;
        private volatile String packetName;
        private volatile ZLinkChannelEnvelope.Header replyHeader;
        // Set by the receive owner before the record is offered.
        private ZLinkClientServerReplyQueue.Connection connection;
        private ZLinkClientServerReplyQueue.Arrival arrival;
        private ZLinkFlowContext.State flow;

        ChannelRecord(
                Received received,
                ZLinkApplicationJobQueue.Permit permit,
                ZLinkMeshDrainCoordinator drains,
                String drainMesh,
                Executor executor,
                Function<ChannelRecord, CompletionStage<Void>> operation,
                FailureHandler onFailure) {
            super(executor);
            this.received = received;
            this.permit = permit;
            this.drains = drains;
            this.drainMesh = drainMesh;
            this.operation = operation;
            this.onFailure = onFailure;
        }

        Received received() {
            return received;
        }

        void installFlow(ZLinkFlowContext.State flow) {
            this.flow = flow;
        }

        void installOrigin(
                ZLinkClientServerReplyQueue.Connection connection,
                ZLinkClientServerReplyQueue.Arrival arrival) {
            this.connection = connection;
            this.arrival = arrival;
        }

        @Override
        public ZLinkClientServerReplyQueue.Connection connection() {
            return connection;
        }

        @Override
        public ZLinkClientServerReplyQueue.Arrival arrival() {
            return arrival;
        }

        void installReplyMetadata(ZLinkChannelEnvelope.Header replyHeader, String packetName) {
            this.replyHeader = replyHeader;
            this.packetName = packetName;
        }

        ZLinkChannelEnvelope.Header replyHeader() {
            return replyHeader;
        }

        String packetName() {
            return packetName;
        }

        boolean tryBeginReply() {
            if (!REPLY_ATTEMPTED.compareAndSet(this, false, true)) {
                return false;
            }
            releasePermit();
            return true;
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
            try {
                Object previousTurn = ZLinkSuspendInvocationContext.swapSerialExecutionTurn(this);
                try {
                    Object previousJob = ZLinkApplicationJobContext.swapDirectPermit(this);
                    try {
                        CompletionStage<Void> completion = operation.apply(this);
                        if (completion instanceof CompletableFuture<Void> completed
                                && completed.state() == java.util.concurrent.Future.State.SUCCESS) {
                            finish(null);
                        } else {
                            completion.whenComplete((value, failure) -> finish(failure));
                        }
                    } finally {
                        ZLinkApplicationJobContext.restore(previousJob);
                    }
                } finally {
                    ZLinkSuspendInvocationContext.restoreSerialExecutionTurn(previousTurn);
                }
            } catch (RuntimeException | Error failure) {
                finish(failure);
            }
        }

        @Override
        public void finish(Throwable failure) {
            returned();
            try {
                releasePermit();
            } finally {
                Received current = (Received) RECEIVED.getAndSet(this, null);
                try {
                    if (failure != null && onFailure != null) {
                        onFailure.onFailure(this, current, failure);
                    }
                } finally {
                    try {
                        if (current != null) {
                            current.close();
                        }
                    } finally {
                        ZLinkMeshDrainCoordinator currentDrains =
                                (ZLinkMeshDrainCoordinator) DRAINS.getAndSet(this, null);
                        if (currentDrains != null) {
                            currentDrains.release(drainMesh);
                        }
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
                    executor(),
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
                                    executor(),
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

    static final class Record extends ScheduledRecord
            implements ZLinkSuspendInvocationContext.ApplicationTurn {
        final Supplier<CompletionStage<Void>> operation;

        private static final class DispatchResult extends CompletableFuture<Void> {
            String packetName;
        }

        private final DispatchResult result = new DispatchResult();
        private final ZLinkApplicationJobContext.QueuedOwnership ownership =
                ZLinkApplicationJobContext.transferQueuedOwnership();
        private final ZLinkFlowContext.State flow = ZLinkFlowContext.current();

        Record(Supplier<CompletionStage<Void>> operation, Executor executor) {
            super(executor);
            this.operation = java.util.Objects.requireNonNull(operation);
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
            returned();
            result.packetName = null;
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
                    executor(),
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
                                    executor(),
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
