package systems.zlink.framework.runtime.internal.execution;

import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.execution.ZLinkWorkerPool;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;

import java.lang.invoke.MethodHandles;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiFunction;
import java.util.function.Predicate;
import java.util.function.Supplier;

/** Internal access to runtime execution controls owned by the execution queue. */
public final class ZLinkSpotCloseCallAccess {
    private static volatile SpotCloseCallAccess access;

    private ZLinkSpotCloseCallAccess() {}

    public enum StartOutcome {
        ALLOW,
        PAUSED
    }

    public interface ExecutionPolicy {
        void check(boolean application);

        void checkStarted(boolean application);

        StartOutcome tryStart(boolean application);

        void lifecycleSettled();
    }

    public record SharedBoundaryReservation(
            CompletionStage<
                            Map<
                                    ZLinkSerialExecutionQueue,
                                    ZLinkSerialExecutionQueue.RelocationBoundary>>
                    reserved,
            Supplier<CompletionStage<Boolean>> withdraw) {}

    /** Implemented by the execution queue, which owns the package-private controls. */
    public static void collectRunning(
            ZLinkSerialExecutionQueue queue, List<String> items, String owner) {
        selectedAccess().collectRunning(queue, items, owner);
    }

    public static void collectWorkers(ZLinkWorkerPool pool, List<String> items) {
        selectedAccess().collectWorkers(pool, items);
    }

    public static CompletionStage<Void> awaitWorkers(ZLinkWorkerPool pool) {
        return selectedAccess().awaitWorkers(pool);
    }

    public interface SpotCloseCallAccess {
        CompletionStage<Void> awaitWorkers(ZLinkWorkerPool pool);

        void collectWorkers(ZLinkWorkerPool pool, List<String> items);

        void collectRunning(ZLinkSerialExecutionQueue queue, List<String> items, String owner);

        CompletionStage<Void> enqueueMessage(
                ZLinkSerialExecutionQueue queue,
                Object message,
                Predicate<Object> retains,
                Supplier<WireRecord> acceptedRecord,
                Supplier<CompletionStage<Void>> operation,
                Runnable release,
                CompletableFuture<Void> admission);

        CompletionStage<Void> enqueueRelocatable(
                ZLinkSerialExecutionQueue queue,
                WireRecord record,
                Supplier<CompletionStage<Void>> operation,
                Runnable relocationRelease,
                CompletableFuture<Void> admission);

        CompletionStage<Void> enqueueRelocatableLazyRecord(
                ZLinkSerialExecutionQueue queue,
                Supplier<WireRecord> record,
                long recordSizeHint,
                Supplier<CompletionStage<Void>> operation,
                Runnable relocationRelease,
                CompletableFuture<Void> admission);

        CompletionStage<Void> enqueueActorRelocatableLazyRecord(
                ZLinkSerialExecutionQueue queue,
                Supplier<WireRecord> record,
                long recordSizeHint,
                Supplier<CompletionStage<Void>> operation,
                Runnable relocationRelease,
                CompletableFuture<Void> admission);

        boolean tryEnqueueRelocatable(
                ZLinkSerialExecutionQueue queue,
                WireRecord record,
                Supplier<CompletionStage<Void>> operation);

        boolean tryEnqueueRelocatableLazyRecord(
                ZLinkSerialExecutionQueue queue,
                Supplier<WireRecord> record,
                Supplier<CompletionStage<Void>> operation,
                Runnable relocationRelease);

        CompletionStage<Optional<ZLinkQueuedWireRecord.Seal>> trySealRelocation(
                ZLinkSerialExecutionQueue queue,
                ZLinkSerialExecutionQueue.RelocationBoundary boundary);

        CompletionStage<Boolean> withdrawRelocationBoundary(
                ZLinkSerialExecutionQueue.RelocationBoundary boundary);

        SharedBoundaryReservation reserveSharedSpotBoundary(
                ZLinkSerialExecutionQueue.SharedSpotGate gate,
                List<ZLinkSerialExecutionQueue> mailboxes);

        CompletionStage<Optional<ZLinkQueuedWireRecord.Seal>> trySealActiveRelocation(
                ZLinkSerialExecutionQueue queue,
                ZLinkSerialExecutionQueue.ActiveTurnSealHandle handle);

        CompletionStage<Optional<ZLinkQueuedWireRecord.Seal>> relocationPreparationSeal(
                ZLinkSerialExecutionQueue queue);

        CompletionStage<Boolean> abortRelocation(
                ZLinkSerialExecutionQueue queue,
                ZLinkQueuedWireRecord.Seal seal,
                Runnable beforeDispatch);

        CompletionStage<Optional<List<ZLinkQueuedWireRecord>>> freezeRelocationIngress(
                ZLinkSerialExecutionQueue queue, ZLinkQueuedWireRecord.Seal seal);

        CompletionStage<Optional<List<ZLinkQueuedWireRecord>>> commitRelocation(
                ZLinkSerialExecutionQueue queue, ZLinkQueuedWireRecord.Seal seal);

        Optional<List<ZLinkQueuedWireRecord>> commitRelocationOnGate(
                ZLinkSerialExecutionQueue queue, ZLinkQueuedWireRecord.Seal seal);

        void ensureAllowed(ZLinkSerialExecutionQueue queue);

        boolean isLifecycleCurrent(ZLinkSerialExecutionQueue queue);

        void executionPolicy(ZLinkSerialExecutionQueue queue, ExecutionPolicy policy);

        void requireExecution(ZLinkSerialExecutionQueue queue, boolean application);

        void requireStartedExecution(ZLinkSerialExecutionQueue queue, boolean application);

        StartOutcome tryStartExecution(ZLinkSerialExecutionQueue queue, boolean application);

        CompletionStage<Void> admitIngress(
                ZLinkSerialExecutionQueue queue,
                Supplier<CompletionStage<Void>> admission,
                boolean rejectRelocated);

        CompletionStage<Void> enqueueClosing(
                ZLinkSerialExecutionQueue queue, Supplier<CompletionStage<Void>> operation);

        boolean relocating(ZLinkSerialExecutionQueue queue);

        boolean relocated(ZLinkSerialExecutionQueue queue);

        void closeInfrastructure(
                ZLinkSerialExecutionQueue infrastructure, ZLinkSerialExecutionQueue owner);

        boolean sealActorDestroyAdmission(
                ZLinkSerialExecutionQueue queue, CompletableFuture<Void> attempt);

        void reopenActorDestroyAdmission(
                ZLinkSerialExecutionQueue queue, CompletableFuture<Void> attempt);

        ZLinkHandlerTurn currentHandlerTurn();

        <T> CompletionStage<T> manageOneWayInTurn(CompletionStage<T> stage);

        CompletionStage<Void> enqueueApplication(
                ZLinkSerialExecutionQueue queue,
                Supplier<CompletionStage<Void>> operation,
                CompletableFuture<Void> admission);

        CompletionStage<Void> enqueueActor(
                ZLinkSerialExecutionQueue queue,
                Supplier<CompletionStage<Void>> operation,
                Runnable release,
                CompletableFuture<Void> admission);

        CompletionStage<Void> enqueueActorDisconnect(
                ZLinkSerialExecutionQueue queue, Supplier<CompletionStage<Void>> operation);

        CompletionStage<List<CompletableFuture<Void>>> admitDurablePrefix(
                ZLinkSerialExecutionQueue queue,
                List<ZLinkQueuedWireRecord> records,
                BiFunction<
                                ZLinkQueuedWireRecord,
                                CompletableFuture<Void>,
                                Supplier<CompletionStage<Void>>>
                        replay,
                ZLinkApplicationJobQueue jobs);
    }

    /** Registers the queue implementation during its class initialization. */
    public static synchronized void registerAccess(SpotCloseCallAccess implementation) {
        if (access != null) {
            throw new IllegalStateException("Spot Close access is already registered");
        }
        access = Objects.requireNonNull(implementation, "implementation");
    }

    /** Enforces the queue's Spot Close execution gate check. */
    public static void ensureAllowed(ZLinkSerialExecutionQueue queue) {
        selectedAccess().ensureAllowed(Objects.requireNonNull(queue, "queue"));
    }

    /** Returns whether {@code queue} currently owns the calling thread's lifecycle serial turn. */
    public static boolean isLifecycleCurrent(ZLinkSerialExecutionQueue queue) {
        return selectedAccess().isLifecycleCurrent(Objects.requireNonNull(queue, "queue"));
    }

    public static void executionPolicy(ZLinkSerialExecutionQueue queue, ExecutionPolicy policy) {
        selectedAccess().executionPolicy(Objects.requireNonNull(queue, "queue"), policy);
    }

    public static void requireExecution(ZLinkSerialExecutionQueue queue, boolean application) {
        selectedAccess().requireExecution(Objects.requireNonNull(queue, "queue"), application);
    }

    public static void requireStartedExecution(
            ZLinkSerialExecutionQueue queue, boolean application) {
        selectedAccess()
                .requireStartedExecution(Objects.requireNonNull(queue, "queue"), application);
    }

    public static StartOutcome tryStartExecution(
            ZLinkSerialExecutionQueue queue, boolean application) {
        return selectedAccess()
                .tryStartExecution(Objects.requireNonNull(queue, "queue"), application);
    }

    public static CompletionStage<Void> admitIngress(
            ZLinkSerialExecutionQueue queue,
            Supplier<CompletionStage<Void>> admission,
            boolean rejectRelocated) {
        return selectedAccess().admitIngress(queue, admission, rejectRelocated);
    }

    /** Runs OnClosing after a relocation that seals the queue, whether it kept its work or not. */
    public static CompletionStage<Void> enqueueClosing(
            ZLinkSerialExecutionQueue queue, Supplier<CompletionStage<Void>> operation) {
        return selectedAccess().enqueueClosing(queue, operation);
    }

    public static void closeInfrastructure(
            ZLinkSerialExecutionQueue infrastructure, ZLinkSerialExecutionQueue owner) {
        selectedAccess().closeInfrastructure(infrastructure, owner);
    }

    /** Whether this source has handed off its entries. */
    public static boolean relocated(ZLinkSerialExecutionQueue queue) {
        return selectedAccess().relocated(Objects.requireNonNull(queue, "queue"));
    }

    /** Whether a relocation holds the queue or took its entries; an abort returns both. */
    public static boolean relocating(ZLinkSerialExecutionQueue queue) {
        return selectedAccess().relocating(Objects.requireNonNull(queue, "queue"));
    }

    /** Seals the queue until {@code attempt}, the result of a destroy's Closing CAS, completes. */
    public static boolean sealActorDestroyAdmission(
            ZLinkSerialExecutionQueue queue, CompletableFuture<Void> attempt) {
        return selectedAccess()
                .sealActorDestroyAdmission(
                        Objects.requireNonNull(queue, "queue"),
                        Objects.requireNonNull(attempt, "attempt"));
    }

    /** Undoes the seal of a destroy whose Closing CAS failed, before {@code attempt} completes. */
    public static void reopenActorDestroyAdmission(
            ZLinkSerialExecutionQueue queue, CompletableFuture<Void> attempt) {
        selectedAccess()
                .reopenActorDestroyAdmission(
                        Objects.requireNonNull(queue, "queue"),
                        Objects.requireNonNull(attempt, "attempt"));
    }

    /**
     * Returns the handler turn that the calling code runs in, or null when it runs in no turn. Code
     * that outlives its turn runs in no turn.
     */
    public static ZLinkHandlerTurn currentHandlerTurn() {
        // No turn can run before the queue class registers this bridge.
        SpotCloseCallAccess selected = access;
        return selected == null ? null : selected.currentHandlerTurn();
    }

    /**
     * Restores the current serial turn for an asynchronous one-way continuation without suspending
     * a returning-gate lane that would hold relocation or quiescence on an unawaited send.
     */
    public static <T> CompletionStage<T> manageOneWayInTurn(CompletionStage<T> stage) {
        Objects.requireNonNull(stage, "stage");
        SpotCloseCallAccess selected = access;
        return selected == null ? stage : selected.manageOneWayInTurn(stage);
    }

    public static CompletionStage<Void> enqueueApplication(
            ZLinkSerialExecutionQueue queue,
            Supplier<CompletionStage<Void>> operation,
            CompletableFuture<Void> admission) {
        return selectedAccess()
                .enqueueApplication(Objects.requireNonNull(queue, "queue"), operation, admission);
    }

    /** Returns the Actor candidate's submission result. */
    public static CompletionStage<Void> enqueueActor(
            ZLinkSerialExecutionQueue queue,
            Supplier<CompletionStage<Void>> operation,
            Runnable release,
            CompletableFuture<Void> admission) {
        return selectedAccess()
                .enqueueActor(
                        Objects.requireNonNull(queue, "queue"), operation, release, admission);
    }

    /** Enqueues an Actor's disconnect notification, which a Closing seal holds or drops. */
    public static CompletionStage<Void> enqueueActorDisconnect(
            ZLinkSerialExecutionQueue queue, Supplier<CompletionStage<Void>> operation) {
        return selectedAccess()
                .enqueueActorDisconnect(Objects.requireNonNull(queue, "queue"), operation);
    }

    public static CompletionStage<List<CompletableFuture<Void>>> admitDurablePrefix(
            ZLinkSerialExecutionQueue queue,
            List<ZLinkQueuedWireRecord> records,
            BiFunction<
                            ZLinkQueuedWireRecord,
                            CompletableFuture<Void>,
                            Supplier<CompletionStage<Void>>>
                    replay,
            ZLinkApplicationJobQueue jobs) {
        return selectedAccess()
                .admitDurablePrefix(Objects.requireNonNull(queue, "queue"), records, replay, jobs);
    }

    public static CompletionStage<Void> enqueueMessage(
            ZLinkSerialExecutionQueue queue,
            Object message,
            Predicate<Object> retains,
            Supplier<WireRecord> acceptedRecord,
            Supplier<CompletionStage<Void>> operation,
            Runnable release,
            CompletableFuture<Void> admission) {
        return selectedAccess()
                .enqueueMessage(
                        queue, message, retains, acceptedRecord, operation, release, admission);
    }

    public static CompletionStage<Void> enqueueRelocatable(
            ZLinkSerialExecutionQueue queue,
            WireRecord record,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        return selectedAccess()
                .enqueueRelocatable(queue, record, operation, relocationRelease, admission);
    }

    public static CompletionStage<Void> enqueueRelocatableLazyRecord(
            ZLinkSerialExecutionQueue queue,
            Supplier<WireRecord> record,
            long recordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        return selectedAccess()
                .enqueueRelocatableLazyRecord(
                        queue, record, recordSizeHint, operation, relocationRelease, admission);
    }

    public static CompletionStage<Void> enqueueActorRelocatableLazyRecord(
            ZLinkSerialExecutionQueue queue,
            Supplier<WireRecord> record,
            long recordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        return selectedAccess()
                .enqueueActorRelocatableLazyRecord(
                        queue, record, recordSizeHint, operation, relocationRelease, admission);
    }

    public static boolean tryEnqueueRelocatable(
            ZLinkSerialExecutionQueue queue,
            WireRecord record,
            Supplier<CompletionStage<Void>> operation) {
        return selectedAccess().tryEnqueueRelocatable(queue, record, operation);
    }

    /** Reports a refusal instead of failing, and freezes the record only when a seal takes it. */
    public static boolean tryEnqueueRelocatableLazyRecord(
            ZLinkSerialExecutionQueue queue,
            Supplier<WireRecord> record,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease) {
        return selectedAccess()
                .tryEnqueueRelocatableLazyRecord(queue, record, operation, relocationRelease);
    }

    public static CompletionStage<Optional<ZLinkQueuedWireRecord.Seal>> trySealRelocation(
            ZLinkSerialExecutionQueue queue,
            ZLinkSerialExecutionQueue.RelocationBoundary boundary) {
        return selectedAccess().trySealRelocation(queue, boundary);
    }

    public static CompletionStage<Boolean> withdrawRelocationBoundary(
            ZLinkSerialExecutionQueue.RelocationBoundary boundary) {
        return selectedAccess().withdrawRelocationBoundary(boundary);
    }

    public static SharedBoundaryReservation reserveSharedSpotBoundary(
            ZLinkSerialExecutionQueue.SharedSpotGate gate,
            List<ZLinkSerialExecutionQueue> mailboxes) {
        return selectedAccess().reserveSharedSpotBoundary(gate, mailboxes);
    }

    public static CompletionStage<Optional<ZLinkQueuedWireRecord.Seal>> trySealActiveRelocation(
            ZLinkSerialExecutionQueue queue,
            ZLinkSerialExecutionQueue.ActiveTurnSealHandle handle) {
        return selectedAccess().trySealActiveRelocation(queue, handle);
    }

    public static CompletionStage<Optional<ZLinkQueuedWireRecord.Seal>> relocationPreparationSeal(
            ZLinkSerialExecutionQueue queue) {
        return selectedAccess().relocationPreparationSeal(queue);
    }

    public static CompletionStage<Boolean> abortRelocation(
            ZLinkSerialExecutionQueue queue, ZLinkQueuedWireRecord.Seal seal) {
        return abortRelocation(queue, seal, () -> {});
    }

    public static CompletionStage<Boolean> abortRelocation(
            ZLinkSerialExecutionQueue queue,
            ZLinkQueuedWireRecord.Seal seal,
            Runnable beforeDispatch) {
        return selectedAccess().abortRelocation(queue, seal, beforeDispatch);
    }

    public static CompletionStage<Optional<List<ZLinkQueuedWireRecord>>> freezeRelocationIngress(
            ZLinkSerialExecutionQueue queue, ZLinkQueuedWireRecord.Seal seal) {
        return selectedAccess().freezeRelocationIngress(queue, seal);
    }

    public static CompletionStage<Optional<List<ZLinkQueuedWireRecord>>> commitRelocation(
            ZLinkSerialExecutionQueue queue, ZLinkQueuedWireRecord.Seal seal) {
        return selectedAccess().commitRelocation(queue, seal);
    }

    public static Optional<List<ZLinkQueuedWireRecord>> commitRelocationOnGate(
            ZLinkSerialExecutionQueue queue, ZLinkQueuedWireRecord.Seal seal) {
        return selectedAccess().commitRelocationOnGate(queue, seal);
    }

    private static SpotCloseCallAccess selectedAccess() {
        SpotCloseCallAccess selected = access;
        if (selected == null) {
            // A host can wait for workers during shutdown without ever creating a queue.
            try {
                MethodHandles.lookup().ensureInitialized(ZLinkSerialExecutionQueue.class);
            } catch (IllegalAccessException failure) {
                throw new IllegalStateException("Cannot initialize the execution queue", failure);
            }
            selected = access;
            if (selected == null) {
                throw new IllegalStateException("Spot Close access is not registered");
            }
        }
        return selected;
    }
}
