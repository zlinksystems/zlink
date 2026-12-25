package systems.zlink.framework.runtime.actors;

import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRetainedSerialQueueCommit;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.function.Supplier;

/** Owns the one serial execution queue associated with one Actor activation. */
public final class ZLinkActorSerialExecutor {
    private final ZLinkSerialExecutionQueue queue;

    public ZLinkActorSerialExecutor(Executor executor) {
        queue =
                executor == null
                        ? new ZLinkSerialExecutionQueue(ZLinkExecutionLanePolicy.actorDelivery())
                        : new ZLinkSerialExecutionQueue(
                                executor, ZLinkExecutionLanePolicy.actorDelivery());
    }

    public ZLinkActorSerialExecutor(
            Executor executor, ZLinkSerialExecutionQueue.SharedSpotGate sharedGate) {
        this(executor);
        queue.bindSharedSpotGate(sharedGate);
    }

    public CompletionStage<Void> executeActor(
            Supplier<CompletionStage<Void>> operation, CompletableFuture<Void> admission) {
        return ZLinkSpotCloseCallAccess.enqueueApplication(queue, operation, admission);
    }

    public CompletionStage<Void> executeActor(
            Supplier<CompletionStage<Void>> operation,
            Runnable release,
            CompletableFuture<Void> admission) {
        return ZLinkSpotCloseCallAccess.enqueueActor(queue, operation, release, admission);
    }

    public CompletionStage<Void> executeActorDisconnect(Supplier<CompletionStage<Void>> operation) {
        return ZLinkSpotCloseCallAccess.enqueueActorDisconnect(queue, operation);
    }

    public CompletionStage<Void> executeActor(
            WireRecord acceptedJournalRecord,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        return acceptedJournalRecord == null
                ? executeActor(operation, admission)
                : ZLinkSpotCloseCallAccess.enqueueRelocatable(
                        queue, acceptedJournalRecord, operation, relocationRelease, admission);
    }

    public CompletionStage<Void> executeActorLazyRecord(
            Supplier<WireRecord> acceptedJournalRecord,
            long acceptedJournalRecordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        return ZLinkSpotCloseCallAccess.enqueueActorRelocatableLazyRecord(
                queue,
                acceptedJournalRecord,
                acceptedJournalRecordSizeHint,
                operation,
                relocationRelease,
                admission);
    }

    public CompletionStage<Void> executeLifecycle(Supplier<CompletionStage<Void>> operation) {
        return queue.enqueueLifecycleBarrier(operation);
    }

    public CompletionStage<Void> executeLifecycleNext(
            Supplier<CompletionStage<Void>> operation, CompletableFuture<Void> admission) {
        return queue.enqueueBarrierNext(operation, admission);
    }

    public boolean isCurrent() {
        return queue.isCurrent();
    }

    public CompletionStage<Optional<ZLinkQueuedWireRecord.Seal>> trySealRelocation() {
        return ZLinkSpotCloseCallAccess.trySealRelocation(queue, null);
    }

    public CompletionStage<Boolean> abortRelocation(ZLinkQueuedWireRecord.Seal seal) {
        return ZLinkSpotCloseCallAccess.abortRelocation(queue, seal);
    }

    public CompletionStage<Optional<List<ZLinkQueuedWireRecord>>> commitRelocation(
            ZLinkQueuedWireRecord.Seal seal) {
        return ZLinkSpotCloseCallAccess.commitRelocation(queue, seal);
    }

    public CompletionStage<Optional<ZLinkRetainedSerialQueueCommit.Commit>> retainRelocationCommit(
            ZLinkQueuedWireRecord.Seal seal) {
        return ZLinkRetainedSerialQueueCommit.retain(queue, seal);
    }

    public CompletionStage<Optional<List<ZLinkQueuedWireRecord>>> freezeRelocationIngress(
            ZLinkQueuedWireRecord.Seal seal) {
        return ZLinkSpotCloseCallAccess.freezeRelocationIngress(queue, seal);
    }

    public CompletionStage<Void> awaitQuiescence() {
        return queue.awaitQuiescence();
    }

    public ZLinkSerialExecutionQueue relocationLane() {
        return queue;
    }

    public void close() {
        queue.close();
    }
}
