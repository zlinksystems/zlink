package systems.zlink.framework.runtime.actors;

import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.internal.execution.ZLinkHandlerTurn;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRetainedSerialQueueCommit;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

/**
 * Runtime-internal Actor queue surface supplied by the owning Spot coordinator. The node-wide Actor
 * dispatch facade uses this surface for admission and relocation bookkeeping without owning an
 * Actor queue.
 */
public interface ZLinkActorDispatchTarget {
    record QueuedTurn(
            String actorId,
            ZLinkActorDispatchTarget target,
            Object incarnation,
            ZLinkActorSerialExecutor activation) {}

    record ActivationSnapshot(ZLinkActorDispatchTarget target, Object incarnation) {}

    CompletionStage<ZLinkActorSerialExecutor> claimActorQueue(String actorId);

    CompletionStage<Void> executeActor(
            ZLinkActorSerialExecutor activation,
            Supplier<CompletionStage<Void>> operation,
            Runnable release,
            CompletableFuture<Void> admission);

    CompletionStage<Void> executeActorDisconnect(
            ZLinkActorSerialExecutor activation, Supplier<CompletionStage<Void>> operation);

    CompletionStage<Void> executeActor(
            ZLinkActorSerialExecutor activation,
            WireRecord acceptedJournalRecord,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission);

    CompletionStage<Void> executeActorLazyRecord(
            ZLinkActorSerialExecutor activation,
            Supplier<WireRecord> acceptedJournalRecord,
            long acceptedJournalRecordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission);

    CompletionStage<Void> removeActorQueueAsync(
            String actorId, ZLinkActorSerialExecutor activation);

    CompletionStage<Void> executeActor(
            String actorId,
            Supplier<CompletionStage<Void>> operation,
            CompletableFuture<Void> admission);

    CompletionStage<Void> executeActor(
            String actorId,
            WireRecord acceptedJournalRecord,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission);

    CompletionStage<Void> executeActorLazyRecord(
            String actorId,
            Supplier<WireRecord> acceptedJournalRecord,
            long acceptedJournalRecordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission);

    CompletionStage<Void> executeActorLifecycle(
            String actorId, Supplier<CompletionStage<Void>> operation);

    CompletionStage<Void> executeActorLifecycleNext(
            String actorId,
            Supplier<CompletionStage<Void>> operation,
            CompletableFuture<Void> admission);

    /**
     * Whether this target belongs to an Entry Spot and {@code turn} is a turn of that Spot (its
     * Spot handler, timer or lifecycle callback).
     */
    boolean isEntrySpotTurn(ZLinkHandlerTurn turn);

    CompletionStage<Optional<ZLinkQueuedWireRecord.Seal>> trySealActorRelocation(String actorId);

    ZLinkSerialExecutionQueue actorRelocationLane(String actorId);

    CompletionStage<ZLinkSerialExecutionQueue> actorRelocationLaneAsync(String actorId);

    CompletionStage<Boolean> abortActorRelocation(String actorId, ZLinkQueuedWireRecord.Seal seal);

    CompletionStage<Boolean> abortActorRelocationAsync(
            String actorId, ZLinkQueuedWireRecord.Seal seal);

    CompletionStage<Optional<List<ZLinkQueuedWireRecord>>> commitActorRelocation(
            String actorId, ZLinkQueuedWireRecord.Seal seal);

    CompletionStage<Optional<ZLinkRetainedSerialQueueCommit.Commit>> retainActorRelocationCommit(
            String actorId, ZLinkQueuedWireRecord.Seal seal);

    CompletionStage<Optional<ZLinkRetainedSerialQueueCommit.Commit>>
            retainActorRelocationCommitAsync(String actorId, ZLinkQueuedWireRecord.Seal seal);

    CompletionStage<Optional<List<ZLinkQueuedWireRecord>>> freezeActorRelocationIngress(
            String actorId, ZLinkQueuedWireRecord.Seal seal);

    CompletionStage<Void> awaitActorQuiescence(String actorId);

    void removeActorQueue(String actorId);

    CompletionStage<Void> removeActorQueueAsync(String actorId);
}
