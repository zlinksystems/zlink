package systems.zlink.framework.runtime.spots;

import static systems.zlink.framework.runtime.spots.ZLinkSpotSerialExecutor.SPOT_LANE;
import static systems.zlink.framework.runtime.spots.ZLinkSpotSerialExecutor.TIMER_LANE_PREFIX;

import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Decodes Framework-owned accepted records and dispatches them through the target runtime before
 * relaying a preserved request reply.
 */
final class ZLinkAcceptedJournalReplayer
        implements ZLinkUserSpotAggregateStagingOwner.JournalReplayer {
    private final SpotDispatch spotDispatch;
    private final ActorDispatch actorDispatch;
    private final ReplyRelay replyRelay;

    ZLinkAcceptedJournalReplayer(
            SpotDispatch spotDispatch, ActorDispatch actorDispatch, ReplyRelay replyRelay) {
        this.spotDispatch = Objects.requireNonNull(spotDispatch, "spotDispatch");
        this.actorDispatch = Objects.requireNonNull(actorDispatch, "actorDispatch");
        this.replyRelay = Objects.requireNonNull(replyRelay, "replyRelay");
    }

    @Override
    public CompletionStage<Void> replay(
            String laneId, ZLinkSerialExecutionQueue.QueuedRecord queued) {
        Objects.requireNonNull(laneId, "laneId");
        Objects.requireNonNull(queued, "queued");
        if (isSpotLane(laneId)) {
            ZLinkSpotAcceptedJournal.Record record =
                    ZLinkSpotAcceptedJournal.decode(queued.payload());
            return complete(
                    () -> spotDispatch.dispatch(record),
                    (reply, failure) ->
                            replyRelay.completeSpot(record, queued.sequence(), reply, failure));
        }
        if (laneId.startsWith("actor:")) {
            ZLinkActorAcceptedJournal.Record record =
                    ZLinkActorAcceptedJournal.decode(queued.payload());
            try {
                requireActorLane(laneId, record);
            } catch (IllegalArgumentException failure) {
                return CompletableFuture.failedFuture(failure);
            }
            return relayActorOutcome(
                    record,
                    queued.sequence(),
                    ZLinkHandlerStages.fromStageSupplier(() -> actorDispatch.dispatch(record)));
        }
        return CompletableFuture.failedFuture(
                new IllegalArgumentException("unknown accepted journal lane: " + laneId));
    }

    private static <T> CompletionStage<Void> complete(
            Supplier<CompletionStage<T>> dispatch,
            BiFunction<T, Throwable, CompletionStage<Void>> terminal) {
        return ZLinkHandlerStages.fromStageSupplier(dispatch)
                .handle(
                        (reply, failure) -> {
                            Throwable original = unwrap(failure);
                            return ZLinkHandlerStages.fromStageSupplier(
                                            () -> terminal.apply(reply, original))
                                    .handle(
                                            (ignored, relayFailure) -> {
                                                Throwable relay = unwrap(relayFailure);
                                                if (original != null) {
                                                    if (relay != null && relay != original)
                                                        original.addSuppressed(relay);
                                                    throw new CompletionException(original);
                                                }
                                                if (relay != null)
                                                    throw new CompletionException(relay);
                                                return (Void) null;
                                            });
                        })
                .thenCompose(stage -> stage);
    }

    @Override
    public java.util.function.Supplier<CompletionStage<Void>> prepareReplay(
            String laneId,
            ZLinkSerialExecutionQueue.QueuedRecord queued,
            CompletionStage<Void> terminal,
            java.util.function.Consumer<CompletionStage<Void>> observe) {
        if (isSpotLane(laneId)) {
            var record = ZLinkSpotAcceptedJournal.decode(queued.payload());
            return prepareDispatch(
                    () -> spotDispatch.dispatch(record),
                    (reply, failure) ->
                            replyRelay.completeSpot(record, queued.sequence(), reply, failure),
                    terminal,
                    observe);
        }
        if (laneId.startsWith("actor:")) {
            var record = ZLinkActorAcceptedJournal.decode(queued.payload());
            requireActorLane(laneId, record);
            return prepareDispatch(
                    () -> actorDispatch.dispatch(record),
                    (reply, failure) ->
                            replyRelay.completeActor(record, queued.sequence(), reply, failure),
                    terminal,
                    observe);
        }
        return ZLinkUserSpotAggregateStagingOwner.JournalReplayer.super.prepareReplay(
                laneId, queued, terminal, observe);
    }

    private static <T> Supplier<CompletionStage<Void>> prepareDispatch(
            Supplier<CompletionStage<T>> dispatch,
            BiFunction<T, Throwable, CompletionStage<Void>> relay,
            CompletionStage<Void> terminal,
            Consumer<CompletionStage<Void>> observe) {
        var dispatched = new CompletableFuture<T>();
        observe.accept(
                terminal.handle(
                                (ignored, failure) -> {
                                    if (failure != null) {
                                        return complete(
                                                () ->
                                                        CompletableFuture.failedFuture(
                                                                unwrap(failure)),
                                                relay);
                                    }
                                    // A transferred, unstarted entry completes without running its
                                    // supplier.
                                    // Its next FIFO owner owns the reply.
                                    return dispatched.isDone()
                                            ? complete(() -> dispatched, relay)
                                            : CompletableFuture.<Void>completedFuture(null);
                                })
                        .thenCompose(stage -> stage));
        return () ->
                ZLinkHandlerStages.fromStageSupplier(dispatch)
                        .whenComplete(
                                (reply, failure) -> {
                                    if (failure == null) dispatched.complete(reply);
                                    else dispatched.completeExceptionally(unwrap(failure));
                                })
                        .thenApply(reply -> null);
    }

    private static boolean isSpotLane(String laneId) {
        return laneId.equals(SPOT_LANE) || laneId.startsWith(TIMER_LANE_PREFIX);
    }

    private static void requireActorLane(String laneId, ZLinkActorAcceptedJournal.Record record) {
        if (!laneId.substring("actor:".length()).equals(record.actorId()))
            throw new IllegalArgumentException(
                    "accepted Actor journal lane does not match ActorId");
    }

    private CompletionStage<Void> relayActorOutcome(
            ZLinkActorAcceptedJournal.Record record,
            long sequence,
            CompletionStage<Optional<byte[]>> dispatched) {
        return complete(
                () -> dispatched,
                (reply, failure) -> replyRelay.completeActor(record, sequence, reply, failure));
    }

    private static Throwable unwrap(Throwable failure) {
        while (failure instanceof java.util.concurrent.CompletionException
                && failure.getCause() != null) failure = failure.getCause();
        return failure;
    }

    @FunctionalInterface
    interface SpotDispatch {
        CompletionStage<List<byte[]>> dispatch(ZLinkSpotAcceptedJournal.Record record);
    }

    @FunctionalInterface
    interface ActorDispatch {
        CompletionStage<Optional<byte[]>> dispatch(ZLinkActorAcceptedJournal.Record record);
    }

    interface ReplyRelay {
        CompletionStage<Void> completeSpot(
                ZLinkSpotAcceptedJournal.Record request,
                long acceptedSequence,
                List<byte[]> reply,
                Throwable failure);

        CompletionStage<Void> completeActor(
                ZLinkActorAcceptedJournal.Record request,
                long acceptedSequence,
                Optional<byte[]> reply,
                Throwable failure);
    }
}
