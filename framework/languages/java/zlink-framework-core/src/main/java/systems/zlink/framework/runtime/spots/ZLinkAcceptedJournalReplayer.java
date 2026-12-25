package systems.zlink.framework.runtime.spots;

import static systems.zlink.framework.runtime.spots.ZLinkSpotSerialExecutor.SPOT_LANE;
import static systems.zlink.framework.runtime.spots.ZLinkSpotSerialExecutor.TIMER_LANE_PREFIX;

import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkJoinDiag;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;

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
    private static final String ACTOR_LANE_PREFIX = "actor:";

    private final SpotDispatch spotDispatch;
    private final ActorDispatch actorDispatch;
    private final ReplyRelay replyRelay;

    ZLinkAcceptedJournalReplayer(
            SpotDispatch spotDispatch, ActorDispatch actorDispatch, ReplyRelay replyRelay) {
        this.spotDispatch = Objects.requireNonNull(spotDispatch, "spotDispatch");
        this.actorDispatch = Objects.requireNonNull(actorDispatch, "actorDispatch");
        this.replyRelay = Objects.requireNonNull(replyRelay, "replyRelay");
    }

    /**
     * Checks a record before the target commit with the decode its replay uses, so an accepted
     * record cannot fail to enter its lane after the commit.
     */
    static void requireReplayable(String laneId, WireRecord record) {
        if (isSpotLane(laneId)) {
            ZLinkSpotAcceptedJournal.decode(record);
            return;
        }
        var actor = ZLinkActorAcceptedJournal.decode(record);
        if (!laneId.equals(ACTOR_LANE_PREFIX + actor.actorId())) {
            throw new IllegalArgumentException(
                    "accepted Actor journal lane does not match ActorId");
        }
    }

    /** Checks a relayed record, which runs on its own lane unless one Actor moves alone. */
    static void requireRelayReplayable(
            ZLinkCanonicalRelocationProtocol.ObjectFence unit, WireRecord record) {
        if (unit.objectKind() == ZLinkPlacementObjectKind.ACTOR) {
            requireReplayable(ACTOR_LANE_PREFIX + unit.objectId(), record);
        } else if (ZLinkServiceFrozenRecordCodec.isActorRecord(record)) {
            ZLinkActorAcceptedJournal.decode(record);
        } else {
            requireReplayable(SPOT_LANE, record);
        }
    }

    @Override
    public CompletionStage<Void> replay(String laneId, ZLinkQueuedWireRecord queued) {
        Objects.requireNonNull(laneId, "laneId");
        Objects.requireNonNull(queued, "queued");
        if (isSpotLane(laneId)) {
            ZLinkSpotAcceptedJournal.Record record =
                    ZLinkSpotAcceptedJournal.decode(queued.payload());
            return complete(
                    () -> spotDispatch.dispatch(record),
                    (reply, failure) ->
                            relaySpotOutcome(record, queued.sequence(), reply, failure));
        }
        if (laneId.startsWith(ACTOR_LANE_PREFIX)) {
            ZLinkActorAcceptedJournal.Record record =
                    ZLinkActorAcceptedJournal.decode(queued.payload());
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
            ZLinkQueuedWireRecord queued,
            CompletionStage<Void> terminal,
            java.util.function.Consumer<CompletionStage<Void>> observe) {
        if (isSpotLane(laneId)) {
            var record = ZLinkSpotAcceptedJournal.decode(queued.payload());
            return prepareDispatch(
                    () -> spotDispatch.dispatch(record),
                    (reply, failure) -> relaySpotOutcome(record, queued.sequence(), reply, failure),
                    terminal,
                    observe);
        }
        if (laneId.startsWith(ACTOR_LANE_PREFIX)) {
            var record = ZLinkActorAcceptedJournal.decode(queued.payload());
            String opId =
                    new java.util.UUID(record.operationHigh(), record.operationLow()).toString();
            String route = Long.toUnsignedString(record.replyRouteId().orElse(0L));
            return prepareDispatch(
                    "actor:" + record.actorId() + " op=" + opId + " route=" + route,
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
        return prepareDispatch(null, dispatch, relay, terminal, observe);
    }

    private static <T> Supplier<CompletionStage<Void>> prepareDispatch(
            String diagLabel,
            Supplier<CompletionStage<T>> dispatch,
            BiFunction<T, Throwable, CompletionStage<Void>> relay,
            CompletionStage<Void> terminal,
            Consumer<CompletionStage<Void>> observe) {
        var dispatched = new CompletableFuture<T>();
        observe.accept(
                terminal.handle(
                                (ignored, failure) -> {
                                    if (diagLabel != null) {
                                        ZLinkJoinDiag.record(
                                                "reply.actorTerminal",
                                                diagLabel
                                                        + " dispatchedDone="
                                                        + dispatched.isDone()
                                                        + " err="
                                                        + ZLinkJoinDiag.describeError(failure));
                                    }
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
                                    if (!dispatched.isDone() && diagLabel != null) {
                                        ZLinkJoinDiag.record(
                                                "reply.actorTerminalSkippedTransferred", diagLabel);
                                    }
                                    return dispatched.isDone()
                                            ? complete(() -> dispatched, relay)
                                            : CompletableFuture.<Void>completedFuture(null);
                                })
                        .thenCompose(stage -> stage));
        return () -> {
            if (diagLabel != null) {
                ZLinkJoinDiag.record("reply.actorDispatchStart", diagLabel);
            }
            return ZLinkHandlerStages.fromStageSupplier(dispatch)
                    .whenComplete(
                            (reply, failure) -> {
                                if (diagLabel != null) {
                                    ZLinkJoinDiag.record(
                                            "reply.actorDispatchDone",
                                            diagLabel
                                                    + " hasReply="
                                                    + (reply != null)
                                                    + " err="
                                                    + ZLinkJoinDiag.describeError(failure));
                                }
                                if (failure == null) dispatched.complete(reply);
                                else dispatched.completeExceptionally(unwrap(failure));
                            })
                    .thenApply(reply -> null);
        };
    }

    private static boolean isSpotLane(String laneId) {
        return laneId.equals(SPOT_LANE) || laneId.startsWith(TIMER_LANE_PREFIX);
    }

    /** A publish has no caller, so its outcome never enters the reply path. */
    private CompletionStage<Void> relaySpotOutcome(
            ZLinkSpotAcceptedJournal.Record record,
            long sequence,
            List<byte[]> reply,
            Throwable failure) {
        return record.publication() != null
                ? CompletableFuture.completedFuture(null)
                : replyRelay.completeSpot(record, sequence, reply, failure);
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
