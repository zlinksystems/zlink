package systems.zlink.framework.runtime.spots;

import systems.zlink.framework.configuration.ZLinkSpotRelocationCoordinationMode;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.relocation.ZLinkCompositeRelocationBarrier;
import systems.zlink.framework.runtime.internal.relocation.ZLinkPendingRelocationBoundaries;
import systems.zlink.framework.spots.ZLinkSpotRelocationReadyOutcome;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Owns the source-side execution barrier for one Spot relocation unit. */
final class ZLinkUserSpotRelocationBarrier {
    private static final Logger LOGGER =
            Logger.getLogger(ZLinkUserSpotRelocationBarrier.class.getName());
    private final Participant participant;
    private final ZLinkTelemetryOwner.Host telemetryHost;
    private final ZLinkCompositeRelocationBarrier barrier = new ZLinkCompositeRelocationBarrier();
    final ZLinkStateLane stateLane = new ZLinkStateLane();
    private Seal active;
    private boolean sealing;
    private boolean committing;

    ZLinkUserSpotRelocationBarrier(
            DefaultSpotContext context,
            ZLinkActorSessionCoordinator actors,
            ZLinkTelemetryOwner.Host telemetryHost) {
        this.participant = new UserParticipant(context, actors);
        this.telemetryHost = telemetryHost;
    }

    ZLinkUserSpotRelocationBarrier(
            DefaultInstanceSpotContext context, ZLinkTelemetryOwner.Host telemetryHost) {
        this.participant = new InstanceParticipant(context);
        this.telemetryHost = telemetryHost;
    }

    ZLinkTelemetryOwner.Host telemetryHost() {
        return telemetryHost;
    }

    private interface Participant {
        CompletionStage<Map<String, ZLinkSerialExecutionQueue>> lanes(List<String> actorIds);

        byte[] freezeTimers();

        void resumeTimers();

        /** Timer turns outside the sealed lanes; a shared Spot gate has none. */
        default CompletionStage<CompletableFuture<Void>> timerTurns() {
            return CompletableFuture.completedFuture(CompletableFuture.completedFuture(null));
        }

        default CompletionStage<Void> resumeTimerQueues() {
            return CompletableFuture.completedFuture(null);
        }

        boolean relocatesActorMembers();

        List<String> participantActorIds();

        ZLinkSpotRelocationCoordinationMode coordinationMode();

        default Optional<ZLinkSerialExecutionQueue.ActiveTurnSealHandle> activeTurn() {
            return Optional.empty();
        }

        default CompletionStage<Optional<Seal>> awaitReady(
                Supplier<CompletionStage<Optional<Seal>>> seal, CompletionStage<?> cancellation) {
            throw new IllegalStateException(
                    "Spot does not support application-signaled relocation");
        }

        default CompletionStage<Void> completeReady(ZLinkSpotRelocationReadyOutcome outcome) {
            throw new IllegalStateException(
                    "Spot does not support application-signaled relocation");
        }
    }

    private record UserParticipant(DefaultSpotContext context, ZLinkActorSessionCoordinator actors)
            implements Participant {
        @Override
        public CompletionStage<Map<String, ZLinkSerialExecutionQueue>> lanes(
                List<String> actorIds) {
            return context.relocationLanesAsync(actorIds);
        }

        @Override
        public byte[] freezeTimers() {
            return context.freezeTimerRelocationEnvelope();
        }

        @Override
        public void resumeTimers() {
            context.resumeTimersAfterRelocationAbort();
        }

        @Override
        public CompletionStage<CompletableFuture<Void>> timerTurns() {
            return context.timerTurns();
        }

        @Override
        public CompletionStage<Void> resumeTimerQueues() {
            return context.resumeTimerQueues();
        }

        @Override
        public boolean relocatesActorMembers() {
            return context.executionMode() == ZLinkUserSpotExecutionMode.SPOT_WIDE;
        }

        @Override
        public List<String> participantActorIds() {
            return relocatesActorMembers() ? actors.actorIdsInSpot(context.spotId()) : List.of();
        }

        @Override
        public ZLinkSpotRelocationCoordinationMode coordinationMode() {
            return context.relocationCoordinationMode();
        }

        @Override
        public Optional<ZLinkSerialExecutionQueue.ActiveTurnSealHandle> activeTurn() {
            return context.captureSpotActiveTurnSealHandle();
        }

        @Override
        public CompletionStage<Optional<Seal>> awaitReady(
                Supplier<CompletionStage<Optional<Seal>>> seal, CompletionStage<?> cancellation) {
            return context.awaitRelocationReadySignal(seal, cancellation);
        }

        @Override
        public CompletionStage<Void> completeReady(ZLinkSpotRelocationReadyOutcome outcome) {
            return context.runRelocationReadyCompletion(outcome);
        }
    }

    private record InstanceParticipant(DefaultInstanceSpotContext context) implements Participant {
        @Override
        public CompletionStage<Map<String, ZLinkSerialExecutionQueue>> lanes(
                List<String> actorIds) {
            return CompletableFuture.completedFuture(Map.of("spot", context.ownerQueue()));
        }

        @Override
        public byte[] freezeTimers() {
            return ZLinkSpotTimerRelocationEnvelope.encode(context.timers.freeze());
        }

        @Override
        public void resumeTimers() {
            context.timers.resume();
        }

        @Override
        public boolean relocatesActorMembers() {
            return false;
        }

        @Override
        public List<String> participantActorIds() {
            return List.of();
        }

        @Override
        public ZLinkSpotRelocationCoordinationMode coordinationMode() {
            return ZLinkSpotRelocationCoordinationMode.FRAMEWORK_MANAGED;
        }
    }

    private <T> CompletionStage<T> inStateLane(Supplier<T> work) {
        return stateLane.runNowOrQueue(work);
    }

    List<String> participantActorIds() {
        return participant.participantActorIds();
    }

    boolean relocatesActorMembers() {
        return participant.relocatesActorMembers();
    }

    CompletionStage<Optional<Seal>> trySeal() {
        return trySeal(ignored -> true);
    }

    CompletionStage<Optional<Seal>> trySeal(Predicate<Preview> admission) {
        Objects.requireNonNull(admission, "admission");
        Map<String, ZLinkSerialExecutionQueue.ActiveTurnSealHandle> activeTurns =
                participant
                        .activeTurn()
                        .<Map<String, ZLinkSerialExecutionQueue.ActiveTurnSealHandle>>map(
                                handle -> Map.of("spot", handle))
                        .orElseGet(Map::of);
        return inStateLane(
                        () -> {
                            if (active != null || sealing || committing) {
                                return false;
                            }
                            sealing = true;
                            return true;
                        })
                .thenCompose(
                        begin -> {
                            if (!begin) {
                                return CompletableFuture.completedFuture(Optional.empty());
                            }
                            byte[] timerEnvelope;
                            List<String> participantActorIds;
                            try {
                                timerEnvelope = participant.freezeTimers();
                                participantActorIds = participantActorIds();
                            } catch (RuntimeException failure) {
                                return clearSealing()
                                        .thenCompose(
                                                ignored -> {
                                                    participant.resumeTimers();
                                                    return CompletableFuture.failedFuture(failure);
                                                });
                            }
                            return participant
                                    .lanes(participantActorIds)
                                    .thenCompose(lanes -> barrier.trySeal(lanes, activeTurns))
                                    .exceptionallyCompose(
                                            failure -> {
                                                return clearSealing()
                                                        .thenCompose(
                                                                ignored -> {
                                                                    participant.resumeTimers();
                                                                    return CompletableFuture
                                                                            .failedFuture(failure);
                                                                });
                                            })
                                    .thenCompose(
                                            localSeal -> {
                                                if (localSeal.isEmpty()) {
                                                    return clearSealing()
                                                            .thenApply(
                                                                    ignored -> {
                                                                        participant.resumeTimers();
                                                                        return Optional
                                                                                .<Seal>empty();
                                                                    });
                                                }
                                                ZLinkCompositeRelocationBarrier.Seal composite =
                                                        localSeal.orElseThrow();
                                                if (!participantActorIds.equals(
                                                        participantActorIds())) {
                                                    return rejectSeal(composite, true, null);
                                                }
                                                return captureRecords(composite)
                                                        .thenCompose(
                                                                captured -> {
                                                                    boolean admitted =
                                                                            admission.test(
                                                                                    new Preview(
                                                                                            timerEnvelope,
                                                                                            participantActorIds,
                                                                                            captured));
                                                                    return inStateLane(
                                                                            () -> {
                                                                                sealing = false;
                                                                                if (active != null
                                                                                        || !admitted) {
                                                                                    return null;
                                                                                }
                                                                                Seal result =
                                                                                        new Seal(
                                                                                                composite,
                                                                                                timerEnvelope
                                                                                                        .clone(),
                                                                                                participantActorIds,
                                                                                                captured);
                                                                                active = result;
                                                                                return result;
                                                                            });
                                                                })
                                                        .handle(
                                                                (result, failure) ->
                                                                        failure == null
                                                                                        && result
                                                                                                != null
                                                                                ? CompletableFuture
                                                                                        .completedFuture(
                                                                                                Optional
                                                                                                        .of(
                                                                                                                result))
                                                                                : rejectSeal(
                                                                                        composite,
                                                                                        true,
                                                                                        failure))
                                                        .thenCompose(result -> result);
                                            });
                        });
    }

    CompletionStage<Optional<Seal>> sealAtTurnBoundary(
            Predicate<Preview> admission, BooleanSupplier cancelled) {
        return sealAtTurnBoundary(admission, cancelled, null);
    }

    CompletionStage<Optional<Seal>> sealAtTurnBoundary(
            Predicate<Preview> admission,
            BooleanSupplier cancelled,
            ZLinkPendingRelocationBoundaries pendingBoundaries) {
        Objects.requireNonNull(admission, "admission");
        Objects.requireNonNull(cancelled, "cancelled");
        return inStateLane(
                        () -> {
                            if (active != null || sealing || committing) {
                                return false;
                            }
                            return true;
                        })
                .thenCompose(
                        available -> {
                            if (!available) {
                                return CompletableFuture.completedFuture(Optional.empty());
                            }
                            List<String> participantActorIds = participantActorIds();
                            return participant
                                    .lanes(participantActorIds)
                                    .thenCompose(
                                            lanes ->
                                                    barrier.sealAtTurnBoundary(
                                                            lanes, cancelled, pendingBoundaries))
                                    .thenCompose(
                                            sealedResult ->
                                                    sealedResult.isEmpty()
                                                            ? CompletableFuture.completedFuture(
                                                                    Optional.<Seal>empty())
                                                            : finishTimerTurns(
                                                                    sealedResult.orElseThrow(),
                                                                    participantActorIds,
                                                                    admission,
                                                                    cancelled,
                                                                    pendingBoundaries));
                        });
    }

    /**
     * The seal covers no running timer callback (spec 28 §4.2). A callback may still need a turn of
     * this Spot, so the lanes reopen until it ends and the seal is taken again.
     */
    private CompletionStage<Optional<Seal>> finishTimerTurns(
            ZLinkCompositeRelocationBarrier.Seal composite,
            List<String> participantActorIds,
            Predicate<Preview> admission,
            BooleanSupplier cancelled,
            ZLinkPendingRelocationBoundaries pendingBoundaries) {
        return participant
                .timerTurns()
                .thenCompose(
                        turns ->
                                turns.isDone()
                                        ? finishTurnBoundarySeal(
                                                composite,
                                                participantActorIds,
                                                admission,
                                                cancelled)
                                        : rollback(composite)
                                                .thenCompose(ignored -> turns)
                                                .thenCompose(
                                                        ignored ->
                                                                sealAtTurnBoundary(
                                                                        admission,
                                                                        cancelled,
                                                                        pendingBoundaries)));
    }

    CompletionStage<Optional<Seal>> sealForRelocation(
            Predicate<Preview> admission,
            BooleanSupplier cancelled,
            CompletionStage<?> cancellationSignal) {
        return sealForRelocation(admission, cancelled, cancellationSignal, null);
    }

    CompletionStage<Optional<Seal>> sealForRelocation(
            Predicate<Preview> admission,
            BooleanSupplier cancelled,
            CompletionStage<?> cancellationSignal,
            ZLinkPendingRelocationBoundaries pendingBoundaries) {
        if (participant.coordinationMode()
                != ZLinkSpotRelocationCoordinationMode.APPLICATION_SIGNALED) {
            return sealAtTurnBoundary(admission, cancelled, pendingBoundaries);
        }
        return participant
                .awaitReady(() -> trySeal(admission), cancellationSignal)
                .thenCompose(
                        sealedResult ->
                                sealedResult.isEmpty()
                                        ? CompletableFuture.completedFuture(sealedResult)
                                        : inStateLane(
                                                () -> {
                                                    sealedResult
                                                            .orElseThrow()
                                                            .markApplicationSignaled();
                                                    return sealedResult;
                                                }));
    }

    private CompletionStage<Optional<Seal>> finishTurnBoundarySeal(
            ZLinkCompositeRelocationBarrier.Seal composite,
            List<String> participantActorIds,
            Predicate<Preview> admission,
            BooleanSupplier cancelled) {
        return inStateLane(
                        () -> {
                            boolean allowed = active == null && !sealing && !committing;
                            if (allowed) {
                                sealing = true;
                            }
                            return allowed;
                        })
                .thenCompose(
                        begin -> {
                            if (!begin) {
                                return rollback(composite).thenApply(ignored -> Optional.empty());
                            }
                            if (cancelled.getAsBoolean()
                                    || !participantActorIds.equals(participantActorIds())) {
                                return rejectSeal(composite, false, null);
                            }
                            byte[] timerEnvelope;
                            try {
                                timerEnvelope = participant.freezeTimers();
                            } catch (RuntimeException failure) {
                                return rejectSeal(composite, false, failure);
                            }
                            return captureRecords(composite)
                                    .thenCompose(
                                            captured -> {
                                                boolean admitted =
                                                        admission.test(
                                                                new Preview(
                                                                        timerEnvelope,
                                                                        participantActorIds,
                                                                        captured));
                                                return inStateLane(
                                                        () -> {
                                                            sealing = false;
                                                            if (active != null || !admitted) {
                                                                return null;
                                                            }
                                                            Seal result =
                                                                    new Seal(
                                                                            composite,
                                                                            timerEnvelope,
                                                                            participantActorIds,
                                                                            captured);
                                                            active = result;
                                                            return result;
                                                        });
                                            })
                                    .handle(
                                            (result, failure) ->
                                                    failure == null && result != null
                                                            ? CompletableFuture.completedFuture(
                                                                    Optional.of(result))
                                                            : rejectSeal(composite, true, failure))
                                    .thenCompose(result -> result);
                        });
    }

    <T> CompletionStage<T> runCapture(Seal seal, Supplier<CompletionStage<T>> capture) {
        return inStateLane(
                        () -> {
                            requireActive(seal);
                            return null;
                        })
                .thenCompose(ignored -> barrier.runCapture(seal.composite, capture));
    }

    CompletionStage<Boolean> abortAsync(Seal seal) {
        return abortAsync(seal, null);
    }

    /**
     * Aborts the sealedResult relocation. The optional {@code beforeLaneResume} step runs after the
     * abort is guaranteed to proceed and before the captured queues are restored and the lanes
     * resume, so terminal bookkeeping can finish while every lane is still paused.
     */
    CompletionStage<Boolean> abortAsync(Seal seal, Runnable beforeLaneResume) {
        return inStateLane(
                        () -> {
                            if (committing
                                    || seal == null
                                    || seal != active
                                    || !seal.markAbortInProgress()) {
                                return null;
                            }
                            return seal.applicationSignaled() && seal.markCompletionScheduled();
                        })
                .thenCompose(
                        completionRequired -> {
                            if (completionRequired == null) {
                                return CompletableFuture.completedFuture(false);
                            }
                            CompletionStage<Void> completion;
                            if (!completionRequired) {
                                completion = CompletableFuture.completedFuture(null);
                            } else {
                                try {
                                    completion =
                                            Objects.requireNonNull(
                                                    participant.completeReady(
                                                            ZLinkSpotRelocationReadyOutcome
                                                                    .CONTINUED),
                                                    "relocation completion result");
                                } catch (RuntimeException failure) {
                                    completion = CompletableFuture.failedFuture(failure);
                                }
                            }
                            return completion
                                    .handle((ignored, completionFailure) -> completionFailure)
                                    .thenCompose(
                                            completionFailure -> {
                                                return inStateLane(
                                                                () -> {
                                                                    if (seal != active) {
                                                                        return false;
                                                                    }
                                                                    return true;
                                                                })
                                                        .thenCompose(
                                                                activeSeal -> {
                                                                    if (!activeSeal) {
                                                                        if (completionFailure
                                                                                != null) {
                                                                            return CompletableFuture
                                                                                    .failedFuture(
                                                                                            completionFailure);
                                                                        }
                                                                        return CompletableFuture
                                                                                .completedFuture(
                                                                                        false);
                                                                    }
                                                                    if (beforeLaneResume != null) {
                                                                        beforeLaneResume.run();
                                                                    }
                                                                    return barrier.abort(
                                                                                    seal.composite)
                                                                            .thenCompose(
                                                                                    restored -> {
                                                                                        if (!restored) {
                                                                                            throw new IllegalStateException(
                                                                                                    "User Spot barrier abort lost local lane");
                                                                                        }
                                                                                        return inStateLane(
                                                                                                        () -> {
                                                                                                            if (seal
                                                                                                                    == active) {
                                                                                                                active =
                                                                                                                        null;
                                                                                                            }
                                                                                                            return true;
                                                                                                        })
                                                                                                .thenApply(
                                                                                                        ignored -> {
                                                                                                            participant
                                                                                                                    .resumeTimers();
                                                                                                            if (completionFailure
                                                                                                                    != null) {
                                                                                                                throw new CompletionException(
                                                                                                                        completionFailure);
                                                                                                            }
                                                                                                            return true;
                                                                                                        });
                                                                                    });
                                                                });
                                            });
                        })
                .exceptionallyCompose(
                        failure ->
                                inStateLane(
                                                () -> {
                                                    if (seal != null && seal == active)
                                                        seal.aborting = false;
                                                    return null;
                                                })
                                        .thenCompose(
                                                ignored ->
                                                        CompletableFuture.failedFuture(failure)));
    }

    CompletionStage<Boolean> reconcileAbort(Seal seal) {
        return inStateLane(() -> seal != active && seal.aborting())
                .thenCompose(
                        restored ->
                                restored
                                        ? CompletableFuture.completedFuture(true)
                                        : abortAsync(seal));
    }

    CompletionStage<Boolean> abort(Seal seal) {
        return abortAsync(seal)
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null) {
                                ZLinkTelemetryOwner.log(
                                        telemetryHost,
                                        LOGGER,
                                        Level.WARNING,
                                        () -> "User Spot relocation abort completion failed",
                                        failure);
                            }
                        });
    }

    /** Ends the seal of a source that may not run its work, and frees that work. */
    CompletionStage<Void> discard(Seal seal) {
        return retainCommit(seal)
                .thenCompose(
                        retained ->
                                retained.orElseThrow(
                                                () ->
                                                        new IllegalStateException(
                                                                "source relocation barrier was"
                                                                        + " lost"))
                                        .discard());
    }

    CompletionStage<Optional<RelocationCommit>> retainCommit(Seal seal) {
        return inStateLane(
                        () -> {
                            if (committing || seal == null || seal != active || seal.aborting()) {
                                return false;
                            }
                            committing = true;
                            return true;
                        })
                .thenCompose(
                        begin -> {
                            if (!begin) {
                                return CompletableFuture.completedFuture(Optional.empty());
                            }
                            return barrier.retainCommit(seal.composite)
                                    .thenCompose(
                                            retained -> {
                                                ZLinkCompositeRelocationBarrier.RelocationCommit
                                                        committed =
                                                                retained.orElseThrow(
                                                                        () ->
                                                                                new IllegalStateException(
                                                                                        "User Spot barrier commit lost a"
                                                                                                + " lane"));
                                                return inStateLane(
                                                                () -> {
                                                                    if (active != seal) {
                                                                        committing = false;
                                                                        return false;
                                                                    }
                                                                    active = null;
                                                                    committing = false;
                                                                    return true;
                                                                })
                                                        .thenApply(
                                                                retainedActive -> {
                                                                    if (!retainedActive) {
                                                                        return Optional
                                                                                .<RelocationCommit>
                                                                                        empty();
                                                                    }
                                                                    return Optional.of(
                                                                            new RelocationCommit(
                                                                                    new Committed(
                                                                                            seal
                                                                                                    .generation(),
                                                                                            seal
                                                                                                    .timerEnvelope(),
                                                                                            seal
                                                                                                    .participantActorIds(),
                                                                                            Map
                                                                                                    .of()),
                                                                                    committed,
                                                                                    participant));
                                                                });
                                            })
                                    .exceptionallyCompose(
                                            failure ->
                                                    inStateLane(
                                                                    () -> {
                                                                        committing = false;
                                                                        return null;
                                                                    })
                                                            .thenCompose(
                                                                    ignored ->
                                                                            CompletableFuture
                                                                                    .failedFuture(
                                                                                            failure)));
                        });
    }

    CompletionStage<Optional<Map<String, List<ZLinkQueuedWireRecord>>>> freezeIngress(Seal seal) {
        return inStateLane(
                        () -> {
                            if (committing || seal == null || seal != active) {
                                return null;
                            }
                            if (seal.aborting()) {
                                return null;
                            }
                            return seal.composite;
                        })
                .thenCompose(
                        composite -> {
                            if (composite == null) {
                                return CompletableFuture.completedFuture(Optional.empty());
                            }
                            return barrier.freezeIngress(composite)
                                    .thenApply(
                                            frozen -> {
                                                LinkedHashMap<String, List<ZLinkQueuedWireRecord>>
                                                        held =
                                                                new LinkedHashMap<>(
                                                                        frozen.orElseThrow(
                                                                                () ->
                                                                                        new IllegalStateException(
                                                                                                "User Spot barrier freeze"
                                                                                                        + " lost a lane")));
                                                return Optional.of(
                                                        Collections.unmodifiableMap(held));
                                            });
                        });
    }

    private CompletionStage<Void> rollback(ZLinkCompositeRelocationBarrier.Seal seal) {
        return barrier.abort(seal)
                .thenCompose(
                        restored -> {
                            if (!restored) {
                                throw new IllegalStateException(
                                        "partial User Spot barrier rollback lost a lane");
                            }
                            return participant.resumeTimerQueues();
                        });
    }

    private CompletionStage<Optional<Seal>> rejectSeal(
            ZLinkCompositeRelocationBarrier.Seal seal, boolean timerFrozen, Throwable failure) {
        return rollback(seal)
                .handle((ignored, rollbackFailure) -> rollbackFailure)
                .thenCompose(
                        rollbackFailure -> {
                            Throwable cause = failure == null ? rollbackFailure : failure;
                            if (failure != null && rollbackFailure != null) {
                                failure.addSuppressed(rollbackFailure);
                            }
                            return clearSealing()
                                    .handle(
                                            (ignored, clearFailure) -> {
                                                Throwable terminal = cause;
                                                if (clearFailure != null) {
                                                    if (terminal == null) {
                                                        terminal = clearFailure;
                                                    } else {
                                                        terminal.addSuppressed(clearFailure);
                                                    }
                                                }
                                                try {
                                                    if (timerFrozen) {
                                                        participant.resumeTimers();
                                                    }
                                                } catch (RuntimeException resumeFailure) {
                                                    if (terminal == null) {
                                                        terminal = resumeFailure;
                                                    } else {
                                                        terminal.addSuppressed(resumeFailure);
                                                    }
                                                }
                                                if (terminal != null) {
                                                    throw new CompletionException(terminal);
                                                }
                                                return Optional.<Seal>empty();
                                            });
                        });
    }

    private CompletionStage<Void> clearSealing() {
        return inStateLane(
                () -> {
                    sealing = false;
                    return null;
                });
    }

    private void requireActive(Seal seal) {
        if (committing || seal == null || seal != active || seal.aborting()) {
            throw new IllegalStateException(
                    "capture requires the active User Spot barrier generation");
        }
    }

    private CompletionStage<Map<String, List<ZLinkQueuedWireRecord>>> captureRecords(
            ZLinkCompositeRelocationBarrier.Seal seal) {
        return barrier.captured(seal)
                .thenApply(
                        captured ->
                                new LinkedHashMap<>(
                                        captured.orElseThrow(
                                                () ->
                                                        new IllegalStateException(
                                                                "User Spot relocation seal is not"
                                                                        + " active"))));
    }

    static final class Seal {
        private final ZLinkCompositeRelocationBarrier.Seal composite;
        private final byte[] timerEnvelope;
        private final List<String> participantActorIds;
        private final Map<String, List<ZLinkQueuedWireRecord>> capturedRecords;
        private boolean applicationSignaled;
        private boolean completionScheduled;
        private boolean aborting;

        private Seal(
                ZLinkCompositeRelocationBarrier.Seal composite,
                byte[] timerEnvelope,
                List<String> participantActorIds,
                Map<String, List<ZLinkQueuedWireRecord>> capturedRecords) {
            this.composite = composite;
            this.timerEnvelope = timerEnvelope;
            this.participantActorIds = List.copyOf(participantActorIds);
            this.capturedRecords = capturedRecords;
        }

        long generation() {
            return composite.generation();
        }

        byte[] timerEnvelope() {
            return timerEnvelope.clone();
        }

        List<String> participantActorIds() {
            return participantActorIds;
        }

        Map<String, List<ZLinkQueuedWireRecord>> capturedRecords() {
            return capturedRecords;
        }

        void markApplicationSignaled() {
            applicationSignaled = true;
        }

        boolean applicationSignaled() {
            return applicationSignaled;
        }

        boolean markCompletionScheduled() {
            if (completionScheduled) {
                return false;
            }
            completionScheduled = true;
            return true;
        }

        boolean markAbortInProgress() {
            if (aborting) {
                return false;
            }
            aborting = true;
            return true;
        }

        boolean aborting() {
            return aborting;
        }
    }

    record Preview(
            byte[] timerEnvelope,
            List<String> participantActorIds,
            Map<String, List<ZLinkQueuedWireRecord>> capturedRecords) {
        Preview {
            timerEnvelope = timerEnvelope.clone();
            participantActorIds = List.copyOf(participantActorIds);
            capturedRecords = Map.copyOf(capturedRecords);
        }

        @Override
        public byte[] timerEnvelope() {
            return timerEnvelope.clone();
        }
    }

    record Committed(
            long generation,
            byte[] timerEnvelope,
            List<String> participantActorIds,
            Map<String, List<ZLinkQueuedWireRecord>> heldIngress) {
        Committed {
            timerEnvelope = timerEnvelope.clone();
            participantActorIds = List.copyOf(participantActorIds);
            heldIngress = Map.copyOf(heldIngress);
        }

        @Override
        public byte[] timerEnvelope() {
            return timerEnvelope.clone();
        }
    }

    static final class RelocationCommit {
        private final Committed committed;
        private final ZLinkCompositeRelocationBarrier.RelocationCommit retained;
        private final Participant participant;

        private RelocationCommit(
                Committed committed,
                ZLinkCompositeRelocationBarrier.RelocationCommit retained,
                Participant participant) {
            this.committed = committed;
            this.retained = retained;
            this.participant = participant;
        }

        Committed committed() {
            return committed;
        }

        CompletionStage<Cut> cut() {
            return retained.cut().thenApply(this::cutFromRetained);
        }

        CompletionStage<Cut> capture() {
            return retained.capture().thenApply(this::cutFromRetained);
        }

        private Cut cutFromRetained(ZLinkCompositeRelocationBarrier.RelocationCommit.Cut cut) {
            return new Cut(
                    new Committed(
                            committed.generation(),
                            committed.timerEnvelope(),
                            committed.participantActorIds(),
                            cut.records()),
                    cut);
        }

        CompletionStage<Boolean> tryFinishCapture(Cut cut) {
            Objects.requireNonNull(cut, "cut");
            return retained.tryFinishCapture(cut.retained);
        }

        CompletionStage<Boolean> tryEstablishDurableCut(Cut cut) {
            Objects.requireNonNull(cut, "cut");
            return retained.tryEstablishDurableCut(cut.retained);
        }

        CompletionStage<Boolean> tryEstablishAndFinishCapture(Cut cut) {
            Objects.requireNonNull(cut, "cut");
            return retained.tryEstablishAndFinishCapture(cut.retained);
        }

        /** Returns the retained work to the source queues, then resumes the frozen timers. */
        CompletionStage<Boolean> abort() {
            return retained.abort()
                    .thenCompose(
                            restored -> {
                                if (!restored) return CompletableFuture.completedFuture(false);
                                participant.resumeTimers();
                                return participant.resumeTimerQueues().thenApply(ignored -> true);
                            });
        }

        CompletionStage<Void> complete() {
            return retained.complete().thenCompose(ignored -> participant.resumeTimerQueues());
        }

        /** Frees the retained work without running it. It needs no completed capture. */
        CompletionStage<Void> discard() {
            return retained.discard().thenCompose(ignored -> participant.resumeTimerQueues());
        }

        static final class Cut {
            private final Committed committed;
            private final ZLinkCompositeRelocationBarrier.RelocationCommit.Cut retained;

            private Cut(
                    Committed committed,
                    ZLinkCompositeRelocationBarrier.RelocationCommit.Cut retained) {
                this.committed = committed;
                this.retained = retained;
            }

            Committed committed() {
                return committed;
            }
        }
    }
}
