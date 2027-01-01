package systems.zlink.framework.runtime.internal.relocation;

import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/** Tracks pending relocation turn boundaries so direct host close can withdraw them once. */
public final class ZLinkPendingRelocationBoundaries {
    private final ConcurrentHashMap<Attempt<?>, Boolean> attempts = new ConcurrentHashMap<>();
    private final AtomicBoolean cancelledByDirectClose = new AtomicBoolean();
    private volatile boolean directClosing;

    public boolean isDirectClosing() {
        return directClosing;
    }

    public boolean cancelledByDirectClose() {
        return cancelledByDirectClose.get();
    }

    public <T> Attempt<T> beginAttempt() {
        var attempt = new Attempt<T>(this);
        attempts.put(attempt, Boolean.TRUE);
        if (directClosing) {
            attempt.withdraw();
        }
        return attempt;
    }

    public <T> CompletionStage<Optional<T>> track(
            ZLinkSerialExecutionQueue.RelocationBoundary boundary,
            CompletionStage<Optional<T>> sealStage) {
        Attempt<T> attempt = beginAttempt();
        attempt.addBoundary(boundary);
        return attempt.completeWith(sealStage);
    }

    public CompletionStage<Void> cancelPending() {
        directClosing = true;
        CompletableFuture<?>[] withdrawals =
                attempts.keySet().stream()
                        .map(attempt -> attempt.withdraw().toCompletableFuture())
                        .toArray(CompletableFuture[]::new);
        return withdrawals.length == 0
                ? CompletableFuture.completedFuture(null)
                : CompletableFuture.allOf(withdrawals);
    }

    public static final class Attempt<T> {
        private final ZLinkPendingRelocationBoundaries owner;
        private final CompletableFuture<Optional<T>> resultStage = new CompletableFuture<>();
        private final AtomicBoolean cancelled = new AtomicBoolean();
        private final CopyOnWriteArrayList<ZLinkSerialExecutionQueue.RelocationBoundary>
                boundaries = new CopyOnWriteArrayList<>();
        private final CopyOnWriteArrayList<ZLinkSpotCloseCallAccess.SharedBoundaryReservation>
                sharedReservations = new CopyOnWriteArrayList<>();
        private final CopyOnWriteArrayList<Supplier<CompletionStage<Boolean>>> withdrawers =
                new CopyOnWriteArrayList<>();

        private Attempt(ZLinkPendingRelocationBoundaries owner) {
            this.owner = owner;
        }

        public void addBoundary(ZLinkSerialExecutionQueue.RelocationBoundary boundary) {
            boundaries.add(boundary);
            withdrawers.add(() -> ZLinkSpotCloseCallAccess.withdrawRelocationBoundary(boundary));
            if (cancelled.get() || owner.directClosing) {
                withdraw();
            }
        }

        public void addSharedReservation(
                ZLinkSpotCloseCallAccess.SharedBoundaryReservation reservation) {
            sharedReservations.add(reservation);
            withdrawers.add(reservation.withdraw());
            reservation
                    .reserved()
                    .thenAccept(
                            map -> {
                                if (cancelled.get() && map != null && !map.isEmpty()) {
                                    map.values()
                                            .forEach(
                                                    ZLinkSerialExecutionQueue.RelocationBoundary
                                                            ::release);
                                }
                            });
            if (cancelled.get() || owner.directClosing) {
                withdraw();
            }
        }

        public CompletionStage<Optional<T>> completeWith(CompletionStage<Optional<T>> sealStage) {
            sealStage.whenComplete(
                    (seal, failure) -> {
                        if (failure != null) resultStage.completeExceptionally(failure);
                        else resultStage.complete(seal);
                    });
            return resultStage.whenComplete((seal, failure) -> owner.attempts.remove(this));
        }

        CompletionStage<Void> withdraw() {
            List<Supplier<CompletionStage<Boolean>>> snapshot = List.copyOf(withdrawers);
            if (snapshot.isEmpty()) {
                return CompletableFuture.completedFuture(null);
            }
            List<CompletableFuture<Boolean>> results = new ArrayList<>(snapshot.size());
            for (Supplier<CompletionStage<Boolean>> withdrawer : snapshot) {
                results.add(withdrawer.get().toCompletableFuture());
            }
            return CompletableFuture.allOf(results.toArray(CompletableFuture[]::new))
                    .thenCompose(
                            ignored -> {
                                boolean anyWithdrawn = false;
                                for (CompletableFuture<Boolean> result : results) {
                                    if (Boolean.TRUE.equals(result.join())) {
                                        anyWithdrawn = true;
                                    }
                                }
                                if (anyWithdrawn) {
                                    cancelled.set(true);
                                    owner.cancelledByDirectClose.set(true);
                                } else if (!cancelled.get()) {
                                    return CompletableFuture.completedFuture(null);
                                }
                                Set<ZLinkSerialExecutionQueue.RelocationBoundary> activeBoundaries =
                                        Collections.newSetFromMap(new IdentityHashMap<>());
                                activeBoundaries.addAll(boundaries);
                                for (var shared : sharedReservations) {
                                    CompletableFuture<
                                                    Map<
                                                            ZLinkSerialExecutionQueue,
                                                            ZLinkSerialExecutionQueue
                                                                    .RelocationBoundary>>
                                            reserved = shared.reserved().toCompletableFuture();
                                    if (reserved.isDone() && !reserved.isCompletedExceptionally()) {
                                        Map<
                                                        ZLinkSerialExecutionQueue,
                                                        ZLinkSerialExecutionQueue
                                                                .RelocationBoundary>
                                                map = reserved.join();
                                        if (map != null) {
                                            activeBoundaries.addAll(map.values());
                                        }
                                    }
                                }
                                activeBoundaries.forEach(
                                        ZLinkSerialExecutionQueue.RelocationBoundary::release);
                                CompletableFuture<?>[] finished =
                                        activeBoundaries.stream()
                                                .map(
                                                        boundary ->
                                                                boundary.finished()
                                                                        .toCompletableFuture())
                                                .toArray(CompletableFuture[]::new);
                                CompletionStage<Void> settled =
                                        finished.length == 0
                                                ? CompletableFuture.completedFuture(null)
                                                : CompletableFuture.allOf(finished);
                                return settled.whenComplete(
                                        (done, failure) -> resultStage.complete(Optional.empty()));
                            });
        }
    }
}
