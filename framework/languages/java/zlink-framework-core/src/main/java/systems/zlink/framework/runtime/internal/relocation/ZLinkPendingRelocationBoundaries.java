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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/** Tracks pending relocation turn boundaries so direct host close can withdraw them once. */
public final class ZLinkPendingRelocationBoundaries {
    private final Object lock = new Object();
    private final Set<Attempt<?>> attempts = Collections.newSetFromMap(new IdentityHashMap<>());
    private final AtomicBoolean cancelledByDirectClose = new AtomicBoolean();
    private boolean directClosing;

    public boolean cancelledByDirectClose() {
        return cancelledByDirectClose.get();
    }

    public boolean hasPendingReservation() {
        synchronized (lock) {
            for (Attempt<?> attempt : attempts) {
                if (!attempt.withdrawers.isEmpty()) {
                    return true;
                }
            }
            return false;
        }
    }

    public <T> Attempt<T> beginAttempt() {
        var attempt = new Attempt<T>(this);
        boolean closing;
        synchronized (lock) {
            closing = directClosing;
            if (!closing) {
                attempts.add(attempt);
            }
        }
        if (closing) {
            attempt.markCancelledBeforeReserve();
        }
        return attempt;
    }

    public <T> CompletionStage<Optional<T>> reserveAndTrack(
            Supplier<Optional<ZLinkSerialExecutionQueue.RelocationBoundary>> reservation,
            Function<ZLinkSerialExecutionQueue.RelocationBoundary, CompletionStage<Optional<T>>>
                    sealStage) {
        Attempt<T> attempt = beginAttempt();
        Optional<ZLinkSerialExecutionQueue.RelocationBoundary> reserved;
        try {
            reserved = attempt.reserveBoundary(reservation);
        } catch (RuntimeException | Error failure) {
            removeAttempt(attempt);
            throw failure;
        }
        if (reserved.isEmpty()) {
            return attempt.completeWith(CompletableFuture.completedFuture(Optional.empty()));
        }
        return attempt.completeWith(sealStage.apply(reserved.orElseThrow()));
    }

    public CompletionStage<Void> cancelPending() {
        List<Attempt<?>> snapshot;
        synchronized (lock) {
            directClosing = true;
            snapshot = List.copyOf(attempts);
        }
        if (snapshot.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<?>[] withdrawals =
                snapshot.stream()
                        .map(attempt -> attempt.withdraw().toCompletableFuture())
                        .toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(withdrawals);
    }

    private void removeAttempt(Attempt<?> attempt) {
        synchronized (lock) {
            attempts.remove(attempt);
        }
    }

    public static final class Attempt<T> {
        private final ZLinkPendingRelocationBoundaries owner;
        private final CompletableFuture<Optional<T>> resultStage = new CompletableFuture<>();
        private final AtomicBoolean cancelled = new AtomicBoolean();
        private final List<ZLinkSerialExecutionQueue.RelocationBoundary> boundaries =
                new ArrayList<>();
        private final List<ZLinkSpotCloseCallAccess.SharedBoundaryReservation> sharedReservations =
                new ArrayList<>();
        private final List<Supplier<CompletionStage<Boolean>>> withdrawers = new ArrayList<>();
        private final Set<CompletableFuture<Void>> inFlightReservations =
                Collections.newSetFromMap(new IdentityHashMap<>());

        private Attempt(ZLinkPendingRelocationBoundaries owner) {
            this.owner = owner;
        }

        public Optional<ZLinkSerialExecutionQueue.RelocationBoundary> reserveBoundary(
                Supplier<Optional<ZLinkSerialExecutionQueue.RelocationBoundary>> reservation) {
            return reserve(
                    reservation,
                    boundary -> {
                        boundaries.add(boundary);
                        withdrawers.add(
                                () ->
                                        ZLinkSpotCloseCallAccess.withdrawRelocationBoundary(
                                                boundary));
                    },
                    boundary -> {});
        }

        public Optional<ZLinkSpotCloseCallAccess.SharedBoundaryReservation> reserveShared(
                Supplier<ZLinkSpotCloseCallAccess.SharedBoundaryReservation> reservation) {
            return reserve(
                    () -> Optional.ofNullable(reservation.get()),
                    shared -> {
                        sharedReservations.add(shared);
                        withdrawers.add(shared.withdraw());
                    },
                    shared ->
                            shared.reserved()
                                    .thenAccept(
                                            map -> {
                                                if (cancelled.get()
                                                        && map != null
                                                        && !map.isEmpty()) {
                                                    map.values()
                                                            .forEach(
                                                                    ZLinkSerialExecutionQueue
                                                                                    .RelocationBoundary
                                                                            ::release);
                                                }
                                            }));
        }

        private <R> Optional<R> reserve(
                Supplier<Optional<R>> reservation,
                Consumer<R> registerLocked,
                Consumer<R> afterRegister) {
            CompletableFuture<Void> inFlight = new CompletableFuture<>();
            boolean rejected;
            synchronized (owner.lock) {
                rejected = owner.directClosing || cancelled.get();
                if (!rejected) {
                    inFlightReservations.add(inFlight);
                }
            }
            if (rejected) {
                markCancelledBeforeReserve();
                return Optional.empty();
            }
            try {
                Optional<R> reserved = reservation.get();
                if (reserved.isPresent()) {
                    R value = reserved.orElseThrow();
                    synchronized (owner.lock) {
                        registerLocked.accept(value);
                    }
                    afterRegister.accept(value);
                }
                return reserved;
            } finally {
                synchronized (owner.lock) {
                    inFlightReservations.remove(inFlight);
                }
                inFlight.complete(null);
            }
        }

        private void markCancelledBeforeReserve() {
            cancelled.set(true);
            owner.cancelledByDirectClose.set(true);
            resultStage.complete(Optional.empty());
        }

        public CompletionStage<Optional<T>> completeWith(CompletionStage<Optional<T>> sealStage) {
            sealStage.whenComplete(
                    (seal, failure) -> {
                        if (failure != null) resultStage.completeExceptionally(failure);
                        else resultStage.complete(seal);
                    });
            return resultStage.whenComplete((seal, failure) -> owner.removeAttempt(this));
        }

        CompletionStage<Void> withdraw() {
            List<CompletableFuture<Void>> inFlight;
            synchronized (owner.lock) {
                inFlight = List.copyOf(inFlightReservations);
            }
            CompletionStage<Void> ready =
                    inFlight.isEmpty()
                            ? CompletableFuture.completedFuture(null)
                            : CompletableFuture.allOf(inFlight.toArray(CompletableFuture[]::new));
            return ready.thenCompose(ignored -> withdrawRegistered());
        }

        private CompletionStage<Void> withdrawRegistered() {
            List<Supplier<CompletionStage<Boolean>>> snapshot;
            synchronized (owner.lock) {
                snapshot = List.copyOf(withdrawers);
            }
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
                                List<ZLinkSerialExecutionQueue.RelocationBoundary> boundarySnapshot;
                                List<ZLinkSpotCloseCallAccess.SharedBoundaryReservation>
                                        sharedSnapshot;
                                synchronized (owner.lock) {
                                    boundarySnapshot = List.copyOf(boundaries);
                                    sharedSnapshot = List.copyOf(sharedReservations);
                                }
                                Set<ZLinkSerialExecutionQueue.RelocationBoundary> activeBoundaries =
                                        Collections.newSetFromMap(new IdentityHashMap<>());
                                activeBoundaries.addAll(boundarySnapshot);
                                for (var shared : sharedSnapshot) {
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
