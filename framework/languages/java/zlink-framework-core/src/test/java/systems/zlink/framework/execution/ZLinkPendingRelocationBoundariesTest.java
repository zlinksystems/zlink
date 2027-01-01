package systems.zlink.framework.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.relocation.ZLinkPendingRelocationBoundaries;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkPendingRelocationBoundariesTest {

    @Test
    void directCloseWaitsForInFlightSharedBoundaryReservation() throws Exception {
        ZLinkSerialExecutionQueue spot = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue.SharedSpotGate gate =
                new ZLinkSerialExecutionQueue.SharedSpotGate(spot);
        ZLinkPendingRelocationBoundaries pending = new ZLinkPendingRelocationBoundaries();

        CompletableFuture<Void> yielded = new CompletableFuture<>();
        CompletableFuture<Void> remote = new CompletableFuture<>();
        CompletableFuture<Void> resumed = new CompletableFuture<>();
        CompletableFuture<Void> hold = new CompletableFuture<>();
        CompletableFuture<Void> finishTurn = new CompletableFuture<>();
        CompletionStage<Void> turn =
                spot.enqueue(
                        () -> {
                            CompletionStage<Void> continuation =
                                    ZLinkSerialExecutionQueue.yieldCurrent(remote)
                                            .thenCompose(
                                                    ignored -> {
                                                        resumed.complete(null);
                                                        try {
                                                            hold.get(10, TimeUnit.SECONDS);
                                                        } catch (Exception ignoredInterrupt) {
                                                        }
                                                        return ZLinkSerialExecutionQueue
                                                                .yieldCurrent(finishTurn);
                                                    });
                            yielded.complete(null);
                            return continuation;
                        },
                        null);
        CompletableFuture<Void> reserveEntered = new CompletableFuture<>();
        CompletableFuture<Void> allowReserveFinish = new CompletableFuture<>();
        CompletableFuture<Void> withdrawSubmitted = new CompletableFuture<>();
        try {
            yielded.get(3, TimeUnit.SECONDS);
            ZLinkPendingRelocationBoundaries.Attempt<Void> attempt = pending.beginAttempt();
            CompletableFuture<Optional<ZLinkSpotCloseCallAccess.SharedBoundaryReservation>>
                    reserving =
                            CompletableFuture.supplyAsync(
                                    () ->
                                            attempt.reserveShared(
                                                    () -> {
                                                        ZLinkSpotCloseCallAccess
                                                                        .SharedBoundaryReservation
                                                                reservation =
                                                                        ZLinkSpotCloseCallAccess
                                                                                .reserveSharedSpotBoundary(
                                                                                        gate,
                                                                                        List.of(
                                                                                                spot));
                                                        reservation
                                                                .reserved()
                                                                .toCompletableFuture()
                                                                .join();
                                                        reserveEntered.complete(null);
                                                        allowReserveFinish.join();
                                                        return new ZLinkSpotCloseCallAccess
                                                                .SharedBoundaryReservation(
                                                                reservation.reserved(),
                                                                () -> {
                                                                    CompletionStage<Boolean> stage =
                                                                            reservation
                                                                                    .withdraw()
                                                                                    .get();
                                                                    withdrawSubmitted.complete(
                                                                            null);
                                                                    return stage;
                                                                });
                                                    }));

            reserveEntered.get(3, TimeUnit.SECONDS);
            remote.complete(null);
            resumed.get(3, TimeUnit.SECONDS);

            CompletableFuture<Void> cancelled = pending.cancelPending().toCompletableFuture();
            assertFalse(cancelled.isDone());

            allowReserveFinish.complete(null);
            assertTrue(reserving.get(3, TimeUnit.SECONDS).isPresent());
            withdrawSubmitted.get(3, TimeUnit.SECONDS);
            assertFalse(cancelled.isDone());

            hold.complete(null);
            cancelled.get(3, TimeUnit.SECONDS);
            assertTrue(pending.cancelledByDirectClose());
            finishTurn.complete(null);
            turn.toCompletableFuture().get(3, TimeUnit.SECONDS);

            var nextBoundary =
                    gate.reserveBoundary(List.of(spot))
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
            assertEquals(1, nextBoundary.size());
            nextBoundary.values().forEach(ZLinkSerialExecutionQueue.RelocationBoundary::release);
        } finally {
            allowReserveFinish.complete(null);
            hold.complete(null);
            finishTurn.complete(null);
            remote.complete(null);
        }
    }

    @Test
    void directCloseWaitsForInFlightStandaloneBoundaryReservation() throws Exception {
        ZLinkSerialExecutionQueue lane = new ZLinkSerialExecutionQueue();
        ZLinkPendingRelocationBoundaries pending = new ZLinkPendingRelocationBoundaries();

        CompletableFuture<Void> started = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        CompletionStage<Void> turn =
                lane.enqueue(
                        () -> {
                            started.complete(null);
                            return release;
                        },
                        null);
        CompletableFuture<Void> reserveEntered = new CompletableFuture<>();
        CompletableFuture<Void> allowReserveFinish = new CompletableFuture<>();
        try {
            started.get(3, TimeUnit.SECONDS);
            ZLinkPendingRelocationBoundaries.Attempt<Void> attempt = pending.beginAttempt();
            CompletableFuture<Optional<ZLinkSerialExecutionQueue.RelocationBoundary>> reserving =
                    CompletableFuture.supplyAsync(
                            () ->
                                    attempt.reserveBoundary(
                                            () -> {
                                                Optional<
                                                                ZLinkSerialExecutionQueue
                                                                        .RelocationBoundary>
                                                        boundary =
                                                                lane
                                                                        .reserveRelocationTurnBoundary();
                                                reserveEntered.complete(null);
                                                allowReserveFinish.join();
                                                return boundary;
                                            }));

            reserveEntered.get(3, TimeUnit.SECONDS);
            CompletableFuture<Void> cancelled = pending.cancelPending().toCompletableFuture();
            assertFalse(cancelled.isDone());

            allowReserveFinish.complete(null);
            assertTrue(reserving.get(3, TimeUnit.SECONDS).isPresent());
            cancelled.get(3, TimeUnit.SECONDS);
            assertTrue(pending.cancelledByDirectClose());

            CompletableFuture<Void> followUp = new CompletableFuture<>();
            lane.enqueue(
                    () -> {
                        followUp.complete(null);
                        return CompletableFuture.completedFuture(null);
                    },
                    null);
            release.complete(null);
            turn.toCompletableFuture().get(3, TimeUnit.SECONDS);
            followUp.get(3, TimeUnit.SECONDS);
        } finally {
            allowReserveFinish.complete(null);
            release.complete(null);
        }
    }

    @Test
    void directCloseRejectsNewBoundaryReservationWithoutLeavingBoundary() throws Exception {
        ZLinkSerialExecutionQueue lane = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue spot = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue.SharedSpotGate gate =
                new ZLinkSerialExecutionQueue.SharedSpotGate(spot);
        ZLinkPendingRelocationBoundaries pending = new ZLinkPendingRelocationBoundaries();

        pending.cancelPending().toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertFalse(pending.cancelledByDirectClose());

        AtomicInteger reserveCalls = new AtomicInteger();
        ZLinkPendingRelocationBoundaries.Attempt<Void> attempt = pending.beginAttempt();
        assertTrue(pending.cancelledByDirectClose());
        assertTrue(
                attempt.reserveBoundary(
                                () -> {
                                    reserveCalls.incrementAndGet();
                                    return lane.reserveRelocationTurnBoundary();
                                })
                        .isEmpty());
        assertTrue(
                attempt.reserveShared(
                                () -> {
                                    reserveCalls.incrementAndGet();
                                    return ZLinkSpotCloseCallAccess.reserveSharedSpotBoundary(
                                            gate, List.of(spot));
                                })
                        .isEmpty());
        assertEquals(0, reserveCalls.get());

        CompletableFuture<Void> laneRan = new CompletableFuture<>();
        lane.enqueue(
                () -> {
                    laneRan.complete(null);
                    return CompletableFuture.completedFuture(null);
                },
                null);
        CompletableFuture<Void> spotRan = new CompletableFuture<>();
        spot.enqueue(
                () -> {
                    spotRan.complete(null);
                    return CompletableFuture.completedFuture(null);
                },
                null);
        laneRan.get(3, TimeUnit.SECONDS);
        spotRan.get(3, TimeUnit.SECONDS);
    }

    @Test
    void directCloseSettlesWhenBoundaryReservationThrows() throws Exception {
        ZLinkPendingRelocationBoundaries pending = new ZLinkPendingRelocationBoundaries();
        ZLinkPendingRelocationBoundaries.Attempt<Void> attempt = pending.beginAttempt();

        CompletableFuture<Void> reserveEntered = new CompletableFuture<>();
        CompletableFuture<Void> allowThrow = new CompletableFuture<>();
        CompletableFuture<Optional<ZLinkSerialExecutionQueue.RelocationBoundary>> reserving =
                CompletableFuture.supplyAsync(
                        () ->
                                attempt.reserveBoundary(
                                        () -> {
                                            reserveEntered.complete(null);
                                            allowThrow.join();
                                            throw new IllegalStateException("reserve failed");
                                        }));

        try {
            reserveEntered.get(3, TimeUnit.SECONDS);
            CompletableFuture<Void> cancelled = pending.cancelPending().toCompletableFuture();
            assertFalse(cancelled.isDone());

            allowThrow.complete(null);
            assertThrows(Exception.class, () -> reserving.get(3, TimeUnit.SECONDS));
            cancelled.get(3, TimeUnit.SECONDS);
        } finally {
            allowThrow.complete(null);
        }
    }
}
