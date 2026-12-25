/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Shared target-side {@code Reserve} submission, recovery, and creation settlement rules for Actor,
 * User Spot, and Instance Spot creation (Location Runtime §7 and §7.1).
 *
 * <p>Generates one {@code reservationId} before the first write and reuses it across retries. On
 * {@code Reserve} conflict or lost response, it reads the authority record first and then the
 * creation terminal record (when the object kind carries an operation ID). On result-recording or
 * abort batch conflict or lost response, it reads authority first and then the terminal record, and
 * retries the already-decided result with a fresh reservation snapshot and backoff delay without a
 * deadline until the reservation ends or the target owner lease/lifecycle ends.
 */
public final class ZLinkTargetReservation {
    static final long RETRY_DELAY_MILLIS = 10;
    private static final ZLinkStoreCancellation OPEN = () -> false;

    private ZLinkTargetReservation() {}

    public enum SettleOutcome {
        APPLIED,
        TERMINAL_FOUND,
        STALE
    }

    public record SettleResult(SettleOutcome outcome, byte[] terminalEnvelope) {
        public static final SettleResult APPLIED = new SettleResult(SettleOutcome.APPLIED, null);
        public static final SettleResult STALE = new SettleResult(SettleOutcome.STALE, null);

        public static SettleResult terminalFound(byte[] envelope) {
            return new SettleResult(SettleOutcome.TERMINAL_FOUND, envelope);
        }
    }

    public static CompletionStage<ZLinkObjectReserveResult> reserve(
            ZLinkLocationRepository locations,
            ZLinkUnconfirmedReservationTracker tracker,
            ZLinkObjectReservationRequest request,
            BooleanSupplier expired,
            Predicate<ZLinkAuthoritySnapshot> ownsLive) {
        String reservationId = UUID.randomUUID().toString();
        ZLinkUnconfirmedReservationTracker safeTracker =
                tracker == null ? ZLinkUnconfirmedReservationTracker.NOOP : tracker;
        ZLinkUnconfirmedReservationTracker.Handle tracked =
                safeTracker.track(request.authorityKey(), reservationId, request.targetOwner());
        return submitReserve(locations, tracked, request, reservationId, expired, ownsLive);
    }

    private static CompletionStage<ZLinkObjectReserveResult> submitReserve(
            ZLinkLocationRepository locations,
            ZLinkUnconfirmedReservationTracker.Handle tracked,
            ZLinkObjectReservationRequest request,
            String reservationId,
            BooleanSupplier expired,
            Predicate<ZLinkAuthoritySnapshot> ownsLive) {
        if (expired.getAsBoolean()) {
            return CompletableFuture.failedFuture(ZLinkObjectCreationDeadline.exceeded(null));
        }
        tracked.writeSubmitted();
        CompletionStage<ZLinkObjectReserveResult> attempt;
        try {
            attempt = locations.reserve(request, () -> expired.getAsBoolean(), reservationId);
        } catch (RuntimeException failure) {
            tracked.writeReturned();
            return handleReserveFailure(
                    locations, tracked, request, reservationId, expired, ownsLive, failure);
        }
        return attempt.handle(
                        (result, failure) ->
                                failure == null
                                        ? handleReserveResult(
                                                locations,
                                                tracked,
                                                request,
                                                reservationId,
                                                expired,
                                                ownsLive,
                                                result)
                                        : handleReserveFailure(
                                                locations,
                                                tracked,
                                                request,
                                                reservationId,
                                                expired,
                                                ownsLive,
                                                unwrap(failure)))
                .thenCompose(stage -> stage);
    }

    private static CompletionStage<ZLinkObjectReserveResult> handleReserveResult(
            ZLinkLocationRepository locations,
            ZLinkUnconfirmedReservationTracker.Handle tracked,
            ZLinkObjectReservationRequest request,
            String reservationId,
            BooleanSupplier expired,
            Predicate<ZLinkAuthoritySnapshot> ownsLive,
            ZLinkObjectReserveResult result) {
        tracked.writeReturned();
        if (result instanceof ZLinkObjectReserved reserved && expired.getAsBoolean()) {
            return abortAndFail(
                    locations,
                    tracked,
                    reserved.reservation(),
                    ZLinkObjectCreationDeadline.exceeded(null));
        }
        if (result instanceof ZLinkObjectConflict conflict) {
            return recoverAfterConflict(
                    locations, tracked, request, reservationId, expired, ownsLive, conflict);
        }
        tracked.settled();
        return CompletableFuture.completedFuture(result);
    }

    private static CompletionStage<ZLinkObjectReserveResult> recoverAfterConflict(
            ZLinkLocationRepository locations,
            ZLinkUnconfirmedReservationTracker.Handle tracked,
            ZLinkObjectReservationRequest request,
            String reservationId,
            BooleanSupplier expired,
            Predicate<ZLinkAuthoritySnapshot> ownsLive,
            ZLinkObjectConflict originalConflict) {
        if (expired.getAsBoolean()) {
            tracked.settled();
            return CompletableFuture.completedFuture(originalConflict);
        }
        // §7: read authority first, then the creation terminal record.
        return readAuthorityThenTerminal(locations, request.authorityKey(), request.creationOperation(), expired)
                .thenCompose(
                        observed -> {
                            if (observed.terminal() instanceof ZLinkCreationTerminalFound found) {
                                tracked.settled();
                                return CompletableFuture.completedFuture(
                                        new ZLinkObjectOperationCompleted(
                                                found.terminalEnvelope()));
                            }
                            if (observed.authority() instanceof ZLinkAuthoritySnapshot snapshot) {
                                return decideFromSnapshot(
                                        locations,
                                        tracked,
                                        request,
                                        reservationId,
                                        expired,
                                        ownsLive,
                                        snapshot,
                                        null);
                            }
                            tracked.settled();
                            return CompletableFuture.completedFuture(originalConflict);
                        })
                .exceptionallyCompose(
                        readFailure -> {
                            Throwable cause = unwrap(readFailure);
                            if (expired.getAsBoolean()) {
                                return CompletableFuture.failedFuture(
                                        ZLinkObjectCreationDeadline.exceeded(cause));
                            }
                            return CompletableFuture.failedFuture(cause);
                        });
    }

    private static CompletionStage<ZLinkObjectReserveResult> handleReserveFailure(
            ZLinkLocationRepository locations,
            ZLinkUnconfirmedReservationTracker.Handle tracked,
            ZLinkObjectReservationRequest request,
            String reservationId,
            BooleanSupplier expired,
            Predicate<ZLinkAuthoritySnapshot> ownsLive,
            Throwable failure) {
        tracked.writeReturned();
        if (!isUnanswered(failure)) {
            tracked.settled();
            return CompletableFuture.failedFuture(failure);
        }
        // Leave tracked until a renewal confirms cleanup or a later read settles it.
        if (expired.getAsBoolean()) {
            return CompletableFuture.failedFuture(
                    ZLinkObjectCreationDeadline.exceeded(failure));
        }
        return recoverAfterUnanswered(
                locations, tracked, request, reservationId, expired, ownsLive, failure);
    }

    private static CompletionStage<ZLinkObjectReserveResult> recoverAfterUnanswered(
            ZLinkLocationRepository locations,
            ZLinkUnconfirmedReservationTracker.Handle tracked,
            ZLinkObjectReservationRequest request,
            String reservationId,
            BooleanSupplier expired,
            Predicate<ZLinkAuthoritySnapshot> ownsLive,
            Throwable originalFailure) {
        if (expired.getAsBoolean()) {
            return CompletableFuture.failedFuture(
                    ZLinkObjectCreationDeadline.exceeded(originalFailure));
        }
        // §7: read authority first, then the creation terminal record.
        return readAuthorityThenTerminal(locations, request.authorityKey(), request.creationOperation(), expired)
                .thenCompose(
                        observed -> {
                            if (observed.terminal() instanceof ZLinkCreationTerminalFound found) {
                                tracked.settled();
                                return CompletableFuture.completedFuture(
                                        new ZLinkObjectOperationCompleted(
                                                found.terminalEnvelope()));
                            }
                            return decideFromAuthority(
                                    locations,
                                    tracked,
                                    request,
                                    reservationId,
                                    expired,
                                    ownsLive,
                                    observed.authority(),
                                    originalFailure);
                        })
                .exceptionallyCompose(
                        readFailure -> {
                            Throwable cause = unwrap(readFailure);
                            if (expired.getAsBoolean()) {
                                return CompletableFuture.failedFuture(
                                        ZLinkObjectCreationDeadline.exceeded(cause));
                            }
                            return CompletableFuture.failedFuture(cause);
                        });
    }

    private static CompletionStage<ZLinkObjectReserveResult> decideFromAuthority(
            ZLinkLocationRepository locations,
            ZLinkUnconfirmedReservationTracker.Handle tracked,
            ZLinkObjectReservationRequest request,
            String reservationId,
            BooleanSupplier expired,
            Predicate<ZLinkAuthoritySnapshot> ownsLive,
            ZLinkAuthorityReadResult read,
            Throwable originalFailure) {
        if (read instanceof ZLinkAuthorityMissing) {
            if (expired.getAsBoolean()) {
                return CompletableFuture.failedFuture(
                        ZLinkObjectCreationDeadline.exceeded(originalFailure));
            }
            return submitReserve(locations, tracked, request, reservationId, expired, ownsLive);
        }
        if (!(read instanceof ZLinkAuthoritySnapshot snapshot)) {
            return CompletableFuture.failedFuture(originalFailure);
        }
        return decideFromSnapshot(
                locations,
                tracked,
                request,
                reservationId,
                expired,
                ownsLive,
                snapshot,
                originalFailure);
    }

    private static CompletionStage<ZLinkObjectReserveResult> decideFromSnapshot(
            ZLinkLocationRepository locations,
            ZLinkUnconfirmedReservationTracker.Handle tracked,
            ZLinkObjectReservationRequest request,
            String reservationId,
            BooleanSupplier expired,
            Predicate<ZLinkAuthoritySnapshot> ownsLive,
            ZLinkAuthoritySnapshot snapshot,
            Throwable originalFailure) {
        String storedReservationId =
                snapshot.pendingCreation()
                        .map(ZLinkPendingObjectCreation::reservationId)
                        .orElse(null);
        if (reservationId.equals(storedReservationId)) {
            ZLinkObjectReservation reservation =
                    ZLinkObjectReservation.fromSnapshot(
                            request.authorityKey(), snapshot, reservationId);
            if (!expired.getAsBoolean() && ownsLive.test(snapshot)) {
                tracked.settled();
                return CompletableFuture.completedFuture(new ZLinkObjectReserved(reservation));
            }
            Throwable failure =
                    expired.getAsBoolean()
                            ? ZLinkObjectCreationDeadline.exceeded(originalFailure)
                            : new ZLinkFrameworkException(
                                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                                    "Owner lease or target lifecycle changed after reservation");
            return abortAndFail(locations, tracked, reservation, failure);
        }
        // Another record occupies the key, so our Missing-conditioned Reserve can never apply.
        tracked.settled();
        var allocation = snapshot.allocation();
        if (allocation.objectKind() != request.objectKind()
                || !allocation.stableType().equals(request.stableType())) {
            return CompletableFuture.completedFuture(new ZLinkObjectTypeMismatch(snapshot));
        }
        if (allocation.state() == ZLinkPlacementAllocationState.ACTIVE) {
            return CompletableFuture.completedFuture(new ZLinkObjectAlreadyExists(snapshot));
        }
        return CompletableFuture.completedFuture(new ZLinkObjectConflict(snapshot));
    }

    /**
     * Submits a creation result-recording or cancellation batch without an operation deadline (§7).
     * On conflict or unanswered failure it reads authority first and then the creation terminal
     * record; if the reservation is still owned as {@code Creating} under our {@code reservationId}
     * and the owner lease/lifecycle is still live, it waits briefly and resubmits the exact
     * already-decided write with the refreshed reservation snapshot.
     */
    public static <R> CompletionStage<SettleResult> settle(
            ZLinkLocationRepository locations,
            ZLinkObjectReservation initialReservation,
            ZLinkCreationOperationIdentity operation,
            BooleanSupplier ownsLive,
            Function<ZLinkObjectReservation, CompletionStage<R>> submit,
            Predicate<R> isApplied) {
        return settleAttempt(locations, initialReservation, operation, ownsLive, submit, isApplied);
    }

    private static <R> CompletionStage<SettleResult> settleAttempt(
            ZLinkLocationRepository locations,
            ZLinkObjectReservation reservation,
            ZLinkCreationOperationIdentity operation,
            BooleanSupplier ownsLive,
            Function<ZLinkObjectReservation, CompletionStage<R>> submit,
            Predicate<R> isApplied) {
        if (!ownsLive.getAsBoolean()) {
            return CompletableFuture.completedFuture(SettleResult.STALE);
        }
        CompletionStage<R> attempt;
        try {
            attempt = submit.apply(reservation);
        } catch (RuntimeException failure) {
            if (!isUnanswered(failure)) {
                return CompletableFuture.failedFuture(failure);
            }
            return recoverSettle(locations, reservation, operation, ownsLive, submit, isApplied);
        }
        return attempt.handle(
                        (result, failure) -> {
                            if (failure == null) {
                                if (result != null && isApplied.test(result)) {
                                    return CompletableFuture.completedFuture(SettleResult.APPLIED);
                                }
                                return recoverSettle(
                                        locations,
                                        reservation,
                                        operation,
                                        ownsLive,
                                        submit,
                                        isApplied);
                            }
                            Throwable cause = unwrap(failure);
                            if (!isUnanswered(cause)) {
                                return CompletableFuture.<SettleResult>failedFuture(cause);
                            }
                            return recoverSettle(
                                    locations,
                                    reservation,
                                    operation,
                                    ownsLive,
                                    submit,
                                    isApplied);
                        })
                .thenCompose(stage -> stage);
    }

    private static <R> CompletionStage<SettleResult> recoverSettle(
            ZLinkLocationRepository locations,
            ZLinkObjectReservation reservation,
            ZLinkCreationOperationIdentity operation,
            BooleanSupplier ownsLive,
            Function<ZLinkObjectReservation, CompletionStage<R>> submit,
            Predicate<R> isApplied) {
        if (!ownsLive.getAsBoolean()) {
            return CompletableFuture.completedFuture(SettleResult.STALE);
        }
        // §7: read authority first, then the creation terminal record.
        return readAuthorityThenTerminal(locations, reservation.authorityKey(), operation, () -> false)
                .handle(
                        (observed, readFailure) -> {
                            if (readFailure != null) {
                                // Store cannot answer the authority/terminal read (e.g. outage):
                                // surface the failure so the caller tracks the reservation for
                                // renewal cleanup instead of spinning while the Store is down.
                                return CompletableFuture.<SettleResult>failedFuture(
                                        unwrap(readFailure));
                            }
                            if (observed.terminal() instanceof ZLinkCreationTerminalFound found) {
                                return CompletableFuture.completedFuture(
                                        SettleResult.terminalFound(found.terminalEnvelope()));
                            }
                            if (observed.authority() instanceof ZLinkAuthoritySnapshot snapshot
                                    && matchesOwnCreating(snapshot, reservation)
                                    && ownsLive.getAsBoolean()) {
                                ZLinkObjectReservation refreshed =
                                        ZLinkObjectReservation.fromSnapshot(
                                                reservation.authorityKey(),
                                                snapshot,
                                                reservation.reservationVersion());
                                return delayWhileLive(ownsLive)
                                        .thenCompose(
                                                live ->
                                                        live
                                                                ? settleAttempt(
                                                                        locations,
                                                                        refreshed,
                                                                        operation,
                                                                        ownsLive,
                                                                        submit,
                                                                        isApplied)
                                                                : CompletableFuture.completedFuture(
                                                                        SettleResult.STALE));
                            }
                            return CompletableFuture.completedFuture(SettleResult.STALE);
                        })
                .thenCompose(stage -> stage);
    }

    private static boolean matchesOwnCreating(
            ZLinkAuthoritySnapshot snapshot, ZLinkObjectReservation reservation) {
        return snapshot.objectGeneration() == reservation.objectGeneration()
                && snapshot.authorityOwnerGeneration() == reservation.authorityOwnerGeneration()
                && snapshot.ownerId().equals(reservation.targetOwner().ownerId())
                && snapshot.ownerLeaseGeneration() == reservation.targetOwner().leaseGeneration()
                && snapshot.pendingCreation()
                        .map(ZLinkPendingObjectCreation::reservationId)
                        .filter(reservation.reservationVersion()::equals)
                        .isPresent();
    }

    private static CompletionStage<Boolean> delayWhileLive(BooleanSupplier ownsLive) {
        if (!ownsLive.getAsBoolean()) {
            return CompletableFuture.completedFuture(false);
        }
        return CompletableFuture.supplyAsync(
                ownsLive::getAsBoolean,
                ZLinkExecutionSubmission.delayedExecutor(
                        RETRY_DELAY_MILLIS, TimeUnit.MILLISECONDS));
    }

    private record ObservedState(
            ZLinkAuthorityReadResult authority, ZLinkCreationTerminalReadResult terminal) {}

    private static CompletionStage<ObservedState> readAuthorityThenTerminal(
            ZLinkLocationRepository locations,
            String authorityKey,
            ZLinkCreationOperationIdentity operation,
            BooleanSupplier expired) {
        return locations
                .read(authorityKey, () -> expired.getAsBoolean())
                .thenCompose(
                        authority ->
                                operation == null
                                        ? CompletableFuture.completedFuture(
                                                new ObservedState(
                                                        authority,
                                                        new ZLinkCreationTerminalMissing()))
                                        : locations
                                                .readCreationTerminal(
                                                        operation, () -> expired.getAsBoolean())
                                                .thenApply(
                                                        terminal ->
                                                                new ObservedState(
                                                                        authority, terminal)));
    }

    private static CompletionStage<ZLinkObjectReserveResult> abortAndFail(
            ZLinkLocationRepository locations,
            ZLinkUnconfirmedReservationTracker.Handle tracked,
            ZLinkObjectReservation reservation,
            Throwable failure) {
        return locations
                .abort(reservation, OPEN)
                .handle(
                        (aborted, abortFailure) -> {
                            if (abortFailure == null && aborted != ZLinkObjectAbortResult.STALE) {
                                tracked.settled();
                            }
                            return CompletableFuture.<ZLinkObjectReserveResult>failedFuture(failure);
                        })
                .thenCompose(stage -> stage);
    }

    static boolean isUnanswered(Throwable failure) {
        Throwable cause = unwrap(failure);
        if (cause instanceof IllegalArgumentException || cause instanceof NullPointerException) {
            return false;
        }
        if (cause instanceof ZLinkFrameworkException framework) {
            return framework.kind() != ZLinkFrameworkErrorKind.DATA_LOST
                    && framework.kind() != ZLinkFrameworkErrorKind.TYPE_MISMATCH
                    && framework.kind() != ZLinkFrameworkErrorKind.INVALID_OPERATION
                    && framework.kind() != ZLinkFrameworkErrorKind.PROTOCOL_ERROR;
        }
        return !(cause instanceof Error);
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }
}
