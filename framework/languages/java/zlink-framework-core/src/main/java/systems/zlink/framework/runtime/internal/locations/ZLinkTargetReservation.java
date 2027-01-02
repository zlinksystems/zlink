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
import java.util.function.Supplier;

/**
 * Shared target-side {@code Reserve} submission, recovery, and creation settlement rules for Actor,
 * User Spot, and Instance Spot creation (Location Runtime §7 and §7.1).
 *
 * <p>Generates one {@code reservationId} before the first write and reuses it across retries. On
 * {@code Reserve} conflict or lost response, it reads the authority record first and then the
 * creation terminal record (when the object kind carries an operation ID). On result-recording or
 * abort batch conflict, lost response, or failed recovery read, it reads authority first and then
 * the terminal record, and retries with exponential backoff (10 ms to 1 s) until the reservation
 * ends or the target owner lease/lifecycle ends.
 */
public final class ZLinkTargetReservation {
    static final long RETRY_DELAY_MILLIS = 10;
    static final long MAX_RETRY_DELAY_MILLIS = 1_000;
    private static final ZLinkStoreCancellation OPEN = () -> false;

    private ZLinkTargetReservation() {}

    static long nextRetryDelayMillis(long currentDelayMillis) {
        long clamped = Math.max(RETRY_DELAY_MILLIS, currentDelayMillis);
        return Math.min(MAX_RETRY_DELAY_MILLIS, clamped * 2);
    }

    public enum SettleOutcome {
        /** The creation result or cancellation batch was applied. */
        APPLIED,
        /** A creation terminal record was observed on recovery. */
        TERMINAL_FOUND,
        /**
         * The reservation was confirmed ended without a terminal record (or no final-result write
         * had been sent when the lease ended). Target answers {@code actorLocationStale} / {@code
         * spotMoving}.
         */
        RESERVATION_ENDED,
        /**
         * A final-result write was submitted and remained unconfirmed when the target's owner lease
         * or lifecycle ended. Target sends no reply (Location Runtime §7).
         */
        LEASE_ENDED
    }

    public record SettleResult(
            SettleOutcome outcome, byte[] terminalEnvelope, ZLinkAuthorityReadResult authority) {
        public SettleResult(SettleOutcome outcome, byte[] terminalEnvelope) {
            this(outcome, terminalEnvelope, null);
        }

        public static final SettleResult APPLIED = new SettleResult(SettleOutcome.APPLIED, null);
        public static final SettleResult RESERVATION_ENDED =
                new SettleResult(SettleOutcome.RESERVATION_ENDED, null);
        public static final SettleResult LEASE_ENDED =
                new SettleResult(SettleOutcome.LEASE_ENDED, null);

        public static SettleResult terminalFound(byte[] envelope) {
            return new SettleResult(SettleOutcome.TERMINAL_FOUND, envelope);
        }
    }

    /**
     * Internal signal telling transport dispatch to suppress the reply when the target lost its
     * owner lease or lifecycle after submitting an unconfirmed final-result write (§7).
     */
    public static final class OutcomeUnconfirmedException extends ZLinkFrameworkException {
        public OutcomeUnconfirmedException() {
            super(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Target owner lease or lifecycle ended before creation outcome was confirmed");
        }
    }

    public static CompletionStage<ZLinkObjectReserveResult> reserve(
            ZLinkLocationRepository locations,
            ZLinkUnconfirmedReservationTracker tracker,
            ZLinkObjectReservationRequest request,
            BooleanSupplier expired,
            BooleanSupplier ownsTargetLive) {
        return reserve(locations, tracker, request, expired, ownsTargetLive, () -> false);
    }

    public static CompletionStage<ZLinkObjectReserveResult> reserve(
            ZLinkLocationRepository locations,
            ZLinkUnconfirmedReservationTracker tracker,
            ZLinkObjectReservationRequest request,
            BooleanSupplier expired,
            BooleanSupplier ownsTargetLive,
            BooleanSupplier stopRetry) {
        String reservationId = UUID.randomUUID().toString();
        ZLinkUnconfirmedReservationTracker safeTracker =
                tracker == null ? ZLinkUnconfirmedReservationTracker.NOOP : tracker;
        ZLinkUnconfirmedReservationTracker.Handle tracked =
                safeTracker.track(request.authorityKey(), reservationId, request.targetOwner());
        return submitReserve(
                locations,
                tracked,
                request,
                reservationId,
                expired,
                ownsTargetLive,
                stopRetry,
                RETRY_DELAY_MILLIS,
                false);
    }

    private static CompletionStage<ZLinkObjectReserveResult> submitReserve(
            ZLinkLocationRepository locations,
            ZLinkUnconfirmedReservationTracker.Handle tracked,
            ZLinkObjectReservationRequest request,
            String reservationId,
            BooleanSupplier expired,
            BooleanSupplier ownsTargetLive,
            BooleanSupplier stopRetry,
            long delayMillis,
            boolean resubmitted) {
        if (stopRetry.getAsBoolean()) {
            tracked.finishProcessing();
            return CompletableFuture.failedFuture(
                    new java.util.concurrent.CancellationException("Reservation retry stopped"));
        }
        if (expired.getAsBoolean()) {
            tracked.finishProcessing();
            return CompletableFuture.failedFuture(ZLinkObjectCreationDeadline.exceeded(null));
        }
        if (!ownsTargetLive.getAsBoolean()) {
            tracked.finishProcessing();
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "Owner lease or target lifecycle ended before reservation"));
        }
        ZLinkUnconfirmedReservationTracker.Write write = tracked.writeSubmitted();
        if (write == null) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "Reservation cleanup has already started"));
        }
        CompletionStage<ZLinkObjectReserveResult> attempt;
        try {
            attempt =
                    locations.reserve(
                            request, () -> expired.getAsBoolean(), reservationId, stopRetry);
        } catch (RuntimeException failure) {
            return handleReserveFailure(
                    locations,
                    tracked,
                    write,
                    request,
                    reservationId,
                    expired,
                    ownsTargetLive,
                    stopRetry,
                    delayMillis,
                    failure);
        }
        return attempt.handle(
                        (result, failure) ->
                                failure == null
                                        ? handleReserveResult(
                                                locations,
                                                tracked,
                                                write,
                                                request,
                                                reservationId,
                                                expired,
                                                ownsTargetLive,
                                                stopRetry,
                                                result,
                                                resubmitted)
                                        : handleReserveFailure(
                                                locations,
                                                tracked,
                                                write,
                                                request,
                                                reservationId,
                                                expired,
                                                ownsTargetLive,
                                                stopRetry,
                                                delayMillis,
                                                unwrap(failure)))
                .thenCompose(stage -> stage);
    }

    private static CompletionStage<ZLinkObjectReserveResult> handleReserveResult(
            ZLinkLocationRepository locations,
            ZLinkUnconfirmedReservationTracker.Handle tracked,
            ZLinkUnconfirmedReservationTracker.Write write,
            ZLinkObjectReservationRequest request,
            String reservationId,
            BooleanSupplier expired,
            BooleanSupplier ownsTargetLive,
            BooleanSupplier stopRetry,
            ZLinkObjectReserveResult result,
            boolean resubmitted) {
        write.answered();
        if (resubmitted && result instanceof ZLinkPlacementCapacityExhausted) {
            tracked.finishProcessing();
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                            "An earlier reservation may still land"));
        }
        if (result instanceof ZLinkObjectReserved reserved) {
            if (expired.getAsBoolean()) {
                return abortAndFail(
                        locations,
                        tracked,
                        reserved.reservation(),
                        ZLinkObjectCreationDeadline.exceeded(null));
            }
            if (!ownsTargetLive.getAsBoolean()) {
                return abortAndFail(
                        locations,
                        tracked,
                        reserved.reservation(),
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                "Owner lease or target lifecycle changed after reservation"));
            }
            if (!tracked.tryContinue()) {
                return abortAndFail(
                        locations,
                        tracked,
                        reserved.reservation(),
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                "Reservation cleanup has already started"));
            }
            return CompletableFuture.completedFuture(result);
        }
        if (result instanceof ZLinkObjectConflict conflict) {
            return recoverAfterConflict(
                    locations,
                    tracked,
                    request,
                    reservationId,
                    expired,
                    ownsTargetLive,
                    stopRetry,
                    conflict);
        }
        tracked.finishProcessing();
        return CompletableFuture.completedFuture(result);
    }

    private static CompletionStage<ZLinkObjectReserveResult> recoverAfterConflict(
            ZLinkLocationRepository locations,
            ZLinkUnconfirmedReservationTracker.Handle tracked,
            ZLinkObjectReservationRequest request,
            String reservationId,
            BooleanSupplier expired,
            BooleanSupplier ownsTargetLive,
            BooleanSupplier stopRetry,
            ZLinkObjectConflict originalConflict) {
        if (expired.getAsBoolean()) {
            tracked.finishProcessing();
            return CompletableFuture.completedFuture(originalConflict);
        }
        // §7: read authority first, then the creation terminal record.
        return readAuthorityThenTerminal(
                        locations, request.authorityKey(), request.creationOperation(), expired)
                .thenCompose(
                        observed -> {
                            if (observed.terminal() instanceof ZLinkCreationTerminalFound found) {
                                tracked.finishProcessing();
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
                                        ownsTargetLive,
                                        stopRetry,
                                        snapshot,
                                        null);
                            }
                            tracked.finishProcessing();
                            return CompletableFuture.completedFuture(originalConflict);
                        })
                .exceptionallyCompose(
                        readFailure -> {
                            tracked.finishProcessing();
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
            ZLinkUnconfirmedReservationTracker.Write write,
            ZLinkObjectReservationRequest request,
            String reservationId,
            BooleanSupplier expired,
            BooleanSupplier ownsTargetLive,
            BooleanSupplier stopRetry,
            long delayMillis,
            Throwable failure) {
        if (!isUnanswered(failure)) {
            write.answered();
            tracked.finishProcessing();
            return CompletableFuture.failedFuture(failure);
        }
        write.unanswered();
        // Keep tracked until cleanup, creation completion, or lease end resolves it (§7, §7.1).
        if (expired.getAsBoolean()) {
            tracked.finishProcessing();
            return CompletableFuture.failedFuture(ZLinkObjectCreationDeadline.exceeded(failure));
        }
        if (stopRetry.getAsBoolean()) {
            tracked.finishProcessing();
            return CompletableFuture.failedFuture(
                    new java.util.concurrent.CancellationException("Reservation retry stopped"));
        }
        return recoverAfterUnanswered(
                locations,
                tracked,
                request,
                reservationId,
                expired,
                ownsTargetLive,
                stopRetry,
                delayMillis,
                failure);
    }

    private static CompletionStage<ZLinkObjectReserveResult> recoverAfterUnanswered(
            ZLinkLocationRepository locations,
            ZLinkUnconfirmedReservationTracker.Handle tracked,
            ZLinkObjectReservationRequest request,
            String reservationId,
            BooleanSupplier expired,
            BooleanSupplier ownsTargetLive,
            BooleanSupplier stopRetry,
            long delayMillis,
            Throwable originalFailure) {
        if (expired.getAsBoolean()) {
            tracked.finishProcessing();
            return CompletableFuture.failedFuture(
                    ZLinkObjectCreationDeadline.exceeded(originalFailure));
        }
        // §7: read authority first, then the creation terminal record.
        return readAuthorityThenTerminal(
                        locations, request.authorityKey(), request.creationOperation(), expired)
                .thenCompose(
                        observed -> {
                            if (observed.terminal() instanceof ZLinkCreationTerminalFound found) {
                                tracked.finishProcessing();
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
                                    ownsTargetLive,
                                    stopRetry,
                                    delayMillis,
                                    observed.authority(),
                                    originalFailure);
                        })
                .exceptionallyCompose(
                        readFailure -> {
                            tracked.finishProcessing();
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
            BooleanSupplier ownsTargetLive,
            BooleanSupplier stopRetry,
            long delayMillis,
            ZLinkAuthorityReadResult read,
            Throwable originalFailure) {
        if (stopRetry.getAsBoolean()) {
            tracked.finishProcessing();
            return CompletableFuture.failedFuture(
                    new java.util.concurrent.CancellationException("Reservation retry stopped"));
        }
        if (read instanceof ZLinkAuthorityMissing) {
            if (expired.getAsBoolean()) {
                tracked.finishProcessing();
                return CompletableFuture.failedFuture(
                        ZLinkObjectCreationDeadline.exceeded(originalFailure));
            }
            long nextDelay = nextRetryDelayMillis(delayMillis);
            return CompletableFuture.supplyAsync(
                            () -> null,
                            ZLinkExecutionSubmission.delayedExecutor(
                                    delayMillis, TimeUnit.MILLISECONDS))
                    .thenCompose(
                            ignored ->
                                    submitReserve(
                                            locations,
                                            tracked,
                                            request,
                                            reservationId,
                                            expired,
                                            ownsTargetLive,
                                            stopRetry,
                                            nextDelay,
                                            true));
        }
        if (!(read instanceof ZLinkAuthoritySnapshot snapshot)) {
            tracked.finishProcessing();
            return CompletableFuture.failedFuture(originalFailure);
        }
        return decideFromSnapshot(
                locations,
                tracked,
                request,
                reservationId,
                expired,
                ownsTargetLive,
                stopRetry,
                snapshot,
                originalFailure);
    }

    private static CompletionStage<ZLinkObjectReserveResult> decideFromSnapshot(
            ZLinkLocationRepository locations,
            ZLinkUnconfirmedReservationTracker.Handle tracked,
            ZLinkObjectReservationRequest request,
            String reservationId,
            BooleanSupplier expired,
            BooleanSupplier ownsTargetLive,
            BooleanSupplier stopRetry,
            ZLinkAuthoritySnapshot snapshot,
            Throwable originalFailure) {
        if (stopRetry.getAsBoolean()) {
            tracked.finishProcessing();
            return CompletableFuture.failedFuture(
                    new java.util.concurrent.CancellationException("Reservation retry stopped"));
        }
        String storedReservationId =
                snapshot.pendingCreation()
                        .map(ZLinkPendingObjectCreation::reservationId)
                        .orElse(null);
        if (reservationId.equals(storedReservationId)) {
            ZLinkObjectReservation reservation =
                    ZLinkObjectReservation.fromSnapshot(
                            request.authorityKey(), snapshot, reservationId);
            boolean ownerMatches =
                    snapshot.ownerId().equals(request.targetOwner().ownerId())
                            && snapshot.ownerLeaseGeneration()
                                    == request.targetOwner().leaseGeneration()
                            && ownsTargetLive.getAsBoolean();
            if (!expired.getAsBoolean() && ownerMatches && tracked.tryContinue()) {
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
        // Do not discard tracking if an earlier Reserve write remained unanswered (§7.1).
        tracked.finishProcessing();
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
     * On conflict, unanswered write, or failed recovery read it reads authority first and then the
     * creation terminal record; if the reservation is still owned as {@code Creating} under our
     * {@code reservationId} and the owner lease/lifecycle is still live, it backs off (10 ms to 1
     * s) and retries until the reservation ends or the target owner lease/lifecycle ends.
     */
    public static <R> CompletionStage<SettleResult> settle(
            ZLinkLocationRepository locations,
            ZLinkObjectReservation initialReservation,
            ZLinkCreationOperationIdentity operation,
            BooleanSupplier ownsLive,
            Function<ZLinkObjectReservation, CompletionStage<R>> submit,
            Predicate<R> isApplied) {
        return settle(locations, initialReservation, operation, ownsLive, null, submit, isApplied);
    }

    /**
     * @param leaseLost ends the settlement at once, also while the Store does not answer the write.
     *     Without it the loss is noticed at the next attempt.
     */
    public static <R> CompletionStage<SettleResult> settle(
            ZLinkLocationRepository locations,
            ZLinkObjectReservation initialReservation,
            ZLinkCreationOperationIdentity operation,
            BooleanSupplier ownsLive,
            CompletionStage<Void> leaseLost,
            Function<ZLinkObjectReservation, CompletionStage<R>> submit,
            Predicate<R> isApplied) {
        if (!ownsLive.getAsBoolean()) {
            return CompletableFuture.completedFuture(SettleResult.RESERVATION_ENDED);
        }
        CompletionStage<SettleResult> settled =
                settleAttempt(
                        locations,
                        initialReservation,
                        operation,
                        ownsLive,
                        submit,
                        isApplied,
                        RETRY_DELAY_MILLIS);
        if (leaseLost == null) {
            return settled;
        }
        var first = new CompletableFuture<SettleResult>();
        settled.whenComplete(
                (result, failure) -> {
                    if (failure == null) first.complete(result);
                    else first.completeExceptionally(failure);
                });
        leaseLost.thenRun(() -> first.complete(SettleResult.LEASE_ENDED));
        return first;
    }

    private static <R> CompletionStage<SettleResult> settleAttempt(
            ZLinkLocationRepository locations,
            ZLinkObjectReservation reservation,
            ZLinkCreationOperationIdentity operation,
            BooleanSupplier ownsLive,
            Function<ZLinkObjectReservation, CompletionStage<R>> submit,
            Predicate<R> isApplied,
            long delayMillis) {
        CompletionStage<R> attempt;
        try {
            attempt = submit.apply(reservation);
        } catch (RuntimeException failure) {
            attempt = CompletableFuture.failedFuture(failure);
        }
        return attempt.handle(
                        (result, failure) -> {
                            if (failure == null && isApplied.test(result)) {
                                // §7: a write confirmed after the lease ended is no answer.
                                return CompletableFuture.completedFuture(
                                        ownsLive.getAsBoolean()
                                                ? SettleResult.APPLIED
                                                : SettleResult.LEASE_ENDED);
                            }
                            if (failure != null && !isUnanswered(unwrap(failure))) {
                                return CompletableFuture.<SettleResult>failedFuture(
                                        unwrap(failure));
                            }
                            return recoverSettle(
                                    locations,
                                    reservation,
                                    operation,
                                    ownsLive,
                                    submit,
                                    isApplied,
                                    delayMillis);
                        })
                .thenCompose(stage -> stage);
    }

    private static <R> CompletionStage<SettleResult> recoverSettle(
            ZLinkLocationRepository locations,
            ZLinkObjectReservation reservation,
            ZLinkCreationOperationIdentity operation,
            BooleanSupplier ownsLive,
            Function<ZLinkObjectReservation, CompletionStage<R>> submit,
            Predicate<R> isApplied,
            long delayMillis) {
        if (!ownsLive.getAsBoolean()) {
            return CompletableFuture.completedFuture(SettleResult.LEASE_ENDED);
        }
        // §7: read authority first, then the creation terminal record.
        return readAuthorityThenTerminal(
                        locations, reservation.authorityKey(), operation, () -> false)
                .handle(
                        (observed, readFailure) -> {
                            if (readFailure != null && !isUnanswered(unwrap(readFailure))) {
                                return CompletableFuture.<SettleResult>failedFuture(
                                        unwrap(readFailure));
                            }
                            // §7: a result that this read brings after the lease ended is no
                            // answer.
                            if (!ownsLive.getAsBoolean()) {
                                return CompletableFuture.completedFuture(SettleResult.LEASE_ENDED);
                            }
                            long nextDelay = nextRetryDelayMillis(delayMillis);
                            if (readFailure != null) {
                                return retryWhileLive(
                                        ownsLive,
                                        delayMillis,
                                        () ->
                                                recoverSettle(
                                                        locations,
                                                        reservation,
                                                        operation,
                                                        ownsLive,
                                                        submit,
                                                        isApplied,
                                                        nextDelay));
                            }
                            if (observed.terminal() instanceof ZLinkCreationTerminalFound found) {
                                return CompletableFuture.completedFuture(
                                        SettleResult.terminalFound(found.terminalEnvelope()));
                            }
                            if (!(observed.authority() instanceof ZLinkAuthoritySnapshot snapshot)
                                    || !matchesOwnCreating(snapshot, reservation)) {
                                // Neither a result nor our Creating is left: it ended (§7).
                                return CompletableFuture.completedFuture(
                                        new SettleResult(
                                                SettleOutcome.RESERVATION_ENDED,
                                                null,
                                                observed.authority()));
                            }
                            ZLinkObjectReservation refreshed =
                                    ZLinkObjectReservation.fromSnapshot(
                                            reservation.authorityKey(),
                                            snapshot,
                                            reservation.reservationVersion());
                            return retryWhileLive(
                                    ownsLive,
                                    delayMillis,
                                    () ->
                                            settleAttempt(
                                                    locations, refreshed, operation, ownsLive,
                                                    submit, isApplied, nextDelay));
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

    private static CompletionStage<SettleResult> retryWhileLive(
            BooleanSupplier ownsLive,
            long delayMillis,
            Supplier<CompletionStage<SettleResult>> retry) {
        return CompletableFuture.supplyAsync(
                        ownsLive::getAsBoolean,
                        ZLinkExecutionSubmission.delayedExecutor(
                                delayMillis, TimeUnit.MILLISECONDS))
                .thenCompose(
                        live ->
                                live
                                        ? retry.get()
                                        : CompletableFuture.completedFuture(
                                                SettleResult.LEASE_ENDED));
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
                                tracked.markCreationFinished();
                            } else {
                                tracked.finishUnconfirmedCleanup();
                            }
                            return CompletableFuture.<ZLinkObjectReserveResult>failedFuture(
                                    failure);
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
