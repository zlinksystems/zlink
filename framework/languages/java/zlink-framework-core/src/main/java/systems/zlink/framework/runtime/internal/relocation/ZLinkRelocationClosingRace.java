package systems.zlink.framework.runtime.internal.relocation;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Single decision owner for ordering an object's {@code Closing} CAS against host relocation seal
 * across Actor, User Spot, and Instance Spot units (spec 05-host-relocation-flow §12).
 */
public final class ZLinkRelocationClosingRace {
    private static final ZLinkServiceAuthorityPayloadCodec SPOT_AUTHORITIES =
            new ZLinkServiceAuthorityPayloadCodec();

    private ZLinkRelocationClosingRace() {}

    /**
     * Signals that a {@code Closing} CAS failed and the follow-up authority read also failed, so
     * whether the commit took effect is genuinely unknown.
     */
    public static class UncertainCommitFailure extends RuntimeException {
        public UncertainCommitFailure(Throwable writeFailure, Throwable readFailure) {
            super("Closing authority commit could not be confirmed", writeFailure);
            addSuppressed(readFailure);
        }
    }

    public static boolean isUncertainCommit(Throwable failure) {
        Throwable current = failure;
        while (current != null) {
            if (current instanceof UncertainCommitFailure) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    /** Marks a failure that happened while restoring the source and must not be swallowed. */
    public static class SourceReleaseFailure extends RuntimeException {
        public SourceReleaseFailure(Throwable cause) {
            super(cause);
        }
    }

    /** Outcome of re-reading Store authority after an uncertain {@code Closing} commit. */
    public enum UncertainClosingOutcome {
        /** Authority is {@code Closing} (or already removed when missing is allowed). */
        CLOSING,
        /** Authority is still {@code Ready} for the same incarnation. */
        READY,
        /** Re-read failed or authority matched neither state; keep sealed and retry later. */
        STILL_UNCERTAIN
    }

    /** Classification and matched Store snapshot from re-reading an uncertain {@code Closing}. */
    public record UncertainClosingResolution(
            UncertainClosingOutcome outcome, ZLinkAuthoritySnapshot snapshot) {}

    /**
     * True when {@code current} shows that this exact incarnation is already {@code Closing} or
     * removed after closing on the local owner.
     */
    public static boolean isClosingOrMissing(
            ZLinkPlacementObjectKind kind,
            String id,
            long objectGeneration,
            String meshName,
            RoutingId localNodeRid,
            long localNodeGeneration,
            boolean allowMissing,
            Predicate<ZLinkAuthoritySnapshot> extraMatch,
            ZLinkAuthorityReadResult current) {
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(meshName, "meshName");
        Objects.requireNonNull(localNodeRid, "localNodeRid");
        Objects.requireNonNull(extraMatch, "extraMatch");
        if (current instanceof ZLinkAuthorityMissing) {
            return allowMissing;
        }
        if (!(current instanceof ZLinkAuthoritySnapshot snapshot)
                || !matchesIncarnation(
                        kind,
                        objectGeneration,
                        meshName,
                        localNodeRid,
                        localNodeGeneration,
                        extraMatch,
                        snapshot)) {
            return false;
        }
        if (kind == ZLinkPlacementObjectKind.ACTOR) {
            return snapshot.actorClosing();
        }
        return SPOT_AUTHORITIES
                        .decode(snapshot.payload())
                        .map(authority -> authority.state())
                        .orElse(null)
                == ZLinkServiceAuthorityPayloadCodec.State.CLOSING;
    }

    /**
     * Checks the relocation close race. A Closing record for another incarnation is an unavailable
     * relocation fence; ordinary authority mismatch remains the operation's original failure.
     */
    public static boolean isClosingOrMissingForRelocation(
            ZLinkPlacementObjectKind kind,
            String id,
            long objectGeneration,
            String meshName,
            RoutingId localNodeRid,
            long localNodeGeneration,
            boolean allowMissing,
            Predicate<ZLinkAuthoritySnapshot> extraMatch,
            ZLinkAuthorityReadResult current) {
        if (current instanceof ZLinkAuthoritySnapshot snapshot
                && isClosingState(kind, snapshot)
                && !matchesIncarnation(
                        kind,
                        objectGeneration,
                        meshName,
                        localNodeRid,
                        localNodeGeneration,
                        ignored -> true,
                        snapshot)) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Closing authority does not match the local incarnation.");
        }
        return isClosingOrMissing(
                kind,
                id,
                objectGeneration,
                meshName,
                localNodeRid,
                localNodeGeneration,
                allowMissing,
                extraMatch,
                current);
    }

    private static boolean isClosingState(
            ZLinkPlacementObjectKind kind, ZLinkAuthoritySnapshot snapshot) {
        if (kind == ZLinkPlacementObjectKind.ACTOR) return snapshot.actorClosing();
        return SPOT_AUTHORITIES
                        .decode(snapshot.payload())
                        .map(authority -> authority.state())
                        .orElse(null)
                == ZLinkServiceAuthorityPayloadCodec.State.CLOSING;
    }

    /**
     * True when {@code current} shows that this exact incarnation is still {@code Ready} (not
     * {@code Closing} or relocating) on the local owner.
     */
    public static boolean isReadySameIncarnation(
            ZLinkPlacementObjectKind kind,
            String id,
            long objectGeneration,
            String meshName,
            RoutingId localNodeRid,
            long localNodeGeneration,
            Predicate<ZLinkAuthoritySnapshot> extraMatch,
            ZLinkAuthorityReadResult current) {
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(meshName, "meshName");
        Objects.requireNonNull(localNodeRid, "localNodeRid");
        Objects.requireNonNull(extraMatch, "extraMatch");
        return current instanceof ZLinkAuthoritySnapshot snapshot
                && matchesIncarnation(
                        kind,
                        objectGeneration,
                        meshName,
                        localNodeRid,
                        localNodeGeneration,
                        extraMatch,
                        snapshot)
                && snapshot.steadyReady();
    }

    /**
     * Re-reads Store authority after an uncertain {@code Closing} CAS and classifies the outcome in
     * one place for Actor, User Spot, and Instance Spot.
     */
    public static CompletionStage<UncertainClosingResolution> resolveUncertainClosing(
            Supplier<CompletionStage<ZLinkAuthorityReadResult>> readAuthority,
            Predicate<ZLinkAuthorityReadResult> isClosingOrMissing,
            Predicate<ZLinkAuthorityReadResult> isReadySameIncarnation) {
        CompletionStage<ZLinkAuthorityReadResult> readStage;
        try {
            readStage = readAuthority.get();
        } catch (RuntimeException failure) {
            return CompletableFuture.completedFuture(
                    new UncertainClosingResolution(UncertainClosingOutcome.STILL_UNCERTAIN, null));
        }
        return readStage.handle(
                (read, readFailure) -> {
                    if (readFailure != null) {
                        return new UncertainClosingResolution(
                                UncertainClosingOutcome.STILL_UNCERTAIN, null);
                    }
                    ZLinkAuthoritySnapshot snapshot =
                            read instanceof ZLinkAuthoritySnapshot found ? found : null;
                    if (isClosingOrMissing.test(read)) {
                        return new UncertainClosingResolution(
                                UncertainClosingOutcome.CLOSING, snapshot);
                    }
                    if (isReadySameIncarnation.test(read)) {
                        return new UncertainClosingResolution(
                                UncertainClosingOutcome.READY, snapshot);
                    }
                    return new UncertainClosingResolution(
                            UncertainClosingOutcome.STILL_UNCERTAIN, null);
                });
    }

    private static boolean matchesIncarnation(
            ZLinkPlacementObjectKind kind,
            long objectGeneration,
            String meshName,
            RoutingId localNodeRid,
            long localNodeGeneration,
            Predicate<ZLinkAuthoritySnapshot> extraMatch,
            ZLinkAuthoritySnapshot snapshot) {
        boolean matches =
                snapshot.allocation().objectKind() == kind
                        && snapshot.objectGeneration() == objectGeneration
                        && snapshot.allocation().descriptor().meshName().equals(meshName)
                        && snapshot.allocation().descriptor().rid().equals(localNodeRid)
                        && snapshot.allocation().descriptorLifecycleGeneration()
                                == localNodeGeneration
                        && extraMatch.test(snapshot);
        if (!matches) return false;
        if (kind != ZLinkPlacementObjectKind.ACTOR && localNodeGeneration != 0) {
            var authority =
                    new ZLinkServiceAuthorityPayloadCodec().decode(snapshot.payload()).orElse(null);
            var ownerNodeRid =
                    authority instanceof ZLinkServiceAuthorityPayloadCodec.UserSpotAuthority user
                            ? user.nodeRid()
                            : authority
                                            instanceof
                                            ZLinkServiceAuthorityPayloadCodec.InstanceSpotAuthority
                                                    instance
                                    ? instance.nodeRid()
                                    : null;
            long ownerNodeGeneration =
                    authority instanceof ZLinkServiceAuthorityPayloadCodec.UserSpotAuthority user
                            ? user.nodeGeneration()
                            : authority
                                            instanceof
                                            ZLinkServiceAuthorityPayloadCodec.InstanceSpotAuthority
                                                    instance
                                    ? instance.nodeGeneration()
                                    : 0;
            if (ownerNodeRid == null
                    || !ownerNodeRid.equals(localNodeRid)
                    || ownerNodeGeneration != localNodeGeneration) {
                return false;
            }
        }
        return true;
    }

    /**
     * Orders {@code operation} (relocation preflight or seal/capture) against any in-flight or
     * already committed {@code Closing} CAS using only the CAS completion signal and authority
     * re-read on failure.
     *
     * @param inFlightClosing returns the active {@code Closing} CAS stage ({@code true} if
     *     committed, {@code false} if definitely failed, exceptional if truly uncertain), or {@code
     *     null} when no {@code Closing} CAS is running
     * @param readAuthority reads the current Store authority record
     * @param isClosingOrMissing checks whether a Store read excludes this incarnation
     * @param cancellation cancellation predicate for the relocation operation
     * @param operation the relocation preflight or prepare stage
     * @return {@code Optional.empty()} when {@code Closing} won (not a failure), or {@code
     *     Optional.of(result)} when the object stays {@code Ready} and moves
     */
    public static <T> CompletionStage<Optional<T>> settle(
            Supplier<CompletionStage<Boolean>> inFlightClosing,
            Supplier<CompletionStage<ZLinkAuthorityReadResult>> readAuthority,
            Predicate<ZLinkAuthorityReadResult> isClosingOrMissing,
            ZLinkStoreCancellation cancellation,
            Supplier<CompletionStage<T>> operation) {
        return settleAttempt(
                inFlightClosing, readAuthority, isClosingOrMissing, cancellation, operation, false);
    }

    private static <T> CompletionStage<Optional<T>> settleAttempt(
            Supplier<CompletionStage<Boolean>> inFlightClosing,
            Supplier<CompletionStage<ZLinkAuthorityReadResult>> readAuthority,
            Predicate<ZLinkAuthorityReadResult> isClosingOrMissing,
            ZLinkStoreCancellation cancellation,
            Supplier<CompletionStage<T>> operation,
            boolean retriedAfterFailedCas) {
        CompletionStage<Boolean> closing = inFlightClosing.get();
        if (closing != null) {
            return closing.thenCompose(
                    committed ->
                            Boolean.TRUE.equals(committed)
                                    ? CompletableFuture.completedFuture(Optional.empty())
                                    : runOperation(
                                            inFlightClosing,
                                            readAuthority,
                                            isClosingOrMissing,
                                            cancellation,
                                            operation,
                                            retriedAfterFailedCas));
        }
        return runOperation(
                inFlightClosing,
                readAuthority,
                isClosingOrMissing,
                cancellation,
                operation,
                retriedAfterFailedCas);
    }

    private static <T> CompletionStage<Optional<T>> runOperation(
            Supplier<CompletionStage<Boolean>> inFlightClosing,
            Supplier<CompletionStage<ZLinkAuthorityReadResult>> readAuthority,
            Predicate<ZLinkAuthorityReadResult> isClosingOrMissing,
            ZLinkStoreCancellation cancellation,
            Supplier<CompletionStage<T>> operation,
            boolean retriedAfterFailedCas) {
        CompletionStage<T> started;
        try {
            started = operation.get();
        } catch (RuntimeException failure) {
            started = CompletableFuture.failedFuture(failure);
        }
        return started.thenApply(Optional::ofNullable)
                .exceptionallyCompose(
                        failure -> {
                            Throwable cause = unwrap(failure);
                            if (cause instanceof SourceReleaseFailure) {
                                return CompletableFuture.failedFuture(cause.getCause());
                            }
                            if (cancellation.isCancellationRequested()) {
                                return CompletableFuture.failedFuture(failure);
                            }
                            CompletionStage<Boolean> racing = inFlightClosing.get();
                            if (racing != null) {
                                return racing.thenCompose(
                                        committed -> {
                                            if (Boolean.TRUE.equals(committed)) {
                                                return CompletableFuture.completedFuture(
                                                        Optional.empty());
                                            }
                                            if (!retriedAfterFailedCas) {
                                                return settleAttempt(
                                                        inFlightClosing,
                                                        readAuthority,
                                                        isClosingOrMissing,
                                                        cancellation,
                                                        operation,
                                                        true);
                                            }
                                            return recheckAuthority(
                                                    failure,
                                                    cause,
                                                    readAuthority,
                                                    isClosingOrMissing);
                                        });
                            }
                            return recheckAuthority(
                                    failure, cause, readAuthority, isClosingOrMissing);
                        });
    }

    private static <T> CompletionStage<Optional<T>> recheckAuthority(
            Throwable originalFailure,
            Throwable unwrappedCause,
            Supplier<CompletionStage<ZLinkAuthorityReadResult>> readAuthority,
            Predicate<ZLinkAuthorityReadResult> isClosingOrMissing) {
        return readAuthority
                .get()
                .exceptionallyCompose(
                        readFailure -> {
                            Throwable readCause = unwrap(readFailure);
                            if (unwrappedCause != readCause) {
                                unwrappedCause.addSuppressed(readCause);
                            }
                            return CompletableFuture.failedFuture(originalFailure);
                        })
                .thenCompose(
                        current ->
                                isClosingOrMissing.test(current)
                                        ? CompletableFuture.completedFuture(Optional.empty())
                                        : CompletableFuture.failedFuture(originalFailure));
    }

    /**
     * Completes with {@code Optional.empty()} immediately if {@code closingDecision} commits {@code
     * true} while {@code operation} is still waiting (for example when {@code OnClosing} holds the
     * lifecycle lane), avoiding a wait for post-CAS cleanup.
     */
    public static <T> CompletionStage<Optional<T>> raceWithClosing(
            CompletionStage<Boolean> closingDecision, Supplier<CompletionStage<T>> operation) {
        if (closingDecision == null) {
            return operation.get().thenApply(Optional::of);
        }
        CompletableFuture<Optional<T>> result = new CompletableFuture<>();
        closingDecision.whenComplete(
                (committed, failure) -> {
                    if (failure != null) {
                        result.completeExceptionally(failure);
                    } else if (Boolean.TRUE.equals(committed)) {
                        result.complete(Optional.empty());
                    }
                });
        if (result.isDone()) {
            return result;
        }
        operation
                .get()
                .whenComplete(
                        (value, failure) -> {
                            if (failure != null) {
                                result.completeExceptionally(failure);
                            } else {
                                result.complete(Optional.of(value));
                            }
                        });
        return result;
    }

    public static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }
}
