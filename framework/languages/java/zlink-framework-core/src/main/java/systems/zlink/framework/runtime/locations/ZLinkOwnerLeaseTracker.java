package systems.zlink.framework.runtime.locations;

import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

final class ZLinkOwnerLeaseTracker {
    private final ZLinkLocationRepository store;
    private final Duration pollingInterval;
    private final LongSupplier nanoTime;
    private final Map<String, OwnerState> observed = new ConcurrentHashMap<>();

    ZLinkOwnerLeaseTracker(ZLinkLocationRepository store, Duration pollingInterval) {
        this(store, pollingInterval, System::nanoTime);
    }

    ZLinkOwnerLeaseTracker(
            ZLinkLocationRepository store, Duration pollingInterval, LongSupplier nanoTime) {
        this.store = Objects.requireNonNull(store, "store");
        this.pollingInterval = requirePositive(pollingInterval, "pollingInterval");
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
    }

    CompletionStage<Boolean> isOwnerLive(String ownerId) {
        return remainingAdmissionLifetime(ownerId, 0L).thenApply(remaining -> remaining != null);
    }

    CompletionStage<Duration> remainingAdmissionLifetime(String ownerId, long expectedGeneration) {
        return remainingAdmissionLifetime(ownerId, expectedGeneration, () -> false);
    }

    CompletionStage<Duration> remainingAdmissionLifetime(
            String ownerId,
            long expectedGeneration,
            ZLinkStoreCancellation.Admission cancellation) {
        return admittedLease(
                ownerId,
                expectedGeneration,
                (remaining, sampledAtNanos, leaseExpiresAt) -> remaining,
                cancellation);
    }

    CompletionStage<LeaseAdmission> leaseAdmission(String ownerId, long expectedGeneration) {
        return admittedLease(ownerId, expectedGeneration, LeaseAdmission::new, () -> false);
    }

    /**
     * Reads an owner's lease from the Store without skipping for {@code pollingInterval}. Each
     * caller starts its own read with its own cancellation; overlapping answers are ordered by
     * start sequence via {@link ZLinkOwnerLeaseReadOrder}.
     */
    CompletionStage<LeaseRead> refreshOwnerLease(
            String ownerId, ZLinkStoreCancellation.Admission cancellation) {
        if (cancellation.isCancellationRequested()) {
            return CompletableFuture.failedFuture(new CancellationException());
        }
        return readOwnerLease(ownerId, cancellation);
    }

    private CompletionStage<LeaseRead> readOwnerLease(
            String ownerId, ZLinkStoreCancellation.Admission cancellation) {
        long sequence = beginRead(ownerId);
        CompletionStage<ZLinkOwnerLeaseReadResult> read;
        try {
            read = store.readOwnerLease(ownerId, cancellation);
        } catch (Throwable failure) {
            completeRead(ownerId, sequence, null, failure, 0L);
            return CompletableFuture.failedFuture(failure);
        }
        return read.handle(
                (result, failure) -> {
                    if (failure != null) {
                        completeRead(ownerId, sequence, null, failure, 0L);
                        rethrow(failure);
                    }
                    if (cancellation.isCancellationRequested()) {
                        CancellationException cancelled = new CancellationException();
                        completeRead(ownerId, sequence, null, cancelled, 0L);
                        throw cancelled;
                    }
                    long fetchedAt = nanoTime.getAsLong();
                    completeRead(ownerId, sequence, result, null, fetchedAt);
                    return new LeaseRead(sequence, result, fetchedAt);
                });
    }

    private long beginRead(String ownerId) {
        long sequence = ZLinkOwnerLeaseReadOrder.nextSequence();
        observed.compute(
                ownerId,
                (id, state) -> {
                    OwnerState next = state == null ? new OwnerState() : state;
                    next.activeReads++;
                    return next;
                });
        return sequence;
    }

    private void completeRead(
            String ownerId,
            long sequence,
            ZLinkOwnerLeaseReadResult result,
            Throwable failure,
            long fetchedAt) {
        observed.compute(
                ownerId,
                (id, state) -> {
                    if (state == null) {
                        return null;
                    }
                    state.activeReads--;
                    if (failure == null
                            && ZLinkOwnerLeaseReadOrder.shouldApply(
                                    state.appliedSequence, sequence)) {
                        state.appliedSequence = sequence;
                        if (result instanceof ZLinkOwnerLeaseFound found) {
                            state.lease =
                                    new ObservedLease(
                                            found.token(),
                                            Duration.between(
                                                    found.storeNow(), found.leaseExpiresAt()),
                                            fetchedAt,
                                            found.leaseExpiresAt());
                        } else {
                            state.lease = null;
                        }
                    }
                    return state.lease == null && state.activeReads == 0 ? null : state;
                });
    }

    private static void rethrow(Throwable failure) {
        if (failure instanceof RuntimeException runtime) {
            throw runtime;
        }
        if (failure instanceof Error error) {
            throw error;
        }
        throw new java.util.concurrent.CompletionException(failure);
    }

    boolean isAdmitted(String ownerId, long expectedGeneration, ZLinkOwnerLeaseReadResult result) {
        if (!(result instanceof ZLinkOwnerLeaseFound found)) {
            return false;
        }
        return found.token().ownerId().equals(ownerId)
                && (expectedGeneration == 0L
                        || found.token().leaseGeneration() == expectedGeneration)
                && Duration.between(found.storeNow(), found.leaseExpiresAt())
                                .compareTo(Duration.ZERO)
                        > 0;
    }

    private <T> CompletionStage<T> admittedLease(
            String ownerId,
            long expectedGeneration,
            LeaseProjection<T> projection,
            ZLinkStoreCancellation.Admission cancellation) {
        OwnerState state = observed.get(ownerId);
        ObservedLease current = state == null ? null : state.lease;
        long now = nanoTime.getAsLong();
        if (current != null
                && !current.replacedBy(expectedGeneration)
                && Duration.ofNanos(now - current.fetchedAtNanos).compareTo(pollingInterval) < 0) {
            return CompletableFuture.completedFuture(
                    current.admit(ownerId, expectedGeneration, now, projection));
        }
        return readOwnerLease(ownerId, cancellation)
                .thenApply(
                        read -> {
                            if (read.result() instanceof ZLinkOwnerLeaseFound found) {
                                ObservedLease refreshed =
                                        new ObservedLease(
                                                found.token(),
                                                Duration.between(
                                                        found.storeNow(), found.leaseExpiresAt()),
                                                read.fetchedAtNanos(),
                                                found.leaseExpiresAt());
                                return refreshed.admit(
                                        ownerId,
                                        expectedGeneration,
                                        read.fetchedAtNanos(),
                                        projection);
                            }
                            return null;
                        });
    }

    record LeaseRead(long sequence, ZLinkOwnerLeaseReadResult result, long fetchedAtNanos) {}

    record LeaseAdmission(Duration remaining, long sampledAtNanos, Instant leaseExpiresAt) {}

    private interface LeaseProjection<T> {
        T project(Duration remaining, long sampledAtNanos, Instant leaseExpiresAt);
    }

    boolean hasObservedLiveLease(String ownerId, long expectedGeneration) {
        OwnerState state = observed.get(ownerId);
        ObservedLease current = state == null ? null : state.lease;
        return current != null
                && current.matches(ownerId, expectedGeneration)
                && current.remaining(nanoTime.getAsLong()).compareTo(Duration.ZERO) > 0;
    }

    private static Duration requirePositive(Duration value, String name) {
        if (value == null || value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive.");
        }
        return value;
    }

    private static final class OwnerState {
        private volatile ObservedLease lease;
        private long appliedSequence;
        private int activeReads;
    }

    private record ObservedLease(
            ZLinkLocationOwnerToken token,
            Duration storeRemaining,
            long fetchedAtNanos,
            Instant leaseExpiresAt) {
        /** The caller read a newer lease of this owner, so this observation cannot deny it. */
        private boolean replacedBy(long expectedGeneration) {
            return expectedGeneration > token.leaseGeneration();
        }

        private boolean matches(String ownerId, long expectedGeneration) {
            return token.ownerId().equals(ownerId)
                    && (expectedGeneration == 0L || token.leaseGeneration() == expectedGeneration);
        }

        private <T> T admit(
                String ownerId, long generation, long nowNanos, LeaseProjection<T> projection) {
            if (!matches(ownerId, generation)) return null;
            Duration remaining = remaining(nowNanos);
            return remaining.compareTo(Duration.ZERO) > 0
                    ? projection.project(remaining, nowNanos, leaseExpiresAt)
                    : null;
        }

        private Duration remaining(long nowNanos) {
            return storeRemaining.minus(Duration.ofNanos(nowNanos - fetchedAtNanos));
        }
    }
}
