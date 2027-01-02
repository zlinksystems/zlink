package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/** Keeps owner generation allocation and lease fencing inside the Framework. */
final class ZLinkProviderOwnerLeaseRepository {
    private static final String PREFIX = "zlink:v11:";
    static final ZLinkStoreKey OWNER_COUNTER = new ZLinkStoreKey(PREFIX + "owner-counter");
    private final ZLinkLocationStore provider;
    private final ZLinkAuthorityIsolation isolation;
    private final ZLinkStoreIdRecord storeIds;
    private final ZLinkStoreObservation observation;

    ZLinkProviderOwnerLeaseRepository(ZLinkLocationStore provider) {
        this(provider, null);
    }

    /**
     * @param observation tells a claim that the Store went back while it read it, or {@code null}
     */
    ZLinkProviderOwnerLeaseRepository(
            ZLinkLocationStore provider, ZLinkStoreObservation observation) {
        this.observation = observation;
        this.provider = Objects.requireNonNull(provider, "provider");
        this.isolation = new ZLinkAuthorityIsolation(provider);
        this.storeIds = new ZLinkStoreIdRecord(this.provider);
    }

    CompletionStage<ZLinkOwnerLeaseClaimResult> claim(String ownerId, Duration leaseTtl) {
        requireOwner(ownerId);
        requireRetention(leaseTtl);
        return storeIds.readOrCreate(active())
                .thenCompose(
                        storeId ->
                                claimLoop(
                                        ownerId,
                                        leaseTtl,
                                        storeId,
                                        ZLinkProviderOwnerLeaseRepository::noHost));
    }

    CompletionStage<ZLinkOwnerLeaseClaimResult> claim(
            String ownerId,
            Duration leaseTtl,
            ZLinkStoreId storeId,
            Function<Set<String>, CompletionStage<Set<String>>> discard) {
        requireOwner(ownerId);
        requireRetention(leaseTtl);
        return claimLoop(ownerId, leaseTtl, Objects.requireNonNull(storeId, "storeId"), discard);
    }

    CompletionStage<ZLinkOwnerLeaseReadResult> read(String ownerId) {
        return read(ownerId, active());
    }

    CompletionStage<ZLinkOwnerLeaseReadResult> read(
            String ownerId,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        requireOwner(ownerId);
        return ZLinkProviderStoreRead.read(provider, ownerKey(ownerId), cancellation, "owner lease")
                .thenApply(
                        result -> {
                            if (result instanceof ZLinkStoreReadMissing missing) {
                                return new ZLinkOwnerLeaseMissing(missing.storeNow());
                            }
                            ZLinkStoreValue value = ((ZLinkStoreReadFound) result).value();
                            ZLinkOwnerLeaseRecordCodec.Record record =
                                    ZLinkOwnerLeaseRecordCodec.decode(value.bytes());
                            return new ZLinkOwnerLeaseFound(
                                    new ZLinkLocationOwnerToken(
                                            record.ownerId(), record.leaseGeneration()),
                                    value.expiresAt(),
                                    value.storeNow());
                        });
    }

    static boolean isLive(ZLinkStoreReadResult lease, String ownerId, long leaseGeneration) {
        if (!(lease instanceof ZLinkStoreReadFound found)) return false;
        ZLinkOwnerLeaseRecordCodec.Record owner =
                ZLinkOwnerLeaseRecordCodec.decode(found.value().bytes());
        if (!owner.ownerId().equals(ownerId) || found.value().expiresAt() == null)
            throw new IllegalStateException("Location Store owner lease record is invalid");
        return owner.leaseGeneration() == leaseGeneration
                && found.value().expiresAt().isAfter(found.value().storeNow());
    }

    CompletionStage<ZLinkOwnerLeaseRenewResult> renew(
            ZLinkLocationOwnerToken token, Duration leaseTtl) {
        return renew(token, leaseTtl, ZLinkProviderOwnerLeaseRepository::noHost);
    }

    CompletionStage<ZLinkOwnerLeaseRenewResult> renew(
            ZLinkLocationOwnerToken token,
            Duration leaseTtl,
            Function<Set<String>, CompletionStage<Set<String>>> discard) {
        Objects.requireNonNull(token, "token");
        requireRetention(leaseTtl);
        ZLinkStoreKey key = ownerKey(token.ownerId());
        return provider.read(key, ZLinkStoreLifetime.RENEWAL)
                .thenCompose(
                        current -> {
                            if (!(current instanceof ZLinkStoreReadFound found)
                                    || !isLive(current, token.ownerId(), token.leaseGeneration())) {
                                return completed(new ZLinkOwnerLeaseRenewStale());
                            }
                            var request =
                                    new ZLinkStoreWriteRequest(
                                            List.of(
                                                    new ZLinkStoreVersionCondition(
                                                            key, found.value().version())),
                                            List.of(
                                                    new ZLinkStorePut(
                                                            key, found.value().bytes(), leaseTtl)));
                            return isolation
                                    .writeLease(request, token, discard, ZLinkStoreLifetime.RENEWAL)
                                    .thenCompose(
                                            result -> {
                                                if (result
                                                        instanceof ZLinkStoreWriteApplied applied)
                                                    return completed(
                                                            new ZLinkOwnerLeaseRenewed(
                                                                    applied.storeNow()
                                                                            .plus(leaseTtl),
                                                                    applied.storeNow()));
                                                if (!(result instanceof ZLinkStoreWriteConflict))
                                                    throw new IllegalStateException(
                                                            "Invalid owner lease write result");
                                                // A changed lease or isolation revision requires a
                                                // fresh
                                                // exact lease read before re-scanning the isolation
                                                // set.
                                                return renew(token, leaseTtl, discard);
                                            });
                        });
    }

    CompletionStage<ZLinkOwnerLeaseReleaseResult> release(ZLinkLocationOwnerToken token) {
        return release(token, active());
    }

    CompletionStage<ZLinkOwnerLeaseReleaseResult> release(
            ZLinkLocationOwnerToken token,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        Objects.requireNonNull(token, "token");
        ZLinkStoreKey key = ownerKey(token.ownerId());
        if (cancellation.isCancellationRequested())
            return CompletableFuture.failedFuture(
                    new java.util.concurrent.TimeoutException("host shutdown deadline expired"));
        return provider.read(key, cancellation)
                .thenCompose(
                        current -> {
                            if (!(current instanceof ZLinkStoreReadFound found)
                                    || ZLinkOwnerLeaseRecordCodec.decode(found.value().bytes())
                                                    .leaseGeneration()
                                            != token.leaseGeneration()) {
                                return completed(ZLinkOwnerLeaseReleaseResult.STALE);
                            }
                            if (cancellation.isCancellationRequested())
                                return CompletableFuture.failedFuture(
                                        new java.util.concurrent.TimeoutException(
                                                "host shutdown deadline expired"));
                            return provider.write(
                                            new ZLinkStoreWriteRequest(
                                                    List.of(
                                                            new ZLinkStoreVersionCondition(
                                                                    key, found.value().version())),
                                                    List.of(new ZLinkStoreDelete(key))),
                                            cancellation)
                                    .thenCompose(
                                            // STALE means the token no longer holds the lease. A
                                            // version conflict on the same generation is a renewal
                                            // of this token that landed first, so read again.
                                            result ->
                                                    result instanceof ZLinkStoreWriteApplied
                                                            ? completed(
                                                                    ZLinkOwnerLeaseReleaseResult
                                                                            .RELEASED)
                                                            : release(token, cancellation));
                        });
    }

    private CompletionStage<ZLinkOwnerLeaseClaimResult> claimLoop(
            String ownerId,
            Duration leaseTtl,
            ZLinkStoreId storeId,
            Function<Set<String>, CompletionStage<Set<String>>> discard) {
        ZLinkStoreKey ownerKey = ownerKey(ownerId);
        Object joined = observation == null ? null : observation.known();
        return provider.read(ownerKey, active())
                .thenCompose(
                        owner -> {
                            if (owner instanceof ZLinkStoreReadFound) {
                                return completed(new ZLinkOwnerLeaseClaimConflict());
                            }
                            return provider.read(OWNER_COUNTER, active())
                                    .thenCompose(
                                            counter -> {
                                                // A Store that went back issues its generations
                                                // again, so this OwnerId takes no lease from it
                                                // (Location Store §1).
                                                if (observation != null && observation.left(joined))
                                                    return completed(
                                                            new ZLinkOwnerLeaseClaimStoreChanged());
                                                long generation =
                                                        counter instanceof ZLinkStoreReadFound found
                                                                ? ZLinkLocationStoreFormat
                                                                        .decodeGeneration(
                                                                                found.value()
                                                                                        .bytes())
                                                                : 1;
                                                if (generation == Long.MAX_VALUE) {
                                                    return completed(
                                                            new ZLinkOwnerLeaseGenerationExhausted());
                                                }
                                                var token =
                                                        new ZLinkLocationOwnerToken(
                                                                ownerId, generation);
                                                var counterCondition =
                                                        counter instanceof ZLinkStoreReadFound found
                                                                ? new ZLinkStoreVersionCondition(
                                                                        OWNER_COUNTER,
                                                                        found.value().version())
                                                                : new ZLinkStoreMissingCondition(
                                                                        OWNER_COUNTER);
                                                var request =
                                                        new ZLinkStoreWriteRequest(
                                                                List.of(
                                                                        new ZLinkStoreMissingCondition(
                                                                                ownerKey),
                                                                        counterCondition,
                                                                        ZLinkStoreIdRecord
                                                                                .condition(
                                                                                        storeId)),
                                                                List.of(
                                                                        new ZLinkStorePut(
                                                                                ownerKey,
                                                                                ZLinkOwnerLeaseRecordCodec
                                                                                        .encode(
                                                                                                ownerId,
                                                                                                generation),
                                                                                leaseTtl),
                                                                        new ZLinkStorePut(
                                                                                OWNER_COUNTER,
                                                                                ZLinkLocationStoreFormat
                                                                                        .encodeCounter(
                                                                                                generation
                                                                                                        + 1),
                                                                                null)));
                                                CompletionStage<ZLinkStoreWriteResult> write;
                                                try {
                                                    write =
                                                            isolation.writeLease(
                                                                    request, token, discard,
                                                                    active());
                                                } catch (Throwable failure) {
                                                    return reconcileClaim(token, discard, failure);
                                                }
                                                CompletionStage<
                                                                CompletionStage<
                                                                        ZLinkOwnerLeaseClaimResult>>
                                                        decision =
                                                                write.handle(
                                                                        (result, failure) -> {
                                                                            if (failure != null) {
                                                                                return reconcileClaim(
                                                                                        token,
                                                                                        discard,
                                                                                        unwrap(
                                                                                                failure));
                                                                            }
                                                                            if (result
                                                                                    instanceof
                                                                                    ZLinkStoreWriteConflict) {
                                                                                return retryClaim(
                                                                                        ownerId,
                                                                                        leaseTtl,
                                                                                        storeId,
                                                                                        discard);
                                                                            }
                                                                            var applied =
                                                                                    (ZLinkStoreWriteApplied)
                                                                                            result;
                                                                            return completed(
                                                                                    (ZLinkOwnerLeaseClaimResult)
                                                                                            new ZLinkOwnerLeaseClaimed(
                                                                                                    token,
                                                                                                    applied.storeNow()
                                                                                                            .plus(
                                                                                                                    leaseTtl),
                                                                                                    applied
                                                                                                            .storeNow()));
                                                                        });
                                                return decision.thenCompose(stage -> stage);
                                            });
                        });
    }

    /** The refused batch held the Store ID, so an emptied Store must not be claimed again. */
    private CompletionStage<ZLinkOwnerLeaseClaimResult> retryClaim(
            String ownerId,
            Duration leaseTtl,
            ZLinkStoreId storeId,
            Function<Set<String>, CompletionStage<Set<String>>> discard) {
        return storeIds.isCurrent(storeId, active())
                .thenCompose(
                        current ->
                                current
                                        ? claimLoop(ownerId, leaseTtl, storeId, discard)
                                        : completed(new ZLinkOwnerLeaseClaimStoreChanged()));
    }

    CompletionStage<ZLinkOwnerLeaseReadResult> confirm(
            String ownerId, Function<Set<String>, CompletionStage<Set<String>>> discard) {
        var key = ownerKey(ownerId);
        return provider.read(key, active())
                .thenCompose(
                        result -> {
                            if (result instanceof ZLinkStoreReadMissing missing)
                                return completed(new ZLinkOwnerLeaseMissing(missing.storeNow()));
                            if (!(result instanceof ZLinkStoreReadFound found))
                                return completed(new ZLinkOwnerLeaseMissing());
                            var record = ZLinkOwnerLeaseRecordCodec.decode(found.value().bytes());
                            var token =
                                    new ZLinkLocationOwnerToken(
                                            record.ownerId(), record.leaseGeneration());
                            if (!isLive(result, ownerId, token.leaseGeneration()))
                                return completed(
                                        new ZLinkOwnerLeaseMissing(found.value().storeNow()));
                            return isolation
                                    .confirmLease(
                                            key, found.value().version(), token, discard, active())
                                    .thenApply(
                                            ignored ->
                                                    new ZLinkOwnerLeaseFound(
                                                            token,
                                                            found.value().expiresAt(),
                                                            found.value().storeNow()));
                        });
    }

    private CompletionStage<ZLinkOwnerLeaseClaimResult> reconcileClaim(
            ZLinkLocationOwnerToken expected,
            Function<Set<String>, CompletionStage<Set<String>>> discard,
            Throwable originalFailure) {
        return ZLinkExecutionSubmission.orTimeout(
                        confirm(expected.ownerId(), discard).toCompletableFuture(),
                        5,
                        TimeUnit.SECONDS)
                .handle(
                        (result, failure) -> {
                            if (failure == null
                                    && result instanceof ZLinkOwnerLeaseFound found
                                    && expected.equals(found.token()))
                                return new ZLinkOwnerLeaseClaimed(
                                        expected, found.leaseExpiresAt(), found.storeNow());
                            throw new CompletionException(originalFailure);
                        });
    }

    // Canonical cross-language logical key preimage
    // (21-location-runtime.md#2.4): "owner-lease\0{OwnerId}".
    private static ZLinkStoreKey ownerKey(String ownerId) {
        return ZLinkOwnerLeaseRecordCodec.key(ownerId);
    }

    private static CompletionStage<Set<String>> noHost(Set<String> isolated) {
        if (!isolated.isEmpty())
            throw new IllegalStateException(
                    "A host is required to acknowledge isolated authorities");
        return completed(Set.of());
    }

    private static void requireOwner(String ownerId) {
        if (ownerId == null || ownerId.isBlank()) {
            throw new IllegalArgumentException("ownerId is required");
        }
    }

    private static void requireRetention(Duration retention) {
        Objects.requireNonNull(retention, "retention");
        if (retention.isZero() || retention.isNegative()) {
            throw new IllegalArgumentException("lease retention must be positive");
        }
    }

    private static systems.zlink.framework.locationprovider.ZLinkStoreCancellation active() {
        return () -> false;
    }

    private static Throwable unwrap(Throwable failure) {
        return failure instanceof CompletionException completion && completion.getCause() != null
                ? completion.getCause()
                : failure;
    }

    private static <T> CompletionStage<T> completed(T value) {
        return CompletableFuture.completedFuture(value);
    }
}
