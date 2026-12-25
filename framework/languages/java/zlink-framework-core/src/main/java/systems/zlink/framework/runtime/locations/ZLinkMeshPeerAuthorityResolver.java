package systems.zlink.framework.runtime.locations;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.PeerAuthorityFence;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.PeerAuthorityResolver;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseReadResult;
import systems.zlink.framework.runtime.locations.ZLinkOwnerLeaseReadOrder.ReadIdentity;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiPredicate;
import java.util.function.Predicate;

/**
 * Remembers verified owner values ({@code OwnerId}, {@code LeaseGeneration}, {@code ExpiresAt}) for
 * connected peers (Location runtime §4.1).
 *
 * <p>Each Store epoch pairs its epoch number with its peer map in one immutable {@link StoreState}
 * snapshot. Every read and request captures that snapshot once and applies answers only while the
 * entry remains active and the read started after the last applied answer of the same kind.
 */
public final class ZLinkMeshPeerAuthorityResolver implements PeerAuthorityResolver {
    private static final int PAGE_SIZE = 128;

    private final ZLinkLocationRuntime localRuntime;
    private final ZLinkLocationRepository store;
    private final Predicate<Instant> storeTimeReached;
    private volatile StoreState state = new StoreState(0L);

    public ZLinkMeshPeerAuthorityResolver(ZLinkLocationRepository store) {
        this(store, expiresAt -> false, null);
    }

    public ZLinkMeshPeerAuthorityResolver(
            ZLinkLocationRepository store, ZLinkLocationRuntime localRuntime) {
        this(
                store,
                localRuntime == null ? expiresAt -> false : localRuntime::hasStoreTimeReached,
                localRuntime);
    }

    ZLinkMeshPeerAuthorityResolver(
            ZLinkLocationRepository store, Predicate<Instant> storeTimeReached) {
        this(store, storeTimeReached, null);
    }

    private ZLinkMeshPeerAuthorityResolver(
            ZLinkLocationRepository store,
            Predicate<Instant> storeTimeReached,
            ZLinkLocationRuntime localRuntime) {
        this.localRuntime = localRuntime;
        this.store = Objects.requireNonNull(store, "store");
        this.storeTimeReached = Objects.requireNonNull(storeTimeReached, "storeTimeReached");
    }

    @Override
    public boolean acceptsSessionOwnerLease(
            PeerAuthorityFence current, String ownerId, long generation) {
        return localRuntime == null
                ? PeerAuthorityResolver.super.acceptsSessionOwnerLease(current, ownerId, generation)
                : localRuntime.acceptsSessionOwnerLease(
                        ownerId, current.ownerLeaseGeneration(), generation);
    }

    @Override
    public boolean managesLocalOwner() {
        return localRuntime != null;
    }

    @Override
    public Optional<PeerAuthorityFence> resolveSelf(RoutingId nodeRid, long nodeGeneration) {
        if (localRuntime == null || nodeRid == null || nodeGeneration == 0) {
            return Optional.empty();
        }
        return localRuntime
                .heldOwnerToken()
                .map(
                        token ->
                                new PeerAuthorityFence(
                                        nodeRid,
                                        nodeGeneration,
                                        token.ownerId(),
                                        token.leaseGeneration()));
    }

    @Override
    public void prefetch(String meshName, RoutingId sourceNodeRid, long sourceNodeGeneration) {
        if (meshName != null && sourceNodeRid != null && sourceNodeGeneration != 0) {
            resolve(meshName, sourceNodeRid, sourceNodeGeneration);
        }
    }

    /** Current Store epoch, captured before starting a Store read. */
    public long storeEpoch() {
        return state.epoch();
    }

    /**
     * Replaces the epoch and peer map atomically, marks old entries removed, and completes waiting
     * requests with empty results off the caller lane (§5.1).
     */
    public void storeReplaced() {
        StoreState replaced;
        synchronized (this) {
            replaced = state;
            state = new StoreState(replaced.epoch() + 1L);
        }
        List<CompletableFuture<Optional<PeerAuthorityFence>>> waiters = new ArrayList<>();
        for (PeerEntry entry : replaced.peers().values()) {
            synchronized (entry) {
                entry.removed = true;
                if (entry.inFlight != null) {
                    waiters.add(entry.inFlight);
                    entry.inFlight = null;
                }
            }
        }
        if (!waiters.isEmpty()) {
            ZLinkExecutionSubmission.infrastructureExecutor()
                    .execute(
                            () -> {
                                for (var waiter : waiters) {
                                    waiter.complete(Optional.empty());
                                }
                            });
        }
    }

    /**
     * Applies descriptors from a discovery list read. Connected listed peers gain an entry without
     * extra reads; absent entries are pruned only when disconnected, without a usable value,
     * without a newer descriptor or lease update, and without a waiting request.
     */
    public void observeDescriptors(
            String meshName,
            ReadIdentity readIdentity,
            List<ZLinkMeshNodeDescriptor> descriptors,
            BiPredicate<RoutingId, Long> isConnected) {
        StoreState currentState = state;
        if (meshName == null
                || readIdentity == null
                || descriptors == null
                || isConnected == null
                || readIdentity.storeEpoch() != currentState.epoch()) {
            return;
        }
        Set<Key> seen = new HashSet<>(descriptors.size());
        for (ZLinkMeshNodeDescriptor descriptor : descriptors) {
            Key key = new Key(meshName, descriptor.rid(), descriptor.lifecycleGeneration());
            seen.add(key);
            PeerEntry entry =
                    isConnected.test(key.rid(), key.generation())
                            ? currentState.peers().computeIfAbsent(key, ignored -> new PeerEntry())
                            : currentState.peers().get(key);
            if (entry == null) continue;
            synchronized (entry) {
                if (!entry.removed) applyDescriptor(entry, readIdentity.sequence(), descriptor);
            }
        }
        pruneAbsentEntries(currentState, meshName, readIdentity, seen, isConnected);
    }

    /**
     * Applies one owner's lease answer directly to the descriptors belonging to that owner from the
     * discovery list, without scanning unrelated peers.
     */
    public void observeOwnerLease(
            String meshName,
            String ownerId,
            List<ZLinkMeshNodeDescriptor> descriptors,
            ZLinkLiveLocationRows.LeaseReadOutcome outcome) {
        StoreState currentState = state;
        if (meshName == null
                || ownerId == null
                || descriptors == null
                || outcome == null
                || outcome.failure() != null) {
            return;
        }
        ReadIdentity identity = outcome.identity();
        if (identity == null || identity.storeEpoch() != currentState.epoch()) return;
        for (ZLinkMeshNodeDescriptor descriptor : descriptors) {
            if (!ownerId.equals(descriptor.ownerId())) continue;
            Key key = new Key(meshName, descriptor.rid(), descriptor.lifecycleGeneration());
            PeerEntry entry = currentState.peers().get(key);
            if (entry == null) continue;
            CompletableFuture<Optional<PeerAuthorityFence>> toComplete = null;
            VerifiedOwner updated;
            synchronized (entry) {
                if (entry.removed) continue;
                updated =
                        applyLease(
                                entry, identity.sequence(), tokenOf(descriptor), outcome.result());
                if (updated != null && entry.inFlight != null) {
                    toComplete = entry.inFlight;
                    entry.inFlight = null;
                }
            }
            if (toComplete != null) toComplete.complete(Optional.of(updated.toFence(key)));
        }
    }

    @Override
    public CompletionStage<Optional<PeerAuthorityFence>> resolve(
            String meshName, RoutingId sourceNodeRid, long sourceNodeGeneration) {
        Objects.requireNonNull(meshName, "meshName");
        Objects.requireNonNull(sourceNodeRid, "sourceNodeRid");
        if (sourceNodeGeneration == 0) return CompletableFuture.completedFuture(Optional.empty());
        Key key = new Key(meshName, sourceNodeRid, sourceNodeGeneration);
        while (true) {
            StoreState currentState = state;
            PeerEntry entry = currentState.peers().computeIfAbsent(key, ignored -> new PeerEntry());
            VerifiedOwner fast = entry.verified;
            if (fast != null
                    && !entry.removed
                    && state == currentState
                    && !storeTimeReached.test(fast.expiresAt())) {
                return CompletableFuture.completedFuture(Optional.of(fast.toFence(key)));
            }
            CompletableFuture<Optional<PeerAuthorityFence>> existing;
            CompletableFuture<Optional<PeerAuthorityFence>> created = null;
            ZLinkMeshNodeDescriptor descriptor;
            synchronized (entry) {
                if (entry.removed || state != currentState) continue;
                VerifiedOwner current = usableVerified(entry);
                if (current != null) {
                    return CompletableFuture.completedFuture(Optional.of(current.toFence(key)));
                }
                if (entry.inFlight != null) {
                    existing = entry.inFlight;
                    descriptor = null;
                } else {
                    created = new CompletableFuture<>();
                    entry.inFlight = created;
                    existing = created;
                    descriptor = entry.descriptor;
                }
            }
            if (created == null) return existing;
            if (descriptor != null) {
                verifyLease(key, currentState.epoch(), entry, descriptor, created, true);
            } else {
                findAndVerify(key, currentState.epoch(), entry, created, true);
            }
            return created;
        }
    }

    private void findAndVerify(
            Key key,
            long epoch,
            PeerEntry entry,
            CompletableFuture<Optional<PeerAuthorityFence>> target,
            boolean allowRereadOnMismatch) {
        ReadIdentity descIdentity = ZLinkOwnerLeaseReadOrder.begin(epoch);
        CompletionStage<Optional<ZLinkMeshNodeDescriptor>> foundStage;
        try {
            foundStage = find(key, null);
        } catch (Throwable failure) {
            finishValidation(key, entry, target, failure);
            return;
        }
        foundStage.whenComplete(
                (found, failure) -> {
                    if (failure != null || found.isEmpty()) {
                        finishValidation(key, entry, target, failure);
                        return;
                    }
                    ZLinkMeshNodeDescriptor nextDescriptor = null;
                    synchronized (entry) {
                        if (!entry.removed) {
                            applyDescriptor(entry, descIdentity.sequence(), found.orElseThrow());
                            if (usableVerified(entry) == null) nextDescriptor = entry.descriptor;
                        }
                    }
                    if (nextDescriptor == null) {
                        finishValidation(key, entry, target, null);
                        return;
                    }
                    verifyLease(key, epoch, entry, nextDescriptor, target, allowRereadOnMismatch);
                });
    }

    private void verifyLease(
            Key key,
            long epoch,
            PeerEntry entry,
            ZLinkMeshNodeDescriptor descriptor,
            CompletableFuture<Optional<PeerAuthorityFence>> target,
            boolean allowRereadOnMismatch) {
        OwnerToken expectedToken = tokenOf(descriptor);
        ReadIdentity leaseIdentity = ZLinkOwnerLeaseReadOrder.begin(epoch);
        CompletionStage<ZLinkOwnerLeaseReadResult> leaseStage;
        try {
            leaseStage = store.readOwnerLease(descriptor.ownerId(), () -> false);
        } catch (Throwable failure) {
            finishValidation(key, entry, target, failure);
            return;
        }
        leaseStage.whenComplete(
                (result, failure) -> {
                    if (failure != null) {
                        finishValidation(key, entry, target, failure);
                        return;
                    }
                    boolean rereadDescriptor = false;
                    ZLinkMeshNodeDescriptor updatedDescriptor = null;
                    synchronized (entry) {
                        if (!entry.removed) {
                            applyLease(entry, leaseIdentity.sequence(), expectedToken, result);
                            if (usableVerified(entry) == null && allowRereadOnMismatch) {
                                boolean descriptorTokenChanged =
                                        entry.descriptor != null
                                                && !tokenOf(entry.descriptor).equals(expectedToken);
                                boolean leaseTokenMismatch =
                                        result instanceof ZLinkOwnerLeaseFound found
                                                && !expectedToken.matches(found.token());
                                if (descriptorTokenChanged) {
                                    // Polling already installed a newer descriptor; verify it
                                    // directly instead of overwriting it with another find().
                                    updatedDescriptor = entry.descriptor;
                                } else if (leaseTokenMismatch) {
                                    rereadDescriptor = true;
                                }
                            }
                        }
                    }
                    if (updatedDescriptor != null) {
                        verifyLease(key, epoch, entry, updatedDescriptor, target, false);
                    } else if (rereadDescriptor) {
                        findAndVerify(key, epoch, entry, target, false);
                    } else {
                        finishValidation(key, entry, target, null);
                    }
                });
    }

    private void applyDescriptor(
            PeerEntry entry, long sequence, ZLinkMeshNodeDescriptor descriptor) {
        if (!ZLinkOwnerLeaseReadOrder.shouldApply(entry.appliedDescriptorSeq, sequence)) return;
        entry.appliedDescriptorSeq = sequence;
        entry.descriptor = descriptor;
        VerifiedOwner current = usableVerified(entry);
        if (current != null && !current.token().equals(tokenOf(descriptor))) entry.verified = null;
    }

    private VerifiedOwner applyLease(
            PeerEntry entry,
            long sequence,
            OwnerToken expectedToken,
            ZLinkOwnerLeaseReadResult result) {
        if (entry.descriptor == null
                || !tokenOf(entry.descriptor).equals(expectedToken)
                || !ZLinkOwnerLeaseReadOrder.shouldApply(entry.appliedLeaseSeq, sequence)) {
            return null;
        }
        entry.appliedLeaseSeq = sequence;
        if (result instanceof ZLinkOwnerLeaseFound found
                && expectedToken.matches(found.token())
                && found.leaseExpiresAt().isAfter(found.storeNow())
                && !storeTimeReached.test(found.leaseExpiresAt())) {
            VerifiedOwner next = new VerifiedOwner(expectedToken, found.leaseExpiresAt());
            entry.verified = next;
            return next;
        }
        entry.verified = null;
        return null;
    }

    private void finishValidation(
            Key key,
            PeerEntry entry,
            CompletableFuture<Optional<PeerAuthorityFence>> target,
            Throwable failure) {
        Optional<PeerAuthorityFence> value = Optional.empty();
        Throwable toFail = null;
        synchronized (entry) {
            if (entry.inFlight == target) entry.inFlight = null;
            if (!entry.removed) {
                VerifiedOwner current = usableVerified(entry);
                if (current != null) value = Optional.of(current.toFence(key));
                else if (failure != null) toFail = failure;
            }
        }
        if (toFail != null) target.completeExceptionally(toFail);
        else target.complete(value);
    }

    private void pruneAbsentEntries(
            StoreState currentState,
            String meshName,
            ReadIdentity readIdentity,
            Set<Key> seen,
            BiPredicate<RoutingId, Long> isConnected) {
        for (Map.Entry<Key, PeerEntry> item : currentState.peers().entrySet()) {
            Key key = item.getKey();
            if (!key.meshName().equals(meshName)
                    || seen.contains(key)
                    || isConnected.test(key.rid(), key.generation())) {
                continue;
            }
            PeerEntry candidate = item.getValue();
            currentState
                    .peers()
                    .computeIfPresent(
                            key,
                            (ignored, existing) -> {
                                if (existing != candidate) return existing;
                                synchronized (existing) {
                                    if (existing.appliedDescriptorSeq > readIdentity.sequence()
                                            || existing.appliedLeaseSeq > readIdentity.sequence()
                                            || usableVerified(existing) != null
                                            || existing.inFlight != null) {
                                        return existing;
                                    }
                                    existing.removed = true;
                                    return null;
                                }
                            });
        }
    }

    private VerifiedOwner usableVerified(PeerEntry entry) {
        VerifiedOwner current = entry.verified;
        if (current != null && storeTimeReached.test(current.expiresAt())) {
            entry.verified = null;
            return null;
        }
        return current;
    }

    private CompletionStage<Optional<ZLinkMeshNodeDescriptor>> find(Key key, String continuation) {
        return store.listMeshNodes(key.meshName(), new ZLinkPageRequest(PAGE_SIZE, continuation))
                .thenCompose(
                        page -> {
                            Optional<ZLinkMeshNodeDescriptor> exact =
                                    page.items().stream()
                                            .filter(
                                                    d ->
                                                            d.rid().equals(key.rid())
                                                                    && d.lifecycleGeneration()
                                                                            == key.generation())
                                            .findFirst();
                            return exact.isPresent() || page.continuationToken() == null
                                    ? CompletableFuture.completedFuture(exact)
                                    : find(key, page.continuationToken());
                        });
    }

    private static OwnerToken tokenOf(ZLinkMeshNodeDescriptor descriptor) {
        return new OwnerToken(descriptor.ownerId(), descriptor.leaseGeneration());
    }

    private record StoreState(long epoch, ConcurrentHashMap<Key, PeerEntry> peers) {
        StoreState(long epoch) {
            this(epoch, new ConcurrentHashMap<>());
        }
    }

    private record Key(String meshName, RoutingId rid, long generation) {}

    private record OwnerToken(String ownerId, long leaseGeneration) {
        private boolean matches(ZLinkLocationOwnerToken found) {
            return ownerId.equals(found.ownerId()) && leaseGeneration == found.leaseGeneration();
        }
    }

    private record VerifiedOwner(OwnerToken token, Instant expiresAt) {
        private PeerAuthorityFence toFence(Key key) {
            return new PeerAuthorityFence(
                    key.rid(), key.generation(), token.ownerId(), token.leaseGeneration());
        }
    }

    private static final class PeerEntry {
        private volatile ZLinkMeshNodeDescriptor descriptor;
        private long appliedDescriptorSeq;
        private volatile VerifiedOwner verified;
        private long appliedLeaseSeq;
        private CompletableFuture<Optional<PeerAuthorityFence>> inFlight;
        private volatile boolean removed;
    }
}
