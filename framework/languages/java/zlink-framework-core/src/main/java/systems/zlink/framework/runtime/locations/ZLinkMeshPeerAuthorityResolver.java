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
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseMissing;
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
import java.util.concurrent.Executor;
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
public final class ZLinkMeshPeerAuthorityResolver
        implements PeerAuthorityResolver, ZLinkLocationRepository.PeerOwnerReadObserver {
    private static final int PAGE_SIZE = 128;

    private final ZLinkLocationRuntime localRuntime;
    private final ZLinkLocationRepository store;
    private final Predicate<Instant> storeTimeReached;
    private final Executor completionExecutor;
    private final ConcurrentHashMap<String, BiPredicate<RoutingId, Long>> routeRetentionByMesh =
            new ConcurrentHashMap<>();
    private volatile StoreState state = new StoreState(0L);

    public void bindRouteRetention(String meshName, BiPredicate<RoutingId, Long> retainsRoute) {
        Objects.requireNonNull(meshName, "meshName");
        Objects.requireNonNull(retainsRoute, "retainsRoute");
        routeRetentionByMesh.put(meshName, retainsRoute);
    }

    public ZLinkMeshPeerAuthorityResolver(ZLinkLocationRepository store) {
        this(store, expiresAt -> false, null, ZLinkExecutionSubmission.infrastructureExecutor());
    }

    public ZLinkMeshPeerAuthorityResolver(
            ZLinkLocationRepository store, ZLinkLocationRuntime localRuntime) {
        this(
                store,
                localRuntime == null ? expiresAt -> false : localRuntime::hasStoreTimeReached,
                localRuntime,
                ZLinkExecutionSubmission.infrastructureExecutor());
    }

    ZLinkMeshPeerAuthorityResolver(
            ZLinkLocationRepository store, Predicate<Instant> storeTimeReached) {
        this(store, storeTimeReached, null, ZLinkExecutionSubmission.infrastructureExecutor());
    }

    ZLinkMeshPeerAuthorityResolver(
            ZLinkLocationRepository store,
            Predicate<Instant> storeTimeReached,
            Executor completionExecutor) {
        this(store, storeTimeReached, null, completionExecutor);
    }

    private ZLinkMeshPeerAuthorityResolver(
            ZLinkLocationRepository store,
            Predicate<Instant> storeTimeReached,
            ZLinkLocationRuntime localRuntime,
            Executor completionExecutor) {
        this.localRuntime = localRuntime;
        this.store = Objects.requireNonNull(store, "store");
        this.storeTimeReached = Objects.requireNonNull(storeTimeReached, "storeTimeReached");
        this.completionExecutor = Objects.requireNonNull(completionExecutor, "completionExecutor");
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
    @Override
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
            completionExecutor.execute(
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
                if (isCurrentEntry(currentState, entry))
                    applyDescriptor(currentState, key, entry, readIdentity.sequence(), descriptor);
            }
        }
        pruneAbsentEntries(currentState, meshName, readIdentity, seen, isConnected);
    }

    /** Only a successful, complete discovery scan can establish absence (§10). */
    public void completeScan(String meshName, ReadIdentity identity) {
        StoreState current = state;
        if (identity.storeEpoch() != current.epoch()) return;
        current.peers()
                .forEach(
                        (key, entry) -> {
                            if (!key.meshName().equals(meshName)) return;
                            synchronized (entry) {
                                if (isCurrentEntry(current, entry)
                                        && entry.appliedDescriptorSeq < identity.sequence()) {
                                    entry.appliedDescriptorSeq = identity.sequence();
                                    entry.missing = true;
                                }
                            }
                        });
    }

    public boolean isDescriptorMissingFromScan(String meshName, RoutingId rid, long generation) {
        if (meshName == null || rid == null || generation == 0) return false;
        StoreState current = state;
        PeerEntry entry = current.peers().get(new Key(meshName, rid, generation));
        if (entry == null) return false;
        synchronized (entry) {
            return isCurrentEntry(current, entry) && entry.missing;
        }
    }

    @Override
    public void onEndedAdmissionRemoved(
            String meshName, RoutingId peerRid, long lifecycleGeneration) {
        if (meshName == null || peerRid == null || lifecycleGeneration == 0) return;
        StoreState current = state;
        PeerEntry entry = current.peers().get(new Key(meshName, peerRid, lifecycleGeneration));
        if (entry == null) return;
        synchronized (entry) {
            if (isCurrentEntry(current, entry)
                    && entry.verified != null
                    && entry.verified.gracefulRelease()) {
                entry.verified = null;
            }
        }
    }

    @Override
    public boolean excludesChannelTarget(String meshName, RoutingId rid, long generation) {
        StoreState current = state;
        PeerEntry entry = current.peers().get(new Key(meshName, rid, generation));
        if (entry == null) return false;
        VerifiedOwner verified;
        synchronized (entry) {
            if (!isCurrentEntry(current, entry)) return false;
            if (entry.missing) return true;
            verified = entry.verified;
            if (verified == null) return entry.appliedLeaseSeq != 0;
            if (verified.gracefulRelease()) return true;
        }
        return storeTimeReached.test(verified.expiresAt());
    }

    /** Applies descriptors read from any Store path to already-tracked entries only (§4.1). */
    @Override
    public void onMeshNodesRead(
            ReadIdentity readIdentity, List<ZLinkMeshNodeDescriptor> descriptors) {
        StoreState currentState = state;
        if (readIdentity == null
                || descriptors == null
                || readIdentity.storeEpoch() != currentState.epoch()) {
            return;
        }
        for (ZLinkMeshNodeDescriptor descriptor : descriptors) {
            Key key =
                    new Key(
                            descriptor.meshName(),
                            descriptor.rid(),
                            descriptor.lifecycleGeneration());
            PeerEntry entry = currentState.peers().get(key);
            if (entry == null) continue;
            synchronized (entry) {
                if (isCurrentEntry(currentState, entry))
                    applyDescriptor(currentState, key, entry, readIdentity.sequence(), descriptor);
            }
        }
    }

    /**
     * Applies one owner's lease answer directly to already-tracked peers indexed under that owner,
     * without scanning unrelated peers (§4.1).
     */
    @Override
    public void onOwnerLeaseRead(
            String ownerId, ReadIdentity readIdentity, ZLinkOwnerLeaseReadResult result) {
        StoreState currentState = state;
        if (ownerId == null
                || readIdentity == null
                || result == null
                || readIdentity.storeEpoch() != currentState.epoch()) {
            return;
        }
        Set<Key> keys = currentState.peersByOwner().get(ownerId);
        if (keys == null || keys.isEmpty()) return;
        List<Runnable> completions = null;
        for (Key key : keys) {
            PeerEntry entry = currentState.peers().get(key);
            if (entry == null) continue;
            CompletableFuture<Optional<PeerAuthorityFence>> waiter = null;
            VerifiedOwner updated = null;
            synchronized (entry) {
                if (!isCurrentEntry(currentState, entry)
                        || entry.descriptor == null
                        || !ownerId.equals(entry.descriptor.ownerId())) {
                    continue;
                }
                updated =
                        applyLease(
                                key,
                                entry,
                                readIdentity.sequence(),
                                tokenOf(entry.descriptor),
                                result);
                if (updated != null && entry.inFlight != null) {
                    waiter = entry.inFlight;
                }
            }
            if (waiter != null) {
                var expectedWaiter = waiter;
                var expectedVerified = updated;
                if (completions == null) completions = new ArrayList<>(1);
                completions.add(
                        () ->
                                completeIfStillCurrent(
                                        currentState,
                                        key,
                                        entry,
                                        expectedWaiter,
                                        expectedVerified));
            }
        }
        if (completions != null) {
            List<Runnable> batch = completions;
            completionExecutor.execute(
                    () -> {
                        for (var complete : batch) complete.run();
                    });
        }
    }

    private void completeIfStillCurrent(
            StoreState expectedState,
            Key key,
            PeerEntry entry,
            CompletableFuture<Optional<PeerAuthorityFence>> expectedWaiter,
            VerifiedOwner expectedVerified) {
        Optional<PeerAuthorityFence> value = null;
        synchronized (entry) {
            if (isCurrentEntry(expectedState, entry)
                    && entry.inFlight == expectedWaiter
                    && entry.descriptor != null
                    && expectedVerified.token().equals(tokenOf(entry.descriptor))) {
                VerifiedOwner current = usableVerifiedForInboundSource(key, entry);
                if (current != null && current.token().equals(expectedVerified.token())) {
                    entry.inFlight = null;
                    value = Optional.of(current.toFence(key));
                }
            }
        }
        if (value != null) {
            expectedWaiter.complete(value);
        }
    }

    private boolean isCurrentEntry(StoreState expectedState, PeerEntry entry) {
        return state == expectedState && !entry.removed;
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
                    && !storeTimeReached.test(fast.expiresAt())
                    && (!fast.gracefulRelease() || retainsRoute(key))) {
                return CompletableFuture.completedFuture(Optional.of(fast.toFence(key)));
            }
            CompletableFuture<Optional<PeerAuthorityFence>> existing;
            CompletableFuture<Optional<PeerAuthorityFence>> created = null;
            ZLinkMeshNodeDescriptor descriptor;
            synchronized (entry) {
                if (!isCurrentEntry(currentState, entry)) continue;
                VerifiedOwner current = usableVerifiedForInboundSource(key, entry);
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
                verifyLease(key, currentState, entry, descriptor, created, true);
            } else {
                findAndVerify(key, currentState, entry, created, true);
            }
            return created;
        }
    }

    private void findAndVerify(
            Key key,
            StoreState currentState,
            PeerEntry entry,
            CompletableFuture<Optional<PeerAuthorityFence>> target,
            boolean allowRereadOnMismatch) {
        ReadIdentity descIdentity = ZLinkOwnerLeaseReadOrder.begin(currentState.epoch());
        CompletionStage<Optional<ZLinkMeshNodeDescriptor>> foundStage;
        try {
            foundStage = find(key, null);
        } catch (Throwable failure) {
            finishValidation(currentState, key, entry, target, failure);
            return;
        }
        foundStage.whenComplete(
                (found, failure) -> {
                    if (failure != null || found.isEmpty()) {
                        finishValidation(currentState, key, entry, target, failure);
                        return;
                    }
                    ZLinkMeshNodeDescriptor nextDescriptor = null;
                    boolean current;
                    synchronized (entry) {
                        current = isCurrentEntry(currentState, entry);
                        if (current) {
                            applyDescriptor(
                                    currentState,
                                    key,
                                    entry,
                                    descIdentity.sequence(),
                                    found.orElseThrow());
                            if (usableVerifiedForInboundSource(key, entry) == null)
                                nextDescriptor = entry.descriptor;
                        }
                    }
                    if (!current || nextDescriptor == null) {
                        finishValidation(currentState, key, entry, target, null);
                        return;
                    }
                    verifyLease(
                            key,
                            currentState,
                            entry,
                            nextDescriptor,
                            target,
                            allowRereadOnMismatch);
                });
    }

    private void verifyLease(
            Key key,
            StoreState currentState,
            PeerEntry entry,
            ZLinkMeshNodeDescriptor descriptor,
            CompletableFuture<Optional<PeerAuthorityFence>> target,
            boolean allowRereadOnMismatch) {
        OwnerToken expectedToken = tokenOf(descriptor);
        ReadIdentity leaseIdentity = ZLinkOwnerLeaseReadOrder.begin(currentState.epoch());
        CompletionStage<ZLinkOwnerLeaseReadResult> leaseStage;
        try {
            leaseStage = store.readOwnerLease(descriptor.ownerId(), () -> false);
        } catch (Throwable failure) {
            finishValidation(currentState, key, entry, target, failure);
            return;
        }
        leaseStage.whenComplete(
                (result, failure) -> {
                    if (failure != null) {
                        finishValidation(currentState, key, entry, target, failure);
                        return;
                    }
                    boolean rereadDescriptor = false;
                    ZLinkMeshNodeDescriptor updatedDescriptor = null;
                    synchronized (entry) {
                        if (isCurrentEntry(currentState, entry)) {
                            applyLease(key, entry, leaseIdentity.sequence(), expectedToken, result);
                            if (usableVerifiedForInboundSource(key, entry) == null
                                    && allowRereadOnMismatch) {
                                boolean descriptorTokenChanged =
                                        entry.descriptor != null
                                                && !tokenOf(entry.descriptor).equals(expectedToken);
                                boolean leaseTokenMismatch =
                                        result instanceof ZLinkOwnerLeaseFound found
                                                && !expectedToken.matches(found.token());
                                if (descriptorTokenChanged) {
                                    // A newer descriptor was already observed; verify it directly
                                    // instead of overwriting it with another find().
                                    updatedDescriptor = entry.descriptor;
                                } else if (leaseTokenMismatch) {
                                    rereadDescriptor = true;
                                }
                            }
                        }
                    }
                    if (updatedDescriptor != null) {
                        verifyLease(key, currentState, entry, updatedDescriptor, target, false);
                    } else if (rereadDescriptor) {
                        findAndVerify(key, currentState, entry, target, false);
                    } else {
                        finishValidation(currentState, key, entry, target, null);
                    }
                });
    }

    private void applyDescriptor(
            StoreState currentState,
            Key key,
            PeerEntry entry,
            long sequence,
            ZLinkMeshNodeDescriptor descriptor) {
        if (!ZLinkOwnerLeaseReadOrder.shouldApply(entry.appliedDescriptorSeq, sequence)) return;
        ZLinkMeshNodeDescriptor previous = entry.descriptor;
        entry.appliedDescriptorSeq = sequence;
        entry.descriptor = descriptor;
        entry.missing = false;
        if (previous == null || !previous.ownerId().equals(descriptor.ownerId())) {
            if (previous != null) unindexOwner(currentState, previous.ownerId(), key);
            indexOwner(currentState, descriptor.ownerId(), key);
        }
        // A repeated descriptor does not supersede an in-flight lease read (§4.1).
        if (previous == null || !tokenOf(previous).equals(tokenOf(descriptor))) {
            entry.tokenSinceSeq = sequence;
            entry.appliedLeaseSeq = 0;
            entry.verified = null;
        }
    }

    private VerifiedOwner applyLease(
            Key key,
            PeerEntry entry,
            long sequence,
            OwnerToken expectedToken,
            ZLinkOwnerLeaseReadResult result) {
        if (entry.descriptor == null
                || !tokenOf(entry.descriptor).equals(expectedToken)
                || sequence < entry.tokenSinceSeq
                || !ZLinkOwnerLeaseReadOrder.shouldApply(entry.appliedLeaseSeq, sequence)) {
            return null;
        }
        entry.appliedLeaseSeq = sequence;
        if (result instanceof ZLinkOwnerLeaseFound found
                && expectedToken.matches(found.token())
                && found.leaseExpiresAt().isAfter(found.storeNow())
                && !storeTimeReached.test(found.leaseExpiresAt())) {
            VerifiedOwner next = new VerifiedOwner(expectedToken, found.leaseExpiresAt(), false);
            entry.verified = next;
            return next;
        }
        if (result instanceof ZLinkOwnerLeaseMissing missing
                && missing.storeNow() != null
                && entry.verified != null
                && entry.verified.token().equals(expectedToken)
                && missing.storeNow().isBefore(entry.verified.expiresAt())
                && !storeTimeReached.test(entry.verified.expiresAt())
                && hasRetainedRouteForGracefulRelease(key)) {
            entry.verified =
                    entry.verified.gracefulRelease()
                            ? entry.verified
                            : new VerifiedOwner(
                                    entry.verified.token(), entry.verified.expiresAt(), true);
            return null;
        }
        entry.verified = null;
        return null;
    }

    private void finishValidation(
            StoreState currentState,
            Key key,
            PeerEntry entry,
            CompletableFuture<Optional<PeerAuthorityFence>> target,
            Throwable failure) {
        Optional<PeerAuthorityFence> value = Optional.empty();
        Throwable toFail = null;
        synchronized (entry) {
            if (entry.inFlight == target) entry.inFlight = null;
            if (isCurrentEntry(currentState, entry)) {
                VerifiedOwner current = usableVerifiedForInboundSource(key, entry);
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
                                            || (!existing.missing
                                                    && usableVerifiedForTarget(existing) != null)
                                            || existing.inFlight != null) {
                                        return existing;
                                    }
                                    if (existing.descriptor != null) {
                                        unindexOwner(
                                                currentState, existing.descriptor.ownerId(), key);
                                    }
                                    existing.removed = true;
                                    return null;
                                }
                            });
        }
    }

    private VerifiedOwner usableVerifiedForTarget(PeerEntry entry) {
        VerifiedOwner current = entry.verified;
        if (current == null) return null;
        if (storeTimeReached.test(current.expiresAt())) {
            entry.verified = null;
            return null;
        }
        return current.gracefulRelease() ? null : current;
    }

    private VerifiedOwner usableVerifiedForInboundSource(Key key, PeerEntry entry) {
        VerifiedOwner current = entry.verified;
        if (current == null) return null;
        if (storeTimeReached.test(current.expiresAt())) {
            entry.verified = null;
            return null;
        }
        if (current.gracefulRelease() && !retainsRoute(key)) {
            entry.verified = null;
            return null;
        }
        return current;
    }

    private boolean retainsRoute(Key key) {
        BiPredicate<RoutingId, Long> retains = routeRetentionByMesh.get(key.meshName());
        return retains == null || retains.test(key.rid(), key.generation());
    }

    private boolean hasRetainedRouteForGracefulRelease(Key key) {
        BiPredicate<RoutingId, Long> retains = routeRetentionByMesh.get(key.meshName());
        return retains != null && retains.test(key.rid(), key.generation());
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

    private static void indexOwner(StoreState currentState, String ownerId, Key key) {
        currentState
                .peersByOwner()
                .compute(
                        ownerId,
                        (ignored, keys) -> {
                            Set<Key> next = keys == null ? ConcurrentHashMap.newKeySet() : keys;
                            next.add(key);
                            return next;
                        });
    }

    private static void unindexOwner(StoreState currentState, String ownerId, Key key) {
        currentState
                .peersByOwner()
                .computeIfPresent(
                        ownerId,
                        (ignored, keys) -> {
                            keys.remove(key);
                            return keys.isEmpty() ? null : keys;
                        });
    }

    private record StoreState(
            long epoch,
            ConcurrentHashMap<Key, PeerEntry> peers,
            ConcurrentHashMap<String, Set<Key>> peersByOwner) {
        StoreState(long epoch) {
            this(epoch, new ConcurrentHashMap<>(), new ConcurrentHashMap<>());
        }
    }

    private record Key(String meshName, RoutingId rid, long generation) {}

    private record OwnerToken(String ownerId, long leaseGeneration) {
        private boolean matches(ZLinkLocationOwnerToken found) {
            return ownerId.equals(found.ownerId()) && leaseGeneration == found.leaseGeneration();
        }
    }

    private record VerifiedOwner(OwnerToken token, Instant expiresAt, boolean gracefulRelease) {
        private PeerAuthorityFence toFence(Key key) {
            return new PeerAuthorityFence(
                    key.rid(), key.generation(), token.ownerId(), token.leaseGeneration());
        }
    }

    private static final class PeerEntry {
        private volatile ZLinkMeshNodeDescriptor descriptor;
        private long appliedDescriptorSeq;
        private long tokenSinceSeq;
        private boolean missing;
        private volatile VerifiedOwner verified;
        private long appliedLeaseSeq;
        private CompletableFuture<Optional<PeerAuthorityFence>> inFlight;
        private volatile boolean removed;
    }
}
