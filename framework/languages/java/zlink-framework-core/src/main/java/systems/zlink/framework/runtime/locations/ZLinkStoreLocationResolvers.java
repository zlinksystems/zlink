package systems.zlink.framework.runtime.locations;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.locations.ZLinkLocationRole;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkObjectCapability;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectPeer;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectPeerResolver;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationStoreFailure;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocation;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocationState;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementTarget;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceMessageFollowWireCodec;
import systems.zlink.framework.spots.ZLinkSpotKind;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

/** Resolves public handles from durable authority without legacy location rows. */
public final class ZLinkStoreLocationResolvers
        implements ZLinkAutoConnectPeerResolver, AutoCloseable {
    private static final int DESCRIPTOR_SCAN_PAGE_ITEMS = 1000;
    private final ZLinkRegisteredLocationStores stores;
    private final ZLinkLiveLocationRows liveRows;
    private final Duration routeCacheMaxAge;
    private final Map<String, CachedRoute<SpotRoute>> spotRoutes = new ConcurrentHashMap<>();
    // Entries exist only while a store resolution is in flight. All changes to a key's
    // read eligibility, joinable single-flight read, and positive route use spotRoutes.compute
    // for the same key.
    private final Map<String, SpotInFlight> spotInFlight = new ConcurrentHashMap<>();

    private static final class SpotInFlight {
        private SpotRouteRead joinable;
        private final Set<SpotRouteRead> cacheable = new HashSet<>();
    }

    private static final class SpotRouteRead {
        private final CompletableFuture<SpotRoute> sharedFuture;
        private final long startedAtNanos;
        private String storeVersion;

        private SpotRouteRead(CompletableFuture<SpotRoute> sharedFuture, long startedAtNanos) {
            this.sharedFuture = sharedFuture;
            this.startedAtNanos = startedAtNanos;
        }
    }

    private record SpotReadAcquisition(SpotRouteRead read, boolean joined) {}

    private final Map<String, CachedRoute<ActorRoute>> actorRoutes = new ConcurrentHashMap<>();
    private final Map<String, PlacementObservation> placement = new HashMap<>();
    private long placementRevision;
    private boolean closed;

    // A null node list means discovery has not observed this mesh yet. An empty list is a
    // published observation and must produce Unavailable rather than waiting for another poll.
    private record PlacementObservation(
            List<ZLinkMeshNodeDescriptor> nodes, CompletableFuture<Void> changed, long revision) {
        private PlacementObservation() {
            this(null, new CompletableFuture<>(), 0);
        }
    }

    /** Receives each complete MeshNode snapshot from discovery. */
    public interface MeshNodesListener {
        default long storeEpoch() {
            return 0L;
        }

        default void onFullScan(
                String meshName, ZLinkOwnerLeaseReadOrder.ReadIdentity readIdentity) {}

        void onListed(
                String meshName,
                ZLinkOwnerLeaseReadOrder.ReadIdentity readIdentity,
                List<ZLinkMeshNodeDescriptor> nodes);
    }

    private MeshNodesListener meshNodesListed = (meshName, readIdentity, nodes) -> {};
    private Runnable routeReadAdmission = () -> {};

    /** Receives each complete MeshNode list that discovery read for a MeshName of this host. */
    public void meshNodesListed(MeshNodesListener listener) {
        meshNodesListed = Objects.requireNonNull(listener, "listener");
    }

    public void routeReadAdmission(Runnable admission) {
        routeReadAdmission = Objects.requireNonNull(admission);
    }

    private record CommunicationFailure(long sequence, long nanos) {}

    private final AtomicBoolean authorityStoreFailure = new AtomicBoolean();
    private final AtomicReference<CommunicationFailure> lastAuthorityCommunicationFailure =
            new AtomicReference<>();
    private final AtomicBoolean backgroundRefreshInFlight = new AtomicBoolean();
    private volatile long renewIntervalNanos;
    private volatile Predicate<Instant> storeTimeReached = expiresAt -> false;
    private volatile LongSupplier nanoTime = System::nanoTime;

    /**
     * Configures §7.3 route cache expiration and Store-outage retry throttling.
     *
     * @param renewInterval positive minimum interval between Store retries while unreachable
     * @param storeTimeReached §5.1 check for whether confirmed Store time reached {@code ExpiresAt}
     */
    public void configureRouteCache(Duration renewInterval, Predicate<Instant> storeTimeReached) {
        configureRouteCache(renewInterval, storeTimeReached, System::nanoTime);
    }

    void configureRouteCache(
            Duration renewInterval, Predicate<Instant> storeTimeReached, LongSupplier nanoTime) {
        this.renewIntervalNanos = boundedNanos(requirePositive(renewInterval, "renewInterval"));
        this.storeTimeReached = Objects.requireNonNull(storeTimeReached, "storeTimeReached");
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
    }

    public ZLinkStoreLocationResolvers(
            ZLinkRegisteredLocationStores stores, ZLinkLocationOptions options) {
        this(stores, ZLinkLiveLocationRows.create(stores, options));
    }

    public ZLinkStoreLocationResolvers(
            ZLinkRegisteredLocationStores stores, ZLinkLiveLocationRows liveRows) {
        this.stores = Objects.requireNonNull(stores, "stores");
        this.liveRows = Objects.requireNonNull(liveRows, "liveRows");
        this.routeCacheMaxAge = liveRows.routeCacheMaxAge();
        this.renewIntervalNanos =
                boundedNanos(
                        requirePositive(
                                liveRows.ownerLeaseRenewInterval(), "ownerLeaseRenewInterval"));
    }

    public CompletionStage<SpotRoute> resolveSpot(String spotId) {
        // §5: a closed host starts no new work, whether or not it already knows the location.
        routeReadAdmission.run();
        CacheLookup<SpotRoute> cached =
                lookup(spotRoutes, spotId, nanoTime.getAsLong(), storeTimeReached);
        if (cached.hit() != null) {
            return CompletableFuture.completedFuture(cached.hit());
        }
        CachedRoute<SpotRoute> stale = cached.entry();
        if (stale != null && isAuthorityUnreachable()) {
            maybeStartBackgroundRefresh(() -> readSpotNonJoinable(spotId, this::isClosed));
            return CompletableFuture.completedFuture(stale.value());
        }
        if (routeCacheMaxAge.isZero()) {
            return readSpotNonJoinable(spotId, () -> false)
                    .handle(
                            (value, failure) ->
                                    fallbackOrRethrow(spotRoutes, spotId, stale, value, failure));
        }
        return resolveSpotJoinable(spotId, stale, true);
    }

    private CompletionStage<SpotRoute> resolveSpotJoinable(
            String spotId, CachedRoute<SpotRoute> stale, boolean allowRetryOnNonReady) {
        SpotReadAcquisition acquisition = beginOrJoinSpotRead(spotId);
        SpotRouteRead read = acquisition.read();
        if (!acquisition.joined()) {
            startJoinableSpotRead(spotId, read);
        }
        if (!acquisition.joined() || !allowRetryOnNonReady) {
            return read.sharedFuture.handle(
                    (value, failure) ->
                            fallbackOrRethrow(spotRoutes, spotId, stale, value, failure));
        }
        return read.sharedFuture
                .handle(
                        (value, failure) -> {
                            if (failure != null) {
                                return CompletableFuture.completedFuture(
                                        fallbackOrRethrow(
                                                spotRoutes, spotId, stale, value, failure));
                            }
                            if (value != null
                                    && value.authorityState()
                                            == ZLinkServiceAuthorityPayloadCodec.State.READY) {
                                return CompletableFuture.completedFuture(value);
                            }
                            CacheLookup<SpotRoute> refreshed =
                                    lookup(
                                            spotRoutes,
                                            spotId,
                                            nanoTime.getAsLong(),
                                            storeTimeReached);
                            if (refreshed.hit() != null) {
                                return CompletableFuture.completedFuture(refreshed.hit());
                            }
                            return resolveSpotJoinable(spotId, refreshed.entry(), false);
                        })
                .thenCompose(Function.identity());
    }

    private void startJoinableSpotRead(String spotId, SpotRouteRead pending) {
        long readSequence = ZLinkOwnerLeaseReadOrder.nextSequence();
        CompletionStage<SpotRoute> stage;
        try {
            stage =
                    observeAuthorityRead(
                                    readSequence,
                                    stores.unifiedStore()
                                            .read(ZLinkAuthorityKeyCodec.spot(spotId), () -> false))
                            .thenCompose(read -> resolveReadySpot(spotId, read, pending));
        } catch (RuntimeException | Error failure) {
            endSpotRead(spotId, pending);
            pending.sharedFuture.completeExceptionally(failure);
            return;
        }
        stage.whenComplete(
                (value, failure) -> {
                    endSpotRead(spotId, pending);
                    if (failure != null) {
                        pending.sharedFuture.completeExceptionally(failure);
                    } else {
                        pending.sharedFuture.complete(value);
                    }
                });
    }

    private CompletionStage<SpotRoute> readSpotNonJoinable(
            String spotId, ZLinkStoreCancellation cancellation) {
        SpotRouteRead pending = beginNonJoinableSpotRead(spotId);
        long readSequence = ZLinkOwnerLeaseReadOrder.nextSequence();
        try {
            return observeAuthorityRead(
                            readSequence,
                            stores.unifiedStore()
                                    .read(ZLinkAuthorityKeyCodec.spot(spotId), cancellation))
                    .thenCompose(read -> resolveReadySpot(spotId, read, pending))
                    .whenComplete((value, failure) -> endSpotRead(spotId, pending));
        } catch (RuntimeException | Error failure) {
            endSpotRead(spotId, pending);
            return CompletableFuture.failedFuture(failure);
        }
    }

    public CompletionStage<ActorRoute> resolveActor(String actorId) {
        routeReadAdmission.run();
        CacheLookup<ActorRoute> cached =
                lookup(actorRoutes, actorId, nanoTime.getAsLong(), storeTimeReached);
        if (cached.hit() != null) {
            return CompletableFuture.completedFuture(cached.hit());
        }
        CachedRoute<ActorRoute> stale = cached.entry();
        if (stale != null && isAuthorityUnreachable()) {
            maybeStartBackgroundRefresh(() -> readActor(actorId, actorRoutes, this::isClosed));
            return CompletableFuture.completedFuture(stale.value());
        }
        try {
            return readActor(actorId, actorRoutes, () -> false)
                    .handle(
                            (value, failure) ->
                                    fallbackOrRethrow(actorRoutes, actorId, stale, value, failure));
        } catch (RuntimeException | Error failure) {
            CachedRoute<ActorRoute> fallback = fallbackRoute(actorRoutes, actorId, stale, failure);
            if (fallback != null) {
                return CompletableFuture.completedFuture(fallback.value());
            }
            throw failure;
        }
    }

    /** Reads current authority directly; a failed read preserves the positive route cache. */
    public CompletionStage<ActorRoute> readActor(String actorId) {
        return readActor(actorId, actorRoutes);
    }

    /**
     * Reads current authority for a public {@code Find}. The result is an observation: it neither
     * stores nor removes a positive route, so only a request resolution decides which owner later
     * requests use (04-actor-model §6.6, 08-routing §2.2).
     */
    public CompletionStage<ActorRoute> findActor(String actorId) {
        return readActor(actorId, null);
    }

    public CompletionStage<ActorRoute> readActorSessionBindingRoute(ZLinkBackendActorRef actor) {
        long startedAtNanos = nanoTime.getAsLong();
        return readActorAuthority(actor.actorId())
                .thenCompose(
                        read ->
                                resolveReadyActor(
                                                actor.actorId(), read, actorRoutes, startedAtNanos)
                                        .thenApply(
                                                route ->
                                                        requireSessionBindingRoute(
                                                                actor, read, route)));
    }

    private static ActorRoute requireSessionBindingRoute(
            ZLinkBackendActorRef actor, ZLinkAuthorityReadResult authority, ActorRoute route) {
        if (authority instanceof ZLinkAuthorityMissing) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.NOT_FOUND,
                    "Actor authority was not found: " + actor.actorId());
        }
        if (route != null && route.actorRef().objectGeneration() != actor.generation()) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    "Actor session binding ObjectGeneration differs from the current Actor: "
                            + actor.actorId());
        }
        if (route == null
                || !route.actorRef().nodeRid().equals(actor.nodeRid())
                || route.authorityOwnerGeneration() <= 0) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Actor session binding route is unavailable: " + actor.actorId());
        }
        return route;
    }

    private CompletionStage<ActorRoute> readActor(
            String actorId, Map<String, CachedRoute<ActorRoute>> cache) {
        return readActor(actorId, cache, () -> false);
    }

    private CompletionStage<ActorRoute> readActor(
            String actorId,
            Map<String, CachedRoute<ActorRoute>> cache,
            ZLinkStoreCancellation cancellation) {
        long startedAtNanos = nanoTime.getAsLong();
        return readActorAuthority(actorId, cancellation)
                .thenCompose(read -> resolveReadyActor(actorId, read, cache, startedAtNanos));
    }

    private CompletionStage<ZLinkAuthorityReadResult> readActorAuthority(String actorId) {
        return readActorAuthority(actorId, () -> false);
    }

    private CompletionStage<ZLinkAuthorityReadResult> readActorAuthority(
            String actorId, ZLinkStoreCancellation cancellation) {
        routeReadAdmission.run();
        long readSequence = ZLinkOwnerLeaseReadOrder.nextSequence();
        return observeAuthorityRead(
                readSequence,
                stores.unifiedStore().read(ZLinkAuthorityKeyCodec.actor(actorId), cancellation));
    }

    @Override
    public CompletionStage<List<ZLinkAutoConnectPeer>> listPeers(
            ZLinkAutoConnectType type, String meshName, ZLinkLocationRole role) {
        return listPeers(type, meshName, role, () -> false);
    }

    @Override
    public CompletionStage<List<ZLinkAutoConnectPeer>> listPeers(
            ZLinkAutoConnectType type,
            String meshName,
            ZLinkLocationRole role,
            ZLinkStoreCancellation.Admission cancellation) {
        // Placement and shutdown lookups do not establish discovery absence.
        return readPeers(type, meshName, role, cancellation, DiscoveryScan::rows);
    }

    @Override
    public CompletionStage<DiscoveryScan> scanPeers(
            ZLinkAutoConnectType type,
            String meshName,
            ZLinkLocationRole role,
            ZLinkStoreCancellation.Admission cancellation) {
        return readPeers(type, meshName, role, cancellation, Function.identity());
    }

    // A closed resolver returns the original cancelled future to both callers.
    private <T> CompletionStage<T> readPeers(
            ZLinkAutoConnectType type,
            String meshName,
            ZLinkLocationRole role,
            ZLinkStoreCancellation.Admission cancellation,
            Function<DiscoveryScan, T> result) {
        long startedRevision;
        synchronized (placement) {
            if (closed) return stoppedPlacement();
            placement.computeIfAbsent(meshName, ignored -> new PlacementObservation());
            startedRevision = ++placementRevision;
        }
        ZLinkStoreCancellation.Admission admission =
                () -> {
                    synchronized (placement) {
                        return closed || cancellation.isCancellationRequested();
                    }
                };
        ZLinkOwnerLeaseReadOrder.ReadIdentity listIdentity =
                ZLinkOwnerLeaseReadOrder.begin(meshNodesListed.storeEpoch());
        return listMeshNodes(stores.unifiedStore(), meshName, null, new ArrayList<>(), admission)
                .thenCompose(
                        nodes -> {
                            if (admission.isCancellationRequested()) return stoppedPlacement();
                            // A successful descriptor list read proves the Store is reachable
                            // unless a later authority read already recorded a newer failure.
                            clearCommunicationFailureIfNotOlder(listIdentity.sequence());
                            // Notify execution right and peer owner tracking as soon as the
                            // descriptor list arrives, before waiting on owner lease reads.
                            meshNodesListed.onListed(meshName, listIdentity, nodes);
                            return liveRows.scanMeshNodes(nodes, admission)
                                    .thenCompose(
                                            scan -> {
                                                if (admission.isCancellationRequested())
                                                    return stoppedPlacement();
                                                if (scan.firstFailure() != null) {
                                                    return CompletableFuture.failedFuture(
                                                            scan.firstFailure());
                                                }
                                                return CompletableFuture.completedFuture(
                                                        scan.liveNodes());
                                            });
                        })
                .thenCompose(
                        nodes ->
                                admission.isCancellationRequested()
                                        ? stoppedPlacement()
                                        : CompletableFuture.completedFuture(nodes))
                .thenApply(nodes -> publishPlacementScan(meshName, startedRevision, nodes))
                .thenApply(
                        nodes ->
                                nodes.stream()
                                        .map(
                                                node ->
                                                        new ZLinkAutoConnectPeer(
                                                                type,
                                                                node.meshName(),
                                                                node.rid(),
                                                                role == null
                                                                        ? ZLinkLocationRole.ROUTER
                                                                        : role,
                                                                node.endpoint(),
                                                                node.placementWeight(),
                                                                node.state(),
                                                                node.lifecycleGeneration(),
                                                                Map.of(
                                                                        ZLinkAutoConnectPlanner
                                                                                .SECURITY_IDENTITY_METADATA_KEY,
                                                                        node.securityIdentity()),
                                                                node.objectCapabilities().stream()
                                                                        .filter(
                                                                                capability ->
                                                                                        capability
                                                                                                        .objectKind()
                                                                                                == ZLinkPlacementObjectKind
                                                                                                        .ACTOR)
                                                                        .map(
                                                                                capability ->
                                                                                        "actor:"
                                                                                                + capability
                                                                                                        .stableType())
                                                                        .toList(),
                                                                node.ownerId(),
                                                                node.leaseGeneration(),
                                                                node.updatedAt(),
                                                                node.objectRole(),
                                                                !node.channelWeights().isEmpty()))
                                        .toList())
                .thenApply(
                        rows ->
                                result.apply(
                                        new DiscoveryScan(
                                                rows,
                                                () -> {
                                                    if (type == ZLinkAutoConnectType.ROUTE_MESH)
                                                        meshNodesListed.onFullScan(
                                                                meshName, listIdentity);
                                                })));
    }

    private List<ZLinkMeshNodeDescriptor> publishPlacementScan(
            String meshName, long startedRevision, List<ZLinkMeshNodeDescriptor> nodes) {
        var winning = new AtomicReference<List<ZLinkMeshNodeDescriptor>>();
        updatePlacement(
                meshName,
                current -> {
                    if (current != null && current.revision() > startedRevision) {
                        winning.set(current.nodes());
                        return current;
                    }
                    var copy = List.copyOf(nodes);
                    winning.set(copy);
                    return new PlacementObservation(
                            copy, new CompletableFuture<>(), startedRevision);
                });
        List<ZLinkMeshNodeDescriptor> observed = winning.get();
        return observed != null ? observed : nodes;
    }

    private void updatePlacement(String meshName, UnaryOperator<PlacementObservation> update) {
        replacePlacement(meshName, update).ifPresent(replaced -> replaced.changed().complete(null));
    }

    /** Answers with the observation whose waiters the caller has to wake. */
    private Optional<PlacementObservation> replacePlacement(
            String meshName, UnaryOperator<PlacementObservation> update) {
        synchronized (placement) {
            if (closed) return Optional.empty();
            PlacementObservation previous = placement.get(meshName);
            PlacementObservation next = update.apply(previous);
            if (next == previous) return Optional.empty();
            placement.put(meshName, next);
            return Optional.ofNullable(previous);
        }
    }

    /** A confirmed local Store publication is another discovery observation, not a request read. */
    public CompletionStage<Void> observePublishedMeshNode(ZLinkMeshNodeDescriptor descriptor) {
        return observePublishedMeshNode(
                descriptor,
                work -> {
                    work.run();
                    return CompletableFuture.completedFuture(true);
                });
    }

    /**
     * @param whileOwned runs the change unless the Store that holds the descriptor was replaced
     */
    public CompletionStage<Void> observePublishedMeshNode(
            ZLinkMeshNodeDescriptor descriptor,
            Function<Runnable, CompletionStage<Boolean>> whileOwned) {
        var replaced = new AtomicReference<Optional<PlacementObservation>>(Optional.empty());
        return liveRows.meshNodes(List.of(descriptor))
                .thenCompose(
                        live ->
                                whileOwned.apply(
                                        () -> replaced.set(placeOwnMeshNode(descriptor, live))))
                .thenAccept(
                        ignored ->
                                replaced.get()
                                        .ifPresent(
                                                observation ->
                                                        observation.changed().complete(null)));
    }

    private Optional<PlacementObservation> placeOwnMeshNode(
            ZLinkMeshNodeDescriptor descriptor, List<ZLinkMeshNodeDescriptor> live) {
        return replacePlacement(
                descriptor.meshName(),
                previous -> {
                    List<ZLinkMeshNodeDescriptor> nodes = new ArrayList<>();
                    if (previous != null && previous.nodes() != null) {
                        for (var node : previous.nodes()) {
                            if (!node.rid().equals(descriptor.rid())) nodes.add(node);
                            else if (node.lifecycleGeneration() == descriptor.lifecycleGeneration()
                                    && node.descriptorRevision() > descriptor.descriptorRevision())
                                return previous;
                        }
                    }
                    nodes.addAll(live);
                    return new PlacementObservation(
                            List.copyOf(nodes), new CompletableFuture<>(), ++placementRevision);
                });
    }

    /** MeshNode §5.2: placement consumes the observation owned by automatic discovery. */
    public CompletionStage<ZLinkMeshNodeDescriptor> selectPlacement(
            String meshName,
            ZLinkPlacementObjectKind kind,
            String stableType,
            ZLinkInternalMeshNode source,
            Set<ZLinkPlacementTarget> excluded,
            CompletableFuture<?> terminal) {
        return selectPlacement(meshName, kind, stableType, source, excluded, terminal, false, null);
    }

    public CompletionStage<ZLinkMeshNodeDescriptor> selectPlacement(
            String meshName,
            ZLinkPlacementObjectKind kind,
            String stableType,
            ZLinkInternalMeshNode source,
            Set<ZLinkPlacementTarget> excluded,
            CompletableFuture<?> terminal,
            boolean refreshCapacity) {
        return selectPlacement(
                meshName, kind, stableType, source, excluded, terminal, refreshCapacity, null);
    }

    public CompletionStage<ZLinkMeshNodeDescriptor> selectPlacement(
            String meshName,
            ZLinkPlacementObjectKind kind,
            String stableType,
            ZLinkInternalMeshNode source,
            Set<ZLinkPlacementTarget> excluded,
            CompletableFuture<?> terminal,
            boolean refreshCapacity,
            AtomicBoolean refreshBudget) {
        AtomicBoolean budget = refreshBudget != null ? refreshBudget : new AtomicBoolean(true);
        return selectPlacementCore(
                meshName,
                kind,
                stableType,
                source,
                excluded,
                terminal,
                refreshCapacity && budget.get(),
                budget);
    }

    private CompletionStage<ZLinkMeshNodeDescriptor> selectPlacementCore(
            String meshName,
            ZLinkPlacementObjectKind kind,
            String stableType,
            ZLinkInternalMeshNode source,
            Set<ZLinkPlacementTarget> excluded,
            CompletableFuture<?> terminal,
            boolean forceRefresh,
            AtomicBoolean refreshBudget) {
        if (placementEnded(terminal)) return stoppedPlacement();
        PlacementObservation observation;
        synchronized (placement) {
            if (closed)
                return CompletableFuture.failedFuture(
                        new java.util.concurrent.CancellationException("discovery closed"));
            observation =
                    placement.computeIfAbsent(meshName, ignored -> new PlacementObservation());
        }
        boolean waitForDiscovery = false;
        if (!forceRefresh) {
            List<ZLinkMeshNodeDescriptor> live = observedLiveNodes(observation);
            PlacementDecision decision =
                    observation.nodes() == null
                            ? new PlacementDecision(List.of(), true)
                            : classifyPlacement(live, kind, stableType, source, excluded);
            boolean changed;
            synchronized (placement) {
                changed = closed || observation != placement.get(meshName);
            }
            if (changed)
                return selectPlacementCore(
                        meshName,
                        kind,
                        stableType,
                        source,
                        excluded,
                        terminal,
                        false,
                        refreshBudget);
            if (!decision.candidates().isEmpty()) {
                return CompletableFuture.completedFuture(weightedPlacement(decision.candidates()));
            }
            waitForDiscovery = decision.waitForDiscovery();
        }

        if (placementEnded(terminal)) return stoppedPlacement();
        if (!waitForDiscovery && !refreshBudget.compareAndSet(true, false)) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE, "Placement is unavailable"));
        }
        CompletionStage<?> discovery =
                waitForDiscovery ? observation.changed() : refreshPlacement(meshName, terminal);
        return untilPlacementEnds(discovery, terminal)
                .thenCompose(
                        ignored ->
                                selectPlacementCore(
                                        meshName,
                                        kind,
                                        stableType,
                                        source,
                                        excluded,
                                        terminal,
                                        false,
                                        refreshBudget));
    }

    private CompletionStage<List<ZLinkMeshNodeDescriptor>> refreshPlacement(
            String meshName, CompletableFuture<?> terminal) {
        long startedRevision;
        synchronized (placement) {
            if (closed) return stoppedPlacement();
            startedRevision = ++placementRevision;
        }
        return listLiveMeshNodes(meshName, terminal)
                .thenCompose(
                        nodes ->
                                placementEnded(terminal)
                                        ? stoppedPlacement()
                                        : CompletableFuture.completedFuture(
                                                publishPlacementScan(
                                                        meshName, startedRevision, nodes)));
    }

    private static boolean placementEnded(CompletableFuture<?> terminal) {
        return terminal != null && terminal.isDone();
    }

    private static <T> CompletableFuture<T> stoppedPlacement() {
        return CompletableFuture.failedFuture(
                new java.util.concurrent.CancellationException("Placement operation ended"));
    }

    private static CompletionStage<?> untilPlacementEnds(
            CompletionStage<?> work, CompletableFuture<?> terminal) {
        return terminal == null
                ? work
                : CompletableFuture.anyOf(work.toCompletableFuture(), terminal);
    }

    private List<ZLinkMeshNodeDescriptor> observedLiveNodes(PlacementObservation observation) {
        return observation.nodes() == null
                ? List.of()
                : observation.nodes().stream().filter(liveRows::hasObservedLiveLease).toList();
    }

    private static ZLinkMeshNodeDescriptor weightedPlacement(
            List<ZLinkMeshNodeDescriptor> candidates) {
        long total = candidates.stream().mapToLong(ZLinkMeshNodeDescriptor::placementWeight).sum();
        long choice = ThreadLocalRandom.current().nextLong(total);
        for (var candidate : candidates) {
            choice -= candidate.placementWeight();
            if (choice < 0) return candidate;
        }
        return candidates.getLast();
    }

    public record InstancePlacement(String stableType, ZLinkMeshNodeDescriptor descriptor) {}

    /**
     * Spot address messaging §4.1: infer types from serving descriptors before applying capacity.
     * The target releases {@code ended}, the record of an ended owner, before it reserves (location
     * runtime §6.1), so the slots of that record count as free on its own node.
     */
    public CompletionStage<InstancePlacement> selectInstancePlacement(
            String meshName,
            String requestedType,
            Set<RoutingId> connected,
            Optional<ZLinkPlacementAllocation> ended,
            CompletableFuture<?> terminal) {
        return selectInstancePlacement(
                meshName, requestedType, connected, ended, terminal, Set.of(), true);
    }

    public CompletionStage<InstancePlacement> selectInstancePlacement(
            String meshName,
            String requestedType,
            Set<RoutingId> connected,
            Optional<ZLinkPlacementAllocation> ended,
            CompletableFuture<?> terminal,
            Set<ZLinkPlacementTarget> excluded) {
        return selectInstancePlacement(
                meshName, requestedType, connected, ended, terminal, excluded, true);
    }

    private CompletionStage<InstancePlacement> selectInstancePlacement(
            String meshName,
            String requestedType,
            Set<RoutingId> connected,
            Optional<ZLinkPlacementAllocation> ended,
            CompletableFuture<?> terminal,
            Set<ZLinkPlacementTarget> excluded,
            boolean refreshAvailable) {
        if (placementEnded(terminal)) return stoppedPlacement();
        PlacementObservation observation;
        synchronized (placement) {
            if (closed)
                return CompletableFuture.failedFuture(
                        new java.util.concurrent.CancellationException("discovery closed"));
            observation =
                    placement.computeIfAbsent(meshName, ignored -> new PlacementObservation());
        }
        var nodes = observedLiveNodes(observation);
        var types = instanceTypes(nodes);
        String stableType = requestedType;
        if (stableType == null && types.size() > 1) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.INVALID_OPERATION,
                            "Instance Spot type is required when multiple types are registered"));
        }
        if (stableType == null && !types.isEmpty()) stableType = types.getFirst();
        boolean supported = stableType != null && types.contains(stableType);
        String selectedType = stableType;
        var candidates =
                supported
                        ? nodes.stream()
                                .filter(node -> node.state() == ZLinkFrameworkRuntimeState.SERVING)
                                .filter(
                                        node ->
                                                isPlacementCandidate(
                                                        node,
                                                        ZLinkPlacementObjectKind.INSTANCE_SPOT,
                                                        selectedType,
                                                        excluded,
                                                        ended))
                                .toList()
                        : List.<ZLinkMeshNodeDescriptor>of();
        if (!candidates.isEmpty()) {
            return CompletableFuture.completedFuture(
                    new InstancePlacement(
                            stableType,
                            weightedPlacement(
                                    preferConnectedInstanceTargets(candidates, connected))));
        }
        if (refreshAvailable) {
            return untilPlacementEnds(refreshPlacement(meshName, terminal), terminal)
                    .thenCompose(
                            ignored ->
                                    selectInstancePlacement(
                                            meshName,
                                            requestedType,
                                            connected,
                                            ended,
                                            terminal,
                                            excluded,
                                            false));
        }
        if (!excluded.isEmpty())
            return CompletableFuture.failedFuture(new ZLinkPlacementTarget.CandidatesExhausted());
        // The ID of an ended record exists, so it is not NOT_FOUND (§4.1).
        return CompletableFuture.failedFuture(
                new ZLinkFrameworkException(
                        supported || ended.isPresent()
                                ? ZLinkFrameworkErrorKind.UNAVAILABLE
                                : ZLinkFrameworkErrorKind.NOT_FOUND,
                        supported
                                ? "No Instance Spot placement target is available"
                                : "No serving Instance Spot node provides the requested type"));
    }

    public static List<ZLinkMeshNodeDescriptor> preferConnectedInstanceTargets(
            List<ZLinkMeshNodeDescriptor> candidates, Set<RoutingId> connected) {
        var ready = candidates.stream().filter(node -> connected.contains(node.rid())).toList();
        return ready.isEmpty() ? candidates : ready;
    }

    public static List<String> instanceTypes(List<ZLinkMeshNodeDescriptor> nodes) {
        return nodes.stream()
                .filter(
                        node ->
                                node.state() == ZLinkFrameworkRuntimeState.SERVING
                                        && node.objectRole() == ZLinkMeshNodeObjectRole.SERVER)
                .flatMap(node -> node.objectCapabilities().stream())
                .filter(
                        capability ->
                                capability.objectKind() == ZLinkPlacementObjectKind.INSTANCE_SPOT)
                .map(ZLinkObjectCapability::stableType)
                .distinct()
                .toList();
    }

    public record PlacementDecision(
            List<ZLinkMeshNodeDescriptor> candidates, boolean waitForDiscovery) {}

    public static PlacementDecision classifyPlacement(
            List<ZLinkMeshNodeDescriptor> nodes,
            ZLinkPlacementObjectKind kind,
            String stableType,
            ZLinkInternalMeshNode source,
            Set<ZLinkPlacementTarget> excluded) {
        List<ZLinkMeshNodeDescriptor> candidates = new ArrayList<>();
        boolean waiting = false;
        for (var node : nodes) {
            if (!isPlacementCandidate(node, kind, stableType, excluded, Optional.empty())) continue;
            if (node.state() == ZLinkFrameworkRuntimeState.SERVING && exactReady(node, source))
                candidates.add(node);
            else waiting = true;
        }
        return new PlacementDecision(List.copyOf(candidates), waiting);
    }

    private static boolean isPlacementCandidate(
            ZLinkMeshNodeDescriptor node,
            ZLinkPlacementObjectKind kind,
            String stableType,
            Set<ZLinkPlacementTarget> excluded,
            Optional<ZLinkPlacementAllocation> ended) {
        return node.objectRole() == ZLinkMeshNodeObjectRole.SERVER
                && (node.state() == ZLinkFrameworkRuntimeState.SERVING
                        || node.state() == ZLinkFrameworkRuntimeState.PREPARING)
                && node.placementWeight() > 0
                && !excluded.contains(ZLinkPlacementTarget.of(node))
                && node.objectCapabilities().stream()
                        .anyMatch(
                                capability ->
                                        capability.objectKind() == kind
                                                && capability.stableType().equals(stableType)
                                                && (kind != ZLinkPlacementObjectKind.ACTOR
                                                        || capability.entryAccepted())
                                                && hasPlacementCapacity(node, capability, ended));
    }

    private static boolean hasPlacementCapacity(
            ZLinkMeshNodeDescriptor node,
            ZLinkObjectCapability capability,
            Optional<ZLinkPlacementAllocation> ended) {
        if (capability.objectKind() == ZLinkPlacementObjectKind.ACTOR)
            return node.capacity().actors().hasRoomFor(1);
        int required =
                1
                        - ended.filter(
                                        allocation ->
                                                allocation
                                                                .descriptor()
                                                                .equals(
                                                                        new ZLinkMeshNodeDescriptorKey(
                                                                                node.meshName(),
                                                                                node.rid()))
                                                        && allocation.objectKind()
                                                                == capability.objectKind()
                                                        && allocation
                                                                .stableType()
                                                                .equals(capability.stableType()))
                                .map(allocation -> allocation.capacityBundle().spotSlots())
                                .orElse(0);
        return node.capacity().spots().hasRoomFor(required)
                && node.capacity().spotTypes().stream()
                        .anyMatch(
                                type ->
                                        type.objectKind() == capability.objectKind()
                                                && type.stableType().equals(capability.stableType())
                                                && type.usage().hasRoomFor(required));
    }

    private static boolean exactReady(
            ZLinkMeshNodeDescriptor candidate, ZLinkInternalMeshNode source) {
        if (source == null) return false;
        try {
            var local = source.status();
            if (candidate.rid().equals(local.routingId()))
                return candidate.meshName().equals(local.meshName())
                        && local.state() == MeshNodeState.READY
                        && candidate.lifecycleGeneration() == local.lifecycleGeneration();
            return source.peers().stream()
                    .anyMatch(
                            peer ->
                                    peer.routingId().equals(candidate.rid())
                                            && peer.lifecycleGeneration()
                                                    == candidate.lifecycleGeneration()
                                            && peer.state() == MeshPeerState.ADMITTED);
        } catch (RuntimeException unavailableSource) {
            return false;
        }
    }

    public CompletionStage<List<ZLinkMeshNodeDescriptor>> listLiveMeshNodes(String meshName) {
        return listLiveMeshNodes(meshName, null);
    }

    private CompletionStage<List<ZLinkMeshNodeDescriptor>> listLiveMeshNodes(
            String meshName, CompletableFuture<?> terminal) {
        return listMeshNodes(
                        stores.unifiedStore(),
                        meshName,
                        null,
                        new ArrayList<>(),
                        () -> placementEnded(terminal))
                .thenCompose(
                        nodes ->
                                placementEnded(terminal)
                                        ? stoppedPlacement()
                                        : liveRows.meshNodes(nodes));
    }

    private static CompletionStage<List<ZLinkMeshNodeDescriptor>> listMeshNodes(
            ZLinkLocationRepository store,
            String meshName,
            String continuation,
            List<ZLinkMeshNodeDescriptor> values,
            ZLinkStoreCancellation.Admission cancellation) {
        if (cancellation.isCancellationRequested()) return stoppedPlacement();
        return store.listMeshNodes(
                        meshName,
                        new ZLinkPageRequest(DESCRIPTOR_SCAN_PAGE_ITEMS, continuation),
                        cancellation)
                .thenCompose(
                        page -> {
                            if (cancellation.isCancellationRequested()) return stoppedPlacement();
                            values.addAll(page.items());
                            return page.continuationToken() == null
                                    ? CompletableFuture.completedFuture(List.copyOf(values))
                                    : listMeshNodes(
                                            store,
                                            meshName,
                                            page.continuationToken(),
                                            values,
                                            cancellation);
                        });
    }

    public CompletionStage<List<ZLinkMeshNodeDescriptor>> listMeshNodes(String meshName) {
        return listMeshNodes(stores.unifiedStore(), meshName);
    }

    public static CompletionStage<List<ZLinkMeshNodeDescriptor>> listMeshNodes(
            ZLinkLocationRepository store, String meshName) {
        return listMeshNodes(store, meshName, null, new ArrayList<>(), () -> false);
    }

    public void invalidateActorRoute(String actorId) {
        actorRoutes.remove(Objects.requireNonNull(actorId, "actorId"));
    }

    public void invalidateSpotRoute(String spotId) {
        invalidateSpotRoute(spotId, null);
    }

    private void invalidateSpotRoute(String spotId, SpotRouteRead source) {
        spotRoutes.compute(
                Objects.requireNonNull(spotId, "spotId"),
                (key, cached) -> {
                    if (source != null) {
                        SpotInFlight inFlight = spotInFlight.get(key);
                        if (inFlight == null || !inFlight.cacheable.contains(source)) {
                            return cached;
                        }
                    }
                    spotInFlight.remove(key);
                    return null;
                });
    }

    /**
     * Removes a cached route only when every fence field still matches the cached value. A delayed
     * notice from an older owner cannot erase a newer positive route admitted after relocation.
     */
    public boolean invalidateRouteIfMatches(ZLinkServiceMessageFollowWireCodec.Route fence) {
        Objects.requireNonNull(fence, "fence");
        if (fence instanceof ZLinkServiceMessageFollowWireCodec.ActorRoute actor) {
            CachedRoute<ActorRoute> cached = actorRoutes.get(actor.actorId());
            if (cached == null
                    || !(cached.value() instanceof ActorRoute route)
                    || !route.actorRef().actorId().equals(actor.actorId())
                    || route.actorRef().objectGeneration() != actor.objectGeneration()
                    || !route.nodeRid().equals(actor.targetNodeRid())
                    || route.targetNodeGeneration() != actor.targetNodeGeneration()
                    || route.authorityOwnerGeneration() != actor.authorityOwnerGeneration()
                    || route.ownerLeaseGeneration() != actor.ownerLeaseGeneration()
                    || cached.ownerLeaseGeneration() != actor.ownerLeaseGeneration()) {
                return false;
            }
            return actorRoutes.remove(actor.actorId(), cached);
        }
        ZLinkServiceMessageFollowWireCodec.SpotRoute spot =
                (ZLinkServiceMessageFollowWireCodec.SpotRoute) fence;
        CachedRoute<SpotRoute> cached = spotRoutes.get(spot.spotId());
        if (cached == null
                || !(cached.value() instanceof SpotRoute route)
                || !route.spotId().equals(spot.spotId())
                || route.spotGeneration() != spot.objectGeneration()
                || !route.nodeRid().equals(spot.targetNodeRid())
                || route.targetNodeGeneration() != spot.targetNodeGeneration()
                || route.authorityOwnerGeneration() != spot.authorityOwnerGeneration()
                || route.ownerLeaseGeneration() != spot.ownerLeaseGeneration()
                || cached.ownerLeaseGeneration() != spot.ownerLeaseGeneration()) {
            return false;
        }
        boolean[] removed = {false};
        spotRoutes.compute(
                spot.spotId(),
                (key, current) -> {
                    if (current != cached) return current;
                    spotInFlight.remove(key);
                    removed[0] = true;
                    return null;
                });
        return removed[0];
    }

    public boolean invalidateRouteIfMatches(ZLinkServiceMessageFollowWireCodec.Notice notice) {
        Objects.requireNonNull(notice, "notice");
        return invalidateRouteIfMatches(notice.source());
    }

    public void invalidateAllRoutes() {
        spotInFlight.keySet().forEach(this::invalidateSpotRoute);
        spotRoutes.clear();
        actorRoutes.clear();
        authorityStoreFailure.set(false);
        lastAuthorityCommunicationFailure.set(null);
    }

    private SpotReadAcquisition beginOrJoinSpotRead(String spotId) {
        SpotReadAcquisition[] result = new SpotReadAcquisition[1];
        long maxAgeNanos = boundedNanos(routeCacheMaxAge);
        spotRoutes.compute(
                spotId,
                (key, cached) -> {
                    long now = nanoTime.getAsLong();
                    SpotInFlight inFlight =
                            spotInFlight.computeIfAbsent(key, ignored -> new SpotInFlight());
                    if (inFlight.joinable != null
                            && now - inFlight.joinable.startedAtNanos < maxAgeNanos) {
                        result[0] = new SpotReadAcquisition(inFlight.joinable, true);
                    } else {
                        SpotRouteRead pending = new SpotRouteRead(new CompletableFuture<>(), now);
                        inFlight.joinable = pending;
                        inFlight.cacheable.add(pending);
                        result[0] = new SpotReadAcquisition(pending, false);
                    }
                    return cached;
                });
        return result[0];
    }

    private SpotRouteRead beginNonJoinableSpotRead(String spotId) {
        SpotRouteRead pending = new SpotRouteRead(null, nanoTime.getAsLong());
        spotRoutes.compute(
                spotId,
                (key, cached) -> {
                    SpotInFlight inFlight =
                            spotInFlight.computeIfAbsent(key, ignored -> new SpotInFlight());
                    inFlight.cacheable.add(pending);
                    return cached;
                });
        return pending;
    }

    private void endSpotRead(String spotId, SpotRouteRead pending) {
        spotRoutes.compute(
                spotId,
                (key, cached) -> {
                    SpotInFlight inFlight = spotInFlight.get(key);
                    if (inFlight != null) {
                        removeInFlightRead(key, inFlight, pending);
                    }
                    return cached;
                });
    }

    private void removeInFlightRead(String key, SpotInFlight inFlight, SpotRouteRead pending) {
        inFlight.cacheable.remove(pending);
        if (inFlight.joinable == pending) {
            inFlight.joinable = null;
        }
        if (inFlight.joinable == null && inFlight.cacheable.isEmpty()) {
            spotInFlight.remove(key, inFlight);
        }
    }

    private void observeSpotAuthority(String spotId, String storeVersion, SpotRouteRead source) {
        spotRoutes.compute(
                spotId,
                (key, cached) -> {
                    SpotInFlight inFlight = spotInFlight.get(key);
                    if (source != null) {
                        if (inFlight == null || !inFlight.cacheable.contains(source)) {
                            return cached;
                        }
                        if (source.storeVersion != null
                                && (storeVersion == null
                                        || !source.storeVersion.equals(storeVersion))) {
                            removeInFlightRead(key, inFlight, source);
                            return cached;
                        }
                    }
                    if (storeVersion == null) {
                        spotInFlight.remove(key);
                        return null;
                    }
                    boolean cacheVersionChanged =
                            cached != null && !cached.storeVersion().equals(storeVersion);
                    if (inFlight != null) {
                        var iterator = inFlight.cacheable.iterator();
                        while (iterator.hasNext()) {
                            SpotRouteRead candidate = iterator.next();
                            if (candidate.storeVersion != null
                                    && !candidate.storeVersion.equals(storeVersion)) {
                                iterator.remove();
                                if (inFlight.joinable == candidate) {
                                    inFlight.joinable = null;
                                }
                            } else {
                                candidate.storeVersion = storeVersion;
                            }
                        }
                        if (cacheVersionChanged
                                && inFlight.joinable != null
                                && inFlight.joinable != source) {
                            inFlight.joinable = null;
                        }
                        if (inFlight.joinable == null && inFlight.cacheable.isEmpty()) {
                            spotInFlight.remove(key, inFlight);
                        }
                    }
                    // StoreVersion is opaque; a different observation invalidates the snapshot.
                    return cacheVersionChanged ? null : cached;
                });
    }

    public CompletionStage<SpotRoute> resolveReadySpot(String spotId, Object read) {
        observeSpotAuthority(
                spotId,
                read instanceof ZLinkAuthoritySnapshot snapshot ? snapshot.storeVersion() : null,
                null);
        SpotRouteRead pending = beginNonJoinableSpotRead(spotId);
        try {
            return resolveReadySpot(spotId, read, pending)
                    .whenComplete((value, failure) -> endSpotRead(spotId, pending));
        } catch (RuntimeException | Error failure) {
            endSpotRead(spotId, pending);
            throw failure;
        }
    }

    private CompletionStage<SpotRoute> resolveReadySpot(
            String spotId, Object read, SpotRouteRead pending) {
        observeSpotAuthority(
                spotId,
                read instanceof ZLinkAuthoritySnapshot snapshot ? snapshot.storeVersion() : null,
                pending);
        if (!(read instanceof ZLinkAuthoritySnapshot snapshot)) {
            invalidateSpotRoute(spotId, pending);
            return CompletableFuture.completedFuture(null);
        }
        var authority = snapshot.requireSpot(spotId);
        // Only Ready and Closing authorities route (spot address messaging §9: a direct call
        // without Instance intent to a Creating Spot is NotFound, as for Missing).
        if (authority.state() == ZLinkServiceAuthorityPayloadCodec.State.CREATING
                || (authority.state() == ZLinkServiceAuthorityPayloadCodec.State.READY
                        && snapshot.allocation().state() != ZLinkPlacementAllocationState.ACTIVE)
                || !authority.spotId().equals(spotId)
                || !authority.ownerId().equals(snapshot.ownerId())
                || authority.ownerLeaseGeneration() != snapshot.ownerLeaseGeneration()) {
            invalidateSpotRoute(spotId, pending);
            return CompletableFuture.completedFuture(null);
        }
        SpotRoute route =
                new SpotRoute(
                        authority.meshName(),
                        authority.spotId(),
                        snapshot.objectGeneration(),
                        authority.nodeRid(),
                        authority.nodeGeneration(),
                        snapshot.authorityOwnerGeneration(),
                        snapshot.ownerLeaseGeneration(),
                        authority.user().isPresent() ? ZLinkSpotKind.USER : ZLinkSpotKind.INSTANCE,
                        authority.stableType(),
                        snapshot.ownerId(),
                        snapshot.storeVersion(),
                        authority.state());
        if (authority.state() != ZLinkServiceAuthorityPayloadCodec.State.READY) {
            invalidateSpotRoute(spotId, pending);
            return CompletableFuture.completedFuture(route);
        }
        return admitPositiveRoute(
                spotRoutes,
                spotId,
                route,
                snapshot.ownerId(),
                snapshot.ownerLeaseGeneration(),
                snapshot.storeVersion(),
                pending.startedAtNanos,
                pending);
    }

    private CompletionStage<ActorRoute> resolveReadyActor(
            String actorId,
            Object read,
            Map<String, CachedRoute<ActorRoute>> cache,
            long startedAtNanos) {
        if (!(read instanceof ZLinkAuthoritySnapshot snapshot)
                || snapshot.allocation().state() != ZLinkPlacementAllocationState.ACTIVE
                || snapshot.allocation().objectKind() != ZLinkPlacementObjectKind.ACTOR) {
            forget(cache, actorId);
            return CompletableFuture.completedFuture(null);
        }
        var authority = snapshot.requireActor(actorId);
        if (authority.state() != ZLinkActorAuthorityPayloadCodec.State.READY) {
            forget(cache, actorId);
            return CompletableFuture.completedFuture(null);
        }
        if (!authority.actorId().equals(actorId)
                || !authority.ownerId().equals(snapshot.ownerId())
                || authority.ownerLeaseGeneration() != snapshot.ownerLeaseGeneration()) {
            ActorRoute canonical = projectCanonicalActor(snapshot, actorId);
            if (canonical == null) {
                forget(cache, actorId);
                return CompletableFuture.completedFuture(null);
            }
            return admitPositiveRoute(
                    cache,
                    actorId,
                    canonical,
                    snapshot.ownerId(),
                    snapshot.ownerLeaseGeneration(),
                    snapshot.storeVersion(),
                    startedAtNanos);
        }
        ActorRoute route =
                new ActorRoute(
                        new ActorRef(
                                actorId,
                                snapshot.objectGeneration(),
                                authority.meshName(),
                                authority.nodeRid()),
                        authority.currentSpotKind() == 1 ? ZLinkSpotKind.ENTRY : ZLinkSpotKind.USER,
                        authority.currentSpotId(),
                        authority.currentSpotGeneration(),
                        authority.meshName(),
                        authority.nodeRid(),
                        authority.nodeGeneration(),
                        snapshot.authorityOwnerGeneration(),
                        snapshot.ownerLeaseGeneration());
        return admitPositiveRoute(
                cache,
                actorId,
                route,
                snapshot.ownerId(),
                snapshot.ownerLeaseGeneration(),
                snapshot.storeVersion(),
                startedAtNanos);
    }

    // The authority payload is implementation-private. Cross-language route
    // resolution instead relies on the canonical outer allocation row.
    private static ActorRoute projectCanonicalActor(
            ZLinkAuthoritySnapshot snapshot, String actorId) {
        // snapshot.objectGeneration() is spec-bounded to `1..long.MaxValue`
        // (01-glossary "ObjectGeneration"), so `<= 0` never misclassifies
        // valid traffic. Aligned to `== 0` for consistency with the
        // equivalent check already fixed at ZLinkJavaRawSpotNode.createSpot
        // (commit b7443ed9b4). ownerLeaseGeneration is likewise
        // spec-bounded (positive `long`), so `<= 0` is correct for it.
        if (snapshot.objectGeneration() == 0
                || snapshot.ownerLeaseGeneration() <= 0
                || actorId == null
                || actorId.isBlank()
                || snapshot.allocation().stableType().isBlank()
                || snapshot.allocation().descriptor().meshName().isBlank()) {
            return null;
        }
        RoutingId nodeRid = snapshot.allocation().descriptor().rid();
        return new ActorRoute(
                new ActorRef(
                        actorId,
                        snapshot.objectGeneration(),
                        snapshot.allocation().descriptor().meshName(),
                        nodeRid),
                ZLinkSpotKind.ENTRY,
                "",
                0,
                snapshot.allocation().descriptor().meshName(),
                nodeRid,
                snapshot.allocation().descriptorLifecycleGeneration(),
                snapshot.authorityOwnerGeneration(),
                snapshot.ownerLeaseGeneration());
    }

    private <V> CompletionStage<V> admitPositiveRoute(
            Map<String, CachedRoute<V>> cache,
            String key,
            V value,
            String ownerId,
            long ownerLeaseGeneration,
            String storeVersion,
            long startedAtNanos) {
        return admitPositiveRoute(
                cache,
                key,
                value,
                ownerId,
                ownerLeaseGeneration,
                storeVersion,
                startedAtNanos,
                null);
    }

    private <V> CompletionStage<V> admitPositiveRoute(
            Map<String, CachedRoute<V>> cache,
            String key,
            V value,
            String ownerId,
            long ownerLeaseGeneration,
            String storeVersion,
            long startedAtNanos,
            SpotRouteRead pending) {
        return liveRows.leaseAdmission(ownerId, ownerLeaseGeneration)
                .thenCompose(
                        lease -> {
                            if (lease == null) {
                                invalidateOwnerLease(ownerId, ownerLeaseGeneration);
                                return CompletableFuture.failedFuture(
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                "location owner lease is unavailable: " + ownerId));
                            }
                            if (cache != null && !routeCacheMaxAge.isZero()) {
                                CachedRoute<V> route =
                                        new CachedRoute<>(
                                                value,
                                                storeVersion,
                                                ownerId,
                                                ownerLeaseGeneration,
                                                startedAtNanos,
                                                boundedNanos(routeCacheMaxAge),
                                                lease.leaseExpiresAt());
                                cache.compute(
                                        key,
                                        (id, cached) -> {
                                            if (pending != null) {
                                                SpotInFlight inFlight = spotInFlight.get(id);
                                                if (inFlight == null
                                                        || !inFlight.cacheable.contains(pending)
                                                        || (pending.storeVersion != null
                                                                && !pending.storeVersion.equals(
                                                                        storeVersion))) {
                                                    return cached;
                                                }
                                            }
                                            if (cached != null
                                                    && cached.storeVersion().equals(storeVersion)
                                                    && cached.storedAtNanos()
                                                                    - route.storedAtNanos()
                                                            > 0) {
                                                return cached;
                                            }
                                            return route;
                                        });
                            }
                            return CompletableFuture.completedFuture(value);
                        });
    }

    private static <V> void forget(Map<String, CachedRoute<V>> cache, String key) {
        if (cache != null) {
            cache.remove(key);
        }
    }

    private record CacheLookup<V>(CachedRoute<V> entry, V hit) {}

    private static <V> CacheLookup<V> lookup(
            Map<String, CachedRoute<V>> cache,
            String key,
            long nowNanos,
            Predicate<Instant> storeTimeReached) {
        CachedRoute<V> route = cache.get(key);
        if (route == null) {
            return new CacheLookup<>(null, null);
        }
        if (storeTimeReached.test(route.leaseExpiresAt())) {
            cache.remove(key, route);
            return new CacheLookup<>(null, null);
        }
        if (nowNanos - route.storedAtNanos() < route.maxAgeNanos()) {
            return new CacheLookup<>(route, route.value());
        }
        // §7.3: retain an entry past RouteCacheMaxAge until a Store read settles or lease expires.
        return new CacheLookup<>(route, null);
    }

    private boolean isAuthorityUnreachable() {
        return lastAuthorityCommunicationFailure.get() != null;
    }

    private void clearCommunicationFailureIfNotOlder(long readSequence) {
        lastAuthorityCommunicationFailure.updateAndGet(
                current -> current == null || readSequence >= current.sequence() ? null : current);
    }

    private void maybeStartBackgroundRefresh(
            java.util.function.Supplier<CompletionStage<?>> startRead) {
        if (isClosed()) {
            return;
        }
        long now = nanoTime.getAsLong();
        CommunicationFailure last = lastAuthorityCommunicationFailure.get();
        if (last == null || now - last.nanos() < renewIntervalNanos) {
            return;
        }
        if (!backgroundRefreshInFlight.compareAndSet(false, true)) {
            return;
        }
        if (!lastAuthorityCommunicationFailure.compareAndSet(
                last, new CommunicationFailure(last.sequence(), now))) {
            backgroundRefreshInFlight.set(false);
            return;
        }
        CompletionStage<?> stage;
        try {
            stage = startRead.get();
        } catch (Throwable ignored) {
            backgroundRefreshInFlight.set(false);
            return;
        }
        stage.whenComplete((ignored, failure) -> backgroundRefreshInFlight.set(false));
    }

    private boolean isClosed() {
        synchronized (placement) {
            return closed;
        }
    }

    private <V> V fallbackOrRethrow(
            Map<String, CachedRoute<V>> cache,
            String key,
            CachedRoute<V> stale,
            V value,
            Throwable failure) {
        if (failure == null) {
            return value;
        }
        CachedRoute<V> fallback = fallbackRoute(cache, key, stale, failure);
        if (fallback != null) {
            return fallback.value();
        }
        if (failure instanceof RuntimeException runtime) {
            throw runtime;
        }
        if (failure instanceof Error error) {
            throw error;
        }
        throw new java.util.concurrent.CompletionException(failure);
    }

    private <V> CachedRoute<V> fallbackRoute(
            Map<String, CachedRoute<V>> cache,
            String key,
            CachedRoute<V> stale,
            Throwable failure) {
        if (stale == null || !isStoreCommunicationFailure(failure)) {
            return null;
        }
        CachedRoute<V> current = cache.get(key);
        if (current == null || storeTimeReached.test(current.leaseExpiresAt())) {
            return null;
        }
        return current;
    }

    private static boolean isStoreCommunicationFailure(Throwable failure) {
        Throwable current = failure;
        while (current != null) {
            if (current instanceof ZLinkLocationStoreFailure) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static Duration requirePositive(Duration value, String name) {
        if (value == null || value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive.");
        }
        return value;
    }

    private static long boundedNanos(Duration value) {
        try {
            return value.toNanos();
        } catch (ArithmeticException overflow) {
            return Long.MAX_VALUE;
        }
    }

    private <T> CompletionStage<T> observeAuthorityRead(
            long readSequence, CompletionStage<T> read) {
        return read.whenComplete(
                (ignored, failure) -> {
                    if (failure != null) {
                        if (isStoreCommunicationFailure(failure)) {
                            long now = nanoTime.getAsLong();
                            lastAuthorityCommunicationFailure.updateAndGet(
                                    current ->
                                            current == null || readSequence >= current.sequence()
                                                    ? new CommunicationFailure(readSequence, now)
                                                    : current);
                        } else {
                            clearCommunicationFailureIfNotOlder(readSequence);
                        }
                        authorityStoreFailure.set(true);
                    } else {
                        clearCommunicationFailureIfNotOlder(readSequence);
                        if (authorityStoreFailure.compareAndSet(true, false)) {
                            invalidateAllRoutes();
                        }
                    }
                });
    }

    /** Routing §2: a cached route ends with the owner lease that it records. */
    public void invalidateOwnerLease(String ownerId, long ownerLeaseGeneration) {
        // An in-flight read may not yet have projected its owner; none may cache a
        // snapshot admitted before this owner lease invalidation.
        spotInFlight
                .keySet()
                .forEach(
                        key ->
                                spotRoutes.compute(
                                        key,
                                        (id, cached) -> {
                                            spotInFlight.remove(id);
                                            return cached;
                                        }));
        spotRoutes
                .entrySet()
                .removeIf(entry -> entry.getValue().sameOwner(ownerId, ownerLeaseGeneration));
        actorRoutes
                .entrySet()
                .removeIf(entry -> entry.getValue().sameOwner(ownerId, ownerLeaseGeneration));
    }

    @Override
    public void close() {
        List<PlacementObservation> pending;
        synchronized (placement) {
            closed = true;
            pending = List.copyOf(placement.values());
            placement.clear();
        }
        pending.forEach(
                observation ->
                        observation
                                .changed()
                                .completeExceptionally(
                                        new java.util.concurrent.CancellationException(
                                                "discovery closed")));
        invalidateAllRoutes();
    }

    public record SpotRoute(
            String meshName,
            String spotId,
            long spotGeneration,
            RoutingId nodeRid,
            long targetNodeGeneration,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration,
            ZLinkSpotKind spotKind,
            String stableType,
            String ownerId,
            String storeVersion,
            ZLinkServiceAuthorityPayloadCodec.State authorityState) {}

    public record ActorRoute(
            ActorRef actorRef,
            ZLinkSpotKind locationKind,
            String spotId,
            long spotGeneration,
            String meshName,
            RoutingId nodeRid,
            long targetNodeGeneration,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration) {}

    private record CachedRoute<V>(
            V value,
            String storeVersion,
            String ownerId,
            long ownerLeaseGeneration,
            long storedAtNanos,
            long maxAgeNanos,
            Instant leaseExpiresAt) {
        private boolean sameOwner(String candidateOwnerId, long candidateLeaseGeneration) {
            return ownerId.equals(candidateOwnerId)
                    && ownerLeaseGeneration == candidateLeaseGeneration;
        }
    }

    public static final class AddressResolvers {
        private final ZLinkStoreLocationResolvers routes;

        public AddressResolvers(List<String> meshNames, ZLinkStoreLocationResolvers routes) {
            Objects.requireNonNull(meshNames, "meshNames");
            this.routes = Objects.requireNonNull(routes, "routes");
        }

        public CompletionStage<ActorRoute> resolveActor(String actorId) {
            return routes.resolveActor(actorId);
        }

        public CompletionStage<SpotRoute> resolveSpot(String meshName, String spotId) {
            return routes.resolveSpot(spotId)
                    .thenApply(
                            route ->
                                    route != null && route.meshName().equals(meshName)
                                            ? route
                                            : null);
        }

        public CompletionStage<SpotRoute> resolveSpot(String spotId) {
            return routes.resolveSpot(spotId);
        }

        public void invalidateSpotRoute(String spotId) {
            routes.invalidateSpotRoute(spotId);
        }

        public String routerChannelId(String meshName) {
            return meshName;
        }
    }
}
