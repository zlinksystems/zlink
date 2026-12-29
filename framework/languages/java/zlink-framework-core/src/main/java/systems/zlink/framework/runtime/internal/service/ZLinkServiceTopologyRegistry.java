package systems.zlink.framework.runtime.internal.service;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;

import zlink.framework.service.v1.ServiceWireV1;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Predicate;

/** Owns immutable peer snapshots and rejects updates from stale physical connections. */
public final class ZLinkServiceTopologyRegistry {
    private static final int PRECOMPUTE_STEP_LIMIT = 100_000;
    private static final long PRECOMPUTE_TIME_LIMIT_NANOS = 10_000_000L;

    private final ZLinkStateLane stateLane;
    private final Map<RoutingId, Peer> peers = new HashMap<>();
    // Admission and its prepared selection plans share this owner lane.
    private final Map<RoutingId, String> readyConnections;
    private final Map<String, ChannelSelectionPlan> channelPlans = new HashMap<>();
    private final Map<String, ChannelSelectionPlan> readyChannelPlans = new HashMap<>();
    private final Map<String, Map<String, Long>> dynamicSelectionCurrents = new HashMap<>();
    private final Map<String, Long> placementSelectionCursors = new HashMap<>();
    private ZLinkServiceNodeDescriptor local;
    private Predicate<Peer> channelEligibility = ignored -> true;

    public void channelEligibility(Predicate<Peer> eligible) {
        inStateLane(
                () -> {
                    channelEligibility = Objects.requireNonNull(eligible);
                    return null;
                });
    }

    private Runnable observationPublisher = () -> {};

    public ZLinkServiceTopologyRegistry(ZLinkServiceNodeDescriptor local) {
        this(local, new ZLinkStateLane());
    }

    public ZLinkServiceTopologyRegistry(
            ZLinkServiceNodeDescriptor local, ZLinkStateLane stateLane) {
        this(local, stateLane, new HashMap<>());
    }

    ZLinkServiceTopologyRegistry(
            ZLinkServiceNodeDescriptor local,
            ZLinkStateLane stateLane,
            Map<RoutingId, String> readyConnections) {
        this.readyConnections = Objects.requireNonNull(readyConnections, "readyConnections");
        this.stateLane = Objects.requireNonNull(stateLane, "stateLane");
        this.local = Objects.requireNonNull(local, "local");
    }

    private <T> T inStateLane(java.util.function.Supplier<T> work) {
        return stateLane.isOnLane() ? work.get() : stateLane.awaitTurn(work);
    }

    public ZLinkServiceNodeDescriptor localDescriptor() {
        return inStateLane(() -> local);
    }

    /** Publishes this owner's admission facts to its single transport observer. */
    public void observeChanges(Runnable publisher) {
        inStateLane(
                () -> {
                    observationPublisher = Objects.requireNonNull(publisher, "publisher");
                    observationPublisher.run();
                    return null;
                });
    }

    public void publishLocal(ZLinkServiceNodeDescriptor descriptor) {
        inStateLane(
                () -> {
                    publishLocalOnLane(descriptor);
                    return null;
                });
    }

    private void publishLocalOnLane(ZLinkServiceNodeDescriptor descriptor) {
        Objects.requireNonNull(descriptor, "descriptor");
        if (!descriptor.meshName().equals(local.meshName())
                || !descriptor.nodeRoutingId().equals(local.nodeRoutingId())
                || descriptor.lifecycleGeneration() != local.lifecycleGeneration()) {
            throw new IllegalArgumentException("published descriptor changes local identity");
        }
        if (descriptor.descriptorRevision() <= local.descriptorRevision()) {
            throw new IllegalArgumentException("published descriptor revision must increase");
        }
        if (!immutableFieldsMatch(local, descriptor)) {
            throw new IllegalArgumentException("published descriptor changes immutable fields");
        }
        local = descriptor;
        observationPublisher.run();
    }

    /**
     * Admits {@code descriptor} on the connection that Core selected for its RID. The caller passes
     * the selected route's identity; a different connection for the same RID is Core's replacement
     * of the previous route (Core ROUTER §10.1), so this registry never chooses between pipes.
     */
    public AdmissionResult admit(
            ZLinkServiceNodeDescriptor descriptor, String connectionId, int command) {
        return inStateLane(() -> admitOnLane(descriptor, connectionId, command));
    }

    private AdmissionResult admitOnLane(
            ZLinkServiceNodeDescriptor descriptor, String connectionId, int command) {
        if (descriptor == null || connectionId == null || connectionId.isBlank()) {
            return AdmissionResult.INVALID_DESCRIPTOR;
        }
        if (!descriptor.meshName().equals(local.meshName())) {
            return AdmissionResult.MESH_MISMATCH;
        }
        if (descriptor.nodeRoutingId().equals(local.nodeRoutingId())) {
            return AdmissionResult.INVALID_DESCRIPTOR;
        }
        Peer current = peers.get(descriptor.nodeRoutingId());
        boolean sameConnection = current != null && current.connectionId().equals(connectionId);
        boolean sameLifecycle =
                current != null
                        && current.descriptor().lifecycleGeneration()
                                == descriptor.lifecycleGeneration();
        if (!sameLifecycle
                && (sameConnection || command == ServiceWireV1.ServiceRecord.UPDATE_FIELD_NUMBER))
            return AdmissionResult.STALE_DESCRIPTOR;
        if (sameLifecycle) {
            var previous = current.descriptor();
            if (descriptor.descriptorRevision() < previous.descriptorRevision()
                    || descriptor.descriptorRevision() == previous.descriptorRevision()
                            && !descriptor.equals(previous)) {
                return AdmissionResult.STALE_DESCRIPTOR;
            }
            if (descriptor.descriptorRevision() > previous.descriptorRevision()
                    && !immutableFieldsMatch(previous, descriptor)) {
                return AdmissionResult.INVALID_DESCRIPTOR;
            }
        }
        peers.put(
                descriptor.nodeRoutingId(),
                sameConnection
                        ? new Peer(descriptor, connectionId, current.liveness())
                        : new Peer(descriptor, connectionId));
        if (command == ServiceWireV1.ServiceRecord.ADMIT_FIELD_NUMBER
                || sameConnection && isReady(current)) {
            readyConnections.put(descriptor.nodeRoutingId(), connectionId);
        } else {
            readyConnections.remove(descriptor.nodeRoutingId());
        }
        rebuildChannelPlansOnLane();
        return AdmissionResult.ADMITTED;
    }

    private static boolean immutableFieldsMatch(
            ZLinkServiceNodeDescriptor current, ZLinkServiceNodeDescriptor incoming) {
        if (!current.meshName().equals(incoming.meshName())
                || !current.nodeRoutingId().equals(incoming.nodeRoutingId())
                || current.lifecycleGeneration() != incoming.lifecycleGeneration()
                || !current.advertisedEndpoint().equals(incoming.advertisedEndpoint())
                || !current.securityIdentity().equals(incoming.securityIdentity())
                || current.applicationVersion() != incoming.applicationVersion()
                || !current.protocolCapabilities().equals(incoming.protocolCapabilities())
                || current.objectRole() != incoming.objectRole()
                || current.activeCapacityLimit() != incoming.activeCapacityLimit()
                || current.pendingCapacityLimit() != incoming.pendingCapacityLimit()
                || current.channels().size() != incoming.channels().size()) {
            return false;
        }
        for (int index = 0; index < current.channels().size(); index++) {
            if (!current.channels()
                    .get(index)
                    .name()
                    .equals(incoming.channels().get(index).name())) {
                return false;
            }
        }
        return true;
    }

    public boolean disconnect(RoutingId nodeRoutingId, String connectionId) {
        return inStateLane(() -> disconnectOnLane(nodeRoutingId, connectionId));
    }

    private boolean disconnectOnLane(RoutingId nodeRoutingId, String connectionId) {
        Peer current = peers.get(nodeRoutingId);
        if (current == null || !current.connectionId().equals(connectionId)) {
            return false;
        }
        peers.remove(nodeRoutingId);
        readyConnections.remove(nodeRoutingId);
        rebuildChannelPlansOnLane();
        return true;
    }

    /** Ends all logical admissions in one owner turn when the mesh node closes. */
    public List<Peer> disconnectAll() {
        return inStateLane(
                () -> {
                    var removed = peersOnLane();
                    peers.clear();
                    readyConnections.clear();
                    rebuildChannelPlansOnLane();
                    return removed;
                });
    }

    public void bindLiveness(
            RoutingId nodeRoutingId, ZLinkServiceLivenessRegistry.PeerState liveness) {
        inStateLane(
                () -> {
                    Peer peer = peers.get(nodeRoutingId);
                    if (peer != null && peer.liveness() != liveness) {
                        peers.put(
                                nodeRoutingId,
                                new Peer(peer.descriptor(), peer.connectionId(), liveness));
                        rebuildChannelPlansOnLane();
                    }
                    return null;
                });
    }

    public Optional<Peer> peer(RoutingId nodeRoutingId) {
        return Optional.ofNullable(peerOrNullFromOwner(nodeRoutingId));
    }

    public Optional<Peer> peerFromOwner(RoutingId nodeRoutingId) {
        return Optional.ofNullable(peerOrNullFromOwner(nodeRoutingId));
    }

    public Peer peerOrNullFromOwner(RoutingId nodeRoutingId) {
        return stateLane.isOnLane()
                ? peers.get(nodeRoutingId)
                : inStateLane(() -> peers.get(nodeRoutingId));
    }

    public List<Peer> peers() {
        return inStateLane(this::peersOnLane);
    }

    private List<Peer> peersOnLane() {
        return peers.values().stream()
                .sorted(Comparator.comparing(peer -> peer.descriptor().nodeRoutingId().toString()))
                .toList();
    }

    public Optional<Peer> selectChannel(String channelName) {
        String requiredChannelName = requireChannelName(channelName);
        return inStateLane(() -> selectPreparedOnLane(channelPlans, requiredChannelName));
    }

    public Optional<Peer> selectChannel(String channelName, Predicate<Peer> isReady) {
        String requiredChannelName = requireChannelName(channelName);
        Objects.requireNonNull(isReady, "isReady");
        Set<Peer> ready =
                peers().stream().filter(isReady).collect(java.util.stream.Collectors.toSet());
        return inStateLane(
                () ->
                        selectOnLane(
                                "channel:" + requiredChannelName,
                                eligibleChannelTargets(
                                        requiredChannelName, ready::contains, peersOnLane())));
    }

    /** Selects from the topology/liveness snapshot prepared at change time. */
    public Optional<Peer> selectReadyChannel(String channelName) {
        return selectReadyChannel(channelName, null);
    }

    public Optional<Peer> selectReadyChannel(
            String channelName, BiConsumer<String, ChannelSelectionFailure> onUnavailable) {
        return selectReadyChannel(channelName, onUnavailable, false);
    }

    public Optional<Peer> selectReadyChannelFromOwner(
            String channelName, BiConsumer<String, ChannelSelectionFailure> onUnavailable) {
        return selectReadyChannel(channelName, onUnavailable, stateLane.isOnLane());
    }

    public Peer selectReadyChannelPeerFromOwner(
            String channelName, BiConsumer<String, ChannelSelectionFailure> onUnavailable) {
        return selectReadyChannelPeer(channelName, onUnavailable, stateLane.isOnLane());
    }

    private Optional<Peer> selectReadyChannel(
            String channelName,
            BiConsumer<String, ChannelSelectionFailure> onUnavailable,
            boolean ownerTurn) {
        return Optional.ofNullable(selectReadyChannelPeer(channelName, onUnavailable, ownerTurn));
    }

    private Peer selectReadyChannelPeer(
            String channelName,
            BiConsumer<String, ChannelSelectionFailure> onUnavailable,
            boolean ownerTurn) {
        String requiredChannelName = requireChannelName(channelName);
        ChannelSelectionFailure[] failure =
                onUnavailable == null ? null : new ChannelSelectionFailure[1];
        Peer selected =
                ownerTurn
                        ? selectReadyChannelCore(requiredChannelName, onUnavailable, failure)
                        : inStateLane(
                                () ->
                                        selectReadyChannelCore(
                                                requiredChannelName, onUnavailable, failure));
        if (failure != null && failure[0] != null)
            onUnavailable.accept(requiredChannelName, failure[0]);
        return selected;
    }

    private Peer selectReadyChannelCore(
            String channelName,
            BiConsumer<String, ChannelSelectionFailure> onUnavailable,
            ChannelSelectionFailure[] failure) {
        ChannelSelectionPlan plan = readyChannelPlans.get(channelName);
        Peer peer = plan == null ? null : plan.next(channelEligibility);
        if (peer == null && onUnavailable != null)
            failure[0] = plan == null ? ChannelSelectionFailure.NO_MEMBER : plan.unavailableReason;
        return peer;
    }

    public enum ChannelSelectionFailure {
        NO_MEMBER("no_member"),
        NOT_READY("not_ready"),
        DRAINING("draining");

        private final String wire;

        ChannelSelectionFailure(String wire) {
            this.wire = wire;
        }

        public String wire() {
            return wire;
        }
    }

    /** Whether the currently admitted peer has received ADMIT. */
    public boolean isReady(RoutingId peer) {
        return stateLane.isOnLane() ? isReadyOnLane(peer) : inStateLane(() -> isReadyOnLane(peer));
    }

    private boolean isReadyOnLane(RoutingId peer) {
        return readyConnections.containsKey(peer);
    }

    /** Whether this peer received ADMIT on its currently admitted route. */
    public boolean isReady(Peer peer) {
        return peer != null && isRouteReady(peer.descriptor().nodeRoutingId(), peer.connectionId());
    }

    /** Reads the route's ADMIT receipt without entering a second owner turn. */
    public boolean isRouteReady(RoutingId peer, String connectionId) {
        return stateLane.isOnLane()
                ? isRouteReadyOnLane(peer, connectionId)
                : inStateLane(() -> isRouteReadyOnLane(peer, connectionId));
    }

    private boolean isRouteReadyOnLane(RoutingId peer, String connectionId) {
        return connectionId != null && connectionId.equals(readyConnections.get(peer));
    }

    /**
     * Checks RouteMesh channel readiness without advancing the weighted selection cursor. The local
     * descriptor is intentionally not a candidate: RouteMesh selection uses only remote Server
     * memberships published through admitted peer descriptors.
     */
    public boolean hasSelectableChannel(String channelName) {
        String requiredChannelName = requireChannelName(channelName);
        return inStateLane(() -> hasSelectableChannelOnLane(requiredChannelName));
    }

    private boolean hasSelectableChannelOnLane(String channelName) {
        ChannelSelectionPlan plan = channelPlans.get(channelName);
        if (plan == null) return false;
        for (var candidate : plan.candidates)
            if (channelEligibility.test(candidate.peer())) return true;
        return false;
    }

    public boolean hasReadyChannel(String channelName) {
        String requiredChannelName = requireChannelName(channelName);
        return (stateLane.isOnLane()
                        ? readyChannelMemberCountOnLane(requiredChannelName)
                        : inStateLane(() -> readyChannelMemberCountOnLane(requiredChannelName)))
                > 0;
    }

    /** Reads the selector's current candidates without advancing its cursor. */
    public long readyChannelMemberCount(String channelName) {
        String requiredChannelName = requireChannelName(channelName);
        return inStateLane(() -> readyChannelMemberCountOnLane(requiredChannelName));
    }

    private long readyChannelMemberCountOnLane(String channelName) {
        ChannelSelectionPlan plan = readyChannelPlans.get(channelName);
        if (plan == null) return 0L;
        long count = 0;
        for (var candidate : plan.candidates)
            if (channelEligibility.test(candidate.peer())) count++;
        return count;
    }

    public boolean hasSelectableChannel(String channelName, Predicate<Peer> isReady) {
        String requiredChannelName = requireChannelName(channelName);
        Objects.requireNonNull(isReady, "isReady");
        Set<Peer> ready =
                peers().stream().filter(isReady).collect(java.util.stream.Collectors.toSet());
        return inStateLane(
                () ->
                        !eligibleChannelTargets(requiredChannelName, ready::contains, peersOnLane())
                                .isEmpty());
    }

    public Optional<Peer> selectPlacement() {
        return selectPlacement(ignored -> true);
    }

    public Optional<Peer> selectPlacement(Predicate<Peer> isReady) {
        Objects.requireNonNull(isReady, "isReady");
        Set<Peer> ready =
                peers().stream()
                        .filter(peer -> peer.descriptor().acceptsPlacement())
                        .filter(isReady)
                        .collect(java.util.stream.Collectors.toSet());
        return inStateLane(
                () ->
                        selectRangeOnLane(
                                "placement",
                                peersOnLane().stream()
                                        .filter(peer -> peer.descriptor().acceptsPlacement())
                                        .filter(ready::contains)
                                        .map(
                                                peer ->
                                                        new WeightedPeer(
                                                                peer,
                                                                peer.descriptor()
                                                                        .placementWeight()))
                                        .toList()));
    }

    private Optional<Peer> selectRangeOnLane(String key, List<WeightedPeer> eligible) {
        long total = 0;
        for (WeightedPeer candidate : eligible) {
            total = Math.addExact(total, candidate.weight());
        }
        if (total == 0) {
            placementSelectionCursors.remove(key);
            return Optional.empty();
        }
        long cursor = placementSelectionCursors.getOrDefault(key, 0L);
        placementSelectionCursors.put(key, cursor == Long.MAX_VALUE ? 0L : cursor + 1);
        long selected = Math.floorMod(cursor, total);
        long offset = 0;
        for (WeightedPeer value : eligible) {
            offset = Math.addExact(offset, value.weight());
            if (selected < offset) {
                return Optional.of(value.peer());
            }
        }
        throw new IllegalStateException("weighted placement did not select a peer");
    }

    private Optional<Peer> selectOnLane(String key, List<WeightedPeer> eligible) {
        long total = 0;
        for (WeightedPeer candidate : eligible) {
            total = Math.addExact(total, candidate.weight());
        }
        if (total == 0) {
            dynamicSelectionCurrents.remove(key);
            return Optional.empty();
        }

        List<WeightedPeer> ordered =
                eligible.stream()
                        .sorted(
                                Comparator.comparing(
                                        value ->
                                                value.peer()
                                                        .descriptor()
                                                        .nodeRoutingId()
                                                        .toString()))
                        .toList();
        Map<String, Long> currentByNode =
                dynamicSelectionCurrents.computeIfAbsent(key, ignored -> new HashMap<>());
        Set<String> eligibleIds =
                ordered.stream()
                        .map(value -> value.peer().descriptor().nodeRoutingId().toString())
                        .collect(java.util.stream.Collectors.toSet());
        currentByNode.keySet().removeIf(id -> !eligibleIds.contains(id));

        WeightedPeer selected = null;
        long selectedCurrent = Long.MIN_VALUE;
        for (WeightedPeer candidate : ordered) {
            String identity = candidate.peer().descriptor().nodeRoutingId().toString();
            long current =
                    Math.addExact(currentByNode.getOrDefault(identity, 0L), candidate.weight());
            currentByNode.put(identity, current);
            if (selected == null
                    || current > selectedCurrent
                    || current == selectedCurrent
                            && identity.compareTo(
                                            selected.peer().descriptor().nodeRoutingId().toString())
                                    < 0) {
                selected = candidate;
                selectedCurrent = current;
            }
        }
        if (selected == null) {
            throw new IllegalStateException("weighted selection did not select a peer");
        }
        String selectedId = selected.peer().descriptor().nodeRoutingId().toString();
        currentByNode.put(selectedId, Math.subtractExact(currentByNode.get(selectedId), total));
        return Optional.of(selected.peer());
    }

    private Optional<Peer> selectPreparedOnLane(
            Map<String, ChannelSelectionPlan> plans, String channelName) {
        ChannelSelectionPlan plan = plans.get(channelName);
        return Optional.ofNullable(plan == null ? null : plan.next(channelEligibility));
    }

    private void rebuildChannelPlansOnLane() {
        rebuildChannelPlansOnLane(channelPlans, ignored -> true);
        rebuildChannelPlansOnLane(readyChannelPlans, this::isReady);
        observationPublisher.run();
    }

    private void rebuildChannelPlansOnLane(
            Map<String, ChannelSelectionPlan> plans, Predicate<Peer> eligiblePeer) {
        Set<String> channelNames = new HashSet<>();
        for (Peer peer : peers.values()) {
            for (ZLinkServiceNodeDescriptor.Channel channel : peer.descriptor().channels()) {
                channelNames.add(channel.name());
            }
        }
        plans.keySet().removeIf(channel -> !channelNames.contains(channel));
        List<Peer> snapshot = peersOnLane();
        for (String channelName : channelNames) {
            List<WeightedPeer> eligible = channelTargets(channelName, eligiblePeer, snapshot);
            ChannelSelectionPlan previous = plans.get(channelName);
            Map<String, Long> currents = previous == null ? Map.of() : previous.currentSnapshot();
            plans.put(
                    channelName,
                    eligible.isEmpty()
                            ? unavailableChannelPlan(channelName, snapshot)
                            : ChannelSelectionPlan.prepare(eligible, currents));
        }
    }

    private static ChannelSelectionPlan unavailableChannelPlan(
            String channelName, List<Peer> snapshot) {
        // Prepared with the selector at topology-change time, never on a send.
        for (Peer peer : snapshot) {
            for (ZLinkServiceNodeDescriptor.Channel channel : peer.descriptor().channels()) {
                if (channel.name().equals(channelName)) {
                    switch (peer.descriptor().state()) {
                        case RETIRING, DRAINING, STOPPED -> {}
                        default -> {
                            return ChannelSelectionPlan.EMPTY;
                        }
                    }
                }
            }
        }
        return ChannelSelectionPlan.DRAINING;
    }

    private List<WeightedPeer> eligibleChannelTargets(
            String channelName, Predicate<Peer> isReady, List<Peer> candidates) {
        return channelTargets(channelName, isReady.and(channelEligibility), candidates);
    }

    private List<WeightedPeer> channelTargets(
            String channelName, Predicate<Peer> isReady, List<Peer> candidates) {
        String requiredChannelName = requireChannelName(channelName);
        Objects.requireNonNull(isReady, "isReady");
        List<WeightedPeer> eligible = new ArrayList<>();
        for (Peer peer : candidates) {
            if (!isReady.test(peer)) {
                continue;
            }
            for (ZLinkServiceNodeDescriptor.Channel channel : peer.descriptor().channels()) {
                if (channel.name().equals(requiredChannelName)
                        && channel.weight() > 0
                        && peer.descriptor().state() == ZLinkServiceNodeDescriptor.State.SERVING) {
                    eligible.add(new WeightedPeer(peer, channel.weight()));
                    break;
                }
            }
        }
        return eligible;
    }

    private static String requireChannelName(String channelName) {
        if (channelName == null || channelName.isBlank()) {
            throw new IllegalArgumentException("channelName is required");
        }
        return channelName;
    }

    /** An admitted peer and the identity of the Core-selected route it was admitted on. */
    public record Peer(
            ZLinkServiceNodeDescriptor descriptor,
            String connectionId,
            ZLinkServiceLivenessRegistry.PeerState liveness) {
        public Peer(ZLinkServiceNodeDescriptor descriptor, String connectionId) {
            this(descriptor, connectionId, null);
        }

        public Peer {
            Objects.requireNonNull(descriptor, "descriptor");
            if (connectionId == null || connectionId.isBlank()) {
                throw new IllegalArgumentException("connectionId is required");
            }
        }
    }

    public enum AdmissionResult {
        ADMITTED,
        MESH_MISMATCH,
        INVALID_DESCRIPTOR,
        STALE_DESCRIPTOR
    }

    private record WeightedPeer(Peer peer, int weight) {}

    private static final class ChannelSelectionPlan {
        private static final ChannelSelectionPlan EMPTY =
                new ChannelSelectionPlan(
                        List.of(),
                        new int[0],
                        new long[0][],
                        0,
                        null,
                        ChannelSelectionFailure.NOT_READY);
        private static final ChannelSelectionPlan DRAINING =
                new ChannelSelectionPlan(
                        List.of(),
                        new int[0],
                        new long[0][],
                        0,
                        null,
                        ChannelSelectionFailure.DRAINING);

        private final List<WeightedPeer> candidates;
        private final ChannelSelectionFailure unavailableReason;
        private final int[] winners;
        private final long[][] statesBefore;
        private final int cycleStart;
        private final long[] fallbackCurrents;
        private int cursor;

        private ChannelSelectionPlan(
                List<WeightedPeer> candidates,
                int[] winners,
                long[][] statesBefore,
                int cycleStart,
                long[] fallbackCurrents,
                ChannelSelectionFailure unavailableReason) {
            this.candidates = candidates;
            this.unavailableReason = unavailableReason;
            this.winners = winners;
            this.statesBefore = statesBefore;
            this.cycleStart = cycleStart;
            this.fallbackCurrents = fallbackCurrents;
        }

        static ChannelSelectionPlan prepare(
                List<WeightedPeer> eligible, Map<String, Long> previousCurrents) {
            if (eligible.isEmpty()) {
                return EMPTY;
            }
            List<WeightedPeer> ordered =
                    eligible.stream()
                            .sorted(
                                    (left, right) ->
                                            compareRoutingIds(
                                                    left.peer().descriptor().nodeRoutingId(),
                                                    right.peer().descriptor().nodeRoutingId()))
                            .toList();
            long[] initial = new long[ordered.size()];
            for (int index = 0; index < ordered.size(); index++) {
                initial[index] = previousCurrents.getOrDefault(identity(ordered.get(index)), 0L);
            }
            long[] currents = initial.clone();
            Map<StateVector, Integer> visited = new HashMap<>();
            List<Integer> preparedWinners = new ArrayList<>();
            List<long[]> preparedStates = new ArrayList<>();
            long startedAt = System.nanoTime();
            for (int step = 0; step < PRECOMPUTE_STEP_LIMIT; step++) {
                StateVector state = new StateVector(currents);
                Integer repeatedAt = visited.putIfAbsent(state, preparedWinners.size());
                if (repeatedAt != null) {
                    return new ChannelSelectionPlan(
                            ordered,
                            preparedWinners.stream().mapToInt(Integer::intValue).toArray(),
                            preparedStates.toArray(long[][]::new),
                            repeatedAt,
                            null,
                            ChannelSelectionFailure.NOT_READY);
                }
                preparedStates.add(currents.clone());
                preparedWinners.add(selectAndAdvance(ordered, currents, ignored -> true));
                if (System.nanoTime() - startedAt >= PRECOMPUTE_TIME_LIMIT_NANOS) {
                    break;
                }
            }
            return new ChannelSelectionPlan(
                    ordered,
                    new int[0],
                    new long[0][],
                    0,
                    initial,
                    ChannelSelectionFailure.NOT_READY);
        }

        Peer next(Predicate<Peer> eligible) {
            if (fallbackCurrents != null) {
                int selected = selectAndAdvance(candidates, fallbackCurrents, eligible);
                return selected < 0 ? null : candidates.get(selected).peer();
            }
            // One complete schedule covers all weights, including any initial prefix.
            for (int remaining = winners.length; remaining > 0; remaining--) {
                Peer peer = candidates.get(winners[cursor++]).peer();
                if (cursor == winners.length) cursor = cycleStart;
                if (eligible.test(peer)) return peer;
            }
            return null;
        }

        Map<String, Long> currentSnapshot() {
            if (candidates.isEmpty()) {
                return Map.of();
            }
            long[] currents = fallbackCurrents != null ? fallbackCurrents : statesBefore[cursor];
            Map<String, Long> snapshot = new HashMap<>();
            for (int index = 0; index < candidates.size(); index++) {
                snapshot.put(identity(candidates.get(index)), currents[index]);
            }
            return snapshot;
        }

        private static int selectAndAdvance(
                List<WeightedPeer> candidates, long[] currents, Predicate<Peer> eligible) {
            long total = 0;
            int selected = -1;
            long selectedCurrent = Long.MIN_VALUE;
            for (int index = 0; index < candidates.size(); index++) {
                WeightedPeer candidate = candidates.get(index);
                if (!eligible.test(candidate.peer())) continue;
                total = Math.addExact(total, candidate.weight());
                long current = Math.addExact(currents[index], candidate.weight());
                currents[index] = current;
                if (selected < 0 || current > selectedCurrent) {
                    selected = index;
                    selectedCurrent = current;
                }
            }
            if (selected < 0) return -1;
            currents[selected] = Math.subtractExact(currents[selected], total);
            return selected;
        }

        private static String identity(WeightedPeer peer) {
            return peer.peer().descriptor().nodeRoutingId().toString();
        }
    }

    private static int compareRoutingIds(RoutingId left, RoutingId right) {
        byte[] leftBytes = left.toBytes();
        byte[] rightBytes = right.toBytes();
        int length = Math.min(leftBytes.length, rightBytes.length);
        for (int index = 0; index < length; index++) {
            int compared =
                    Integer.compare(
                            Byte.toUnsignedInt(leftBytes[index]),
                            Byte.toUnsignedInt(rightBytes[index]));
            if (compared != 0) {
                return compared;
            }
        }
        return Integer.compare(leftBytes.length, rightBytes.length);
    }

    private static final class StateVector {
        private final long[] values;
        private final int hash;

        private StateVector(long[] values) {
            this.values = values.clone();
            hash = java.util.Arrays.hashCode(this.values);
        }

        @Override
        public boolean equals(Object value) {
            return value instanceof StateVector other
                    && java.util.Arrays.equals(values, other.values);
        }

        @Override
        public int hashCode() {
            return hash;
        }
    }
}
