package systems.zlink.framework.runtime.host;

import systems.zlink.framework.channels.ZLinkMeshChannelRuntimeOptions;
import systems.zlink.framework.channels.ZLinkMeshPlacementRuntimeOptions;
import systems.zlink.framework.channels.ZLinkRouteMeshRuntimeOptions;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.monitoring.ZLinkMeshChannelSnapshot;
import systems.zlink.framework.monitoring.ZLinkMeshNodeSnapshot;
import systems.zlink.framework.monitoring.ZLinkMeshPeerSnapshot;
import systems.zlink.framework.monitoring.ZLinkObservedStatus;
import systems.zlink.framework.monitoring.ZLinkPlacementSnapshot;
import systems.zlink.framework.monitoring.ZLinkRouteMeshRuntime;
import systems.zlink.framework.monitoring.ZLinkTopologyReason;
import systems.zlink.framework.monitoring.ZLinkTopologyState;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkMeshNodeMonitoringProjection;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkTopologyRuntimeProjection;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkTopologyStatusSource;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

final class ZLinkRouteMeshRuntimeView
        implements ZLinkRouteMeshRuntime, ZLinkRouteMeshRuntimeOptions, AutoCloseable {
    private static final Logger LOGGER =
            Logger.getLogger(ZLinkRouteMeshRuntimeView.class.getName());
    private static final long LOCATION_HEALTH_QUERY_TIMEOUT_MILLIS = 500;
    private final ZLinkFrameworkRuntime runtime;
    private final ZLinkTopologyStatusSource<ZLinkMeshNodeSnapshot> statuses;
    private final ConcurrentHashMap<String, SignalHub> signalHubs = new ConcurrentHashMap<>();

    ZLinkRouteMeshRuntimeView(ZLinkFrameworkRuntime runtime) {
        this.runtime = runtime;
        statuses =
                new ZLinkTopologyStatusSource<>(
                        this::buildSnapshot,
                        ZLinkMeshNodeSnapshot::sequence,
                        status ->
                                status.state() == ZLinkTopologyState.STOPPED
                                        || status.state() == ZLinkTopologyState.FAILED,
                        status -> status.state() == ZLinkTopologyState.STOPPING);
    }

    @Override
    public ZLinkMeshNodeSnapshot snapshot(String meshName) {
        return statuses.snapshot(meshName);
    }

    private ZLinkMeshNodeSnapshot buildSnapshot(String meshName, ZLinkMeshNodeSnapshot previous) {
        ZLinkFrameworkRuntimeState hostState = runtime.status().state();
        var oldPeers = previous == null ? List.<ZLinkMeshPeerSnapshot>of() : previous.peers();
        var oldChannels =
                previous == null ? List.<ZLinkMeshChannelSnapshot>of() : previous.channels();
        var oldPlacement = previous == null ? null : previous.placement();
        var peers = oldPeers;
        int readyPeerCount = previous == null ? 0 : previous.readyPeerCount();
        int actorCount = oldPlacement == null ? 0 : oldPlacement.activeActorCount();
        int spotCount = oldPlacement == null ? 0 : oldPlacement.activeSpotCount();
        boolean placementAvailable = false;
        boolean hostOnly =
                hostState == ZLinkFrameworkRuntimeState.PREPARING
                        || runtime.closing()
                        || hostState == ZLinkFrameworkRuntimeState.STOPPED
                        || hostState == ZLinkFrameworkRuntimeState.ERROR;
        ZLinkTopologyState state;
        ZLinkTopologyReason placementReason;
        List<ZLinkMeshChannelSnapshot> channels;
        if (hostOnly) {
            state = ZLinkTopologyRuntimeProjection.hostState(hostState);
            placementReason = placementUnavailableReason(hostState, true);
            var names =
                    previous == null
                            ? channelNames(meshName)
                            : oldChannels.stream()
                                    .map(ZLinkMeshChannelSnapshot::channelName)
                                    .toList();
            var readyTargets =
                    previous == null
                            ? Collections.nCopies(names.size(), 0)
                            : oldChannels.stream()
                                    .map(ZLinkMeshChannelSnapshot::readyTargetCount)
                                    .toList();
            channels = projectChannels(oldChannels, names, readyTargets, false);
        } else {
            var node = requireNode(meshName);
            var names = channelNames(meshName);
            boolean locationStoreHealthy = locationStoreHealthy();
            ZLinkMeshNodeMonitoringProjection placement =
                    runtime.monitoringMeshNodeProjection(meshName);
            var topology = node.readRouteMeshTopology(oldPeers, names);
            state =
                    hostState == ZLinkFrameworkRuntimeState.SERVING
                            ? topologyState(topology.state())
                            : ZLinkTopologyRuntimeProjection.hostState(hostState);
            if (state == ZLinkTopologyState.READY && !locationStoreHealthy) {
                state = ZLinkTopologyState.DEGRADED;
            }
            placementAvailable =
                    state == ZLinkTopologyState.READY
                            && placement.objectRole() == ZLinkMeshNodeObjectRole.SERVER
                            && placement.placementWeight() > 0
                            && hasActivationCapacity(placement)
                            && hasAvailableObjectCapacity(placement);
            if (state == ZLinkTopologyState.READY && topology.requiredPeerUnavailable()) {
                state = ZLinkTopologyState.DEGRADED;
            }
            peers = topology.peers();
            readyPeerCount = topology.readyPeerCount();
            actorCount = runtime.activeActorCount(meshName);
            spotCount = runtime.activeSpotCount(meshName);
            placementReason =
                    placementAvailable
                            ? null
                            : placementUnavailableReason(hostState, locationStoreHealthy);
            channels =
                    projectChannels(
                            oldChannels,
                            names,
                            topology.readyTargets(),
                            hostState == ZLinkFrameworkRuntimeState.SERVING);
        }

        boolean samePlacement =
                oldPlacement != null
                        && oldPlacement.isAvailable() == placementAvailable
                        && oldPlacement.activeActorCount() == actorCount
                        && oldPlacement.activeSpotCount() == spotCount
                        && oldPlacement.unavailableReason().orElse(null) == placementReason;
        boolean isReady = state == ZLinkTopologyState.READY && !hostOnly;
        if (previous != null
                && previous.state() == state
                && previous.isReady() == isReady
                && previous.readyPeerCount() == readyPeerCount
                && peers == oldPeers
                && channels == oldChannels
                && samePlacement) {
            return previous;
        }
        return new ZLinkMeshNodeSnapshot(
                meshName,
                state,
                isReady,
                readyPeerCount,
                channels,
                peers,
                samePlacement
                        ? oldPlacement
                        : new ZLinkPlacementSnapshot(
                                placementAvailable,
                                actorCount,
                                spotCount,
                                Optional.ofNullable(placementReason)),
                previous == null ? 1 : Math.addExact(previous.sequence(), 1),
                Instant.now());
    }

    private List<String> channelNames(String meshName) {
        return runtime.monitoringMeshNodeChannelNames(meshName).stream()
                .distinct()
                .sorted()
                .toList();
    }

    private static List<ZLinkMeshChannelSnapshot> projectChannels(
            List<ZLinkMeshChannelSnapshot> previous,
            List<String> names,
            List<Integer> readyTargets,
            boolean hostServing) {
        List<ZLinkMeshChannelSnapshot> changed = null;
        for (int index = 0; index < names.size(); index++) {
            String name = names.get(index);
            int count = readyTargets.get(index);
            boolean ready = hostServing && count > 0;
            var old = index < previous.size() ? previous.get(index) : null;
            boolean same =
                    old != null
                            && old.channelName().equals(name)
                            && old.readyTargetCount() == count
                            && old.isReady() == ready;
            if (!same && changed == null) changed = new ArrayList<>(previous.subList(0, index));
            if (changed != null) {
                changed.add(same ? old : new ZLinkMeshChannelSnapshot(name, ready, count));
            }
        }
        if (changed != null) return changed;
        return names.size() == previous.size() ? previous : previous.subList(0, names.size());
    }

    @Override
    public Flow.Publisher<ZLinkObservedStatus<ZLinkMeshNodeSnapshot>> observe(
            String meshName, int capacity) {
        var publisher = statuses.observe(meshName, capacity);
        if (statuses.isTerminal(meshName) || runtime.closing()) {
            return publisher;
        }
        signalHubs.compute(
                meshName,
                (ignored, existing) -> existing == null ? new SignalHub(meshName) : existing);
        return publisher;
    }

    @Override
    public boolean isReady(String meshName) {
        return snapshot(meshName).isReady();
    }

    @Override
    public ZLinkMeshChannelRuntimeOptions channel(String meshName, String channelName) {
        return options().channel(meshName, channelName);
    }

    @Override
    public ZLinkMeshPlacementRuntimeOptions mesh(String meshName) {
        return options().mesh(meshName);
    }

    @Override
    public ZLinkMeshChannelRuntimeOptions channel(String channelName) {
        return options().channel(channelName);
    }

    private ZLinkRouteMeshRuntimeOptions options() {
        return runtime.routeMeshRuntimeOptionsInternal();
    }

    void signalAll() {
        statuses.signalAll();
    }

    void startObserving() {
        signalHubs.values().forEach(SignalHub::register);
    }

    @Override
    public void close() {
        signalHubs.values().forEach(SignalHub::close);
        signalHubs.clear();
    }

    private ZLinkInternalMeshNode requireNode(String meshName) {
        if (meshName == null || meshName.isBlank()) {
            throw new IllegalArgumentException("meshName is required");
        }
        ZLinkInternalMeshNode node = runtime.monitoringMeshNode(meshName);
        if (node == null) {
            throw new ZLinkConfigurationException("RouteMesh is not configured: " + meshName);
        }
        return node;
    }

    private static ZLinkTopologyReason placementUnavailableReason(
            ZLinkFrameworkRuntimeState hostState, boolean locationStoreHealthy) {
        return switch (hostState) {
            case RELOCATING, RELOCATED, DRAINING -> ZLinkTopologyReason.DRAINING;
            case PREPARING, STOPPED, ERROR -> ZLinkTopologyReason.RUNTIME_NOT_READY;
            case SERVING ->
                    locationStoreHealthy
                            ? ZLinkTopologyReason.CAPACITY_EXCEEDED
                            : ZLinkTopologyReason.LOCATION_UNAVAILABLE;
        };
    }

    private boolean locationStoreHealthy() {
        try {
            return ZLinkExecutionSubmission.orTimeout(
                            runtime.monitoringLocationRuntimeQuery()
                                    .getStatus()
                                    .toCompletableFuture(),
                            LOCATION_HEALTH_QUERY_TIMEOUT_MILLIS,
                            TimeUnit.MILLISECONDS)
                    .join()
                    .storeHealthy();
        } catch (ZLinkConfigurationException notConfigured) {
            return true;
        } catch (RuntimeException unavailable) {
            return false;
        }
    }

    private static ZLinkTopologyState topologyState(MeshNodeState state) {
        return switch (state) {
            case CREATED -> ZLinkTopologyState.STARTING;
            case STARTED, PARTIAL_READY, READY -> ZLinkTopologyState.READY;
            case DRAINING -> ZLinkTopologyState.STOPPING;
            case STOPPED -> ZLinkTopologyState.STOPPED;
            case ERROR -> ZLinkTopologyState.FAILED;
        };
    }

    private static boolean hasAvailableObjectCapacity(ZLinkMeshNodeMonitoringProjection placement) {
        return hasRemainingCapacity(placement.objectCapacity().actors())
                || hasRemainingCapacity(placement.objectCapacity().spots());
    }

    private static boolean hasRemainingCapacity(ZLinkCapacityUsage capacity) {
        return capacity.limit() == 0
                || (long) capacity.active() + capacity.reserved() < capacity.limit();
    }

    private static boolean hasActivationCapacity(ZLinkMeshNodeMonitoringProjection placement) {
        int limit = placement.activationConcurrency().limit();
        return limit == 0 || placement.activationConcurrency().active() < limit;
    }

    private final class SignalHub implements AutoCloseable {
        private final String meshName;
        private final ZLinkStateLane stateLane = new ZLinkStateLane();
        private boolean stopped;
        private boolean subscriptionStarted;
        private AutoCloseable subscription;

        SignalHub(String meshName) {
            this.meshName = meshName;
            statuses.onActiveSubscriptions(
                    meshName,
                    active -> {
                        if (active) register();
                    });
        }

        void register() {
            stateLane
                    .runAsync(
                            () -> {
                                if (stopped
                                        || subscriptionStarted
                                        || runtime.status().state()
                                                == ZLinkFrameworkRuntimeState.PREPARING)
                                    return null;
                                ZLinkInternalMeshNode node = requireNode(meshName);
                                subscriptionStarted = true;
                                return node;
                            })
                    .thenAccept(
                            node -> {
                                if (node == null) return;
                                AutoCloseable created;
                                try {
                                    created = node.onStateChanged(this::signal);
                                } catch (RuntimeException failure) {
                                    registrationFailed(failure);
                                    return;
                                }
                                stateLane
                                        .runAsync(
                                                () -> {
                                                    if (stopped) return false;
                                                    subscription = created;
                                                    return true;
                                                })
                                        .whenComplete(
                                                (retained, failure) -> {
                                                    if (failure != null
                                                            || !Boolean.TRUE.equals(retained))
                                                        closeSubscription(created);
                                                    if (failure != null)
                                                        registrationFailed(failure);
                                                    else if (retained) signal();
                                                });
                            })
                    .exceptionally(
                            failure -> {
                                registrationFailed(failure);
                                return null;
                            });
        }

        private void registrationFailed(Throwable failure) {
            stateLane
                    .runAsync(
                            () -> {
                                subscriptionStarted = false;
                                return !stopped;
                            })
                    .whenComplete(
                            (active, ownerFailure) -> {
                                if (Boolean.TRUE.equals(active)) statuses.fail(meshName, failure);
                                LOGGER.log(
                                        Level.WARNING,
                                        "Mesh status source registration failed",
                                        failure);
                                if (ownerFailure != null)
                                    LOGGER.log(
                                            Level.WARNING,
                                            "Mesh status source failure delivery failed",
                                            ownerFailure);
                            });
        }

        void signal() {
            statuses.signal(meshName);
        }

        @Override
        public void close() {
            stateLane
                    .runAsync(
                            () -> {
                                if (stopped) return null;
                                stopped = true;
                                AutoCloseable active = subscription;
                                subscription = null;
                                return active;
                            })
                    .whenComplete(
                            (current, failure) -> {
                                closeSubscription(current);
                                if (failure != null)
                                    LOGGER.log(
                                            Level.WARNING,
                                            "Mesh status source close failed",
                                            failure);
                            });
        }

        private void closeSubscription(AutoCloseable current) {
            if (current == null) return;
            try {
                current.close();
            } catch (Exception failure) {
                LOGGER.log(Level.WARNING, "Mesh status subscription cleanup failed", failure);
            }
        }
    }
}
