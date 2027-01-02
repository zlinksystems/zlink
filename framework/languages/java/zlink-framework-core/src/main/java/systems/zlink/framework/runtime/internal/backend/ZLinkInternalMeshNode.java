package systems.zlink.framework.runtime.internal.backend;

import com.google.protobuf.ByteString;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.monitoring.ZLinkMeshPeerSnapshot;
import systems.zlink.framework.monitoring.ZLinkPeerState;
import systems.zlink.framework.monitoring.ZLinkTopologyReason;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeMonitor;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeStatus;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerEntry;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.binding.spot.PeerChannels;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectPeer;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.service.ZLinkBindingSubmissions;
import systems.zlink.framework.runtime.internal.service.ZLinkInstanceActivationRequest;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec.CanonicalRelocationPacket;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceMessageFollowWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime;
import systems.zlink.framework.runtime.mesh.MeshNodeRegistration.RouterSocketConfig;
import systems.zlink.framework.streams.ZLinkStreamCodec;

import zlink.framework.service.v1.ServiceWireV1;
import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

public interface ZLinkInternalMeshNode extends ZLinkBackendObject {
    default void cancelPendingOperations() {}

    /** Completes when every request that left this node has its result. */
    default CompletionStage<Void> awaitSentRequests() {
        return CompletableFuture.completedFuture(null);
    }

    /** Installs the host-owned dispatch-error sink used by transport completion observers. */
    default void setDispatchErrorReporter(ZLinkDispatchErrorReporter reporter) {
        // Alternate backends may report transport failures through their own diagnostics path.
    }

    default boolean isServing() {
        return true;
    }

    default Optional<String> localEntrySpotId() {
        return Optional.empty();
    }

    default int[] actorCreateFailure(String actorId, RoutingId sourceRid, Throwable failure) {
        return ZLinkRequestFailureMapping.outgoing(failure);
    }

    default void setApplicationJobQueue(ZLinkApplicationJobQueue value) {
        // Alternate backends may provide their own ordinary-claim boundary.
    }

    /** Reads the host-owned shutdown admission seal; relocation does not seal it. */
    default void setPeerAdmissionSealGate(java.util.function.BooleanSupplier gate) {
        // Alternate backends may not initiate service admission.
    }

    /** Publishes Draining to admitted peers while accepted work completes. */
    default void markServiceDraining() {
        // Alternate backends may not publish service descriptors.
    }

    /** Sets the linger policy applied immediately before closing the RouteMesh ROUTER socket. */
    default void setCloseLingerSupplier(Supplier<Duration> linger) {}

    /** Removes a peer connection intent without disconnecting the peer from the socket. */
    default void removePeerConnectionWithoutDisconnect(long connectionIntentId) {
        removePeerConnection(connectionIntentId);
    }

    /**
     * Runtime monitoring §5·§11: updates the set of peer routing IDs whose Location descriptors
     * were live in the last successful Store read (plus any manually configured peers).
     */
    default void updateLiveDiscoveryPeers(java.util.Set<RoutingId> liveNodeRids) {}

    default RoutingId routingId() {
        return null;
    }

    default long lifecycleGeneration() {
        return 0L;
    }

    /**
     * Session-Actor binding §4: this host's Session owner identity, read from its own live MeshNode
     * descriptor. Empty while that descriptor is not live.
     */
    default Optional<PeerAuthorityFence> localSessionOwner() {
        return Optional.empty();
    }

    default CompletionStage<Void> refreshSessionFences(
            java.util.List<ZLinkAutoConnectPeer> descriptors, ZLinkLocationRepository repository) {
        return java.util.concurrent.CompletableFuture.completedFuture(null);
    }

    default boolean matchesLocalSessionOwner(
            RoutingId rid, long lifecycle, String ownerId, long leaseGeneration) {
        return localSessionOwner()
                .filter(owner -> owner.identifies(rid, lifecycle, ownerId, leaseGeneration))
                .isPresent();
    }

    void setBind(String endpoint);

    default void setAdvertiseHost(String host) {
        // Alternate backends may use the bind address as their advertised
        // endpoint and do not need a separate listener identity.
    }

    /** The endpoint this started node advertises for its bound listener. */
    String advertisedEndpoint();

    void addChannel(String channelName);

    void setChannelWeight(String channelName, int weight);

    default int placementWeight() {
        return 100;
    }

    default void setPlacementWeight(int weight) {
        // Optional for test and alternate backends that do not publish
        // Framework-owned service descriptors.
    }

    default void setObjectRole(ZLinkMeshNodeObjectRole role) {
        // Optional for alternate backends that do not publish Framework
        // service admission descriptors.
    }

    default long maxMessageSize() {
        return 0;
    }

    default void setMaxMessageSize(long value) {
        throw new UnsupportedOperationException("MeshNode max message size is not available");
    }

    default void setRouterSocketConfig(RouterSocketConfig config) {}

    default void setRouterReceiveTimeout(Duration value) {
        // Optional for test and alternate backends that do not expose Core
        // RouteMesh admission yet.
    }

    void setRoutingId(RoutingId routingId);

    void start();

    /**
     * Defers the local descriptor's serving transition until the host calls {@link
     * #markServiceReady()} after Framework startup preparation.
     */
    default void deferServiceReadyPublication() {
        // Alternate backends may not publish a separate service descriptor.
    }

    /**
     * Publishes the local service descriptor as available for application selection after the
     * Framework host has finished preparing its handlers, objects, and peer connections.
     */
    default void markServiceReady() {
        // Alternate backends may publish readiness as part of their own host
        // lifecycle and do not expose a separate descriptor transition.
    }

    long connectPeer(String endpoint);

    long connectPeer(String endpoint, RoutingId expectedRoutingId);

    default long connectPeer(
            String endpoint,
            RoutingId expectedRoutingId,
            long expectedLifecycleGeneration,
            String expectedSecurityIdentity) {
        return connectPeer(endpoint, expectedRoutingId);
    }

    default long replacePeerConnection(
            String endpoint,
            RoutingId expectedRoutingId,
            long expectedLifecycleGeneration,
            String expectedSecurityIdentity) {
        return connectPeer(
                endpoint, expectedRoutingId, expectedLifecycleGeneration, expectedSecurityIdentity);
    }

    default CompletionStage<Void> observePeerAdmissionExpectation(
            RoutingId peerRid,
            String endpoint,
            long lifecycleGeneration,
            String securityIdentity,
            ZLinkMeshNodeObjectRole objectRole) {
        return CompletableFuture.completedFuture(null);
    }

    default CompletionStage<Void> forgetPeerAdmissionExpectation(RoutingId peerRid) {
        return CompletableFuture.completedFuture(null);
    }

    default void removePeerConnection(long connectionIntentId) {
        // Optional for alternate and test backends that do not retain connection intents.
    }

    default boolean isPeerConnectionClosing(long connectionIntentId) {
        // Optional for alternate and test backends that do not expose the
        // connection-intent close state.
        return false;
    }

    default void markPeerConnectionNotRequired(
            RoutingId peerRid, String endpoint, long lifecycleGeneration) {
        // Optional for alternate backends without descriptor-backed peer monitoring.
    }

    default void clearPeerConnectionNotRequired(RoutingId peerRid) {
        // Optional for alternate backends without descriptor-backed peer monitoring.
    }

    MeshNodeStatus status();

    List<MeshPeerEntry> peers();

    /** Reads monitoring facts from the node's published state and reuses an unchanged peer list. */
    RouteMeshTopology readRouteMeshTopology(
            List<ZLinkMeshPeerSnapshot> previousPeers, List<String> channelNames);

    record RouteMeshTopology(
            MeshNodeState state,
            List<ZLinkMeshPeerSnapshot> peers,
            int readyPeerCount,
            boolean requiredPeerUnavailable,
            List<Integer> readyTargets) {
        public RouteMeshTopology {
            peers = List.copyOf(peers);
            readyTargets = List.copyOf(readyTargets);
        }

        /** Collects one node read. The peer list is materialized at its first difference. */
        public static final class Builder {
            private final List<ZLinkMeshPeerSnapshot> previous;
            private final int[] readyTargets;
            private List<ZLinkMeshPeerSnapshot> changed;
            private int peerCount;
            private int readyPeerCount;
            private boolean requiredPeerUnavailable;

            public Builder(List<ZLinkMeshPeerSnapshot> previous, int channelCount) {
                this.previous = previous;
                readyTargets = new int[channelCount];
            }

            public void addPeer(RoutingId rid, MeshPeerState state) {
                ZLinkPeerState publicState =
                        switch (state) {
                            case CONNECTING -> ZLinkPeerState.CONNECTING;
                            case ADMITTED -> ZLinkPeerState.READY;
                            case DRAINING -> ZLinkPeerState.DRAINING;
                            case NOT_REQUIRED -> ZLinkPeerState.NOT_REQUIRED;
                            default -> ZLinkPeerState.NOT_CONNECTED;
                        };
                if (publicState == ZLinkPeerState.READY) readyPeerCount++;
                if (publicState == ZLinkPeerState.CONNECTING
                        || publicState == ZLinkPeerState.NOT_CONNECTED) {
                    requiredPeerUnavailable = true;
                }
                ZLinkMeshPeerSnapshot old =
                        peerCount < previous.size() ? previous.get(peerCount) : null;
                boolean same =
                        old != null && old.nodeRid().equals(rid) && old.state() == publicState;
                if (!same && changed == null) {
                    changed = new ArrayList<>(previous.subList(0, peerCount));
                }
                if (changed != null) {
                    changed.add(
                            same
                                    ? old
                                    : new ZLinkMeshPeerSnapshot(
                                            rid, publicState, reason(publicState)));
                }
                peerCount++;
            }

            public void addReadyTarget(int channelIndex) {
                readyTargets[channelIndex]++;
            }

            public RouteMeshTopology finish(MeshNodeState state) {
                var counts = new ArrayList<Integer>(readyTargets.length);
                for (int targets : readyTargets) counts.add(targets);
                var peers = changed;
                if (peers == null) {
                    peers =
                            peerCount == previous.size()
                                    ? previous
                                    : previous.subList(0, peerCount);
                }
                return new RouteMeshTopology(
                        state, peers, readyPeerCount, requiredPeerUnavailable, counts);
            }

            private static Optional<ZLinkTopologyReason> reason(ZLinkPeerState state) {
                return switch (state) {
                    case READY, NOT_REQUIRED -> Optional.empty();
                    case DRAINING -> Optional.of(ZLinkTopologyReason.DRAINING);
                    default -> Optional.of(ZLinkTopologyReason.NO_READY_PEER);
                };
            }
        }
    }

    /**
     * Returns the current descriptor-backed peer identities for metric collection. This is internal
     * topology state, not a public snapshot.
     */
    default List<RoutingId> configuredPeerIds() {
        return peers().stream().map(MeshPeerEntry::routingId).distinct().toList();
    }

    /** Whether a physical transport edge currently exists for this peer. */
    default boolean isPeerTransportConnected(RoutingId peerRid) {
        return false;
    }

    record PeerAdmissionExpectation(
            String endpoint,
            long lifecycleGeneration,
            String securityIdentity,
            ZLinkMeshNodeObjectRole objectRole,
            String ownerId,
            long leaseGeneration,
            ZLinkFrameworkRuntimeState hostState) {
        public PeerAdmissionExpectation(
                String endpoint,
                long lifecycleGeneration,
                String securityIdentity,
                ZLinkMeshNodeObjectRole objectRole) {
            this(endpoint, lifecycleGeneration, securityIdentity, objectRole, null, 0, null);
        }

        public PeerAdmissionExpectation {
            Objects.requireNonNull(objectRole, "objectRole");
            //  lifecycleGeneration is an opaque equality token: only zero
            //  (absent) is invalid, not a negative long (spec 13 §7.1).
            if (endpoint == null
                    || endpoint.isBlank()
                    || lifecycleGeneration == 0
                    || securityIdentity == null
                    || securityIdentity.isBlank()) {
                throw new IllegalArgumentException("peer admission expectation must be complete");
            }
        }
    }

    /** Core selection and logical admission, observed without controlling physical routes. */
    record PeerRouteObservation(
            long selectedGeneration, boolean ready, PeerAdmissionExpectation expectation) {
        public PeerRouteObservation(long selectedGeneration, boolean ready) {
            this(selectedGeneration, ready, null);
        }
    }

    default PeerRouteObservation observePeerRoute(RoutingId peerRid) {
        return new PeerRouteObservation(0, false);
    }

    /**
     * Completes once the route to a remote Session owner is ready for its bound-session push
     * (relocation §4.3). When it is not ready, this asks the auto-connect owner to reconcile that
     * peer immediately (MeshNode §7.1) and then only observes the result. It never times out;
     * cancelling the returned stage ends the wait.
     */
    default CompletionStage<Void> secureSessionOwnerRoute(
            RoutingId sessionOwnerNodeRid, long sessionOwnerNodeGeneration) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException(
                        "Session owner route observation is not available"));
    }

    /** Requests ordinary auto-connect reconciliation without waiting for its result. */
    default void requestPeerReconcile(RoutingId peerRid, long peerGeneration) {}

    /** Installs the auto-connect owner's immediate reconcile entry for one peer (MeshNode §7.1). */
    default void setPeerReconcileRequester(java.util.function.Consumer<RoutingId> requester) {}

    default boolean targetLifecycleEnded(RoutingId peerRid) {
        return false;
    }

    /** Returns peers that currently satisfy this backend's ready predicate. */
    default long readyPeerCount() {
        return peers().stream()
                .filter(
                        peer ->
                                peer.state()
                                        == systems.zlink.framework.runtime.internal.binding.spot
                                                .MeshPeerState.ADMITTED)
                .map(MeshPeerEntry::routingId)
                .distinct()
                .count();
    }

    /** Returns select-one members the backend currently considers ready. */
    default long readyChannelMemberCount(String channelName) {
        return peers().stream()
                .filter(
                        peer ->
                                peer.state()
                                        == systems.zlink.framework.runtime.internal.binding.spot
                                                .MeshPeerState.ADMITTED)
                .filter(
                        peer -> {
                            PeerChannels channels =
                                    peerChannels(peer.routingId(), peer.lifecycleGeneration());
                            int index = channels.names().indexOf(channelName);
                            return index >= 0 && channels.weights().get(index) > 0;
                        })
                .map(MeshPeerEntry::routingId)
                .distinct()
                .count();
    }

    /**
     * Whether the exact admitted transport for a relocation target is available. Canonical
     * relocation's Prepare is the target-readiness handshake; it must not wait for an independent
     * liveness round-trip before that handshake can be sent.
     */
    default boolean isCanonicalRelocationTargetAdmitted(
            RoutingId peerRid, long lifecycleGeneration) {
        return peers().stream()
                .anyMatch(
                        peer ->
                                peer.routingId().equals(peerRid)
                                        && peer.lifecycleGeneration() == lifecycleGeneration
                                        && peer.state()
                                                == systems.zlink.framework.runtime.internal.binding
                                                        .spot.MeshPeerState.ADMITTED);
    }

    default boolean retainsPeerAdmission(RoutingId peerRid, long lifecycleGeneration) {
        return isCanonicalRelocationTargetAdmitted(peerRid, lifecycleGeneration);
    }

    default void retireEndedAdmission(RoutingId peerRid, long lifecycleGeneration) {}

    default void retireMissingManualPeerAdmissions(
            java.util.function.BiPredicate<RoutingId, Long> isDescriptorMissingFromScan) {}

    default PeerChannels peerChannels(RoutingId peerRid, long lifecycleGeneration) {
        return new PeerChannels(List.of(), List.of());
    }

    default Map<String, Integer> channelWeights() {
        return Map.of();
    }

    default MeshNodeMonitor openMonitor() {
        throw new UnsupportedOperationException("MeshNode monitor is not available");
    }

    /** Reports an initial signal and later changes outside the source's state lane. */
    default AutoCloseable onStateChanged(Runnable listener) {
        throw new UnsupportedOperationException("MeshNode state notifications are not available");
    }

    default AutoCloseable onPeerStateChanged(
            RoutingId target, Runnable routeChanged, Runnable lifecycleEnded) {
        return onStateChanged(routeChanged);
    }

    default CompletionStage<Void> preparePeerConnectionAsync(
            String endpoint,
            RoutingId peerRid,
            long lifecycleGeneration,
            String securityIdentity,
            java.time.Duration timeout) {
        throw new UnsupportedOperationException(
                "MeshNode peer admission completion is not available");
    }

    List<Long> connectionIntentIds();

    void startDispatch(Consumer<ZLinkMeshDispatchRecord> receiver);

    default void setApplicationReceiver(ZLinkMeshApplicationReceiver receiver) {
        // Alternate backends may not support process-local Node direct dispatch.
    }

    /**
     * Installs the immutable content-type to stream-codec mapping used by typed Actor ingress.
     * Unknown incoming content types must return an empty result so the service boundary can report
     * a protocol failure without attempting a JSON fallback.
     */
    default void setApplicationStreamCodecResolver(
            Function<String, Optional<ZLinkStreamCodec>> resolver) {
        // Alternate backends may decode the application envelope elsewhere.
    }

    default ZLinkInternalSpotNode spotNode() {
        throw new UnsupportedOperationException("MeshNode Spot backend is not available");
    }

    default Optional<RoutingId> selectPlacementTarget() {
        return Optional.empty();
    }

    default void setUserSpotOperationHandler(UserSpotOperationHandler handler) {
        // Alternate backends may not yet own Framework service operations.
    }

    default void setActorCreateOperationHandler(ActorCreateOperationHandler handler) {
        // Alternate backends may not yet own Framework Actor creation.
    }

    /** Adapts a stage-only actorJoin(28) handler with no additional drain ownership. */
    default void setCanonicalActorJoinHandler(CanonicalActorJoinHandler handler) {
        setCanonicalActorJoinReceiver(
                (source, join, payload, reply) ->
                        handler.admit(source, join, payload).whenComplete(reply));
    }

    /** The receiver owns admission through the synchronous reply submission. */
    default void setCanonicalActorJoinReceiver(CanonicalActorJoinReceiver receiver) {
        // Alternate backends may not accept canonical actorJoin service records.
    }

    /**
     * Sends one canonical actorJoin(28) request to its exact admitted peer. Transfer and relocation
     * bookkeeping deliberately do not appear in this transport boundary (spec 51 section 9).
     */
    default CompletionStage<CanonicalActorJoinReply> requestCanonicalActorJoin(
            CanonicalActorJoinRequest request, Duration timeout) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("Canonical actorJoin transport is unavailable"));
    }

    /**
     * Installs the durable source-owner resolver used before a remote Spot or Actor operation
     * enters an application queue.
     */
    default void setPeerAuthorityResolver(PeerAuthorityResolver resolver) {
        // Alternate backends may not accept stateful service operations.
    }

    /** Sets how long this node waits for a Store read of a message without a deadline. */
    default void setDefaultRequestTimeout(Duration timeout) {}

    default void confirmLocalOwnerFence(PeerAuthorityFence confirmed) {}

    default void clearLocalOwnerFence() {}

    default CompletionStage<Void> refreshLocalAuthorityFence() {
        return CompletableFuture.completedFuture(null);
    }

    /** Installs the canonical service-wire command 30-35/40-41 endpoint. */
    default void setCanonicalRelocationControlHandler(CanonicalRelocationControlHandler handler) {
        // Alternate backends may not yet support canonical relocation control.
    }

    /**
     * Accepts one canonical relocation control record for infrastructure delivery to the exact
     * admitted peer.
     */
    default CompletionStage<Void> sendCanonicalRelocationControl(
            RoutingId targetNodeRid, CanonicalRelocationPacket packet) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("Canonical relocation control is unavailable"));
    }

    /**
     * Sends command 40 as a request and completes with its command 30 or 53 reply. Other canonical
     * relocation controls remain one-way.
     */
    default CompletionStage<ServiceWireV1.ServiceRecord> requestCanonicalRelocationPrepare(
            RoutingId targetNodeRid,
            ServiceWireV1.RelocationPrepare prepare,
            Duration timeout,
            java.util.concurrent.CompletableFuture<Void> admission,
            long targetNodeGeneration) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException(
                        "Canonical relocation prepare request is unavailable"));
    }

    /**
     * Snapshots canonical {@code RELOCATION_PREPARE} replies already admitted on this node and
     * completes once each of those replies has been submitted to Core or failed locally. Prepares
     * admitted after the snapshot is taken are not waited on.
     */
    default CompletionStage<Void> awaitPendingCanonicalPrepareReplies() {
        return CompletableFuture.completedFuture(null);
    }

    default void setActorLeftHandler(ActorLeftHandler handler) {
        // Alternate backends may not yet support command 29 dispatch.
    }

    /** Submits one command 29 source-leave record; no reply or ACK exists. */
    default CompletionStage<Void> sendActorLeft(
            RoutingId sourceNodeRid, ZLinkServiceM6BWireCodec.ActorLeft left) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("Actor Left notification is unavailable"));
    }

    /**
     * Installs the infrastructure-only Message Follow notification endpoint. The notice carries
     * only route fences and queue accounting; it never enters a user Spot or Actor mailbox.
     */
    default void setMessageFollowHandler(MessageFollowHandler handler) {
        // Alternate backends may not yet support the command 50 route fence.
    }

    /**
     * Sends one exact command 50 notice to the admitted target node. Route resolution and retry are
     * owned by the caller; this method submits the notice to the supplied node only.
     */
    default CompletionStage<Void> sendMessageFollow(
            RoutingId targetNodeRid, ZLinkServiceMessageFollowWireCodec.Notice notice) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("Message Follow notification is unavailable"));
    }

    default ZLinkBindingSubmissions.Relay reserveSessionReply(
            RoutingId owner, RoutingId session, long generation) {
        return null;
    }

    /** Sends command 33 to the original requester and awaits its authenticated command 46. */
    default CompletionStage<ZLinkServiceRelocationWireCodec.ReplyRelayAck>
            requestRelocationReplyRelay(
                    RoutingId requesterNodeRid,
                    ZLinkServiceRelocationWireCodec.RequestSourceFence expectedSource,
                    ZLinkServiceRelocationWireCodec.StoredReply reply,
                    Duration timeout) {
        return requestRelocationReplyRelay(requesterNodeRid, expectedSource, reply, timeout, null);
    }

    default CompletionStage<ZLinkServiceRelocationWireCodec.ReplyRelayAck>
            requestRelocationReplyRelay(
                    RoutingId requesterNodeRid,
                    ZLinkServiceRelocationWireCodec.RequestSourceFence expectedSource,
                    ZLinkServiceRelocationWireCodec.StoredReply reply,
                    Duration timeout,
                    CompletableFuture<Void> submitted) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("Relocation reply relay is unavailable"));
    }

    default CompletionStage<ZLinkServiceRelocationWireCodec.ReplyRelayAck>
            requestRelocationReplyRelay(
                    RoutingId requesterNodeRid,
                    ZLinkServiceRelocationWireCodec.RequestSourceFence expectedSource,
                    ZLinkServiceRelocationWireCodec.StoredReply reply,
                    Duration timeout,
                    CompletableFuture<Void> submitted,
                    BooleanSupplier currentAttempt) {
        return requestRelocationReplyRelay(
                requesterNodeRid, expectedSource, reply, timeout, submitted);
    }

    default void setSessionRelocationRouteHandler(SessionRelocationRouteHandler handler) {
        // Alternate backends may not support command 44 dispatch.
    }

    default void setSessionActorFenceHandler(SessionActorFenceHandler handler) {}

    @FunctionalInterface
    interface SessionActorFenceHandler {
        CompletionStage<java.util.OptionalLong> refresh(
                RoutingId ownerNodeRid,
                ZLinkBackendStreamSocket stream,
                RoutingId sessionRid,
                ZLinkBackendActorRef actor,
                long bindingGeneration,
                long leaseGeneration,
                java.util.function.BooleanSupplier publishBinding);
    }

    default void setSessionRelocationSealHandler(SessionRelocationSealHandler handler) {
        // Alternate backends may not support command 42/43 dispatch.
    }

    /** Orders command 56 completion with STREAM push admission. */
    default void setBoundSessionReplyHandler(Function<Runnable, CompletionStage<Void>> handler) {}

    default void setBoundSessionSendHandler(BoundSessionSendHandler handler) {
        // Alternate backends may not support command 36 dispatch.
    }

    /** Sends command 42 and awaits the participant’s one-way command 43. */
    default CompletionStage<ZLinkServiceM6BWireCodec.SessionRelocationSealed> sealSessionRelocation(
            RoutingId sessionOwnerNodeRid,
            ZLinkServiceM6BWireCodec.SessionRelocationSeal command,
            Duration timeout) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("Session relocation seal is unavailable"));
    }

    /** Submits the one-way command 44 to the exact Session owner. */
    default CompletionStage<Void> sendSessionRelocationRoute(
            RoutingId sessionOwnerNodeRid,
            ZLinkServiceM6BWireCodec.SessionRelocationRoute command) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("Session relocation routing is unavailable"));
    }

    /**
     * Installs the one-way command 51 endpoint. The record is infrastructure state and must not
     * enter the application mailbox.
     */
    default void setBoundSessionCloseHandler(
            BiFunction<
                            ZLinkServiceM6BWireCodec.BoundSessionClose,
                            BooleanSupplier,
                            CompletionStage<Void>>
                    handler) {}

    default CompletionStage<Void> requestBoundSessionClose(
            ZLinkServiceM6BWireCodec.BoundSessionClose request, Duration timeout) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("Session close is unavailable"));
    }

    default void setBoundSessionUnboundHandler(
            Function<ZLinkServiceM6BWireCodec.BoundSessionUnbound, CompletionStage<Void>>
                    handler) {}

    default CompletionStage<Void> sendBoundSessionUnbound(
            ZLinkServiceM6BWireCodec.BoundSessionUnbound request) {
        return CompletableFuture.completedFuture(null);
    }

    default void setBoundSessionReplacedHandler(BoundSessionReplacedHandler handler) {
        // Alternate backends may not support bound-session replacement.
    }

    /**
     * Sends command 51 to the exact retired Session owner. Admission failure is owned by the
     * sender's bounded asynchronous retry queue; no ACK is expected for this one-way record.
     */
    default CompletionStage<Void> sendBoundSessionReplaced(
            RoutingId sessionOwnerNodeRid,
            ZLinkServiceM6BWireCodec.BoundSessionReplaced replacement) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException(
                        "Bound Session replacement notification is unavailable"));
    }

    /** Shutdown waits for {@code application}, the operation this request is sent for. */
    default CompletionStage<ActorCreateResponse> requestActorCreate(
            RoutingId targetNodeRid,
            ActorCreateIntent intent,
            Duration timeout,
            ZLinkServiceOperationRegistry.Operation<?> application) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("Remote Actor create is unavailable"));
    }

    default CompletionStage<ActorCreateResponse> requestAcceptedActorCreate(
            RoutingId targetNodeRid,
            ActorCreateIntent intent,
            Duration timeout,
            ZLinkServiceOperationRegistry.Operation<?> application,
            ZLinkLocationRuntime.Creation creation) {
        return requestActorCreate(targetNodeRid, intent, timeout, application);
    }

    /** Shutdown waits for {@code application}, the operation this request is sent for. */
    default CompletionStage<UserSpotCreateResponse> requestUserSpotCreate(
            RoutingId targetNodeRid,
            UserSpotCreateIntent intent,
            Duration timeout,
            ZLinkServiceOperationRegistry.Operation<?> application) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("Remote User Spot create is unavailable"));
    }

    default CompletionStage<UserSpotCreateResponse> requestAcceptedUserSpotCreate(
            RoutingId targetNodeRid,
            UserSpotCreateIntent intent,
            Duration timeout,
            ZLinkServiceOperationRegistry.Operation<?> application,
            ZLinkLocationRuntime.Creation creation) {
        return requestUserSpotCreate(targetNodeRid, intent, timeout, application);
    }

    default CompletionStage<UserSpotCreateResponse> requestAcceptedUserSpotCreate(
            RoutingId targetNodeRid,
            UserSpotCreateIntent intent,
            Duration timeout,
            long operationHigh,
            long operationLow,
            ZLinkServiceOperationRegistry.Operation<?> application,
            ZLinkLocationRuntime.Creation creation) {
        return requestUserSpotCreate(
                targetNodeRid, intent, timeout, operationHigh, operationLow, application);
    }

    default CompletionStage<Void> sendActorDestroy(ZLinkServiceM6BWireCodec.ActorRouteFence actor) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("Actor destroy routing"));
    }

    default void setActorDestroyHandler(
            Function<ZLinkServiceM6BWireCodec.ActorRouteFence, CompletionStage<Void>> handler) {}

    /** Shutdown waits for {@code application}, the operation this request is sent for. */
    default CompletionStage<UserSpotCloseResponse> requestUserSpotClose(
            RoutingId targetNodeRid,
            UserSpotCloseIntent intent,
            Duration timeout,
            ZLinkServiceOperationRegistry.Operation<?> application) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("Remote User Spot close is unavailable"));
    }

    default void rememberSpotAuthority(SpotAuthorityRoute route) {
        // Alternate backends may resolve the durable route on each call.
    }

    default long localAuthorityLeaseGeneration() {
        return 0L;
    }

    default void forgetSpotAuthority(SpotAuthorityRoute route) {
        // Alternate backends may resolve the durable route on each call.
    }

    default void registerInstanceIntent(
            String stableType, ZLinkServiceM6BWireCodec.InstanceRouteFence route) {
        // Alternate backends may materialize Instance Spot elsewhere.
    }

    default void registerInstanceSpotType(String stableType) {
        // Alternate backends may materialize Instance Spot elsewhere.
    }

    default void setInstanceSpotActivationValidator(
            java.util.function.Function<
                            ZLinkInstanceActivationRequest,
                            CompletionStage<ZLinkAuthorityReadResult>>
                    validator) {}

    default void registerInstanceSpotType(
            String stableType, InstanceSpotActivationHandler handler) {
        registerInstanceSpotType(stableType);
    }

    default void forgetInstanceIntent(ZLinkServiceM6BWireCodec.InstanceRouteFence route) {
        // Alternate backends may materialize Instance Spot elsewhere.
    }

    @FunctionalInterface
    interface InstanceSpotActivationHandler {
        default <T> CompletionStage<T> admit(java.util.function.Supplier<CompletionStage<T>> work) {
            return work.get();
        }

        CompletionStage<Void> activate(
                String stableType,
                ZLinkServiceM6BWireCodec.InstanceRouteFence route,
                ZLinkBackendSpot backendSpot);

        /**
         * The failure of a request whose deadline passed, or null. Decides without waiting, because
         * the messages behind this one wait for it.
         */
        default RuntimeException expiryRefusal(boolean request, long deadlineUnixMs) {
            return null;
        }

        default CompletionStage<ZLinkServiceM6BWireCodec.InstanceRouteFence> reserve(
                ZLinkInstanceActivationRequest envelope, ZLinkAuthorityReadResult authority) {
            return CompletableFuture.failedFuture(
                    new UnsupportedOperationException("Cold activation is unavailable"));
        }

        default CompletionStage<Void> activate(
                String stableType,
                ZLinkServiceM6BWireCodec.InstanceRouteFence route,
                ZLinkBackendSpot backendSpot,
                long deadlineUnixMs) {
            return activate(stableType, route, backendSpot);
        }

        default CompletionStage<Void> activate(
                String stableType,
                ZLinkServiceM6BWireCodec.InstanceRouteFence route,
                ZLinkBackendSpot backendSpot,
                long deadlineUnixMs,
                java.util.function.BiFunction<
                                ZLinkBackendSpot, CompletableFuture<Void>, CompletionStage<Void>>
                        enqueueFirst) {
            return activate(stableType, route, backendSpot, deadlineUnixMs)
                    .thenRun(() -> enqueueFirst.apply(backendSpot, new CompletableFuture<>()));
        }

        @FunctionalInterface
        interface JoinAdmission {
            CompletionStage<Void> admit(
                    Runnable register, Supplier<CompletionStage<Void>> openQueue);
        }

        default CompletionStage<Void> activate(
                String stableType,
                ZLinkServiceM6BWireCodec.InstanceRouteFence route,
                ZLinkBackendSpot backendSpot,
                long deadlineUnixMs,
                java.util.function.BiFunction<
                                ZLinkBackendSpot, CompletableFuture<Void>, CompletionStage<Void>>
                        enqueueFirst,
                boolean request,
                JoinAdmission admitJoined) {
            return activate(stableType, route, backendSpot, deadlineUnixMs, enqueueFirst)
                    .thenCompose(
                            ignored ->
                                    admitJoined.admit(
                                            () -> {},
                                            () -> CompletableFuture.completedFuture(null)));
        }

        default CompletionStage<Void> admitExisting(
                ZLinkServiceM6BWireCodec.InstanceRouteFence currentRoute,
                ZLinkServiceM6BWireCodec.InstanceSpotMessage message,
                ZLinkBackendReceived received,
                java.util.function.Predicate<ZLinkServiceM6BWireCodec.InstanceRouteFence>
                        stageIngress) {
            return null;
        }
    }

    default CompletionStage<Void> submitInstanceSpotSend(
            ZLinkServiceM6BWireCodec.InstanceRoute route,
            String stableType,
            String sourceSpotId,
            MetadataFrame metadata,
            List<Message> parts) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("Remote Instance Spot send is unavailable"));
    }

    interface UserSpotOperationHandler {
        CompletionStage<UserSpotCreateResponse> create(UserSpotCreateRequest request);

        default CompletionStage<UserSpotCreateResponse> create(
                UserSpotCreateRequest request, ZLinkLocationRuntime.Creation creation) {
            return create(request);
        }

        default CompletionStage<UserSpotCreateResponse> create(
                UserSpotCreateRequest request,
                ZLinkLocationRuntime.Creation creation,
                java.util.function.BooleanSupplier stopRetry) {
            return create(request, creation);
        }

        CompletionStage<UserSpotCloseResponse> close(UserSpotCloseRequest request);
    }

    interface ActorCreateOperationHandler {
        CompletionStage<ActorCreateResponse> create(ActorCreateRequest request);

        default CompletionStage<ActorCreateResponse> create(
                ActorCreateRequest request, ZLinkLocationRuntime.Creation creation) {
            return create(request);
        }

        default CompletionStage<ActorCreateResponse> create(
                ActorCreateRequest request,
                ZLinkLocationRuntime.Creation creation,
                java.util.function.BooleanSupplier stopRetry) {
            return create(request, creation);
        }
    }

    @FunctionalInterface
    interface CanonicalActorJoinHandler {
        CompletionStage<CanonicalActorJoinResponse> admit(
                RoutingId sourceNodeRid, ServiceWireV1.ActorJoin join, byte[] payload);
    }

    @FunctionalInterface
    interface CanonicalActorJoinReceiver {
        /** Invoke reply once with the admission result or its failure. */
        void receive(
                RoutingId sourceNodeRid,
                ServiceWireV1.ActorJoin join,
                byte[] payload,
                BiConsumer<CanonicalActorJoinResponse, Throwable> reply);
    }

    record CanonicalActorJoinRequest(
            ZLinkBackendActorRef actor,
            long actorNodeGeneration,
            long actorAuthorityOwnerGeneration,
            long actorOwnerLeaseGeneration,
            RoutingId targetNodeRid,
            long targetNodeGeneration,
            String targetSpotId,
            long targetSpotGeneration,
            long targetAuthorityOwnerGeneration,
            long targetOwnerLeaseGeneration,
            boolean entry,
            String packetName,
            String contentType,
            byte[] applicationPayload) {
        public CanonicalActorJoinRequest {
            Objects.requireNonNull(actor, "actor");
            Objects.requireNonNull(targetNodeRid, "targetNodeRid");
            Objects.requireNonNull(targetSpotId, "targetSpotId");
            Objects.requireNonNull(packetName, "packetName");
            Objects.requireNonNull(contentType, "contentType");
            applicationPayload =
                    Objects.requireNonNull(applicationPayload, "applicationPayload").clone();
        }
    }

    record CanonicalActorJoinReply(
            boolean accepted,
            long receiveChunkLimitBytes,
            List<Message> applicationReply,
            java.util.UUID handoffId) {
        public CanonicalActorJoinReply {
            applicationReply =
                    List.copyOf(Objects.requireNonNull(applicationReply, "applicationReply"));
        }

        public String replyContentType() {
            return applicationReply.isEmpty()
                    ? null
                    : ZLinkServiceM6AWireCodec.multipartDescriptor().getContentType();
        }
    }

    @FunctionalInterface
    interface PeerAuthorityResolver {
        CompletionStage<Optional<PeerAuthorityFence>> resolve(
                String meshName, RoutingId sourceNodeRid, long sourceNodeGeneration);

        default boolean excludesChannelTarget(String meshName, RoutingId rid, long generation) {
            return false;
        }

        /** Starts validation for an admitted peer without blocking admission (Location §4.1). */
        default void prefetch(
                String meshName, RoutingId sourceNodeRid, long sourceNodeGeneration) {}

        /**
         * Notifies the resolver that a peer's ended admission record was discarded (Location §4.1).
         */
        default void onEndedAdmissionRemoved(
                String meshName, RoutingId peerRid, long lifecycleGeneration) {}

        /**
         * Returns this host's current owner fence without reading the Store when this resolver owns
         * local lease lookup (Location §4.1).
         */
        default Optional<PeerAuthorityFence> resolveSelf(RoutingId nodeRid, long nodeGeneration) {
            return Optional.empty();
        }

        /** True when {@link #resolveSelf} is authoritative for this host's own owner value. */
        default boolean managesLocalOwner() {
            return false;
        }

        default boolean acceptsSessionOwnerLease(
                PeerAuthorityFence current, String ownerId, long generation) {
            return current.ownerId().equals(ownerId)
                    && current.ownerLeaseGeneration() == generation;
        }
    }

    record PeerAuthorityFence(
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            String ownerId,
            long ownerLeaseGeneration) {
        /**
         * Session-Actor binding §4: the receiving Session owner compares the identity carried by
         * command 42, 51 or 54 with its current values exactly.
         */
        public boolean identifies(
                RoutingId nodeRid, long nodeGeneration, String ownerId, long ownerLeaseGeneration) {
            return sourceNodeRid.equals(nodeRid)
                    && sourceNodeGeneration == nodeGeneration
                    && this.ownerId.equals(ownerId)
                    && this.ownerLeaseGeneration == ownerLeaseGeneration;
        }

        public PeerAuthorityFence {
            Objects.requireNonNull(sourceNodeRid, "sourceNodeRid");
            if (sourceNodeGeneration == 0 || ownerLeaseGeneration <= 0) {
                throw new IllegalArgumentException(
                        "source node and owner lease generations must be positive");
            }
            if (ownerId == null || ownerId.isBlank()) {
                throw new IllegalArgumentException("ownerId must be non-blank");
            }
        }
    }

    interface CanonicalRelocationControlHandler {
        default <T> T receiveCanonicalRecord(Supplier<T> receive) {
            return receive.get();
        }

        default Instant prepareArrivalTime() {
            return null;
        }

        CompletionStage<Void> handleRecord(
                RoutingId sourceNodeRid,
                ServiceWireV1.ServiceRecord record,
                byte[] payload,
                ByteString frozenFieldBytes);

        CompletionStage<ServiceWireV1.ServiceRecord> claimPrepare(
                RoutingId sourceNodeRid,
                Long requestSequence,
                ServiceWireV1.RelocationPrepare prepare,
                Instant arrivedAt);
    }

    @FunctionalInterface
    interface ActorLeftHandler {
        CompletionStage<Void> handle(
                RoutingId senderRid,
                long senderGeneration,
                ZLinkServiceM6BWireCodec.ActorLeft left);
    }

    @FunctionalInterface
    interface MessageFollowHandler {
        void handle(RoutingId sourceNodeRid, ZLinkServiceMessageFollowWireCodec.Notice notice);
    }

    @FunctionalInterface
    interface SessionRelocationRouteHandler {
        CompletionStage<Void> handle(
                RoutingId sourceNodeRid, ZLinkServiceM6BWireCodec.SessionRelocationRoute command);
    }

    @FunctionalInterface
    interface SessionRelocationSealHandler {
        CompletionStage<ZLinkServiceM6BWireCodec.SessionRelocationSealed> handle(
                RoutingId receivingNodeRid,
                RoutingId sourceNodeRid,
                ZLinkServiceM6BWireCodec.SessionRelocationSeal command);
    }

    @FunctionalInterface
    interface BoundSessionSendHandler {
        CompletionStage<Boolean> handle(
                RoutingId sourceNodeRid,
                long sourceNodeGeneration,
                ZLinkServiceM6BWireCodec.BoundSessionSend command,
                ZLinkServiceM6AWireCodec.ApplicationPayload payload,
                boolean remoteIngress);
    }

    @FunctionalInterface
    interface BoundSessionReplacedHandler {
        void handle(
                RoutingId sourceNodeRid, ZLinkServiceM6BWireCodec.BoundSessionReplaced replacement);
    }

    default CompletionStage<UserSpotCreateResponse> requestUserSpotCreate(
            RoutingId targetNodeRid,
            UserSpotCreateIntent intent,
            Duration timeout,
            long operationHigh,
            long operationLow,
            ZLinkServiceOperationRegistry.Operation<?> application) {
        return requestUserSpotCreate(targetNodeRid, intent, timeout, application);
    }

    record UserSpotCreateIntent(
            String spotId,
            String stableType,
            RoutingId targetNodeRid,
            long targetNodeGeneration,
            ZLinkServiceM6AWireCodec.ApplicationPayload payload,
            long deadlineUnixMs) {
        public UserSpotCreateIntent {
            Objects.requireNonNull(spotId, "spotId");
            Objects.requireNonNull(stableType, "stableType");
            Objects.requireNonNull(targetNodeRid, "targetNodeRid");
            Objects.requireNonNull(payload, "payload");
            if (targetNodeGeneration == 0) {
                throw new IllegalArgumentException("targetNodeGeneration must be nonzero");
            }
            if (payload.payloadForCodec().remaining()
                    > systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits
                            .MAXIMUM_VALUE_BYTES) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                        "User Spot creation request payload exceeds 1 MiB");
            }
        }
    }

    record ActorCreateIntent(
            String actorId,
            String stableType,
            RoutingId targetNodeRid,
            long targetNodeGeneration,
            ZLinkServiceM6AWireCodec.ApplicationPayload payload,
            long operationHigh,
            long operationLow,
            long deadlineUnixMs) {
        public ActorCreateIntent {
            Objects.requireNonNull(actorId, "actorId");
            Objects.requireNonNull(stableType, "stableType");
            Objects.requireNonNull(targetNodeRid, "targetNodeRid");
            Objects.requireNonNull(payload, "payload");
            if (targetNodeGeneration == 0) {
                throw new IllegalArgumentException("targetNodeGeneration must be nonzero");
            }
            if (payload.payloadForCodec().remaining()
                    > systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits
                            .MAXIMUM_VALUE_BYTES) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                        "Actor creation request payload exceeds 1 MiB");
            }
            if (operationHigh == 0 && operationLow == 0) {
                throw new IllegalArgumentException("operationId must not be zero");
            }
        }
    }

    record UserSpotCloseIntent(
            ZLinkServiceM6BWireCodec.UserSpotCloseFence target, long deadlineUnixMs) {
        public UserSpotCloseIntent {
            Objects.requireNonNull(target, "target");
        }
    }

    record UserSpotCreateRequest(
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            long operationHigh,
            long operationLow,
            UserSpotCreateIntent intent) {}

    record ActorCreateRequest(
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            long operationHigh,
            long operationLow,
            ActorCreateIntent intent) {}

    record UserSpotCloseRequest(
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            long operationHigh,
            long operationLow,
            UserSpotCloseIntent intent) {}

    record UserSpotCreateResponse(
            ZLinkServiceM6BWireCodec.UserSpotCreateResult result,
            String spotId,
            long objectGeneration,
            List<Message> applicationReply,
            String applicationReplyContentType) {
        public UserSpotCreateResponse(
                ZLinkServiceM6BWireCodec.UserSpotCreateResult result,
                String spotId,
                long objectGeneration,
                List<Message> applicationReply) {
            this(result, spotId, objectGeneration, applicationReply, null);
        }

        public UserSpotCreateResponse {
            Objects.requireNonNull(result, "result");
            Objects.requireNonNull(spotId, "spotId");
            applicationReply =
                    List.copyOf(Objects.requireNonNull(applicationReply, "applicationReply"));
            if (applicationReplyContentType != null && applicationReplyContentType.isBlank()) {
                throw new IllegalArgumentException("applicationReplyContentType must not be blank");
            }
        }
    }

    record ActorCreateResponse(byte[] terminalEnvelope) {
        public ActorCreateResponse {
            terminalEnvelope = Objects.requireNonNull(terminalEnvelope, "terminalEnvelope").clone();
        }

        @Override
        public byte[] terminalEnvelope() {
            return terminalEnvelope.clone();
        }
    }

    record CanonicalActorJoinResponse(
            boolean accepted, long membershipEpoch, List<Message> applicationReply) {
        public CanonicalActorJoinResponse {
            if (accepted && membershipEpoch <= 0) {
                throw new IllegalArgumentException(
                        "accepted canonical Actor Join requires membership epoch");
            }
            applicationReply =
                    List.copyOf(Objects.requireNonNull(applicationReply, "applicationReply"));
        }
    }

    record UserSpotCloseResponse(boolean closed) {}

    record SpotAuthorityRoute(
            String spotId,
            long objectGeneration,
            RoutingId targetNodeRid,
            long targetNodeGeneration,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration,
            String ownerId,
            String meshName,
            String storeVersion) {
        public SpotAuthorityRoute {
            Objects.requireNonNull(spotId, "spotId");
            Objects.requireNonNull(targetNodeRid, "targetNodeRid");
            Objects.requireNonNull(ownerId, "ownerId");
            Objects.requireNonNull(meshName, "meshName");
            Objects.requireNonNull(storeVersion, "storeVersion");
        }
    }

    /**
     * The reply decoder owns the relocation reply parts. A relay completes the producer without a
     * payload.
     */
    CompletionStage<List<Message>> requestInstanceSpot(
            ZLinkServiceM6BWireCodec.InstanceRoute route,
            String stableType,
            String sourceSpotId,
            MetadataFrame metadata,
            List<Message> parts,
            ZLinkServiceOperationRegistry operationOwner,
            ZLinkServiceOperationRegistry.Operation<?> operation,
            Function<List<Message>, ?> replyDecoder,
            CompletableFuture<Void> requestAdmission);
}
