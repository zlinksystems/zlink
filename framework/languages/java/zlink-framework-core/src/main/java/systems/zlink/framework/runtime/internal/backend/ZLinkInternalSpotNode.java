package systems.zlink.framework.runtime.internal.backend;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;
import systems.zlink.framework.runtime.internal.binding.spot.ActorTransferPrepare;
import systems.zlink.framework.runtime.internal.binding.spot.ActorTransferToken;
import systems.zlink.framework.runtime.internal.binding.spot.PrepareActorTransferResult;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;
import java.util.function.Supplier;

public interface ZLinkInternalSpotNode extends ZLinkBackendObject {
    /** The source node owns registration, submission and close in its transport turn. */
    default ZLinkServiceOperationRegistry operationRegistry() {
        return null;
    }

    /** Node-owned JVM source turn; backends without a separate owner use the selector turn. */
    default ZLinkStateLane sourceTransportLane() {
        return null;
    }

    RoutingId routingId();

    void setRoutingId(RoutingId routingId);

    void setPublisherRoutingId(RoutingId routingId);

    void setSubscriberRoutingId(RoutingId routingId);

    void setRouterBind(String endpoint);

    void setPubBind(String endpoint);

    void connectPeer(String endpoint);

    void connectPeer(RoutingId peerRid, String endpoint);

    void disconnectPeer(String endpoint);

    void disconnectPeer(RoutingId peerRid);

    default void setApplicationReceiver(ZLinkMeshApplicationReceiver receiver) {
        // Alternate backends may not support process-local Node direct dispatch.
    }

    /**
     * Installs the owner-layer relay for a stale Actor route. The handler may return true only
     * after it takes ownership of parts and the dispatch lease; false leaves both with the caller.
     */
    default void setMessageFollowRelayHandler(MessageFollowRelayHandler handler) {
        // Alternate backends may not support the raw service Actor relay.
    }

    /**
     * Installs the target-side owner for raw application ingress that reaches an object while a
     * relocation stage is still hidden. The handler takes ownership only when it returns {@code
     * true}; otherwise normal live-route admission continues.
     */
    default void setRelocationStagingIngressHandler(RelocationStagingIngressHandler handler) {
        // Alternate backends may not expose raw relocation staging.
    }

    /** Resolves current Spot authority; the activation owns Instance application admission. */
    default void setSpotAdmissionResolver(SpotAdmissionResolver resolver) {
        // Alternate backends may not expose raw target ingress.
    }

    @FunctionalInterface
    interface SpotAdmissionResolver {
        /** A null result leaves ingress to the existing target queue admission. */
        CompletionStage<? extends RuntimeException> resolve(
                String spotId,
                long authorityOwnerGeneration,
                boolean instanceIntent,
                boolean activationPresent,
                ZLinkServiceM6BWireCodec.InstanceRouteFence instanceRoute);
    }

    /** Publishes a committed Spot Message Follow route for one incarnation. */
    default void installRelocationSpotForward(
            ZLinkServiceM6BWireCodec.SpotRouteFence source,
            ZLinkServiceM6BWireCodec.SpotRouteFence target,
            Duration retention) {
        throw new UnsupportedOperationException("raw Spot relocation forwarding is unavailable");
    }

    /**
     * Installs a pre-commit staging relay route (§4.4). It has no {@code MessageFollowDuration}; it
     * ends on commit ({@link #installRelocationSpotForward}) or clear ({@link
     * #clearStagedRelocationSpotForward}).
     */
    default void stageRelocationSpotForward(
            ZLinkServiceM6BWireCodec.SpotRouteFence source,
            ZLinkServiceM6BWireCodec.SpotRouteFence target) {
        throw new UnsupportedOperationException("raw Spot relocation staging is unavailable");
    }

    /** Removes a pre-commit staging relay route without affecting a committed Message Follow. */
    default void clearStagedRelocationSpotForward(ZLinkServiceM6BWireCodec.SpotRouteFence source) {}

    /**
     * Removes a pre-commit staging relay route only when both source and target match this attempt,
     * without affecting a committed Message Follow or another attempt's staging route.
     */
    default void clearStagedRelocationSpotForward(
            ZLinkServiceM6BWireCodec.SpotRouteFence source,
            ZLinkServiceM6BWireCodec.SpotRouteFence target) {
        clearStagedRelocationSpotForward(source);
    }

    /**
     * Relays one exact stale Actor operation through the route selected by the Message Follow
     * owner. The implementation preserves the original raw operation envelope and completes with
     * the original reply frames.
     */
    default CompletionStage<List<Message>> forwardMessageFollowActor(
            ZLinkServiceM6BWireCodec.ActorMessage stale,
            ZLinkServiceM6BWireCodec.ActorRouteFence target,
            List<Message> parts) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException(
                        "raw Actor Message Follow forwarding is unavailable"));
    }

    default Optional<CompletionStage<Integer>> submitLocalNodeSend(
            RoutingId targetNodeRid, MetadataFrame metadata, List<Message> parts) {
        return Optional.empty();
    }

    default Optional<Integer> classifyNodeSendTarget(RoutingId targetNodeRid) {
        return Optional.empty();
    }

    /**
     * Classifies a RouteMesh ChannelName before a request or send is built. Implementations return
     * an admission status only when the channel has no selectable target; an empty result preserves
     * the normal transport path.
     */
    default Optional<Integer> classifyChannelTarget(String channelName) {
        return Optional.empty();
    }

    ZLinkBackendSpotRouteBridge createRouteBridge();

    ZLinkBackendSpot createSpot();

    default ZLinkBackendSpot createSpot(String spotId) {
        ZLinkBackendSpot spot = createSpot();
        spot.setRoutingId(spotId);
        return spot;
    }

    default ZLinkBackendSpot createSpot(String spotId, long objectGeneration) {
        throw new UnsupportedOperationException("Exact-generation Spot creation is unavailable");
    }

    ZLinkBackendSpot entrySpot();

    default CompletionStage<Void> sendToNode(RoutingId targetNodeRid, List<Message> parts) {
        throw new UnsupportedOperationException("MeshNode node send is unavailable");
    }

    default CompletionStage<Void> sendToNode(
            RoutingId targetNodeRid, MetadataFrame metadata, List<Message> parts) {
        if (metadata.getItemsCount() == 0) {
            return sendToNode(targetNodeRid, parts);
        }
        throw new UnsupportedOperationException("MeshNode node metadata is unavailable");
    }

    /** Uses the caller's operation lifetime for registration and submission. */
    default CompletionStage<Void> sendToChannel(String channelName, List<Message> parts) {
        throw new UnsupportedOperationException("MeshNode channel send is unavailable");
    }

    default CompletionStage<Void> sendToChannel(
            String channelName, MetadataFrame metadata, List<Message> parts) {
        if (metadata.getItemsCount() == 0) {
            return sendToChannel(channelName, parts);
        }
        throw new UnsupportedOperationException("MeshNode channel metadata is unavailable");
    }

    /** Uses the caller's operation lifetime; selector implementations select before this turn. */
    default void publish(String channelName, String topic, List<Message> parts, SendFlags flags) {
        throw new UnsupportedOperationException("MeshNode publish is unavailable");
    }

    default void publish(
            String channelName,
            String topic,
            MetadataFrame metadata,
            List<Message> parts,
            SendFlags flags) {
        if (metadata.getItemsCount() == 0) {
            publish(channelName, topic, parts, flags);
            return;
        }
        throw new UnsupportedOperationException("MeshNode publish metadata is unavailable");
    }

    ZLinkBackendActorRef createActor(String actorId, Message createRequest);

    default ZLinkBackendActorRef createActor(
            String actorId, long objectGeneration, Message createRequest) {
        ZLinkBackendActorRef created = createActor(actorId, createRequest);
        if (created.generation() != objectGeneration) {
            throw new IllegalStateException(
                    "backend Actor generation does not match the reserved "
                            + "Location Store generation");
        }
        return created;
    }

    ZLinkBackendActorRef actorLookup(String actorId);

    default boolean hasPendingActorRequests() {
        return false;
    }

    default CompletionStage<Void> awaitPendingActorRequests() {
        if (hasPendingActorRequests()) {
            return CompletableFuture.failedFuture(
                    new UnsupportedOperationException(
                            "backend must expose pending Actor request terminals"));
        }
        return CompletableFuture.completedFuture(null);
    }

    default long localAuthorityLeaseGeneration() {
        return 0L;
    }

    /** Exact local owner fence used by bound-Session relocation command 42. */
    default long localNodeGeneration() {
        return 0L;
    }

    /** Node lifecycle generation currently known for this Actor route. */
    default long actorNodeGeneration(ZLinkBackendActorRef actor) {
        return 0L;
    }

    /** Authority generation currently known for this Actor route. */
    default long actorAuthorityOwnerGeneration(ZLinkBackendActorRef actor) {
        return 0L;
    }

    /** Authority lease generation currently known for this Actor route. */
    default long actorAuthorityOwnerLeaseGeneration(ZLinkBackendActorRef actor) {
        return 0L;
    }

    default void rememberActorAuthority(
            ZLinkBackendActorRef actor,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration,
            long targetNodeGeneration) {}

    /** Observes a route for outbound use; it does not publish a local native Actor stay. */
    default void observeActorAuthority(
            ZLinkBackendActorRef actor,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration,
            long targetNodeGeneration) {
        rememberActorAuthority(
                actor, authorityOwnerGeneration, ownerLeaseGeneration, targetNodeGeneration);
    }

    CompletionStage<ZLinkBackendActorJoinResult> joinActor(
            ZLinkBackendActorRef actor,
            RoutingId targetNodeRid,
            String targetSpotId,
            List<Message> parts,
            Duration timeout);

    default CompletionStage<ZLinkBackendActorJoinResult> joinActor(
            ZLinkBackendActorRef actor,
            RoutingId targetNodeRid,
            String targetSpotId,
            long targetSpotGeneration,
            List<Message> parts,
            Duration timeout) {
        return joinActor(actor, targetNodeRid, targetSpotId, parts, timeout);
    }

    CompletionStage<Void> destroyActor(ZLinkBackendActorRef actor, Duration timeout);

    /** Destroys only the native stay with this authority generation. */
    default CompletionStage<Void> destroyActor(
            ZLinkBackendActorRef actor, long authorityOwnerGeneration, Duration timeout) {
        return destroyActor(actor, timeout);
    }

    default PrepareActorTransferResult prepareActorTransfer(
            ActorTransferPrepare prepare, Duration timeout) {
        throw new UnsupportedOperationException("Core actor transfer is unavailable");
    }

    default void commitActorTransfer(ActorTransferToken token, long newMembershipEpoch) {
        throw new UnsupportedOperationException("Core actor transfer is unavailable");
    }

    default void activateActorTransfer(ActorTransferToken token) {
        throw new UnsupportedOperationException("Core actor transfer is unavailable");
    }

    default void abortActorTransfer(ActorTransferToken token) {
        throw new UnsupportedOperationException("Core actor transfer is unavailable");
    }

    default long actorMembershipEpoch(String actorId) {
        return 0L;
    }

    default void registerTransferredActor(
            ZLinkBackendActorRef actor, String spotId, long membershipEpoch) {
        throw new UnsupportedOperationException("Core actor transfer is unavailable");
    }

    /** Publishes one target native Actor stay, including its authority fence. */
    default void registerTransferredActor(
            ZLinkBackendActorRef actor,
            String spotId,
            long membershipEpoch,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration) {
        registerTransferredActor(actor, spotId, membershipEpoch);
        rememberActorAuthority(
                actor, authorityOwnerGeneration, ownerLeaseGeneration, localNodeGeneration());
    }

    boolean sendActorBoundSession(ZLinkBackendActorRef actor, List<Message> parts, SendFlags flags);

    /**
     * Reports the logical remote bound-Session route only. The subsequent physical ROUTER admission
     * is owned by {@link #sendRemoteActorBoundSession}.
     */
    default boolean hasRemoteActorBoundSessionRoute(ZLinkBackendActorRef actor) {
        return boundSessionRoute(actor).isPresent();
    }

    /** Reports whether this Node owns the Actor's physical STREAM binding. */
    default boolean hasLocalActorBoundSessionRoute(ZLinkBackendActorRef actor) {
        return false;
    }

    /** Retains the existing synchronous STREAM admission path. */
    default boolean sendLocalActorBoundSession(
            ZLinkBackendActorRef actor, List<Message> parts, SendFlags flags) {
        return sendActorBoundSession(actor, parts, flags);
    }

    /** Submits one local bound-Session frame through binding-owned admission. */
    default CompletionStage<Void> sendLocalActorBoundSessionAsync(
            ZLinkBackendActorRef actor, List<Message> parts) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException(
                        "local bound-Session async admission is unavailable"));
    }

    default CompletionStage<Void> sendLocalActorBoundSessionAsync(
            ZLinkBackendActorRef actor, List<Message> parts, int channel) {
        return sendLocalActorBoundSessionAsync(actor, parts);
    }

    default CompletionStage<Void> sendRemoteActorBoundSession(
            ZLinkBackendActorRef actor, List<Message> parts) {
        return sendRemoteActorBoundSession(actor, parts, -1);
    }

    /** Submits one remote bound-Session frame through binding-owned admission. */
    default CompletionStage<Void> sendRemoteActorBoundSession(
            ZLinkBackendActorRef actor, List<Message> parts, int channel) {
        if (channel >= 0) {
            return CompletableFuture.failedFuture(
                    new ZlinkSubmitException(SubmitResult.NOT_SUPPORTED));
        }
        try {
            return sendActorBoundSession(actor, parts, SendFlags.DONT_WAIT)
                    ? CompletableFuture.completedFuture(null)
                    : systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls.adaptOneWay(
                            CompletableFuture.failedFuture(
                                    new ZlinkSubmitException(SubmitResult.BACKPRESSURED)),
                            true);
        } catch (RuntimeException failure) {
            return systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls.adaptOneWay(
                    CompletableFuture.failedFuture(failure), true);
        }
    }

    /** Submits a replayed bound Request result through its binding-owned command 56 place. */
    default CompletionStage<Void> submitTransferredBoundSessionReply(
            ZLinkBackendActorRef actor,
            long operationHigh,
            long operationLow,
            ZLinkServiceM6BWireCodec.BoundSessionTail tail,
            List<Message> parts) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException(
                        "transferred bound-Session reply submission is unavailable"));
    }

    /** The target now owns this accepted request and its ordered reply. */
    default void releaseTransferredBoundRequest(long requestId) {}

    void replyActorNoBind(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            long requestId,
            int flags,
            List<Message> parts);

    boolean sendToActor(
            ZLinkServiceM6BWireCodec.ActorRouteFence actor, List<Message> parts, SendFlags flags);

    /** Submits an Actor send through its owning ingress admission. */
    default CompletionStage<Void> sendToActorAsync(
            ZLinkServiceM6BWireCodec.ActorRouteFence actor, List<Message> parts) {
        try {
            return sendToActor(actor, parts, SendFlags.DONT_WAIT)
                    ? CompletableFuture.completedFuture(null)
                    : systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls.adaptOneWay(
                            CompletableFuture.failedFuture(
                                    new ZlinkSubmitException(SubmitResult.BACKPRESSURED)),
                            true);
        } catch (RuntimeException failure) {
            return systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls.adaptOneWay(
                    CompletableFuture.failedFuture(failure), true);
        }
    }

    boolean forwardActorBoundSession(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            List<Message> parts,
            SendFlags flags);

    default WireRecord encodeLocalSessionActorAccepted(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            long sourceBindingGeneration,
            long sourceSessionSequence,
            long requestSequence,
            String packetName,
            String contentType,
            Map<String, String> metadata,
            byte[] payload) {
        return null;
    }

    /**
     * Installs the relocating bound Session route as one remote binding transition of the {@link
     * RemoteSessionBindingOwner}, which binds the Actor context in the same owner turn. The binding
     * goes on from {@code sequence}, which the relocated work of that Session has advanced.
     */
    default CompletionStage<Void> installRelocatingActorBoundSession(
            ZLinkServiceM6BWireCodec.ActorRouteFence actor,
            ZLinkServiceM6BWireCodec.SessionOwnerFence session,
            ZLinkBoundSessionSequence sequence) {
        // Alternate backends may wait for the ordinary binding announcement.
        return CompletableFuture.completedFuture(null);
    }

    /** Ends a bound message whose Session sequence is not larger than the last accepted one. */
    default void rejectStaleSessionSequence(
            String actorId,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            String packetName,
            Long correlation,
            boolean request,
            Consumer<Throwable> failure) {
        throw new UnsupportedOperationException("bound Session relay is unavailable");
    }

    default Optional<BoundSessionRoute> boundSessionRoute(ZLinkBackendActorRef actor) {
        return Optional.empty();
    }

    default CompletionStage<Void> closeActorBoundSessionAsync(
            ZLinkBackendActorRef actor, Duration timeout) {
        return closeActorBoundSessionAsync(
                actor,
                timeout,
                () ->
                        CompletableFuture.failedFuture(
                                new systems.zlink.framework.errors.ZLinkFrameworkException(
                                        systems.zlink.framework.errors.ZLinkFrameworkErrorKind
                                                .INVALID_OPERATION,
                                        "No current session binding exists for Actor "
                                                + actor.actorId())));
    }

    /** Reads and submits in the binding owner's turn; the caller owns the unbound result. */
    default CompletionStage<Void> closeActorBoundSessionAsync(
            ZLinkBackendActorRef actor,
            Duration timeout,
            Supplier<CompletionStage<Void>> whenUnbound) {
        return java.util.concurrent.CompletableFuture.failedFuture(
                new UnsupportedOperationException("Session close is unavailable"));
    }

    default CompletionStage<Void> sendActorBoundSessionUnboundAsync(ZLinkBackendActorRef actor) {
        return java.util.concurrent.CompletableFuture.completedFuture(null);
    }

    void closeActorBoundSession(ZLinkBackendActorRef actor, Duration timeout);

    /** Closes only the binding of the supplied source stay and, when supplied, Session. */
    default void closeActorBoundSession(
            ZLinkBackendActorRef actor,
            RoutingId sessionRid,
            long authorityOwnerGeneration,
            Duration timeout) {
        closeActorBoundSession(actor, timeout);
    }

    /**
     * A committed relocation moved the Actor away: retires exactly the binding record of the stay
     * that ended, matched on the Actor, its Session and that stay's authority owner generation.
     */
    default CompletionStage<Void> retireDepartedActorBinding(
            ZLinkBackendActorRef actor, RoutingId sessionRid, long authorityOwnerGeneration) {
        return CompletableFuture.completedFuture(null);
    }

    /** Retires the committed relocation source and its binding, if it had one. */
    default CompletionStage<Void> retireDepartedActor(
            ZLinkBackendActorRef actor, RoutingId sessionRid, long authorityOwnerGeneration) {
        return sessionRid == null
                ? CompletableFuture.completedFuture(null)
                : retireDepartedActorBinding(actor, sessionRid, authorityOwnerGeneration);
    }

    /**
     * Completes when every Instance activation this node accepted has reached its terminal,
     * including the first message's Store cleanup. Host shutdown waits for it inside its own drain
     * deadline before it closes Spots.
     */
    default CompletionStage<Void> instanceActivationTerminals() {
        return CompletableFuture.completedFuture(null);
    }

    /**
     * The Actor's current binding record as this node stores it, including the Session owner
     * identity taken from its descriptor at bind (Session-Actor binding §4).
     */
    record BoundSessionRoute(
            RoutingId sessionOwnerNodeRid,
            long sessionOwnerNodeGeneration,
            String sessionOwnerId,
            long sessionOwnerLeaseGeneration,
            RoutingId sessionRid,
            long bindingGeneration) {
        public systems.zlink.framework.actors.ZLinkSessionBindingIdentity sessionBindingIdentity() {
            return new systems.zlink.framework.actors.ZLinkSessionBindingIdentity(
                    sessionOwnerNodeRid, sessionOwnerNodeGeneration, bindingGeneration);
        }

        public boolean isSamePhysicalSession(
                systems.zlink.framework.actors.ZLinkSessionBindingIdentity incoming,
                RoutingId incomingSessionRid) {
            return sessionOwnerNodeRid.equals(incoming.sessionOwnerNodeRid())
                    && sessionOwnerNodeGeneration == incoming.sessionOwnerNodeGeneration()
                    && sessionRid.equals(incomingSessionRid);
        }
    }

    /** Called in the binding owner's turn, after the disconnect callback terminates. */
    default void retireDisconnectedSession(
            ZLinkBackendActorRef actor, BoundSessionRoute expected) {}

    default void setRemoteSessionBindingOwner(RemoteSessionBindingOwner owner) {}

    default void setRemoteSessionBindingOwner(
            RemoteSessionBindingOwner owner, Duration duplicateBindCallbackTimeout) {
        setRemoteSessionBindingOwner(owner);
    }

    /**
     * Owns the remote bound Session fact and applies normal transitions in the Actor owner turn.
     */
    @FunctionalInterface
    interface RemoteSessionBindingOwner {
        CompletionStage<Boolean> apply(
                ZLinkInternalSpotNode node,
                ZLinkBackendActorRef actor,
                java.util.function.Function<
                                RemoteSessionBindingTransition, CompletionStage<Boolean>>
                        transition);

        /** Restores the preserved route under the relocation owner's existing move gate. */
        default CompletionStage<Boolean> restoreRelocated(
                ZLinkInternalSpotNode node,
                ZLinkBackendActorRef actor,
                java.util.function.Function<
                                RemoteSessionBindingTransition, CompletionStage<Boolean>>
                        transition) {
            return apply(node, actor, transition);
        }
    }

    /** Actor-context side of one remote binding transition. */
    interface RemoteSessionBindingTransition {
        RemoteSessionBindingTransition NONE =
                new RemoteSessionBindingTransition() {
                    @Override
                    public void bind(BoundSessionRoute route) {}

                    @Override
                    public void retire(BoundSessionRoute route) {}
                };

        /** Applies the decided binding in the state owner turn, outside the user callback. */
        default <T> CompletionStage<T> commit(
                java.util.function.Supplier<CompletionStage<T>> transition) {
            return transition.get();
        }

        void bind(BoundSessionRoute route);

        void retire(BoundSessionRoute route);

        /** Executes the callback and binding commit in one turn when a callback is required. */
        default CompletionStage<Boolean> acceptBinding(
                systems.zlink.framework.actors.ZLinkSessionBindingIdentity incoming,
                RoutingId incomingSessionRid,
                java.util.function.Function<
                                RemoteSessionBindingTransition, CompletionStage<Boolean>>
                        transition) {
            return transition.apply(this);
        }

        /** Notifies the Actor after commit, without changing the bind reply. */
        default CompletionStage<Void> sessionBound(
                systems.zlink.framework.actors.ZLinkSessionBindingIdentity incoming,
                Duration callbackTimeout) {
            return CompletableFuture.completedFuture(null);
        }

        default CompletionStage<java.util.Optional<String>> decideDuplicateBind(
                systems.zlink.framework.actors.ZLinkSessionBindingIdentity incoming,
                RoutingId incomingSessionRid,
                Runnable callbackStarted,
                systems.zlink.framework.actors.ZLinkActorCallbackCancellation cancellation) {
            return CompletableFuture.completedFuture(java.util.Optional.empty());
        }
    }

    @FunctionalInterface
    interface MessageFollowRelayHandler {
        /**
         * An authoritative absence skips local relay setup. Owners with no concurrent existence
         * read retain the full handler path; true still requires exact admission in handle.
         */
        default boolean hasSource(String actorId) {
            return true;
        }

        default ZLinkServiceM6BWireCodec.ActorRouteFence sourceFence(ZLinkBackendActorRef actor) {
            return null;
        }

        boolean handle(
                RoutingId sourceNodeRid,
                long sourceNodeGeneration,
                ZLinkServiceM6BWireCodec.ActorMessage header,
                WireRecord acceptedJournalRecord,
                List<Message> parts,
                String contentType,
                Consumer<List<Message>> reply,
                Consumer<Throwable> failure,
                Runnable terminalRelease);
    }

    interface RelocationStagingIngressHandler {
        /**
         * The generation at which a message that is not held for a relocation is checked and
         * queued. It differs from the message's own only when the node that moved the object here
         * sent the message with its generation from before that move.
         */
        default long currentOwnerGeneration(
                ZLinkInternalMeshNode.PeerAuthorityFence source,
                boolean actor,
                String objectId,
                long objectGeneration,
                long ownerGeneration) {
            return ownerGeneration;
        }

        /** The object ended here instead of moving on. */
        default void objectEnded(boolean actor, String objectId, long objectGeneration) {}

        default boolean handleReadyInstanceSpot(
                ZLinkInternalMeshNode.PeerAuthorityFence source,
                ZLinkServiceM6BWireCodec.InstanceRouteFence route,
                Supplier<WireRecord> acceptedJournalRecord,
                Consumer<List<Message>> reply,
                Consumer<Throwable> failure,
                Runnable release,
                Runnable admitted) {
            return false;
        }

        default boolean handleInstanceSpotFollow(
                Supplier<CompletionStage<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>>>
                        sourceAuthority,
                ZLinkServiceM6BWireCodec.InstanceSpotFollow follow,
                MetadataFrame metadata,
                ZLinkServiceM6AWireCodec.ApplicationPayload payload,
                Consumer<Throwable> failure) {
            return false;
        }

        /** Holds a publish that a Spot being relocated to this node has accepted. */
        default boolean handlePublish(
                String spotId, RoutingId publisher, Supplier<WireRecord> acceptedPublishRecord) {
            return false;
        }

        boolean handleSpot(
                ZLinkInternalMeshNode.PeerAuthorityFence source,
                ZLinkServiceM6BWireCodec.SpotMessage header,
                MetadataFrame metadata,
                Supplier<WireRecord> acceptedJournalRecord,
                int acceptedJournalRecordSizeHint,
                List<Message> parts,
                String contentType,
                Consumer<List<Message>> reply,
                Consumer<Throwable> failure);

        default boolean handleSpot(
                ZLinkInternalMeshNode.PeerAuthorityFence source,
                ZLinkServiceM6BWireCodec.SpotMessage header,
                MetadataFrame metadata,
                Supplier<WireRecord> acceptedJournalRecord,
                int acceptedJournalRecordSizeHint,
                List<Message> parts,
                String contentType,
                Consumer<List<Message>> reply,
                Consumer<Throwable> failure,
                Runnable admitted) {
            if (!handleSpot(
                    source,
                    header,
                    metadata,
                    acceptedJournalRecord,
                    acceptedJournalRecordSizeHint,
                    parts,
                    contentType,
                    reply,
                    failure)) return false;
            if (admitted != null) admitted.run();
            return true;
        }

        boolean handleActor(
                ZLinkInternalMeshNode.PeerAuthorityFence source,
                ZLinkServiceM6BWireCodec.ActorMessage header,
                Supplier<WireRecord> acceptedJournalRecord,
                List<Message> parts,
                String contentType,
                Consumer<List<Message>> reply,
                Consumer<Throwable> failure);

        default boolean handleActor(
                ZLinkInternalMeshNode.PeerAuthorityFence source,
                ZLinkServiceM6BWireCodec.ActorMessage header,
                Supplier<WireRecord> acceptedJournalRecord,
                List<Message> parts,
                String contentType,
                Consumer<List<Message>> reply,
                Consumer<Throwable> failure,
                Runnable admitted) {
            if (!handleActor(
                    source, header, acceptedJournalRecord, parts, contentType, reply, failure))
                return false;
            if (admitted != null) admitted.run();
            return true;
        }
    }

    CompletionStage<ZLinkBackendReceived> requestToNode(
            RoutingId targetNodeRid,
            MetadataFrame metadata,
            List<Message> parts,
            Duration timeout,
            ZLinkServiceOperationRegistry operations,
            UUID operationId,
            CompletableFuture<Void> requestAdmission);

    CompletionStage<ZLinkBackendReceived> requestToChannel(
            String channelName,
            MetadataFrame metadata,
            List<Message> parts,
            Duration timeout,
            ZLinkServiceOperationRegistry operations,
            UUID operationId,
            CompletableFuture<Void> requestAdmission);

    default <R> void requestToNode(
            RoutingId target,
            MetadataFrame metadata,
            List<Message> parts,
            Duration timeout,
            ZLinkServiceOperationRegistry operations,
            UUID id,
            CompletableFuture<Void> admission,
            ZLinkServiceOperationRegistry.Operation<R> receiver) {
        operations.<ZLinkBackendReceived>submitTerminal(
                id,
                timeout,
                terminal -> {
                    var physical =
                            requestToNode(
                                    target, metadata, parts, timeout, operations, id, admission);
                    physical.whenComplete(terminal);
                    return physical;
                },
                ZLinkBackendReceived::close,
                receiver);
    }

    default <R> void requestToChannel(
            String channel,
            MetadataFrame metadata,
            List<Message> parts,
            Duration timeout,
            ZLinkServiceOperationRegistry operations,
            UUID id,
            CompletableFuture<Void> admission,
            ZLinkServiceOperationRegistry.Operation<R> receiver) {
        operations.<ZLinkBackendReceived>submitTerminal(
                id,
                timeout,
                terminal -> {
                    var physical =
                            requestToChannel(
                                    channel, metadata, parts, timeout, operations, id, admission);
                    physical.whenComplete(terminal);
                    return physical;
                },
                ZLinkBackendReceived::close,
                receiver);
    }

    CompletionStage<List<Message>> requestToActor(
            ZLinkServiceM6BWireCodec.ActorRouteFence actor,
            List<Message> parts,
            SendFlags flags,
            Duration timeout,
            CompletableFuture<Void> requestAdmission);

    /** Continues the registered logical request; the decoder consumes the reply messages. */
    default <T> void requestToActor(
            ZLinkServiceM6BWireCodec.ActorRouteFence actor,
            List<Message> parts,
            SendFlags flags,
            Duration timeout,
            CompletableFuture<Void> requestAdmission,
            java.util.function.Function<List<Message>, T> decodeReply,
            java.util.function.Consumer<T> discardReply,
            java.util.function.Function<Throwable, Throwable> mapFailure,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry
                                    .Operation<
                            T>
                    completion) {
        CompletionStage<List<Message>> reply =
                requestToActor(actor, parts, flags, timeout, requestAdmission);
        ZLinkCompletionBridge.forwardCancellation(completion, reply);
        reply.whenComplete(
                (messages, failure) -> {
                    if (failure != null) {
                        operationRegistry()
                                .completeExceptionally(completion.id(), mapFailure.apply(failure));
                        return;
                    }
                    try {
                        T value = decodeReply.apply(messages);
                        if (!operationRegistry().complete(completion.id(), value))
                            discardReply.accept(value);
                    } catch (RuntimeException | Error error) {
                        operationRegistry()
                                .completeExceptionally(completion.id(), mapFailure.apply(error));
                    }
                });
    }
}
