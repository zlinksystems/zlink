package systems.zlink.framework.runtime.binding;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.actors.ZLinkActorCallbackCancellation;
import systems.zlink.framework.actors.ZLinkSessionBindingIdentity;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.channels.ZLinkChannelContentTypeFrame;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorJoinResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotRouteBridge;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSubscription;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendTopicMessage;
import systems.zlink.framework.runtime.internal.backend.ZLinkBoundSessionSequence;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshApplicationReceiver;
import systems.zlink.framework.runtime.internal.backend.ZLinkPreTurnRequestException;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;
import systems.zlink.framework.runtime.internal.calls.ZLinkRelocatedOwnerFailure;
import systems.zlink.framework.runtime.internal.calls.ZLinkRequestStages;
import systems.zlink.framework.runtime.internal.completion.ZLinkTerminalWinner;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkReceiveBatchBudget;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectPeer;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectCreationDeadline;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseReadResult;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkInstanceActivationRequest;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRequestProgress.InstanceReply;
import systems.zlink.framework.runtime.internal.streams.ZLinkStreamErrorPayload;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorReply;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Framework-owned service runtime projected over the raw MeshNode transport. Stateful Spot and
 * Actor identity remains inside the Framework runtime.
 */
final class ZLinkJavaRawSpotNode implements ZLinkInternalSpotNode {
    private static final Logger LOGGER = Logger.getLogger(ZLinkJavaRawSpotNode.class.getName());
    private static final CompletableFuture<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>>
            NOTHING_TO_READ = CompletableFuture.completedFuture(Optional.empty());
    private static final CompletableFuture<Optional<ZLinkJavaRawMeshNode.AcceptedAuthorities>>
            NO_AUTHORITIES_TO_READ = CompletableFuture.completedFuture(Optional.empty());
    private final ZLinkJavaRawMeshNode owner;
    final ZLinkStateLane stateLane;
    private final Map<String, ZLinkJavaRawSpot> spots = new ConcurrentHashMap<>();
    final Map<String, NativeActorStay> actors = new ConcurrentHashMap<>();
    private final Map<SpotAuthorityKey, AuthorityFence> spotAuthorities = new ConcurrentHashMap<>();
    private final Map<ZLinkBackendActorRef, RemoteActorAuthority> actorAuthorities =
            new ConcurrentHashMap<>();
    private final AtomicLong nextGeneration = new AtomicLong(1);
    private final AtomicLong nextRequestSequence = new AtomicLong(1);
    private final AtomicLong nextActorRequestSequence = new AtomicLong(1);
    private final AtomicLong nextStreamBindingGeneration = new AtomicLong();

    private record LocalActorRequest(CompletableFuture<List<Message>> reply, Instant deadline) {}

    private final Map<Long, LocalActorRequest> actorRequests = new ConcurrentHashMap<>();
    final Map<Long, Consumer<List<Message>>> actorRemoteReplies = new ConcurrentHashMap<>();
    // Session owner index of this node's published Session routes, by Actor. Only the Session
    // owner changes it, in this node's lane; push and command 36 delivery read it.
    private final Map<String, StreamBinding> streamBindings = new ConcurrentHashMap<>();
    // Actor owner record: the current binding of each local Actor, local or remote Session. Only
    // the binding owner's turn changes it; Actor-side ingress fences read it.
    private final Map<String, BindingEntry> actorBindings = new ConcurrentHashMap<>();
    // Without an attached Actor runtime this node's own lane is the binding owner.
    private volatile RemoteSessionBindingOwner remoteSessionBindingOwner;
    private volatile Duration duplicateBindCallbackTimeout = Duration.ofMillis(30_000);
    final ZLinkJavaInstanceSpotRegistry instanceSpots;
    private volatile Function<
                    ZLinkInstanceActivationRequest, CompletionStage<ZLinkAuthorityReadResult>>
            instanceActivationValidator = envelope -> CompletableFuture.completedFuture(null);

    final Map<String, InstanceAuthority> instanceAuthorities = new ConcurrentHashMap<>();
    private volatile ZLinkJavaRawSpot entrySpot;
    private volatile ZLinkMeshApplicationReceiver applicationReceiver;
    volatile ZLinkInternalSpotNode.MessageFollowRelayHandler messageFollowRelayHandler;
    volatile ZLinkInternalSpotNode.RelocationStagingIngressHandler relocationStagingIngressHandler;
    private volatile ZLinkInternalSpotNode.SpotAdmissionResolver spotAdmissionResolver;
    private final Map<
                    String, ConcurrentHashMap<ZLinkServiceM6BWireCodec.SpotRouteFence, SpotForward>>
            relocationSpotForwardsBySpotId = new ConcurrentHashMap<>();

    ZLinkJavaRawSpotNode(ZLinkJavaRawMeshNode owner) {
        this(owner, new ZLinkStateLane());
    }

    ZLinkJavaRawSpotNode(ZLinkJavaRawMeshNode owner, ZLinkStateLane stateLane) {
        this.owner = owner;
        this.stateLane = Objects.requireNonNull(stateLane, "stateLane");
        this.remoteSessionBindingOwner =
                (node, actor, transition) ->
                        this.stateLane
                                .runNowOrQueue(
                                        () -> transition.apply(RemoteSessionBindingTransition.NONE))
                                .thenCompose(stage -> stage);
        this.instanceSpots =
                new ZLinkJavaInstanceSpotRegistry(
                        stateLane, owner::executeApplication, owner.name());
    }

    private static long pendingActivationBytes(ZLinkBackendReceived received) {
        long bytes = received.applicationMetadataSize();
        for (var part : received.parts()) bytes += part.size();
        return bytes;
    }

    private <T> T inStateLane(Supplier<T> work) {
        return stateLane.awaitResult(work);
    }

    @Override
    public String name() {
        return owner.name();
    }

    @Override
    public RoutingId routingId() {
        return owner.routingId();
    }

    @Override
    public long localAuthorityLeaseGeneration() {
        return owner.localAuthorityLeaseGeneration();
    }

    @Override
    public long localNodeGeneration() {
        return ownerLifecycleGeneration();
    }

    @Override
    public long actorNodeGeneration(ZLinkBackendActorRef actor) {
        return owner.nodeLifecycleGeneration(actor.nodeRid());
    }

    @Override
    public void setRoutingId(RoutingId routingId) {
        owner.setRoutingId(routingId);
    }

    @Override
    public void setPublisherRoutingId(RoutingId routingId) {}

    @Override
    public void setSubscriberRoutingId(RoutingId routingId) {}

    @Override
    public void setRouterBind(String endpoint) {
        owner.setBind(endpoint);
    }

    @Override
    public void setPubBind(String endpoint) {}

    @Override
    public void connectPeer(String endpoint) {
        owner.connectPeer(endpoint);
    }

    @Override
    public void connectPeer(RoutingId peerRid, String endpoint) {
        owner.connectPeer(endpoint, peerRid);
    }

    @Override
    public void disconnectPeer(String endpoint) {
        owner.connectionIntentIds().stream()
                .filter(
                        intent ->
                                owner.peers().stream()
                                        .anyMatch(
                                                peer ->
                                                        peer.connectionIntentId() == intent
                                                                && peer.endpoint()
                                                                        .equals(endpoint)))
                .findFirst()
                .ifPresent(owner::removePeerConnection);
    }

    @Override
    public void disconnectPeer(RoutingId peerRid) {
        owner.peers().stream()
                .filter(peer -> peer.routingId().equals(peerRid))
                .findFirst()
                .ifPresent(peer -> owner.removePeerConnection(peer.connectionIntentId()));
    }

    @Override
    public void setApplicationReceiver(ZLinkMeshApplicationReceiver receiver) {
        applicationReceiver = Objects.requireNonNull(receiver, "receiver");
        receiver.setLocalNodeReadyHandler(() -> {});
    }

    @Override
    public void setMessageFollowRelayHandler(
            ZLinkInternalSpotNode.MessageFollowRelayHandler handler) {
        messageFollowRelayHandler = Objects.requireNonNull(handler, "handler");
    }

    @Override
    public void setRelocationStagingIngressHandler(
            ZLinkInternalSpotNode.RelocationStagingIngressHandler handler) {
        relocationStagingIngressHandler = Objects.requireNonNull(handler, "handler");
    }

    @Override
    public void setSpotAdmissionResolver(ZLinkInternalSpotNode.SpotAdmissionResolver resolver) {
        spotAdmissionResolver = Objects.requireNonNull(resolver, "resolver");
    }

    @Override
    public void installRelocationSpotForward(
            ZLinkServiceM6BWireCodec.SpotRouteFence source,
            ZLinkServiceM6BWireCodec.SpotRouteFence target,
            Duration retention) {
        if (!source.spotId().equals(target.spotId())
                || source.spotGeneration() != target.spotGeneration()
                || source.targetNodeRid().equals(target.targetNodeRid())
                || source.authorityOwnerGeneration() >= target.authorityOwnerGeneration()) {
            throw new IllegalArgumentException("invalid committed Spot Message Follow fence");
        }
        publishSpotForward(source, target, retention, true);
    }

    @Override
    public void stageRelocationSpotForward(
            ZLinkServiceM6BWireCodec.SpotRouteFence source,
            ZLinkServiceM6BWireCodec.SpotRouteFence target) {
        publishSpotForward(source, target, null, false);
    }

    @Override
    public void clearStagedRelocationSpotForward(ZLinkServiceM6BWireCodec.SpotRouteFence source) {
        clearStagedRelocationSpotForward(source, null);
    }

    @Override
    public void clearStagedRelocationSpotForward(
            ZLinkServiceM6BWireCodec.SpotRouteFence source,
            ZLinkServiceM6BWireCodec.SpotRouteFence target) {
        Objects.requireNonNull(source, "source");
        relocationSpotForwardsBySpotId.computeIfPresent(
                source.spotId(),
                (ignored, bucket) -> {
                    bucket.computeIfPresent(
                            source,
                            (key, previous) ->
                                    previous.committed()
                                                    || (target != null
                                                            && !previous.target().equals(target))
                                            ? previous
                                            : null);
                    return bucket.isEmpty() ? null : bucket;
                });
    }

    private void removeSpotForward(
            ZLinkServiceM6BWireCodec.SpotRouteFence source, SpotForward expected) {
        relocationSpotForwardsBySpotId.computeIfPresent(
                source.spotId(),
                (ignored, bucket) -> {
                    if (expected == null) {
                        bucket.remove(source);
                    } else {
                        bucket.remove(source, expected);
                    }
                    return bucket.isEmpty() ? null : bucket;
                });
    }

    @Override
    public CompletionStage<List<Message>> forwardMessageFollowActor(
            ZLinkServiceM6BWireCodec.ActorMessage stale,
            ZLinkServiceM6BWireCodec.ActorRouteFence target,
            List<Message> parts) {
        return owner.forwardMessageFollowActor(stale, target, parts);
    }

    private void publishSpotForward(
            ZLinkServiceM6BWireCodec.SpotRouteFence source,
            ZLinkServiceM6BWireCodec.SpotRouteFence target,
            Duration retention,
            boolean committed) {
        if (committed) {
            Objects.requireNonNull(retention, "retention");
            if (retention.isNegative()) {
                throw new IllegalArgumentException(
                        "relocation forward retention must not be negative");
            }
            if (retention.isZero()) {
                clearStagedRelocationSpotForward(source, target);
                return;
            }
        }
        long retentionNanos = committed ? retention.toNanos() : 0L;
        long now = System.nanoTime();
        var forward = new SpotForward(target, committed ? now + retentionNanos : 0L, committed);
        var published = new java.util.concurrent.atomic.AtomicReference<SpotForward>();
        relocationSpotForwardsBySpotId.compute(
                source.spotId(),
                (ignored, existingBucket) -> {
                    var bucket =
                            existingBucket != null
                                    ? existingBucket
                                    : new ConcurrentHashMap<
                                            ZLinkServiceM6BWireCodec.SpotRouteFence, SpotForward>();
                    var result =
                            bucket.compute(
                                    source,
                                    (key, previous) -> {
                                        if (previous == null
                                                || previous.expired(now)
                                                || committed && !previous.committed()) {
                                            return forward;
                                        }
                                        if (!previous.target().equals(target)) {
                                            throw new IllegalStateException(
                                                    "relocation forward source already has another"
                                                            + " target");
                                        }
                                        return previous;
                                    });
                    published.set(result);
                    return bucket;
                });
        if (committed && published.get() == forward) {
            ZLinkExecutionSubmission.delayedExecutor(retentionNanos, TimeUnit.NANOSECONDS)
                    .execute(() -> removeSpotForward(source, forward));
        }
    }

    private SpotForwardLookup resolveSpotForward(ZLinkServiceM6BWireCodec.SpotRouteFence source) {
        return resolveSpotForward(source, false);
    }

    ZLinkFrameworkErrorKind spotForwardRejectionForTest(
            ZLinkServiceM6BWireCodec.SpotRouteFence source) {
        return resolveSpotForward(source) instanceof SpotForwardLookup.Rejected rejected
                ? rejected.kind()
                : null;
    }

    void putExpiredSpotForwardForTest(
            ZLinkServiceM6BWireCodec.SpotRouteFence source,
            ZLinkServiceM6BWireCodec.SpotRouteFence target) {
        relocationSpotForwardsBySpotId
                .computeIfAbsent(source.spotId(), ignored -> new ConcurrentHashMap<>())
                .put(source, new SpotForward(target, System.nanoTime() - 1L, true));
    }

    private SpotForwardLookup resolveSpotForward(
            ZLinkServiceM6BWireCodec.SpotRouteFence source, boolean committedOnly) {
        if (source == null || relocationSpotForwardsBySpotId.isEmpty()) {
            return SpotForwardLookup.NONE;
        }
        var bucket = relocationSpotForwardsBySpotId.get(source.spotId());
        if (bucket == null || bucket.isEmpty()) {
            return SpotForwardLookup.NONE;
        }
        var forward = bucket.get(source);
        if (forward != null) {
            if (committedOnly && !forward.committed()) {
                return SpotForwardLookup.NONE;
            }
            return forward.expired(System.nanoTime())
                    ? new SpotForwardLookup.Rejected(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "Message Follow target route has expired")
                    : new SpotForwardLookup.Route(forward.target());
        }
        long now = System.nanoTime();
        for (var entry : bucket.entrySet()) {
            var key = entry.getKey();
            var value = entry.getValue();
            if ((!committedOnly || value.committed())
                    && !value.expired(now)
                    && key.targetNodeRid().equals(source.targetNodeRid())
                    && Long.compareUnsigned(source.spotGeneration(), key.spotGeneration()) < 0) {
                return new SpotForwardLookup.Rejected(
                        ZLinkFrameworkErrorKind.INVALID_OPERATION,
                        "Message Follow ObjectGeneration mismatch");
            }
        }
        return SpotForwardLookup.NONE;
    }

    boolean hasCommittedSpotForward(String spotId, long spotGeneration) {
        var bucket = relocationSpotForwardsBySpotId.get(spotId);
        if (bucket == null || bucket.isEmpty()) {
            return false;
        }
        long now = System.nanoTime();
        for (var entry : bucket.entrySet()) {
            var key = entry.getKey();
            if (key.spotGeneration() == spotGeneration
                    && key.targetNodeRid().equals(routingId())
                    && entry.getValue().committed()
                    && !entry.getValue().expired(now)) {
                return true;
            }
        }
        return false;
    }

    private sealed interface SpotForwardLookup {
        SpotForwardLookup NONE = new None();

        record None() implements SpotForwardLookup {}

        record Route(ZLinkServiceM6BWireCodec.SpotRouteFence target) implements SpotForwardLookup {}

        record Rejected(ZLinkFrameworkErrorKind kind, String message)
                implements SpotForwardLookup {}
    }

    private record SpotForward(
            ZLinkServiceM6BWireCodec.SpotRouteFence target, long expiresAt, boolean committed) {
        boolean expired(long now) {
            return committed && now - expiresAt >= 0;
        }
    }

    @Override
    public Optional<CompletionStage<Integer>> submitLocalNodeSend(
            RoutingId targetNodeRid, MetadataFrame metadata, List<Message> parts) {
        if (!routingId().equals(targetNodeRid)) {
            return Optional.empty();
        }
        ZLinkMeshApplicationReceiver current = applicationReceiver;
        if (current == null) {
            return Optional.of(
                    CompletableFuture.completedFuture(ZLinkOneWayCalls.TARGET_NOT_FOUND));
        }
        return Optional.of(current.submitLocalNodeSend(routingId(), metadata, parts));
    }

    @Override
    public Optional<Integer> classifyNodeSendTarget(RoutingId targetNodeRid) {
        if (owner.isObjectClientNodeDirectTarget(targetNodeRid)) {
            return Optional.of(ZLinkOneWayCalls.TARGET_NOT_FOUND);
        }
        if (routingId().equals(targetNodeRid)) {
            return Optional.empty();
        }
        return owner.classifyNodeSendTarget(targetNodeRid);
    }

    @Override
    public Optional<Integer> classifyChannelTarget(String channelName) {
        return owner.classifyChannelTarget(channelName);
    }

    @Override
    public CompletionStage<Void> sendToNode(RoutingId targetNodeRid, List<Message> parts) {
        return sendToNode(targetNodeRid, MetadataFrame.getDefaultInstance(), parts);
    }

    @Override
    public ZLinkServiceOperationRegistry operationRegistry() {
        return owner.operationRegistry();
    }

    @Override
    public ZLinkStateLane sourceTransportLane() {
        return owner.sourceTransportLane();
    }

    @Override
    public CompletionStage<Void> sendToNode(
            RoutingId targetNodeRid, MetadataFrame metadata, List<Message> parts) {
        return owner.inSourceTurn(() -> owner.sendNode(targetNodeRid, metadata, parts));
    }

    @Override
    public CompletionStage<ZLinkBackendReceived> requestToNode(
            RoutingId targetNodeRid,
            MetadataFrame metadata,
            List<Message> parts,
            Duration timeout,
            ZLinkServiceOperationRegistry operations,
            java.util.UUID operationId,
            CompletableFuture<Void> requestAdmission) {
        return owner.inSourceTurn(
                () ->
                        owner.requestNode(
                                targetNodeRid,
                                metadata,
                                parts,
                                timeout,
                                operations,
                                operationId,
                                requestAdmission));
    }

    @Override
    public CompletionStage<ZLinkBackendReceived> requestToChannel(
            String channelName,
            MetadataFrame metadata,
            List<Message> parts,
            Duration timeout,
            ZLinkServiceOperationRegistry operations,
            java.util.UUID operationId,
            CompletableFuture<Void> requestAdmission) {
        return owner.inSourceTurn(
                () ->
                        owner.requestChannel(
                                channelName,
                                metadata,
                                parts,
                                timeout,
                                operations,
                                operationId,
                                requestAdmission));
    }

    @Override
    public <R> void requestToNode(
            RoutingId target,
            MetadataFrame metadata,
            List<Message> parts,
            Duration timeout,
            ZLinkServiceOperationRegistry operations,
            java.util.UUID id,
            CompletableFuture<Void> admission,
            ZLinkServiceOperationRegistry.Operation<R> receiver) {
        var submitted =
                owner.inSourceTurn(
                        () -> {
                            owner.requireNodeRequestTarget(target);
                            return owner.requestNode(
                                    target,
                                    metadata,
                                    parts,
                                    timeout,
                                    operations,
                                    id,
                                    admission,
                                    receiver);
                        });
        if (submitted != receiver)
            submitted.whenComplete(
                    (ignored, failure) -> {
                        if (failure != null) receiver.rejectSubmission(failure);
                    });
    }

    @Override
    public <R> void requestToChannel(
            String channel,
            MetadataFrame metadata,
            List<Message> parts,
            Duration timeout,
            ZLinkServiceOperationRegistry operations,
            java.util.UUID id,
            CompletableFuture<Void> admission,
            ZLinkServiceOperationRegistry.Operation<R> receiver) {
        var submitted =
                owner.inSourceTurn(
                        () ->
                                owner.requestChannel(
                                        channel,
                                        metadata,
                                        parts,
                                        timeout,
                                        operations,
                                        id,
                                        admission,
                                        receiver));
        if (submitted != receiver)
            submitted.whenComplete(
                    (ignored, failure) -> {
                        if (failure != null) receiver.rejectSubmission(failure);
                    });
    }

    @Override
    public CompletionStage<Void> sendToChannel(String channelName, List<Message> parts) {
        return sendToChannel(channelName, MetadataFrame.getDefaultInstance(), parts);
    }

    @Override
    public CompletionStage<Void> sendToChannel(
            String channelName, MetadataFrame metadata, List<Message> parts) {
        return owner.inSourceTurn(() -> owner.sendChannel(channelName, metadata, parts));
    }

    @Override
    public void publish(String channelName, String topic, List<Message> parts, SendFlags flags) {
        owner.publishLogicalMulticast(
                null, channelName, topic, MetadataFrame.getDefaultInstance(), parts);
    }

    @Override
    public void publish(
            String channelName,
            String topic,
            MetadataFrame metadata,
            List<Message> parts,
            SendFlags flags) {
        owner.publishLogicalMulticast(null, channelName, topic, metadata, parts);
    }

    @Override
    public ZLinkBackendSpotRouteBridge createRouteBridge() {
        throw new UnsupportedOperationException(
                "raw MeshNode routes Spot records without a route bridge");
    }

    @Override
    public ZLinkBackendSpot createSpot() {
        return createSpot(UUID.randomUUID().toString());
    }

    @Override
    public ZLinkBackendSpot createSpot(String spotId) {
        Objects.requireNonNull(spotId, "spotId");
        ZLinkJavaRawSpot existing = spots.get(spotId);
        return existing != null ? existing : createSpot(spotId, nextGeneration.getAndIncrement());
    }

    @Override
    public ZLinkBackendSpot createSpot(String spotId, long lifecycleGeneration) {
        Objects.requireNonNull(spotId, "spotId");
        if (lifecycleGeneration == 0) {
            throw new IllegalArgumentException("Spot lifecycle generation must be non-zero");
        }
        ZLinkJavaRawSpot created = new ZLinkJavaRawSpot(this, spotId, lifecycleGeneration);
        ZLinkJavaRawSpot existing;
        while ((existing = spots.putIfAbsent(spotId, created)) != null) {
            if (existing.lifecycleGeneration() >= lifecycleGeneration) return existing;
            // The Store has already ended the older incarnation. Application code of its creation
            // can still run here (Location runtime §5.1), but the ID is no longer its own.
            existing.close();
        }
        return created;
    }

    @Override
    public ZLinkBackendSpot entrySpot() {
        ZLinkJavaRawSpot current = entrySpot;
        if (current != null) {
            return current;
        }
        return inStateLane(
                () -> {
                    if (entrySpot == null) {
                        entrySpot =
                                (ZLinkJavaRawSpot)
                                        createSpot(
                                                routingId() + "-entry-" + UUID.randomUUID(),
                                                ownerLifecycleGeneration());
                    }
                    return entrySpot;
                });
    }

    @Override
    public ZLinkBackendActorRef createActor(String actorId, Message createRequest) {
        return createActor(actorId, 1, createRequest);
    }

    @Override
    public ZLinkBackendActorRef createActor(
            String actorId, long objectGeneration, Message createRequest) {
        if (actorId == null || actorId.isBlank()) {
            throw new IllegalArgumentException("actorId is required");
        }
        if (objectGeneration <= 0) {
            throw new IllegalArgumentException("Actor object generation must be positive");
        }
        ZLinkBackendActorRef created =
                new ZLinkBackendActorRef(routingId(), actorId, objectGeneration);
        AuthorityFence authority =
                new AuthorityFence(created.generation(), owner.localAuthorityLeaseGeneration());
        NativeActorStay stay = new NativeActorStay(created, entrySpot().spotId(), 1L, authority);
        if (actors.putIfAbsent(actorId, stay) != null) {
            throw new IllegalStateException("actor already exists: " + actorId);
        }
        return created;
    }

    @Override
    public ZLinkBackendActorRef actorLookup(String actorId) {
        NativeActorStay stay = actors.get(actorId);
        return stay == null ? null : stay.actor();
    }

    @Override
    public boolean hasPendingActorRequests() {
        return !actorRequests.isEmpty();
    }

    @Override
    public CompletionStage<Void> awaitPendingActorRequests() {
        // The request caller owns its result. Drain joins only terminal lifetime.
        var pending =
                actorRequests.values().stream()
                        .map(request -> request.reply().handle((reply, failure) -> (Void) null))
                        .toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(pending);
    }

    @Override
    public void rememberActorAuthority(
            ZLinkBackendActorRef actor,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration,
            long targetNodeGeneration) {
        requireActorAuthority(actor, authorityOwnerGeneration, ownerLeaseGeneration);
        if (routingId().equals(actor.nodeRid())) {
            AuthorityFence authority =
                    new AuthorityFence(authorityOwnerGeneration, ownerLeaseGeneration);
            actors.computeIfPresent(
                    actor.actorId(),
                    (id, current) ->
                            current.actor().equals(actor)
                                    ? current.withAuthority(authority)
                                    : current);
            actorBindings.computeIfPresent(
                    actor.actorId(),
                    (id, entry) -> {
                        var binding = entry.binding();
                        return binding.actor().equals(actor)
                                        && binding.authorityOwnerGeneration()
                                                == authorityOwnerGeneration
                                ? new BindingEntry(
                                        binding.withActorLease(ownerLeaseGeneration),
                                        entry.sequence())
                                : entry;
                    });
        } else {
            observeActorAuthority(
                    actor, authorityOwnerGeneration, ownerLeaseGeneration, targetNodeGeneration);
        }
    }

    @Override
    public void observeActorAuthority(
            ZLinkBackendActorRef actor,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration,
            long targetNodeGeneration) {
        requireActorAuthority(actor, authorityOwnerGeneration, ownerLeaseGeneration);
        if (routingId().equals(actor.nodeRid())) {
            return;
        }
        if (!authorityAdvanced(actorAuthorities.get(actor), authorityOwnerGeneration)) {
            return;
        }
        actorAuthorities.compute(
                actor,
                (key, current) ->
                        authorityAdvanced(current, authorityOwnerGeneration)
                                ? new RemoteActorAuthority(
                                        authorityOwnerGeneration,
                                        ownerLeaseGeneration,
                                        targetNodeGeneration)
                                : current);
    }

    private static boolean authorityAdvanced(
            RemoteActorAuthority current, long observedGeneration) {
        return current == null || current.authorityOwnerGeneration() < observedGeneration;
    }

    private static void requireActorAuthority(
            ZLinkBackendActorRef actor, long authorityOwnerGeneration, long ownerLeaseGeneration) {
        if (actor == null || authorityOwnerGeneration <= 0 || ownerLeaseGeneration <= 0) {
            throw new IllegalArgumentException("Actor authority generations must be positive");
        }
    }

    @Override
    public void registerTransferredActor(
            ZLinkBackendActorRef actor, String spotId, long membershipEpoch) {
        registerTransferredActor(actor, spotId, membershipEpoch, null);
    }

    @Override
    public void registerTransferredActor(
            ZLinkBackendActorRef actor,
            String spotId,
            long membershipEpoch,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration) {
        requireActorAuthority(actor, authorityOwnerGeneration, ownerLeaseGeneration);
        registerTransferredActor(
                actor,
                spotId,
                membershipEpoch,
                new AuthorityFence(authorityOwnerGeneration, ownerLeaseGeneration));
    }

    private void registerTransferredActor(
            ZLinkBackendActorRef actor,
            String spotId,
            long membershipEpoch,
            AuthorityFence publishedAuthority) {
        Objects.requireNonNull(actor, "actor");
        if (!routingId().equals(actor.nodeRid())
                || actor.generation() <= 0
                || spotId == null
                || spotId.isBlank()
                || membershipEpoch <= 0) {
            throw new IllegalArgumentException(
                    "transferred Actor route requires the local node, exact "
                            + "generation, SpotId, and positive membership epoch");
        }
        actors.compute(
                actor.actorId(),
                (id, current) -> {
                    if (current != null && !current.actor().equals(actor)) {
                        throw new IllegalStateException(
                                "transferred Actor generation conflicts: " + actor.actorId());
                    }
                    AuthorityFence authority =
                            publishedAuthority != null
                                    ? publishedAuthority
                                    : Objects.requireNonNull(current, "existing native Actor stay")
                                            .authority();
                    return new NativeActorStay(actor, spotId, membershipEpoch, authority);
                });
    }

    @Override
    public CompletionStage<ZLinkBackendActorJoinResult> joinActor(
            ZLinkBackendActorRef actor,
            RoutingId targetNodeRid,
            String targetSpotId,
            List<Message> parts,
            Duration timeout) {
        return joinActor(actor, targetNodeRid, targetSpotId, 0, parts, timeout);
    }

    @Override
    public CompletionStage<ZLinkBackendActorJoinResult> joinActor(
            ZLinkBackendActorRef actor,
            RoutingId targetNodeRid,
            String targetSpotId,
            long targetSpotGeneration,
            List<Message> parts,
            Duration timeout) {
        return CompletableFuture.completedFuture(
                new ZLinkBackendActorJoinResult(
                        ZLinkBackendRequestResult.NOT_FOUND,
                        1,
                        actor,
                        targetSpotId,
                        actorMembershipEpoch(actor),
                        0,
                        List.of()));
    }

    @Override
    public CompletionStage<Void> destroyActor(ZLinkBackendActorRef actor, Duration timeout) {
        return destroyActor(actor, actorAuthorityOwnerGeneration(actor), timeout);
    }

    @Override
    public CompletionStage<Void> destroyActor(
            ZLinkBackendActorRef actor, long authorityOwnerGeneration, Duration timeout) {
        if (!removeActorStay(actor, authorityOwnerGeneration)) {
            return CompletableFuture.completedFuture(null);
        }
        var relay = messageFollowRelayHandler;
        if (relay == null || !relay.hasSource(actor.actorId())) {
            objectEnded(true, actor.actorId(), actor.generation());
        }
        owner.retireOrderedActorRelays(actor.actorId());
        return retireStreamRoute(actor, null, authorityOwnerGeneration)
                .thenCombine(
                        retireActorBinding(actor, null, authorityOwnerGeneration), (a, b) -> null);
    }

    private boolean removeActorStay(ZLinkBackendActorRef actor, long authorityOwnerGeneration) {
        NativeActorStay departed = nativeActor(actor);
        return departed != null
                && departed.authority().authorityOwnerGeneration() == authorityOwnerGeneration
                && actors.remove(actor.actorId(), departed);
    }

    @Override
    public boolean sendActorBoundSession(
            ZLinkBackendActorRef actor, List<Message> parts, SendFlags flags) {
        StreamBinding binding = streamBindings.get(actor.actorId());
        if (binding == null || !binding.actor().equals(actor)) {
            return false;
        }
        boolean accepted =
                binding.stream()
                        .sendBoundSessionPush(
                                binding.sessionRid(), binding.actorSlot(), parts, flags);
        return accepted;
    }

    ActorSessionBinding remoteReplyBinding(ZLinkServiceM6BWireCodec.ActorMessage request) {
        var tail = request.boundSession();
        if (tail == null || !request.request()) return null;
        var actor = request.target().actor();
        BindingEntry current = actorBindings.get(actor.actorId());
        if (current == null || !current.binding().remote()) return null;
        var binding = current.binding();
        return binding.identifies(actor, tail.sourceSessionRid(), tail.sourceBindingGeneration())
                ? binding
                : null;
    }

    @Override
    public CompletionStage<Void> submitTransferredBoundSessionReply(
            ZLinkBackendActorRef actor,
            long operationHigh,
            long operationLow,
            ZLinkServiceM6BWireCodec.BoundSessionTail tail,
            List<Message> parts) {
        BindingEntry current = actorBindings.get(actor.actorId());
        if (current == null
                || !current.binding().remote()
                || !current.binding()
                        .identifies(
                                actor, tail.sourceSessionRid(), tail.sourceBindingGeneration())) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "transferred bound Session reply route is unavailable"));
        }
        var binding = current.binding();
        var request =
                new ZLinkServiceM6BWireCodec.ActorMessage(
                        true,
                        null,
                        operationHigh,
                        operationLow,
                        0,
                        new ZLinkServiceM6BWireCodec.ActorIdentity(
                                actor.actorId(), actor.generation()),
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                actor,
                                binding.targetNodeGeneration(),
                                binding.authorityOwnerGeneration(),
                                binding.actorOwnerLeaseGeneration()),
                        tail);
        var submitted = new CompletableFuture<Void>();
        owner.submitBoundTerminal(
                binding,
                request,
                parts,
                null,
                () -> submitted.complete(null),
                submitted::completeExceptionally);
        return submitted;
    }

    @Override
    public boolean hasRemoteActorBoundSessionRoute(ZLinkBackendActorRef actor) {
        BindingEntry current = actorBindings.get(actor.actorId());
        return current != null
                && current.binding().remote()
                && current.binding().actor().equals(actor);
    }

    @Override
    public boolean hasLocalActorBoundSessionRoute(ZLinkBackendActorRef actor) {
        StreamBinding binding = streamBindings.get(actor.actorId());
        return binding != null && binding.actor().equals(actor);
    }

    @Override
    public boolean sendLocalActorBoundSession(
            ZLinkBackendActorRef actor, List<Message> parts, SendFlags flags) {
        return sendActorBoundSession(actor, parts, flags);
    }

    @Override
    public CompletionStage<Void> sendLocalActorBoundSessionAsync(
            ZLinkBackendActorRef actor, List<Message> parts) {
        return sendLocalActorBoundSessionAsync(actor, parts, -1);
    }

    @Override
    public CompletionStage<Void> sendLocalActorBoundSessionAsync(
            ZLinkBackendActorRef actor, List<Message> parts, int channel) {
        StreamBinding binding = streamBindings.get(actor.actorId());
        if (binding == null || !binding.actor().equals(actor)) {
            return CompletableFuture.failedFuture(
                    new ZlinkSubmitException(SubmitResult.NOT_CONNECTED));
        }
        return binding.stream()
                .sendBoundSessionPushAsync(
                        binding.sessionRid(),
                        binding.actorSlot(),
                        parts,
                        channel,
                        binding.udpGeneration());
    }

    @Override
    public CompletionStage<Void> sendRemoteActorBoundSession(
            ZLinkBackendActorRef actor, List<Message> parts, int channel) {
        BindingEntry current = actorBindings.get(actor.actorId());
        if (current == null
                || !current.binding().remote()
                || !current.binding().actor().equals(actor)) {
            return CompletableFuture.failedFuture(new ZlinkSubmitException(SubmitResult.NOT_FOUND));
        }
        return owner.sendBoundSession(current.binding(), parts, channel);
    }

    @Override
    public void releaseTransferredBoundRequest(long requestId) {
        Consumer<List<Message>> terminal = actorRemoteReplies.remove(requestId);
        if (terminal != null) terminal.accept(List.of());
    }

    @Override
    public void replyActorNoBind(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            long requestId,
            int flags,
            List<Message> parts) {
        var request = actorRequests.remove(requestId);
        var pending = request == null ? null : request.reply();
        if (pending != null) {
            pending.complete(ZLinkJavaRawSpot.copy(parts));
            return;
        }
        Consumer<List<Message>> remote = actorRemoteReplies.remove(requestId);
        if (remote != null) {
            remote.accept(parts);
            return;
        }
    }

    @Override
    public boolean sendToActor(
            ZLinkServiceM6BWireCodec.ActorRouteFence target, List<Message> parts, SendFlags flags) {
        if (!routingId().equals(target.actor().nodeRid())) {
            return false;
        }
        return !sendToActorAsync(target, parts).toCompletableFuture().isCompletedExceptionally();
    }

    @Override
    public CompletionStage<Void> sendToActorAsync(
            ZLinkServiceM6BWireCodec.ActorRouteFence target, List<Message> parts) {
        if (!routingId().equals(target.actor().nodeRid())) {
            return owner.sendActor(target, parts);
        }
        CompletableFuture<Void> admission = new CompletableFuture<>();
        return actorAdmission(
                dispatchLocalOrdinaryActor(target, parts, 0, admission, null), admission);
    }

    @Override
    public CompletionStage<List<Message>> requestToActor(
            ZLinkServiceM6BWireCodec.ActorRouteFence target,
            List<Message> parts,
            SendFlags flags,
            Duration timeout,
            CompletableFuture<Void> requestAdmission) {
        if (!routingId().equals(target.actor().nodeRid())) {
            return owner.requestActor(target, parts, timeout, requestAdmission);
        }
        var retained = ZLinkJavaRawSpot.copy(parts);
        var completion =
                ZLinkServiceOperationRegistry.<List<Message>>prepareRequestOperation(
                        systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds
                                .next());
        return requestLocalActor(
                        (requestId, admission) ->
                                dispatchLocalOrdinaryActor(
                                        target, retained, requestId, admission, completion.id()),
                        target.targetNodeGeneration(),
                        timeout,
                        requestAdmission,
                        completion)
                .whenComplete((reply, failure) -> Message.closeAll(retained));
    }

    @Override
    public <T> void requestToActor(
            ZLinkServiceM6BWireCodec.ActorRouteFence target,
            List<Message> parts,
            SendFlags flags,
            Duration timeout,
            CompletableFuture<Void> requestAdmission,
            Function<List<Message>, T> decodeReply,
            Consumer<T> discardReply,
            Function<Throwable, Throwable> mapFailure,
            ZLinkServiceOperationRegistry.Operation<T> completion) {
        if (!routingId().equals(target.actor().nodeRid())) {
            owner.requestActor(
                    target,
                    parts,
                    timeout,
                    requestAdmission,
                    decodeReply,
                    discardReply,
                    mapFailure,
                    completion);
            return;
        }
        owner.observeLocalActorRoute(completion, target.targetNodeGeneration());
        var retained = ZLinkJavaRawSpot.copy(parts);
        requestRegisteredLocalActor(
                        (requestId, admission) ->
                                dispatchLocalOrdinaryActor(
                                        target, retained, requestId, admission, completion.id()),
                        requestAdmission,
                        decodeReply,
                        discardReply,
                        mapFailure,
                        completion)
                .whenComplete((accepted, failure) -> Message.closeAll(retained));
    }

    CompletionStage<List<Message>> requestExactActor(
            ZLinkBackendActorRef actor,
            List<Message> parts,
            SendFlags flags,
            Duration timeout,
            CompletableFuture<Void> requestAdmission) {
        if (!routingId().equals(actor.nodeRid())) {
            return owner.requestExactActor(actor, parts, timeout, requestAdmission);
        }
        if (!actors.containsKey(actor.actorId()) && messageFollowSourceFence(actor) == null) {
            return CompletableFuture.failedFuture(
                    ZLinkFrameworkErrorOrigin.framework(
                            ZLinkFrameworkErrorKind.NOT_FOUND, "Actor is not local"));
        }
        var retained = ZLinkJavaRawSpot.copy(parts);
        var completion =
                ZLinkServiceOperationRegistry.<List<Message>>prepareRequestOperation(
                        systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds
                                .next());
        return requestLocalActor(
                        (requestId, admission) ->
                                dispatchLocalActor(
                                        actor,
                                        retained,
                                        requestId,
                                        1,
                                        routingId(),
                                        null,
                                        0,
                                        0,
                                        admission,
                                        completion.id()),
                        owner.lifecycleGeneration(),
                        timeout,
                        requestAdmission,
                        completion)
                .whenComplete((reply, failure) -> Message.closeAll(retained));
    }

    private CompletionStage<List<Message>> requestLocalActor(
            BiFunction<Long, CompletableFuture<Void>, CompletionStage<Void>> dispatch,
            long targetNodeGeneration,
            Duration timeout,
            CompletableFuture<Void> requestAdmission,
            ZLinkServiceOperationRegistry.Operation<List<Message>> completion) {
        owner.observeLocalActorRoute(completion, targetNodeGeneration);
        operationRegistry()
                .<List<Message>>submitTerminal(
                        completion.id(),
                        timeout,
                        terminal -> {
                            requestRegisteredLocalActor(
                                    dispatch,
                                    requestAdmission,
                                    Function.identity(),
                                    Message::closeAll,
                                    Function.identity(),
                                    completion);
                            return completion;
                        },
                        Message::closeAll,
                        completion);
        return completion;
    }

    private <T> CompletionStage<Boolean> requestRegisteredLocalActor(
            BiFunction<Long, CompletableFuture<Void>, CompletionStage<Void>> dispatch,
            CompletableFuture<Void> requestAdmission,
            Function<List<Message>, T> decodeReply,
            Consumer<T> discardReply,
            Function<Throwable, Throwable> mapFailure,
            ZLinkServiceOperationRegistry.Operation<T> completion) {
        var operationOwner = completion.registeredOwner();
        if (operationOwner == null) return CompletableFuture.completedFuture(false);
        var decoder = completion.requestProgress().replyDecoder(decodeReply);
        return operationOwner.<T>submitRegistered(
                completion.id(),
                terminal -> {
                    long requestId = nextActorRequestSequence.getAndIncrement();
                    owner.registerActorRelocationReply(
                            operationOwner, completion, requestId, decoder, mapFailure);
                    var physical =
                            dispatchLocalActorRequest(
                                    dispatch, requestAdmission, completion, requestId);
                    physical.whenComplete(
                            (messages, failure) -> {
                                if (failure != null)
                                    terminal.accept(null, mapFailure.apply(failure));
                                else {
                                    try {
                                        terminal.accept(decoder.apply(messages), null);
                                    } catch (RuntimeException | Error error) {
                                        terminal.accept(null, mapFailure.apply(error));
                                    }
                                }
                            });
                    return physical;
                },
                discardReply);
    }

    private CompletionStage<List<Message>> dispatchLocalActorRequest(
            BiFunction<Long, CompletableFuture<Void>, CompletionStage<Void>> dispatch,
            CompletableFuture<Void> requestAdmission,
            ZLinkServiceOperationRegistry.Operation<?> logical,
            long requestId) {
        CompletableFuture<List<Message>> completion = new CompletableFuture<>();
        var registry = logical.registeredOwner();
        if (registry == null) return CompletableFuture.failedFuture(new CancellationException());
        var remaining = registry.remainingTimeout(logical.id());
        var pending = new LocalActorRequest(completion, Instant.now().plus(remaining));
        actorRequests.put(requestId, pending);
        CompletionStage<Void> dispatched;
        try {
            dispatched =
                    actorDispatchResult(
                            dispatch.apply(
                                    requestId,
                                    logical.requestProgress().localAdmission(requestAdmission)));
        } catch (RuntimeException | Error failure) {
            actorRequests.remove(requestId, pending);
            throw failure;
        }
        systems.zlink.framework.runtime.internal.ZLinkCompletionBridge.forwardCancellation(
                logical, dispatched);
        logical.whenComplete(
                (ignored, failure) -> {
                    if (actorRequests.remove(requestId, pending)) completion.cancel(false);
                });
        dispatched.whenComplete(
                (ignored, error) -> {
                    if (error != null && actorRequests.remove(requestId, pending)) {
                        completion.completeExceptionally(unwrapActorDispatchFailure(error));
                    }
                });
        completion.whenComplete((reply, failure) -> dispatched.toCompletableFuture().cancel(false));
        return completion;
    }

    @Override
    public boolean forwardActorBoundSession(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            List<Message> parts,
            SendFlags flags) {
        return dispatchLocalActor(actor, parts, 0, 0, sourceNodeRid, sourceSessionRid, 0, 0, null)
                != null;
    }

    @Override
    public WireRecord encodeLocalSessionActorAccepted(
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
        return owner.encodeLocalActorAccepted(
                actor,
                sourceNodeRid,
                sourceSessionRid,
                sourceBindingGeneration,
                sourceSessionSequence,
                requestSequence,
                packetName,
                contentType,
                metadata,
                payload);
    }

    boolean forwardBoundStreamSession(
            ZLinkBackendActorRef actor,
            RoutingId sourceSessionRid,
            long sourceBindingGeneration,
            long sourceSessionSequence,
            ZLinkJavaStreamSocket stream,
            List<Message> parts) {
        return forwardBoundStreamSession(
                actor,
                sourceSessionRid,
                sourceBindingGeneration,
                sourceSessionSequence,
                stream,
                null,
                parts);
    }

    boolean forwardBoundStreamSession(
            ZLinkBackendActorRef actor,
            RoutingId sourceSessionRid,
            long sourceBindingGeneration,
            long sourceSessionSequence,
            ZLinkJavaStreamSocket stream,
            ZLinkStreamHeader streamHeader,
            List<Message> parts) {
        StreamBinding admitted = streamBindings.get(actor.actorId());
        if (admitIngress(
                        admitted,
                        actor,
                        sourceSessionRid,
                        sourceBindingGeneration,
                        sourceSessionSequence,
                        stream)
                != IngressAdmission.ADMITTED) {
            return false;
        }
        if (!routingId().equals(actor.nodeRid())) {
            if (streamHeader != null && streamHeader.requestSequence().isPresent()) {
                owner.requestBoundActorAsync(
                                actor,
                                sourceSessionRid,
                                sourceBindingGeneration,
                                sourceSessionSequence,
                                streamHeader.requestSequence().orElseThrow(),
                                parts,
                                Duration.ofSeconds(30))
                        .whenComplete(
                                (reply, failure) -> {
                                    // The accepted request owns its physical Session across rebind.
                                    if (failure == null) {
                                        replyBoundStreamSession(
                                                stream,
                                                sourceSessionRid,
                                                admitted.actorSlot(),
                                                streamHeader,
                                                reply);
                                    } else {
                                        replyBoundStreamError(
                                                stream,
                                                sourceSessionRid,
                                                admitted.actorSlot(),
                                                streamHeader,
                                                failure);
                                    }
                                });
                return true;
            }
            owner.sendBoundActor(
                            actor,
                            sourceSessionRid,
                            sourceBindingGeneration,
                            sourceSessionSequence,
                            parts)
                    .exceptionally(
                            failure -> {
                                return null;
                            });
            return true;
        }
        if (streamHeader != null && streamHeader.requestSequence().isPresent()) {
            requestExactActor(actor, parts, SendFlags.DONT_WAIT, Duration.ofSeconds(30), null)
                    .whenComplete(
                            (reply, failure) -> {
                                if (failure == null) {
                                    replyBoundStreamSession(
                                            stream,
                                            sourceSessionRid,
                                            admitted.actorSlot(),
                                            streamHeader,
                                            reply);
                                } else {
                                    replyBoundStreamError(
                                            stream,
                                            sourceSessionRid,
                                            admitted.actorSlot(),
                                            streamHeader,
                                            failure);
                                }
                            });
            return true;
        }
        return dispatchLocalActor(
                        actor,
                        parts,
                        0,
                        0,
                        routingId(),
                        sourceSessionRid,
                        sourceBindingGeneration,
                        sourceSessionSequence,
                        null)
                != null;
    }

    CompletionStage<Void> forwardBoundStreamSessionAsync(
            ZLinkBackendActorRef actor,
            RoutingId sourceSessionRid,
            long sourceBindingGeneration,
            long sourceSessionSequence,
            ZLinkJavaStreamSocket stream,
            ZLinkStreamHeader streamHeader,
            List<Message> parts) {
        if (streamHeader != null && streamHeader.requestSequence().isPresent()) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException(
                            "async bound-Session relay accepts one-way frames only"));
        }
        switch (admitIngress(
                streamBindings.get(actor.actorId()),
                actor,
                sourceSessionRid,
                sourceBindingGeneration,
                sourceSessionSequence,
                stream)) {
            case NOT_CURRENT -> {
                return CompletableFuture.failedFuture(
                        new ZlinkSubmitException(SubmitResult.NOT_FOUND));
            }
            case STALE_SEQUENCE -> {
                var failure =
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                                "STREAM bound-session sequence is stale");
                owner.reportStaleBoundSessionRelay(
                        actor.actorId(),
                        routingId(),
                        sourceSessionRid,
                        streamHeader == null ? null : streamHeader.name(),
                        streamHeader == null ? null : streamHeader.correlationId().orElse(null),
                        false,
                        failure);
                return CompletableFuture.failedFuture(
                        new ZlinkSubmitException(SubmitResult.NOT_ADMITTED));
            }
            case ADMITTED -> {}
        }
        if (!routingId().equals(actor.nodeRid())) {
            return owner.sendBoundActor(
                    actor, sourceSessionRid, sourceBindingGeneration, sourceSessionSequence, parts);
        }
        CompletableFuture<Void> admission = new CompletableFuture<>();
        CompletionStage<Void> dispatched =
                dispatchLocalActor(
                        actor,
                        parts,
                        0,
                        0,
                        routingId(),
                        sourceSessionRid,
                        sourceBindingGeneration,
                        sourceSessionSequence,
                        admission);
        return actorAdmission(dispatched, admission);
    }

    private static CompletionStage<Void> actorDispatchResult(CompletionStage<Void> dispatched) {
        return dispatched == null
                ? CompletableFuture.failedFuture(new ZlinkSubmitException(SubmitResult.NOT_FOUND))
                : dispatched;
    }

    private static CompletionStage<Void> actorAdmission(
            CompletionStage<Void> dispatched, CompletableFuture<Void> admission) {
        dispatched = actorDispatchResult(dispatched);
        // The owning Actor queue completes the admission when it accepts the message. A
        // dispatch that ends before any acceptance (no Actor, no matching handler) was not
        // admitted: it fails with its own failure, or NotFound when it ended without one
        // (spec 00-foundation/07-framework-error-model §5).
        dispatched.whenComplete(
                (ignored, failure) -> {
                    if (failure != null) {
                        admission.completeExceptionally(failure);
                    } else if (!admission.isDone()) {
                        admission.completeExceptionally(
                                ZLinkFrameworkErrorOrigin.framework(
                                        ZLinkFrameworkErrorKind.NOT_FOUND,
                                        "No local Actor handler accepted the message"));
                    }
                });
        systems.zlink.framework.runtime.internal.ZLinkCompletionBridge.forwardCancellation(
                admission, dispatched);
        return admission;
    }

    CompletionStage<List<Message>> requestBoundStreamSession(
            ZLinkBackendActorRef actor,
            RoutingId sourceSessionRid,
            long sourceBindingGeneration,
            long sourceSessionSequence,
            ZLinkJavaStreamSocket stream,
            ZLinkStreamHeader streamHeader,
            List<Message> parts,
            Duration timeout) {
        if (streamHeader == null || streamHeader.requestSequence().isEmpty()) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException(
                            "bound Actor request requires a request sequence"));
        }
        switch (admitIngress(
                streamBindings.get(actor.actorId()),
                actor,
                sourceSessionRid,
                sourceBindingGeneration,
                sourceSessionSequence,
                stream)) {
            case NOT_CURRENT -> {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("STREAM session binding is no longer current"));
            }
            case STALE_SEQUENCE -> {
                var failure =
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                                "STREAM bound-session sequence is stale");
                owner.reportStaleBoundSessionRelay(
                        actor.actorId(),
                        routingId(),
                        sourceSessionRid,
                        streamHeader.name(),
                        streamHeader.correlationId().orElse(null),
                        true,
                        failure);
                return CompletableFuture.failedFuture(failure);
            }
            case ADMITTED -> {}
        }
        if (!routingId().equals(actor.nodeRid())) {
            return owner.requestBoundActorAsync(
                    actor,
                    sourceSessionRid,
                    sourceBindingGeneration,
                    sourceSessionSequence,
                    streamHeader.requestSequence().orElseThrow(),
                    parts,
                    timeout);
        }
        return requestExactActor(actor, parts, SendFlags.DONT_WAIT, timeout, null);
    }

    void replyBoundStreamSession(
            ZLinkJavaStreamSocket stream,
            RoutingId sessionRid,
            int actorSlot,
            ZLinkStreamHeader requestHeader,
            List<Message> reply) {
        try {
            if (reply == null || reply.size() != 1) {
                replyBoundStreamError(
                        stream,
                        sessionRid,
                        actorSlot,
                        requestHeader,
                        new IllegalArgumentException(
                                "bound Session reply requires one encoded STREAM frame"));
                return;
            }
            stream.sendBoundSessionPushAsync(sessionRid, actorSlot, reply)
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure != null) {
                                    replyBoundStreamError(
                                            stream, sessionRid, actorSlot, requestHeader, failure);
                                }
                            });
        } catch (RuntimeException failure) {
            replyBoundStreamError(stream, sessionRid, actorSlot, requestHeader, failure);
        } finally {
            if (reply != null) {
                reply.forEach(Message::close);
            }
        }
    }

    void replyBoundStreamError(
            ZLinkJavaStreamSocket stream,
            RoutingId sessionRid,
            int actorSlot,
            ZLinkStreamHeader requestHeader,
            Throwable failure) {
        if (requestHeader == null || requestHeader.requestSequence().isEmpty()) {
            return;
        }
        try {
            byte[] errorFrame =
                    ZLinkStreamFrameCodec.encode(
                            ZLinkStreamHeaderCodec.encode(
                                    ZLinkStreamHeader.createErrorResponse(
                                                    requestHeader, requestHeader.packetName())
                                            .withActorSlot(
                                                    requestHeader.actorSlot().orElse(actorSlot))),
                            ZLinkStreamErrorPayload.encode(failure));
            try (Message error = Message.from(errorFrame)) {
                stream.sendBoundSessionPushAsync(sessionRid, List.of(error));
            }
        } catch (RuntimeException encodingFailure) {
        }
    }

    @Override
    public CompletionStage<Void> installRelocatingActorBoundSession(
            ZLinkServiceM6BWireCodec.ActorRouteFence actorRoute,
            ZLinkServiceM6BWireCodec.SessionOwnerFence session,
            ZLinkBoundSessionSequence sequence) {
        Objects.requireNonNull(actorRoute, "actorRoute");
        Objects.requireNonNull(session, "session");
        Objects.requireNonNull(sequence, "sequence");
        ZLinkBackendActorRef actor = actorRoute.actor();
        if (!routingId().equals(actor.nodeRid())) {
            throw new IllegalStateException(
                    "relocating bound Session does not target this SpotNode");
        }
        ActorSessionBinding candidate =
                new ActorSessionBinding(
                        session.nodeRid(),
                        session.nodeGeneration(),
                        session.ownerId(),
                        session.ownerLeaseGeneration(),
                        session.sessionRid(),
                        actor,
                        actorRoute.targetNodeGeneration(),
                        session.bindingGeneration(),
                        actorRoute.authorityOwnerGeneration(),
                        actorRoute.ownerLeaseGeneration(),
                        true);
        CompletionStage<Boolean> installation =
                remoteSessionBindingOwner.restoreRelocated(
                        this,
                        actor,
                        applied -> {
                            BindingEntry current = actorBindings.get(actor.actorId());
                            if (current != null && candidate.equals(current.binding())) {
                                return CompletableFuture.completedFuture(true);
                            }
                            if (current != null) {
                                throw new IllegalStateException(
                                        "relocating bound Session conflicts with an installed"
                                                + " route");
                            }
                            applied.bind(candidate.route());
                            installActorBinding(candidate, sequence);
                            return CompletableFuture.completedFuture(true);
                        });
        return installation.thenApply(ignored -> null);
    }

    @Override
    public Optional<ZLinkInternalSpotNode.BoundSessionRoute> boundSessionRoute(
            ZLinkBackendActorRef actor) {
        // The same-node and the remote Session binding share this one record (Session-Actor
        // binding §4).
        BindingEntry current = actorBindings.get(actor.actorId());
        if (current == null || !current.binding().actor().equals(actor)) {
            return Optional.empty();
        }
        return Optional.of(current.binding().route());
    }

    @Override
    public CompletionStage<Void> closeActorBoundSessionAsync(
            ZLinkBackendActorRef actor,
            Duration timeout,
            Supplier<CompletionStage<Void>> whenUnbound) {
        BindingEntry entry = actorBindings.get(actor.actorId());
        if (entry == null || !entry.binding().actor().equals(actor)) return whenUnbound.get();
        var binding = entry.binding();
        return owner.requestBoundSessionClose(
                new ZLinkServiceM6BWireCodec.BoundSessionClose(
                        nextActorRequestSequence.getAndIncrement(),
                        actor.actorId(),
                        actor.generation(),
                        sessionOwnerFence(binding)),
                timeout);
    }

    @Override
    public CompletionStage<Void> sendActorBoundSessionUnboundAsync(ZLinkBackendActorRef actor) {
        BindingEntry entry = actorBindings.get(actor.actorId());
        if (entry == null || !entry.binding().actor().equals(actor)) {
            return CompletableFuture.completedFuture(null);
        }
        actorBindings.remove(actor.actorId(), entry);
        var binding = entry.binding();
        return owner.sendBoundSessionUnbound(
                new ZLinkServiceM6BWireCodec.BoundSessionUnbound(
                        actor.actorId(), actor.generation(), sessionOwnerFence(binding)));
    }

    @Override
    public void closeActorBoundSession(ZLinkBackendActorRef actor, Duration timeout) {
        closeActorBoundSession(actor, null, actorAuthorityOwnerGeneration(actor), timeout);
    }

    @Override
    public void closeActorBoundSession(
            ZLinkBackendActorRef actor,
            RoutingId sessionRid,
            long authorityOwnerGeneration,
            Duration timeout) {
        if (!isCurrentActor(actor)) {
            throw new IllegalStateException("actor is not local");
        }
        // The interface completes nothing, so a failed retirement is reported where this node
        // reports its other unobserved failures.
        retireStreamRoute(actor, sessionRid, authorityOwnerGeneration)
                .thenCombine(
                        retireActorBinding(actor, sessionRid, authorityOwnerGeneration),
                        (route, record) -> null)
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null) {
                                ZLinkTelemetryOwner.log(
                                        owner.telemetryHost,
                                        LOGGER,
                                        Level.WARNING,
                                        () -> "bound Session close failed: " + actor.actorId(),
                                        failure);
                            }
                        });
    }

    @Override
    public CompletionStage<Void> retireDepartedActor(
            ZLinkBackendActorRef actor, RoutingId sessionRid, long authorityOwnerGeneration) {
        removeActorStay(actor, authorityOwnerGeneration);
        return ZLinkInternalSpotNode.super.retireDepartedActor(
                actor, sessionRid, authorityOwnerGeneration);
    }

    @Override
    public CompletionStage<Void> retireDepartedActorBinding(
            ZLinkBackendActorRef actor, RoutingId sessionRid, long authorityOwnerGeneration) {
        Objects.requireNonNull(sessionRid, "sessionRid");
        return retireActorBinding(actor, sessionRid, authorityOwnerGeneration)
                .thenApply(ignored -> null);
    }

    /**
     * Removes the binding record of one Actor stay in the binding owner's turn. The stay is the
     * ActorRef with its authority owner generation, so a late cleanup of an earlier stay never
     * removes the record of the Actor's current stay; a non-null Session must match too.
     */
    private CompletionStage<Boolean> retireActorBinding(
            ZLinkBackendActorRef actor, RoutingId sessionRid, long authorityOwnerGeneration) {
        return remoteSessionBindingOwner.apply(
                this,
                actor,
                applied -> {
                    BindingEntry current = actorBindings.get(actor.actorId());
                    return CompletableFuture.completedFuture(
                            current != null
                                    && current.binding().actor().equals(actor)
                                    && current.binding().authorityOwnerGeneration()
                                            == authorityOwnerGeneration
                                    && (sessionRid == null
                                            || current.binding().sessionRid().equals(sessionRid))
                                    && removeActorBinding(actor.actorId(), current));
                });
    }

    /** Removes the Session owner's published route for the Actor in this node's lane. */
    private CompletionStage<Void> retireStreamRoute(
            ZLinkBackendActorRef actor, RoutingId sessionRid, long authorityOwnerGeneration) {
        StreamBinding departing = streamBindings.get(actor.actorId());
        if (departing == null
                || !departing.actor().equals(actor)
                || departing.authorityOwnerGeneration() != authorityOwnerGeneration
                || (sessionRid != null && !departing.sessionRid().equals(sessionRid))) {
            return CompletableFuture.completedFuture(null);
        }
        return inSessionOwnerTurn(() -> streamBindings.remove(actor.actorId(), departing));
    }

    /** Runs a Session owner change in this node's lane without waiting for a busy turn. */
    private CompletionStage<Void> inSessionOwnerTurn(Runnable change) {
        if (stateLane.isOnLane()) {
            change.run();
            return CompletableFuture.completedFuture(null);
        }
        return stateLane.runAsync(change);
    }

    CompletionStage<Void> refreshSessionFences(
            List<ZLinkAutoConnectPeer> descriptors, ZLinkLocationRepository repository) {
        var updates = new ArrayList<CompletableFuture<Void>>();
        var start = CompletableFuture.<Void>completedFuture(null);
        for (var route : List.copyOf(streamBindings.values())) {
            if (!routingId().equals(route.actor().nodeRid()))
                updates.add(
                        start.thenCompose(
                                ignored -> refreshActorLease(route, descriptors, repository)));
        }
        for (var entry : List.copyOf(actorBindings.values()))
            updates.add(
                    start.thenCompose(
                            ignored -> refreshSessionLease(entry, descriptors, repository)));
        return CompletableFuture.allOf(updates.toArray(CompletableFuture[]::new));
    }

    private CompletionStage<Void> refreshActorLease(
            StreamBinding route,
            List<ZLinkAutoConnectPeer> descriptors,
            ZLinkLocationRepository repository) {
        var descriptor =
                descriptors.stream()
                        .filter(row -> row.nodeRid().equals(route.actor().nodeRid()))
                        .findFirst()
                        .orElse(null);
        var current = actorAuthorities.get(route.actor());
        if (descriptor == null || descriptor.generation() != route.targetNodeGeneration()) {
            return inSessionOwnerTurn(() -> streamBindings.remove(route.actor().actorId(), route));
        }
        if (current == null) return CompletableFuture.completedFuture(null);
        if (current.ownerLeaseGeneration() == descriptor.ownerLeaseGeneration()) {
            return owner.refreshSessionActorFence(
                            route.stream(),
                            route.sessionRid(),
                            route.actor(),
                            route.bindingGeneration(),
                            descriptor.ownerLeaseGeneration(),
                            () -> false)
                    .thenCompose(
                            observed ->
                                    observed.isEmpty()
                                                    || observed.getAsLong()
                                                            == descriptor.ownerLeaseGeneration()
                                            ? CompletableFuture.completedFuture(null)
                                            : verifyActorLease(
                                                    route, descriptor, current, repository));
        }
        return verifyActorLease(route, descriptor, current, repository);
    }

    private CompletionStage<Void> verifyActorLease(
            StreamBinding route,
            ZLinkAutoConnectPeer descriptor,
            RemoteActorAuthority current,
            ZLinkLocationRepository repository) {
        return repository
                .read(ZLinkAuthorityKeyCodec.actor(route.actor().actorId()), () -> false)
                .thenCompose(
                        result -> {
                            if (!(result instanceof ZLinkAuthoritySnapshot snapshot))
                                return inSessionOwnerTurn(
                                        () ->
                                                streamBindings.remove(
                                                        route.actor().actorId(), route));
                            if (snapshot.objectGeneration() != route.actor().generation()
                                    || snapshot.authorityOwnerGeneration()
                                            != route.authorityOwnerGeneration()
                                    || !snapshot.ownerId().equals(descriptor.ownerId())
                                    || !snapshot.allocation()
                                            .descriptor()
                                            .rid()
                                            .equals(route.actor().nodeRid())
                                    || !snapshot.allocation()
                                            .descriptor()
                                            .meshName()
                                            .equals(descriptor.meshName())
                                    || snapshot.allocation().descriptorLifecycleGeneration()
                                            != route.targetNodeGeneration()
                                    || !snapshot.steadyReady()) {
                                return inSessionOwnerTurn(
                                        () ->
                                                streamBindings.remove(
                                                        route.actor().actorId(), route));
                            }
                            // Descriptor publication may precede Actor Preserve; retain both copies
                            // until the next polling.
                            if (snapshot.ownerLeaseGeneration()
                                    != descriptor.ownerLeaseGeneration())
                                return CompletableFuture.completedFuture(null);
                            long leaseReadStarted = owner.nanoTime.getAsLong();
                            return repository
                                    .readOwnerLease(descriptor.ownerId())
                                    .thenCompose(
                                            lease ->
                                                    owner.refreshSessionActorFence(
                                                                    route.stream(),
                                                                    route.sessionRid(),
                                                                    route.actor(),
                                                                    route.bindingGeneration(),
                                                                    descriptor
                                                                            .ownerLeaseGeneration(),
                                                                    () -> {
                                                                        if (streamBindings.get(
                                                                                                route.actor()
                                                                                                        .actorId())
                                                                                        != route
                                                                                || actorAuthorities
                                                                                                .get(
                                                                                                        route
                                                                                                                .actor())
                                                                                        != current
                                                                                || !owner
                                                                                        .sessionFenceCurrent(
                                                                                                descriptor
                                                                                                        .nodeRid(),
                                                                                                descriptor
                                                                                                        .generation(),
                                                                                                descriptor
                                                                                                        .ownerId(),
                                                                                                descriptor
                                                                                                        .ownerLeaseGeneration())
                                                                                || !validLease(
                                                                                        lease,
                                                                                        descriptor,
                                                                                        leaseReadStarted))
                                                                            return false;
                                                                        return actorAuthorities
                                                                                .replace(
                                                                                        route
                                                                                                .actor(),
                                                                                        current,
                                                                                        new RemoteActorAuthority(
                                                                                                current
                                                                                                        .authorityOwnerGeneration(),
                                                                                                descriptor
                                                                                                        .ownerLeaseGeneration(),
                                                                                                current
                                                                                                        .targetNodeGeneration()));
                                                                    })
                                                            .thenApply(ignored -> (Void) null));
                        });
    }

    private CompletionStage<Void> refreshSessionLease(
            BindingEntry entry,
            List<ZLinkAutoConnectPeer> descriptors,
            ZLinkLocationRepository repository) {
        var binding = entry.binding();
        var descriptor =
                descriptors.stream()
                        .filter(row -> row.nodeRid().equals(binding.sessionOwnerNodeRid()))
                        .findFirst()
                        .orElse(null);
        if (descriptor == null
                || descriptor.generation() != binding.sessionOwnerNodeGeneration()
                || !descriptor.ownerId().equals(binding.sessionOwnerId())) {
            return remoteSessionBindingOwner
                    .apply(
                            this,
                            binding.actor(),
                            applied -> {
                                var current = actorBindings.get(binding.actor().actorId());
                                if (current != null
                                        && current.binding().matchesSessionLeaseCopy(binding)) {
                                    applied.retire(current.binding().route());
                                    removeActorBinding(binding.actor().actorId(), current);
                                }
                                return CompletableFuture.completedFuture(true);
                            })
                    .thenApply(ignored -> null);
        }
        if (binding.sessionOwnerLeaseGeneration() == descriptor.ownerLeaseGeneration())
            return CompletableFuture.completedFuture(null);
        long leaseReadStarted = owner.nanoTime.getAsLong();
        return repository
                .readOwnerLease(descriptor.ownerId())
                .thenCompose(
                        lease ->
                                remoteSessionBindingOwner
                                        .apply(
                                                this,
                                                binding.actor(),
                                                applied -> {
                                                    if (validLease(
                                                                    lease,
                                                                    descriptor,
                                                                    leaseReadStarted)
                                                            && owner.sessionFenceCurrent(
                                                                    descriptor.nodeRid(),
                                                                    descriptor.generation(),
                                                                    descriptor.ownerId(),
                                                                    descriptor
                                                                            .ownerLeaseGeneration())) {
                                                        var current =
                                                                actorBindings.get(
                                                                        binding.actor().actorId());
                                                        if (current != null
                                                                && current.binding()
                                                                        .matchesSessionLeaseCopy(
                                                                                binding)) {
                                                            actorBindings.replace(
                                                                    binding.actor().actorId(),
                                                                    current,
                                                                    new BindingEntry(
                                                                            current.binding()
                                                                                    .withSessionLease(
                                                                                            descriptor
                                                                                                    .ownerLeaseGeneration()),
                                                                            current.sequence()));
                                                        }
                                                    }
                                                    return CompletableFuture.completedFuture(true);
                                                })
                                        .thenApply(ignored -> null));
    }

    private boolean validLease(
            ZLinkOwnerLeaseReadResult lease,
            ZLinkAutoConnectPeer descriptor,
            long leaseReadStarted) {
        return lease instanceof ZLinkOwnerLeaseFound found
                && found.token().ownerId().equals(descriptor.ownerId())
                && found.token().leaseGeneration() == descriptor.ownerLeaseGeneration()
                && Duration.ofNanos(owner.nanoTime.getAsLong() - leaseReadStarted)
                                .compareTo(
                                        Duration.between(found.storeNow(), found.leaseExpiresAt()))
                        < 0;
    }

    @Override
    public void close() {
        spots.values().forEach(ZLinkJavaRawSpot::close);
        spots.clear();
        actors.clear();
        actorRequests.values().stream()
                .map(LocalActorRequest::reply)
                .forEach(
                        completion ->
                                completion.completeExceptionally(
                                        new IllegalStateException("raw SpotNode is closed")));
        actorRequests.clear();
        actorRemoteReplies.clear();
        streamBindings.clear();
        actorBindings.clear();
        spotAuthorities.clear();
        actorAuthorities.clear();
        instanceAuthorities.clear();
        instanceSpots.closeAll();
        owner.close();
    }

    @Override
    public CompletionStage<Void> instanceActivationTerminals() {
        return instanceSpots.terminals();
    }

    void rekeySpot(ZLinkJavaRawSpot spot, String previous, String current) {
        if (previous.equals(current)) {
            return;
        }
        inStateLane(
                () -> {
                    ZLinkJavaRawSpot conflict = spots.get(current);
                    if (conflict != null && conflict != spot) {
                        throw new IllegalStateException(
                                "Spot routing id is already registered: " + current);
                    }
                    spots.remove(previous, spot);
                    spots.put(current, spot);
                    return null;
                });
    }

    void removeSpot(ZLinkJavaRawSpot spot) {
        spots.remove(spot.spotId(), spot);
        spotAuthorities.remove(
                new SpotAuthorityKey(routingId(), spot.spotId(), spot.lifecycleGeneration()));
        if (!spotMovedOn(spot)) {
            objectEnded(false, spot.spotId(), spot.lifecycleGeneration());
        }
    }

    private boolean spotMovedOn(ZLinkJavaRawSpot spot) {
        var bucket = relocationSpotForwardsBySpotId.get(spot.spotId());
        if (bucket == null || bucket.isEmpty()) {
            return false;
        }
        long now = System.nanoTime();
        for (var entry : bucket.entrySet()) {
            if (entry.getKey().spotGeneration() == spot.lifecycleGeneration()
                    && !entry.getValue().expired(now)) {
                return true;
            }
        }
        return false;
    }

    private void objectEnded(boolean actor, String objectId, long objectGeneration) {
        var staging = relocationStagingIngressHandler;
        if (staging != null) staging.objectEnded(actor, objectId, objectGeneration);
    }

    void rememberSpotAuthority(
            RoutingId targetNodeRid,
            String spotId,
            long objectGeneration,
            long authorityOwnerGeneration) {
        rememberSpotAuthority(
                targetNodeRid,
                spotId,
                objectGeneration,
                authorityOwnerGeneration,
                owner.localAuthorityLeaseGeneration());
    }

    void rememberSpotAuthority(
            RoutingId targetNodeRid,
            String spotId,
            long objectGeneration,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration) {
        if (targetNodeRid == null
                || spotId == null
                || objectGeneration <= 0
                || authorityOwnerGeneration <= 0
                || ownerLeaseGeneration <= 0) {
            throw new IllegalArgumentException("Spot authority generations must be positive");
        }
        spotAuthorities.put(
                new SpotAuthorityKey(targetNodeRid, spotId, objectGeneration),
                new AuthorityFence(authorityOwnerGeneration, ownerLeaseGeneration));
    }

    AuthorityFence spotAuthority(RoutingId targetNodeRid, String spotId, long objectGeneration) {
        return spotAuthorities.get(new SpotAuthorityKey(targetNodeRid, spotId, objectGeneration));
    }

    long spotAuthorityOwnerGeneration(
            RoutingId targetNodeRid, String spotId, long objectGeneration) {
        AuthorityFence fence = spotAuthority(targetNodeRid, spotId, objectGeneration);
        return fence == null ? 0L : fence.authorityOwnerGeneration();
    }

    void forgetSpotAuthority(
            RoutingId targetNodeRid,
            String spotId,
            long objectGeneration,
            long authorityOwnerGeneration) {
        spotAuthorities.computeIfPresent(
                new SpotAuthorityKey(targetNodeRid, spotId, objectGeneration),
                (key, fence) ->
                        fence.authorityOwnerGeneration() == authorityOwnerGeneration
                                ? null
                                : fence);
    }

    @Override
    public long actorAuthorityOwnerGeneration(ZLinkBackendActorRef actor) {
        ActorAuthority fence = actorAuthority(actor);
        return fence == null ? 0L : fence.authorityOwnerGeneration();
    }

    @Override
    public long actorAuthorityOwnerLeaseGeneration(ZLinkBackendActorRef actor) {
        ActorAuthority fence = actorAuthority(actor);
        return fence == null ? 0L : fence.ownerLeaseGeneration();
    }

    long actorAuthorityNodeGeneration(ZLinkBackendActorRef actor) {
        if (routingId().equals(actor.nodeRid())) return owner.lifecycleGeneration();
        var authority = actorAuthorities.get(actor);
        return authority == null ? 0 : authority.targetNodeGeneration();
    }

    private ActorAuthority actorAuthority(ZLinkBackendActorRef actor) {
        if (routingId().equals(actor.nodeRid())) {
            NativeActorStay stay = nativeActor(actor);
            return stay == null ? null : stay.authority();
        }
        return actorAuthorities.get(actor);
    }

    ZLinkServiceM6BWireCodec.ActorRouteFence localActorRoute(
            ZLinkBackendActorRef actor, long nodeGeneration) {
        ActorAuthority authority = actorAuthority(actor);
        if (authority == null
                || authority.authorityOwnerGeneration() <= 0
                || authority.ownerLeaseGeneration() <= 0) {
            return messageFollowSourceFence(actor);
        }
        return new ZLinkServiceM6BWireCodec.ActorRouteFence(
                actor,
                nodeGeneration,
                authority.authorityOwnerGeneration(),
                authority.ownerLeaseGeneration());
    }

    private ZLinkServiceM6BWireCodec.ActorRouteFence messageFollowSourceFence(
            ZLinkBackendActorRef actor) {
        ZLinkInternalSpotNode.MessageFollowRelayHandler relay = messageFollowRelayHandler;
        return relay == null ? null : relay.sourceFence(actor);
    }

    private NativeActorStay nativeActor(ZLinkBackendActorRef actor) {
        NativeActorStay stay = actor == null ? null : actors.get(actor.actorId());
        return stay != null && stay.actor().equals(actor) ? stay : null;
    }

    private long actorMembershipEpoch(ZLinkBackendActorRef actor) {
        NativeActorStay stay = nativeActor(actor);
        return stay == null ? 0L : stay.membershipEpoch();
    }

    boolean enqueueRemoteSpot(
            RoutingId sourceNodeRid,
            ZLinkServiceM6BWireCodec.SpotMessage header,
            MetadataFrame metadata,
            List<Message> parts,
            Consumer<List<Message>> reply) {
        return enqueueRemoteSpot(
                new ZLinkInternalMeshNode.PeerAuthorityFence(sourceNodeRid, 1, "test-owner", 1),
                header,
                metadata,
                null,
                parts,
                reply);
    }

    boolean enqueueRemoteSpot(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.SpotMessage header,
            MetadataFrame metadata,
            WireRecord acceptedJournalRecord,
            List<Message> parts,
            Consumer<List<Message>> reply) {
        return enqueueRemoteSpot(
                source, header, metadata, acceptedJournalRecord, parts, null, reply);
    }

    boolean enqueueRemoteSpot(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.SpotMessage header,
            MetadataFrame metadata,
            WireRecord acceptedJournalRecord,
            List<Message> parts,
            String contentType,
            Consumer<List<Message>> reply) {
        return enqueueRemoteSpotLazy(
                source,
                header,
                metadata,
                () -> acceptedJournalRecord,
                acceptedJournalRecord == null ? 0 : acceptedJournalRecord.size(),
                parts,
                contentType,
                reply);
    }

    boolean enqueueRemoteSpotLazy(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.SpotMessage header,
            MetadataFrame metadata,
            Supplier<WireRecord> acceptedJournalRecord,
            int acceptedJournalRecordSizeHint,
            List<Message> parts,
            String contentType,
            Consumer<List<Message>> reply) {
        return enqueueRemoteSpotLazy(
                source,
                header,
                metadata,
                acceptedJournalRecord,
                acceptedJournalRecordSizeHint,
                parts,
                contentType,
                reply,
                ignored -> {},
                () -> {});
    }

    boolean enqueueRemoteSpotLazy(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.SpotMessage header,
            MetadataFrame metadata,
            Supplier<WireRecord> acceptedJournalRecord,
            int acceptedJournalRecordSizeHint,
            List<Message> parts,
            String contentType,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure) {
        return enqueueRemoteSpotLazy(
                source,
                header,
                metadata,
                acceptedJournalRecord,
                acceptedJournalRecordSizeHint,
                parts,
                contentType,
                reply,
                failure,
                () -> {});
    }

    boolean enqueueRemoteSpotLazy(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.SpotMessage header,
            MetadataFrame metadata,
            Supplier<WireRecord> acceptedJournalRecord,
            int acceptedJournalRecordSizeHint,
            List<Message> parts,
            String contentType,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure,
            Runnable terminalRelease) {
        Objects.requireNonNull(terminalRelease, "terminalRelease");
        ZLinkInternalSpotNode.RelocationStagingIngressHandler staging =
                relocationStagingIngressHandler;
        if (staging != null
                && staging.handleSpot(
                        source,
                        header,
                        metadata,
                        acceptedJournalRecord,
                        acceptedJournalRecordSizeHint,
                        parts,
                        contentType,
                        reply,
                        failure)) {
            terminalRelease.run();
            return true;
        }
        long received = header.target().authorityOwnerGeneration();
        long current =
                staging == null
                        ? received
                        : staging.currentOwnerGeneration(
                                source,
                                false,
                                header.target().spotId(),
                                header.target().spotGeneration(),
                                received);
        return enqueueAdmittedSpot(
                source,
                current == received ? header : header.withAuthorityOwnerGeneration(current),
                metadata,
                atOwnerGeneration(acceptedJournalRecord, received, current),
                acceptedJournalRecordSizeHint,
                parts,
                contentType,
                reply,
                failure,
                terminalRelease);
    }

    private static Supplier<WireRecord> atOwnerGeneration(
            Supplier<WireRecord> record, long received, long current) {
        return current == received
                ? record
                : () ->
                        ZLinkServiceFrozenRecordCodec.withAuthorityOwnerGeneration(
                                record.get(), current);
    }

    private boolean enqueueAdmittedSpot(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.SpotMessage header,
            MetadataFrame metadata,
            Supplier<WireRecord> acceptedJournalRecord,
            int acceptedJournalRecordSizeHint,
            List<Message> parts,
            String contentType,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure,
            Runnable terminalRelease) {
        ZLinkJavaRawSpot target =
                localSpot(routingId(), header.target().spotId(), header.target().spotGeneration());
        boolean localMatchesAuthority =
                target != null
                        && spotAuthorityOwnerGeneration(
                                        routingId(),
                                        header.target().spotId(),
                                        target.lifecycleGeneration())
                                == header.target().authorityOwnerGeneration();
        boolean localMatchesGeneration =
                localMatchesAuthority
                        && target.lifecycleGeneration() == header.target().spotGeneration();
        if (!localMatchesGeneration
                && tryForwardSpot(
                        header, metadata, parts, reply, failure, terminalRelease, null, null)) {
            return true;
        }
        if (!localMatchesAuthority) {
            ZLinkInternalSpotNode.SpotAdmissionResolver resolver = spotAdmissionResolver;
            if (resolver == null) {
                return false;
            }
            ZLinkHandlerStages.fromStageSupplier(
                            () ->
                                    resolver.resolve(
                                            header.target().spotId(),
                                            header.target().authorityOwnerGeneration(),
                                            false,
                                            false,
                                            null))
                    .whenComplete(
                            (rejection, readFailure) -> {
                                try {
                                    parts.forEach(Message::close);
                                    failure.accept(readFailure == null ? rejection : readFailure);
                                } finally {
                                    terminalRelease.run();
                                }
                            });
            return true;
        }
        var received =
                systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived.lazyJournal(
                        systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult
                                .OK,
                        Optional.of(source.sourceNodeRid()),
                        Optional.of(header.sourceSpotId()),
                        Optional.ofNullable(header.correlation()),
                        metadata,
                        acceptedJournalRecord,
                        acceptedJournalRecordSizeHint,
                        parts,
                        header.request() ? reply : null,
                        terminalRelease,
                        contentType);
        CompletionStage<Void> admitted =
                ZLinkHandlerStages.fromStageSupplier(() -> target.enqueueRoute(received, null));
        admitted.whenComplete(
                (ignored, enqueueFailure) -> {
                    if (enqueueFailure != null) {
                        if (ZLinkRelocatedOwnerFailure.matches(enqueueFailure)) {
                            forwardOrResolveSpot(
                                    header,
                                    header.target().spotId(),
                                    metadata,
                                    received,
                                    reply,
                                    failure,
                                    null);
                            return;
                        }
                        failure.accept(enqueueFailure);
                    }
                });
        return true;
    }

    boolean enqueueRemoteActor(
            RoutingId sourceNodeRid,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            List<Message> parts,
            Consumer<List<Message>> reply) {
        return enqueueRemoteActor(sourceNodeRid, 0, header, null, parts, reply);
    }

    boolean enqueueRemoteActor(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            List<Message> parts,
            Consumer<List<Message>> reply) {
        return enqueueRemoteActor(
                source.sourceNodeRid(), source.sourceNodeGeneration(), header, null, parts, reply);
    }

    boolean enqueueRemoteActor(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            WireRecord acceptedJournalRecord,
            List<Message> parts,
            Consumer<List<Message>> reply) {
        return enqueueRemoteActor(
                source.sourceNodeRid(),
                source.sourceNodeGeneration(),
                header,
                acceptedJournalRecord,
                parts,
                reply);
    }

    boolean enqueueRemoteActor(
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            List<Message> parts,
            Consumer<List<Message>> reply) {
        return enqueueRemoteActor(sourceNodeRid, sourceNodeGeneration, header, null, parts, reply);
    }

    boolean enqueueRemoteActor(
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            WireRecord acceptedJournalRecord,
            List<Message> parts,
            Consumer<List<Message>> reply) {
        return enqueueRemoteActor(
                sourceNodeRid,
                sourceNodeGeneration,
                header,
                acceptedJournalRecord,
                parts,
                null,
                reply);
    }

    boolean enqueueRemoteActor(
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            WireRecord acceptedJournalRecord,
            List<Message> parts,
            String contentType,
            Consumer<List<Message>> reply) {
        return enqueueRemoteActor(
                sourceNodeRid,
                sourceNodeGeneration,
                header,
                acceptedJournalRecord,
                parts,
                contentType,
                reply,
                ignored -> {});
    }

    boolean enqueueRemoteActor(
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            WireRecord acceptedJournalRecord,
            List<Message> parts,
            String contentType,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure) {
        return enqueueRemoteActor(
                sourceNodeRid,
                sourceNodeGeneration,
                header,
                () -> acceptedJournalRecord,
                parts,
                contentType,
                reply,
                failure);
    }

    boolean enqueueRemoteActor(
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            Supplier<WireRecord> acceptedJournalRecord,
            List<Message> parts,
            String contentType,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure) {
        return enqueueRemoteActor(
                new ZLinkInternalMeshNode.PeerAuthorityFence(
                        sourceNodeRid,
                        Math.max(1, sourceNodeGeneration),
                        "legacy:" + sourceNodeRid,
                        1),
                header,
                acceptedJournalRecord,
                parts,
                contentType,
                reply,
                failure);
    }

    boolean enqueueRemoteActor(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            Supplier<WireRecord> acceptedJournalRecord,
            List<Message> parts,
            String contentType,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure) {
        return enqueueRemoteActor(
                source,
                header,
                acceptedJournalRecord,
                parts,
                contentType,
                reply,
                failure,
                () -> {});
    }

    boolean enqueueRemoteActor(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            Supplier<WireRecord> acceptedJournalRecord,
            List<Message> parts,
            String contentType,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure,
            Runnable terminalRelease) {
        return enqueueRemoteActor(
                source,
                header,
                acceptedJournalRecord,
                parts,
                contentType,
                null,
                reply,
                failure,
                terminalRelease);
    }

    boolean enqueueRemoteActor(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            Supplier<WireRecord> acceptedJournalRecord,
            List<Message> parts,
            String contentType,
            String packetName,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure,
            Runnable terminalRelease) {
        return dispatchActorIngress(
                        source,
                        header,
                        acceptedJournalRecord,
                        parts,
                        contentType,
                        packetName,
                        reply,
                        failure,
                        terminalRelease,
                        null,
                        0)
                != null;
    }

    private CompletionStage<Void> dispatchActorIngress(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            Supplier<WireRecord> acceptedJournalRecord,
            List<Message> parts,
            String contentType,
            String packetName,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure,
            Runnable terminalRelease,
            CompletableFuture<Void> requestAdmission,
            long localRequestId) {
        if (!routingId().equals(header.target().actor().nodeRid())
                || header.target().targetNodeGeneration() != owner.lifecycleGeneration()) {
            return null;
        }
        ZLinkInternalSpotNode.RelocationStagingIngressHandler staging =
                relocationStagingIngressHandler;
        if (staging != null
                && staging.handleActor(
                        source,
                        header,
                        acceptedJournalRecord,
                        parts,
                        contentType,
                        reply,
                        failure,
                        requestAdmission == null ? null : () -> requestAdmission.complete(null))) {
            if (terminalRelease != null) terminalRelease.run();
            return CompletableFuture.completedFuture(null);
        }
        long received = header.target().authorityOwnerGeneration();
        long current =
                staging == null
                        ? received
                        : staging.currentOwnerGeneration(
                                source,
                                true,
                                header.target().actor().actorId(),
                                header.target().actor().generation(),
                                received);
        return dispatchAdmittedActor(
                source,
                current == received ? header : header.withAuthorityOwnerGeneration(current),
                atOwnerGeneration(acceptedJournalRecord, received, current),
                parts,
                contentType,
                packetName,
                reply,
                failure,
                terminalRelease,
                requestAdmission,
                localRequestId);
    }

    @Override
    public void rejectStaleSessionSequence(
            String actorId,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            String packetName,
            Long correlation,
            boolean request,
            Consumer<Throwable> failure) {
        rejectBoundSessionRelay(
                actorId,
                sourceNodeRid,
                sourceSessionRid,
                packetName,
                correlation,
                request,
                staleSessionSequence(),
                () -> {},
                failure);
    }

    private static ZLinkFrameworkException staleSessionSequence() {
        return new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                "Actor bound-session relay sequence is stale");
    }

    private void rejectBoundSessionRelay(
            String actorId,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            String packetName,
            Long correlation,
            boolean request,
            ZLinkFrameworkException rejection,
            Runnable release,
            Consumer<Throwable> failure) {
        owner.reportStaleBoundSessionRelay(
                actorId,
                sourceNodeRid,
                sourceSessionRid,
                packetName,
                correlation == null ? null : Long.toUnsignedString(correlation),
                request,
                rejection);
        release.run();
        if (failure != null
                && (request || rejection.kind() == ZLinkFrameworkErrorKind.UNAVAILABLE)) {
            failure.accept(rejection);
        }
    }

    private CompletionStage<Void> dispatchAdmittedActor(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            Supplier<WireRecord> acceptedJournalRecord,
            List<Message> parts,
            String contentType,
            String packetName,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure,
            Runnable terminalRelease,
            CompletableFuture<Void> requestAdmission,
            long localRequestId) {
        RoutingId sourceNodeRid = source.sourceNodeRid();
        long sourceNodeGeneration = source.sourceNodeGeneration();
        ZLinkBackendActorRef actor = header.target().actor();
        ZLinkInternalSpotNode.MessageFollowRelayHandler relay = messageFollowRelayHandler;
        if (relay != null
                && relay.hasSource(actor.actorId())
                && tryRelayActor(
                        relay,
                        sourceNodeRid,
                        sourceNodeGeneration,
                        header,
                        acceptedJournalRecord.get(),
                        parts,
                        contentType,
                        reply,
                        failure,
                        terminalRelease == null
                                ? () -> parts.forEach(Message::close)
                                : terminalRelease)) {
            if (requestAdmission != null) requestAdmission.complete(null);
            return CompletableFuture.completedFuture(null);
        }
        NativeActorStay nativeStay = actor == null ? null : actors.get(actor.actorId());
        if (nativeStay == null) {
            return null;
        }
        ZLinkBackendActorRef currentActor = nativeStay.actor();
        long currentAuthority = nativeStay.authority().authorityOwnerGeneration();
        long currentOwnerLease = nativeStay.authority().ownerLeaseGeneration();
        if ((currentActor.generation() == actor.generation()
                        && currentAuthority != header.target().authorityOwnerGeneration())
                || currentOwnerLease != header.target().ownerLeaseGeneration()) {
            return null;
        }
        var tail = header.boundSession();
        if (tail != null) {
            BindingEntry current = actorBindings.get(actor.actorId());
            // 02-session-actor-binding.ko.md:69–71,339. Only hop 0 comes from the Session owner.
            boolean forwarded = header.messageFollowHopCount() != 0;
            ZLinkFrameworkException rejection = null;
            if (!currentActor.equals(actor)
                    || current == null
                    || !current.binding()
                            .identifies(
                                    actor, tail.sourceSessionRid(), tail.sourceBindingGeneration())
                    || (!forwarded
                            && (!current.binding().sessionOwnerNodeRid().equals(sourceNodeRid)
                                    || current.binding().sessionOwnerNodeGeneration()
                                            != sourceNodeGeneration))) {
                if (!forwarded) return null;
                rejection =
                        ZLinkRequestFailureMapping.receivedFailure(
                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                "Actor bound-session relay binding is stale",
                                FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE_VALUE,
                                Map.of());
            } else if (!current.accept(tail.sourceSessionSequence())) {
                rejection = staleSessionSequence();
            }
            if (rejection != null) {
                rejectBoundSessionRelay(
                        actor.actorId(),
                        sourceNodeRid,
                        tail.sourceSessionRid(),
                        packetName,
                        header.correlation(),
                        header.request(),
                        rejection,
                        () -> {
                            parts.forEach(Message::close);
                            if (terminalRelease != null) terminalRelease.run();
                        },
                        failure);
                return CompletableFuture.completedFuture(null);
            }
        }
        String targetSpotId = nativeStay.spotId();
        ZLinkJavaRawSpot target = spots.get(targetSpotId);
        if (target == null) {
            return null;
        }
        long requestId =
                header.request()
                        ? localRequestId != 0
                                ? localRequestId
                                : nextActorRequestSequence.getAndIncrement()
                        : 0;
        var binding = localRequestId == 0 ? remoteReplyBinding(header) : null;
        Consumer<List<Message>> remoteReply = reply;
        if (header.request() && localRequestId == 0) {
            remoteReply =
                    binding == null
                            ? reply
                            : result -> {
                                if (result.isEmpty()) {
                                    reply.accept(result);
                                    return;
                                }
                                owner.submitBoundTerminal(
                                        binding,
                                        header,
                                        result,
                                        null,
                                        () -> reply.accept(List.of()),
                                        failure);
                            };
            actorRemoteReplies.put(requestId, remoteReply);
        }
        Supplier<WireRecord> journal = acceptedJournalRecord;
        if (binding != null && header.messageFollowHopCount() != 0) {
            journal =
                    () -> {
                        var accepted = acceptedJournalRecord.get();
                        var frozen = accepted.header().toBuilder();
                        frozen.getSourceBuilder()
                                .getCase4Builder()
                                .setSourceNodeRid(
                                        com.google.protobuf.ByteString.copyFrom(
                                                binding.sessionOwnerNodeRid().toBytes()))
                                .setSourceNodeGeneration(binding.sessionOwnerNodeGeneration())
                                .setSourceOwnerId(binding.sessionOwnerId())
                                .setSourceOwnerLeaseGeneration(
                                        binding.sessionOwnerLeaseGeneration());
                        return new WireRecord(frozen.build(), accepted.payload());
                    };
        }
        List<ZLinkBackendActorReceived> messages = new ArrayList<>(parts.size());
        if (parts.isEmpty()) {
            if (terminalRelease != null) terminalRelease.run();
            CompletionStage<Void> dispatched = target.enqueueActor(messages, requestAdmission);
            if (terminalRelease != null)
                reportActorIngressFailure(
                        dispatched, header, requestId, remoteReply, failure, binding, reply);
            return dispatched;
        }
        //  A relocation cut can finish between the forward lookup above and the
        //  Actor queue admission below. The queue then rejects the arrival with
        //  RelocatedOwnerException; routing :222/:240 requires that arrival to
        //  reach the new owner through the forward that the source installs
        //  before the cut, not to be dropped. The Spot runtime still owns the
        //  surviving header/payload copies at that point, so it calls back here.
        ZLinkBackendActorReceived.RelocationRedirect relocationRedirect =
                parts.size() == 2
                        ? (headerFrame, payloadFrame) ->
                                redirectRelocatedActor(
                                        source,
                                        header,
                                        acceptedJournalRecord,
                                        contentType,
                                        headerFrame,
                                        payloadFrame,
                                        reply,
                                        failure)
                        : null;
        Runnable partTerminal = () -> {};
        if (terminalRelease != null) {
            AtomicInteger remainingTerminals = new AtomicInteger(parts.size());
            partTerminal =
                    () -> {
                        if (remainingTerminals.decrementAndGet() == 0) terminalRelease.run();
                    };
        }
        Optional<Long> requestSequence =
                localRequestId == 0 ? Optional.ofNullable(header.correlation()) : Optional.empty();
        for (int index = 0; index < parts.size(); index++) {
            messages.add(
                    index == 0
                            ? ZLinkBackendActorReceived.lazyJournal(
                                    currentActor,
                                    sourceNodeRid,
                                    header.boundSession() == null
                                            ? null
                                            : header.boundSession().sourceSessionRid(),
                                    requestSequence,
                                    requestId,
                                    header.request() ? 1 : 0,
                                    parts.get(index),
                                    index + 1 < parts.size(),
                                    journal,
                                    contentType,
                                    partTerminal,
                                    relocationRedirect)
                            : new ZLinkBackendActorReceived(
                                    currentActor,
                                    sourceNodeRid,
                                    header.boundSession() == null
                                            ? null
                                            : header.boundSession().sourceSessionRid(),
                                    requestSequence,
                                    requestId,
                                    header.request() ? 1 : 0,
                                    parts.get(index),
                                    index + 1 < parts.size(),
                                    null,
                                    contentType,
                                    partTerminal));
        }
        if (header.deadline() != null) {
            messages.getFirst().attachWireRequestDeadline(header.deadline());
        } else if (localRequestId != 0) {
            var local = actorRequests.get(localRequestId);
            if (local != null) messages.getFirst().attachLocalRequestDeadline(local.deadline());
        }
        CompletionStage<Void> dispatched = target.enqueueActor(messages, requestAdmission);
        if (terminalRelease != null)
            reportActorIngressFailure(
                    dispatched, header, requestId, remoteReply, failure, binding, reply);
        return dispatched;
    }

    private boolean tryRelayActor(
            ZLinkInternalSpotNode.MessageFollowRelayHandler relay,
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            WireRecord acceptedJournalRecord,
            List<Message> parts,
            String contentType,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure,
            Runnable terminalRelease) {
        try {
            return relay.handle(
                    sourceNodeRid,
                    sourceNodeGeneration,
                    header,
                    acceptedJournalRecord,
                    parts,
                    contentType,
                    reply,
                    failure,
                    terminalRelease);
        } catch (RuntimeException relayFailure) {
            try {
                if (failure != null) failure.accept(relayFailure);
                else
                    ZLinkTelemetryOwner.log(
                            owner.telemetryHost,
                            LOGGER,
                            Level.WARNING,
                            () -> "message follow relay failed",
                            relayFailure);
            } finally {
                terminalRelease.run();
            }
            return true;
        }
    }

    /**
     * Re-routes one post-cut Actor arrival through the relocation forward the source installs
     * before its queue cut finishes. Returns whether the forward accepted it; a refusal leaves the
     * caller with the stale terminal (routing :244 forbids re-submitting the operation here).
     */
    private boolean redirectRelocatedActor(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            Supplier<WireRecord> acceptedJournalRecord,
            String contentType,
            Message headerFrame,
            Message payloadFrame,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure) {
        ZLinkInternalSpotNode.MessageFollowRelayHandler relay = messageFollowRelayHandler;
        if (relay == null) {
            return false;
        }
        List<Message> parts = new ArrayList<>(2);
        parts.add(Message.from(headerFrame));
        parts.add(Message.from(payloadFrame));
        boolean accepted;
        try {
            accepted =
                    relay.handle(
                            source.sourceNodeRid(),
                            source.sourceNodeGeneration(),
                            header,
                            acceptedJournalRecord.get(),
                            parts,
                            contentType,
                            reply,
                            failure,
                            () -> {});
        } catch (RuntimeException error) {
            parts.forEach(Message::close);
            throw error;
        }
        if (!accepted) {
            parts.forEach(Message::close);
        }
        return accepted;
    }

    /**
     * Surfaces an Actor dispatch rejection that the relocation forward did not absorb. The same
     * terminal path covers ordinary admission and closed-Spot failures, so an accepted ingress
     * cannot silently discard its dispatch stage.
     */
    private void reportActorIngressFailure(
            CompletionStage<Void> dispatched,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            long requestId,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure,
            ActorSessionBinding binding,
            Consumer<List<Message>> coreReply) {
        if (dispatched == null) {
            return;
        }
        dispatched.whenComplete(
                (ignored, error) -> {
                    boolean pending =
                            header.request() && actorRemoteReplies.remove(requestId, reply);
                    if (error == null) return;
                    Throwable cause = unwrapActorDispatchFailure(error);
                    if (pending && cause instanceof ZLinkPreTurnRequestException rejection) {
                        failure.accept(rejection.getCause());
                        return;
                    }
                    if (binding != null && pending && !ZLinkRelocatedOwnerFailure.matches(cause)) {
                        owner.submitBoundTerminal(
                                binding,
                                header,
                                null,
                                cause,
                                () -> coreReply.accept(List.of()),
                                failure);
                    } else if (failure != null) {
                        failure.accept(cause);
                    }
                });
    }

    private static Throwable unwrapActorDispatchFailure(Throwable error) {
        Throwable cause = error;
        while (cause instanceof CompletionException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }

    long allocateStreamBindingGeneration() {
        return inStateLane(this::allocateStreamBindingGenerationOnLane);
    }

    private long allocateStreamBindingGenerationOnLane() {
        long current = nextStreamBindingGeneration.get();
        if (current == 0) {
            current = owner.bindingGenerationSeed();
        }
        if (current <= 0 || current == Long.MAX_VALUE) {
            throw new IllegalStateException("STREAM binding generation is exhausted");
        }
        nextStreamBindingGeneration.set(current + 1);
        return current;
    }

    CompletionStage<ZLinkServiceM6BWireCodec.BoundSessionBindReply> bindStreamSession(
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            long bindingGeneration,
            int actorSlot,
            ZLinkJavaStreamSocket stream,
            Duration timeout) {
        if (bindingGeneration <= 0) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("binding generation must be positive"));
        }
        if (actorSlot <= 0 || actorSlot > 0xffff) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("Actor slot must be in 1..65535"));
        }
        long authorityOwnerGeneration = actorAuthorityOwnerGeneration(actor);
        if (isCurrentActor(actor)) {
            return bindLocalSession(sessionRid, actor, bindingGeneration);
        }
        return owner.bindRemoteStreamSession(
                sessionRid,
                actor,
                actorAuthorityNodeGeneration(actor),
                authorityOwnerGeneration,
                bindingGeneration,
                true,
                timeout);
    }

    void publishStreamSession(
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            long bindingGeneration,
            int actorSlot,
            int udpGeneration,
            ZLinkJavaStreamSocket stream,
            long authorityOwnerGeneration) {
        inStateLane(
                streamPublication(
                        sessionRid,
                        actor,
                        bindingGeneration,
                        actorSlot,
                        udpGeneration,
                        stream,
                        authorityOwnerGeneration));
    }

    /** Publishes without parking the caller; the completion callback composes on the lane turn. */
    CompletionStage<Void> publishStreamSessionAsync(
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            long bindingGeneration,
            int actorSlot,
            int udpGeneration,
            ZLinkJavaStreamSocket stream,
            long authorityOwnerGeneration) {
        return stateLane
                .runAsync(
                        streamPublication(
                                sessionRid,
                                actor,
                                bindingGeneration,
                                actorSlot,
                                udpGeneration,
                                stream,
                                authorityOwnerGeneration))
                .thenApply(ignored -> null);
    }

    private Supplier<StreamBinding> streamPublication(
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            long bindingGeneration,
            int actorSlot,
            int udpGeneration,
            ZLinkJavaStreamSocket stream,
            long authorityOwnerGeneration) {
        StreamBinding binding =
                new StreamBinding(
                        sessionRid,
                        actor,
                        bindingGeneration,
                        authorityOwnerGeneration,
                        actorAuthorityNodeGeneration(actor),
                        actorSlot,
                        udpGeneration,
                        stream);
        return () -> {
            StreamBinding current = streamBindings.get(actor.actorId());
            if (current != null
                    && (current.bindingGeneration() > binding.bindingGeneration()
                            || current.bindingGeneration() == binding.bindingGeneration()
                                    && (!current.sessionRid().equals(binding.sessionRid())
                                            || !current.actor()
                                                    .actorId()
                                                    .equals(binding.actor().actorId())
                                            || current.actor().generation()
                                                    != binding.actor().generation()
                                            || current.actorSlot() != binding.actorSlot()
                                            || current.udpGeneration() != binding.udpGeneration()
                                            || current.stream() != binding.stream()))) {
                throw new IllegalStateException(
                        "STREAM session binding publication has a stale generation or"
                                + " conflicting identity");
            }
            if (!binding.equals(current)) {
                streamBindings.put(actor.actorId(), binding);
            }
            return current;
        };
    }

    CompletionStage<Void> unbindStreamSession(
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            long bindingGeneration,
            ZLinkJavaStreamSocket stream,
            Duration timeout) {
        return unbindStreamSession(sessionRid, actor, bindingGeneration, stream, timeout, null);
    }

    CompletionStage<Void> unbindStreamSession(
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            long bindingGeneration,
            ZLinkJavaStreamSocket stream,
            Duration timeout,
            CompletableFuture<Void> requestAdmission) {
        StreamBinding current = streamBindings.get(actor.actorId());
        if (current == null && isCurrentActor(actor)) {
            CompletionStage<Void> local =
                    retireLocalSession(sessionRid, actor, bindingGeneration)
                            .thenCompose(
                                    retired -> {
                                        if (retired) return CompletableFuture.completedFuture(null);
                                        return CompletableFuture.failedFuture(
                                                new IllegalStateException(
                                                        "STREAM session binding is stale"));
                                    });
            if (requestAdmission != null) {
                local.whenComplete(
                        (ignored, failure) -> {
                            if (failure == null) requestAdmission.complete(null);
                            else requestAdmission.completeExceptionally(failure);
                        });
            }
            return local;
        }
        if (current == null
                || !current.sessionRid().equals(sessionRid)
                || !current.actor().equals(actor)
                || current.bindingGeneration() != bindingGeneration
                || current.stream() != stream) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("STREAM session binding is stale"));
        }
        if (isCurrentActor(actor)) {
            // Ending order: stop new slotted submissions first, then retire the Actor's record
            // (02-session-actor-binding.ko.md:225-227).
            CompletionStage<Void> local =
                    removeStreamBinding(sessionRid, actor, bindingGeneration, stream)
                            .thenCompose(
                                    ignored ->
                                            retireLocalSession(
                                                    sessionRid, actor, bindingGeneration))
                            .thenApply(ignored -> null);
            if (requestAdmission != null) {
                local.whenComplete(
                        (ignored, failure) -> {
                            if (failure == null) {
                                requestAdmission.complete(null);
                            } else {
                                requestAdmission.completeExceptionally(failure);
                            }
                        });
            }
            return local;
        }
        CompletableFuture<ZLinkServiceM6BWireCodec.BoundSessionBindReply> remote =
                owner.bindRemoteStreamSession(
                                sessionRid,
                                actor,
                                current.targetNodeGeneration(),
                                current.authorityOwnerGeneration(),
                                bindingGeneration,
                                false,
                                timeout,
                                requestAdmission)
                        .toCompletableFuture();
        CompletableFuture<Void> result =
                new CompletableFuture<>() {
                    @Override
                    public boolean cancel(boolean mayInterruptIfRunning) {
                        boolean cancelled = super.cancel(mayInterruptIfRunning);
                        if (cancelled) {
                            remote.cancel(false);
                        }
                        return cancelled;
                    }
                };
        remote.handle(
                        (ignored, failure) ->
                                removeStreamBinding(sessionRid, actor, bindingGeneration, stream)
                                        .thenCompose(
                                                removed ->
                                                        failure == null
                                                                ? CompletableFuture
                                                                        .<Void>completedFuture(null)
                                                                : CompletableFuture
                                                                        .<Void>failedFuture(
                                                                                failure)))
                .thenCompose(stage -> stage)
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure == null) {
                                result.complete(null);
                            } else {
                                result.completeExceptionally(failure);
                            }
                        });
        return result;
    }

    /**
     * Step one of a same-node bind: the binding owner commits the Actor's current binding record
     * (its linearization point) before the Session owner commits and publishes its route, as a
     * command 38 reply does for a remote Session.
     */
    private CompletionStage<ZLinkServiceM6BWireCodec.BoundSessionBindReply> bindLocalSession(
            RoutingId sessionRid, ZLinkBackendActorRef actor, long bindingGeneration) {
        // Session-Actor binding §4: a same-node Session owner identity is this host's own
        // descriptor value, stored with the binding. Without a live descriptor there is no
        // identity and the bind is rejected.
        Optional<ZLinkInternalMeshNode.PeerAuthorityFence> local = owner.localSessionOwner();
        if (local.isEmpty()) {
            return CompletableFuture.failedFuture(
                    new systems.zlink.framework.errors.ZLinkFrameworkException(
                            systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "Session owner has no live MeshNode descriptor"));
        }
        ZLinkInternalMeshNode.PeerAuthorityFence sessionOwner = local.orElseThrow();
        var route =
                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                        actor,
                        owner.lifecycleGeneration(),
                        actorAuthorityOwnerGeneration(actor),
                        actorAuthorityOwnerLeaseGeneration(actor));
        var command =
                new ZLinkServiceM6BWireCodec.BoundSessionBind(
                        1, route, sessionRid, true, bindingGeneration);
        var result = new CompletableFuture<ZLinkServiceM6BWireCodec.BoundSessionBindReply>();
        var operation =
                applyRemoteStreamBinding(
                        sessionOwner.sourceNodeRid(),
                        sessionOwner.sourceNodeGeneration(),
                        sessionOwner.ownerId(),
                        sessionOwner.ownerLeaseGeneration(),
                        command,
                        result::complete);
        operation.whenComplete(
                (ignored, failure) -> {
                    if (failure != null) result.completeExceptionally(failure);
                });
        return result.thenCompose(
                reply -> {
                    if (reply.terminalResult() != RequestResult.OK.value()
                            || reply.failureCode() != FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE) {
                        throw ZLinkRequestFailureMapping.receivedFailure(
                                ZLinkBackendRequestResult.fromWireTerminal(reply.terminalResult())
                                        .toFrameworkErrorKind(reply.failureCode()),
                                reply.rejectionMessage().isEmpty()
                                        ? "bound session binding was rejected"
                                        : reply.rejectionMessage(),
                                reply.failureCode(),
                                java.util.Map.of());
                    }
                    return operation.thenApply(ignored -> reply);
                });
    }

    /**
     * Retires exactly the same-node Session binding record, as a tombstone does for a remote one.
     */
    private CompletionStage<Boolean> retireLocalSession(
            RoutingId sessionRid, ZLinkBackendActorRef actor, long bindingGeneration) {
        return remoteSessionBindingOwner.apply(
                this,
                actor,
                applied -> {
                    BindingEntry current = actorBindings.get(actor.actorId());
                    return CompletableFuture.completedFuture(
                            current != null
                                    && current.binding()
                                            .identifies(
                                                    actor,
                                                    routingId(),
                                                    sessionRid,
                                                    bindingGeneration)
                                    && removeActorBinding(actor.actorId(), current));
                });
    }

    @Override
    public void retireDisconnectedSession(ZLinkBackendActorRef actor, BoundSessionRoute expected) {
        var entry = actorBindings.get(actor.actorId());
        if (entry != null
                && entry.binding().actor().equals(actor)
                && entry.binding()
                        .route()
                        .sessionBindingIdentity()
                        .equals(expected.sessionBindingIdentity())) {
            removeActorBinding(actor.actorId(), entry);
        }
    }

    private boolean removeActorBinding(String actorId, BindingEntry entry) {
        if (!actorBindings.remove(actorId, entry)) return false;
        owner.retireOrderedActorRelays(actorId);
        return true;
    }

    /**
     * Installs the Actor's current binding in the binding owner's turn and notifies the replaced
     * binding's Session owner, this node included (02-session-actor-binding.ko.md:333-358).
     */
    private void installActorBinding(ActorSessionBinding candidate) {
        var replaced = installActorBinding(candidate, new ZLinkBoundSessionSequence());
        if (replaced != null) notifyBoundSessionReplaced(replaced);
    }

    /**
     * Session-Actor binding §7: a direct bound-session Send whose 4-tuple and Actor object
     * generation match this Actor's current binding snapshot is accepted without re-querying the
     * sender's Location Store lease.
     */
    Optional<ZLinkInternalMeshNode.PeerAuthorityFence> boundSessionSendBinding(
            ZLinkServiceM6BWireCodec.ActorMessage header,
            RoutingId sourceRid,
            long sourceLifecycle) {
        if (header == null
                || header.request()
                || header.boundSession() == null
                || header.messageFollowHopCount() != 0
                || sourceRid == null
                || sourceLifecycle == 0) {
            return Optional.empty();
        }
        ZLinkBackendActorRef actor = header.target().actor();
        BindingEntry entry = actorBindings.get(actor.actorId());
        if (entry == null) {
            return Optional.empty();
        }
        ActorSessionBinding binding = entry.binding();
        ZLinkServiceM6BWireCodec.BoundSessionTail tail = header.boundSession();
        if (!binding.identifies(
                        actor, sourceRid, tail.sourceSessionRid(), tail.sourceBindingGeneration())
                || binding.sessionOwnerNodeGeneration() != sourceLifecycle
                || binding.sessionOwnerId() == null
                || binding.sessionOwnerId().isEmpty()
                || binding.sessionOwnerLeaseGeneration() <= 0) {
            return Optional.empty();
        }
        return Optional.of(
                new ZLinkInternalMeshNode.PeerAuthorityFence(
                        binding.sessionOwnerNodeRid(),
                        binding.sessionOwnerNodeGeneration(),
                        binding.sessionOwnerId(),
                        binding.sessionOwnerLeaseGeneration()));
    }

    ActorSessionBinding installActorBinding(
            ActorSessionBinding candidate, ZLinkBoundSessionSequence sequence) {
        String actorId = candidate.actor().actorId();
        BindingEntry current = actorBindings.get(actorId);
        if (current != null && current.binding().equals(candidate)) {
            return null;
        }
        owner.retireOrderedActorRelays(actorId);
        actorBindings.put(actorId, new BindingEntry(candidate, sequence));
        return current == null ? null : current.binding();
    }

    @Override
    public void setRemoteSessionBindingOwner(RemoteSessionBindingOwner owner) {
        remoteSessionBindingOwner = Objects.requireNonNull(owner, "owner");
    }

    @Override
    public void setRemoteSessionBindingOwner(
            RemoteSessionBindingOwner owner, Duration callbackTimeout) {
        setRemoteSessionBindingOwner(owner);
        duplicateBindCallbackTimeout = Objects.requireNonNull(callbackTimeout, "callbackTimeout");
    }

    CompletionStage<Boolean> applyRemoteStreamBinding(
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            String sessionOwnerId,
            long sessionOwnerLeaseGeneration,
            ZLinkServiceM6BWireCodec.BoundSessionBind command,
            Consumer<ZLinkServiceM6BWireCodec.BoundSessionBindReply> reply) {
        Function<RemoteSessionBindingTransition, CompletionStage<Boolean>> transition =
                applied ->
                        acceptRemoteStreamBindingOnOwner(
                                sourceNodeRid,
                                sourceNodeGeneration,
                                sessionOwnerId,
                                sessionOwnerLeaseGeneration,
                                command,
                                reply,
                                applied);
        return remoteSessionBindingOwner.apply(this, command.actor().actor(), transition);
    }

    private CompletionStage<Boolean> acceptRemoteStreamBindingOnOwner(
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            String sessionOwnerId,
            long sessionOwnerLeaseGeneration,
            ZLinkServiceM6BWireCodec.BoundSessionBind command,
            Consumer<ZLinkServiceM6BWireCodec.BoundSessionBindReply> reply,
            RemoteSessionBindingTransition applied) {
        ZLinkServiceM6BWireCodec.ActorRouteFence route = command.actor();
        ZLinkBackendActorRef actor = route.actor();
        ActorSessionBinding candidate =
                new ActorSessionBinding(
                        sourceNodeRid,
                        sourceNodeGeneration,
                        sessionOwnerId,
                        sessionOwnerLeaseGeneration,
                        command.sessionRid(),
                        actor,
                        route.targetNodeGeneration(),
                        command.bindingGeneration(),
                        route.authorityOwnerGeneration(),
                        route.ownerLeaseGeneration(),
                        !sourceNodeRid.equals(routingId()));
        BindingEntry entry = actorBindings.get(actor.actorId());
        ActorSessionBinding current = entry == null ? null : entry.binding();
        if (!command.active()) {
            ActorSessionBinding retired =
                    admitRemoteStreamBinding(route, candidate, current, false, applied);
            reply.accept(
                    bindReply(
                            command.correlation(),
                            retired == null
                                    ? RequestResult.CONFLICT.value()
                                    : RequestResult.OK.value(),
                            FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                            retired,
                            ""));
            return CompletableFuture.completedFuture(retired != null);
        }
        if (!isAdmissibleRemoteStreamBinding(route, candidate, current)) {
            int[] unavailable =
                    ZLinkRequestFailureMapping.outgoing(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE);
            reply.accept(
                    bindReply(command.correlation(), unavailable[0], unavailable[1], null, ""));
            return CompletableFuture.completedFuture(false);
        }
        return applied.acceptBinding(
                sessionBindingIdentity(candidate),
                command.sessionRid(),
                accepted -> decideRemoteStreamBinding(route, candidate, command, reply, accepted));
    }

    private CompletionStage<Boolean> decideRemoteStreamBinding(
            ZLinkServiceM6BWireCodec.ActorRouteFence route,
            ActorSessionBinding candidate,
            ZLinkServiceM6BWireCodec.BoundSessionBind command,
            Consumer<ZLinkServiceM6BWireCodec.BoundSessionBindReply> reply,
            RemoteSessionBindingTransition applied) {
        var result = new CompletableFuture<Boolean>();
        var decided = new AtomicBoolean();
        var cancellation = new AtomicBoolean();
        var callbackCancellation = (ZLinkActorCallbackCancellation) cancellation::get;
        var incomingIdentity = sessionBindingIdentity(candidate);
        CompletionStage<Optional<String>> decision;
        try {
            decision =
                    Objects.requireNonNull(
                            applied.decideDuplicateBind(
                                    incomingIdentity,
                                    command.sessionRid(),
                                    () ->
                                            ZLinkExecutionSubmission.delayedExecutor(
                                                            duplicateBindCallbackTimeout.toNanos(),
                                                            TimeUnit.NANOSECONDS)
                                                    .execute(
                                                            () -> {
                                                                if (decided.compareAndSet(
                                                                        false, true)) {
                                                                    cancellation.set(true);
                                                                    reply.accept(
                                                                            bindReply(
                                                                                    command
                                                                                            .correlation(),
                                                                                    RequestResult
                                                                                            .TIMED_OUT
                                                                                            .value(),
                                                                                    FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                                                                                    null,
                                                                                    ""));
                                                                }
                                                            }),
                                    callbackCancellation),
                            "Duplicate-bind callback stage");
        } catch (RuntimeException error) {
            int[] internalFailure =
                    ZLinkRequestFailureMapping.outgoing(ZLinkFrameworkErrorKind.INTERNAL_FAILURE);
            reply.accept(
                    bindReply(
                            command.correlation(),
                            internalFailure[0],
                            internalFailure[1],
                            null,
                            ""));
            return CompletableFuture.completedFuture(false);
        }
        decision.whenComplete(
                (rejection, failure) -> {
                    if (!decided.compareAndSet(false, true)) {
                        result.complete(false);
                        return;
                    }
                    if (failure != null || rejection == null) {
                        reply.accept(
                                bindReply(
                                        command.correlation(),
                                        RequestResult.INTERNAL_ERROR.value(),
                                        FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                                        null,
                                        ""));
                        result.complete(false);
                        return;
                    }
                    if (rejection.isPresent() && !rejection.get().isEmpty()) {
                        String message = rejection.get();
                        if (message.getBytes(java.nio.charset.StandardCharsets.UTF_8).length
                                        > 0xffff
                                || message.indexOf('\0') >= 0) {
                            reply.accept(
                                    bindReply(
                                            command.correlation(),
                                            RequestResult.INTERNAL_ERROR.value(),
                                            FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                                            null,
                                            ""));
                        } else {
                            int[] rejected =
                                    ZLinkRequestFailureMapping.outgoing(
                                            ZLinkFrameworkErrorKind.REJECTED);
                            reply.accept(
                                    bindReply(
                                            command.correlation(),
                                            rejected[0],
                                            rejected[1],
                                            null,
                                            message));
                        }
                        result.complete(false);
                        return;
                    }
                    applied.commit(
                                    () ->
                                            commitRemoteStreamBinding(
                                                    route, candidate, command, reply, applied))
                            .whenComplete(
                                    (accepted, commitFailure) -> {
                                        if (commitFailure != null) {
                                            result.completeExceptionally(commitFailure);
                                        } else if (accepted == null) {
                                            result.complete(false);
                                        } else {
                                            applied.sessionBound(
                                                            sessionBindingIdentity(accepted),
                                                            duplicateBindCallbackTimeout)
                                                    .whenComplete(
                                                            (ignored, notificationFailure) -> {
                                                                if (notificationFailure == null)
                                                                    result.complete(true);
                                                                else
                                                                    result.completeExceptionally(
                                                                            notificationFailure);
                                                            });
                                        }
                                    });
                });
        return result;
    }

    private CompletionStage<ActorSessionBinding> commitRemoteStreamBinding(
            ZLinkServiceM6BWireCodec.ActorRouteFence route,
            ActorSessionBinding candidate,
            ZLinkServiceM6BWireCodec.BoundSessionBind command,
            Consumer<ZLinkServiceM6BWireCodec.BoundSessionBindReply> reply,
            RemoteSessionBindingTransition applied) {
        ActorSessionBinding accepted;
        ActorSessionBinding replaced;
        try {
            BindingEntry entry = actorBindings.get(route.actor().actorId());
            ActorSessionBinding current = entry == null ? null : entry.binding();
            accepted = admitRemoteStreamBinding(route, candidate, current, true, applied);
            replaced =
                    accepted == candidate
                            ? installActorBinding(accepted, new ZLinkBoundSessionSequence())
                            : null;
        } catch (RuntimeException error) {
            int[] internalFailure =
                    ZLinkRequestFailureMapping.outgoing(ZLinkFrameworkErrorKind.INTERNAL_FAILURE);
            reply.accept(
                    bindReply(
                            command.correlation(),
                            internalFailure[0],
                            internalFailure[1],
                            null,
                            ""));
            return CompletableFuture.completedFuture(null);
        }
        if (accepted == null) {
            int[] unavailable =
                    ZLinkRequestFailureMapping.outgoing(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE);
            reply.accept(
                    bindReply(command.correlation(), unavailable[0], unavailable[1], null, ""));
            return CompletableFuture.completedFuture(null);
        }
        reply.accept(
                bindReply(
                        command.correlation(),
                        RequestResult.OK.value(),
                        FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                        accepted,
                        ""));
        if (replaced != null) notifyBoundSessionReplaced(replaced);
        return CompletableFuture.completedFuture(accepted);
    }

    private static ZLinkServiceM6BWireCodec.BoundSessionBindReply bindReply(
            long correlation,
            int terminal,
            int failureCode,
            ActorSessionBinding binding,
            String rejectionMessage) {
        return new ZLinkServiceM6BWireCodec.BoundSessionBindReply(
                correlation,
                terminal,
                failureCode,
                binding == null ? 0 : binding.bindingGeneration(),
                binding == null ? 0 : binding.authorityOwnerGeneration(),
                rejectionMessage);
    }

    private static boolean samePhysicalSession(
            ActorSessionBinding left, ActorSessionBinding right) {
        return left.sameSessionOwnerEpoch(right) && left.sessionRid().equals(right.sessionRid());
    }

    private static ZLinkSessionBindingIdentity sessionBindingIdentity(ActorSessionBinding binding) {
        return new ZLinkSessionBindingIdentity(
                binding.sessionOwnerNodeRid(),
                binding.sessionOwnerNodeGeneration(),
                binding.bindingGeneration());
    }

    private ActorSessionBinding admitRemoteStreamBinding(
            ZLinkServiceM6BWireCodec.ActorRouteFence route,
            ActorSessionBinding candidate,
            ActorSessionBinding current,
            boolean active,
            RemoteSessionBindingTransition applied) {
        ZLinkBackendActorRef actor = route.actor();
        if (!routingId().equals(actor.nodeRid())
                || route.targetNodeGeneration() != owner.lifecycleGeneration()) {
            return null;
        }
        if (!active) {
            BindingEntry entry = actorBindings.get(actor.actorId());
            if (entry != null
                    && candidate.equals(entry.binding())
                    && removeActorBinding(actor.actorId(), entry)) {
                applied.retire(candidate.route());
            }
            return candidate;
        }
        if (!isAdmissibleRemoteStreamBinding(route, candidate, current)) {
            return null;
        }
        if (current != null
                && current.sameSessionOwnerEpoch(candidate)
                && samePhysicalSession(current, candidate)
                && current.bindingGeneration() == candidate.bindingGeneration()) {
            return current;
        }
        applied.bind(candidate.route());
        return candidate;
    }

    private boolean isAdmissibleRemoteStreamBinding(
            ZLinkServiceM6BWireCodec.ActorRouteFence route,
            ActorSessionBinding candidate,
            ActorSessionBinding current) {
        ZLinkBackendActorRef actor = route.actor();
        if (!routingId().equals(actor.nodeRid())
                || route.targetNodeGeneration() != owner.lifecycleGeneration()) {
            return false;
        }
        NativeActorStay stay = nativeActor(actor);
        if (stay == null
                || stay.authority().authorityOwnerGeneration()
                        != route.authorityOwnerGeneration()) {
            return false;
        }
        if (current != null
                && current.sameSessionOwnerEpoch(candidate)
                && samePhysicalSession(current, candidate)
                && current.bindingGeneration() == candidate.bindingGeneration()) return true;
        if (current != null
                && !owner.sessionFenceCurrent(
                        current.sessionOwnerNodeRid(),
                        current.sessionOwnerNodeGeneration(),
                        current.sessionOwnerId(),
                        current.sessionOwnerLeaseGeneration())) return false;
        return current == null
                || !current.sameSessionOwnerEpoch(candidate)
                || candidate.bindingGeneration() > current.bindingGeneration();
    }

    private ZLinkServiceM6BWireCodec.RetiredSessionRouteFence sessionOwnerFence(
            ActorSessionBinding binding) {
        return new ZLinkServiceM6BWireCodec.RetiredSessionRouteFence(
                binding.sessionOwnerNodeRid(),
                binding.sessionOwnerNodeGeneration(),
                binding.sessionOwnerId(),
                binding.sessionOwnerLeaseGeneration(),
                binding.sessionRid(),
                binding.bindingGeneration());
    }

    private void notifyBoundSessionReplaced(ActorSessionBinding retired) {
        ZLinkServiceM6BWireCodec.BoundSessionReplaced replacement =
                new ZLinkServiceM6BWireCodec.BoundSessionReplaced(
                        actorAuthorityFence(retired.actor()), sessionOwnerFence(retired));
        owner.sendBoundSessionReplaced(retired.sessionOwnerNodeRid(), replacement);
    }

    private ZLinkServiceM6BWireCodec.ActorRouteFence actorAuthorityFence(
            ZLinkBackendActorRef actor) {
        return new ZLinkServiceM6BWireCodec.ActorRouteFence(
                actor,
                ownerLifecycleGeneration(),
                actorAuthorityOwnerGeneration(actor),
                actorAuthorityOwnerLeaseGeneration(actor));
    }

    private long ownerLifecycleGeneration() {
        try {
            return owner.lifecycleGeneration();
        } catch (IllegalStateException notStarted) {
            return owner.bindingGenerationSeed();
        }
    }

    CompletionStage<Void> removeStreamBinding(
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            long bindingGeneration,
            ZLinkJavaStreamSocket stream) {
        return inSessionOwnerTurn(
                () -> {
                    StreamBinding current = streamBindings.get(actor.actorId());
                    if (current != null
                            && current.sessionRid().equals(sessionRid)
                            && current.actor().equals(actor)
                            && current.bindingGeneration() == bindingGeneration
                            && current.stream() == stream) {
                        streamBindings.remove(actor.actorId(), current);
                    }
                });
    }

    /**
     * Admits one Session ingress frame. The Session owner's published route must be this binding;
     * for a local Actor the Actor owner's record must be the same binding and accept the sequence.
     * A remote Actor owner applies its own record on arrival.
     */
    private IngressAdmission admitIngress(
            StreamBinding route,
            ZLinkBackendActorRef actor,
            RoutingId sessionRid,
            long bindingGeneration,
            long sessionSequence,
            ZLinkJavaStreamSocket stream) {
        if (route == null
                || !route.actor().equals(actor)
                || !route.sessionRid().equals(sessionRid)
                || route.bindingGeneration() != bindingGeneration
                || route.stream() != stream) {
            return IngressAdmission.NOT_CURRENT;
        }
        if (!routingId().equals(actor.nodeRid())) {
            return IngressAdmission.ADMITTED;
        }
        BindingEntry current = actorBindings.get(actor.actorId());
        if (current == null
                || !current.binding()
                        .identifies(actor, routingId(), sessionRid, bindingGeneration)) {
            return IngressAdmission.NOT_CURRENT;
        }
        return current.accept(sessionSequence)
                ? IngressAdmission.ADMITTED
                : IngressAdmission.STALE_SEQUENCE;
    }

    private enum IngressAdmission {
        ADMITTED,
        NOT_CURRENT,
        STALE_SEQUENCE
    }

    void setInstanceSpotActivationValidator(
            Function<ZLinkInstanceActivationRequest, CompletionStage<ZLinkAuthorityReadResult>>
                    validator) {
        instanceActivationValidator = Objects.requireNonNull(validator, "validator");
    }

    void registerInstanceSpotType(String stableType) {
        instanceSpots.register(stableType, this::createSpot);
    }

    void registerInstanceSpotType(
            String stableType, ZLinkInternalMeshNode.InstanceSpotActivationHandler handler) {
        instanceSpots.register(stableType, this::createSpot, handler);
    }

    CompletionStage<ZLinkJavaInstanceSpotRegistry.Activation> activateInstanceSpot(
            ZLinkServiceM6BWireCodec.InstanceRouteFence route, String stableType) {
        return instanceSpots.activate(route.targetSpotId(), stableType, route);
    }

    boolean closeInstanceSpot(String spotId, long generation) {
        return instanceSpots.close(spotId, generation);
    }

    ZLinkBackendSpot localSpot(String spotId) {
        return spots.get(spotId);
    }

    void registerInstanceSpotAuthority(
            String stableType, ZLinkServiceM6BWireCodec.InstanceRouteFence route) {
        Objects.requireNonNull(route, "route");
        if (!routingId().equals(route.targetNodeRid())) {
            throw new IllegalArgumentException("Instance authority target is not local");
        }
        InstanceAuthority authority = new InstanceAuthority(stableType, route);
        InstanceAuthority current =
                instanceAuthorities.putIfAbsent(route.targetSpotId(), authority);
        if (current != null && !current.equals(authority)) {
            throw new IllegalStateException(
                    "Instance Spot authority fence changed without replacement");
        }
    }

    void reconcileInstanceSpotAuthority(
            String stableType, ZLinkServiceM6BWireCodec.InstanceRouteFence route) {
        Objects.requireNonNull(route, "route");
        if (!routingId().equals(route.targetNodeRid())) {
            return;
        }
        instanceAuthorities.put(route.targetSpotId(), new InstanceAuthority(stableType, route));
    }

    void forgetInstanceSpotAuthority(ZLinkServiceM6BWireCodec.InstanceRouteFence route) {
        InstanceAuthority current = instanceAuthorities.get(route.targetSpotId());
        if (current != null && current.route().equals(route)) {
            instanceAuthorities.remove(route.targetSpotId(), current);
        }
    }

    ZLinkServiceM6BWireCodec.SpotRouteFence committedSpotForward(
            ZLinkServiceM6BWireCodec.InstanceRouteFence source) {
        return relocationSpotForwardsBySpotId.isEmpty()
                ? null
                : committedSpotForward(source.spotFence());
    }

    ZLinkServiceM6BWireCodec.SpotRouteFence committedSpotForward(
            ZLinkServiceM6BWireCodec.SpotRouteFence source) {
        return resolveSpotForward(source, true) instanceof SpotForwardLookup.Route route
                ? route.target()
                : null;
    }

    ZLinkServiceM6BWireCodec.InstanceSpotMessage readyInstanceFollow(
            ZLinkServiceM6BWireCodec.InstanceSpotFollow follow) {
        var authority = instanceAuthorities.get(follow.target().spotId());
        if (authority == null || !authority.route().spotFence().equals(follow.target())) {
            return null;
        }
        return follow.readyMessage(authority.route());
    }

    boolean enqueueStagedInstanceFollow(
            ZLinkServiceM6BWireCodec.InstanceSpotFollow follow,
            MetadataFrame metadata,
            ZLinkServiceM6AWireCodec.ApplicationPayload payload,
            Consumer<Throwable> failure) {
        var staging = relocationStagingIngressHandler;
        return staging != null
                && staging.handleInstanceSpotFollow(
                        () ->
                                owner.resolveSourceAuthority(
                                        follow.sourceNodeRid(), follow.sourceNodeGeneration()),
                        follow,
                        metadata,
                        payload,
                        failure);
    }

    boolean enqueueRemoteInstanceSpot(
            RoutingId sourceNodeRid,
            ZLinkServiceM6BWireCodec.InstanceSpotMessage header,
            MetadataFrame metadata,
            List<Message> parts,
            InstanceReply reply) {
        return enqueueRemoteInstanceSpot(
                sourceNodeRid, header, metadata, parts, null, reply, ignored -> {});
    }

    boolean enqueueRemoteInstanceSpot(
            RoutingId sourceNodeRid,
            ZLinkServiceM6BWireCodec.InstanceSpotMessage header,
            MetadataFrame metadata,
            List<Message> parts,
            String contentType,
            InstanceReply reply) {
        return enqueueRemoteInstanceSpot(
                sourceNodeRid, header, metadata, parts, contentType, reply, ignored -> {});
    }

    boolean enqueueRemoteInstanceSpot(
            RoutingId sourceNodeRid,
            ZLinkServiceM6BWireCodec.InstanceSpotMessage header,
            MetadataFrame metadata,
            List<Message> parts,
            String contentType,
            InstanceReply reply,
            Consumer<Throwable> failure) {
        ZLinkInstanceActivationRequest envelope = null;
        if (header.route() instanceof ZLinkServiceM6BWireCodec.InstanceColdActivation cold) {
            envelope = activationRequest(header, cold);
        }
        return enqueueRemoteInstanceSpot(
                sourceNodeRid, header, metadata, parts, contentType, envelope, reply, failure);
    }

    static ZLinkInstanceActivationRequest activationRequest(
            ZLinkServiceM6BWireCodec.InstanceSpotMessage header,
            ZLinkServiceM6BWireCodec.InstanceColdActivation cold) {
        return new ZLinkInstanceActivationRequest(
                cold.targetSpotId(),
                cold.stableType(),
                cold.targetMeshName(),
                cold.targetNodeRid(),
                cold.targetNodeGeneration(),
                header.request(),
                cold.deadlineUnixMs());
    }

    boolean enqueueRemoteInstanceSpot(
            RoutingId sourceNodeRid,
            ZLinkServiceM6BWireCodec.InstanceSpotMessage header,
            MetadataFrame metadata,
            List<Message> parts,
            String contentType,
            ZLinkInstanceActivationRequest envelope,
            InstanceReply reply,
            Consumer<Throwable> failure) {
        if (header.route() instanceof ZLinkServiceM6BWireCodec.InstanceColdActivation cold) {
            var received =
                    reply.progress()
                            .receiveInstance(
                                    sourceNodeRid, header, metadata, parts, reply, contentType);
            received.retainActivationMessage(header);
            dispatchInArrivalOrder(
                    cold.targetSpotId(),
                    NOTHING_TO_READ,
                    header.request(),
                    parts,
                    (ignored, refused) ->
                            (refused == null
                                            ? activateArrived(cold, envelope, received)
                                            : CompletableFuture.failedFuture(refused))
                                    .whenComplete(
                                            (activation, activationFailure) -> {
                                                if (activationFailure != null) {
                                                    try {
                                                        var cause =
                                                                ZLinkJavaRawMeshNode.unwrap(
                                                                        activationFailure);
                                                        if (header.request()
                                                                && cause
                                                                        instanceof
                                                                        ZLinkObjectCreationDeadline
                                                                                        .ApplicationFailure
                                                                                app) {
                                                            var original = app.getCause();
                                                            var kind =
                                                                    original
                                                                                    instanceof
                                                                                    ZLinkFrameworkException
                                                                                            framework
                                                                            ? framework.kind()
                                                                            : ZLinkFrameworkErrorKind
                                                                                    .INTERNAL_FAILURE;
                                                            reply.accept(
                                                                    ZLinkFrameworkErrorReply.create(
                                                                            ZLinkChannelEnvelope
                                                                                    .tryDecodeHeader(
                                                                                            parts,
                                                                                            false),
                                                                            kind,
                                                                            ZLinkFrameworkErrorReply
                                                                                    .remoteErrorMessage(
                                                                                            original),
                                                                            Map.of()));
                                                        } else {
                                                            failure.accept(activationFailure);
                                                        }
                                                    } finally {
                                                        received.close();
                                                    }
                                                }
                                            }));
            return true;
        }
        var route = (ZLinkServiceM6BWireCodec.InstanceRouteFence) header.route();
        ZLinkInternalSpotNode.SpotAdmissionResolver resolver = spotAdmissionResolver;
        boolean unread = resolver == null;
        if (unread && readyAuthority(route, header.followed()) == null) return false;
        CompletableFuture<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>> read =
                unread
                        ? NOTHING_TO_READ
                        : resolver.resolve(
                                        route.targetSpotId(),
                                        route.authorityOwnerGeneration(),
                                        header.instanceIntent(),
                                        false,
                                        route)
                                .thenCompose(
                                        rejection -> {
                                            if (rejection == null) {
                                                return owner.resolveSourceAuthority(
                                                        sourceNodeRid,
                                                        header.sourceNodeGeneration());
                                            }
                                            if (!header.request()
                                                    && ZLinkFrameworkErrorOrigin
                                                            .isOwnerFenceRefusal(rejection)) {
                                                return owner.resolveSourceAuthority(
                                                                sourceNodeRid,
                                                                header.sourceNodeGeneration())
                                                        .thenCompose(
                                                                source ->
                                                                        CompletableFuture
                                                                                .<Optional<
                                                                                                ZLinkInternalMeshNode
                                                                                                        .PeerAuthorityFence>>
                                                                                        failedFuture(
                                                                                                source
                                                                                                                .isPresent()
                                                                                                        ? new OwnerFenceAfterSenderCheck(
                                                                                                                rejection)
                                                                                                        : rejection));
                                            }
                                            return CompletableFuture
                                                    .<Optional<
                                                                    ZLinkInternalMeshNode
                                                                            .PeerAuthorityFence>>
                                                            failedFuture(rejection);
                                        })
                                .toCompletableFuture();
        dispatchInArrivalOrder(
                route.targetSpotId(),
                read,
                header.request(),
                parts,
                (source, readFailure) -> {
                    Throwable refusal;
                    if (readFailure != null) {
                        Throwable cause = ZLinkJavaRawMeshNode.unwrap(readFailure);
                        if (cause instanceof OwnerFenceAfterSenderCheck verified) {
                            handleInstanceAdmissionFailure(
                                    header,
                                    metadata,
                                    parts,
                                    () -> ZLinkFrameworkMultipartView.closeAll(parts),
                                    () -> {},
                                    failure,
                                    verified.refusal,
                                    true,
                                    true);
                            return;
                        }
                        refusal = cause;
                    } else {
                        var authority = readyAuthority(route, header.followed());
                        if (authority != null && (unread || source.isPresent())) {
                            try {
                                admitReadyInstanceSpot(
                                        authority,
                                        sourceNodeRid,
                                        header,
                                        metadata,
                                        parts,
                                        contentType,
                                        reply,
                                        failure,
                                        source.orElse(null));
                                return;
                            } catch (RuntimeException | Error admissionFailure) {
                                refusal = admissionFailure;
                            }
                        } else {
                            refusal =
                                    ZLinkFrameworkErrorOrigin.ownerFenceRefusal(
                                            "Spot owner fence has changed: "
                                                    + route.targetSpotId());
                            if (authority == null && (unread || source.isPresent())) {
                                handleInstanceAdmissionFailure(
                                        header,
                                        metadata,
                                        parts,
                                        () -> ZLinkFrameworkMultipartView.closeAll(parts),
                                        () -> {},
                                        failure,
                                        refusal,
                                        true,
                                        true);
                                return;
                            }
                        }
                    }
                    ZLinkFrameworkMultipartView.closeAll(parts);
                    failure.accept(refusal);
                });
        return true;
    }

    /**
     * Runs the messages of one Instance Spot on the application lane in their arrival order, in
     * whatever order their reads end (00-foundation/04-interaction-model §4). Messages that start
     * or join the activation use the same line as the ones for the Ready Spot.
     */
    private void dispatchInArrivalOrder(
            String spotId,
            CompletableFuture<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>> read,
            boolean request,
            List<Message> parts,
            BiConsumer<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>, Throwable> message) {
        var order = owner.instanceSpotIngressOrder;
        var place = order.arrive(spotId, false, read);
        long waitDeadline = owner.limitWait(place, read, request, parts);
        if (place == null) {
            dispatchArrived(owner.applicationDispatch, read, message);
            return;
        }
        // The message keeps its permit while it waits. Asking for a new one could let a later
        // message pass it.
        var applicationJob = ZLinkApplicationJobContext.transferToQueuedJob();
        var dispatch = order.leaving(place, owner.applicationDispatch);
        var arrived =
                request
                        ? (BiConsumer<
                                        Optional<ZLinkInternalMeshNode.PeerAuthorityFence>,
                                        Throwable>)
                                (source, refused) -> {
                                    if (refused == null && owner.waitExpired(waitDeadline)) {
                                        message.accept(
                                                Optional.empty(),
                                                ZLinkJavaRawMeshNode.waitDeadlineExceeded());
                                        return;
                                    }
                                    message.accept(source, refused);
                                }
                        : message;
        place.accepted()
                .whenComplete(
                        (ignored, refused) -> {
                            try (var scope =
                                    ZLinkApplicationJobContext.enterQueued(applicationJob)) {
                                dispatchArrived(dispatch, place.accepted(), arrived);
                            } finally {
                                if (applicationJob != null) applicationJob.close();
                            }
                        });
    }

    private static void dispatchArrived(
            Executor dispatch,
            CompletableFuture<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>> read,
            BiConsumer<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>, Throwable> message) {
        try {
            dispatch.execute(() -> read.whenComplete(message));
        } catch (RuntimeException refused) {
            message.accept(Optional.empty(), refused);
        }
    }

    /**
     * Claims the arrived message's place in the activation (06-spot-address-messaging §4.2). Only
     * the message that starts the activation reads the Location Store. A request can expire while
     * it waits behind the read of an earlier message, so its deadline is checked here.
     */
    private CompletionStage<ZLinkJavaInstanceSpotRegistry.Activation> activateArrived(
            ZLinkServiceM6BWireCodec.InstanceColdActivation cold,
            ZLinkInstanceActivationRequest envelope,
            ZLinkBackendReceived received) {
        try {
            var expired = instanceSpots.expiryRefusal(envelope);
            if (expired != null) return CompletableFuture.failedFuture(expired);
            return instanceSpots.activate(
                    cold.targetSpotId(),
                    cold.stableType(),
                    cold.deadlineUnixMs(),
                    () -> instanceActivationValidator.apply(envelope),
                    authority ->
                            instanceSpots
                                    .reserve(envelope, authority)
                                    .thenApply(
                                            route -> {
                                                reconcileInstanceSpotAuthority(
                                                        cold.stableType(), route);
                                                return route;
                                            }),
                    (spot, admission) ->
                            ((ZLinkJavaRawSpot) spot).enqueueRoute(received, admission),
                    pendingActivationBytes(received),
                    envelope.request(),
                    received);
        } catch (RuntimeException | Error failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private InstanceAuthority readyAuthority(
            ZLinkServiceM6BWireCodec.InstanceRouteFence route, boolean followed) {
        InstanceAuthority authority = instanceAuthorities.get(route.targetSpotId());
        return authority == null
                        || followed && !authority.route().spotFence().equals(route.spotFence())
                ? null
                : authority;
    }

    private void admitReadyInstanceSpot(
            InstanceAuthority authority,
            RoutingId sourceNodeRid,
            ZLinkServiceM6BWireCodec.InstanceSpotMessage header,
            MetadataFrame metadata,
            List<Message> parts,
            String contentType,
            InstanceReply reply,
            Consumer<Throwable> failure,
            ZLinkInternalMeshNode.PeerAuthorityFence sourceAuthority) {
        var route = (ZLinkServiceM6BWireCodec.InstanceRouteFence) header.route();
        ZLinkBackendReceived received =
                sourceAuthority == null
                        ? reply.progress()
                                .receiveInstance(
                                        sourceNodeRid, header, metadata, parts, reply, contentType)
                        : reply.progress()
                                .receiveInstance(
                                        sourceNodeRid,
                                        header,
                                        metadata,
                                        parts,
                                        reply,
                                        contentType,
                                        () ->
                                                owner.encodeAcceptedInstanceSpot(
                                                        sourceAuthority,
                                                        header,
                                                        route,
                                                        metadata,
                                                        parts),
                                        (int)
                                                Math.min(
                                                        Integer.MAX_VALUE,
                                                        ZLinkReceiveBatchBudget.bytesOf(
                                                                parts,
                                                                metadata.getSerializedSize(),
                                                                ZLinkServiceFrozenRecordCodec
                                                                        .instanceAcceptedRecordOverhead(
                                                                                route))));
        if (header.instanceIntent()) received.retainActivationMessage(header);
        CompletionStage<Void> retained;
        CompletionStage<ZLinkJavaInstanceSpotRegistry.Activation> activation;
        try {
            retained =
                    instanceSpots.admitExisting(
                            authority.stableType(),
                            authority.route(),
                            header,
                            received,
                            current -> {
                                var staging = relocationStagingIngressHandler;
                                return staging != null
                                        && sourceAuthority != null
                                        && staging.handleReadyInstanceSpot(
                                                sourceAuthority,
                                                current,
                                                () ->
                                                        owner.encodeAcceptedInstanceSpot(
                                                                sourceAuthority,
                                                                header,
                                                                current,
                                                                metadata,
                                                                parts),
                                                header.request() ? reply : null,
                                                failure,
                                                received::close,
                                                reply.progress()::peerAdmitted);
                            });
            if (retained != null) {
                retained.whenComplete(
                        (ignored, retainedFailure) -> {
                            if (retainedFailure != null) {
                                handleInstanceAdmissionFailure(
                                        header,
                                        metadata,
                                        received,
                                        failure,
                                        retainedFailure,
                                        false);
                            }
                        });
                return;
            }
            // The Spot is not registered yet. As a cold message does, this one enters the queue in
            // the activation, before the queue opens.
            if (received.activationMessage().isEmpty()) received.retainActivationMessage(header);
            activation =
                    instanceSpots.activate(
                            route.targetSpotId(),
                            authority.stableType(),
                            authority.route(),
                            Long.MAX_VALUE,
                            (spot, admission) ->
                                    ((ZLinkJavaRawSpot) spot).enqueueRoute(received, admission));
        } catch (RuntimeException | Error admissionFailure) {
            received.close();
            failure.accept(admissionFailure);
            return;
        }
        activation.whenComplete(
                (ignored, activationFailure) -> {
                    if (activationFailure != null) {
                        handleInstanceAdmissionFailure(
                                header, metadata, received, failure, activationFailure, true);
                    }
                });
    }

    private void handleInstanceAdmissionFailure(
            ZLinkServiceM6BWireCodec.InstanceSpotMessage header,
            MetadataFrame metadata,
            ZLinkBackendReceived received,
            Consumer<Throwable> failure,
            Throwable admissionFailure,
            boolean closeOnOtherFailure) {
        handleInstanceAdmissionFailure(
                header,
                metadata,
                received.parts(),
                received::close,
                received.closeAction(),
                failure,
                admissionFailure,
                closeOnOtherFailure,
                ZLinkRelocatedOwnerFailure.matches(admissionFailure));
    }

    private void handleInstanceAdmissionFailure(
            ZLinkServiceM6BWireCodec.InstanceSpotMessage header,
            MetadataFrame metadata,
            List<Message> parts,
            Runnable closeReceived,
            Runnable closeAction,
            Consumer<Throwable> failure,
            Throwable admissionFailure,
            boolean closeOnOtherFailure,
            boolean tryForward) {
        if (tryForward) {
            try {
                boolean forwarded =
                        owner.forwardCommittedInstanceFollow(header, metadata, parts, null);
                if (forwarded) {
                    closeAction.run();
                    return;
                }
                closeReceived.run();
            } catch (RuntimeException | Error redirectFailure) {
                closeAction.run();
                failure.accept(redirectFailure);
                return;
            }
            failure.accept(admissionFailure);
            return;
        }
        if (closeOnOtherFailure) {
            closeReceived.run();
        }
        failure.accept(admissionFailure);
    }

    private CompletionStage<Void> dispatchLocalOrdinaryActor(
            ZLinkServiceM6BWireCodec.ActorRouteFence target,
            List<Message> parts,
            long requestId,
            CompletableFuture<Void> requestAdmission,
            UUID operationId) {
        var source = owner.localAuthorityFence();
        if (source == null) {
            return CompletableFuture.failedFuture(
                    new ZlinkSubmitException(SubmitResult.NOT_CONNECTED));
        }
        var header =
                operationId == null
                        ? owner.localActorMessage(target, routingId(), null, 0, 0, requestId)
                        : owner.localActorMessage(target, null, 0, 0, requestId, operationId);
        WireRecord acceptedRecord = owner.encodeLocalActorAccepted(header, parts);
        List<Message> copied = ZLinkJavaRawSpot.copy(parts);
        CompletionStage<Void> dispatched;
        try {
            dispatched =
                    dispatchActorIngress(
                            source,
                            header,
                            () -> acceptedRecord,
                            copied,
                            ZLinkChannelContentTypeFrame.decode(parts),
                            null,
                            requestId == 0
                                    ? null
                                    : replies -> {
                                        var request = actorRequests.remove(requestId);
                                        if (request != null) request.reply().complete(replies);
                                        else replies.forEach(Message::close);
                                    },
                            failure -> {
                                boolean rejectedBeforeAdmission =
                                        requestAdmission != null
                                                && requestAdmission.completeExceptionally(failure);
                                if (requestId == 0
                                        && !rejectedBeforeAdmission
                                        && (requestAdmission == null
                                                || !requestAdmission.isCompletedExceptionally())) {
                                    ZLinkTelemetryOwner.log(
                                            owner.telemetryHost,
                                            LOGGER,
                                            Level.WARNING,
                                            () -> "actor message follow relay failed",
                                            failure);
                                }
                                var request = actorRequests.remove(requestId);
                                if (request != null) request.reply().completeExceptionally(failure);
                            },
                            null,
                            requestAdmission,
                            requestId);
        } catch (RuntimeException failure) {
            copied.forEach(Message::close);
            throw failure;
        }
        if (dispatched == null) copied.forEach(Message::close);
        return dispatched;
    }

    private CompletionStage<Void> dispatchLocalActor(
            ZLinkBackendActorRef actor,
            List<Message> parts,
            long requestId,
            int flags,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid) {
        return dispatchLocalActor(
                actor, parts, requestId, flags, sourceNodeRid, sourceSessionRid, 0, 0, null);
    }

    private static CompletableFuture<Void> localRelayTerminal(
            AtomicReference<CompletableFuture<Void>> terminal) {
        var existing = terminal.get();
        if (existing != null) return existing;
        var created = new CompletableFuture<Void>();
        return terminal.compareAndSet(null, created) ? created : terminal.get();
    }

    private CompletionStage<Void> dispatchLocalActor(
            ZLinkBackendActorRef actor,
            List<Message> parts,
            long requestId,
            int flags,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            long sourceBindingGeneration,
            long sourceSessionSequence,
            CompletableFuture<Void> requestAdmission) {
        return dispatchLocalActor(
                actor,
                parts,
                requestId,
                flags,
                sourceNodeRid,
                sourceSessionRid,
                sourceBindingGeneration,
                sourceSessionSequence,
                requestAdmission,
                UUID.randomUUID());
    }

    private CompletionStage<Void> dispatchLocalActor(
            ZLinkBackendActorRef actor,
            List<Message> parts,
            long requestId,
            int flags,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            long sourceBindingGeneration,
            long sourceSessionSequence,
            CompletableFuture<Void> requestAdmission,
            UUID operationId) {
        if (actor == null) return null;
        ZLinkInternalSpotNode.MessageFollowRelayHandler relay = messageFollowRelayHandler;
        if (relay != null && relay.hasSource(actor.actorId())) {
            return dispatchLocalActorFollowing(
                    actor,
                    parts,
                    requestId,
                    flags,
                    sourceNodeRid,
                    sourceSessionRid,
                    sourceBindingGeneration,
                    sourceSessionSequence,
                    requestAdmission,
                    relay,
                    operationId);
        }
        NativeActorStay current = nativeActor(actor);
        ZLinkBackendActorRef currentActor = current == null ? null : current.actor();
        ZLinkJavaRawSpot target = current == null ? null : spots.get(current.spotId());
        if (currentActor == null || target == null) return null;
        List<Message> copied = ZLinkJavaRawSpot.copy(parts);
        String contentType = ZLinkChannelContentTypeFrame.decode(parts);
        var header =
                owner.localActorMessage(
                        currentActor,
                        sourceNodeRid,
                        sourceSessionRid,
                        sourceBindingGeneration,
                        sourceSessionSequence,
                        requestId,
                        operationId);
        WireRecord acceptedRecord = owner.encodeLocalActorAccepted(header, parts);
        return enqueueLocalActorMessages(
                currentActor,
                target,
                copied,
                acceptedRecord,
                contentType,
                requestId,
                flags,
                sourceNodeRid,
                sourceSessionRid,
                requestAdmission);
    }

    private CompletionStage<Void> dispatchLocalActorFollowing(
            ZLinkBackendActorRef actor,
            List<Message> parts,
            long requestId,
            int flags,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            long sourceBindingGeneration,
            long sourceSessionSequence,
            CompletableFuture<Void> requestAdmission,
            ZLinkInternalSpotNode.MessageFollowRelayHandler relay,
            UUID operationId) {
        List<Message> copied = ZLinkJavaRawSpot.copy(parts);
        String contentType = ZLinkChannelContentTypeFrame.decode(parts);
        var header =
                owner.localActorMessage(
                        actor,
                        sourceNodeRid,
                        sourceSessionRid,
                        sourceBindingGeneration,
                        sourceSessionSequence,
                        requestId,
                        operationId);
        WireRecord acceptedRecord = owner.encodeLocalActorAccepted(header, parts);
        if (header != null) {
            var terminal = new AtomicReference<CompletableFuture<Void>>();
            if (tryRelayActor(
                    relay,
                    sourceNodeRid,
                    owner.lifecycleGeneration(),
                    header,
                    acceptedRecord,
                    copied,
                    contentType,
                    replies -> {
                        var request = actorRequests.remove(requestId);
                        if (request != null) request.reply().complete(replies);
                        else replies.forEach(Message::close);
                    },
                    failure -> {
                        localRelayTerminal(terminal).completeExceptionally(failure);
                        boolean rejectedBeforeAdmission =
                                requestAdmission != null
                                        && requestAdmission.completeExceptionally(failure);
                        if (requestId == 0
                                && !rejectedBeforeAdmission
                                && (requestAdmission == null
                                        || !requestAdmission.isCompletedExceptionally())) {
                            ZLinkTelemetryOwner.log(
                                    owner.telemetryHost,
                                    LOGGER,
                                    Level.WARNING,
                                    () -> "actor message follow relay failed",
                                    failure);
                        }
                    },
                    () -> {
                        copied.forEach(Message::close);
                        localRelayTerminal(terminal).complete(null);
                    })) {
                // The follower owns the local relay queue. Its later terminal cannot
                // revoke admission (submit-and-completion §4); pre-admission failure can.
                if (requestAdmission != null) {
                    requestAdmission.complete(null);
                }
                return localRelayTerminal(terminal);
            }
        }
        NativeActorStay current = nativeActor(actor);
        ZLinkBackendActorRef currentActor = current == null ? null : current.actor();
        ZLinkJavaRawSpot target = current == null ? null : spots.get(current.spotId());
        if (currentActor == null || target == null) {
            copied.forEach(Message::close);
            return null;
        }
        return enqueueLocalActorMessages(
                currentActor,
                target,
                copied,
                acceptedRecord,
                contentType,
                requestId,
                flags,
                sourceNodeRid,
                sourceSessionRid,
                requestAdmission);
    }

    private CompletionStage<Void> enqueueLocalActorMessages(
            ZLinkBackendActorRef currentActor,
            ZLinkJavaRawSpot target,
            List<Message> copied,
            WireRecord acceptedRecord,
            String contentType,
            long requestId,
            int flags,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            CompletableFuture<Void> requestAdmission) {
        List<ZLinkBackendActorReceived> messages = new ArrayList<>(copied.size());
        for (int index = 0; index < copied.size(); index++) {
            messages.add(
                    new ZLinkBackendActorReceived(
                            currentActor,
                            sourceNodeRid,
                            sourceSessionRid,
                            Optional.empty(),
                            requestId,
                            flags,
                            copied.get(index),
                            index + 1 < copied.size(),
                            index == 0 ? acceptedRecord : null,
                            contentType));
        }
        var local = requestId == 0 ? null : actorRequests.get(requestId);
        if (local != null && !messages.isEmpty())
            messages.getFirst().attachLocalRequestDeadline(local.deadline());
        return target.enqueueActor(messages, requestAdmission);
    }

    private boolean isCurrentActor(ZLinkBackendActorRef actor) {
        return nativeActor(actor) != null;
    }

    boolean isCurrentBoundActor(ZLinkBackendActorRef actor) {
        return isCurrentActor(actor);
    }

    private record StreamBinding(
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            long bindingGeneration,
            long authorityOwnerGeneration,
            long targetNodeGeneration,
            int actorSlot,
            int udpGeneration,
            ZLinkJavaStreamSocket stream) {}

    /**
     * One Actor's current bound Session, kept by the Actor owner. {@code remote} pushes travel as
     * command 36 to the Session owner; otherwise this node's published Session route carries them.
     */
    record ActorSessionBinding(
            RoutingId sessionOwnerNodeRid,
            long sessionOwnerNodeGeneration,
            String sessionOwnerId,
            long sessionOwnerLeaseGeneration,
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            long targetNodeGeneration,
            long bindingGeneration,
            long authorityOwnerGeneration,
            long actorOwnerLeaseGeneration,
            boolean remote) {
        boolean identifies(
                ZLinkBackendActorRef actor,
                RoutingId sessionOwnerNodeRid,
                RoutingId sessionRid,
                long bindingGeneration) {
            return this.sessionOwnerNodeRid.equals(sessionOwnerNodeRid)
                    && identifies(actor, sessionRid, bindingGeneration);
        }

        boolean identifies(
                ZLinkBackendActorRef actor, RoutingId sessionRid, long bindingGeneration) {
            return this.actor.equals(actor)
                    && this.sessionRid.equals(sessionRid)
                    && this.bindingGeneration == bindingGeneration;
        }

        boolean matchesSessionLeaseCopy(ActorSessionBinding other) {
            return sameSessionOwnerEpoch(other)
                    && sessionOwnerId.equals(other.sessionOwnerId)
                    && identifies(
                            other.actor,
                            other.sessionOwnerNodeRid,
                            other.sessionRid,
                            other.bindingGeneration);
        }

        ActorSessionBinding withActorLease(long lease) {
            return new ActorSessionBinding(
                    sessionOwnerNodeRid,
                    sessionOwnerNodeGeneration,
                    sessionOwnerId,
                    sessionOwnerLeaseGeneration,
                    sessionRid,
                    actor,
                    targetNodeGeneration,
                    bindingGeneration,
                    authorityOwnerGeneration,
                    lease,
                    remote);
        }

        ActorSessionBinding withSessionLease(long lease) {
            return new ActorSessionBinding(
                    sessionOwnerNodeRid,
                    sessionOwnerNodeGeneration,
                    sessionOwnerId,
                    lease,
                    sessionRid,
                    actor,
                    targetNodeGeneration,
                    bindingGeneration,
                    authorityOwnerGeneration,
                    actorOwnerLeaseGeneration,
                    remote);
        }

        BoundSessionRoute route() {
            return new BoundSessionRoute(
                    sessionOwnerNodeRid,
                    sessionOwnerNodeGeneration,
                    sessionOwnerId,
                    sessionOwnerLeaseGeneration,
                    sessionRid,
                    bindingGeneration);
        }

        // Session-Actor binding §4: the binding identity uses the Session owner RID and
        // lifecycle generation only; owner ID and lease generation are command fence values.
        boolean sameSessionOwnerEpoch(ActorSessionBinding other) {
            return sessionOwnerNodeRid.equals(other.sessionOwnerNodeRid)
                    && sessionOwnerNodeGeneration == other.sessionOwnerNodeGeneration;
        }
    }

    /** The Actor's current binding and the last Session sequence accepted for that binding. */
    private record BindingEntry(ActorSessionBinding binding, ZLinkBoundSessionSequence sequence) {
        boolean accept(long value) {
            return sequence.accept(value);
        }
    }

    private record InstanceAuthority(
            String stableType, ZLinkServiceM6BWireCodec.InstanceRouteFence route) {
        private InstanceAuthority {
            if (stableType == null || stableType.isBlank()) {
                throw new IllegalArgumentException("Instance Spot stable type is required");
            }
        }
    }

    private record SpotAuthorityKey(RoutingId nodeRid, String spotId, long objectGeneration) {}

    void requireSubscriptionChannel(String channelName) {
        if (!owner.channelWeights().containsKey(channelName)) {
            throw new systems.zlink.framework.errors.ZLinkConfigurationException(
                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    "SPOT does not participate in subscription channel: " + channelName);
        }
    }

    boolean publish(
            ZLinkJavaRawSpot source,
            String channelName,
            String topic,
            MetadataFrame metadata,
            List<Message> parts) {
        owner.publishLogicalMulticast(source, channelName, topic, metadata, parts);
        return true;
    }

    CompletionStage<Void> publishAsync(
            ZLinkJavaRawSpot source,
            String channelName,
            String topic,
            MetadataFrame metadata,
            List<Message> parts) {
        return owner.publishLogicalMulticast(source, channelName, topic, metadata, parts);
    }

    /** Posts a local publication to every local Spot subscribed to its topic. */
    void enqueueLogicalMulticast(
            String channelName,
            String topic,
            RoutingId sourceNodeRid,
            MetadataFrame metadata,
            String contentType,
            List<Message> parts) {
        var subscription = new ZLinkBackendSubscription(channelName, topic);
        for (ZLinkJavaRawSpot target : spots.values()) {
            if (target.accepts(subscription)) {
                enqueueLogicalMulticast(
                        target, channelName, topic, sourceNodeRid, metadata, contentType, parts);
            }
        }
    }

    /** The local Spots a received Logical Multicast fans out to, in the order they are posted. */
    List<ZLinkJavaRawSpot> logicalMulticastTargets(String channelName, String topic) {
        List<ZLinkJavaRawSpot> targets = new ArrayList<>();
        var subscription = new ZLinkBackendSubscription(channelName, topic);
        for (ZLinkJavaRawSpot target : spots.values()) {
            if (target.accepts(subscription)) {
                targets.add(target);
            }
        }
        return targets;
    }

    /**
     * Offers a publish to the relocation that opens the Spot on this node, whose backlog runs first
     * (relocation flow §4.4).
     */
    boolean holdPublishForRelocation(ZLinkJavaRawSpot target, ZLinkBackendTopicMessage message) {
        var staging = relocationStagingIngressHandler;
        boolean held = true;
        try {
            held =
                    staging != null
                            && staging.handlePublish(
                                    target.spotId(),
                                    message.routingId().orElse(null),
                                    () -> acceptedPublishRecord(message));
        } finally {
            if (held) message.parts().forEach(Message::close);
        }
        return held;
    }

    WireRecord acceptedPublishRecord(ZLinkBackendTopicMessage message) {
        return ZLinkServiceFrozenRecordCodec.encodePublish(
                owner.localAuthorityFence(),
                message.channelName(),
                message.topic(),
                message.applicationMetadata(),
                ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(message.parts()));
    }

    /** Posts one Logical Multicast child to one Spot with its own copy of the payload. */
    static void enqueueLogicalMulticast(
            ZLinkJavaRawSpot target,
            String channelName,
            String topic,
            RoutingId sourceNodeRid,
            MetadataFrame metadata,
            String contentType,
            List<Message> parts) {
        var message =
                new ZLinkBackendTopicMessage(
                        Optional.of(sourceNodeRid),
                        channelName,
                        topic,
                        metadata,
                        ZLinkJavaRawSpot.copy(parts),
                        contentType);
        if (!target.holdPublishForRelocation(message)) target.enqueueTopic(message);
    }

    CompletionStage<Void> sendToSpot(
            ZLinkJavaRawSpot source,
            RoutingId targetNodeRid,
            String targetSpotId,
            long targetGeneration,
            long targetNodeGeneration,
            MetadataFrame metadata,
            List<Message> parts) {
        if (!routingId().equals(targetNodeRid)) {
            return owner.sendSpot(
                    source.spotId(),
                    targetNodeRid,
                    targetSpotId,
                    targetGeneration,
                    targetNodeGeneration,
                    metadata,
                    parts);
        }
        var place = arriveLocally(targetSpotId);
        return place == null
                ? sendToLocalSpot(
                        source, targetNodeRid, targetSpotId, targetGeneration, metadata, parts)
                : inArrivalOrder(
                        place,
                        parts,
                        waiting ->
                                sendToLocalSpot(
                                        source,
                                        targetNodeRid,
                                        targetSpotId,
                                        targetGeneration,
                                        metadata,
                                        waiting));
    }

    /**
     * Takes a place behind the messages for the User Spot that arrived earlier and still wait
     * (06-spot-address-messaging §5). A message of this host reads nothing itself, so it usually
     * continues at once.
     */
    private ZLinkIngressOrder.Place<Optional<ZLinkJavaRawMeshNode.AcceptedAuthorities>>
            arriveLocally(String spotId) {
        return owner.spotIngressOrder.arrive(spotId, false, NO_AUTHORITIES_TO_READ);
    }

    private <T> CompletionStage<T> inArrivalOrder(
            ZLinkIngressOrder.Place<Optional<ZLinkJavaRawMeshNode.AcceptedAuthorities>> place,
            List<Message> parts,
            Function<List<Message>, CompletionStage<T>> admit) {
        var waiting = ZLinkJavaRawSpot.copy(parts);
        var applicationJob = ZLinkApplicationJobContext.transferToQueuedJob();
        return place.accepted()
                .handleAsync(
                        (ignored, refused) -> {
                            try (var scope =
                                    ZLinkApplicationJobContext.enterQueued(applicationJob)) {
                                return refused == null
                                        ? admit.apply(waiting)
                                        : CompletableFuture.<T>failedFuture(refused);
                            }
                        },
                        owner.spotIngressOrder.leaving(place, owner.applicationDispatch))
                .whenComplete(
                        (ignored, refused) -> {
                            if (applicationJob != null) applicationJob.close();
                        })
                .thenCompose(Function.identity())
                .whenComplete((ignored, failure) -> Message.closeAll(waiting));
    }

    private CompletionStage<Void> sendToLocalSpot(
            ZLinkJavaRawSpot source,
            RoutingId targetNodeRid,
            String targetSpotId,
            long targetGeneration,
            MetadataFrame metadata,
            List<Message> parts) {
        var header = owner.localSpotMessage(source.spotId(), targetSpotId, targetGeneration, null);
        ZLinkJavaRawSpot target = localSpot(targetNodeRid, targetSpotId, targetGeneration);
        if (target == null) {
            return forwardOrResolveLocalSpotSend(header, targetSpotId, metadata, parts);
        }
        WireRecord acceptedRecord =
                header == null ? null : owner.encodeLocalSpotAccepted(header, metadata, parts);
        var localReceived =
                new systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived(
                        systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult
                                .OK,
                        Optional.of(routingId()),
                        Optional.of(source.spotId()),
                        Optional.empty(),
                        metadata,
                        acceptedRecord,
                        ZLinkJavaRawSpot.copy(parts),
                        null,
                        () -> {},
                        ZLinkChannelContentTypeFrame.decode(parts));
        return enqueueLocalSpot(target, false, localReceived, null)
                .exceptionallyCompose(
                        failure ->
                                ZLinkRelocatedOwnerFailure.matches(failure)
                                        ? forwardOrResolveLocalSpotSend(
                                                header,
                                                targetSpotId,
                                                metadata,
                                                localReceived.parts())
                                        : CompletableFuture.failedFuture(failure));
    }

    private CompletionStage<Void> forwardOrResolveLocalSpotSend(
            ZLinkServiceM6BWireCodec.SpotMessage header,
            String targetSpotId,
            MetadataFrame metadata,
            List<Message> parts) {
        CompletableFuture<Void> completion = new CompletableFuture<>();
        if (tryForwardSpot(
                header,
                metadata,
                parts,
                null,
                completion::completeExceptionally,
                () -> {},
                () -> completion.complete(null),
                null)) {
            return completion;
        }
        Message.closeAll(parts);
        ZLinkInternalSpotNode.SpotAdmissionResolver resolver = spotAdmissionResolver;
        return resolver == null
                ? CompletableFuture.failedFuture(new ZlinkSubmitException(SubmitResult.NOT_FOUND))
                : resolver.resolve(targetSpotId, 0, false, false, null)
                        .thenCompose(CompletableFuture::failedFuture);
    }

    private static CompletionStage<Void> enqueueLocalSpot(
            ZLinkJavaRawSpot target,
            boolean awaitHandlerCompletion,
            ZLinkBackendReceived received,
            CompletableFuture<Void> requestAdmission) {
        CompletableFuture<Void> admission = new CompletableFuture<>();
        ZLinkRequestStages.forwardAdmission(requestAdmission, admission);
        CompletionStage<Void> dispatched;
        try {
            dispatched = target.enqueueRoute(received, admission);
        } catch (RuntimeException | Error failure) {
            received.close();
            admission.completeExceptionally(failure);
            dispatched = CompletableFuture.failedFuture(failure);
        }
        return awaitHandlerCompletion ? dispatched : admission;
    }

    CompletionStage<ZLinkBackendReceived> requestToSpot(
            ZLinkJavaRawSpot source,
            RoutingId targetNodeRid,
            String targetSpotId,
            long targetGeneration,
            long targetNodeGeneration,
            MetadataFrame metadata,
            List<Message> parts,
            ZLinkServiceOperationRegistry operations,
            ZLinkServiceOperationRegistry.Operation<?> operation,
            Function<ZLinkBackendReceived, ?> replyDecoder,
            CompletableFuture<Void> requestAdmission) {
        if (!routingId().equals(targetNodeRid)) {
            return owner.requestSpot(
                    source.spotId(),
                    targetNodeRid,
                    targetSpotId,
                    targetGeneration,
                    targetNodeGeneration,
                    metadata,
                    parts,
                    operations,
                    operation,
                    replyDecoder,
                    requestAdmission);
        }
        var place = arriveLocally(targetSpotId);
        if (place == null)
            return requestToLocalSpot(
                    source,
                    targetNodeRid,
                    targetSpotId,
                    targetGeneration,
                    targetNodeGeneration,
                    metadata,
                    parts,
                    operations,
                    operation,
                    replyDecoder,
                    requestAdmission);
        // The caller waits on this host, so the end of its operation ends the wait.
        operation
                .completion()
                .whenComplete(
                        (reply, ended) -> {
                            if (ended != null) place.accepted().completeExceptionally(ended);
                        });
        return inArrivalOrder(
                        place,
                        parts,
                        waiting -> {
                            var ended = operation.completion();
                            // The registry ends a request before the completion hears of it.
                            if (ended.isDone() || !operations.isPending(operation.id()))
                                return ended.handle(
                                                (reply, failure) ->
                                                        failure != null
                                                                ? ZLinkJavaRawMeshNode.unwrap(
                                                                        failure)
                                                                : ZLinkJavaRawMeshNode
                                                                        .waitDeadlineExceeded())
                                        .thenCompose(CompletableFuture::failedFuture);
                            if (operations.remainingTimeout(operation.id()).isZero())
                                return CompletableFuture.failedFuture(
                                        ZLinkJavaRawMeshNode.waitDeadlineExceeded());
                            return requestToLocalSpot(
                                    source,
                                    targetNodeRid,
                                    targetSpotId,
                                    targetGeneration,
                                    targetNodeGeneration,
                                    metadata,
                                    waiting,
                                    operations,
                                    operation,
                                    replyDecoder,
                                    requestAdmission);
                        })
                .whenComplete(
                        (reply, failure) -> {
                            if (failure != null && requestAdmission != null)
                                requestAdmission.completeExceptionally(failure);
                        });
    }

    private CompletionStage<ZLinkBackendReceived> requestToLocalSpot(
            ZLinkJavaRawSpot source,
            RoutingId targetNodeRid,
            String targetSpotId,
            long targetGeneration,
            long targetNodeGeneration,
            MetadataFrame metadata,
            List<Message> parts,
            ZLinkServiceOperationRegistry operations,
            ZLinkServiceOperationRegistry.Operation<?> operation,
            Function<ZLinkBackendReceived, ?> replyDecoder,
            CompletableFuture<Void> requestAdmission) {
        long sequence = nextRequestSequence.getAndIncrement();
        var header =
                owner.localSpotMessage(
                        source.spotId(), targetSpotId, targetGeneration, sequence, operation.id());
        WireRecord acceptedRecord =
                header == null ? null : owner.encodeLocalSpotAccepted(header, metadata, parts);
        ZLinkTerminalWinner terminal = new ZLinkTerminalWinner();
        CompletableFuture<ZLinkBackendReceived> completion =
                systems.zlink.framework.runtime.internal.ZLinkCompletionBridge
                        .newCancellationFuture(
                                failure -> {
                                    if (failure
                                            instanceof java.util.concurrent.CancellationException)
                                        terminal.tryWin(ZLinkTerminalWinner.Cause.CANCELLATION);
                                });
        ZLinkBackendReceived request =
                new ZLinkBackendReceived(
                        systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult
                                .OK,
                        Optional.of(routingId()),
                        Optional.of(source.spotId()),
                        Optional.of(sequence),
                        metadata,
                        acceptedRecord,
                        ZLinkJavaRawSpot.copy(parts),
                        reply -> {
                            if (!terminal.tryWin(ZLinkTerminalWinner.Cause.RESPONSE)) return;
                            ZLinkCompletionBridge.completeOrDiscard(
                                    completion,
                                    new ZLinkBackendReceived(
                                            systems.zlink.framework.runtime.internal.backend
                                                    .ZLinkBackendRequestResult.OK,
                                            Optional.of(targetNodeRid),
                                            Optional.of(targetSpotId),
                                            Optional.of(sequence),
                                            ZLinkJavaRawSpot.copy(reply)),
                                    ZLinkBackendReceived::close);
                        },
                        () -> {},
                        ZLinkChannelContentTypeFrame.decode(parts));
        ZLinkCompletionBridge.forwardCancellation(operation.completion(), completion);
        Consumer<Throwable> fail =
                failure -> {
                    if (terminal.tryWin(ZLinkTerminalWinner.Cause.FAILURE)) {
                        if (requestAdmission != null) {
                            requestAdmission.completeExceptionally(failure);
                        }
                        completion.completeExceptionally(failure);
                    }
                };
        var staging = relocationStagingIngressHandler;
        var local = owner.localAuthorityFence();
        if (header != null) {
            owner.registerSpotRelocationReply(
                    operations, operation, sequence, targetNodeRid, targetSpotId, replyDecoder);
        }
        if (staging != null
                && header != null
                && local != null
                && header.target().targetNodeGeneration() == targetNodeGeneration
                && staging.handleSpot(
                        local,
                        header,
                        metadata,
                        () -> acceptedRecord,
                        acceptedRecord == null ? 0 : acceptedRecord.size(),
                        request.parts(),
                        request.contentType(),
                        replies -> {
                            try {
                                request.reply(replies);
                            } finally {
                                Message.closeAll(replies);
                            }
                        },
                        fail,
                        requestAdmission == null ? null : () -> requestAdmission.complete(null))) {
            return completion;
        }
        Consumer<List<Message>> forwardReply =
                replies -> {
                    try {
                        request.reply(replies);
                    } finally {
                        Message.closeAll(replies);
                    }
                };
        var target = localSpot(targetNodeRid, targetSpotId, targetGeneration);
        if (target == null) {
            forwardOrResolveSpot(
                    header, targetSpotId, metadata, request, forwardReply, fail, requestAdmission);
            return completion;
        }
        CompletableFuture<Void> localAdmission =
                requestAdmission == null ? null : new CompletableFuture<>();
        if (localAdmission != null) {
            localAdmission.thenAccept(ignored -> requestAdmission.complete(null));
        }
        var dispatched = enqueueLocalSpot(target, true, request, localAdmission);
        dispatched.whenComplete(
                (ignored, failure) -> {
                    if (failure != null) {
                        if (ZLinkRelocatedOwnerFailure.matches(failure)) {
                            forwardOrResolveSpot(
                                    header,
                                    targetSpotId,
                                    metadata,
                                    request,
                                    forwardReply,
                                    fail,
                                    requestAdmission);
                            return;
                        }
                        fail.accept(failure);
                    }
                });
        systems.zlink.framework.runtime.internal.ZLinkCompletionBridge.forwardCancellation(
                completion, dispatched);

        return completion;
    }

    private boolean tryForwardSpot(
            ZLinkServiceM6BWireCodec.SpotMessage header,
            MetadataFrame metadata,
            List<Message> parts,
            Consumer<List<Message>> reply,
            Consumer<Throwable> fail,
            Runnable closeAction,
            Runnable sent,
            CompletableFuture<Void> requestAdmission) {
        if (header == null) {
            return false;
        }
        return switch (resolveSpotForward(header.target())) {
            case SpotForwardLookup.None ignored -> false;
            case SpotForwardLookup.Rejected rejected -> {
                try {
                    parts.forEach(Message::close);
                } finally {
                    closeAction.run();
                }
                fail.accept(
                        ZLinkFrameworkErrorOrigin.framework(rejected.kind(), rejected.message()));
                yield true;
            }
            case SpotForwardLookup.Route route -> {
                ZLinkFrameworkErrorKind rejection;
                try {
                    rejection =
                            owner.forwardRelocationSpot(
                                    header,
                                    route.target(),
                                    metadata,
                                    parts,
                                    reply,
                                    fail,
                                    sent,
                                    requestAdmission);
                } catch (RuntimeException | Error redirectFailure) {
                    closeAction.run();
                    fail.accept(redirectFailure);
                    yield true;
                }
                closeAction.run();
                if (rejection != null) {
                    fail.accept(
                            ZLinkFrameworkErrorOrigin.framework(
                                    rejection,
                                    rejection == ZLinkFrameworkErrorKind.INVALID_OPERATION
                                            ? "Message Follow target generation mismatch"
                                            : "Message Follow target route is unavailable"));
                }
                yield true;
            }
        };
    }

    private void forwardOrResolveSpot(
            ZLinkServiceM6BWireCodec.SpotMessage header,
            String targetSpotId,
            MetadataFrame metadata,
            ZLinkBackendReceived request,
            Consumer<List<Message>> reply,
            Consumer<Throwable> fail,
            CompletableFuture<Void> requestAdmission) {
        if (tryForwardSpot(
                header,
                metadata,
                request.parts(),
                reply,
                fail,
                request.closeAction(),
                null,
                requestAdmission)) {
            return;
        }
        request.close();
        var resolver = spotAdmissionResolver;
        if (resolver == null) {
            fail.accept(new ZlinkRequestException(RequestResult.NOT_FOUND));
        } else {
            ZLinkHandlerStages.fromStageSupplier(
                            () -> resolver.resolve(targetSpotId, 0, false, false, null))
                    .whenComplete(
                            (rejection, error) -> fail.accept(error == null ? rejection : error));
        }
    }

    private ZLinkJavaRawSpot localSpot(
            RoutingId targetNodeRid, String targetSpotId, long targetGeneration) {
        RoutingId localRid = routingId();
        if (localRid == null || !localRid.equals(targetNodeRid)) {
            return null;
        }
        ZLinkJavaRawSpot target = spots.get(targetSpotId);
        if (target == null) {
            return null;
        }
        return target;
    }

    private sealed interface ActorAuthority permits AuthorityFence, RemoteActorAuthority {
        long authorityOwnerGeneration();

        long ownerLeaseGeneration();
    }

    private static final class OwnerFenceAfterSenderCheck extends RuntimeException {
        final Throwable refusal;

        OwnerFenceAfterSenderCheck(Throwable refusal) {
            super(null, null, false, false);
            this.refusal = refusal;
        }
    }

    record AuthorityFence(long authorityOwnerGeneration, long ownerLeaseGeneration)
            implements ActorAuthority {}

    private record RemoteActorAuthority(
            long authorityOwnerGeneration, long ownerLeaseGeneration, long targetNodeGeneration)
            implements ActorAuthority {}

    record NativeActorStay(
            ZLinkBackendActorRef actor,
            String spotId,
            long membershipEpoch,
            AuthorityFence authority) {
        NativeActorStay withAuthority(AuthorityFence next) {
            return new NativeActorStay(actor, spotId, membershipEpoch, next);
        }
    }
}
