package systems.zlink.framework.runtime.binding;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorJoinRequest;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchHandler;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchInfo;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSubscription;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendTopicMessage;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalAsyncSpotDispatchHandler;
import systems.zlink.framework.runtime.internal.calls.ZLinkRelocatedOwnerFailure;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.util.List;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Function;

/**
 * Framework-owned local Spot mailbox. Raw bindings provide transport only; Spot identity, lifecycle
 * and turn dispatch stay in the Framework runtime.
 */
final class ZLinkJavaRawSpot implements ZLinkBackendSpot {
    private final ZLinkJavaRawSpotNode owner;
    private final long lifecycleGeneration;
    private final Queue<ZLinkBackendReceived> routes = new ConcurrentLinkedQueue<>();
    final Queue<ZLinkBackendTopicMessage> subscriptions = new ConcurrentLinkedQueue<>();
    private final Set<ZLinkBackendSubscription> subscriptionTargets = ConcurrentHashMap.newKeySet();
    private volatile boolean subscriptionsClosed;
    private volatile String spotId;
    volatile ZLinkBackendSpotDispatchHandler dispatchHandler;

    ZLinkJavaRawSpot(ZLinkJavaRawSpotNode owner, String spotId, long lifecycleGeneration) {
        this.owner = owner;
        this.spotId = spotId;
        this.lifecycleGeneration = lifecycleGeneration;
    }

    @Override
    public String name() {
        return "rawSpot." + spotId;
    }

    @Override
    public String spotId() {
        return spotId;
    }

    @Override
    public long lifecycleGeneration() {
        return lifecycleGeneration;
    }

    @Override
    public boolean closeInstanceSpot() {
        return owner.closeInstanceSpot(spotId, lifecycleGeneration);
    }

    @Override
    public void setRoutingId(String value) {
        owner.rekeySpot(this, spotId, Objects.requireNonNull(value, "spotId"));
        spotId = value;
    }

    @Override
    public void setSubscription(String channelName, String topic) {
        var subscription = ZLinkBackendSubscription.registration(channelName, topic);
        owner.requireSubscriptionChannel(channelName);
        subscriptionTargets.add(subscription);
    }

    @Override
    public void closeSubscriptions() {
        subscriptionsClosed = true;
    }

    @Override
    public void openSubscriptions() {
        subscriptionsClosed = false;
    }

    @Override
    public WireRecord acceptedPublishRecord(ZLinkBackendTopicMessage message) {
        return owner.acceptedPublishRecord(message);
    }

    @Override
    public ZLinkBackendTopicMessage subscribe(ZLinkBackendRecvMode mode) {
        return subscriptions.poll();
    }

    @Override
    public ZLinkBackendReceived recvRoute(ZLinkBackendRecvMode mode) {
        return routes.poll();
    }

    @Override
    public void rememberSpotAuthority(
            RoutingId targetNodeRid,
            String spotId,
            long objectGeneration,
            long authorityOwnerGeneration) {
        owner.rememberSpotAuthority(
                targetNodeRid, spotId, objectGeneration, authorityOwnerGeneration);
    }

    @Override
    public void rememberSpotAuthority(
            RoutingId targetNodeRid,
            String spotId,
            long objectGeneration,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration) {
        owner.rememberSpotAuthority(
                targetNodeRid,
                spotId,
                objectGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration);
    }

    @Override
    public boolean publish(String channelName, String topic, List<Message> parts, SendFlags flags) {
        return owner.publish(this, channelName, topic, MetadataFrame.getDefaultInstance(), parts);
    }

    @Override
    public boolean publish(
            String channelName,
            String topic,
            MetadataFrame metadata,
            List<Message> parts,
            SendFlags flags) {
        return owner.publish(this, channelName, topic, metadata, parts);
    }

    @Override
    public CompletionStage<Void> publishAsync(
            String channelName, String topic, List<Message> parts, SendFlags flags) {
        return owner.publishAsync(
                this, channelName, topic, MetadataFrame.getDefaultInstance(), parts);
    }

    @Override
    public CompletionStage<Void> publishAsync(
            String channelName,
            String topic,
            MetadataFrame metadata,
            List<Message> parts,
            SendFlags flags) {
        return owner.publishAsync(this, channelName, topic, metadata, parts);
    }

    @Override
    public CompletionStage<Void> sendToSpot(
            RoutingId targetNodeRid,
            String spotId,
            long spotGeneration,
            long targetNodeGeneration,
            List<Message> parts) {
        return owner.sendToSpot(
                this,
                targetNodeRid,
                spotId,
                spotGeneration,
                targetNodeGeneration,
                MetadataFrame.getDefaultInstance(),
                parts);
    }

    @Override
    public CompletionStage<Void> sendToSpot(
            RoutingId targetNodeRid,
            String spotId,
            long spotGeneration,
            long targetNodeGeneration,
            MetadataFrame metadata,
            List<Message> parts) {
        return owner.sendToSpot(
                this, targetNodeRid, spotId, spotGeneration, targetNodeGeneration, metadata, parts);
    }

    @Override
    public CompletionStage<ZLinkBackendReceived> requestToSpot(
            RoutingId targetNodeRid,
            String spotId,
            long spotGeneration,
            long targetNodeGeneration,
            MetadataFrame metadata,
            List<Message> parts,
            ZLinkServiceOperationRegistry operations,
            ZLinkServiceOperationRegistry.Operation<?> operation,
            Function<ZLinkBackendReceived, ?> replyDecoder,
            CompletableFuture<Void> requestAdmission) {
        return owner.requestToSpot(
                this,
                targetNodeRid,
                spotId,
                spotGeneration,
                targetNodeGeneration,
                metadata,
                parts,
                operations,
                operation,
                replyDecoder,
                requestAdmission);
    }

    @Override
    public void onDispatchEvent(ZLinkBackendSpotDispatchHandler handler) {
        boolean hasRoutes;
        boolean hasTopics;
        synchronized (this) {
            ZLinkBackendSpotDispatchHandler previous = dispatchHandler;
            dispatchHandler = handler;
            boolean initial = previous == null && handler != null;
            hasRoutes = initial && !routes.isEmpty();
            hasTopics = initial && !subscriptions.isEmpty();
        }
        if (hasRoutes) raise(handler, ZLinkBackendSpotDispatchEvent.ROUTED_READABLE, List.of());
        if (hasTopics) raise(handler, ZLinkBackendSpotDispatchEvent.SUBSCRIBE_READABLE, List.of());
    }

    @Override
    public ZLinkBackendActorJoinRequest recvActorJoin(ZLinkBackendRecvMode mode) {
        return null;
    }

    @Override
    public void replyActorJoin(
            ZLinkBackendActorJoinRequest request, int joinResultCode, List<Message> parts) {
        throw new UnsupportedOperationException(
                "raw Spot local Actor Join records are not supported");
    }

    boolean accepts(ZLinkBackendSubscription subscription) {
        return !subscriptionsClosed && subscriptionTargets.contains(subscription);
    }

    CompletionStage<Void> enqueueRoute(
            ZLinkBackendReceived received, CompletableFuture<Void> admission) {
        ZLinkBackendSpotDispatchHandler handler = dispatchHandler;
        if (handler instanceof ZLinkInternalAsyncSpotDispatchHandler async) {
            CompletionStage<Void> direct;
            try {
                direct = async.handleRoute(received, admission);
            } catch (RuntimeException | Error failure) {
                if (!ZLinkRelocatedOwnerFailure.matches(failure)) {
                    received.close();
                }
                if (admission != null) {
                    admission.completeExceptionally(failure);
                }
                return CompletableFuture.failedFuture(failure);
            }
            if (direct != null) {
                return direct;
            }
        }
        IllegalStateException detached = null;
        ZLinkBackendSpotDispatchHandler targetHandler;
        synchronized (this) {
            if (owner.localSpot(spotId) != this) {
                if (owner.hasCommittedSpotForward(spotId, lifecycleGeneration)) {
                    detached =
                            new systems.zlink.framework.execution.ZLinkSerialExecutionQueue
                                    .RelocatedOwnerException();
                } else {
                    received.close();
                    detached = new IllegalStateException("target Spot is closed");
                }
                targetHandler = null;
            } else {
                routes.add(received);
                targetHandler = dispatchHandler;
            }
        }
        if (detached != null) {
            if (admission != null) admission.completeExceptionally(detached);
            return CompletableFuture.failedFuture(detached);
        }
        if (admission != null) admission.complete(null);
        return targetHandler != null
                ? raise(targetHandler, ZLinkBackendSpotDispatchEvent.ROUTED_READABLE, List.of())
                : CompletableFuture.completedFuture(null);
    }

    boolean holdPublishForRelocation(ZLinkBackendTopicMessage message) {
        return owner.holdPublishForRelocation(this, message);
    }

    boolean enqueueTopic(ZLinkBackendTopicMessage message) {
        ZLinkBackendSpotDispatchHandler handler = dispatchHandler;
        if (handler instanceof ZLinkInternalAsyncSpotDispatchHandler async) {
            Boolean direct = async.handleTopic(message);
            if (direct != null) {
                return direct;
            }
        }
        ZLinkBackendSpotDispatchHandler targetHandler;
        synchronized (this) {
            if (owner.localSpot(spotId) != this) {
                message.parts().forEach(Message::close);
                return false;
            }
            subscriptions.add(message);
            targetHandler = dispatchHandler;
        }
        if (targetHandler != null) {
            raise(targetHandler, ZLinkBackendSpotDispatchEvent.SUBSCRIBE_READABLE, List.of());
        }
        return true;
    }

    CompletionStage<Void> enqueueActor(
            List<ZLinkBackendActorReceived> messages, CompletableFuture<Void> requestAdmission) {
        ZLinkBackendSpotDispatchHandler handler = dispatchHandler;
        if (handler instanceof ZLinkInternalAsyncSpotDispatchHandler async) {
            CompletionStage<Void> direct = async.handleActor(messages, requestAdmission);
            if (direct != null) {
                return direct;
            }
        }
        synchronized (this) {
            if (owner.localSpot(spotId) != this) {
                messages.forEach(ZLinkBackendActorReceived::close);
                return CompletableFuture.failedFuture(
                        new IllegalStateException("target Spot is closed"));
            }
        }
        if (requestAdmission != null) requestAdmission.complete(null);
        return raise(ZLinkBackendSpotDispatchEvent.ACTOR_READABLE, messages);
    }

    private CompletionStage<Void> raise(
            ZLinkBackendSpotDispatchEvent event, List<ZLinkBackendActorReceived> actorMessages) {
        return raise(dispatchHandler, event, actorMessages);
    }

    private CompletionStage<Void> raise(
            ZLinkBackendSpotDispatchHandler handler,
            ZLinkBackendSpotDispatchEvent event,
            List<ZLinkBackendActorReceived> actorMessages) {
        if (handler == null) {
            actorMessages.forEach(ZLinkBackendActorReceived::close);
            return CompletableFuture.completedFuture(null);
        }
        ZLinkBackendSpotDispatchInfo info = new ZLinkBackendSpotDispatchInfo(event, actorMessages);
        if (handler instanceof ZLinkInternalAsyncSpotDispatchHandler async) {
            return async.handleAsync(info);
        }
        handler.handle(info);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public void close() {
        synchronized (this) {
            if (owner.localSpot(spotId) != this) {
                return;
            }
            owner.removeSpot(this);
        }
        ZLinkBackendReceived route;
        while ((route = routes.poll()) != null) {
            route.close();
        }
        ZLinkBackendTopicMessage topic;
        while ((topic = subscriptions.poll()) != null) {
            topic.parts().forEach(Message::close);
        }
    }

    static List<Message> copy(List<Message> parts) {
        return parts.stream().map(Message::from).toList();
    }
}
