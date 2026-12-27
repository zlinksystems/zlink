package systems.zlink.framework.runtime.internal.backend;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

public interface ZLinkBackendSpot extends ZLinkBackendObject {
    String spotId();

    default long lifecycleGeneration() {
        return 0L;
    }

    /** Removes a binding-owned Instance Spot activation when supported. */
    default boolean closeInstanceSpot() {
        return false;
    }

    void setRoutingId(String spotId);

    void setSubscription(String channelName, String topic);

    /** Stops matching publishes, also with subscriptions that are registered later. */
    default void closeSubscriptions() {}

    /** Matches publishes with the registered subscriptions again. */
    default void openSubscriptions() {}

    /** The relocation record of a publish this Spot has accepted. */
    default WireRecord acceptedPublishRecord(ZLinkBackendTopicMessage message) {
        throw new UnsupportedOperationException("Spot publish relocation is unavailable");
    }

    ZLinkBackendTopicMessage subscribe(ZLinkBackendRecvMode mode);

    ZLinkBackendReceived recvRoute(ZLinkBackendRecvMode mode);

    default void rememberSpotAuthority(
            RoutingId targetNodeRid,
            String spotId,
            long objectGeneration,
            long authorityOwnerGeneration) {}

    default void rememberSpotAuthority(
            RoutingId targetNodeRid,
            String spotId,
            long objectGeneration,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration) {
        rememberSpotAuthority(targetNodeRid, spotId, objectGeneration, authorityOwnerGeneration);
    }

    boolean publish(String channelName, String topic, List<Message> parts, SendFlags flags);

    CompletionStage<Void> publishAsync(
            String channelName, String topic, List<Message> parts, SendFlags flags);

    default boolean publish(
            String channelName,
            String topic,
            MetadataFrame metadata,
            List<Message> parts,
            SendFlags flags) {
        if (metadata.getItemsCount() == 0) {
            return publish(channelName, topic, parts, flags);
        }
        throw new UnsupportedOperationException("Spot publish metadata is unavailable");
    }

    default CompletionStage<Void> publishAsync(
            String channelName,
            String topic,
            MetadataFrame metadata,
            List<Message> parts,
            SendFlags flags) {
        if (metadata.getItemsCount() == 0) {
            return publishAsync(channelName, topic, parts, flags);
        }
        throw new UnsupportedOperationException("Spot publish metadata is unavailable");
    }

    CompletionStage<Void> sendToSpot(
            RoutingId targetNodeRid,
            String spotId,
            long spotGeneration,
            long targetNodeGeneration,
            List<Message> parts);

    default CompletionStage<Void> sendToSpot(
            RoutingId targetNodeRid,
            String spotId,
            long spotGeneration,
            long targetNodeGeneration,
            MetadataFrame metadata,
            List<Message> parts) {
        if (metadata.getItemsCount() == 0) {
            return sendToSpot(targetNodeRid, spotId, spotGeneration, targetNodeGeneration, parts);
        }
        throw new UnsupportedOperationException("Spot send metadata is unavailable");
    }

    void onDispatchEvent(ZLinkBackendSpotDispatchHandler handler);

    ZLinkBackendActorJoinRequest recvActorJoin(ZLinkBackendRecvMode mode);

    void replyActorJoin(
            ZLinkBackendActorJoinRequest request, int joinResultCode, List<Message> parts);

    CompletionStage<ZLinkBackendReceived> requestToSpot(
            RoutingId targetNodeRid,
            String spotId,
            long spotGeneration,
            long targetNodeGeneration,
            MetadataFrame metadata,
            List<Message> parts,
            ZLinkServiceOperationRegistry operations,
            ZLinkServiceOperationRegistry.Operation<?> operation,
            Function<ZLinkBackendReceived, ?> replyDecoder,
            CompletableFuture<Void> requestAdmission);
}
