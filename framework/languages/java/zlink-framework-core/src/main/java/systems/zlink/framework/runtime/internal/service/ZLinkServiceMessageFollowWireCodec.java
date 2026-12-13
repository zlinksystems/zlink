package systems.zlink.framework.runtime.internal.service;

import com.google.protobuf.ByteString;

import systems.zlink.contracts.core.RoutingId;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.ByteBuffer;
import java.util.Objects;

/** Encodes the service-wire command 50 Message Follow notice. */
public final class ZLinkServiceMessageFollowWireCodec {
    public byte[] encode(Notice notice) {
        return ZLinkServiceM6AWireCodec.encodeRecord(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setMessageFollow(
                                ServiceWireV1.MessageFollow.newBuilder()
                                        .setRoute(
                                                ServiceWireV1.MessageFollowRouteV1.newBuilder()
                                                        .setSource(protobufRoute(notice.source()))
                                                        .setTarget(protobufRoute(notice.target()))
                                                        .setHopCount(notice.hopCount())
                                                        .setQueuedMessages(
                                                                (int) notice.queuedMessages())
                                                        .setQueuedBytes((int) notice.queuedBytes())
                                                        .setOriginalOperation(
                                                                ServiceWireV1.OperationId
                                                                        .newBuilder()
                                                                        .setHigh(
                                                                                notice
                                                                                        .originalOperationHigh())
                                                                        .setLow(
                                                                                notice
                                                                                        .originalOperationLow()))
                                                        .setOriginalReplyRouteId(
                                                                notice.originalReplyRouteId())))
                        .build());
    }

    public Notice decode(byte[] encoded) {
        var wire = ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(encoded));
        ZLinkServiceM6AWireCodec.validateRecord(wire, 1, -1);
        if (!wire.hasMessageFollow()) {
            throw protocol("record is not a Message Follow notice");
        }
        return project(wire.getMessageFollow());
    }

    public Notice project(ServiceWireV1.MessageFollow message) {
        var route = message.getRoute();
        return new Notice(
                projectRoute(route.getSource()),
                projectRoute(route.getTarget()),
                route.getHopCount(),
                Integer.toUnsignedLong(route.getQueuedMessages()),
                Integer.toUnsignedLong(route.getQueuedBytes()),
                route.getOriginalOperation().getHigh(),
                route.getOriginalOperation().getLow(),
                route.getOriginalReplyRouteId());
    }

    private static ServiceWireV1.MessageFollowRoute protobufRoute(Route route) {
        var result = ServiceWireV1.MessageFollowRoute.newBuilder();
        var rid = ByteString.copyFrom(route.targetNodeRid().toBytes());
        if (route instanceof ActorRoute actor) {
            return result.setCase1(
                            ServiceWireV1.MessageFollowRoute.Case1.newBuilder()
                                    .setActor(
                                            ServiceWireV1.ActorRouteFence.newBuilder()
                                                    .setActorId(actor.actorId())
                                                    .setActorObjectGeneration(
                                                            actor.objectGeneration())
                                                    .setTargetNodeRid(rid)
                                                    .setTargetNodeGeneration(
                                                            actor.targetNodeGeneration())
                                                    .setExpectedAuthorityOwnerGeneration(
                                                            actor.authorityOwnerGeneration())
                                                    .setExpectedOwnerLeaseGeneration(
                                                            actor.ownerLeaseGeneration())))
                    .build();
        }
        var spot = (SpotRoute) route;
        return result.setCase2(
                        ServiceWireV1.MessageFollowRoute.Case2.newBuilder()
                                .setSpot(
                                        ServiceWireV1.SpotRouteFence.newBuilder()
                                                .setSpotId(spot.spotId())
                                                .setSpotObjectGeneration(spot.objectGeneration())
                                                .setTargetNodeRid(rid)
                                                .setTargetNodeGeneration(
                                                        spot.targetNodeGeneration())
                                                .setExpectedAuthorityOwnerGeneration(
                                                        spot.authorityOwnerGeneration())
                                                .setExpectedOwnerLeaseGeneration(
                                                        spot.ownerLeaseGeneration())))
                .build();
    }

    private static Route projectRoute(ServiceWireV1.MessageFollowRoute route) {
        if (route.hasCase1()) {
            var actor = route.getCase1().getActor();
            return new ActorRoute(
                    actor.getActorId(),
                    actor.getActorObjectGeneration(),
                    RoutingId.from(actor.getTargetNodeRid().toByteArray()),
                    actor.getTargetNodeGeneration(),
                    actor.getExpectedAuthorityOwnerGeneration(),
                    actor.getExpectedOwnerLeaseGeneration());
        }
        var spot = route.getCase2().getSpot();
        return new SpotRoute(
                spot.getSpotId(),
                spot.getSpotObjectGeneration(),
                RoutingId.from(spot.getTargetNodeRid().toByteArray()),
                spot.getTargetNodeGeneration(),
                spot.getExpectedAuthorityOwnerGeneration(),
                spot.getExpectedOwnerLeaseGeneration());
    }

    private static ZLinkServiceWireException protocol(String message) {
        return new ZLinkServiceWireException(message);
    }

    public sealed interface Route permits ActorRoute, SpotRoute {
        RoutingId targetNodeRid();

        long objectGeneration();

        long targetNodeGeneration();

        long authorityOwnerGeneration();

        long ownerLeaseGeneration();
    }

    public record ActorRoute(
            String actorId,
            long objectGeneration,
            RoutingId targetNodeRid,
            long targetNodeGeneration,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration)
            implements Route {
        public ActorRoute {
            if (actorId == null || actorId.isBlank()) {
                throw protocol("actorId must not be blank");
            }
            Objects.requireNonNull(targetNodeRid, "targetNodeRid");
            if (objectGeneration <= 0
                    || targetNodeGeneration == 0
                    || authorityOwnerGeneration <= 0
                    || ownerLeaseGeneration <= 0) {
                throw protocol("Message Follow route generations must be nonzero");
            }
        }
    }

    public record SpotRoute(
            String spotId,
            long objectGeneration,
            RoutingId targetNodeRid,
            long targetNodeGeneration,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration)
            implements Route {
        public SpotRoute {
            if (spotId == null || spotId.isBlank()) {
                throw protocol("spotId must not be blank");
            }
            Objects.requireNonNull(targetNodeRid, "targetNodeRid");
            if (objectGeneration <= 0
                    || targetNodeGeneration == 0
                    || authorityOwnerGeneration <= 0
                    || ownerLeaseGeneration <= 0) {
                throw protocol("Message Follow route generations must be nonzero");
            }
        }
    }

    public record Notice(
            Route source,
            Route target,
            int hopCount,
            long queuedMessages,
            long queuedBytes,
            long originalOperationHigh,
            long originalOperationLow,
            long originalReplyRouteId) {
        public Notice {
            Objects.requireNonNull(source, "source");
            Objects.requireNonNull(target, "target");
            if (source.getClass() != target.getClass()
                    || hopCount < 1
                    || hopCount > ServiceWireValidator.BOUNDS.messageFollowHopCount
                    || queuedMessages < 0
                    || queuedMessages > 0xffff_ffffL
                    || queuedBytes < 0
                    || queuedBytes > 0xffff_ffffL
                    || (originalOperationHigh == 0 && originalOperationLow == 0)) {
                throw protocol("Message Follow notice contains an invalid fence or bound");
            }
        }
    }
}
