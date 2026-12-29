package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1;
import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;
import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

final class ZLinkServiceM6BBoundSessionWireCodecTest {
    private final ZLinkServiceM6BWireCodec codec = new ZLinkServiceM6BWireCodec();

    @Test
    void bindReplyRequiresAcceptedBindingTailAndRejectsMissingTail() {
        var accepted =
                new ZLinkServiceM6BWireCodec.BoundSessionBindReply(
                        7, 0, FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE, 9, 41);
        assertEquals(
                accepted,
                codec.decodeBoundSessionBindReply(
                        codec.encodeBoundSessionBindReply(accepted, true), true));
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        codec.decodeBoundSessionBindReply(
                                ZLinkServiceM6AWireCodec.encodeGenericReply(
                                        7, 0, FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE),
                                true));
        var stale =
                new ZLinkServiceM6BWireCodec.BoundSessionBindReply(
                        7, 105, FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE, 0, 0);
        assertEquals(
                stale,
                codec.decodeBoundSessionBindReply(
                        codec.encodeBoundSessionBindReply(stale, true), true));
    }

    @Test
    void requestHeadersAddOnlyCorrelationToSendHeaders() {
        var spotRoute =
                new ZLinkServiceM6BWireCodec.SpotRouteFence(
                        "room", 2, RoutingId.from("target"), 3, 4, 5);
        var spot = spot(7L, 11, 12, 0, spotRoute);
        var actor = actor(7L, 11, 12, 0, route(), null);
        int correlationBytes = com.google.protobuf.CodedOutputStream.computeUInt64Size(1, 7);
        assertEquals(
                spot(null, 11, 12, 0, spotRoute).getSerializedSize() + correlationBytes,
                spot.getSerializedSize());
        assertEquals(
                actor(null, 11, 12, 0, route(), null).getSerializedSize() + correlationBytes,
                actor.getSerializedSize());
        assertEquals(0, ZLinkRouteMeshApplicationWire.spot(spot).messageFollowHopCount());
        assertEquals(0, ZLinkRouteMeshApplicationWire.actor(actor).messageFollowHopCount());
    }

    @Test
    void spotAndActorHeadersPreserveOperationAndForwardingFence() {
        var spotRoute =
                new ZLinkServiceM6BWireCodec.SpotRouteFence(
                        "room", 2, RoutingId.from("target"), 3, 4, 5);
        var spot = ZLinkRouteMeshApplicationWire.spot(spot(7L, 11, 12, 3, spotRoute));
        assertEquals(11, spot.operationHigh());
        assertEquals(12, spot.operationLow());
        assertEquals(3, spot.messageFollowHopCount());

        var actor = ZLinkRouteMeshApplicationWire.actor(actor(null, 21, 22, 4, route(), null));
        assertEquals(21, actor.operationHigh());
        assertEquals(22, actor.operationLow());
        assertEquals(4, actor.messageFollowHopCount());
    }

    @Test
    void highBitCorrelationRoundTripsAcrossSpotActorAndBoundSessionHeaders() {
        long highBit = Long.MIN_VALUE;
        var spotRoute =
                new ZLinkServiceM6BWireCodec.SpotRouteFence(
                        "room", 2, RoutingId.from("target"), highBit, 4, 5);
        var spot = spot(highBit, highBit, 12, 0, spotRoute);
        assertEquals(highBit, ZLinkRouteMeshApplicationWire.spot(spot).correlation());
        assertEquals(highBit, ZLinkRouteMeshApplicationWire.spot(spot).operationHigh());
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkServiceM6AWireCodec.validatePayload(
                                spot, 4, ServiceWireValidator.NO_CONTEXT));
        var actorRoute =
                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                        new ZLinkBackendActorRef(RoutingId.from("target"), "actor", 2),
                        highBit,
                        4,
                        5);
        var actor = actor(highBit, highBit, 22, 0, actorRoute, null);
        assertEquals(highBit, ZLinkRouteMeshApplicationWire.actor(actor).correlation());
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkServiceM6AWireCodec.validatePayload(
                                actor, 4, ServiceWireValidator.NO_CONTEXT));
        var bind =
                new ZLinkServiceM6BWireCodec.BoundSessionBind(
                        Long.MAX_VALUE, route(), RoutingId.from("session"), true, 23);
        assertEquals(
                bind,
                ZLinkControlWireTestDecoder.decodeBoundSessionBindHeader(
                        codec, codec.encodeBoundSessionBindHeader(bind)));
        var overbound =
                new ZLinkServiceM6BWireCodec.BoundSessionBind(
                        highBit, route(), RoutingId.from("session"), true, 23);
        assertThrows(
                ZLinkServiceWireException.class,
                () -> codec.encodeBoundSessionBindHeader(overbound));
    }

    @Test
    void command36RoundTripsTheCompleteActorAndBindingFence() {
        var route = route();
        var encoded = ZLinkRouteMeshApplicationWire.boundSession(route, 19, -1);
        ZLinkServiceM6AWireCodec.validatePayload(encoded, 4, ServiceWireValidator.NO_CONTEXT);
        var parsed = ZLinkServiceM6AWireCodec.parseHead(ByteBuffer.wrap(encoded.toByteArray()));
        var decoded = ZLinkRouteMeshApplicationWire.boundSession(parsed.getBoundSessionSend());
        assertEquals(route, decoded.actor());
        assertEquals(19, decoded.expectedBindingGeneration());
        assertArrayEquals(
                encoded.toByteArray(),
                ZLinkRouteMeshApplicationWire.boundSession(
                                decoded.actor(),
                                decoded.expectedBindingGeneration(),
                                decoded.channel())
                        .toByteArray());
    }

    @Test
    void command38RoundTripsActiveAndTombstoneTransitions() {
        var active =
                new ZLinkServiceM6BWireCodec.BoundSessionBind(
                        7, route(), RoutingId.from("session"), true, 23);
        var tombstone =
                new ZLinkServiceM6BWireCodec.BoundSessionBind(
                        8, route(), RoutingId.from("session"), false, 23);

        var decodedActive =
                ZLinkControlWireTestDecoder.decodeBoundSessionBindHeader(
                        codec, codec.encodeBoundSessionBindHeader(active));
        var decodedTombstone =
                ZLinkControlWireTestDecoder.decodeBoundSessionBindHeader(
                        codec, codec.encodeBoundSessionBindHeader(tombstone));

        assertTrue(decodedActive.active());
        assertFalse(decodedTombstone.active());
        assertEquals(active, decodedActive);
        assertEquals(tombstone, decodedTombstone);
    }

    @Test
    void command51RoundTripsTheExactRetiredSessionFence() {
        var replacement =
                new ZLinkServiceM6BWireCodec.BoundSessionReplaced(
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                new ZLinkBackendActorRef(
                                        RoutingId.from("actor-owner"), "actor-a", 1),
                                2,
                                3,
                                4),
                        new ZLinkServiceM6BWireCodec.RetiredSessionRouteFence(
                                RoutingId.from("session-owner"),
                                5,
                                "session-runtime",
                                6,
                                RoutingId.from("session-a"),
                                7));

        byte[] encoded = codec.encodeBoundSessionReplaced(replacement);
        assertEquals(
                ServiceRecord.BOUND_SESSION_REPLACED_FIELD_NUMBER,
                ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(encoded))
                        .getCommandCase()
                        .getNumber());
        assertEquals(
                replacement,
                ZLinkControlWireTestDecoder.decodeBoundSessionReplaced(codec, encoded));
        assertArrayEquals(
                encoded,
                codec.encodeBoundSessionReplaced(
                        ZLinkControlWireTestDecoder.decodeBoundSessionReplaced(codec, encoded)));

        var zeroOwnerGeneration =
                ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(encoded)).toBuilder();
        zeroOwnerGeneration
                .getBoundSessionReplacedBuilder()
                .getRetiredSessionBuilder()
                .setSessionOwnerNodeGeneration(0);
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkControlWireTestDecoder.decodeBoundSessionReplaced(
                                codec,
                                systems.zlink.framework.testfixtures.ZLinkWireFiles.serviceRecord(
                                        zeroOwnerGeneration.build().toByteArray())));

        byte[] trailing = Arrays.copyOf(encoded, encoded.length + 1);
        assertThrows(
                ZLinkServiceWireException.class,
                () -> ZLinkControlWireTestDecoder.decodeBoundSessionReplaced(codec, trailing));
    }

    @Test
    void orderedReplyAndReceiptMatchTheCanonicalWireHeads() throws Exception {
        var tail = new ZLinkServiceM6BWireCodec.BoundSessionTail(RoutingId.from("session"), 5, 3);
        var request = ZLinkRouteMeshApplicationWire.actor(actor(42L, 9, 7, 0, route(), tail));
        var fixtures =
                new ObjectMapper()
                        .readTree(
                                Files.readString(
                                        ZLinkWireFiles.golden("bound-session-reply-v2.json")))
                        .path("canonical");
        var receipt = ZLinkServiceM6AWireCodec.encodeBoundSessionReplied(42);
        assertArrayEquals(golden(fixtures, "replyBoundSessionReplied"), headBytes(receipt));
        var failed = ZLinkServiceM6AWireCodec.encodeBoundSessionReply(request, null, 102, 10);
        assertArrayEquals(golden(fixtures, "boundSessionReplyFailure"), headBytes(failed));
        try (var frame = Message.from(new byte[] {1, 2, 3})) {
            var success =
                    ZLinkServiceM6AWireCodec.encodeBoundSessionReply(request, List.of(frame), 0, 0);
            var ranges = ZLinkServiceM6AWireCodec.serviceBytes(List.of(success));
            var record = ServiceRecord.parseFrom(ranges.head());
            assertArrayEquals(golden(fixtures, "boundSessionReplySuccess"), record.toByteArray());
            var body = record.getBoundSessionReply();
            assertThrows(
                    ZLinkServiceWireException.class,
                    () ->
                            ZLinkServiceM6AWireCodec.validatePayload(
                                    record.toBuilder()
                                            .setBoundSessionReply(
                                                    body.toBuilder().clearSourceBindingGeneration())
                                            .build(),
                                    ranges.payload().remaining(),
                                    ServiceWireValidator.NO_CONTEXT));
        }
    }

    private static byte[] golden(JsonNode entries, String name) {
        for (var entry : entries) {
            if (name.equals(entry.path("name").asText())) {
                return HexFormat.of().parseHex(entry.path("framesHex").get(0).asText());
            }
        }
        throw new AssertionError("missing shared golden " + name);
    }

    private static byte[] headBytes(byte[] encoded) {
        var head = ZLinkServiceM6AWireCodec.serviceBytes(List.of(encoded)).head();
        byte[] bytes = new byte[head.remaining()];
        head.get(bytes);
        return bytes;
    }

    @Test
    void receiptIsLegalOnlyOnBoundActorRequests() {
        var ranges =
                ZLinkServiceM6AWireCodec.serviceBytes(
                        List.of(ZLinkServiceM6AWireCodec.encodeBoundSessionReplied(42)));
        var reply =
                ZLinkServiceM6AWireCodec.readReply(
                        ranges,
                        ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_ACTOR_REQUEST_VALUE,
                        42);
        assertTrue(ZLinkServiceM6AWireCodec.boundSessionReplied(reply));
        assertFalse(reply.hasPayloadDescriptor());
        assertFalse(reply.hasFailureCode());
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkServiceM6AWireCodec.readReply(
                                ZLinkServiceM6AWireCodec.serviceBytes(
                                        List.of(
                                                ZLinkServiceM6AWireCodec.encodeBoundSessionReplied(
                                                        42))),
                                ServiceWireV1.MeshOperationKind
                                        .MESH_OPERATION_KIND_NODE_REQUEST_VALUE,
                                42));
    }

    @Test
    void boundActorTailRequiresCompleteFieldsAndRejectsMalformedFrames() {
        var tail = new ZLinkServiceM6BWireCodec.BoundSessionTail(RoutingId.from("session"), 3, 4);
        var actor = actor(null, 1, 2, 0, route(), tail);
        assertEquals(tail, ZLinkRouteMeshApplicationWire.actor(actor).boundSession());
        var incomplete = actor.toBuilder();
        incomplete.getActorSendBuilder().getBoundSessionTailBuilder().clearSourceSessionRid();
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkServiceM6AWireCodec.validatePayload(
                                incomplete.build(), 4, ServiceWireValidator.NO_CONTEXT));

        var invalidChannel = ZLinkRouteMeshApplicationWire.boundSession(route(), 1, -1).toBuilder();
        invalidChannel.getBoundSessionSendBuilder().setChannel(256);
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkServiceM6AWireCodec.validatePayload(
                                invalidChannel.build(), 4, ServiceWireValidator.NO_CONTEXT));

        byte[] truncated =
                codec.encodeBoundSessionBindHeader(
                        new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                1, route(), RoutingId.from("session"), true, 1));
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkControlWireTestDecoder.decodeBoundSessionBindHeader(
                                codec, Arrays.copyOf(truncated, truncated.length - 1)));

        byte[] trailing = Arrays.copyOf(truncated, truncated.length + 1);
        assertThrows(
                ZLinkServiceWireException.class,
                () -> ZLinkControlWireTestDecoder.decodeBoundSessionBindHeader(codec, trailing));

        var missingBindingCase =
                ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(truncated)).toBuilder();
        missingBindingCase.getBoundSessionBindBuilder().getBindingBuilder().clearSelectedCase();
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkControlWireTestDecoder.decodeBoundSessionBindHeader(
                                codec,
                                systems.zlink.framework.testfixtures.ZLinkWireFiles.serviceRecord(
                                        missingBindingCase.build().toByteArray())));
    }

    private static ServiceWireV1.ServiceRecord spot(
            Long correlation,
            long high,
            long low,
            int hop,
            ZLinkServiceM6BWireCodec.SpotRouteFence route) {
        return ZLinkRouteMeshApplicationWire.spot(
                new ZLinkServiceM6BWireCodec.SpotMessage(
                        correlation != null, correlation, high, low, hop, "source", route));
    }

    private static ServiceWireV1.ServiceRecord actor(
            Long correlation,
            long high,
            long low,
            int hop,
            ZLinkServiceM6BWireCodec.ActorRouteFence route,
            ZLinkServiceM6BWireCodec.BoundSessionTail tail) {
        return ZLinkRouteMeshApplicationWire.actor(
                new ZLinkServiceM6BWireCodec.ActorMessage(
                        correlation != null, correlation, high, low, hop, null, route, tail),
                MetadataFrame.getDefaultInstance());
    }

    private static ZLinkServiceM6BWireCodec.ActorRouteFence route() {
        RoutingId node = RoutingId.from("actor-node");
        return new ZLinkServiceM6BWireCodec.ActorRouteFence(
                new ZLinkBackendActorRef(node, "actor", 11), 13, 17, 19);
    }
}
