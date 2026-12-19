package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;

final class ZLinkActorSpotRoutePacketsTest {
    private static final long JOIN_CORRELATION = 42L;
    private static final int JOIN =
            ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_ACTOR_JOIN_VALUE;

    @Test
    void entrySpotJoinMetadataRoundTrips() {
        RoutingId node = RoutingId.from("node");
        try (Message request =
                        ZLinkActorEntrySpotRoutePackets.encodeJoinRequest(
                                "actor", "ProbeActor", node, 9L);
                Message reply =
                        ZLinkActorEntrySpotRoutePackets.encodeJoinReply(
                                "actor", "ProbeActor", node, 10L)) {
            var decodedRequest = ZLinkActorEntrySpotRoutePackets.decodeJoinRequest(request);
            var decodedReply = ZLinkActorEntrySpotRoutePackets.decodeJoinReply(reply);
            assertEquals("actor", decodedRequest.actorId());
            assertEquals("ProbeActor", decodedRequest.actorType());
            assertEquals(node, decodedRequest.sourceNodeRid());
            assertEquals(9L, decodedRequest.sourceGeneration());
            assertEquals("actor", decodedReply.actorId());
            assertEquals("ProbeActor", decodedReply.actorType());
            assertEquals(node, decodedReply.targetNodeRid());
            assertEquals(10L, decodedReply.actorGeneration());
        }
    }

    @Test
    void malformedJoinMetadataReportsProtocolError() {
        try (Message malformed = Message.from("malformed metadata")) {
            assertEquals(
                    ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                    assertThrows(
                                    ZLinkFrameworkException.class,
                                    () ->
                                            ZLinkActorEntrySpotRoutePackets.decodeJoinRequest(
                                                    malformed))
                            .kind());
            assertEquals(
                    ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                    assertThrows(
                                    ZLinkFrameworkException.class,
                                    () ->
                                            ZLinkActorEntrySpotRoutePackets.decodeJoinReply(
                                                    malformed))
                            .kind());
        }
    }

    @Test
    void actorPacketAllowsEmptyNativeSourceSessionRoutingId() {
        ZLinkBackendActorRef actor =
                new ZLinkBackendActorRef(RoutingId.from("source"), "actor-1", 3);
        ZLinkActorReplyRoute route =
                new ZLinkActorReplyRoute(
                        actor, RoutingId.from("source"), RoutingId.from(new byte[0]), 41L, 0);
        try (Message payload = Message.from("payload")) {
            List<Message> parts =
                    ZLinkActorSpotRoutePackets.createActorPacketParts(
                            actor,
                            new ZLinkStreamHeader("ProbeReq", Map.of(), Optional.of(7L)),
                            payload,
                            route);
            try {
                ZLinkActorSpotRoutePackets.ActorPacket decoded =
                        ZLinkActorSpotRoutePackets.decodeActorPacket(parts);
                try {
                    assertEquals(0, decoded.replyRoute().sourceSessionRid().size());
                    assertEquals(41L, decoded.replyRoute().requestId());
                    assertNull(decoded.acceptedJournalRecord());
                } finally {
                    decoded.close();
                }
            } finally {
                parts.forEach(Message::close);
            }
        }
    }

    @Test
    void handoffActorPacketRoundTripsCanonicalAcceptedJournal() {
        ZLinkBackendActorRef actor =
                new ZLinkBackendActorRef(RoutingId.from("target"), "actor-1", 9);
        var source =
                ServiceWireV1.FrozenSourceIdentity.Case1.newBuilder()
                        .setSourceNodeRid(ByteString.copyFromUtf8("source"))
                        .setSourceNodeGeneration(1)
                        .setSourceOwnerId("owner")
                        .setSourceOwnerLeaseGeneration(1);
        var route =
                ServiceWireV1.ActorRouteFence.newBuilder()
                        .setActorId(actor.actorId())
                        .setActorObjectGeneration(actor.generation())
                        .setTargetNodeRid(ByteString.copyFromUtf8("target"))
                        .setTargetNodeGeneration(1)
                        .setExpectedAuthorityOwnerGeneration(1)
                        .setExpectedOwnerLeaseGeneration(1);
        var send =
                ServiceWireV1.FrozenRecordBody.Case9.newBuilder()
                        .setTargetActor(route)
                        .setPayloadDescriptor(
                                ServiceWireV1.PayloadDescriptor.newBuilder()
                                        .setPacketName("DeferredSend")
                                        .setContentType("application/octet-stream"));
        var frozen =
                ServiceWireV1.FrozenRecord.newBuilder()
                        .setSource(ServiceWireV1.FrozenSourceIdentity.newBuilder().setCase1(source))
                        .setOperationId(ServiceWireV1.OperationId.newBuilder().setHigh(0).setLow(1))
                        .setBody(ServiceWireV1.FrozenRecordBody.newBuilder().setCase9(send))
                        .build();
        byte[] journal = {4, 3, 2, 1};
        try (Message payload = Message.from("payload")) {
            List<Message> parts =
                    ZLinkActorSpotRoutePackets.createActorPacketParts(
                            actor,
                            new ZLinkStreamHeader("DeferredSend", Map.of(), Optional.empty()),
                            payload,
                            null,
                            17L,
                            new WireRecord(frozen, journal));
            try {
                ZLinkActorSpotRoutePackets.ActorPacket decoded =
                        ZLinkActorSpotRoutePackets.decodeActorPacket(parts);
                try {
                    assertEquals(17L, decoded.handoffArrivalIndex());
                    assertEquals("payload", decoded.payload().toUtf8String());
                    assertEquals(frozen, decoded.acceptedJournalRecord().header());
                    assertArrayEquals(journal, decoded.acceptedJournalRecord().payload());
                } finally {
                    decoded.close();
                }
            } finally {
                parts.forEach(Message::close);
            }
        }
    }

    @Test
    void forwardsTheReceivedFrozenRecordFieldBytes() {
        // Encoded with protoc, with the body field placed before source and operation ID.
        byte[] receivedHeader =
                HexFormat.of()
                        .parseHex(
                                "324e4a4c0a200a076163746f722d3110091a0674617267657421010000000000000028013001"
                                        + "12280a0c446566657272656453656e6412186170706c69636174696f6e2f6f637465742d73747265616d"
                                        + "0a1c0a1a0a06736f757263651101000000000000001a056f776e657220011a0b0900000000000000001001");
        byte[] journalPayload = {4, 3, 2, 1};
        var actor = new ZLinkBackendActorRef(RoutingId.from("target"), "actor-1", 9);
        var header = new ZLinkStreamHeader("DeferredSend", Map.of(), Optional.empty());
        try (var payload = Message.from("payload");
                var journalHead = Message.from(receivedHeader);
                var journalBody = Message.from(journalPayload)) {
            var incoming =
                    new ArrayList<>(
                            ZLinkActorSpotRoutePackets.createActorPacketParts(
                                    actor, header, payload, null));
            incoming.removeLast().close();
            incoming.add(ZLinkActorEntryTransferEnvelope.encode(List.of(journalHead, journalBody)));
            try (var decoded = ZLinkActorSpotRoutePackets.decodeActorPacket(incoming)) {
                var outgoing =
                        ZLinkActorSpotRoutePackets.createActorPacketParts(
                                actor,
                                header,
                                payload,
                                null,
                                null,
                                decoded.acceptedJournalRecord());
                try {
                    var forwarded = ZLinkActorEntryTransferEnvelope.decode(outgoing.getLast());
                    try {
                        assertArrayEquals(receivedHeader, forwarded.getFirst().toByteArray());
                        assertArrayEquals(journalPayload, forwarded.getLast().toByteArray());
                    } finally {
                        Message.closeAll(forwarded);
                    }
                } finally {
                    Message.closeAll(outgoing);
                }
            } finally {
                Message.closeAll(incoming);
            }
        }
    }

    /**
     * Spec 15 §4.2: the Join Accepted admission reply carries the target's advertised relocation
     * state chunk receive limit alongside {@code accepted}.
     */
    @Test
    void admissionReplyRoundTripsAcceptedAndAdvertisedChunkLimit() {
        var tail =
                ServiceWireV1.ActorJoinReplyTail.newBuilder()
                        .setCase1(
                                ServiceWireV1.ActorJoinReplyTail.Case1.newBuilder()
                                        .setSpotId("spot-1")
                                        .setSpotObjectGeneration(3L)
                                        .setMembershipEpoch(5L)
                                        .setReceiveChunkLimitBytes(32_768))
                        .build();
        try (Message reply = Message.from("payload")) {
            var frames = encodeJoinReply(tail, reply);
            try {
                assertEquals(1, frames.size());
                var decoded = readJoinReply(frames);
                var join = decoded.getTail().getCase2().getJoin();
                assertTrue(join.hasCase1());
                assertEquals("spot-1", join.getCase1().getSpotId());
                assertEquals(3L, join.getCase1().getSpotObjectGeneration());
                assertEquals(5L, join.getCase1().getMembershipEpoch());
                assertEquals(32_768L, join.getCase1().getReceiveChunkLimitBytes());
                var payload =
                        ZLinkServiceM6AWireCodec.decodeBorrowedReplyPayload(
                                decoded,
                                ZLinkServiceM6AWireCodec.serviceMessages(frames).payload());
                try {
                    assertEquals(1, payload.size());
                    assertArrayEquals(
                            "payload".getBytes(StandardCharsets.UTF_8),
                            payload.getFirst().toByteArray());
                } finally {
                    Message.closeAll(payload);
                }
            } finally {
                Message.closeAll(frames);
            }
        }
    }

    @Test
    void admissionReplyRoundTripsRejected() {
        var tail =
                ServiceWireV1.ActorJoinReplyTail.newBuilder()
                        .setCase2(ServiceWireV1.ActorJoinReplyTail.Case2.getDefaultInstance())
                        .build();
        try (Message reply = Message.from(new byte[0])) {
            var frames = encodeJoinReply(tail, reply);
            try {
                assertEquals(1, frames.size());
                var decoded = readJoinReply(frames);
                var join = decoded.getTail().getCase2().getJoin();
                assertFalse(join.hasCase1());
                assertTrue(join.hasCase2());
                var payload =
                        ZLinkServiceM6AWireCodec.decodeBorrowedReplyPayload(
                                decoded,
                                ZLinkServiceM6AWireCodec.serviceMessages(frames).payload());
                try {
                    assertEquals(1, payload.size());
                    assertEquals(0, payload.getFirst().toByteArray().length);
                } finally {
                    Message.closeAll(payload);
                }
            } finally {
                Message.closeAll(frames);
            }
        }
    }

    private static List<Message> encodeJoinReply(
            ServiceWireV1.ActorJoinReplyTail join, Message reply) {
        var tail =
                ServiceWireV1.RequestSpecificTail.newBuilder()
                        .setCase2(
                                ServiceWireV1.RequestSpecificTail.Case2.newBuilder().setJoin(join))
                        .build();
        return ZLinkServiceM6AWireCodec.encodeReplyParts(
                JOIN_CORRELATION, tail, JOIN, List.of(reply));
    }

    private static ServiceWireV1.Reply readJoinReply(List<Message> frames) {
        return ZLinkServiceM6AWireCodec.readReply(
                ZLinkServiceM6AWireCodec.serviceMessages(frames), JOIN, JOIN_CORRELATION);
    }
}
