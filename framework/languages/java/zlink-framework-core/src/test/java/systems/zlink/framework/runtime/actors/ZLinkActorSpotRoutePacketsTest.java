package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import zlink.framework.service.v1.ServiceWireV1;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Optional;

final class ZLinkActorSpotRoutePacketsTest {
    private static final long JOIN_CORRELATION = 42L;
    private static final int JOIN = ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_ACTOR_JOIN_VALUE;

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
    void malformedJoinAndTransferMetadataReportProtocolError() {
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
            assertEquals(
                    ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                    assertThrows(
                                    ZLinkFrameworkException.class,
                                    () ->
                                            ZLinkActorSpotRoutePackets.decodeTransferRequest(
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
        byte[] journal = new byte[] {4, 3, 2, 1};
        try (Message payload = Message.from("payload")) {
            List<Message> parts =
                    ZLinkActorSpotRoutePackets.createActorPacketParts(
                            actor,
                            new ZLinkStreamHeader("DeferredSend", Map.of(), Optional.empty()),
                            payload,
                            null,
                            17L,
                            journal);
            try {
                ZLinkActorSpotRoutePackets.ActorPacket decoded =
                        ZLinkActorSpotRoutePackets.decodeActorPacket(parts);
                try {
                    assertEquals(17L, decoded.handoffArrivalIndex());
                    assertArrayEquals(journal, decoded.acceptedJournalRecord());
                } finally {
                    decoded.close();
                }
            } finally {
                parts.forEach(Message::close);
            }
        }
    }

    /**
     * Spec 15 §4.2: the Join Accepted admission reply carries the target's advertised relocation
     * state chunk receive limit alongside {@code accepted}.
     */
    @Test
    void admissionReplyRoundTripsAcceptedAndAdvertisedChunkLimit() {
        var tail = ServiceWireV1.ActorJoinReplyTail.newBuilder()
                .setCase1(ServiceWireV1.ActorJoinReplyTail.Case1.newBuilder()
                        .setSpotId("spot-1").setSpotObjectGeneration(3L)
                        .setMembershipEpoch(5L).setReceiveChunkLimitBytes(32_768))
                .build();
        try (Message reply = Message.from("payload")) {
            var frames = encodeJoinReply(tail, reply);
            try {
                assertEquals(2, frames.size());
                var decoded = readJoinReply(frames);
                var join = decoded.getTail().getCase2().getJoin();
                assertTrue(join.hasCase1());
                assertEquals("spot-1", join.getCase1().getSpotId());
                assertEquals(3L, join.getCase1().getSpotObjectGeneration());
                assertEquals(5L, join.getCase1().getMembershipEpoch());
                assertEquals(32_768L, join.getCase1().getReceiveChunkLimitBytes());
                var payload = ZLinkServiceM6AWireCodec.decodeBorrowedReplyPayload(decoded, frames.get(1));
                try {
                    assertEquals(1, payload.size());
                    assertArrayEquals(
                            "payload".getBytes(StandardCharsets.UTF_8), payload.getFirst().toByteArray());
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
        var tail = ServiceWireV1.ActorJoinReplyTail.newBuilder()
                .setCase2(ServiceWireV1.ActorJoinReplyTail.Case2.getDefaultInstance()).build();
        try (Message reply = Message.from(new byte[0])) {
            var frames = encodeJoinReply(tail, reply);
            try {
                assertEquals(2, frames.size());
                var decoded = readJoinReply(frames);
                var join = decoded.getTail().getCase2().getJoin();
                assertFalse(join.hasCase1());
                assertTrue(join.hasCase2());
                var payload = ZLinkServiceM6AWireCodec.decodeBorrowedReplyPayload(decoded, frames.get(1));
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

    private static List<Message> encodeJoinReply(ServiceWireV1.ActorJoinReplyTail join, Message reply) {
        var tail = ServiceWireV1.RequestSpecificTail.newBuilder()
                .setCase2(ServiceWireV1.RequestSpecificTail.Case2.newBuilder().setJoin(join))
                .build();
        return ZLinkServiceM6AWireCodec.encodeReplyParts(JOIN_CORRELATION, tail, JOIN, List.of(reply));
    }

    private static ServiceWireV1.Reply readJoinReply(List<Message> frames) {
        return ZLinkServiceM6AWireCodec.readReply(
                frames.getFirst().dataBuffer(), frames.size(), frames.get(1).dataBuffer().remaining(),
                JOIN, JOIN_CORRELATION);
    }
}
