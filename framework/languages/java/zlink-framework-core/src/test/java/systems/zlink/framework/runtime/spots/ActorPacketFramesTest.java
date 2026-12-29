package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime.LocalActorReply;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.EnumSet;
import java.util.Map;
import java.util.Optional;

final class ActorPacketFramesTest {
    @Test
    void actorErrorEncoderFollowsSharedVectors() throws Exception {
        var fixture =
                new ObjectMapper()
                        .readTree(
                                java.nio.file.Files.readString(
                                        ZLinkWireFiles.conformance("actor-error-payload-v1.json")));
        var request =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.REQUEST,
                        ZLinkStreamCodec.MESSAGE_PACK,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.of(1L),
                        "ActorAsk",
                        Map.of());
        try (var headerPart = Message.from(ZLinkStreamHeaderCodec.encode(request))) {
            var header = ActorPacketFrames.decode(actorReceived(headerPart));
            for (var vector : fixture.get("cases")) {
                if (!vector.get("valid").asBoolean()) continue;
                var kind = ZLinkFrameworkErrorKind.fromValue(vector.get("expectedKind").asInt());
                try (var reply =
                        ActorPacketFrames.encodeError(
                                header,
                                new ZLinkFrameworkException(
                                        kind, vector.get("message").asText()))) {
                    var frame = ZLinkStreamFrameCodec.tryDecode(reply.toByteArray()).orElseThrow();
                    assertEquals(
                            ZLinkStreamCodec.JSON,
                            ZLinkStreamHeaderCodec.decodeOrPlain(frame.header()).codec());
                    var body = new ObjectMapper().readTree(frame.body());
                    assertEquals(vector.get("code").asText(), body.get("code").asText());
                    assertEquals(vector.get("message").asText(), body.get("message").asText());
                }
            }
        }
    }

    @Test
    void actorHeaderRejectsPlainPacketNamesAndMalformedStreamHeaders() {
        for (byte[] bytes :
                new byte[][] {
                    "ActorReq".getBytes(StandardCharsets.UTF_8), new byte[] {(byte) 0xf2, 2, 1, 0}
                }) {
            try (Message headerPart = Message.from(bytes)) {
                assertThrows(
                        IllegalArgumentException.class,
                        () -> ActorPacketFrames.decode(actorReceived(headerPart)));
            }
        }
    }

    @Test
    void actorReplyWithoutStreamSequenceRejectsSuccessAndFramesError() throws IOException {
        ZLinkStreamHeader request =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.SEND,
                        ZLinkStreamCodec.PROTOBUF,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.empty(),
                        "ActorReq",
                        Map.of());
        try (Message headerPart = Message.from(ZLinkStreamHeaderCodec.encode(request));
                Message payload = Message.from("reply".getBytes(StandardCharsets.UTF_8));
                Message error =
                        ActorPacketFrames.encodeError(
                                ActorPacketFrames.decode(actorReceived(headerPart)),
                                new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.NOT_FOUND, "handler missing"))) {
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            ActorPacketFrames.encodeReply(
                                    ActorPacketFrames.decode(actorReceived(headerPart)), payload));
            DecodedFrame failure = decodeFrame(error);
            assertEquals(ZLinkStreamMessageKind.ERROR, failure.header().kind());
            assertEquals(ZLinkStreamCodec.JSON, failure.header().codec());
            assertEquals("", failure.header().packetName());
            assertTrue(failure.header().requestSequence().isEmpty());
            assertEquals(
                    Map.of("code", "not_found", "message", "handler missing"),
                    new ObjectMapper().readValue(failure.body(), Map.class));
        }
    }

    @Test
    void streamActorPacketHeaderKeepsMetadataAndCompressionFlagForForwarding() {
        ZLinkStreamHeader request =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.REQUEST,
                        ZLinkStreamCodec.JSON,
                        EnumSet.of(ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED),
                        Optional.of(7L),
                        "ActorReq",
                        Map.of("trace-id", "trace-1"));
        try (Message headerPart = Message.from(ZLinkStreamHeaderCodec.encode(request))) {
            ActorPacketFrames.Header decoded = ActorPacketFrames.decode(actorReceived(headerPart));
            ZLinkStreamHeader forwarded = decoded.toStreamHeader();

            assertEquals(Map.of("trace-id", "trace-1"), forwarded.metadata());
            assertTrue(forwarded.flags().contains(ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED));
            assertEquals(Optional.of(7L), forwarded.requestSequence());
        }
    }

    @Test
    void actorReplyDoesNotCopyMetadataOrClaimUnappliedCompression() {
        ZLinkStreamHeader request =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.REQUEST,
                        ZLinkStreamCodec.JSON,
                        EnumSet.of(ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED),
                        Optional.of(7L),
                        "ActorReq",
                        Map.of("trace-id", "trace-1"));
        try (Message headerPart = Message.from(ZLinkStreamHeaderCodec.encode(request));
                Message payload = Message.from("reply".getBytes());
                Message frame =
                        ActorPacketFrames.encodeReply(
                                ActorPacketFrames.decode(actorReceived(headerPart)), payload)) {
            DecodedFrame decoded = decodeFrame(frame);

            assertEquals(ZLinkStreamMessageKind.RESPONSE, decoded.header().kind());
            assertEquals(Map.of(), decoded.header().metadata());
            assertFalse(
                    decoded.header().flags().contains(ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED));
            assertEquals("reply", new String(decoded.body(), StandardCharsets.UTF_8));
        }
    }

    @Test
    void actorReplyCarriesTheDeclaredReplyCodecInsteadOfTheRequestCodec() {
        ZLinkStreamHeader request =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.REQUEST,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.of(7L),
                        "ActorReq",
                        Map.of());
        try (Message headerPart = Message.from(ZLinkStreamHeaderCodec.encode(request));
                Message payload = Message.from("reply".getBytes());
                Message frame =
                        ActorPacketFrames.encodeReply(
                                ActorPacketFrames.decode(actorReceived(headerPart)),
                                payload,
                                "DeclaredReply",
                                ZLinkStreamCodec.PROTOBUF)) {
            DecodedFrame decoded = decodeFrame(frame);

            assertEquals(ZLinkStreamCodec.PROTOBUF, decoded.header().codec());
            assertEquals("reply", new String(decoded.body(), StandardCharsets.UTF_8));
        }
    }

    @Test
    void routedActorReplyPreservesDeclaredCodecAcrossTheInternalRoute() {
        ZLinkStreamHeader request =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.REQUEST,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.of(7L),
                        "ActorReq",
                        Map.of());
        try (Message payload = Message.from("reply".getBytes());
                Message frame =
                        ActorPacketFrames.encodeRoutedReply(
                                request, new LocalActorReply(payload, ZLinkStreamCodec.PROTOBUF))) {
            LocalActorReply decoded = ActorPacketFrames.decodeRoutedReply(request, frame);
            try (Message decodedPayload = decoded.payload()) {
                assertEquals(ZLinkStreamCodec.PROTOBUF, decoded.codec());
                assertEquals("reply", decodedPayload.toUtf8String());
            }
        }
    }

    @Test
    void routedActorReplyRejectsTheLegacyRawPayloadInsteadOfEchoingRequestCodec() {
        ZLinkStreamHeader request =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.REQUEST,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.of(7L),
                        "ActorReq",
                        Map.of());
        try (Message rawReply = Message.from("reply".getBytes())) {
            ZLinkFrameworkException failure =
                    assertThrows(
                            ZLinkFrameworkException.class,
                            () -> ActorPacketFrames.decodeRoutedReply(request, rawReply));
            assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, failure.kind());
        }
    }

    @Test
    void streamActorErrorUsesTheCommonJsonEnvelope() {
        ZLinkStreamHeader request =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.REQUEST,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.of(7L),
                        "ActorReq",
                        Map.of());
        try (Message headerPart = Message.from(ZLinkStreamHeaderCodec.encode(request));
                Message frame =
                        ActorPacketFrames.encodeError(
                                ActorPacketFrames.decode(actorReceived(headerPart)),
                                new IllegalStateException("handler failed"))) {
            DecodedFrame decoded = decodeFrame(frame);

            assertEquals(ZLinkStreamMessageKind.ERROR, decoded.header().kind());
            assertEquals(ZLinkStreamCodec.JSON, decoded.header().codec());
            try {
                var json = new ObjectMapper().readTree(decoded.body());
                assertEquals("internal_failure", json.get("code").asText());
                assertEquals("The request failed.", json.get("message").asText());
            } catch (IOException failure) {
                throw new AssertionError("error payload is not JSON", failure);
            }
        }
    }

    @Test
    void streamActorFrameworkErrorUsesTheCommonWireCode() {
        ZLinkStreamHeader request =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.REQUEST,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.of(7L),
                        "ActorReq",
                        Map.of());
        try (Message headerPart = Message.from(ZLinkStreamHeaderCodec.encode(request));
                Message frame =
                        ActorPacketFrames.encodeError(
                                ActorPacketFrames.decode(actorReceived(headerPart)),
                                new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.NOT_FOUND,
                                        "actor was not found"))) {
            DecodedFrame decoded = decodeFrame(frame);

            try {
                var json = new ObjectMapper().readTree(decoded.body());
                assertEquals("not_found", json.get("code").asText());
                assertEquals("actor was not found", json.get("message").asText());
            } catch (IOException failure) {
                throw new AssertionError("error payload is not JSON", failure);
            }
        }
    }

    private static ZLinkBackendActorReceived actorReceived(Message headerPart) {
        return new ZLinkBackendActorReceived(
                new ZLinkBackendActorRef(RoutingId.from("actor-node"), "actor-a", 1),
                RoutingId.from("session-node"),
                RoutingId.from("session"),
                Optional.empty(),
                42,
                0,
                Message.from(headerPart),
                true);
    }

    private static DecodedFrame decodeFrame(Message frame) {
        ZLinkStreamFrameCodec.DecodedFrame decoded =
                ZLinkStreamFrameCodec.tryDecode(frame.toByteArray()).orElseThrow();
        return new DecodedFrame(
                ZLinkStreamHeaderCodec.decodeOrPlain(decoded.header()), decoded.body());
    }

    private record DecodedFrame(ZLinkStreamHeader header, byte[] body) {}
}
