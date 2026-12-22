package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

final class ZLinkServiceRelocationWireCodecTest {
    @Test
    void unreadableStoredReplyIsDataLost() {
        var codec = new ZLinkServiceRelocationWireCodec();
        // An incomplete part count and a complete envelope with an invalid protobuf head.
        for (byte[] corrupt : List.of(new byte[] {0}, new byte[] {0, 0, 0, 1, 0, 0, 0, 1, 0})) {
            var failure =
                    assertThrows(
                            ZLinkFrameworkException.class, () -> codec.decodeStoredReply(corrupt));
            assertEquals(ZLinkFrameworkErrorKind.DATA_LOST, failure.kind());
        }
    }

    @Test
    void command33MatchesSharedGoldenByteForByte() throws Exception {
        var codec = new ZLinkServiceRelocationWireCodec();
        var coordinator =
                new ZLinkServiceRelocationWireCodec.CoordinatorFence(
                        "coordinator", 7, RoutingId.from("node-a"), 11, "store-3");
        var expected =
                new ZLinkServiceRelocationWireCodec.ReplyRelay(
                        new ZLinkServiceRelocationWireCodec.Operation(1, 2),
                        3,
                        new ZLinkServiceRelocationWireCodec.RelocationId(4, 5),
                        6,
                        coordinator,
                        8,
                        9,
                        101,
                        FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE);

        byte[] golden = golden("maintenanceReplyRelay");
        var encoded =
                codec.encodeReplyRelayFrames(
                        new ZLinkServiceRelocationWireCodec.StoredReply(expected, null, null));

        assertEquals(1, encoded.size());
        assertArrayEquals(ZLinkWireFiles.serviceRecord(golden), encoded.getFirst());
        assertEquals(
                expected,
                codec.decodeReplyRelayFrames(List.of(ZLinkWireFiles.serviceRecord(golden)))
                        .relay());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        codec.decodeReplyRelayFrames(
                                List.of(
                                        ZLinkWireFiles.serviceRecord(
                                                Arrays.copyOf(golden, golden.length - 1)))));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        codec.encodeReplyRelayFrames(
                                new ZLinkServiceRelocationWireCodec.StoredReply(
                                        new ZLinkServiceRelocationWireCodec.ReplyRelay(
                                                expected.operation(),
                                                expected.replyRouteId(),
                                                expected.relocation(),
                                                expected.targetAttemptGeneration(),
                                                expected.coordinator(),
                                                expected.participantId(),
                                                expected.sequence(),
                                                102,
                                                FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED_VALUE),
                                        null,
                                        null)));
    }

    @Test
    void forwardingStoredReplyPreservesReceivedProtobufFieldOrder() throws Exception {
        var codec = new ZLinkServiceRelocationWireCodec();
        byte[] golden = golden("maintenanceReplyRelay");
        // Move the two-byte terminal field to the beginning of the reply body.
        byte[] received = golden.clone();
        System.arraycopy(golden, golden.length - 2, received, 3, 2);
        System.arraycopy(golden, 3, received, 5, golden.length - 5);
        assertEquals(
                codec.decodeReplyRelayFrames(List.of(ZLinkWireFiles.serviceRecord(golden))).relay(),
                codec.decodeReplyRelayFrames(List.of(ZLinkWireFiles.serviceRecord(received)))
                        .relay());
        byte[] part = ZLinkWireFiles.serviceRecord(received);
        byte[] stored =
                ByteBuffer.allocate(8 + part.length)
                        .putInt(1)
                        .putInt(part.length)
                        .put(part)
                        .array();

        assertArrayEquals(
                part, codec.encodeReplyRelayFrames(codec.decodeStoredReply(stored)).getFirst());
    }

    @Test
    void command46MatchesSharedGoldenAndRejectsOpenStatus() throws Exception {
        var codec = new ZLinkServiceRelocationWireCodec();
        var coordinator =
                new ZLinkServiceRelocationWireCodec.CoordinatorFence(
                        "coordinator", 7, RoutingId.from("node-a"), 11, "store-3");
        var expected =
                new ZLinkServiceRelocationWireCodec.ReplyRelayAck(
                        new ZLinkServiceRelocationWireCodec.RelocationId(4, 5),
                        coordinator,
                        new ZLinkServiceRelocationWireCodec.Operation(1, 2),
                        3,
                        new ZLinkServiceRelocationWireCodec.RequestSourceFence(
                                "source", 13, RoutingId.from("node-s"), 17),
                        2);

        byte[] encoded = codec.encodeReplyRelayAck(expected);

        byte[] golden = golden("replyRelayAlreadyTerminalAck");
        assertArrayEquals(ZLinkWireFiles.serviceRecord(golden), encoded);
        var record = ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(encoded));
        ZLinkServiceM6AWireCodec.validatePayload(record, 0, ServiceWireValidator.NO_CONTEXT);
        assertEquals(expected, codec.projectReplyRelayAck(record.getReplyRelayAck()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        codec.encodeReplyRelayAck(
                                new ZLinkServiceRelocationWireCodec.ReplyRelayAck(
                                        expected.relocation(), expected.coordinator(),
                                        expected.operation(), expected.replyRouteId(),
                                        expected.requestSource(), 0)));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        codec.encodeReplyRelayAck(
                                new ZLinkServiceRelocationWireCodec.ReplyRelayAck(
                                        expected.relocation(), expected.coordinator(),
                                        expected.operation(), 0,
                                        expected.requestSource(), expected.status())));
    }

    private static byte[] golden(String name) throws Exception {
        var fixture =
                new ObjectMapper()
                        .readTree(Files.readString(ZLinkWireFiles.golden("reply-relay-v2.json")));
        for (var entry : fixture.path("canonical")) {
            if (name.equals(entry.path("name").asText())) {
                return HexFormat.of().parseHex(entry.path("framesHex").get(0).asText());
            }
        }
        throw new AssertionError("missing shared golden " + name);
    }
}
