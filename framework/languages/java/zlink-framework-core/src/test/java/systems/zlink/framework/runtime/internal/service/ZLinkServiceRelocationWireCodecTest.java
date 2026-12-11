package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import java.nio.file.Files;
import java.util.Arrays;
import java.util.HexFormat;

final class ZLinkServiceRelocationWireCodecTest {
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
                        0);

        byte[] encoded = codec.encodeReplyRelay(expected);

        assertArrayEquals(golden("maintenanceReplyRelay"), encoded);
        assertEquals(expected, codec.decodeReplyRelay(encoded));
        assertThrows(
                IllegalArgumentException.class,
                () -> codec.decodeReplyRelay(Arrays.copyOf(encoded, encoded.length - 1)));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        codec.encodeReplyRelay(
                                new ZLinkServiceRelocationWireCodec.ReplyRelay(
                                        expected.operation(),
                                        expected.replyRouteId(),
                                        expected.relocation(),
                                        expected.targetAttemptGeneration(),
                                        expected.coordinator(),
                                        expected.participantId(),
                                        expected.sequence(),
                                        102,
                                        2)));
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

        assertArrayEquals(golden("replyRelayAlreadyTerminalAck"), encoded);
        assertEquals(expected, codec.decodeReplyRelayAck(encoded));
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
        var fixture = new ObjectMapper().readTree(Files.readString(ZLinkWireFiles.golden("reply-relay-v2.json")));
        for (var entry : fixture.path("canonical")) {
            if (name.equals(entry.path("name").asText())) {
                return HexFormat.of().parseHex(entry.path("framesHex").get(0).asText());
            }
        }
        throw new AssertionError("missing shared golden " + name);
    }
}
