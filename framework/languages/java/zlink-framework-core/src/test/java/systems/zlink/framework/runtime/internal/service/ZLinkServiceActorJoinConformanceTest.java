package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

final class ZLinkServiceActorJoinConformanceTest {
    @Test
    void generatedEncoderMatchesEveryCanonicalGoldenVector() throws Exception {
        var canonical = fixture().path("canonical");
        assertEquals(3, canonical.size());
        for (var entry : canonical) {
            String name = entry.path("name").asText();
            List<byte[]> expected = frames(entry.path("framesHex"));
            List<byte[]> actual = encodeFixture(name);
            assertEquals(expected.size(), actual.size(), name);
            for (int index = 0; index < expected.size(); index++) {
                assertArrayEquals(expected.get(index), actual.get(index), name + " frame " + index);
            }
            var decoded =
                    ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(expected.getFirst()));
            ZLinkServiceM6AWireCodec.validateRecord(
                    decoded, expected.size(), expected.size() == 2 ? expected.get(1).length : -1);
            assertEquals(
                    ServiceWireV1.ServiceRecord.CommandCase.ACTOR_JOIN, decoded.getCommandCase());
        }
    }

    @Test
    void generatedDecoderRejectsEveryMalformedGoldenVector() throws Exception {
        var reject = fixture().path("reject");
        assertEquals(3, reject.size());
        for (var entry : reject) {
            List<byte[]> malformed = frames(entry.path("framesHex"));
            var record =
                    ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(malformed.getFirst()));
            var failure =
                    assertThrows(
                            ZLinkServiceWireException.class,
                            () ->
                                    ZLinkServiceM6AWireCodec.validateRecord(
                                            record,
                                            malformed.size(),
                                            malformed.size() == 2 ? malformed.get(1).length : -1),
                            entry.path("name").asText());
            assertTrue(
                    failure.getMessage().startsWith(entry.path("rule").asText() + " "),
                    failure::getMessage);
        }
    }

    private static List<byte[]> encodeFixture(String name) {
        var actor =
                ServiceWireV1.ActorRouteFence.newBuilder()
                        .setActorId("actor")
                        .setActorObjectGeneration(2)
                        .setTargetNodeRid(ByteString.copyFrom(new byte[] {1, 2}))
                        .setTargetNodeGeneration(3)
                        .setExpectedAuthorityOwnerGeneration(4)
                        .setExpectedOwnerLeaseGeneration(5);
        var spot =
                ServiceWireV1.SpotRouteFence.newBuilder()
                        .setSpotId("spot")
                        .setSpotObjectGeneration(6)
                        .setTargetNodeRid(ByteString.copyFrom(new byte[] {7, 8}))
                        .setTargetNodeGeneration(9)
                        .setExpectedAuthorityOwnerGeneration(10)
                        .setExpectedOwnerLeaseGeneration(11);
        var join =
                ServiceWireV1.ActorJoin.newBuilder()
                        .setCorrelation(1)
                        .setActor(actor)
                        .setEntry(true)
                        .setTargetSpot(spot);
        byte[] payload =
                switch (name) {
                    case "no-payload" -> null;
                    case "json-payload" -> {
                        join.setPayloadDescriptor(
                                ServiceWireV1.PayloadDescriptor.newBuilder()
                                        .setPacketName("actor.join")
                                        .setContentType("application/json"));
                        yield "{\"name\":\"Ada\"}"
                                .getBytes(java.nio.charset.StandardCharsets.UTF_8);
                    }
                    case "non-json-payload" -> {
                        join.setPayloadDescriptor(
                                ServiceWireV1.PayloadDescriptor.newBuilder()
                                        .setPacketName("join.bin")
                                        .setContentType("application/x-zlink-test"));
                        yield new byte[] {0, (byte) 0xff, 0x10};
                    }
                    default -> throw new AssertionError("Unknown Actor Join golden " + name);
                };
        var record = ServiceWireV1.ServiceRecord.newBuilder().setActorJoin(join).build();
        ZLinkServiceM6AWireCodec.validateRecord(
                record, payload == null ? 1 : 2, payload == null ? -1 : payload.length);
        return payload == null
                ? List.of(record.toByteArray())
                : List.of(record.toByteArray(), payload);
    }

    private static List<byte[]> frames(JsonNode hexFrames) {
        List<byte[]> frames = new ArrayList<>();
        for (JsonNode frame : hexFrames) {
            frames.add(HexFormat.of().parseHex(frame.asText()));
        }
        return frames;
    }

    private static JsonNode fixture() throws IOException {
        return new ObjectMapper()
                .readTree(Files.readString(ZLinkWireFiles.golden("actor-join-request-v2.json")));
    }
}
