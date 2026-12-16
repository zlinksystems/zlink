package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.HexFormat;

final class ZLinkServiceWireCodecTest {
    @Test
    void generatedServiceRecordsMatchSharedLivenessFrames() throws Exception {
        var fixture =
                new ObjectMapper()
                        .readTree(
                                Files.readString(
                                        ZLinkWireFiles.golden("service-decoder-fixtures-v2.json")));
        assertEquals(3, fixture.path("canonical").size());
        assertEquals(8, fixture.path("reject").size());

        long probeId = 0x0102030405060708L;
        var expected =
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setLivenessProbe(
                                ServiceWireV1.LivenessProbe.newBuilder().setProbeId(probeId))
                        .build();
        var expectedAck =
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setLivenessAck(ServiceWireV1.LivenessAck.newBuilder().setProbeId(probeId))
                        .build();
        int controls = 0;
        for (var entry : fixture.path("canonical")) {
            var frames = entry.path("framesHex");
            if (entry.has("enum")) continue;
            assertEquals(1, frames.size());
            byte[] head = HexFormat.of().parseHex(frames.get(0).asText());
            var record = ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(head));
            ZLinkServiceM6AWireCodec.validateRecord(record, 1, -1);
            var control =
                    switch (entry.path("name").asText()) {
                        case "livenessProbe" -> expected;
                        case "livenessAck" -> expectedAck;
                        default -> throw new AssertionError("Unexpected liveness fixture " + entry);
                    };
            assertEquals(control, record);
            assertArrayEquals(head, ZLinkServiceM6AWireCodec.encodeRecord(control));
            controls++;
        }
        assertEquals(2, controls);
        for (var entry : fixture.path("reject")) {
            var frames = entry.path("framesHex");
            byte[] head = HexFormat.of().parseHex(frames.get(0).asText());
            int payloadSize = frames.size() == 2 ? frames.get(1).asText().length() / 2 : -1;
            assertThrows(
                    ZLinkServiceWireException.class,
                    () ->
                            ZLinkServiceM6AWireCodec.validateRecord(
                                    ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(head)),
                                    frames.size(),
                                    payloadSize),
                    entry.path("name").asText());
        }
    }

    @Test
    void decodedV2RoutingIdDoesNotAliasReceiveStorage() throws Exception {
        var fixture =
                new ObjectMapper()
                        .readTree(
                                Files.readString(
                                        ZLinkWireFiles.golden("bound-session-close-v2.json")));
        var raw =
                HexFormat.of()
                        .parseHex(
                                fixture.required("canonical")
                                        .get(0)
                                        .required("framesHex")
                                        .get(0)
                                        .asText());
        var record = ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(raw));
        ZLinkServiceM6AWireCodec.validateRecord(record, 1, -1);
        java.util.Arrays.fill(raw, (byte) 0);
        assertArrayEquals(
                HexFormat.of().parseHex("00ff01"),
                record.getBoundSessionClose().getSession().getSessionOwnerNodeRid().toByteArray());
    }

    @Test
    void legacyMagicAndFlagsFailProtobufParsing() {
        byte[] legacy = {0x5a, 0x4d, 1, 1, 0x10};
        assertThrows(
                ZLinkServiceWireException.class,
                () -> ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(legacy)));
    }
}
