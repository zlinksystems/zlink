package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.CodedInputStream;
import com.google.protobuf.CodedOutputStream;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.internal.service.ServiceWireValidator;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

final class ZLinkCanonicalRelocationControlCodecTest {
    @Test
    void sharedCanonicalControlsRoundTripByteForByte() throws Exception {
        var fixture = fixture();
        assertEquals(11, fixture.path("canonical").size());
        for (var entry : fixture.path("canonical")) {
            var frames = frames(entry);
            var name = entry.path("name").asText();
            var encoded = reencode(frames);
            assertEquals(1, encoded.size(), name);
            assertArrayEquals(wireBytes(frames), encoded.getFirst(), name);
            var truncated = new ArrayList<>(frames);
            var head = frames.getFirst();
            truncated.set(0, Arrays.copyOf(head, head.length - 1));
            assertThrows(IllegalArgumentException.class, () -> reencode(truncated), name);
        }
    }

    @Test
    void sharedMalformedVectorsAreRejected() throws Exception {
        var fixture = fixture();
        assertEquals(5, fixture.path("reject").size());
        for (var entry : fixture.path("reject")) {
            var failure =
                    assertThrows(
                            IllegalArgumentException.class,
                            () -> reencode(frames(entry)),
                            entry.path("name").asText());
            assertFalse(failure.getMessage().isEmpty());
        }
    }

    @Test
    void frozenFieldPreservesReceivedProtobufFieldOrder() throws Exception {
        var frames = frames(byName(fixture(), "relocationDataPostCaptureIngress"));
        var golden = ServiceWireV1.ServiceRecord.parseFrom(frames.getFirst());
        byte[] frozen = golden.getRelocationData().getRecord().toByteArray();
        var input = CodedInputStream.newInstance(frozen);
        input.skipField(input.readTag());
        int firstFieldEnd = input.getTotalBytesRead();
        int remaining = frozen.length - firstFieldEnd;
        byte[] reordered = new byte[frozen.length];
        System.arraycopy(frozen, firstFieldEnd, reordered, 0, remaining);
        System.arraycopy(frozen, 0, reordered, remaining, firstFieldEnd);

        var dataBytes = new ByteArrayOutputStream();
        var data = CodedOutputStream.newInstance(dataBytes);
        golden.getRelocationData().toBuilder().clearRecord().build().writeTo(data);
        data.writeByteArray(ServiceWireV1.RelocationData.RECORD_FIELD_NUMBER, reordered);
        data.flush();

        var headBytes = new ByteArrayOutputStream();
        var head = CodedOutputStream.newInstance(headBytes);
        head.writeByteArray(
                ServiceWireV1.ServiceRecord.RELOCATION_DATA_FIELD_NUMBER, dataBytes.toByteArray());
        head.flush();
        frames.set(0, headBytes.toByteArray());

        assertEquals(golden, parse(frames));
        assertFalse(Arrays.equals(frozen, reordered));
        assertArrayEquals(
                reordered,
                ZLinkServiceM6AWireCodec.relocationFrozenField(ByteBuffer.wrap(frames.getFirst()))
                        .toByteArray());
    }

    @Test
    void reservedCommandsAndWrongSenderRoleAreRejected() throws Exception {
        var fixture = fixture();
        var cutover = parse(frames(byName(fixture, "relocationCutover"))).getRelocationCutover();
        for (int reserved : new int[] {32, 35, 41}) {
            var buffer = new ByteArrayOutputStream();
            var writer = CodedOutputStream.newInstance(buffer);
            writer.writeByteArray(reserved, cutover.toByteArray());
            writer.flush();
            assertThrows(
                    IllegalArgumentException.class, () -> reencode(List.of(buffer.toByteArray())));
        }
        byte[] unrelated =
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setLivenessProbe(ServiceWireV1.LivenessProbe.newBuilder().setProbeId(1))
                        .build()
                        .toByteArray();
        assertThrows(IllegalArgumentException.class, () -> reencode(List.of(unrelated)));

        var ready = parse(frames(byName(fixture, "relocationReady")));
        byte[] wrongSender =
                ready.toBuilder()
                        .setRelocationReady(
                                ready.getRelocationReady().toBuilder()
                                        .setSenderRole(
                                                ServiceWireV1.RelocationRole
                                                        .RELOCATION_ROLE_SOURCE))
                        .build()
                        .toByteArray();
        assertThrows(IllegalArgumentException.class, () -> reencode(List.of(wrongSender)));
        var prepare = parse(frames(byName(fixture, "relocationPrepareRestore")));
        byte[] wrongInitiator =
                prepare.toBuilder()
                        .setRelocationPrepare(
                                prepare.getRelocationPrepare().toBuilder()
                                        .setInitiatorRole(
                                                ServiceWireV1.RelocationRole
                                                        .RELOCATION_ROLE_TARGET))
                        .build()
                        .toByteArray();
        assertThrows(IllegalArgumentException.class, () -> reencode(List.of(wrongInitiator)));
    }

    private static List<byte[]> reencode(List<byte[]> frames) {
        var record = parse(frames);
        return switch (record.getCommandCase()) {
            case RELOCATION_READY ->
                    List.of(
                            ZLinkCanonicalRelocationProtocolTest.encodeReady(
                                    ZLinkCanonicalRelocationProtocol.projectReady(
                                            record.getRelocationReady())));
            case RELOCATION_FAILED ->
                    List.of(
                            ZLinkCanonicalRelocationProtocolTest.encodeFailed(
                                    ZLinkCanonicalRelocationProtocol.projectFailed(
                                            record.getRelocationFailed())));
            case RELOCATION_DATA ->
                    ZLinkCanonicalRelocationProtocolTest.encodeData(
                            ZLinkCanonicalRelocationProtocol.projectData(
                                    record.getRelocationData(),
                                    ZLinkServiceM6AWireCodec.hasPayloadDescriptor(record)
                                            ? payload(frames)
                                            : null,
                                    ZLinkServiceM6AWireCodec.relocationFrozenField(
                                            ByteBuffer.wrap(frames.getFirst()))));
            case RELOCATION_CUTOVER ->
                    List.of(
                            ZLinkCanonicalRelocationProtocolTest.encodeCutover(
                                    ZLinkCanonicalRelocationProtocol.projectCutover(
                                            record.getRelocationCutover())));
            case RELOCATION_PREPARE ->
                    List.of(
                            ZLinkCanonicalRelocationProtocolTest.encodePrepare(
                                    ZLinkCanonicalRelocationProtocol.projectPrepare(
                                            record.getRelocationPrepare())));
            case RELOCATION_STATE ->
                    List.of(
                            ZLinkCanonicalRelocationProtocolTest.encodeState(
                                    ZLinkCanonicalRelocationProtocol.projectState(
                                            record.getRelocationState())));
            default -> throw new IllegalArgumentException("unexpected relocation control");
        };
    }

    private static byte[] wireBytes(List<byte[]> frames) {
        return ZLinkWireFiles.serviceRecord(frames.getFirst(), payload(frames));
    }

    private static byte[] payload(List<byte[]> frames) {
        return frames.size() == 2 ? frames.get(1) : new byte[0];
    }

    private static ServiceWireV1.ServiceRecord parse(List<byte[]> frames) {
        var record = ZLinkServiceM6AWireCodec.parseHead(ByteBuffer.wrap(frames.getFirst()));
        ZLinkServiceM6AWireCodec.validatePayload(
                record, payload(frames).length, ServiceWireValidator.NO_CONTEXT);
        return record;
    }

    private static List<byte[]> frames(JsonNode entry) {
        List<byte[]> frames = new ArrayList<>();
        for (var frame : entry.path("framesHex"))
            frames.add(HexFormat.of().parseHex(frame.asText()));
        return frames;
    }

    private static JsonNode byName(JsonNode fixture, String name) {
        for (var entry : fixture.path("canonical")) {
            if (name.equals(entry.path("name").asText())) return entry;
        }
        throw new IllegalArgumentException("missing vector " + name);
    }

    private static JsonNode fixture() throws Exception {
        return new ObjectMapper()
                .readTree(Files.readString(ZLinkWireFiles.golden("relocation-control-v2.json")));
    }
}
