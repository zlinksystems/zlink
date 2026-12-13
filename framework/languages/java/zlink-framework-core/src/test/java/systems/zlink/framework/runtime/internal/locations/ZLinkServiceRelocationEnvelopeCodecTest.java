package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import com.google.protobuf.CodedInputStream;
import com.google.protobuf.CodedOutputStream;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationEnvelopeCodec;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1;

import java.io.IOException;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.zip.CRC32C;

final class ZLinkServiceRelocationEnvelopeCodecTest {
    @Test
    void sharedGoldenRoundTripsByteIdentically() throws IOException {
        var golden = golden();
        byte[] encoded = golden.bytes();
        var received = golden.read(encoded);
        var envelope = received.envelope();

        assertEquals(0, envelope.relocationHigh());
        assertEquals(9, envelope.relocationLow());
        assertEquals(1, envelope.applicationVersion());
        assertEquals(3, envelope.applicationStates().size());
        assertEquals(1, envelope.applicationStates().get(0).participantId());
        assertEquals(2, envelope.applicationStates().get(1).participantId());
        assertEquals(3, envelope.applicationStates().get(2).participantId());
        assertEquals(1, envelope.savedWork().size());
        assertEquals(2, envelope.savedWork().getFirst().participantId());
        assertEquals(1, envelope.savedWork().getFirst().sequence());
        assertEquals(1, envelope.timerRegistrations().size());
        assertEquals(3, envelope.timerRegistrations().getFirst().participantId());
        assertEquals(1, envelope.pendingTimerTicks().size());
        assertEquals(3, envelope.pendingTimerTicks().getFirst().participantId());
        assertEquals(2, envelope.pendingTimerTicks().getFirst().sequence());
        assertArrayEquals(encoded, received.bytes());
        var chunked =
                new ZLinkServiceRelocationEnvelopeCodec.StreamReader(
                        golden.size(), golden.crc32c());
        for (byte value : encoded) {
            chunked.push(new byte[] {value});
        }
        var separatelyReceived = chunked.finish();
        assertArrayEquals(encoded, separatelyReceived.bytes());
        assertEquals(received, separatelyReceived);
        assertEquals(ByteString.copyFrom(encoded).hashCode(), received.hashCode());
        assertEquals(ByteString.copyFrom(encoded).hashCode(), separatelyReceived.hashCode());
        var input = CodedInputStream.newInstance(encoded);
        var root = ServiceWireV1.RelocationRecordHeader.parseFrom(input.readByteArray()).getRoot();
        var writer =
                new ZLinkServiceRelocationEnvelopeCodec.Writer(
                        root.getRelocation(), root.getObject(), root.getApplicationVersion());
        while (!input.isAtEnd()) {
            var header = ServiceWireV1.RelocationRecordHeader.parseFrom(input.readByteArray());
            writer.write(header.toBuilder(), input.readRawBytes((int) header.getPayloadLength()));
        }
        assertArrayEquals(encoded, writer.finish());
    }

    @Test
    void completeAndChunkedDecodersRejectCrossSectionReferenceMutations() throws IOException {
        byte[] membershipMutation =
                mutateGolden(
                        header ->
                                header.hasSavedWork()
                                        ? header.toBuilder()
                                                .setSavedWork(
                                                        header.getSavedWork().toBuilder()
                                                                .setParticipantId(4))
                                                .build()
                                        : header);
        assertThrows(
                IllegalArgumentException.class,
                () -> ZLinkRelocationStreamFixture.decode(membershipMutation));
        assertThrows(IllegalArgumentException.class, () -> pushChunks(membershipMutation));

        byte[] timerNameMutation =
                mutateGolden(
                        header ->
                                header.hasPendingTimerTick()
                                        ? header.toBuilder()
                                                .setPendingTimerTick(
                                                        header.getPendingTimerTick().toBuilder()
                                                                .setTimerName("x"))
                                                .build()
                                        : header);
        assertThrows(
                IllegalArgumentException.class,
                () -> ZLinkRelocationStreamFixture.decode(timerNameMutation));
        assertThrows(IllegalArgumentException.class, () -> pushChunks(timerNameMutation));
    }

    @Test
    void trailingBytesAreRejected() throws IOException {
        var golden = golden();
        byte[] trailing = Arrays.copyOf(golden.bytes(), golden.size() + 1);
        assertThrows(IllegalArgumentException.class, () -> golden.read(trailing));
    }

    @Test
    void sameLengthPayloadChangeFailsAgainstSenderChecksum() throws IOException {
        var golden = golden();
        byte[] changed = golden.bytes().clone();
        byte[] payload = "{\"id\":1}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        int hexOffset =
                HexFormat.of().formatHex(changed).indexOf(HexFormat.of().formatHex(payload));
        assertTrue(hexOffset > 0 && hexOffset % 2 == 0);
        int offset = hexOffset / 2;
        changed[offset + payload.length - 2] = '2';

        var failure = assertThrows(IllegalArgumentException.class, () -> golden.read(changed));
        assertTrue(failure.getMessage().contains("relocation-stream-crc32c"));
    }

    private static byte[] mutateGolden(
            java.util.function.UnaryOperator<ServiceWireV1.RelocationRecordHeader> mutation)
            throws IOException {
        var input = CodedInputStream.newInstance(golden().bytes());
        var bytes = new java.io.ByteArrayOutputStream();
        var output = CodedOutputStream.newInstance(bytes);
        while (!input.isAtEnd()) {
            var header = ServiceWireV1.RelocationRecordHeader.parseFrom(input.readByteArray());
            byte[] payload = input.readRawBytes((int) header.getPayloadLength());
            output.writeMessageNoTag(mutation.apply(header));
            output.writeRawBytes(payload);
        }
        output.flush();
        return bytes.toByteArray();
    }

    private static GoldenStream golden() throws IOException {
        var path = ZLinkWireFiles.golden("relocation-envelope-v2.json");
        var fixture = new ObjectMapper().readTree(Files.readString(path)).path("canonical").get(0);
        return new GoldenStream(
                HexFormat.of().parseHex(fixture.path("streamHex").asText()),
                fixture.path("streamLength").intValue(),
                fixture.path("streamCrc32c").longValue());
    }

    private record GoldenStream(byte[] bytes, int size, long crc32c) {
        ZLinkServiceRelocationEnvelopeCodec.StreamPayload read(byte[] received) {
            var reader = new ZLinkServiceRelocationEnvelopeCodec.StreamReader(size, crc32c);
            reader.push(received);
            return reader.finish();
        }
    }

    private static void pushChunks(byte[] encoded) {
        var checksum = new CRC32C();
        checksum.update(encoded);
        var reader =
                new ZLinkServiceRelocationEnvelopeCodec.StreamReader(
                        encoded.length, checksum.getValue());
        reader.push(Arrays.copyOfRange(encoded, 0, 2));
        reader.push(Arrays.copyOfRange(encoded, 2, encoded.length));
    }
}
