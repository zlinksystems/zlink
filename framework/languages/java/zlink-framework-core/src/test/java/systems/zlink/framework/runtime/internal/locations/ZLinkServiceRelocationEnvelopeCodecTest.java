package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.CodedInputStream;
import com.google.protobuf.CodedOutputStream;
import zlink.framework.service.v1.ServiceWireV1;

import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationEnvelopeCodec;
import systems.zlink.framework.runtime.protocol.ServiceWirePilotCodec;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.regex.Pattern;

final class ZLinkServiceRelocationEnvelopeCodecTest {
    private static final Pattern LOGICAL_HEX =
            Pattern.compile("\\\"logicalHex\\\"\\s*:\\s*\\\"([0-9a-f]+)\\\"");

    @Test
    void sharedGoldenRoundTripsByteIdentically() throws IOException {
        byte[] encoded = golden();
        var envelope = ZLinkServiceRelocationEnvelopeCodec.decode(encoded);
        var oldGolden = ServiceWirePilotCodec.decodeRelocationEnvelopeV1(List.of(legacyGolden()));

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
        assertArrayEquals(encoded, envelope.canonicalBytes());
        assertArrayEquals(encoded, ZLinkServiceRelocationEnvelopeCodec.encode(oldGolden));
    }

    @Test
    void handAndGeneratedDecodersRejectCrossSectionReferenceMutations() throws IOException {
        byte[] membershipMutation = mutateGolden(header -> header.hasSavedWork()
                ? header.toBuilder().setSavedWork(header.getSavedWork().toBuilder().setParticipantId(4)).build()
                : header);
        assertThrows(IllegalArgumentException.class, () -> ZLinkServiceRelocationEnvelopeCodec.decode(membershipMutation));
        byte[] legacyMembershipMutation = legacyGolden();
        legacyMembershipMutation[132] = 4;
        assertThrows(IOException.class, () -> ServiceWirePilotCodec.decodeRelocationEnvelopeV1(List.of(legacyMembershipMutation)));

        byte[] timerNameMutation = mutateGolden(header -> header.hasPendingTimerTick()
                ? header.toBuilder().setPendingTimerTick(header.getPendingTimerTick().toBuilder().setTimerName("x")).build()
                : header);
        assertThrows(IllegalArgumentException.class, () -> ZLinkServiceRelocationEnvelopeCodec.decode(timerNameMutation));
        byte[] legacyTimerNameMutation = legacyGolden();
        legacyTimerNameMutation[402] = 'x';
        assertThrows(IOException.class, () -> ServiceWirePilotCodec.decodeRelocationEnvelopeV1(List.of(legacyTimerNameMutation)));
    }

    @Test
    void trailingBytesAreRejected() throws IOException {
        byte[] encoded = golden();
        byte[] trailing = Arrays.copyOf(encoded, encoded.length + 1);
        assertThrows(
                IllegalArgumentException.class,
                () -> ZLinkServiceRelocationEnvelopeCodec.decode(trailing));
    }

    private static byte[] mutateGolden(java.util.function.UnaryOperator<ServiceWireV1.RelocationRecordHeader> mutation)
            throws IOException {
        var input = CodedInputStream.newInstance(golden());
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

    private static byte[] golden() throws IOException {
        var path = ZLinkWireFiles.golden("relocation-envelope-v2.json");
        var fixture = new ObjectMapper().readTree(Files.readString(path));
        return HexFormat.of().parseHex(fixture.path("canonical").get(0).path("streamHex").asText());
    }

    private static byte[] legacyGolden() throws IOException {
        String json = Files.readString(sharedFixturePath());
        var match = LOGICAL_HEX.matcher(json);
        if (!match.find()) {
            throw new IllegalStateException("shared relocation logicalHex is missing");
        }
        return HexFormat.of().parseHex(match.group(1));
    }

    private static Path sharedFixturePath() {
        return ZLinkWireFiles.golden("relocation-envelope-v1.json");
    }
}
