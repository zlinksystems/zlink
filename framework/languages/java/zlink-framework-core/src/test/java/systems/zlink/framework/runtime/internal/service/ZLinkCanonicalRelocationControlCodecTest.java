package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HexFormat;

final class ZLinkCanonicalRelocationControlCodecTest {
    @Test
    void sharedCanonicalControlsRoundTripByteForByte() throws Exception {
        var fixture = new ObjectMapper().readTree(Files.readString(fixture()));
        var codec = new ZLinkCanonicalRelocationControlCodec();
        assertEquals(7, fixture.path("canonical").size());
        for (JsonNode entry : fixture.path("canonical")) {
            byte[] bytes = HexFormat.of().parseHex(entry.path("hex").asText());
            ZLinkCanonicalRelocationControlCodec.Control decoded;
            try {
                decoded = codec.decode(bytes);
            } catch (IllegalArgumentException failure) {
                throw new AssertionError(
                        entry.path("name").asText() + ": " + failure.getMessage(), failure);
            }
            assertEquals(entry.path("command").asInt(), decoded.command());
            assertArrayEquals(bytes, codec.encode(decoded));

            byte[] truncated = Arrays.copyOf(bytes, bytes.length - 1);
            assertThrows(IllegalArgumentException.class, () -> codec.decode(truncated));
        }
    }

    @Test
    void sharedMalformedVectorsAreRejected() throws Exception {
        var fixture = new ObjectMapper().readTree(Files.readString(fixture()));
        var codec = new ZLinkCanonicalRelocationControlCodec();
        assertEquals(3, fixture.path("malformed").size());
        for (JsonNode entry : fixture.path("malformed")) {
            byte[] bytes = HexFormat.of().parseHex(entry.path("hex").asText());
            IllegalArgumentException failure =
                    assertThrows(
                            IllegalArgumentException.class,
                            () -> codec.decode(bytes),
                            entry.path("name").asText());
            assertEquals(true, failure.getMessage() != null && !failure.getMessage().isEmpty());
        }
    }

    @Test
    void reservedCommandsAndWrongSenderRoleAreRejected() throws Exception {
        var fixture = new ObjectMapper().readTree(Files.readString(fixture()));
        var codec = new ZLinkCanonicalRelocationControlCodec();
        byte[] unknown =
                HexFormat.of().parseHex(byName(fixture, "relocationCutover").path("hex").asText());
        unknown[3] = 39;
        assertThrows(IllegalArgumentException.class, () -> codec.decode(unknown));

        byte[] cutover =
                HexFormat.of().parseHex(byName(fixture, "relocationCutover").path("hex").asText());
        for (int reserved : new int[] {32, 35, 41}) {
            byte[] frame = cutover.clone();
            frame[3] = (byte) reserved;
            assertThrows(IllegalArgumentException.class, () -> codec.decode(frame));
        }

        byte[] ready =
                HexFormat.of().parseHex(fixture.path("canonical").get(0).path("hex").asText());
        ready[ready.length - 1] = 1;
        assertThrows(IllegalArgumentException.class, () -> codec.decode(ready));

        var context = ZLinkServiceM6BWireCodec.generatedContext();
        var prepare =
                (ServiceWireCodec.RelocationPrepareCommand)
                        ServiceWireCodec.decodeCommand(
                                java.util.List.of(
                                        java.util.HexFormat.of()
                                                .parseHex(
                                                        byName(fixture, "relocationPrepareRestore")
                                                                .path("hex")
                                                                .asText())),
                                context);
        byte[] wrongInitiator =
                ServiceWireCodec.encodeCommand(
                        new ServiceWireCodec.RelocationPrepareCommand(
                                prepare.flags(),
                                prepare.relocation(),
                                prepare.targetAttemptGeneration(),
                                prepare.coordinator(),
                                prepare.target(),
                                ServiceWireCodec.RelocationRole.TARGET,
                                prepare.object(),
                                prepare.sourceNodeRid(),
                                prepare.sourceNodeGeneration(),
                                prepare.payloadTotalLength(),
                                prepare.payloadChunkCount(),
                                prepare.payloadChecksumCrc32c(),
                                prepare.applicationVersion(),
                                prepare.deadlineUnixMs()),
                        context);
        assertThrows(IllegalArgumentException.class, () -> codec.decode(wrongInitiator));
    }

    private static JsonNode byName(JsonNode fixture, String name) {
        for (JsonNode entry : fixture.path("canonical")) {
            if (name.equals(entry.path("name").asText())) return entry;
        }
        throw new IllegalStateException("no canonical vector named " + name);
    }

    private static Path fixture() {
        return ZLinkWireFiles.golden("relocation-control-v1.json");
    }
}
