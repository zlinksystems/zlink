package systems.zlink.framework.runtime.spots;

import zlink.framework.service.v1.ServiceWireV1;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.protocol.ServiceWireConstants;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

final class ZLinkCanonicalRelocationProtocolTest {
    private static final UUID RELOCATION = UUID.fromString("00000000-0000-0001-0000-000000000002");
    private static final RoutingId SOURCE = RoutingId.from("source");
    private static final RoutingId TARGET = RoutingId.from("target");

    @Test
    void prepareDeadlineMatchesSharedGoldenAndRejectsMissingOrZeroTail() throws Exception {
        var fixture = new ObjectMapper().readTree(java.nio.file.Files.readString(
                ZLinkWireFiles.golden("relocation-control-v2.json")));
        for (var entry : fixture.path("canonical")) {
            if (!entry.path("name").asText().equals("relocationPrepareRestore")) continue;
            byte[] bytes = HexFormat.of().parseHex(entry.path("framesHex").get(0).asText());
            var record = ServiceWireV1.ServiceRecord.parseFrom(bytes);
            var decoded = ZLinkCanonicalRelocationProtocol.decodePrepare(bytes);
            assertEquals(1_700_000_000_000L, decoded.deadlineUnixMs());
            assertArrayEquals(bytes, ZLinkCanonicalRelocationProtocol.encodePrepare(decoded));
            byte[] truncated = java.util.Arrays.copyOf(bytes, bytes.length - 1);
            assertThrows(IllegalArgumentException.class,
                    () -> ZLinkCanonicalRelocationProtocol.decodePrepare(truncated));
            byte[] zero = record.toBuilder().setRelocationPrepare(
                    record.getRelocationPrepare().toBuilder().setDeadlineUnixMs(0)).build().toByteArray();
            assertThrows(IllegalArgumentException.class,
                    () -> ZLinkCanonicalRelocationProtocol.decodePrepare(zero));
            return;
        }
        throw new AssertionError("shared command 40 vector is missing");
    }

    @Test
    void directTransferControlsRoundTripWithExplicitTargetFailure() throws Exception {
        var coordinator =
                new ZLinkCanonicalRelocationProtocol.Coordinator(
                        "source-owner", 3, SOURCE, 4, "store-v5");
        var target = new ZLinkCanonicalRelocationProtocol.Target(TARGET, 6, "target-owner", 7);
        var object = new ZLinkCanonicalRelocationProtocol.ObjectFence(1, "actor", "", 8, 9);
        var prepare =
                new ZLinkCanonicalRelocationProtocol.Prepare(
                        RELOCATION,
                        10,
                        coordinator,
                        target,
                        ZLinkCanonicalRelocationProtocol.SOURCE,
                        object,
                        SOURCE,
                        4,
                        new ZLinkCanonicalRelocationProtocol.Manifest(3, 1, 0),
                        12,
                        13);
        var ready =
                new ZLinkCanonicalRelocationProtocol.Ready(
                        RELOCATION,
                        10,
                        coordinator,
                        target,
                        object,
                        ZLinkCanonicalRelocationProtocol.TARGET);
        var failed =
                new ZLinkCanonicalRelocationProtocol.Failed(
                        RELOCATION,
                        10,
                        coordinator,
                        target,
                        object,
                        ZLinkCanonicalRelocationProtocol.TARGET,
                        ServiceWireConstants.FRAMEWORK_ERROR_RELOCATION_DATA_LOST);
        var data =
                new ZLinkCanonicalRelocationProtocol.Data(
                        RELOCATION,
                        10,
                        coordinator,
                        ZLinkCanonicalRelocationProtocol.SOURCE,
                        object,
                        frozenPayload(new byte[] {13, 14, 15}));
        var cutover =
                new ZLinkCanonicalRelocationProtocol.Cutover(
                        RELOCATION,
                        10,
                        coordinator,
                        ZLinkCanonicalRelocationProtocol.SOURCE,
                        object,
                        0,
                        0);

        assertEquals(
                prepare,
                ZLinkCanonicalRelocationProtocol.decodePrepare(
                        ZLinkCanonicalRelocationProtocol.encodePrepare(prepare)));
        assertEquals(
                ready,
                ZLinkCanonicalRelocationProtocol.decodeReady(
                        ZLinkCanonicalRelocationProtocol.encodeReady(ready)));
        assertEquals(
                failed,
                ZLinkCanonicalRelocationProtocol.decodeFailed(
                        ZLinkCanonicalRelocationProtocol.encodeFailed(failed)));
        var decodedData =
                ZLinkCanonicalRelocationProtocol.decodeData(
                        ZLinkCanonicalRelocationProtocol.encodeData(data));
        assertEquals(data.id(), decodedData.id());
        assertEquals(data.targetAttemptGeneration(), decodedData.targetAttemptGeneration());
        assertEquals(data.coordinator(), decodedData.coordinator());
        assertEquals(data.object(), decodedData.object());
        assertArrayEquals(data.frozenRecord(), decodedData.frozenRecord());
        assertEquals(
                cutover,
                ZLinkCanonicalRelocationProtocol.decodeCutover(
                        ZLinkCanonicalRelocationProtocol.encodeCutover(cutover)));

        assertEquals(
                ServiceWireConstants.COMMAND_RELOCATION_PREPARE,
                ServiceWireV1.ServiceRecord.parseFrom(ZLinkCanonicalRelocationProtocol.encodePrepare(prepare))
                        .getCommandCase().getNumber());
        assertEquals(
                ServiceWireConstants.COMMAND_RELOCATION_READY,
                ServiceWireV1.ServiceRecord.parseFrom(ZLinkCanonicalRelocationProtocol.encodeReady(ready))
                        .getCommandCase().getNumber());
        assertEquals(
                ServiceWireConstants.COMMAND_RELOCATION_FAILED,
                ServiceWireV1.ServiceRecord.parseFrom(ZLinkCanonicalRelocationProtocol.encodeFailed(failed))
                        .getCommandCase().getNumber());
        assertEquals(
                ServiceWireConstants.COMMAND_RELOCATION_DATA,
                ServiceWireV1.ServiceRecord.parseFrom(ZLinkCanonicalRelocationProtocol.encodeData(data).getFirst())
                        .getCommandCase().getNumber());
        assertEquals(
                ServiceWireConstants.COMMAND_RELOCATION_CUTOVER,
                ServiceWireV1.ServiceRecord.parseFrom(ZLinkCanonicalRelocationProtocol.encodeCutover(cutover))
                        .getCommandCase().getNumber());
    }
    static byte[] frozenPayload(byte[] payload) {
        try {
            var golden = new ObjectMapper().readTree(java.nio.file.Files.readString(
                    ZLinkWireFiles.golden("relocation-control-v2.json")));
            var data = golden.path("canonical").get(2);
            var head = ServiceWireV1.ServiceRecord.parseFrom(
                    HexFormat.of().parseHex(data.path("framesHex").get(0).asText()));
            return ZLinkServiceFrozenRecordCodec.fromWire(head.getRelocationData().getRecord(), payload);
        } catch (IOException failure) {
            throw new AssertionError(failure);
        }
    }

    static List<ZLinkCanonicalRelocationProtocol.Data> boundaryData() throws IOException {
        var golden = new ObjectMapper().readTree(java.nio.file.Files.readString(
                ZLinkWireFiles.golden("relocation-control-v2.json")));
        List<ZLinkCanonicalRelocationProtocol.Data> records = new ArrayList<>();
        for (var entry : golden.path("canonical")) {
            if (!entry.path("name").asText().equals("relocationDataPostCaptureIngress")
                    && !entry.path("name").asText().equals("relocationDataSecondBoundaryRecord")) continue;
            List<byte[]> frames = new ArrayList<>();
            for (var frame : entry.path("framesHex")) {
                frames.add(HexFormat.of().parseHex(frame.asText()));
            }
            records.add(ZLinkCanonicalRelocationProtocol.decodeData(frames));
        }
        return records;
    }

    static CompletionStage<Void> deliverControl(
            ZLinkCanonicalRelocationStateMachine receiver, RoutingId source, List<byte[]> frames) {
        var parsed = ZLinkServiceM6AWireCodec.parseRecord(java.nio.ByteBuffer.wrap(frames.getFirst()));
        byte[] payload = frames.size() == 2 ? frames.get(1) : null;
        ZLinkServiceM6AWireCodec.validateRecord(parsed, frames.size(), payload == null ? -1 : payload.length);
        try {
            return receiver.applyRecord(source, parsed, payload).thenApply(ignored -> null);
        } catch (RuntimeException failure) {
            return java.util.concurrent.CompletableFuture.failedFuture(failure);
        }
    }
}
