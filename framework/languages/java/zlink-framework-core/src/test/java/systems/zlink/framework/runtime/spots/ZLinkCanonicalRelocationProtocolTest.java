package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST_VALUE;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.service.ServiceWireValidator;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec.CanonicalRelocationPacket;
import systems.zlink.framework.runtime.spots.ZLinkCanonicalRelocationProtocol.Cutover;
import systems.zlink.framework.runtime.spots.ZLinkCanonicalRelocationProtocol.Data;
import systems.zlink.framework.runtime.spots.ZLinkCanonicalRelocationProtocol.Failed;
import systems.zlink.framework.runtime.spots.ZLinkCanonicalRelocationProtocol.Prepare;
import systems.zlink.framework.runtime.spots.ZLinkCanonicalRelocationProtocol.Ready;
import systems.zlink.framework.runtime.spots.ZLinkCanonicalRelocationProtocol.State;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1;
import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletionStage;

final class ZLinkCanonicalRelocationProtocolTest {
    private static final UUID RELOCATION = UUID.fromString("00000000-0000-0001-0000-000000000002");
    private static final RoutingId SOURCE = RoutingId.from("source");
    private static final RoutingId TARGET = RoutingId.from("target");

    @Test
    void prepareDeadlineMatchesSharedGoldenAndRejectsMissingOrZeroTail() throws Exception {
        var fixture =
                new ObjectMapper()
                        .readTree(
                                java.nio.file.Files.readString(
                                        ZLinkWireFiles.golden("relocation-control-v2.json")));
        for (var entry : fixture.path("canonical")) {
            if (!entry.path("name").asText().equals("relocationPrepareRestore")) continue;
            byte[] bytes = HexFormat.of().parseHex(entry.path("framesHex").get(0).asText());
            var record = ServiceWireV1.ServiceRecord.parseFrom(bytes);
            var decoded =
                    ZLinkCanonicalRelocationProtocolTest.decodePrepare(
                            ZLinkWireFiles.serviceRecord(bytes));
            assertEquals(1_700_000_000_000L, decoded.deadlineUnixMs());
            assertArrayEquals(
                    ZLinkWireFiles.serviceRecord(bytes),
                    ZLinkCanonicalRelocationProtocolTest.encodePrepare(decoded));
            byte[] truncated = java.util.Arrays.copyOf(bytes, bytes.length - 1);
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            ZLinkCanonicalRelocationProtocolTest.decodePrepare(
                                    ZLinkWireFiles.serviceRecord(truncated)));
            byte[] zero =
                    record.toBuilder()
                            .setRelocationPrepare(
                                    record.getRelocationPrepare().toBuilder().setDeadlineUnixMs(0))
                            .build()
                            .toByteArray();
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            ZLinkCanonicalRelocationProtocolTest.decodePrepare(
                                    ZLinkWireFiles.serviceRecord(zero)));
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
        var object =
                new ZLinkCanonicalRelocationProtocol.ObjectFence(
                        ZLinkPlacementObjectKind.ACTOR, "actor", "", 8, 9);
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
                        FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST_VALUE);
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
                ZLinkCanonicalRelocationProtocolTest.decodePrepare(
                        ZLinkCanonicalRelocationProtocolTest.encodePrepare(prepare)));
        assertEquals(
                ready,
                ZLinkCanonicalRelocationProtocolTest.decodeReady(
                        ZLinkCanonicalRelocationProtocolTest.encodeReady(ready)));
        assertEquals(
                failed,
                ZLinkCanonicalRelocationProtocolTest.decodeFailed(
                        ZLinkCanonicalRelocationProtocolTest.encodeFailed(failed)));
        var decodedData =
                ZLinkCanonicalRelocationProtocolTest.decodeData(
                        ZLinkCanonicalRelocationProtocolTest.encodeData(data));
        assertEquals(data.id(), decodedData.id());
        assertEquals(data.targetAttemptGeneration(), decodedData.targetAttemptGeneration());
        assertEquals(data.coordinator(), decodedData.coordinator());
        assertEquals(data.object(), decodedData.object());
        assertEquals(data.frozen(), decodedData.frozen());
        assertEquals(
                cutover,
                ZLinkCanonicalRelocationProtocolTest.decodeCutover(
                        ZLinkCanonicalRelocationProtocolTest.encodeCutover(cutover)));

        assertEquals(
                ServiceRecord.RELOCATION_PREPARE_FIELD_NUMBER,
                ZLinkServiceM6AWireCodec.parseRecord(
                                ByteBuffer.wrap(
                                        ZLinkCanonicalRelocationProtocolTest.encodePrepare(
                                                prepare)))
                        .getCommandCase()
                        .getNumber());
        assertEquals(
                ServiceRecord.RELOCATION_READY_FIELD_NUMBER,
                ZLinkServiceM6AWireCodec.parseRecord(
                                ByteBuffer.wrap(
                                        ZLinkCanonicalRelocationProtocolTest.encodeReady(ready)))
                        .getCommandCase()
                        .getNumber());
        assertEquals(
                ServiceRecord.RELOCATION_FAILED_FIELD_NUMBER,
                ZLinkServiceM6AWireCodec.parseRecord(
                                ByteBuffer.wrap(
                                        ZLinkCanonicalRelocationProtocolTest.encodeFailed(failed)))
                        .getCommandCase()
                        .getNumber());
        assertEquals(
                ServiceRecord.RELOCATION_DATA_FIELD_NUMBER,
                ZLinkServiceM6AWireCodec.parseRecord(
                                ByteBuffer.wrap(
                                        ZLinkCanonicalRelocationProtocolTest.encodeData(data)
                                                .getFirst()))
                        .getCommandCase()
                        .getNumber());
        assertEquals(
                ServiceRecord.RELOCATION_CUTOVER_FIELD_NUMBER,
                ZLinkServiceM6AWireCodec.parseRecord(
                                ByteBuffer.wrap(
                                        ZLinkCanonicalRelocationProtocolTest.encodeCutover(
                                                cutover)))
                        .getCommandCase()
                        .getNumber());
    }

    static WireRecord opaqueJournal(byte[] payload) {
        return new WireRecord(ServiceWireV1.FrozenRecord.getDefaultInstance(), payload);
    }

    static WireRecord frozenPayload(byte[] payload) {
        try {
            var golden =
                    new ObjectMapper()
                            .readTree(
                                    java.nio.file.Files.readString(
                                            ZLinkWireFiles.golden("relocation-control-v2.json")));
            var data = golden.path("canonical").get(2);
            var head =
                    ServiceWireV1.ServiceRecord.parseFrom(
                            HexFormat.of().parseHex(data.path("framesHex").get(0).asText()));
            return new WireRecord(head.getRelocationData().getRecord(), payload);
        } catch (IOException failure) {
            throw new AssertionError(failure);
        }
    }

    static List<ZLinkCanonicalRelocationProtocol.Data> boundaryData() throws IOException {
        var golden =
                new ObjectMapper()
                        .readTree(
                                java.nio.file.Files.readString(
                                        ZLinkWireFiles.golden("relocation-control-v2.json")));
        List<ZLinkCanonicalRelocationProtocol.Data> records = new ArrayList<>();
        for (var entry : golden.path("canonical")) {
            if (!entry.path("name").asText().equals("relocationDataPostCaptureIngress")
                    && !entry.path("name").asText().equals("relocationDataSecondBoundaryRecord"))
                continue;
            List<byte[]> frames = new ArrayList<>();
            for (var frame : entry.path("framesHex")) {
                frames.add(HexFormat.of().parseHex(frame.asText()));
            }
            records.add(
                    ZLinkCanonicalRelocationProtocolTest.decodeData(
                            List.of(
                                    ZLinkWireFiles.serviceRecord(
                                            frames.getFirst(), frames.get(1)))));
        }
        return records;
    }

    static CompletionStage<Void> deliverControl(
            ZLinkCanonicalRelocationStateMachine receiver, RoutingId source, List<byte[]> frames) {
        var ranges = ZLinkServiceM6AWireCodec.serviceBytes(frames);
        var parsed = ZLinkServiceM6AWireCodec.parseHead(ranges.head());
        byte[] payload =
                ZLinkServiceM6AWireCodec.hasPayloadDescriptor(parsed)
                        ? com.google.protobuf.ByteString.copyFrom(ranges.payload()).toByteArray()
                        : null;
        ZLinkServiceM6AWireCodec.validatePayload(
                parsed,
                ranges.payload().remaining(),
                systems.zlink.framework.runtime.internal.service.ServiceWireValidator.NO_CONTEXT);
        try {
            return receiver.applyRecord(
                    source,
                    parsed,
                    payload,
                    parsed.hasRelocationData()
                            ? ZLinkServiceM6AWireCodec.relocationFrozenField(ranges.head())
                            : com.google.protobuf.ByteString.EMPTY);
        } catch (RuntimeException failure) {
            return java.util.concurrent.CompletableFuture.failedFuture(failure);
        }
    }

    static int command(byte[] head) {
        return ZLinkServiceM6AWireCodec.parseRecord(java.nio.ByteBuffer.wrap(head))
                .getCommandCase()
                .getNumber();
    }

    static byte[] prepareHead(Object value) {
        return ZLinkServiceM6AWireCodec.encodeRecord(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setRelocationPrepare((ServiceWireV1.RelocationPrepare) value)
                        .build());
    }

    static List<byte[]> wireFrames(Object[] args) {
        return wireFrames((CanonicalRelocationPacket) args[1]);
    }

    private static List<byte[]> wireFrames(CanonicalRelocationPacket packet) {
        try (var message = packet.message()) {
            return List.of(message.toByteArray());
        }
    }

    static ServiceWireV1.ServiceRecord replyRecord(byte[] bytes) {
        return bytes == null
                ? null
                : ZLinkServiceM6AWireCodec.parseRecord(java.nio.ByteBuffer.wrap(bytes));
    }

    static CompletionStage<Void> applyControl(
            ZLinkCanonicalRelocationStateMachine receiver,
            RoutingId source,
            int expected,
            byte[] bytes) {
        assertEquals(expected, command(bytes));
        return deliverControl(receiver, source, List.of(bytes));
    }

    static CompletionStage<byte[]> applyControl(
            ZLinkCanonicalRelocationStateMachine receiver,
            RoutingId source,
            Long sequence,
            int expected,
            byte[] bytes) {
        try {
            var record = ZLinkServiceM6AWireCodec.parseRecord(java.nio.ByteBuffer.wrap(bytes));
            ZLinkServiceM6AWireCodec.validatePayload(record, 0, ServiceWireValidator.NO_CONTEXT);
            assertEquals(expected, record.getCommandCase().getNumber());
            return receiver.receiveCanonicalRecord(
                            () ->
                                    receiver.claimPrepare(
                                            source,
                                            sequence,
                                            record.getRelocationPrepare(),
                                            sequence == null
                                                    ? null
                                                    : receiver.prepareArrivalTime()))
                    .thenApply(
                            reply ->
                                    reply == null
                                            ? null
                                            : ZLinkServiceM6AWireCodec.encodeRecord(reply));
        } catch (RuntimeException failure) {
            return java.util.concurrent.CompletableFuture.failedFuture(failure);
        }
    }

    static byte[] encodePrepare(Prepare value) {
        return ZLinkServiceM6AWireCodec.encodeRecord(
                ZLinkCanonicalRelocationProtocol.buildPrepare(value));
    }

    static Prepare decodePrepare(byte[] encoded) {
        return ZLinkCanonicalRelocationProtocol.projectPrepare(
                read(encoded, ServiceWireV1.ServiceRecord.CommandCase.RELOCATION_PREPARE)
                        .getRelocationPrepare());
    }

    static ServiceWireV1.ServiceRecord read(
            byte[] bytes, ServiceWireV1.ServiceRecord.CommandCase expected) {
        var record = ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(bytes));
        ZLinkServiceM6AWireCodec.validatePayload(record, 0, ServiceWireValidator.NO_CONTEXT);
        if (record.getCommandCase() != expected) {
            throw new IllegalArgumentException("unexpected relocation command");
        }
        return record;
    }

    static byte[] encodeReady(Ready value) {
        return ZLinkServiceM6AWireCodec.encodeRecord(
                ZLinkCanonicalRelocationProtocol.buildReady(value));
    }

    static Ready decodeReady(byte[] encoded) {
        return ZLinkCanonicalRelocationProtocol.projectReady(
                read(encoded, ServiceWireV1.ServiceRecord.CommandCase.RELOCATION_READY)
                        .getRelocationReady());
    }

    static byte[] encodeFailed(Failed value) {
        return ZLinkServiceM6AWireCodec.encodeRecord(
                ZLinkCanonicalRelocationProtocol.buildFailed(value));
    }

    static Failed decodeFailed(byte[] encoded) {
        return ZLinkCanonicalRelocationProtocol.projectFailed(
                read(encoded, ServiceWireV1.ServiceRecord.CommandCase.RELOCATION_FAILED)
                        .getRelocationFailed());
    }

    static List<byte[]> encodeData(Data value) {
        var head = ZLinkCanonicalRelocationProtocol.buildData(value);
        var frozen = value.frozen();
        return wireFrames(new CanonicalRelocationPacket(head, frozen.payload()));
    }

    static Data decodeData(List<byte[]> frames) {
        var ranges = ZLinkServiceM6AWireCodec.serviceBytes(frames);
        var record = ZLinkServiceM6AWireCodec.parseHead(ranges.head());
        byte[] payload =
                ZLinkServiceM6AWireCodec.hasPayloadDescriptor(record)
                        ? com.google.protobuf.ByteString.copyFrom(ranges.payload()).toByteArray()
                        : null;
        ZLinkServiceM6AWireCodec.validatePayload(
                record,
                ranges.payload().remaining(),
                systems.zlink.framework.runtime.internal.service.ServiceWireValidator.NO_CONTEXT);
        if (!record.hasRelocationData()) {
            throw new IllegalArgumentException("unexpected relocation data command");
        }
        return ZLinkCanonicalRelocationProtocol.projectData(
                record.getRelocationData(),
                payload,
                ZLinkServiceM6AWireCodec.relocationFrozenField(ranges.head()));
    }

    static byte[] encodeCutover(Cutover value) {
        return ZLinkServiceM6AWireCodec.encodeRecord(
                ZLinkCanonicalRelocationProtocol.buildCutover(value));
    }

    static Cutover decodeCutover(byte[] encoded) {
        return ZLinkCanonicalRelocationProtocol.projectCutover(
                read(encoded, ServiceWireV1.ServiceRecord.CommandCase.RELOCATION_CUTOVER)
                        .getRelocationCutover());
    }

    static byte[] encodeState(State value) {
        return ZLinkServiceM6AWireCodec.encodeRecord(
                ZLinkCanonicalRelocationProtocol.buildState(value));
    }

    static State decodeState(byte[] encoded) {
        return ZLinkCanonicalRelocationProtocol.projectState(
                read(encoded, ServiceWireV1.ServiceRecord.CommandCase.RELOCATION_STATE)
                        .getRelocationState());
    }
}
