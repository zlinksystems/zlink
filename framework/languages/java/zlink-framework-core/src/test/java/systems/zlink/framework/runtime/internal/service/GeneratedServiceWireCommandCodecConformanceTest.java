package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.DynamicTest.dynamicTest;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;

import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.channel.v1.ChannelHeaderV1;
import zlink.framework.service.v1.ServiceWireV1;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.stream.Stream;

final class GeneratedServiceWireCommandCodecConformanceTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @TestFactory
    Stream<DynamicTest> protobufV2Golden() throws IOException {
        var tests = new ArrayList<DynamicTest>();
        int filesChecked = 0;
        int canonicalCount = 0;
        int rejectCount = 0;
        try (var files =
                Files.list(ZLinkWireFiles.golden("actor-join-reply-v2.json").getParent())) {
            for (var file :
                    files.filter(path -> path.toString().endsWith("-v2.json")).sorted().toList()) {
                String name = file.getFileName().toString();
                if (name.equals("authority-aggregate-relocation-v2.json")
                        || name.equals("protobuf-validator-boundaries-v2.json")) {
                    continue; // These fixtures have their own test cases.
                }
                var fixture = JSON.readTree(file.toFile());
                assertEquals(
                        "gen/golden-v2/generate.mjs", fixture.required("generator").asText(), name);
                assertTrue(fixture.required("canonical").isArray(), name);
                var rejects = fixture.path("reject");
                if (!name.equals("zljr-v2.json")) {
                    assertTrue(rejects.isArray(), name);
                }
                filesChecked++;
                canonicalCount += fixture.required("canonical").size();
                rejectCount += rejects.size();
                if (name.equals("protobuf-operation-boundaries-v2.json")) {
                    assertEquals(13, fixture.required("canonical").size());
                    assertEquals(19, rejects.size());
                }
                for (var row : fixture.required("canonical")) {
                    tests.add(
                            dynamicTest(
                                    name + ": " + row.required("name").asText(),
                                    () -> checkV2Golden(row)));
                }
                for (var row : rejects) {
                    tests.add(
                            dynamicTest(
                                    name + ": " + row.required("name").asText(),
                                    () -> checkV2Golden(row)));
                }
            }
        }
        assertEquals(21, filesChecked);
        assertEquals(70, canonicalCount);
        assertEquals(92, rejectCount);
        addMetadataAndUtf8Tests(tests);
        return tests.stream();
    }

    @Test
    void instanceActivationRecoveryUsesPinnedDurableEnvelope() throws Exception {
        var fixture = fixture("instance-activation-recovery-v2.json");
        var codec = new ZLinkInstanceActivationRecoveryCodec();
        for (var row : fixture.required("canonical")) {
            byte[] wire = hex(row, "hex");
            assertArrayEquals(wire, codec.encode(codec.decode(wire)));
            var value =
                    ServiceWireV1.InstanceActivationRecoveryV2.parser()
                            .parseFrom(
                                    wire,
                                    ServiceWireValidator.DURABLE_BODY_OFFSET,
                                    wire.length - ServiceWireValidator.DURABLE_OVERHEAD);
            var withoutMetadata = value.toBuilder().clearMetadata().build();
            byte[] body = withoutMetadata.toByteArray();
            byte[] absent = new byte[body.length + ServiceWireValidator.DURABLE_OVERHEAD];
            assertNull(
                    ServiceWireValidator.sealDurable(
                            ServiceWireValidator.DURABLE.InstanceActivationRecoveryV2,
                            body,
                            0,
                            body.length,
                            absent,
                            0));
            assertEquals(0, codec.decode(absent).metadata().getItemsCount());
            assertArrayEquals(absent, codec.encode(codec.decode(absent)));
        }
        for (var row : fixture.required("reject")) {
            var error =
                    assertThrows(
                            ZLinkFrameworkException.class,
                            () -> codec.decode(hex(row, "hex")),
                            row.required("name").asText());
            assertEquals(ZLinkFrameworkErrorKind.DATA_LOST, error.kind());
        }
    }

    private static void addMetadataAndUtf8Tests(List<DynamicTest> tests) throws IOException {
        final String name = "protobuf-validator-boundaries-v2.json";
        var fixture = JSON.readTree(ZLinkWireFiles.golden(name).toFile());
        for (var row : fixture.required("metadata")) {
            tests.add(
                    dynamicTest(
                            name + ": metadata size " + row.required("encodedBytes").asInt(),
                            () -> {
                                String key = row.required("key").asText();
                                String value =
                                        row.required("unit")
                                                .asText()
                                                .repeat(row.required("repeat").asInt());
                                var channel =
                                        ChannelHeaderV1.ChannelHeader.newBuilder()
                                                .addMetadata(
                                                        ChannelHeaderV1.MetadataEntry.newBuilder()
                                                                .setKey(key)
                                                                .setValue(value))
                                                .build();
                                assertEquals(
                                        row.required("encodedBytes").asInt(),
                                        channel.getSerializedSize());
                                var metadata =
                                        ServiceWireV1.MetadataFrame.newBuilder()
                                                .addItems(
                                                        ServiceWireV1.MetadataEntry.newBuilder()
                                                                .setKey(key)
                                                                .setValue(value))
                                                .build();
                                var parsed =
                                        ServiceWireV1.MetadataFrame.parseFrom(
                                                metadata.toByteArray());
                                assertEquals(metadata, parsed);
                                var error = ServiceWireValidator.validate(parsed);
                                if (row.required("error").isNull()) assertNull(error);
                                else assertEquals(row.required("error").asText(), error.rule());
                            }));
        }
        for (var row : fixture.required("wireUtf8")) {
            tests.add(
                    dynamicTest(
                            name + ": UTF-8 " + row.required("hex").asText(),
                            () -> {
                                byte[] encoded = hex(row, "hex");
                                if (row.required("value").isNull()) {
                                    assertThrows(
                                            InvalidProtocolBufferException.class,
                                            () -> ServiceWireV1.MetadataEntry.parseFrom(encoded));
                                } else {
                                    assertEquals(
                                            row.required("value").asText(),
                                            ServiceWireV1.MetadataEntry.parseFrom(encoded)
                                                    .getKey());
                                }
                            }));
        }
    }

    private static void checkV2Golden(JsonNode row) throws Exception {
        if (row.has("framesHex")) {
            checkV2Protobuf(row);
        } else if (row.has("hex")) {
            checkV2Durable(row);
        } else if (row.has("streamHex")) {
            checkV2Stream(row);
        } else if (row.has("inputHex")) {
            byte[] bytes = hex(row, "inputHex");
            long checksum = ServiceWireValidator.crc32c(bytes, 0, bytes.length);
            assertEquals(row.required("crc32c").asLong(), checksum);
            if (row.has("layer")) {
                assertNotEquals(row.required("expectedCrc32c").asLong(), checksum);
                assertTrue(
                        ServiceWireValidator.RUNTIME_RULES.stream()
                                .anyMatch(
                                        rule -> rule.name().equals(row.required("rule").asText())));
            } else {
                assertEquals(
                        row.required("expectedCrc32c").asLong(), row.required("crc32c").asLong());
                var combined = new ByteArrayOutputStream();
                for (var record : row.required("frozenRecordHex")) {
                    combined.writeBytes(HexFormat.of().parseHex(record.asText()));
                }
                assertArrayEquals(bytes, combined.toByteArray());
            }
        } else if (row.has("enum")) {
            var type =
                    ServiceWireV1.getDescriptor().findEnumTypeByName(row.required("enum").asText());
            for (var value : row.required("values")) {
                assertEquals(
                        value.required("number").asInt(),
                        type.findValueByName(value.required("protoName").asText()).getNumber());
            }
        } else {
            var source = fixture("canonical-wire-regressions-v1.json");
            String pointer =
                    "/"
                            + row.required("legacy")
                                    .asText()
                                    .replaceAll("\\[(\\d+)]", ".$1")
                                    .replace('.', '/');
            assertEquals(source.at(pointer), row.required("value"));
        }
    }

    private static void checkV2Protobuf(JsonNode row) throws Exception {
        var frames = row.required("framesHex");
        byte[] head = HexFormat.of().parseHex(frames.get(0).asText());
        byte[] payload = frames.size() > 1 ? HexFormat.of().parseHex(frames.get(1).asText()) : null;
        Class<? extends Message> type = protobufType(row);
        var parser = (Parser<?>) type.getMethod("parser").invoke(null);
        var context = row.path("validation");
        var kind = context.path("contexts").path("originalOperationKind");
        int operation =
                kind.isMissingNode()
                        ? ServiceWireValidator.NO_CONTEXT
                        : ServiceWireV1.MeshOperationKind.valueOf(kind.asText()).getNumber();
        var validatorContext =
                new ServiceWireValidator.ValidatorContext(
                        payload == null ? 0 : payload.length,
                        context.has("maxPayloadBytes"),
                        context.path("maxPayloadBytes").asLong(),
                        operation,
                        ServiceWireValidator.NO_CONTEXT);
        if ("parse".equals(row.path("layer").asText())) {
            assertThrows(InvalidProtocolBufferException.class, () -> parser.parseFrom(head));
            return;
        }
        var value = (Message) parser.parseFrom(head);
        ServiceWireValidator.ValidationError error;
        if (value instanceof ServiceWireV1.RelocationRecordHeader header && payload != null) {
            error =
                    RelocationStreamValidator.validateRecordPayload(
                            header,
                            payload,
                            0,
                            payload.length,
                            validatorContext,
                            (record, data, offset, length, attachment) -> {
                                assertNotNull(attachment);
                                assertArrayEquals(payload, attachment.toByteArray());
                            });
        } else {
            error =
                    (ServiceWireValidator.ValidationError)
                            ServiceWireValidator.class
                                    .getMethod(
                                            "validate",
                                            type,
                                            ServiceWireValidator.ValidatorContext.class)
                                    .invoke(null, value, validatorContext);
        }
        if ("validator".equals(row.path("layer").asText())) {
            assertNotNull(error);
            assertEquals(row.required("rule").asText(), error.rule(), error.field());
            if (row.has("field")) {
                assertEquals(lastField(row.required("field").asText()), lastField(error.field()));
            }
        } else {
            assertNull(error);
            assertArrayEquals(head, value.toByteArray());
        }
        if (value instanceof ServiceWireV1.ServiceRecord record
                && payload == null
                && context.isMissingNode()) {
            if (error == null) {
                assertArrayEquals(
                        ZLinkWireFiles.serviceRecord(head),
                        ZLinkServiceM6AWireCodec.encodeRecord(record));
            } else {
                var failure =
                        assertThrows(
                                IllegalArgumentException.class,
                                () -> ZLinkServiceM6AWireCodec.encodeRecord(record));
                assertTrue(
                        failure.getMessage().contains(row.required("rule").asText()),
                        failure::getMessage);
            }
        }
    }

    private static String lastField(String path) {
        return path.substring(path.lastIndexOf('.') + 1).replace("_", "").toLowerCase(Locale.ROOT);
    }

    private static Class<? extends Message> protobufType(JsonNode row)
            throws ClassNotFoundException {
        return Class.forName(ServiceWireV1.class.getName() + "$" + row.required("message").asText())
                .asSubclass(Message.class);
    }

    private static void checkV2Durable(JsonNode row) throws Exception {
        var name = row.required("message").asText();
        var format =
                (ServiceWireValidator.DurableFormat)
                        ServiceWireValidator.DURABLE.class.getField(name).get(null);
        byte[] bytes = hex(row, "hex");
        var error = ServiceWireValidator.openDurable(format, bytes, 0, bytes.length);
        if ("durable-envelope".equals(row.path("layer").asText())) {
            assertEquals(
                    new ServiceWireValidator.ValidationError(
                            row.required("rule").asText(), row.required("field").asText()),
                    error);
            return;
        }
        assertNull(error);
        var type = protobufType(row);
        var parser = (Parser<?>) type.getMethod("parser").invoke(null);
        var value =
                (Message)
                        parser.parseFrom(
                                bytes,
                                ServiceWireValidator.DURABLE_BODY_OFFSET,
                                bytes.length - ServiceWireValidator.DURABLE_OVERHEAD);
        assertNull(ServiceWireValidator.class.getMethod("validate", type).invoke(null, value));
        byte[] body = value.toByteArray();
        byte[] rebuilt = new byte[bytes.length];
        assertNull(ServiceWireValidator.sealDurable(format, body, 0, body.length, rebuilt, 0));
        assertArrayEquals(bytes, rebuilt);
    }

    private static void checkV2Stream(JsonNode row) throws IOException {
        checkV2Stream(row, 1);
        checkV2Stream(row, 7);
    }

    private static void checkV2Stream(JsonNode row, int chunkSize) throws IOException {
        byte[] bytes = hex(row, "streamHex");
        long length = row.path("declaredBytes").asLong(row.path("streamLength").asLong());
        long crc = row.path("expectedCrc32c").asLong(row.path("streamCrc32c").asLong());
        var rebuilt = new ByteArrayOutputStream();
        var output = CodedOutputStream.newInstance(rebuilt);
        var headers = new ArrayList<ServiceWireV1.RelocationRecordHeader>();
        var stream =
                new RelocationStreamValidator(
                        length,
                        crc,
                        ServiceWireValidator.ValidatorContext.EMPTY,
                        (record, data, offset, count, attachment) -> {
                            headers.add(record);
                            try {
                                output.writeUInt32NoTag(record.getSerializedSize());
                                record.writeTo(output);
                                output.writeRawBytes(data, offset, count);
                            } catch (IOException failure) {
                                throw new UncheckedIOException(failure);
                            }
                        });
        var expectedFailure =
                switch (row.required("name").asText()) {
                    case "envelopeStream" -> null;
                    case "headerLengthOverLimit" -> new StreamFailure(3, 0, false);
                    case "payloadLengthOverLimit" -> new StreamFailure(51, 1, false);
                    case "incompleteFinalRecord" -> new StreamFailure(321, 7, true);
                    case "bytesAfterLastRecord" -> new StreamFailure(323, 8, false);
                    case "declaredEnvelopeLengthOverLimit" -> new StreamFailure(0, 0, false);
                    case "saved-work-adjacent-duplicate" -> new StreamFailure(330, 5, false);
                    default ->
                            throw new AssertionError(
                                    "Unindexed relocation stream " + row.required("name"));
                };
        var chunk = new byte[chunkSize + 2];
        int pushed = 0;
        int chunkIndex = -1;
        var error = stream.push(chunk, 1, 0);
        while (pushed < bytes.length && error == null) {
            int size = Math.min(chunkSize, bytes.length - pushed);
            System.arraycopy(bytes, pushed, chunk, 1, size);
            error = stream.push(chunk, 1, size);
            Arrays.fill(chunk, (byte) 0);
            pushed += size;
            chunkIndex++;
        }
        boolean failedAtFinish = error == null;
        if (error == null) error = stream.finish();
        if (expectedFailure != null) {
            assertNotNull(error);
            assertEquals(expectedFailure.onFinish(), failedAtFinish);
            int offset = expectedFailure.offset();
            int expectedChunkIndex = offset == 0 ? -1 : (offset - 1) / chunkSize;
            assertEquals(expectedChunkIndex, chunkIndex, "failure chunk");
            assertEquals(
                    Math.min(bytes.length, (expectedChunkIndex + 1) * chunkSize),
                    pushed,
                    "bytes supplied at failure");
            assertEquals(row.required("rule").asText(), error.rule());
            assertEquals(expectedFailure.records(), headers.size());
            assertEquals(error, stream.push(chunk, 1, 0));
            assertEquals(error, stream.finish());
        } else {
            assertEquals(bytes.length, pushed);
            assertNull(error);
            assertEquals(row.required("records").asInt(), headers.size());
            output.flush();
            assertArrayEquals(bytes, rebuilt.toByteArray());
        }
    }

    private record StreamFailure(int offset, int records, boolean onFinish) {}

    private static byte[] hex(JsonNode row, String field) {
        return HexFormat.of().parseHex(row.required(field).asText());
    }

    @Test
    void canonicalWireRegressionsPreserveApplicationVersionOpaqueStorageAndBoundaryChecksum()
            throws Exception {
        var legacy = fixture("canonical-wire-regressions-v1.json");
        var canonical = fixture("canonical-wire-regressions-v2.json").required("canonical");

        var prepare = canonical.get(0);
        assertEquals("A.relocationPrepareApplicationVersion8", prepare.required("name").asText());
        byte[] bytes = HexFormat.of().parseHex(prepare.required("framesHex").get(0).asText());
        var record = ZLinkServiceM6AWireCodec.parseHead(java.nio.ByteBuffer.wrap(bytes));
        assertEquals(
                ServiceWireV1.ServiceRecord.CommandCase.RELOCATION_PREPARE,
                record.getCommandCase());
        assertEquals(8L, record.getRelocationPrepare().getApplicationVersion());
        assertArrayEquals(
                ZLinkWireFiles.serviceRecord(bytes), ZLinkServiceM6AWireCodec.encodeRecord(record));

        var storage = legacy.required("B");
        var storageRecords = storage.required("records");
        assertEquals(2, storageRecords.size());
        for (int index = 0; index < storageRecords.size(); index++) {
            var stored = canonical.get(index + 1).required("value");
            var original = storageRecords.get(index);
            assertEquals(index == 0 ? "preparing" : "captured", stored.required("phase").asText());
            assertArrayEquals(hex(original, "payloadHex"), hex(stored, "payloadHex"));
        }
        var captureCrc = new java.util.zip.CRC32C();
        captureCrc.update(hex(storage, "captureChecksumInputHex"));
        assertEquals(
                storage.required("expected").required("relocationChecksumCrc32c").asLong(),
                captureCrc.getValue());

        var boundary = canonical.get(4);
        assertEquals("H.boundaryChecksum", boundary.required("name").asText());
        var input = new ByteArrayOutputStream();
        var records = boundary.required("frozenRecordHex");
        for (var frozen : records) input.writeBytes(HexFormat.of().parseHex(frozen.asText()));
        byte[] frozen = input.toByteArray();
        assertArrayEquals(hex(boundary, "inputHex"), frozen);
        assertEquals(2, records.size());
        assertEquals(boundary.required("boundaryRecordCount").asInt(), records.size());
        var crc = new java.util.zip.CRC32C();
        crc.update(frozen);
        assertEquals(boundary.required("expectedCrc32c").asLong(), crc.getValue());
    }

    @Test
    void durableRelocationManifestReadsItsGoldenChecksumAndSealsTheSameBytes() throws Exception {
        var fixture = fixture("relocation-manifest-v2.json");
        byte[] expected = hex(fixture.required("canonical").get(0), "hex");
        var format = ServiceWireValidator.DURABLE.RelocationManifestV2;
        assertNull(ServiceWireValidator.openDurable(format, expected, 0, expected.length));
        var manifest =
                ServiceWireV1.RelocationManifestV2.parser()
                        .parseFrom(
                                expected,
                                ServiceWireValidator.DURABLE_BODY_OFFSET,
                                expected.length - ServiceWireValidator.DURABLE_OVERHEAD);
        assertNull(ServiceWireValidator.validate(manifest));
        assertEquals(0x3a09a84eL, Integer.toUnsignedLong(manifest.getTotalChecksumCrc32C()));

        byte[] body = manifest.toByteArray();
        byte[] sealed = new byte[expected.length];
        assertNull(ServiceWireValidator.sealDurable(format, body, 0, body.length, sealed, 0));
        assertArrayEquals(expected, sealed);

        var crcFailure =
                fixture.required("reject").findValues("name").stream()
                        .anyMatch(name -> name.asText().equals("crcMismatch"));
        assertTrue(crcFailure);
        for (var row : fixture.required("reject")) {
            if (row.required("name").asText().equals("crcMismatch")) {
                byte[] broken = hex(row, "hex");
                assertEquals(
                        new ServiceWireValidator.ValidationError(
                                row.required("rule").asText(), row.required("field").asText()),
                        ServiceWireValidator.openDurable(format, broken, 0, broken.length));
            }
        }
    }

    @Test
    void statefulMessagesUseSharedSchemaBytes() throws Exception {
        var shared = fixture("stateful-message-v2.json");
        var canonical = shared.required("canonical");
        var rejected = shared.required("reject");
        assertEquals(7, canonical.size());
        assertEquals(2, rejected.size());
        assertEquals(6, shared.required("dropped").size());
        var commands =
                List.of(
                        ServiceWireV1.ServiceRecord.CommandCase.SPOT_SEND,
                        ServiceWireV1.ServiceRecord.CommandCase.SPOT_REQUEST,
                        ServiceWireV1.ServiceRecord.CommandCase.ACTOR_SEND,
                        ServiceWireV1.ServiceRecord.CommandCase.ACTOR_SEND,
                        ServiceWireV1.ServiceRecord.CommandCase.ACTOR_REQUEST,
                        ServiceWireV1.ServiceRecord.CommandCase.ACTOR_REQUEST,
                        ServiceWireV1.ServiceRecord.CommandCase.INSTANCE_SPOT_FOLLOW);
        for (int index = 0; index < canonical.size(); index++) {
            var frames = fixtureFrames(canonical.get(index));
            assertEquals(2, frames.size());
            var record =
                    ZLinkServiceM6AWireCodec.parseHead(java.nio.ByteBuffer.wrap(frames.get(0)));
            assertEquals(commands.get(index), record.getCommandCase());
            assertFramesEqual(
                    List.of(ZLinkWireFiles.serviceRecord(frames.getFirst(), frames.get(1))),
                    ZLinkRouteMeshApplicationWire.bytes(record, frames.get(1)));
        }
        for (var vector : rejected) {
            var frames = fixtureFrames(vector);
            var record =
                    ZLinkServiceM6AWireCodec.parseHead(java.nio.ByteBuffer.wrap(frames.get(0)));
            var failure =
                    assertThrows(
                            ZLinkServiceWireException.class,
                            () ->
                                    ZLinkServiceM6AWireCodec.validatePayload(
                                            record,
                                            frames.get(1).length,
                                            ServiceWireValidator.NO_CONTEXT),
                            vector.required("name").asText());
            assertTrue(failure.getMessage().contains(vector.required("rule").asText()));
        }
    }

    @Test
    void boundSessionCloseUsesSharedCrossLanguageBytes() throws Exception {
        var shared = fixture("bound-session-close-v2.json");
        var canonical = shared.required("canonical");
        var rejected = shared.required("reject");
        assertEquals(1, canonical.size());
        assertEquals(4, rejected.size());
        var frames = fixtureFrames(canonical.get(0));
        assertEquals(1, frames.size());
        byte[] bytes = ZLinkWireFiles.serviceRecord(frames.getFirst());
        var record = ZLinkServiceM6AWireCodec.parseRecord(java.nio.ByteBuffer.wrap(bytes));
        assertEquals(
                ServiceWireV1.ServiceRecord.CommandCase.BOUND_SESSION_CLOSE,
                record.getCommandCase());

        var adapter = new ZLinkServiceM6BWireCodec();
        var reply =
                ZLinkServiceM6AWireCodec.encodeGenericReply(
                        1, 0, FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE);
        assertEquals(1, adapter.decodeBoundSessionCloseReply(reply).correlation());
        assertThrows(
                ZLinkServiceWireException.class,
                () -> adapter.decodeBoundSessionCloseReply(Arrays.copyOf(reply, reply.length + 1)));
        assertEquals(
                "player",
                ZLinkControlWireTestDecoder.decodeBoundSessionClose(adapter, bytes).actorId());
        assertArrayEquals(
                bytes,
                adapter.encodeBoundSessionClose(
                        ZLinkControlWireTestDecoder.decodeBoundSessionClose(adapter, bytes)));
        for (var malformed : rejected) {
            assertThrows(
                    ZLinkServiceWireException.class,
                    () ->
                            ZLinkControlWireTestDecoder.decodeBoundSessionClose(
                                    adapter,
                                    ZLinkWireFiles.serviceRecord(
                                            fixtureFrames(malformed).getFirst())),
                    malformed.required("name").asText());
        }
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        ZLinkServiceM6AWireCodec.validatePayload(
                                record, 1, ServiceWireValidator.NO_CONTEXT));
    }

    @Test
    void weightValidatorAcceptsBothBoundsAndRejectsValuesOutsideTheContract() throws Exception {
        for (int weight : new int[] {0, 10_000}) {
            var entry =
                    ServiceWireV1.ChannelEntry.newBuilder()
                            .setChannelName("channel")
                            .setWeight(weight)
                            .build();
            assertNull(ServiceWireValidator.validate(entry));
            var parsedEntry = ServiceWireV1.ChannelEntry.parseFrom(entry.toByteArray());
            assertTrue(parsedEntry.hasWeight());
            assertEquals(weight, parsedEntry.getWeight());
            assertArrayEquals(entry.toByteArray(), parsedEntry.toByteArray());

            var server = weightedServer(weight);
            assertNull(ServiceWireValidator.validate(server));
            var parsedServer = ServiceWireV1.ClientServerAdmission.parseFrom(server.toByteArray());
            assertTrue(parsedServer.getCase2().hasWeight());
            assertEquals(weight, parsedServer.getCase2().getWeight());
            assertArrayEquals(server.toByteArray(), parsedServer.toByteArray());
        }
        for (int weight : new int[] {-1, 10_001}) {
            var entry =
                    ServiceWireV1.ChannelEntry.newBuilder()
                            .setChannelName("channel")
                            .setWeight(weight)
                            .build();
            var invalidEntry = ServiceWireValidator.validate(entry);
            var invalidServer = ServiceWireValidator.validate(weightedServer(weight));
            assertNotNull(invalidEntry);
            assertEquals("weight", invalidEntry.rule());
            assertNotNull(invalidServer);
            assertEquals("weight", invalidServer.rule());
        }
    }

    private static ServiceWireV1.ClientServerAdmission weightedServer(int weight) {
        return ServiceWireV1.ClientServerAdmission.newBuilder()
                .setCase2(
                        ServiceWireV1.ClientServerAdmission.Case2.newBuilder()
                                .setChannelName("channel")
                                .setDirection(
                                        ServiceWireV1.ClientServerDirection
                                                .CLIENT_SERVER_DIRECTION_CLIENT_TO_SERVER)
                                .setServerRid(
                                        com.google.protobuf.ByteString.copyFrom(new byte[] {1}))
                                .setLifecycleGeneration(1)
                                .setDescriptorRevision(1)
                                .setWeight(weight)
                                .setRuntimeState(ServiceWireV1.RuntimeState.RUNTIME_STATE_SERVING)
                                .setSecurityIdentity("identity")
                                .setNormalizedEffectiveMaxMessageBytes(1)
                                .setAdvertisedEndpoint("tcp://127.0.0.1:1234"))
                .build();
    }

    private static List<byte[]> fixtureFrames(JsonNode vector) {
        List<byte[]> frames = new ArrayList<>();
        for (var frame : vector.required("framesHex")) {
            frames.add(HexFormat.of().parseHex(frame.asText()));
        }
        return frames;
    }

    @Test
    void batch3RuntimeAndGeneratedCodecsMatchCanonicalGoldens() throws Exception {
        assertCanonicalV2Commands("reply-relay-v2.json", "session-relocation-barrier-v2.json");
    }

    @Test
    void batch3RuntimeAndGeneratedCodecsRejectTheSameMalformedBytes() throws Exception {
        String relay = "reply-relay-v2.json";
        String sessions = "session-relocation-barrier-v2.json";
        List<byte[]> malformed = new ArrayList<>(v2Heads(sessions, "reject"));
        malformed.addAll(v2Heads(relay, "reject"));
        for (String file : List.of(relay, sessions)) {
            for (byte[] bytes : v2Heads(file, "canonical")) {
                malformed.add(Arrays.copyOf(bytes, bytes.length - 1));
                malformed.add(Arrays.copyOf(bytes, bytes.length + 1));
            }
        }
        var sealed =
                ServiceWireV1.ServiceRecord.parseFrom(v2Heads(sessions, "canonical").get(1))
                        .toBuilder();
        var explicitZero =
                com.google.protobuf.UnknownFieldSet.newBuilder()
                        .addField(
                                ServiceWireV1.SessionRelocationSealed.SEAL_RESULT_FIELD_NUMBER,
                                com.google.protobuf.UnknownFieldSet.Field.newBuilder()
                                        .addVarint(0)
                                        .build())
                        .build();
        sealed.getSessionRelocationSealedBuilder().clearSealResult().setUnknownFields(explicitZero);
        malformed.add(sealed.build().toByteArray());
        for (byte[] bytes : malformed) assertBothReject(bytes);
    }

    @Test
    void batch4RuntimeAndGeneratedCodecsMatchCanonicalGoldens() throws Exception {
        assertCanonicalV2Commands(
                "user-spot-create-v2.json", "user-spot-close-v2.json", "actor-create-v2.json");
    }

    @Test
    void batch4RuntimeAndGeneratedCodecsRejectTheSameMalformedGoldens() throws Exception {
        String close = "user-spot-close-v2.json";
        for (String file : List.of("user-spot-create-v2.json", close, "actor-create-v2.json")) {
            for (byte[] bytes : v2Heads(file, "reject")) assertBothReject(bytes);
        }
        var incompleteTarget =
                ServiceWireV1.ServiceRecord.parseFrom(v2Heads(close, "canonical").getFirst())
                        .toBuilder();
        incompleteTarget.getUserSpotCloseBuilder().getTargetBuilder().clearExpectedStoreVersion();
        assertBothReject(incompleteTarget.build().toByteArray());
    }

    @Test
    void zljrRuntimeAndGeneratedCodecsMatchCanonicalGolden() throws Exception {
        for (int index : new int[] {0, 1}) {
            var frames = ZLinkActorJoinRecoveryCodecTest.goldenCase(index);
            var header = ServiceWireV1.RelocationRecordHeader.parseFrom(frames[0]);
            var generated = ServiceWireV1.JoinRelocationSavedWorkPayload.parseFrom(frames[1]);
            var runtime =
                    ZLinkActorJoinRecoveryCodecTest.decode(
                            new ZLinkServiceFrozenRecordCodec.WireRecord(
                                    header.getSavedWork().getRecord(), frames[1]));
            var rebuilt = ZLinkActorJoinRecoveryCodec.encodeSavedWork(runtime);
            assertArrayEquals(
                    frames[0],
                    header.toBuilder()
                            .setSavedWork(
                                    header.getSavedWork().toBuilder().setRecord(rebuilt.header()))
                            .build()
                            .toByteArray());
            assertArrayEquals(frames[1], rebuilt.payload());
            assertArrayEquals(frames[1], generated.toByteArray());
        }
    }

    @Test
    void zljrGeneratedCodecRoundTripsRequestAndReplyAboveOneMib() throws Exception {
        var frames = ZLinkActorJoinRecoveryCodecTest.goldenCase(0);
        var header = ServiceWireV1.RelocationRecordHeader.parseFrom(frames[0]);
        var record = header.getSavedWork().getRecord();
        var payload = ServiceWireV1.JoinRelocationSavedWorkPayload.parseFrom(frames[1]);
        byte[] request = new byte[1024 * 1024 + 1];
        byte[] reply = new byte[1024 * 1024 + 1];
        Arrays.fill(request, (byte) 0x5a);
        Arrays.fill(reply, (byte) 0xa5);
        var large =
                payload.toBuilder()
                        .setRequest(com.google.protobuf.ByteString.copyFrom(request))
                        .setReply(com.google.protobuf.ByteString.copyFrom(reply))
                        .setMetadata(
                                payload.getMetadata().toBuilder()
                                        .setReservedPayloadBytes(
                                                ZLinkActorJoinRecoveryCodec.reservedPayloadBytes(
                                                        request.length,
                                                        payload.getMetadata()
                                                                .getRelocationContentType())))
                        .build()
                        .toByteArray();
        var runtime =
                ZLinkActorJoinRecoveryCodecTest.decode(
                        new ZLinkServiceFrozenRecordCodec.WireRecord(record, large));
        var restored =
                ServiceWireV1.JoinRelocationSavedWorkPayload.parseFrom(
                        ZLinkActorJoinRecoveryCodec.encodeSavedWork(runtime).payload());
        assertArrayEquals(request, restored.getRequest().toByteArray());
        assertArrayEquals(reply, restored.getReply().toByteArray());
    }

    @Test
    void zljrRuntimeAndGeneratedCodecsRejectTheSameMalformedGoldens() throws Exception {
        var frames = ZLinkActorJoinRecoveryCodecTest.goldenCase(0);
        var header = ServiceWireV1.RelocationRecordHeader.parseFrom(frames[0]);
        var record = header.getSavedWork().getRecord();
        var join = record.getBody().getJoinRelocationSavedWork();
        var wrongProfile =
                record.toBuilder()
                        .setBody(
                                record.getBody().toBuilder()
                                        .setJoinRelocationSavedWork(
                                                join.toBuilder()
                                                        .setPayloadDescriptor(
                                                                join
                                                                        .getPayloadDescriptor()
                                                                        .toBuilder()
                                                                        .setContentType(
                                                                                "application/x-wrong"))))
                        .build();
        var missingRequest =
                ServiceWireV1.JoinRelocationSavedWorkPayload.parseFrom(frames[1]).toBuilder()
                        .clearRequest()
                        .build()
                        .toByteArray();
        List<ZLinkServiceFrozenRecordCodec.WireRecord> invalid =
                List.of(
                        new ZLinkServiceFrozenRecordCodec.WireRecord(wrongProfile, frames[1]),
                        new ZLinkServiceFrozenRecordCodec.WireRecord(record, missingRequest),
                        new ZLinkServiceFrozenRecordCodec.WireRecord(
                                record, Arrays.copyOf(frames[1], frames[1].length - 1)),
                        new ZLinkServiceFrozenRecordCodec.WireRecord(
                                record, Arrays.copyOf(frames[1], frames[1].length + 1)));
        for (var malformed : invalid) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> ZLinkActorJoinRecoveryCodecTest.decode(malformed));
            var malformedHeader =
                    header.toBuilder()
                            .setSavedWork(
                                    header.getSavedWork().toBuilder().setRecord(malformed.header()))
                            .build();
            assertNotNull(
                    RelocationStreamValidator.validateRecordPayload(
                            malformedHeader,
                            malformed.payload(),
                            0,
                            malformed.payload().length,
                            ServiceWireValidator.ValidatorContext.EMPTY,
                            null));
        }
    }

    private static byte[] runtimeCommandRoundTrip(byte[] bytes) {
        var codec = new ZLinkServiceM6BWireCodec();
        var record = ZLinkServiceM6AWireCodec.parseRecord(java.nio.ByteBuffer.wrap(bytes));
        return switch (record.getCommandCase()) {
            case REPLY_RELAY -> {
                var relocation = new ZLinkServiceRelocationWireCodec();
                ZLinkServiceM6AWireCodec.validatePayload(
                        record, 0, ServiceWireValidator.NO_CONTEXT);
                yield relocation
                        .encodeReplyRelayFrames(
                                relocation.projectReplyRelay(record.getReplyRelay(), null))
                        .getFirst();
            }
            case SESSION_RELOCATION_SEAL ->
                    codec.encodeSessionRelocationSeal(
                            ZLinkControlWireTestDecoder.decodeSessionRelocationSeal(codec, bytes));
            case SESSION_RELOCATION_SEALED ->
                    codec.encodeSessionRelocationSealed(
                            ZLinkControlWireTestDecoder.decodeSessionRelocationSealed(
                                    codec, bytes));
            case SESSION_RELOCATION_ROUTE ->
                    codec.encodeSessionRelocationRoute(
                            ZLinkControlWireTestDecoder.decodeSessionRelocationRoute(codec, bytes));
            case REPLY_RELAY_ACK -> {
                var relocation = new ZLinkServiceRelocationWireCodec();
                ZLinkServiceM6AWireCodec.validatePayload(
                        record, 0, ServiceWireValidator.NO_CONTEXT);
                yield relocation.encodeReplyRelayAck(
                        relocation.projectReplyRelayAck(record.getReplyRelayAck()));
            }
            case USER_SPOT_CREATE ->
                    codec.encodeUserSpotCreateHeader(
                            ZLinkControlWireTestDecoder.decodeUserSpotCreateHeader(codec, bytes));
            case USER_SPOT_CLOSE ->
                    codec.encodeUserSpotCloseHeader(
                            ZLinkControlWireTestDecoder.decodeUserSpotCloseHeader(codec, bytes));
            case ACTOR_CREATE ->
                    codec.encodeActorCreateHeader(
                            ZLinkControlWireTestDecoder.decodeActorCreateHeader(codec, bytes));
            default -> throw new IllegalArgumentException("unknown command");
        };
    }

    private static byte[] generatedCommandRoundTrip(byte[] bytes) throws Exception {
        var value = ServiceWireV1.ServiceRecord.parseFrom(bytes);
        ZLinkServiceM6AWireCodec.validatePayload(value, 0, ServiceWireValidator.NO_CONTEXT);
        return value.toByteArray();
    }

    private static void assertCanonicalV2Commands(String... files) throws Exception {
        for (String file : files) {
            for (byte[] bytes : v2Heads(file, "canonical")) {
                assertArrayEquals(
                        ZLinkWireFiles.serviceRecord(bytes),
                        runtimeCommandRoundTrip(ZLinkWireFiles.serviceRecord(bytes)));
                assertArrayEquals(bytes, generatedCommandRoundTrip(bytes));
            }
        }
    }

    private static void assertBothReject(byte[] bytes) {
        assertThrows(
                IllegalArgumentException.class,
                () -> runtimeCommandRoundTrip(ZLinkWireFiles.serviceRecord(bytes)));
        assertThrows(Exception.class, () -> generatedCommandRoundTrip(bytes));
    }

    private static List<byte[]> v2Heads(String file, String section) throws Exception {
        List<byte[]> result = new ArrayList<>();
        for (JsonNode entry : fixture(file).path(section)) {
            result.add(HexFormat.of().parseHex(entry.path("framesHex").get(0).asText()));
        }
        return result;
    }

    private static JsonNode fixture(String file) throws Exception {
        return JSON.readTree(Files.readString(ZLinkWireFiles.golden(file)));
    }

    private static void assertFramesEqual(List<byte[]> expected, List<byte[]> actual) {
        assertTrue(expected.size() == actual.size());
        for (int index = 0; index < expected.size(); index++) {
            assertArrayEquals(expected.get(index), actual.get(index));
        }
    }
}
