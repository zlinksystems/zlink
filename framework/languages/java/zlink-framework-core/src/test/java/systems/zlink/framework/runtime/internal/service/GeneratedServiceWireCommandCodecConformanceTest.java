package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.DynamicTest.dynamicTest;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;

import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import systems.zlink.framework.runtime.protocol.ServiceWirePilotCodec;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import java.io.ByteArrayOutputStream;
import zlink.framework.channel.v1.ChannelHeaderV1;
import zlink.framework.service.v1.ServiceWireV1;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

final class GeneratedServiceWireCommandCodecConformanceTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final ServiceWireCodec.DecoderContext CONTEXT =
            new ServiceWireCodec.DecoderContext(null, null, null, 0xffff_ffffL, 4_294_966_774L);

    @TestFactory
    Stream<DynamicTest> protobufV2Golden() throws IOException {
        var tests = new ArrayList<DynamicTest>();
        try (var files = Files.list(ZLinkWireFiles.golden("actor-join-reply-v2.json").getParent())) {
            for (var file : files.filter(path -> path.toString().endsWith("-v2.json")).sorted().toList()) {
                var fixture = JSON.readTree(file.toFile());
                if (!"gen/golden-v2/generate.mjs".equals(fixture.path("generator").asText())) {
                    continue;
                }
                for (String group : List.of("canonical", "reject")) {
                    for (var row : fixture.path(group)) {
                        tests.add(dynamicTest(file.getFileName() + ": " + row.required("name").asText(),
                                () -> checkV2Golden(row)));
                    }
                }
            }
        }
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
            var value = ServiceWireV1.InstanceActivationRecoveryV2.parser().parseFrom(
                    wire, ServiceWireValidator.DURABLE_BODY_OFFSET,
                    wire.length - ServiceWireValidator.DURABLE_OVERHEAD);
            var withoutMetadata = value.toBuilder().clearMetadata().build();
            byte[] body = withoutMetadata.toByteArray();
            byte[] absent = new byte[body.length + ServiceWireValidator.DURABLE_OVERHEAD];
            assertNull(ServiceWireValidator.sealDurable(
                    ServiceWireValidator.DURABLE.InstanceActivationRecoveryV2,
                    body, 0, body.length, absent, 0));
            assertEquals(0, codec.decode(absent).metadataFrame().length);
            assertArrayEquals(absent, codec.encode(codec.decode(absent)));
        }
        for (var row : fixture.required("reject")) {
            assertThrows(IllegalArgumentException.class, () -> codec.decode(hex(row, "hex")),
                    row.required("name").asText());
        }
    }

    private static void addMetadataAndUtf8Tests(List<DynamicTest> tests) throws IOException {
        final String name = "protobuf-validator-boundaries-v2.json";
        var fixture = JSON.readTree(ZLinkWireFiles.golden(name).toFile());
        for (var row : fixture.required("metadata")) {
            tests.add(dynamicTest(name + ": metadata size " + row.required("encodedBytes").asInt(), () -> {
                String key = row.required("key").asText();
                String value = row.required("unit").asText().repeat(row.required("repeat").asInt());
                var channel = ChannelHeaderV1.ChannelHeader.newBuilder()
                        .addMetadata(ChannelHeaderV1.MetadataEntry.newBuilder().setKey(key).setValue(value))
                        .build();
                assertEquals(row.required("encodedBytes").asInt(), channel.getSerializedSize());
                var metadata = ServiceWireV1.MetadataFrame.newBuilder()
                        .addItems(ServiceWireV1.MetadataEntry.newBuilder().setKey(key).setValue(value))
                        .build();
                var parsed = ServiceWireV1.MetadataFrame.parseFrom(metadata.toByteArray());
                assertEquals(metadata, parsed);
                var error = ServiceWireValidator.validate(parsed);
                if (row.required("error").isNull()) assertNull(error);
                else assertEquals(row.required("error").asText(), error.rule());
            }));
        }
        for (var row : fixture.required("wireUtf8")) {
            tests.add(dynamicTest(name + ": UTF-8 " + row.required("hex").asText(), () -> {
                byte[] encoded = hex(row, "hex");
                if (row.required("value").isNull()) {
                    assertThrows(InvalidProtocolBufferException.class,
                            () -> ServiceWireV1.MetadataEntry.parseFrom(encoded));
                } else {
                    assertEquals(row.required("value").asText(),
                            ServiceWireV1.MetadataEntry.parseFrom(encoded).getKey());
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
            assertEquals(row.required("crc32c").asLong(),
                    ServiceWireValidator.crc32c(bytes, 0, bytes.length));
            if (row.has("layer")) {
                assertNotEquals(row.required("expectedCrc32c").asLong(), row.required("crc32c").asLong());
                assertTrue(ServiceWireValidator.RUNTIME_RULES.stream()
                        .anyMatch(rule -> rule.name().equals(row.required("rule").asText())));
            } else {
                assertEquals(row.required("expectedCrc32c").asLong(), row.required("crc32c").asLong());
                var combined = new ByteArrayOutputStream();
                for (var record : row.required("frozenRecordHex")) {
                    combined.writeBytes(HexFormat.of().parseHex(record.asText()));
                }
                assertArrayEquals(bytes, combined.toByteArray());
            }
        } else if (row.has("enum")) {
            var type = ServiceWireV1.getDescriptor().findEnumTypeByName(row.required("enum").asText());
            for (var value : row.required("values")) {
                assertEquals(value.required("number").asInt(),
                        type.findValueByName(value.required("protoName").asText()).getNumber());
            }
        } else {
            var source = fixture("canonical-wire-regressions-v1.json");
            String pointer = "/" + row.required("legacy").asText()
                    .replaceAll("\\[(\\d+)]", ".$1").replace('.', '/');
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
        int operation = kind.isMissingNode() ? ServiceWireValidator.NO_CONTEXT
                : ServiceWireV1.MeshOperationKind.valueOf(kind.asText()).getNumber();
        var validatorContext = new ServiceWireValidator.ValidatorContext(
                frames.size(), payload == null ? -1 : payload.length, context.has("maxPayloadBytes"),
                context.path("maxPayloadBytes").asLong(), operation, ServiceWireValidator.NO_CONTEXT);
        if ("parse".equals(row.path("layer").asText())) {
            assertThrows(InvalidProtocolBufferException.class, () -> parser.parseFrom(head));
            return;
        }
        var value = (Message) parser.parseFrom(head);
        ServiceWireValidator.ValidationError error;
        if (value instanceof ServiceWireV1.RelocationRecordHeader header && payload != null) {
            error = RelocationStreamValidator.validateRecordPayload(header, payload, 0, payload.length,
                    validatorContext, (record, data, offset, length, attachment) -> {
                        assertNotNull(attachment);
                        assertArrayEquals(payload, attachment.toByteArray());
                    });
        } else {
            error = (ServiceWireValidator.ValidationError) ServiceWireValidator.class
                    .getMethod("validate", type, ServiceWireValidator.ValidatorContext.class)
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
    }

    private static String lastField(String path) {
        return path.substring(path.lastIndexOf('.') + 1).replace("_", "").toLowerCase(Locale.ROOT);
    }

    private static Class<? extends Message> protobufType(JsonNode row) throws ClassNotFoundException {
        return Class.forName(ServiceWireV1.class.getName() + "$" + row.required("message").asText())
                .asSubclass(Message.class);
    }

    private static void checkV2Durable(JsonNode row) throws Exception {
        var name = row.required("message").asText();
        var format = (ServiceWireValidator.DurableFormat) ServiceWireValidator.DURABLE.class
                .getField(name).get(null);
        byte[] bytes = hex(row, "hex");
        var error = ServiceWireValidator.openDurable(format, bytes, 0, bytes.length);
        if ("durable-envelope".equals(row.path("layer").asText())) {
            assertEquals(new ServiceWireValidator.ValidationError(
                    row.required("rule").asText(), row.required("field").asText()), error);
            return;
        }
        assertNull(error);
        var type = protobufType(row);
        var parser = (Parser<?>) type.getMethod("parser").invoke(null);
        var value = (Message) parser.parseFrom(bytes, ServiceWireValidator.DURABLE_BODY_OFFSET,
                bytes.length - ServiceWireValidator.DURABLE_OVERHEAD);
        assertNull(ServiceWireValidator.class.getMethod("validate", type).invoke(null, value));
        byte[] body = value.toByteArray();
        byte[] rebuilt = new byte[bytes.length];
        assertNull(ServiceWireValidator.sealDurable(format, body, 0, body.length, rebuilt, 0));
        assertArrayEquals(bytes, rebuilt);
    }

    private static void checkV2Stream(JsonNode row) throws IOException {
        byte[] bytes = hex(row, "streamHex");
        long length = row.path("declaredBytes").asLong(row.path("streamLength").asLong());
        long crc = row.path("expectedCrc32c").asLong(row.path("streamCrc32c").asLong());
        var rebuilt = new ByteArrayOutputStream();
        var output = CodedOutputStream.newInstance(rebuilt);
        var headers = new ArrayList<ServiceWireV1.RelocationRecordHeader>();
        var stream = new RelocationStreamValidator(length, crc, ServiceWireValidator.ValidatorContext.EMPTY,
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
        ServiceWireValidator.ValidationError error = null;
        for (int i = 0; i < bytes.length && error == null; i++) {
            error = stream.push(bytes, i, 1);
        }
        if (error == null) error = stream.finish();
        if (row.has("rule")) {
            assertNotNull(error);
            assertEquals(row.required("rule").asText(), error.rule());
        } else {
            assertNull(error);
            assertEquals(row.required("records").asInt(), headers.size());
            output.flush();
            assertArrayEquals(bytes, rebuilt.toByteArray());
        }
    }

    private static byte[] hex(JsonNode row, String field) {
        return HexFormat.of().parseHex(row.required(field).asText());
    }

    @Test
    void canonicalWireRegressionsPreserveVersionPhasesAndBoundaryChecksum() throws Exception {
        var golden = fixture("canonical-wire-regressions-v1.json");
        var target = golden.path("A");
        byte[] bytes = HexFormat.of().parseHex(target.path("hex").asText());
        var decoded =
                (ServiceWireCodec.RelocationPrepareCommand)
                        ServiceWireCodec.decodeCommand(List.of(bytes), CONTEXT);
        assertEquals(8L, decoded.applicationVersion().value());
        assertArrayEquals(bytes, ServiceWireCodec.encodeCommand(decoded, CONTEXT));

        var records = golden.path("B").path("records");
        assertEquals(2, records.size());
        for (int index = 0; index < records.size(); index++) {
            byte[] payload =
                    HexFormat.of().parseHex(records.get(index).path("payloadHex").asText());
            var state =
                    (ServiceWireCodec.AuthorityRelocationStateTrue)
                            ServiceWireCodec.decodeAuthorityRelocationState(payload, CONTEXT);
            assertEquals(
                    index == 0
                            ? ServiceWireCodec.RelocationPhase.PREPARING
                            : ServiceWireCodec.RelocationPhase.CAPTURED,
                    state.phase());
            assertEquals(
                    golden.path("B").path("expected").path("relocationChecksumCrc32c").asLong(),
                    Integer.toUnsignedLong(state.relocationChecksumCrc32c().value()));
            assertArrayEquals(
                    payload, ServiceWireCodec.encodeAuthorityRelocationState(state, CONTEXT));
        }

        var boundary = golden.path("H");
        var input = new ByteArrayOutputStream();
        for (var record : boundary.path("frozenRecordHex"))
            input.writeBytes(HexFormat.of().parseHex(record.asText()));
        byte[] frozen = input.toByteArray();
        assertEquals(boundary.path("checksumInputHex").asText(), HexFormat.of().formatHex(frozen));
        assertEquals(
                boundary.path("expected").path("boundaryRecordCount").asInt(),
                boundary.path("frozenRecordHex").size());
        var crc = new java.util.zip.CRC32C();
        crc.update(frozen);
        assertEquals(
                boundary.path("expected").path("boundaryChecksumCrc32c").asLong(), crc.getValue());
    }

    @Test
    void statefulMessagesUseSharedSchemaBytes() throws Exception {
        var shared = fixture("stateful-message-v1.json");
        assertEquals(8, shared.path("valid").size());
        assertEquals(4, shared.path("invalid").size());
        for (var vector : shared.path("valid")) {
            List<byte[]> frames = new ArrayList<>();
            for (var frame : vector.path("framesHex"))
                frames.add(HexFormat.of().parseHex(frame.asText()));
            var decoded = ServiceWireCodec.decodeCommand(frames, CONTEXT);
            assertEquals(vector.path("commandId").asInt(), decoded.id());
            assertFramesEqual(frames, ServiceWireCodec.encodeCommandFrames(decoded, CONTEXT));
        }
        for (var vector : shared.path("invalid")) {
            List<byte[]> frames = new ArrayList<>();
            for (var frame : vector.path("framesHex"))
                frames.add(HexFormat.of().parseHex(frame.asText()));
            assertThrows(
                    IOException.class,
                    () -> ServiceWireCodec.decodeCommand(frames, CONTEXT),
                    vector.path("name").asText());
        }
    }

    @Test
    void boundSessionCloseUsesSharedCrossLanguageBytes() throws Exception {
        var shared = fixture("bound-session-close-v1.json");
        var bytes = hex(shared.path("canonical"));
        var decoded = ServiceWireCodec.decodeCommand(List.of(bytes), CONTEXT);
        assertEquals(54, decoded.id());
        assertArrayEquals(bytes, ServiceWireCodec.encodeCommand(decoded, CONTEXT));
        var adapter = new ZLinkServiceM6BWireCodec();
        var reply = new ZLinkServiceM6AWireCodec().encodeReplyHeader(1, 0, 0);
        assertEquals(1, adapter.decodeBoundSessionCloseReply(reply).correlation());
        assertThrows(
                ZLinkServiceWireException.class,
                () -> adapter.decodeBoundSessionCloseReply(Arrays.copyOf(reply, reply.length + 1)));
        assertEquals("player", adapter.decodeBoundSessionClose(bytes).actorId());
        assertArrayEquals(
                bytes, adapter.encodeBoundSessionClose(adapter.decodeBoundSessionClose(bytes)));
        for (var malformed : shared.path("malformed"))
            assertThrows(
                    IOException.class,
                    () -> ServiceWireCodec.decodeCommand(List.of(hex(malformed)), CONTEXT));
        assertThrows(
                IOException.class,
                () -> ServiceWireCodec.decodeCommand(List.of(bytes, new byte[0]), CONTEXT));
    }

    @Test
    void weightEncoderAcceptsBothBoundsAndRejectsValuesOutsideTheContract() throws Exception {
        for (int weight : new int[] {0, 10_000}) {
            var entry =
                    new ServiceWireCodec.ChannelEntry(
                            new ServiceWireCodec.Text8("channel"),
                            new ServiceWireCodec.U32(weight));
            assertEquals(
                    entry,
                    ServiceWireCodec.decodeChannelEntry(
                            ServiceWireCodec.encodeChannelEntry(entry, CONTEXT), CONTEXT));
            var server = weightedServer(weight);
            byte[] encoded = ServiceWireCodec.encodeClientServerAdmission(server, CONTEXT);
            assertArrayEquals(
                    encoded,
                    ServiceWireCodec.encodeClientServerAdmission(
                            ServiceWireCodec.decodeClientServerAdmission(encoded, CONTEXT),
                            CONTEXT));
        }
        for (int weight : new int[] {-1, 10_001}) {
            var entry =
                    new ServiceWireCodec.ChannelEntry(
                            new ServiceWireCodec.Text8("channel"),
                            new ServiceWireCodec.U32(weight));
            var server = weightedServer(weight);
            assertThrows(
                    IOException.class, () -> ServiceWireCodec.encodeChannelEntry(entry, CONTEXT));
            assertThrows(
                    IOException.class,
                    () -> ServiceWireCodec.encodeClientServerAdmission(server, CONTEXT));
        }
    }

    private static ServiceWireCodec.ClientServerAdmissionServer weightedServer(int weight) {
        return new ServiceWireCodec.ClientServerAdmissionServer(
                ServiceWireCodec.ClientServerRole.SERVER,
                new ServiceWireCodec.Text8("channel"),
                ServiceWireCodec.ClientServerDirection.CLIENT_TO_SERVER,
                new ServiceWireCodec.Rid(new byte[] {1}),
                new ServiceWireCodec.NonzeroU64(1),
                new ServiceWireCodec.NonzeroU64(1),
                new ServiceWireCodec.U32(weight),
                ServiceWireCodec.RuntimeState.SERVING,
                new ServiceWireCodec.Text8("identity"),
                new ServiceWireCodec.NonzeroU32(1),
                new ServiceWireCodec.Endpoint("tcp://127.0.0.1:1234"));
    }

    @Test
    void batch3RuntimeAndGeneratedCodecsMatchCanonicalGoldens() throws Exception {
        for (byte[] bytes : canonicalArray("reply-relay-v1.json")) {
            assertArrayEquals(bytes, runtimeCommandRoundTrip(bytes));
            assertArrayEquals(bytes, generatedCommandRoundTrip(bytes));
        }
        for (byte[] bytes : canonicalArray("relocation-control-v1.json")) {
            assertArrayEquals(bytes, runtimeCommandRoundTrip(bytes));
            assertArrayEquals(bytes, generatedCommandRoundTrip(bytes));
        }
        for (byte[] bytes : canonicalArray("session-relocation-barrier-v1.json")) {
            assertArrayEquals(bytes, runtimeCommandRoundTrip(bytes));
            assertArrayEquals(bytes, generatedCommandRoundTrip(bytes));
        }
    }

    @Test
    void batch3RuntimeAndGeneratedCodecsRejectTheSameMalformedBytes() throws Exception {
        List<byte[]> malformed = new ArrayList<>(array("relocation-control-v1.json", "malformed"));
        malformed.addAll(array("session-relocation-barrier-v1.json", "malformed"));
        for (byte[] bytes : canonicalArray("reply-relay-v1.json")) {
            malformed.addAll(mutations(bytes));
        }
        for (byte[] bytes : canonicalArray("session-relocation-barrier-v1.json")) {
            malformed.addAll(mutations(bytes));
        }
        for (byte[] bytes : malformed) {
            assertTrue(runtimeCommandRejects(bytes));
            assertThrows(Exception.class, () -> generatedCommandRoundTrip(bytes));
        }
    }

    @Test
    void batch4RuntimeAndGeneratedCodecsMatchCanonicalGoldens() throws Exception {
        for (String file :
                List.of(
                        "user-spot-create-v1.json",
                        "user-spot-close-v1.json",
                        "actor-create-v1.json")) {
            byte[] bytes = canonicalObject(file);
            assertArrayEquals(bytes, runtimeCommandRoundTrip(bytes));
            assertArrayEquals(bytes, generatedCommandRoundTrip(bytes));
        }
    }

    @Test
    void batch4RuntimeAndGeneratedCodecsRejectTheSameMalformedGoldens() throws Exception {
        for (String file :
                List.of(
                        "user-spot-create-v1.json",
                        "user-spot-close-v1.json",
                        "actor-create-v1.json")) {
            for (byte[] bytes : array(file, "malformed")) {
                assertTrue(runtimeCommandRejects(bytes));
                assertThrows(Exception.class, () -> generatedCommandRoundTrip(bytes));
            }
        }
    }

    @Test
    void zljrRuntimeAndGeneratedCodecsMatchCanonicalGolden() throws Exception {
        byte[] bytes = canonicalObject("zljr-v1.json");
        var runtime = ZLinkActorJoinRecoveryCodec.decodeSavedWork(bytes).orElseThrow();
        var generated = ServiceWirePilotCodec.decodeZljrRecordV1(bytes);

        assertArrayEquals(bytes, ZLinkActorJoinRecoveryCodec.encodeSavedWork(runtime));
        assertArrayEquals(bytes, ServiceWirePilotCodec.encodeZljrRecordV1(generated));
    }

    @Test
    void zljrGeneratedCodecRoundTripsRequestAndReplyAboveOneMib() throws Exception {
        var canonical = ServiceWirePilotCodec.decodeZljrRecordV1(canonicalObject("zljr-v1.json"));
        byte[] request = new byte[1024 * 1024 + 1];
        byte[] reply = new byte[1024 * 1024 + 1];
        Arrays.fill(request, (byte) 0x5a);
        Arrays.fill(reply, (byte) 0xa5);
        var large =
                new ServiceWirePilotCodec.ZljrRecordV1(
                        canonical.source(),
                        canonical.operation(),
                        canonical.metadata(),
                        request,
                        reply);

        var restored =
                ServiceWirePilotCodec.decodeZljrRecordV1(
                        ServiceWirePilotCodec.encodeZljrRecordV1(large));

        assertArrayEquals(request, restored.request());
        assertArrayEquals(reply, restored.reply());
    }

    @Test
    void zljrRuntimeAndGeneratedCodecsRejectTheSameMalformedGoldens() throws Exception {
        for (byte[] bytes : array("zljr-v1.json", "malformed")) {
            assertTrue(runtimeZljrRejects(bytes));
            assertThrows(Exception.class, () -> ServiceWirePilotCodec.decodeZljrRecordV1(bytes));
        }
    }

    @Test
    void finalGeneratedCodecConformsToEveryIndexedFixture() throws Exception {
        JsonNode fixtures = fixtureIndex().path("fixtures");
        assertEquals(10, fixtures.size());
        int canonicalCount = 0;
        int malformedCount = 0;
        for (JsonNode indexed : fixtures) {
            String file = indexed.path("goldenFixture").asText().substring("golden/".length());
            JsonNode golden = fixture(file);
            String kind = indexed.path("kind").asText();
            for (JsonNode canonical : indexed.path("canonical")) {
                canonicalCount++;
                JsonNode pointers = canonical.path("pointers");
                switch (kind) {
                    case "durable" -> {
                        byte[] bytes = pointedHex(golden, pointers, "encodedHex");
                        String format = indexed.path("surface").path("format").asText();
                        assertArrayEquals(
                                bytes,
                                ServiceWireCodec.encodeDurable(
                                        format,
                                        ServiceWireCodec.decodeDurable(format, bytes, CONTEXT),
                                        CONTEXT),
                                file);
                        byte[] malformed = Arrays.copyOf(bytes, bytes.length);
                        malformed[malformed.length - 1] ^= 1;
                        assertThrows(
                                Exception.class,
                                () -> ServiceWireCodec.decodeDurable(format, malformed, CONTEXT),
                                file);
                    }
                    case "logical" -> {
                        byte[] bytes = pointedHex(golden, pointers, "logicalHex");
                        assertArrayEquals(
                                bytes,
                                ServiceWireCodec.encodeLogicalRelocationEnvelopeV1(
                                        ServiceWireCodec.decodeLogicalRelocationEnvelopeV1(
                                                bytes, CONTEXT),
                                        CONTEXT),
                                file);
                        byte[] malformed = Arrays.copyOf(bytes, bytes.length + 1);
                        assertThrows(
                                Exception.class,
                                () ->
                                        ServiceWireCodec.decodeLogicalRelocationEnvelopeV1(
                                                malformed, CONTEXT),
                                file);
                    }
                    case "command" -> {
                        List<byte[]> frames = indexedCommandFrames(golden, pointers, indexed.path("surface").path("commandId").asInt());
                        assertFramesEqual(
                                frames,
                                ServiceWireCodec.encodeCommandFrames(
                                        ServiceWireCodec.decodeCommand(frames, CONTEXT), CONTEXT));
                    }
                    default -> throw new IllegalStateException("unknown fixture kind: " + kind);
                }
            }
            if (kind.equals("command")) {
                for (JsonNode malformed : indexed.path("malformed")) {
                    malformedCount++;
                    List<byte[]> frames = indexedCommandFrames(golden, malformed.path("pointers"), indexed.path("surface").path("commandId").asInt());
                    assertThrows(
                            Exception.class,
                            () -> ServiceWireCodec.decodeCommand(frames, CONTEXT),
                            file + ":" + malformed.path("name").asText());
                }
            }
        }
        assertEquals(14, canonicalCount);
        assertEquals(19, malformedCount);
        JsonNode operationCases = fixtureIndex().path("operationCases");
        assertEquals(100, operationCases.size());
        Map<String, Set<String>> boundaryPairs = new HashMap<>();
        for (JsonNode operationCase : operationCases) {
            String operation = operationCase.path("operation").asText();
            if (operationCase.has("boundaryPair")) {
                boundaryPairs
                        .computeIfAbsent(
                                operationCase.path("boundaryPair").asText(),
                                ignored -> new HashSet<>())
                        .add(operationCase.path("expect").asText());
            }
            if (operation.equals("logical-stream")) {
                exerciseLogicalStream(operationCase, context(operationCase));
                continue;
            }
            for (String direction : directions(operationCase)) {
                String message =
                        operation + ":" + operationCase.path("name").asText() + ":" + direction;
                if (operationCase.path("expect").asText().equals("accept")) {
                    assertOperationCaseAccepted(operationCase, direction, message);
                } else {
                    Exception failure =
                            assertThrows(
                                    Exception.class,
                                    () -> applyOperationCase(operationCase, direction),
                                    message);
                    if (operationCase.has("expectedFailure")) {
                        assertTrue(
                                failure.getMessage()
                                        .contains(
                                                operationCase
                                                        .path("expectedFailure")
                                                        .path("javaMessage")
                                                        .asText()),
                                message + ": " + failure);
                    }
                }
            }
        }
        assertEquals(25, boundaryPairs.size());
        for (Map.Entry<String, Set<String>> pair : boundaryPairs.entrySet()) {
            assertEquals(Set.of("accept", "reject"), pair.getValue(), pair.getKey());
        }
    }

    private static void assertOperationCaseAccepted(
            JsonNode operationCase, String direction, String message) throws Exception {
        try {
            applyOperationCase(operationCase, direction);
        } catch (Exception failure) {
            throw new AssertionError(message, failure);
        }
    }

    private static List<String> directions(JsonNode operationCase) {
        List<String> result = new ArrayList<>();
        for (JsonNode direction : operationCase.path("directions")) {
            result.add(direction.asText());
        }
        return result.isEmpty() ? List.of("decode") : result;
    }

    private static void applyOperationCase(JsonNode operationCase, String direction)
            throws Exception {
        if (!direction.equals("encode") && !direction.equals("decode")) {
            throw new IllegalStateException("unknown operation direction: " + direction);
        }
        JsonNode surface = operationCase.path("surface");
        ServiceWireCodec.DecoderContext context = context(operationCase);
        ServiceWireCodec.DecoderContext seedContext =
                operationCase.path("operation").asText().equals("negotiated-bound")
                        ? CONTEXT
                        : context;
        switch (surface.path("format").asText()) {
            case "type" -> {
                byte[] bytes = operationBytes(operationCase);
                String type = surface.path("type").asText();
                if (direction.equals("decode")) {
                    decodeType(type, bytes, context);
                } else {
                    Object value;
                    if (operationCase.has("input")) {
                        value = inputValue(type, operationCase.path("input"));
                    } else if (operationCase.has("encodeInputHex")) {
                        Object seed =
                                decodeType(
                                        type,
                                        HexFormat.of()
                                                .parseHex(
                                                        operationCase
                                                                .path("encodeInputHex")
                                                                .asText()),
                                        seedContext);
                        if (!operationCase
                                .path("encodeMutation")
                                .asText()
                                .equals("duplicate-first-item")) {
                            throw new IllegalStateException("unknown encode mutation");
                        }
                        ServiceWireCodec.SavedWorkVector vector =
                                (ServiceWireCodec.SavedWorkVector) seed;
                        value =
                                new ServiceWireCodec.SavedWorkVector(
                                        List.of(vector.items().get(0), vector.items().get(0)));
                    } else {
                        value = decodeType(type, bytes, seedContext);
                    }
                    assertArrayEquals(bytes, encodeType(type, value, context));
                }
            }
            case "command" -> {
                List<byte[]> frames = hexFrames(operationCase.path("framesHex"));
                if (direction.equals("decode")) {
                    ServiceWireCodec.decodeCommand(frames, context);
                } else {
                    assertFramesEqual(
                            frames,
                            ServiceWireCodec.encodeCommandFrames(
                                    ServiceWireCodec.decodeCommand(frames, seedContext), context));
                }
            }
            case "semantic" ->
                    ServiceWireCodec.validateReplyPredicate(
                            ServiceWireCodec.RequestTerminalResult.valueOf(
                                    enumName(
                                            operationCase
                                                    .path("input")
                                                    .path("terminalResult")
                                                    .asText())),
                            ServiceWireCodec.FrameworkErrorCode.valueOf(
                                    enumName(
                                            operationCase
                                                    .path("input")
                                                    .path("failureCode")
                                                    .asText())));
            case "relocation-envelope-v1" -> {
                if (operationCase.path("operation").asText().equals("logical-stream")) {
                    exerciseLogicalStream(operationCase, context);
                } else if (direction.equals("decode")) {
                    byte[] bytes = operationBytes(operationCase);
                    ServiceWireCodec.decodeLogicalRelocationEnvelopeV1(bytes, context);
                } else {
                    byte[] bytes = operationBytes(operationCase);
                    assertArrayEquals(
                            bytes,
                            ServiceWireCodec.encodeLogicalRelocationEnvelopeV1(
                                    ServiceWireCodec.decodeLogicalRelocationEnvelopeV1(
                                            bytes, CONTEXT),
                                    context));
                }
            }
            case "authority-payload-v1" -> {
                byte[] bytes = operationBytes(operationCase);
                if (direction.equals("decode")) {
                    ServiceWireCodec.decodeDurable("authority-payload-v1", bytes, context);
                } else {
                    assertArrayEquals(
                            bytes,
                            ServiceWireCodec.encodeDurable(
                                    "authority-payload-v1",
                                    ServiceWireCodec.decodeDurable(
                                            "authority-payload-v1", bytes, CONTEXT),
                                    context));
                }
            }
            default -> throw new IllegalStateException("unknown operation case surface");
        }
    }

    private static void exerciseLogicalStream(
            JsonNode operationCase, ServiceWireCodec.DecoderContext context) throws Exception {
        ServiceWireCodec.LogicalRelocationEnvelopeV1Decoder decoder =
                new ServiceWireCodec.LogicalRelocationEnvelopeV1Decoder(context);
        if (operationCase.has("syntheticPriorInputByteCount")) {
            decoder.setSyntheticPriorInputByteCountForTest(
                    operationCase.path("syntheticPriorInputByteCount").asLong());
        }
        ServiceWireCodec.RelocationEnvelopeV1 complete = null;
        long supplied = 0;
        for (int index = 0; index < operationCase.path("chunksHex").size(); index++) {
            byte[] chunk =
                    HexFormat.of().parseHex(operationCase.path("chunksHex").path(index).asText());
            ServiceWireCodec.LogicalDecodeStep<ServiceWireCodec.RelocationEnvelopeV1> step;
            try {
                step = decoder.push(chunk, index == operationCase.path("finalChunkIndex").asInt());
            } catch (ServiceWireCodec.LogicalDecodeException failure) {
                assertEquals("reject", operationCase.path("expect").asText());
                assertEquals(operationCase.path("failureChunkIndex").asInt(), index);
                assertEquals(
                        operationCase.path("failureKind").asText(),
                        operationCase.path("chunkOutcomes").path(index).asText());
                assertEquals(
                        operationCase.path("failureKind").asText().toUpperCase(),
                        failure.kind().name());
                assertEquals(operationCase.path("failureOffset").asLong(), failure.offset());
                var failureKind = failure.kind();
                var failureOffset = failure.offset();
                Arrays.fill(chunk, (byte) 0);
                assertEquals(failureKind, failure.kind());
                assertEquals(failureOffset, failure.offset());
                if (operationCase.path("assertChunkReleasedAfterFailure").asBoolean(false)) {
                    assertThrows(
                            IllegalStateException.class, () -> decoder.push(new byte[0], false));
                    assertEquals(failureKind, failure.kind());
                    assertEquals(failureOffset, failure.offset());
                }
                return;
            }
            assertTrue(
                    operationCase.path("failureChunkIndex").asInt(-1) != index,
                    "expected logical failure was not raised");
            supplied += chunk.length;
            Arrays.fill(chunk, (byte) 0);
            assertTrue(
                    step.bufferedInputByteCount()
                            <= operationCase.path("maximumBufferedInputBytes").asInt());
            JsonNode expectedBuffered =
                    operationCase.path("expectedBufferedInputByteCounts").path(index);
            if (expectedBuffered.isIntegralNumber()) {
                assertEquals(expectedBuffered.asInt(), step.bufferedInputByteCount());
            }
            assertEquals(supplied, step.consumedByteCount());
            assertTrue(
                    step.continuationDepth()
                            <= ServiceWireCodec.LogicalRelocationEnvelopeV1Decoder
                                    .MAXIMUM_CONTINUATION_DEPTH);
            assertEquals(
                    operationCase.path("chunkOutcomes").path(index).asText(),
                    step.progress() == ServiceWireCodec.LogicalDecodeProgress.NEED_MORE
                            ? "need-more"
                            : "complete");
            if (step.progress() == ServiceWireCodec.LogicalDecodeProgress.COMPLETE) {
                complete = step.value();
            }
        }
        assertEquals("accept", operationCase.path("expect").asText());
        assertTrue(complete != null);
        assertThrows(IllegalStateException.class, () -> decoder.push(new byte[0], true));
        assertArrayEquals(
                operationBytesJoinedChunks(operationCase),
                ServiceWireCodec.encodeLogicalRelocationEnvelopeV1(complete, context));
    }

    private static byte[] operationBytesJoinedChunks(JsonNode operationCase) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        for (JsonNode chunk : operationCase.path("chunksHex")) {
            bytes.writeBytes(HexFormat.of().parseHex(chunk.asText()));
        }
        return bytes.toByteArray();
    }

    private static ServiceWireCodec.DecoderContext context(JsonNode operationCase) {
        JsonNode values = operationCase.path("context");
        boolean missing =
                operationCase.path("operation").asText().equals("negotiated-bound")
                        && values.isMissingNode();
        Long messageBytes =
                values.has("effectiveCompleteMessageBytes")
                        ? values.path("effectiveCompleteMessageBytes").asLong()
                        : missing ? null : 0xffff_ffffL;
        Long payloadBytes =
                values.has("effectiveCompleteMessageBytesMinusActualEnvelopeOverhead")
                        ? values.path("effectiveCompleteMessageBytesMinusActualEnvelopeOverhead")
                                .asLong()
                        : missing ? null : 4_294_966_774L;
        ServiceWireCodec.MeshOperationKind operationKind =
                values.has("originalOperationKind")
                        ? ServiceWireCodec.MeshOperationKind.valueOf(
                                enumName(values.path("originalOperationKind").asText()))
                        : null;
        return new ServiceWireCodec.DecoderContext(
                operationKind, null, null, messageBytes, payloadBytes);
    }

    private static byte[] operationBytes(JsonNode operationCase) throws Exception {
        if (operationCase.has("hex")) {
            return HexFormat.of().parseHex(operationCase.path("hex").asText());
        }
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        JsonNode recipe = operationCase.path("byteRecipe");
        for (JsonNode segment : recipe.path("segments")) {
            if (segment.has("hex")) {
                bytes.writeBytes(HexFormat.of().parseHex(segment.path("hex").asText()));
            } else {
                byte[] repeated = new byte[segment.path("count").asInt()];
                Arrays.fill(repeated, (byte) segment.path("repeatByte").asInt());
                bytes.writeBytes(repeated);
            }
        }
        byte[] result = bytes.toByteArray();
        assertEquals(recipe.path("encodedBytes").asInt(), result.length);
        assertEquals(
                recipe.path("sha256").asText(),
                HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(result)));
        return result;
    }

    private static Object decodeType(
            String type, byte[] bytes, ServiceWireCodec.DecoderContext context) throws Exception {
        return switch (type) {
            case "application-version" -> ServiceWireCodec.decodeApplicationVersion(bytes, context);
            case "bool8" -> ServiceWireCodec.decodeBool8(bytes, context);
            case "rid" -> ServiceWireCodec.decodeRid(bytes, context);
            case "text8" -> ServiceWireCodec.decodeText8(bytes, context);
            case "optional-actor-ref" -> ServiceWireCodec.decodeOptionalActorRef(bytes, context);
            case "actor-ref" -> ServiceWireCodec.decodeActorRef(bytes, context);
            case "sorted-text8-vector" -> ServiceWireCodec.decodeSortedText8Vector(bytes, context);
            case "metadata-frame" -> ServiceWireCodec.decodeMetadataFrame(bytes, context);
            case "application-payload-envelope-v1" ->
                    ServiceWireCodec.decodeApplicationPayloadEnvelopeV1(bytes, context);
            case "relocation-object-identity" ->
                    ServiceWireCodec.decodeRelocationObjectIdentity(bytes, context);
            case "descriptor-extension" ->
                    ServiceWireCodec.decodeDescriptorExtension(bytes, context);
            case "aggregate-participant-vector" ->
                    ServiceWireCodec.decodeAggregateParticipantVector(bytes, context);
            case "saved-work-vector" -> ServiceWireCodec.decodeSavedWorkVector(bytes, context);
            case "application-payload-bytes" ->
                    ServiceWireCodec.decodeApplicationPayloadBytes(bytes, context);
            case "creation-operation-terminal-v1" ->
                    ServiceWireCodec.decodeCreationOperationTerminalV1(bytes, context);
            default -> throw new IllegalStateException("unknown fixture type: " + type);
        };
    }

    private static byte[] encodeType(
            String type, Object value, ServiceWireCodec.DecoderContext context) throws Exception {
        return switch (type) {
            case "application-version" ->
                    ServiceWireCodec.encodeApplicationVersion(
                            (ServiceWireCodec.ApplicationVersion) value, context);
            case "bool8" -> ServiceWireCodec.encodeBool8((ServiceWireCodec.Bool8) value, context);
            case "rid" -> ServiceWireCodec.encodeRid((ServiceWireCodec.Rid) value, context);
            case "text8" -> ServiceWireCodec.encodeText8((ServiceWireCodec.Text8) value, context);
            case "optional-actor-ref" ->
                    ServiceWireCodec.encodeOptionalActorRef(
                            (ServiceWireCodec.OptionalActorRef) value, context);
            case "actor-ref" ->
                    ServiceWireCodec.encodeActorRef((ServiceWireCodec.ActorRef) value, context);
            case "sorted-text8-vector" ->
                    ServiceWireCodec.encodeSortedText8Vector(
                            (ServiceWireCodec.SortedText8Vector) value, context);
            case "metadata-frame" ->
                    ServiceWireCodec.encodeMetadataFrame(
                            (ServiceWireCodec.MetadataFrame) value, context);
            case "application-payload-envelope-v1" ->
                    ServiceWireCodec.encodeApplicationPayloadEnvelopeV1(
                            (ServiceWireCodec.ApplicationPayloadEnvelopeV1) value, context);
            case "relocation-object-identity" ->
                    ServiceWireCodec.encodeRelocationObjectIdentity(
                            (ServiceWireCodec.RelocationObjectIdentity) value, context);
            case "descriptor-extension" ->
                    ServiceWireCodec.encodeDescriptorExtension(
                            (ServiceWireCodec.DescriptorExtension) value, context);
            case "aggregate-participant-vector" ->
                    ServiceWireCodec.encodeAggregateParticipantVector(
                            (ServiceWireCodec.AggregateParticipantVector) value, context);
            case "saved-work-vector" ->
                    ServiceWireCodec.encodeSavedWorkVector(
                            (ServiceWireCodec.SavedWorkVector) value, context);
            case "application-payload-bytes" ->
                    ServiceWireCodec.encodeApplicationPayloadBytes(
                            (ServiceWireCodec.ApplicationPayloadBytes) value, context);
            case "creation-operation-terminal-v1" ->
                    ServiceWireCodec.encodeCreationOperationTerminalV1(
                            (ServiceWireCodec.CreationOperationTerminalV1) value, context);
            default -> throw new IllegalStateException("unknown fixture type: " + type);
        };
    }

    private static Object inputValue(String type, JsonNode input) {
        return switch (type) {
            case "text8" -> new ServiceWireCodec.Text8(input.asText());
            case "optional-actor-ref" ->
                    new ServiceWireCodec.OptionalActorRef(
                            new ServiceWireCodec.OptionalText8(
                                    input.path("actorId").isNull()
                                            ? null
                                            : input.path("actorId").asText()),
                            input.path("generation").isNull()
                                    ? null
                                    : new ServiceWireCodec.NonzeroU64(
                                            input.path("generation").asLong()));
            case "sorted-text8-vector" ->
                    new ServiceWireCodec.SortedText8Vector(
                            nodes(input).stream()
                                    .map(value -> new ServiceWireCodec.Text8(value.asText()))
                                    .toList());
            case "relocation-object-identity" -> relocationIdentity(input);
            case "descriptor-extension" -> descriptorExtension(input);
            case "aggregate-participant-vector" ->
                    new ServiceWireCodec.AggregateParticipantVector(
                            nodes(input).stream()
                                    .map(
                                            GeneratedServiceWireCommandCodecConformanceTest
                                                    ::participant)
                                    .toList());
            case "application-payload-bytes" -> {
                byte[] bytes = new byte[input.path("count").asInt()];
                Arrays.fill(bytes, (byte) input.path("repeatByte").asInt());
                yield new ServiceWireCodec.ApplicationPayloadBytes(bytes);
            }
            case "creation-operation-terminal-v1" ->
                    new ServiceWireCodec.CreationOperationTerminalV1(
                            ServiceWireCodec.RequestTerminalResult.valueOf(
                                    enumName(input.path("terminalResult").asText())),
                            ServiceWireCodec.FrameworkErrorCode.valueOf(
                                    enumName(input.path("failureCode").asText())),
                            ServiceWireCodec.Bool8.valueOf(
                                    enumName(input.path("hasCreation").asText())),
                            null,
                            ServiceWireCodec.Bool8.valueOf(
                                    enumName(input.path("hasApplicationPayload").asText())),
                            null);
            default -> throw new IllegalStateException("unsupported fixture input: " + type);
        };
    }

    private static ServiceWireCodec.RelocationObjectIdentity relocationIdentity(JsonNode input) {
        JsonNode actor = input.path("actor");
        return new ServiceWireCodec.RelocationObjectIdentityActor(
                ServiceWireCodec.StatefulObjectKind.valueOf(
                        enumName(input.path("objectKind").asText())),
                new ServiceWireCodec.ActorRef(
                        new ServiceWireCodec.Text8(actor.path("actorId").asText()),
                        new ServiceWireCodec.NonzeroU64(actor.path("objectGeneration").asLong())),
                new ServiceWireCodec.NonzeroU64(
                        input.path("expectedAuthorityOwnerGeneration").asLong()));
    }

    private static ServiceWireCodec.MaintenanceAggregateParticipantV1 participant(JsonNode input) {
        return new ServiceWireCodec.MaintenanceAggregateParticipantV1(
                relocationIdentity(input.path("object")),
                new ServiceWireCodec.AuthorityStoreVersion(
                        input.path("expectedStoreVersion").asText()),
                new ServiceWireCodec.AggregateParticipantMutationBytes(
                        HexFormat.of().parseHex(input.path("mutationHex").asText())));
    }

    private static ServiceWireCodec.DescriptorExtension descriptorExtension(JsonNode input) {
        List<ServiceWireCodec.Text8> capabilities =
                nodes(input.path("protocolCapabilities")).stream()
                        .map(value -> new ServiceWireCodec.Text8(value.asText()))
                        .toList();
        return new ServiceWireCodec.DescriptorExtension(
                input.path("runtimeState").isNull()
                        ? null
                        : ServiceWireCodec.RuntimeState.valueOf(
                                enumName(input.path("runtimeState").asText())),
                new ServiceWireCodec.ApplicationVersion(input.path("applicationVersion").asLong()),
                null,
                null,
                null,
                new ServiceWireCodec.SortedText8Vector(capabilities),
                ServiceWireCodec.ObjectRole.valueOf(enumName(input.path("objectRole").asText())),
                new ServiceWireCodec.U32(input.path("placementWeight").asInt()),
                new ServiceWireCodec.ObjectCapacityLimit(input.path("activeCapacityLimit").asInt()),
                new ServiceWireCodec.ObjectPendingCapacityLimit(
                        input.path("pendingCapacityLimit").asInt()),
                new ServiceWireCodec.U32(input.path("activeCapacityUsed").asInt()),
                new ServiceWireCodec.U32(input.path("pendingCapacityUsed").asInt()));
    }

    private static List<JsonNode> nodes(JsonNode array) {
        List<JsonNode> result = new ArrayList<>();
        array.forEach(result::add);
        return result;
    }

    private static List<byte[]> hexFrames(JsonNode frames) {
        List<byte[]> result = new ArrayList<>();
        for (JsonNode frame : frames) {
            result.add(HexFormat.of().parseHex(frame.asText()));
        }
        return result;
    }

    private static String enumName(String value) {
        return value.replaceAll("([a-z0-9])([A-Z])", "$1_$2").toUpperCase();
    }

    private static byte[] runtimeCommandRoundTrip(byte[] bytes) {
        var codec = new ZLinkServiceM6BWireCodec();
        return switch (Byte.toUnsignedInt(bytes[3])) {
            case 30, 31, 34, 40, 52, 53 -> {
                var control = new ZLinkCanonicalRelocationControlCodec();
                yield control.encode(control.decode(bytes));
            }
            case 33 -> {
                var relocation = new ZLinkServiceRelocationWireCodec();
                yield relocation.encodeReplyRelay(relocation.decodeReplyRelay(bytes));
            }
            case 42 -> codec.encodeSessionRelocationSeal(codec.decodeSessionRelocationSeal(bytes));
            case 43 ->
                    codec.encodeSessionRelocationSealed(codec.decodeSessionRelocationSealed(bytes));
            case 44 ->
                    codec.encodeSessionRelocationRoute(codec.decodeSessionRelocationRoute(bytes));
            case 46 -> {
                var relocation = new ZLinkServiceRelocationWireCodec();
                yield relocation.encodeReplyRelayAck(relocation.decodeReplyRelayAck(bytes));
            }
            case 47 -> codec.encodeUserSpotCreateHeader(codec.decodeUserSpotCreateHeader(bytes));
            case 48 -> codec.encodeUserSpotCloseHeader(codec.decodeUserSpotCloseHeader(bytes));
            case 49 -> codec.encodeActorCreateHeader(codec.decodeActorCreateHeader(bytes));
            default -> throw new IllegalArgumentException("unknown command");
        };
    }

    private static byte[] generatedCommandRoundTrip(byte[] bytes) throws Exception {
        return switch (Byte.toUnsignedInt(bytes[3])) {
            case 30 ->
                    ServiceWirePilotCodec.encodeRelocationReady30(
                            ServiceWirePilotCodec.decodeRelocationReady30(bytes));
            case 31 ->
                    ServiceWirePilotCodec.encodeRelocationData31(
                            ServiceWirePilotCodec.decodeRelocationData31(bytes));
            case 33 ->
                    ServiceWirePilotCodec.encodeReplyRelay33(
                                    ServiceWirePilotCodec.decodeReplyRelay33(List.of(bytes)))
                            .get(0);
            case 34 ->
                    ServiceWirePilotCodec.encodeRelocationCutover34(
                            ServiceWirePilotCodec.decodeRelocationCutover34(bytes));
            case 40 ->
                    new ZLinkCanonicalRelocationControlCodec()
                            .encode(new ZLinkCanonicalRelocationControlCodec().decode(bytes));
            case 42 ->
                    new ZLinkServiceM6BWireCodec()
                            .encodeSessionRelocationSeal(
                                    new ZLinkServiceM6BWireCodec()
                                            .decodeSessionRelocationSeal(bytes));
            case 43 ->
                    ServiceWirePilotCodec.encodeSessionRelocationSealed43(
                            ServiceWirePilotCodec.decodeSessionRelocationSealed43(bytes));
            case 44 ->
                    ServiceWirePilotCodec.encodeSessionRelocationRoute44(
                            ServiceWirePilotCodec.decodeSessionRelocationRoute44(bytes));
            case 46 ->
                    ServiceWirePilotCodec.encodeReplyRelayAck46(
                            ServiceWirePilotCodec.decodeReplyRelayAck46(bytes));
            case 47 ->
                    ServiceWirePilotCodec.encodeUserSpotCreate47(
                            ServiceWirePilotCodec.decodeUserSpotCreate47(bytes));
            case 48 ->
                    ServiceWirePilotCodec.encodeUserSpotClose48(
                            ServiceWirePilotCodec.decodeUserSpotClose48(bytes));
            case 49 ->
                    ServiceWirePilotCodec.encodeActorCreate49(
                            ServiceWirePilotCodec.decodeActorCreate49(bytes));
            case 52 ->
                    ServiceWirePilotCodec.encodeRelocationState52(
                            ServiceWirePilotCodec.decodeRelocationState52(bytes));
            case 53 ->
                    ServiceWirePilotCodec.encodeRelocationFailed53(
                            ServiceWirePilotCodec.decodeRelocationFailed53(bytes));
            default -> throw new IllegalArgumentException("unknown command");
        };
    }

    private static boolean runtimeCommandRejects(byte[] bytes) {
        try {
            runtimeCommandRoundTrip(bytes);
            return false;
        } catch (Exception expected) {
            return true;
        }
    }

    private static boolean runtimeZljrRejects(byte[] bytes) {
        try {
            return ZLinkActorJoinRecoveryCodec.decodeSavedWork(bytes).isEmpty();
        } catch (Exception expected) {
            return true;
        }
    }

    private static List<byte[]> mutations(byte[] bytes) {
        return List.of(
                Arrays.copyOf(bytes, bytes.length - 1), Arrays.copyOf(bytes, bytes.length + 1));
    }

    private static byte[] canonicalObject(String file) throws Exception {
        return hex(fixture(file).path("canonical"));
    }

    private static List<byte[]> canonicalArray(String file) throws Exception {
        return array(file, "canonical");
    }

    private static List<byte[]> array(String file, String section) throws Exception {
        List<byte[]> result = new ArrayList<>();
        for (JsonNode entry : fixture(file).path(section)) {
            result.add(hex(entry));
        }
        return result;
    }

    private static byte[] hex(JsonNode entry) {
        return HexFormat.of().parseHex(entry.path("hex").asText());
    }

    private static JsonNode fixture(String file) throws Exception {
        return JSON.readTree(Files.readString(ZLinkWireFiles.golden(file)));
    }

    private static JsonNode fixtureIndex() throws Exception {
        return JSON.readTree(Files.readString(ZLinkWireFiles.generated("fixtures/index.json")));
    }

    private static byte[] pointedHex(JsonNode fixture, JsonNode pointers, String name) {
        return HexFormat.of().parseHex(fixture.at(pointers.path(name).asText()).asText());
    }

    private static List<byte[]> indexedCommandFrames(JsonNode fixture, JsonNode pointers, int command) {
        var frames = pointedFrames(fixture, pointers);
        if (command != systems.zlink.framework.runtime.protocol.ServiceWireConstants.COMMAND_BOUND_SESSION_SEND) {
            return frames;
        }
        // The indexed command 36 fixture specifies frame 0. Supply its required application frame
        // so rejection of a malformed head also proves something about that head.
        var payload = new ZLinkServiceM6AWireCodec.ApplicationPayload(
                "Message", "application/json", new byte[] {'{', '}'});
        return List.of(frames.getFirst(), new ZLinkServiceM6AWireCodec().encodeApplicationPayload(payload));
    }

    private static List<byte[]> pointedFrames(JsonNode fixture, JsonNode pointers) {
        JsonNode framesPointer = pointers.path("framesHex");
        if (!framesPointer.isMissingNode()) {
            List<byte[]> frames = new ArrayList<>();
            for (JsonNode frame : fixture.at(framesPointer.asText())) {
                frames.add(HexFormat.of().parseHex(frame.asText()));
            }
            return frames;
        }
        return List.of(pointedHex(fixture, pointers, "hex"));
    }

    private static void assertFramesEqual(List<byte[]> expected, List<byte[]> actual) {
        assertTrue(expected.size() == actual.size());
        for (int index = 0; index < expected.size(); index++) {
            assertArrayEquals(expected.get(index), actual.get(index));
        }
    }
}
