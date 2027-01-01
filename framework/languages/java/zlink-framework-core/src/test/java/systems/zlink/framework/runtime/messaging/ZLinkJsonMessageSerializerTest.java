package systems.zlink.framework.runtime.messaging;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.exc.InvalidFormatException;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.ZLinkJsonOptional;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.actors.ActorRefSnapshot;
import systems.zlink.framework.runtime.internal.json.ZLinkFrameworkJsonProfile;
import systems.zlink.framework.spots.SpotRef;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinWorkerThread;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

final class ZLinkJsonMessageSerializerTest {
    @Test
    void nullDiagnosticsIdentifyWirePathsOnEncodeAndDecode() {
        var serializer = new ZLinkJsonMessageSerializer();
        var invalid = new DiagnosticValue(null, 1);
        String json =
                """
                {"wire_text":null,"sequence":"1","private":"payload-secret"}
                """;
        assertNullDiagnostic(
                assertThrows(IllegalArgumentException.class, () -> serializer.serialize(invalid)),
                "DiagnosticValue",
                "wire_text");
        assertNullDiagnostic(
                assertThrows(
                        IllegalArgumentException.class,
                        () -> serializer.decodeJson(utf8(json), DiagnosticValue.class)),
                "DiagnosticValue",
                "wire_text");

        var nested = new DiagnosticBatch(List.of(new DiagnosticValue("valid", 1), invalid));
        assertNullDiagnostic(
                assertThrows(IllegalArgumentException.class, () -> serializer.serialize(nested)),
                "DiagnosticBatch",
                "items[1].wire_text");
        assertNullDiagnostic(
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                serializer.decodeJson(
                                        utf8(
                                                "{\"items\":[{\"wire_text\":\"valid\",\"sequence\":\"1\"},"
                                                        + json
                                                        + "]}"),
                                        DiagnosticBatch.class)),
                "DiagnosticBatch",
                "items[1].wire_text");
    }

    @Test
    void numericInt64DiagnosticIdentifiesNestedWirePath() {
        var serializer = new ZLinkJsonMessageSerializer();
        var failure =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                serializer.decodeJson(
                                        utf8(
                                                """
                                {"items":[{"wire_text":"payload-secret","sequence":1}]}
                                """),
                                        DiagnosticBatch.class));
        assertEquals(
                "Message '"
                        + DiagnosticBatch.class.getName()
                        + "': Property 'items[0].sequence' expects a decimal string for a 64-bit integer (framework-json-v1 §5).",
                failure.getMessage());
    }

    private static void assertNullDiagnostic(
            IllegalArgumentException failure, String type, String path) {
        assertEquals(
                "Message '"
                        + ZLinkJsonMessageSerializerTest.class.getName()
                        + "$"
                        + type
                        + "': Property '"
                        + path
                        + "' does not allow null. Declare it nullable (@Nullable). "
                        + "@ZLinkJsonOptional only allows omission.",
                failure.getMessage());
    }

    private static ByteBuffer utf8(String value) {
        return StandardCharsets.UTF_8.encode(value);
    }

    record DiagnosticValue(@JsonProperty("wire_text") String text, long sequence) {}

    record DiagnosticBatch(List<DiagnosticValue> items) {}

    @Test
    void rawArrayDecodeRespectsHeapBufferRange() {
        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();
        byte[] backing = {9, 1, 2, 3, 8};
        ByteBuffer range = ByteBuffer.wrap(backing, 1, 3);
        for (ByteBuffer input : List.of(range, range.slice(), range.asReadOnlyBuffer())) {
            assertArrayEquals(new byte[] {1, 2, 3}, serializer.decodeJson(input, byte[].class));
        }
        assertArrayEquals(backing, serializer.decodeJson(ByteBuffer.wrap(backing), byte[].class));
    }

    @Test
    void declarationNullableAcceptsNullAndUnannotatedReferenceRejectsIt() throws Exception {
        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();
        try (Message payload = Message.from("{\"code\":\"a\",\"note\":null}")) {
            assertEquals(
                    new DeclarationNullable("a", null),
                    serializer.deserializeBorrowed(
                            payload.dataBuffer(), DeclarationNullable.class));
        }
        try (Message payload = Message.from("{\"code\":null,\"note\":\"x\"}")) {
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            serializer.deserializeBorrowed(
                                    payload.dataBuffer(), DeclarationNullable.class));
        }
    }

    @Test
    void missingOptionalReferenceComponentIsNullAndExplicitNullFollowsNullability()
            throws Exception {
        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();
        try (Message payload = Message.from("{\"code\":\"a\"}")) {
            assertEquals(
                    new OptionalReference("a", null),
                    serializer.deserializeBorrowed(payload.dataBuffer(), OptionalReference.class));
        }
        try (Message payload = Message.from("{\"code\":\"a\",\"note\":null}")) {
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            serializer.deserializeBorrowed(
                                    payload.dataBuffer(), OptionalReference.class));
        }
        for (String json : List.of("{\"code\":\"a\"}", "{\"code\":\"a\",\"note\":null}")) {
            try (Message payload = Message.from(json)) {
                assertEquals(
                        new OptionalNullableReference("a", null),
                        serializer.deserializeBorrowed(
                                payload.dataBuffer(), OptionalNullableReference.class));
            }
        }
    }

    record OptionalReference(String code, @ZLinkJsonOptional String note) {}

    record OptionalNullableReference(String code, @ZLinkJsonOptional @Nullable String note) {}

    /** Holds a declaration-target annotation named like JSR 305 or Jakarta Nullable. */
    static final class Jsr305 {
        @java.lang.annotation.Retention(java.lang.annotation.RetentionPolicy.RUNTIME)
        @java.lang.annotation.Target({
            java.lang.annotation.ElementType.PARAMETER,
            java.lang.annotation.ElementType.FIELD,
            java.lang.annotation.ElementType.METHOD
        })
        @interface Nullable {}
    }

    record DeclarationNullable(String code, @Jsr305.Nullable String note) {}

    @Test
    void borrowedTypedJsonPreservesTheArrayDecoderResultsAndErrors() throws Exception {
        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();
        for (String json : List.of("{\"value\":\"한글😀\"}", "null")) {
            try (Message payload = Message.from(json)) {
                assertEquals(
                        ZLinkFrameworkJsonProfile.mapper()
                                .readValue(
                                        json.getBytes(StandardCharsets.UTF_8), ProfileReply.class),
                        serializer.deserializeBorrowed(payload.dataBuffer(), ProfileReply.class));
            }
        }
        for (String json :
                List.of(
                        "",
                        "{",
                        "{\"value\":",
                        "{\"value\":[]}",
                        "{\"value\":null}",
                        "{\"value\":\"first\"} {}",
                        "{\"value\":\"first\",\"future\":{\"nested\":[1e400]}}")) {
            try (Message payload = Message.from(json)) {
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                serializer.deserializeBorrowed(
                                        payload.dataBuffer(), ProfileReply.class));
            }
        }
        ActorRef expected = new ActorRef("actor", 7, "mesh", RoutingId.from(new byte[] {1}));
        try (Message payload = serializer.serializeOwned(expected)) {
            assertEquals(
                    expected, serializer.deserializeBorrowed(payload.dataBuffer(), ActorRef.class));
        }
        SpotRef spot = new SpotRef("spot", 9, "mesh", RoutingId.from(new byte[] {2}));
        try (Message payload = serializer.serializeOwned(spot)) {
            assertEquals(spot, serializer.deserializeBorrowed(payload.dataBuffer(), SpotRef.class));
        }
    }

    @Test
    void nativeAndOwnedJsonKeepTheProfilesBomRejection() {
        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();
        byte[] bomJson = "\uFEFF{\"value\":\"blocked\"}".getBytes(StandardCharsets.UTF_8);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        serializer.deserialize(
                                ZLinkEncodedPayload.from(bomJson), ProfileReply.class));
        try (Message payload = Message.from(bomJson)) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> serializer.deserializeBorrowed(payload.dataBuffer(), ProfileReply.class));
            assertArrayEquals(
                    bomJson, serializer.deserializeBorrowed(payload.dataBuffer(), byte[].class));
        }
    }

    @Test
    void borrowedRawValuesOwnTheirStorageAfterTheInputCloses() {
        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();
        byte[] bytes;
        Message copied;
        try (Message payload = Message.from("raw-value")) {
            bytes = serializer.deserializeBorrowed(payload.dataBuffer(), byte[].class);
            copied = serializer.deserializeBorrowed(payload.dataBuffer(), Message.class);
        }
        try (copied) {
            assertEquals("raw-value", copied.toUtf8String());
            assertEquals("raw-value", new String(bytes, StandardCharsets.UTF_8));
        }
    }

    @Test
    void borrowedTypedJsonPreservesParserCodecForAnnotatedDeserializers() {
        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();
        try (Message payload = Message.from("{\"value\":\"custom\"}")) {
            assertEquals(
                    new CodecAwareValue("custom"),
                    serializer.deserializeBorrowed(payload.dataBuffer(), CodecAwareValue.class));
            assertEquals(
                    new CodecAwareRecord("custom"),
                    serializer.deserializeBorrowed(payload.dataBuffer(), CodecAwareRecord.class));
        }
    }

    @JsonDeserialize(using = CodecAwareDeserializer.class)
    record CodecAwareValue(String value) {}

    public static final class CodecAwareDeserializer extends JsonDeserializer<CodecAwareValue> {
        @Override
        public CodecAwareValue deserialize(JsonParser parser, DeserializationContext context)
                throws IOException {
            JsonNode node = parser.readValueAsTree();
            return new CodecAwareValue(node.get("value").textValue());
        }
    }

    @JsonDeserialize(using = CodecAwareRecordDeserializer.class)
    record CodecAwareRecord(String value) {}

    public static final class CodecAwareRecordDeserializer
            extends JsonDeserializer<CodecAwareRecord> {
        @Override
        public CodecAwareRecord deserialize(JsonParser parser, DeserializationContext context)
                throws IOException {
            return new CodecAwareRecord(parser.readValueAs(ProfileReply.class).value());
        }
    }

    @Test
    void signed64AcceptsCanonicalBoundariesAndEscapedAscii() throws Exception {
        ObjectMapper mapper = ZLinkFrameworkJsonProfile.mapper();
        for (long expected : new long[] {0, 1, -1, Long.MIN_VALUE, Long.MAX_VALUE}) {
            String json = "\"" + expected + "\"";
            assertEquals(expected, mapper.readValue(json, Long.class).longValue());
            assertEquals(expected, mapper.readValue(json, Long.TYPE).longValue());
        }
        assertEquals(12L, mapper.readValue("\"\\u0031\\u0032\"", Long.class).longValue());
        assertEquals(0L, mapper.readValue("\"\\u0030\"", Long.class).longValue());
    }

    @Test
    void signed64PreservesTokenCanonicalAndRangeErrorCategories() throws Exception {
        ObjectMapper mapper = ZLinkFrameworkJsonProfile.mapper();
        for (String invalid :
                List.of(
                        "-0", "+1", "00", "", " ", " 1", "1 ", "1e2", "-", "１", "١", "1\n",
                        "1.0")) {
            JsonMappingException failure =
                    assertThrows(
                            JsonMappingException.class,
                            () -> mapper.readValue(mapper.writeValueAsString(invalid), Long.class),
                            invalid);
            assertEquals(JsonMappingException.class, failure.getClass(), invalid);
            assertEquals(
                    "64-bit integer is not a canonical decimal string",
                    failure.getOriginalMessage(),
                    invalid);
        }
        for (String overflow : List.of("9223372036854775808", "-9223372036854775809")) {
            InvalidFormatException failure =
                    assertThrows(
                            InvalidFormatException.class,
                            () -> mapper.readValue("\"" + overflow + "\"", Long.class),
                            overflow);
            assertTrue(
                    failure.getOriginalMessage()
                            .contains("64-bit integer is outside its supported range"));
        }
        for (String token : List.of("0", "1.0", "true", "{}", "[]")) {
            JsonMappingException failure =
                    assertThrows(
                            JsonMappingException.class,
                            () -> mapper.readValue(token, Long.class),
                            token);
            assertEquals(
                    "64-bit integers must be decimal JSON strings", failure.getOriginalMessage());
        }
        JsonMappingException escapedNoncanonical =
                assertThrows(
                        JsonMappingException.class,
                        () -> mapper.readValue("\"-\\u0030\"", Long.class));
        assertEquals(
                "64-bit integer is not a canonical decimal string",
                escapedNoncanonical.getOriginalMessage());
    }

    @Test
    void consumesEveryFrameworkJsonV1GoldenCase() throws Exception {
        ObjectMapper fixtureMapper = new ObjectMapper();
        GoldenFixture fixture;
        try (InputStream input = getClass().getResourceAsStream("/framework-json-v1.json")) {
            if (input == null) {
                throw new AssertionError("framework-json-v1 fixture is missing");
            }
            fixture = fixtureMapper.readValue(input, GoldenFixture.class);
        }
        assertEquals("framework-json-v1", fixture.format());

        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();
        for (GoldenCase valid : fixture.valid()) {
            GoldenValue decoded =
                    serializer.deserialize(
                            ZLinkEncodedPayload.from(
                                    valid.jsonUtf8().getBytes(StandardCharsets.UTF_8)),
                            GoldenValue.class);
            assertEquals(Long.MIN_VALUE, decoded.signed64());
            assertEquals("18446744073709551615", decoded.unsigned64());
            assertEquals(GoldenState.Ready, decoded.state());
            assertEquals(
                    List.of((byte) 1, (byte) 2),
                    IntStream.range(0, decoded.bytes().length)
                            .mapToObj(index -> decoded.bytes()[index])
                            .toList());
        }
        for (GoldenCase invalid : fixture.invalid()) {
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            serializer.deserialize(
                                    ZLinkEncodedPayload.from(
                                            invalid.jsonUtf8().getBytes(StandardCharsets.UTF_8)),
                                    GoldenValue.class),
                    invalid.name());
        }
    }

    @Test
    void serializesAndDeserializesRecordContracts() {
        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();

        ProfileReply reply =
                serializer.deserialize(
                        serializer.serialize(new ProfileReply("profile:42")), ProfileReply.class);

        assertEquals(new ProfileReply("profile:42"), reply);
    }

    @Test
    void applicationDtoRequiredPresenceMatchesSharedVectors() throws Exception {
        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();
        try (InputStream input =
                getClass().getResourceAsStream("/framework-json-required-presence.txt")) {
            if (input == null) {
                throw new AssertionError("framework-json-required-presence fixture is missing");
            }
            for (String line :
                    new String(input.readAllBytes(), StandardCharsets.UTF_8).split("\\R")) {
                String[] parts = line.split("\\t", 2);
                if (parts.length != 2) {
                    continue;
                }
                boolean expectedValid = parts[0].equals("valid");
                byte[] payload = parts[1].getBytes(StandardCharsets.UTF_8);
                if (!expectedValid) {
                    assertThrows(
                            IllegalArgumentException.class,
                            () ->
                                    serializer.deserialize(
                                            ZLinkEncodedPayload.from(payload),
                                            RequiredPresenceRecord.class),
                            parts[1]);
                    continue;
                }
                RequiredPresenceRecord decoded =
                        serializer.deserialize(
                                ZLinkEncodedPayload.from(payload), RequiredPresenceRecord.class);
                assertEquals(parts[1].contains("\"attempts\"") ? 12 : 0, decoded.attempts());
            }
        }
    }

    @Test
    void javaConstructorParametersWithoutDefaultsRemainRequired() {
        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();
        byte[] validPayload = "{\"code\":\"present\"}".getBytes(StandardCharsets.UTF_8);
        assertEquals(
                "present",
                serializer.deserialize(
                                ZLinkEncodedPayload.from(validPayload),
                                JavaConstructorPayload.class)
                        .code);
        byte[] payload = "{}".getBytes(StandardCharsets.UTF_8);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        serializer.deserialize(
                                ZLinkEncodedPayload.from(payload), JavaConstructorPayload.class));
    }

    @Test
    void jsonPropertyNameDoesNotMakeRecordComponentOptional() {
        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();
        byte[] payload = "{\"accessToken\":null,\"accountId\":7}".getBytes(StandardCharsets.UTF_8);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        serializer.deserialize(
                                ZLinkEncodedPayload.from(payload), RequiredPresenceRecord.class));
    }

    @Test
    void enumFieldsUseNamesAndRejectOrdinals() {
        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();
        EnumPayload expected = new EnumPayload(ProfileReportReason.profile);

        ZLinkEncodedPayload encoded = serializer.serialize(expected);
        assertEquals(
                "{\"reasonId\":\"profile\"}", new String(encoded.bytes(), StandardCharsets.UTF_8));
        assertEquals(expected, serializer.deserialize(encoded, EnumPayload.class));

        for (String json : List.of("{\"reasonId\":1}", "{\"reasonId\":\"1\"}")) {
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            serializer.deserialize(
                                    ZLinkEncodedPayload.from(json.getBytes(StandardCharsets.UTF_8)),
                                    EnumPayload.class),
                    json);
        }
    }

    @Test
    void preservesNullRecordFields() {
        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();

        CourierActorFound reply =
                serializer.deserialize(
                        serializer.serialize(new CourierActorFound("courier-a", null)),
                        CourierActorFound.class);

        assertEquals("courier-a", reply.courierId());
        assertNull(reply.actor());
    }

    @Test
    void preservesFrameworkActorReferences() {
        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();
        ActorRefSnapshot expected =
                new ActorRefSnapshot(
                        "courier-a", 7L, "game", RoutingId.from(new byte[] {0, 65, 66}));

        ActorRefSnapshot actual =
                serializer.deserialize(serializer.serialize(expected), ActorRefSnapshot.class);

        assertEquals(expected, actual);
    }

    @Test
    void actorRefUsesTheExactTypedJsonContract() {
        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();
        ActorRef expected =
                new ActorRef("courier-a", 7, "game", RoutingId.from(new byte[] {0, 65, 66}));

        ZLinkEncodedPayload encoded = serializer.serialize(expected);
        assertEquals(
                "{\"actorId\":\"courier-a\",\"objectGeneration\":\"7\","
                        + "\"meshName\":\"game\",\"nodeRid\":\"004142\"}",
                new String(encoded.bytes(), StandardCharsets.UTF_8));
        assertEquals(expected, serializer.deserialize(encoded, ActorRef.class));

        assertThrows(
                IllegalArgumentException.class,
                () ->
                        serializer.deserialize(
                                ZLinkEncodedPayload.from(
                                        ("{\"actorId\":\"courier-a\",\"objectGeneration\":7,"
                                                        + "\"meshName\":\"game\",\"nodeRid\":\"004142\"}")
                                                .getBytes(StandardCharsets.UTF_8)),
                                ActorRef.class));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        serializer.deserialize(
                                ZLinkEncodedPayload.from(
                                        ("{\"actorId\":\"courier-a\",\"actorId\":\"duplicate\","
                                                        + "\"objectGeneration\":\"7\",\"meshName\":\"game\","
                                                        + "\"nodeRid\":\"004142\"}")
                                                .getBytes(StandardCharsets.UTF_8)),
                                ActorRef.class));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        serializer.deserialize(
                                ZLinkEncodedPayload.from(
                                        ("{\"actorId\":\"courier-a\",\"objectGeneration\":\"7\","
                                                        + "\"meshName\":\"game\",\"nodeRid\":\"004142\","
                                                        + "\"unknown\":true}")
                                                .getBytes(StandardCharsets.UTF_8)),
                                ActorRef.class));
    }

    @Test
    void spotRefUsesTheExactTypedJsonContract() {
        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();
        SpotRef expected =
                new SpotRef("room-a", 11, "game", RoutingId.from(new byte[] {0, 65, 66}));

        ZLinkEncodedPayload encoded = serializer.serialize(expected);
        assertEquals(
                "{\"spotId\":\"room-a\",\"objectGeneration\":\"11\","
                        + "\"meshName\":\"game\",\"nodeRid\":\"004142\"}",
                new String(encoded.bytes(), StandardCharsets.UTF_8));
        assertEquals(expected, serializer.deserialize(encoded, SpotRef.class));

        assertThrows(
                IllegalArgumentException.class,
                () ->
                        serializer.deserialize(
                                ZLinkEncodedPayload.from(
                                        ("{\"spotId\":\"room-a\",\"objectGeneration\":\"11\","
                                                        + "\"meshName\":\"game\",\"nodeRid\":\"004142\","
                                                        + "\"unknown\":true}")
                                                .getBytes(StandardCharsets.UTF_8)),
                                SpotRef.class));
    }

    private static final AtomicReference<ZLinkJsonMessageSerializer> REENTRANT_SERIALIZER =
            new AtomicReference<>();

    static final class ReentrantTriggerDeserializer extends JsonDeserializer<String> {
        @Override
        public String deserialize(JsonParser parser, DeserializationContext context)
                throws IOException {
            String value = parser.getValueAsString();
            byte[] innerBytes =
                    ("{\"value\":\"INNER-OVERWRITE-" + "X".repeat(120) + "\"}")
                            .getBytes(StandardCharsets.UTF_8);
            ByteBuffer innerDirect = ByteBuffer.allocateDirect(innerBytes.length);
            innerDirect.put(innerBytes).flip();
            ProfileReply inner =
                    REENTRANT_SERIALIZER.get().deserializeBorrowed(innerDirect, ProfileReply.class);
            assertEquals("INNER-OVERWRITE-" + "X".repeat(120), inner.value());
            return value;
        }
    }

    record ReentrantOuterPayload(
            @JsonDeserialize(using = ReentrantTriggerDeserializer.class) String first,
            String second) {}

    @Test
    void reentrantDirectBufferDecodeDoesNotCorruptOuterScratchBuffer() {
        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();
        REENTRANT_SERIALIZER.set(serializer);
        try {
            for (int iteration = 0; iteration < 32; iteration++) {
                String expectedSecond = "outer-intact-" + iteration + "-" + "Z".repeat(64);
                byte[] outerBytes =
                        ("{\"first\":\"trigger-"
                                        + iteration
                                        + "\",\"second\":\""
                                        + expectedSecond
                                        + "\"}")
                                .getBytes(StandardCharsets.UTF_8);
                ByteBuffer outerDirect = ByteBuffer.allocateDirect(outerBytes.length);
                outerDirect.put(outerBytes).flip();

                ReentrantOuterPayload decoded =
                        serializer.deserializeBorrowed(outerDirect, ReentrantOuterPayload.class);
                assertEquals("trigger-" + iteration, decoded.first());
                assertEquals(expectedSecond, decoded.second());
            }
        } finally {
            REENTRANT_SERIALIZER.set(null);
        }
    }

    @Test
    void directBufferDecodeWorksConcurrentlyOnCompletionPoolWithoutThreadLocals() {
        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();
        ForkJoinPool pool =
                new ForkJoinPool(
                        8, owner -> new ForkJoinWorkerThread(null, owner, false) {}, null, false);
        try {
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (int task = 0; task < 256; task++) {
                final int id = task;
                futures.add(
                        CompletableFuture.runAsync(
                                () -> {
                                    String expected = "reply-" + id + "-" + "A".repeat(256);
                                    byte[] raw =
                                            ("{\"value\":\"" + expected + "\"}")
                                                    .getBytes(StandardCharsets.UTF_8);
                                    ByteBuffer direct = ByteBuffer.allocateDirect(raw.length);
                                    direct.put(raw).flip();
                                    ProfileReply reply =
                                            serializer.deserializeBorrowed(
                                                    direct, ProfileReply.class);
                                    assertEquals(expected, reply.value());

                                    byte[] dup =
                                            "{\"value\":\"a\",\"value\":\"b\"}"
                                                    .getBytes(StandardCharsets.UTF_8);
                                    ByteBuffer dupDirect = ByteBuffer.allocateDirect(dup.length);
                                    dupDirect.put(dup).flip();
                                    assertThrows(
                                            IllegalArgumentException.class,
                                            () ->
                                                    serializer.deserializeBorrowed(
                                                            dupDirect, ProfileReply.class));
                                },
                                pool));
            }
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).join();
        } finally {
            pool.shutdown();
        }
    }

    @Test
    void oversizedDirectBufferDecodeExceedingRetainedLimitSucceeds() {
        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();
        String largeValue = "L".repeat(70 * 1024);
        byte[] raw = ("{\"value\":\"" + largeValue + "\"}").getBytes(StandardCharsets.UTF_8);
        ByteBuffer direct = ByteBuffer.allocateDirect(raw.length);
        direct.put(raw).flip();

        ProfileReply decoded = serializer.deserializeBorrowed(direct, ProfileReply.class);
        assertEquals(largeValue, decoded.value());
    }

    record ProfileReply(String value) {}

    record EnumPayload(ProfileReportReason reasonId) {}

    record CourierActorFound(String courierId, @Nullable ActorRefWire actor) {}

    record ActorRefWire(String nodeRid, String actorId, long generation) {}

    record GoldenFixture(
            String format,
            List<String> consumers,
            Map<String, Object> contract,
            List<GoldenCase> valid,
            List<GoldenCase> invalid) {}

    record GoldenCase(String name, String jsonUtf8, String reason) {}

    record GoldenValue(
            long signed64,
            String unsigned64,
            int int32,
            double ratio,
            GoldenState state,
            byte[] bytes,
            @Nullable Object nullable,
            Map<String, Integer> labels) {}

    record RequiredPresenceRecord(
            @JsonProperty("code") String code,
            @Nullable String accessToken,
            int accountId,
            @ZLinkJsonOptional int attempts) {}

    static final class JavaConstructorPayload {
        private final String code;

        @JsonCreator
        JavaConstructorPayload(@JsonProperty("code") String code) {
            this.code = code;
        }
    }

    enum GoldenState {
        Ready,
        Closed
    }

    enum ProfileReportReason {
        nickname,
        profile,
        harassment,
        other
    }
}
