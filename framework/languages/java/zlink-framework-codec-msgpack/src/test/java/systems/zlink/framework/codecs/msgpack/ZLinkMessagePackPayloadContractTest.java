package systems.zlink.framework.codecs.msgpack;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;
import org.msgpack.jackson.dataformat.MessagePackExtensionType;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;

import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.URI;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.MonthDay;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.Period;
import java.time.Year;
import java.time.YearMonth;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Currency;
import java.util.Date;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

final class ZLinkMessagePackPayloadContractTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HexFormat HEX = HexFormat.of();

    @Test
    void usesHandAuthoredCrossLanguageMessagePackVector() throws IOException {
        JsonNode fixture = fixture().path("vectors").path("all-types");
        JsonNode expected = fixture.path("expected");
        byte[] bytes = HEX.parseHex(fixture.path("hex").asText());
        WireValues decoded = ZLinkMessagePackPayloads.decode(bytes, WireValues.class, "payload");

        assertEquals(expected.path("str").asText(), decoded.str());
        assertArrayEquals(HEX.parseHex(expected.path("bin").asText()), decoded.bin());
        assertEquals(Long.parseLong(expected.path("i64min").asText()), decoded.i64min());
        assertEquals(Long.parseLong(expected.path("i64max").asText()), decoded.i64max());
        assertEquals(Long.parseLong(expected.path("safeEdge").asText()), decoded.safeEdge());
        assertEquals(Long.parseLong(expected.path("safeOutside").asText()), decoded.safeOutside());
        assertEquals(
                Long.parseLong(expected.path("negativeSafeEdge").asText()),
                decoded.negativeSafeEdge());
        assertEquals(
                Long.parseLong(expected.path("negativeSafeOutside").asText()),
                decoded.negativeSafeOutside());
        assertEquals(expected.path("fraction").doubleValue(), decoded.fraction());
        assertEquals(State.valueOf(expected.path("enum").asText()), decoded.enumeration());
        assertNull(decoded.nil());
        assertEquals(
                List.of(
                        expected.path("array").get(0).intValue(),
                        expected.path("array").get(1).intValue()),
                decoded.array());
        assertEquals(Map.of("x", expected.path("map").path("x").intValue()), decoded.map());
        assertEquals(LocalDate.parse(expected.path("date").asText()), decoded.date());
        assertEquals(new BigDecimal(expected.path("decimal").asText()), decoded.decimal());
        assertEquals(UUID.fromString(expected.path("uuid").asText()), decoded.uuid());

        assertArrayEquals(bytes, ZLinkMessagePackPayloads.encode(decoded, "payload"));
        assertArrayEquals(
                new byte[] {(byte) 0xa2, 'h', 'i'},
                ZLinkMessagePackPayloads.encode("hi", "payload"));
        assertArrayEquals(
                new byte[] {(byte) 0xc4, 0x03, 0, (byte) 0xff, 0x7f},
                ZLinkMessagePackPayloads.encode(new byte[] {0, (byte) 0xff, 0x7f}, "payload"));
    }

    @Test
    void skipsUnknownAndMissingFieldsAndRejectsTrailingOrJsonBytes() throws IOException {
        JsonNode vectors = fixture().path("vectors");
        OptionalValues optional =
                ZLinkMessagePackPayloads.decode(
                        HEX.parseHex(vectors.path("missing-and-unknown").path("hex").asText()),
                        OptionalValues.class,
                        "payload");
        assertEquals(new OptionalValues("hi", null), optional);

        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkMessagePackPayloads.decode(
                                HEX.parseHex(vectors.path("trailing-value").path("hex").asText()),
                                String.class,
                                "payload"));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkMessagePackPayloads.decode(
                                HEX.parseHex(
                                        vectors.path("dto-place-json-bytes").path("hex").asText()),
                                OptionalValues.class,
                                "payload"));
    }

    @Test
    void integerFieldsAcceptEveryMessagePackIntegerWidthInRange() throws IOException {
        JsonNode vector = fixture().path("vectors").path("integer-widths");
        IntegerWidths decoded =
                ZLinkMessagePackPayloads.decode(
                        HEX.parseHex(vector.path("hex").asText()), IntegerWidths.class, "payload");
        assertEquals(
                List.of(
                        1L,
                        -1L,
                        128L,
                        256L,
                        256L,
                        300L,
                        300L,
                        65_536L,
                        65_536L,
                        70_000L,
                        70_000L,
                        4_294_967_296L,
                        5_000_000_000L,
                        -5_000_000_000L,
                        Long.MAX_VALUE),
                decoded.values());
    }

    @Test
    void encodesTheShortestPositiveAndNegativeIntegerFormats() throws IOException {
        JsonNode vector = fixture().path("vectors").path("integer-encode-shortest");
        List<Long> value = List.of(300L, 70_000L, 5_000_000_000L, -5_000_000_000L);
        assertArrayEquals(
                HEX.parseHex(vector.path("hex").asText()),
                ZLinkMessagePackPayloads.encode(value, "payload"));
    }

    @Test
    void decodesPositiveValueWrittenWithSignedInt64() throws IOException {
        JsonNode vector = fixture().path("vectors").path("positive-signed-int64");
        long decoded =
                ZLinkMessagePackPayloads.decode(
                        HEX.parseHex(vector.path("hex").asText()), Long.class, "payload");
        assertEquals(Long.parseLong(vector.path("expected").asText()), decoded);
    }

    @Test
    void rejectsFractionalAndStringNumbersForIntegerFields() {
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkMessagePackPayloads.decode(
                                new byte[] {(byte) 0xcb, 0x3f, (byte) 0xf8, 0, 0, 0, 0, 0, 0},
                                Long.class,
                                "payload"));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkMessagePackPayloads.decode(
                                new byte[] {(byte) 0xa1, '1'}, Long.class, "payload"));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkMessagePackPayloads.decode(
                                new byte[] {(byte) 0xd2, 0, 1, 0, 0}, Short.class, "payload"));
    }

    @Test
    void acceptsSignedBoundariesAndPreservesBinaryAndExtensionValues() throws IOException {
        assertEquals(
                (byte) -128,
                ZLinkMessagePackPayloads.decode(HEX.parseHex("d080"), byte.class, "payload"));
        assertEquals(
                (short) 32767,
                ZLinkMessagePackPayloads.decode(HEX.parseHex("cd7fff"), short.class, "payload"));
        JsonNode vectors = fixture().path("vectors");
        for (String key : List.of("binary")) {
            assertArrayEquals(
                    new byte[] {(byte) 0xff},
                    ZLinkMessagePackPayloads.decode(vector(vectors, key), byte[].class, "payload"));
        }
        assertDecodeFails(byte[].class, vector(vectors, "extension"));
    }

    @Test
    void conformsToSection12_1() {
        byte[] bin = HEX.parseHex("c403010203");
        byte[] ext = HEX.parseHex("d401ff");
        byte[] bytes = {1, 2, 3};
        assertArrayEquals(bytes, ZLinkMessagePackPayloads.decode(bin, byte[].class, "payload"));
        assertDecodeFails(byte[].class, ext);
        assertArrayEquals(
                bytes, (byte[]) ZLinkMessagePackPayloads.decode(bin, Object.class, "payload"));
        MessagePackExtensionType extension =
                (MessagePackExtensionType)
                        ZLinkMessagePackPayloads.decode(ext, Object.class, "payload");
        assertEquals(1, extension.getType());
        assertArrayEquals(new byte[] {(byte) 0xff}, extension.getData());
        assertEquals(
                Map.of("a", 1),
                ZLinkMessagePackPayloads.decode(HEX.parseHex("81a16101"), Map.class, "payload"));
        assertEquals(
                URI.create("abc"),
                ZLinkMessagePackPayloads.decode(HEX.parseHex("a3616263"), URI.class, "payload"));
        String uriType = "a474797065a3757269";
        assertEquals(
                new UriDto(URI.create("abc")),
                ZLinkMessagePackPayloads.decode(
                        HEX.parseHex("82a175a3616263" + uriType), TypedDto.class, "payload"));
        assertAll(
                () -> assertDecodeFails(StringBuilder.class, bin),
                () -> assertDecodeFails(Locale.class, bin),
                () -> assertDecodeFails(UUID.class, bin),
                () -> assertDecodeFails(Currency.class, bin),
                () -> assertDecodeFails(URI.class, bin),
                () -> assertDecodeFails(URI.class, ext),
                () -> assertDecodeFails(Locale.class, ext),
                () -> assertDecodeFails(StringBuilder.class, ext),
                () -> assertDecodeFails(Map.class, HEX.parseHex("81c4016101")),
                () -> assertDecodeFails(Map.class, HEX.parseHex("81d4016101")),
                () -> assertDecodeFails(TypedDto.class, HEX.parseHex("82a175c403010203" + uriType)),
                () -> assertDecodeFails(TypedDto.class, HEX.parseHex("82a175d401ff" + uriType)));
    }

    record UriDto(URI u) implements TypedDto {}

    @Test
    void verifiesSection12_1Compatibility() {
        assertEquals(
                new IntegerKeys(Map.of(1, "a")),
                ZLinkMessagePackPayloads.decode(
                        HEX.parseHex("81a1768101a161"), IntegerKeys.class, "payload"));
    }

    record IntegerKeys(Map<Integer, String> v) {}

    @Test
    void verifiesSection12_1TemporalValues() {
        for (Class<?> type : List.of(LocalDate.class, Instant.class, Duration.class)) {
            assertDecodeFails(type, HEX.parseHex("c403010203"));
            assertDecodeFails(type, HEX.parseHex("d401ff"));
        }
    }

    @Test
    void validatesScalarPayloadTypes() {
        byte[] bin = HEX.parseHex("c403010203");
        byte[] ext = HEX.parseHex("d401ff");
        assertEquals(
                ZoneId.of("UTC"),
                ZLinkMessagePackPayloads.decode(HEX.parseHex("a3555443"), ZoneId.class, "payload"));
        assertEquals(
                ZoneOffset.of("+01:00"),
                ZLinkMessagePackPayloads.decode(
                        HEX.parseHex("a62b30313a3030"), ZoneOffset.class, "payload"));
        assertEquals(
                Period.parse("P1D"),
                ZLinkMessagePackPayloads.decode(HEX.parseHex("a3503144"), Period.class, "payload"));
        assertEquals(
                "text",
                ZLinkMessagePackPayloads.decode(
                                HEX.parseHex("a474657874"), CharSequence.class, "payload")
                        .toString());
        assertArrayEquals(
                "text".toCharArray(),
                ZLinkMessagePackPayloads.decode(
                        HEX.parseHex("a474657874"), char[].class, "payload"));
        assertAll(
                () -> assertDecodeFails(ZoneId.class, bin),
                () -> assertDecodeFails(ZoneId.class, ext),
                () -> assertDecodeFails(ZoneOffset.class, bin),
                () -> assertDecodeFails(ZoneOffset.class, ext),
                () -> assertDecodeFails(Period.class, bin),
                () -> assertDecodeFails(Period.class, ext),
                () -> assertDecodeFails(CharSequence.class, bin),
                () -> assertDecodeFails(CharSequence.class, ext),
                () -> assertDecodeFails(char[].class, bin),
                () -> assertDecodeFails(char[].class, ext),
                () ->
                        assertDecodeFails(
                                TemporalValues.class,
                                HEX.parseHex("82a57a6f6e657391c403010203a7706572696f647390")),
                () ->
                        assertDecodeFails(
                                TemporalValues.class,
                                HEX.parseHex("82a57a6f6e657390a7706572696f647391c403010203")),
                () ->
                        assertDecodeFails(
                                TemporalValues.class,
                                HEX.parseHex("82a57a6f6e657391d401ffa7706572696f647390")),
                () ->
                        assertDecodeFails(
                                TemporalValues.class,
                                HEX.parseHex("82a57a6f6e657390a7706572696f647391d401ff")));
        assertEquals(
                new TemporalValues(List.of(ZoneId.of("UTC")), List.of(Period.parse("P1D"))),
                ZLinkMessagePackPayloads.decode(
                        HEX.parseHex("82a57a6f6e657391a3555443a7706572696f647391a3503144"),
                        TemporalValues.class,
                        "payload"));
        assertEquals(
                ByteBuffer.wrap(new byte[] {1, 2, 3}),
                ZLinkMessagePackPayloads.decode(bin, ByteBuffer.class, "payload"));
        assertDecodeFails(ByteBuffer.class, ext);
    }

    @Test
    void validatesUnknownFieldValues() {
        assertEquals(
                new Known(1),
                ZLinkMessagePackPayloads.decode(
                        HEX.parseHex("82a16101a17a81a17801"), Known.class, "payload"));
        assertEquals(
                new Known(1),
                ZLinkMessagePackPayloads.decode(
                        HEX.parseHex("82a17a810101a16101"), Known.class, "payload"));
        for (String value : List.of("c4016101", "d401ff01")) {
            assertDecodeFails(Known.class, HEX.parseHex("82a17a81" + value + "a16101"));
            assertDecodeFails(Known.class, HEX.parseHex("82a16101a17a81" + value));
        }
    }

    @Test
    void validatesEmbeddedValueTypes() {
        byte[] bin = HEX.parseHex("c403010203");
        byte[] ext = HEX.parseHex("d401ff");
        byte[] uuidBin = HEX.parseHex("c41000000000000000000000000000000000");
        List<Class<?>> types =
                List.of(
                        boolean.class,
                        Boolean.class,
                        byte.class,
                        Byte.class,
                        short.class,
                        Short.class,
                        int.class,
                        Integer.class,
                        long.class,
                        Long.class,
                        float.class,
                        Float.class,
                        double.class,
                        Double.class,
                        char.class,
                        Character.class,
                        AtomicBoolean.class,
                        AtomicInteger.class,
                        AtomicLong.class,
                        BigInteger.class,
                        BigDecimal.class,
                        Clock.class,
                        String.class,
                        StringBuilder.class,
                        UUID.class,
                        State.class,
                        URI.class,
                        URL.class,
                        Locale.class,
                        Currency.class,
                        Pattern.class,
                        File.class,
                        Class.class,
                        Date.class,
                        Calendar.class,
                        Duration.class,
                        Instant.class,
                        LocalDate.class,
                        LocalDateTime.class,
                        LocalTime.class,
                        MonthDay.class,
                        OffsetDateTime.class,
                        OffsetTime.class,
                        Period.class,
                        Year.class,
                        YearMonth.class,
                        ZonedDateTime.class,
                        ZoneId.class,
                        ZoneOffset.class,
                        String[].class,
                        int[].class,
                        Known.class);
        List<String> accepted = new ArrayList<>();
        for (Class<?> type : types) {
            if (accepts(type, bin)) accepted.add(type.getTypeName() + " bin");
            if (accepts(type, ext)) accepted.add(type.getTypeName() + " ext");
        }
        if (accepts(byte[].class, ext)) accepted.add("byte[] ext");
        if (accepts(ByteBuffer.class, ext)) accepted.add("ByteBuffer ext");
        if (accepts(UUID.class, uuidBin)) accepted.add("UUID 16-byte bin");
        if (accepts(ByteArrayField.class, HEX.parseHex("81a56279746573d401ff"))) {
            accepted.add("byte[] field ext");
        }
        if (accepts(ByteArrayList.class, extList())) accepted.add("List<byte[]> element ext");
        if (accepts(ByteBufferField.class, HEX.parseHex("81a6627566666572d401ff"))) {
            accepted.add("ByteBuffer field ext");
        }
        if (accepts(ByteBufferList.class, extList())) accepted.add("List<ByteBuffer> element ext");
        assertTrue(accepted.isEmpty(), () -> "accepted embedded values: " + accepted);

        assertDecodeFails(TextList.class, textList(bin));
        assertDecodeFails(TextList.class, extList());
        assertDecodeFails(IntegerMap.class, HEX.parseHex("81a676616c75657381a178c403010203"));
        assertDecodeFails(IntegerMap.class, HEX.parseHex("81a676616c75657381a178d401ff"));
        assertDecodeFails(ByteArrayField.class, HEX.parseHex("81a56279746573d401ff"));
        assertDecodeFails(ByteArrayField.class, HEX.parseHex("81a56279746573a161"));
        assertDecodeFails(ByteArrayList.class, extList());
        assertDecodeFails(ByteArrayList.class, byteArrayList(HEX.parseHex("a161")));
        assertDecodeFails(ByteBufferField.class, HEX.parseHex("81a6627566666572d401ff"));
        assertDecodeFails(ByteBufferField.class, HEX.parseHex("81a6627566666572a161"));
        assertDecodeFails(ByteBufferList.class, extList());
        assertDecodeFails(ByteBufferList.class, byteBufferList(HEX.parseHex("a161")));
    }

    @Test
    void preservesByteSequenceTypes() {
        byte[] bytes = {1, 2, 3};
        byte[] bin = HEX.parseHex("c403010203");
        assertArrayEquals(bytes, ZLinkMessagePackPayloads.decode(bin, byte[].class, "payload"));
        assertEquals(
                ByteBuffer.wrap(bytes),
                ZLinkMessagePackPayloads.decode(bin, ByteBuffer.class, "payload"));
        assertDecodeFails(byte[].class, HEX.parseHex("d401ff"));
        assertDecodeFails(ByteBuffer.class, HEX.parseHex("d401ff"));
        assertArrayEquals(
                bytes,
                ZLinkMessagePackPayloads.decode(
                                HEX.parseHex("81a56279746573c403010203"),
                                ByteArrayField.class,
                                "payload")
                        .bytes());
        assertEquals(
                new ByteBufferField(ByteBuffer.wrap(bytes)),
                ZLinkMessagePackPayloads.decode(
                        HEX.parseHex("81a6627566666572c403010203"),
                        ByteBufferField.class,
                        "payload"));
        assertArrayEquals(
                bytes,
                ZLinkMessagePackPayloads.decode(byteArrayList(bin), ByteArrayList.class, "payload")
                        .values()
                        .get(0));
        assertEquals(
                new ByteBufferList(List.of(ByteBuffer.wrap(bytes))),
                ZLinkMessagePackPayloads.decode(
                        byteBufferList(bin), ByteBufferList.class, "payload"));
        assertDecodeFails(byte[].class, HEX.parseHex("a161"));
        assertDecodeFails(ByteBuffer.class, HEX.parseHex("a161"));
    }

    private static boolean accepts(Class<?> type, byte[] bytes) {
        try {
            ZLinkMessagePackPayloads.decode(bytes, type, "payload");
            return true;
        } catch (IllegalArgumentException ignored) {
            return false;
        }
    }

    private static byte[] extList() {
        return HEX.parseHex("81a676616c75657391d401ff");
    }

    private static byte[] textList(byte[] value) {
        return HEX.parseHex("81a676616c75657391" + HEX.formatHex(value));
    }

    private static byte[] byteArrayList(byte[] value) {
        return textList(value);
    }

    private static byte[] byteBufferList(byte[] value) {
        return textList(value);
    }

    record TemporalValues(List<ZoneId> zones, List<Period> periods) {}

    record Known(int a) {}

    record TextList(List<String> values) {}

    record IntegerMap(Map<String, Integer> values) {}

    record ByteArrayField(byte[] bytes) {}

    record ByteBufferField(ByteBuffer buffer) {}

    record ByteArrayList(List<byte[]> values) {}

    record ByteBufferList(List<ByteBuffer> values) {}

    @Test
    void checksByteRangeWhenTypeDiscriminatorFollowsValue() {
        // {"b": <value>, "type": "dto"}
        String type = "a474797065a364746f";
        assertEquals(
                new ByteDto((byte) 127),
                ZLinkMessagePackPayloads.decode(
                        HEX.parseHex("82a1627f" + type), TypedDto.class, "payload"));
        assertDecodeFails(TypedDto.class, HEX.parseHex("82a162ccc8" + type));
    }

    @Test
    void preservesPrimitiveAndBoxedByteNullAndScalarRules() {
        byte[] nil = HEX.parseHex("c0");
        assertNull(ZLinkMessagePackPayloads.decode(nil, Byte.class, "payload"));
        assertDecodeFails(byte.class, nil);
        for (Class<?> type : List.of(byte.class, Byte.class)) {
            assertDecodeFails(type, HEX.parseHex("a131"));
            assertDecodeFails(type, HEX.parseHex("c3"));
            assertDecodeFails(type, HEX.parseHex("ca3f800000"));
        }
    }

    @JsonTypeInfo(use = JsonTypeInfo.Id.NAME, include = JsonTypeInfo.As.PROPERTY, property = "type")
    @JsonSubTypes({
        @JsonSubTypes.Type(value = ByteDto.class, name = "dto"),
        @JsonSubTypes.Type(value = UriDto.class, name = "uri")
    })
    interface TypedDto {}

    record ByteDto(byte b) implements TypedDto {}

    @Test
    void checksIntegerRangesForSettersBeforeCreatorArguments() throws IOException {
        JsonNode failures = fixture().path("vectors").path("typed-failures");
        String id = "a2696401";
        // Known setters buffer decoded values. Subtype-only setters replay buffered tokens.
        for (Class<? extends CreatorValues> type :
                List.of(SetterValues.class, CreatorValues.class)) {
            SetterValues decoded =
                    (SetterValues)
                            ZLinkMessagePackPayloads.decode(
                                    HEX.parseHex("84a1627fa17302a16903" + id), type, "payload");
            assertEquals(1, decoded.id);
            assertEquals(127, decoded.b);
            assertEquals(2, decoded.s);
            assertEquals(3, decoded.i);
            byte[] b = HEX.parseHex("82a162" + failures.path("unsigned-8-over-byte").asText() + id);
            byte[] s = HEX.parseHex("82a173" + failures.path("unsigned-64-over-int").asText() + id);
            byte[] i = HEX.parseHex("82a169" + failures.path("unsigned-64-max").asText() + id);
            assertAll(
                    type.getSimpleName(),
                    () -> assertDecodeFails(type, b),
                    () -> assertDecodeFails(type, s),
                    () -> assertDecodeFails(type, i));
        }
    }

    static class CreatorValues {
        final int id;

        CreatorValues(int id) {
            this.id = id;
        }

        @JsonCreator
        public static CreatorValues create(@JsonProperty("id") int id) {
            return new SetterValues(id);
        }
    }

    static final class SetterValues extends CreatorValues {
        private byte b;
        private short s;
        private int i;

        @JsonCreator
        public SetterValues(@JsonProperty("id") int id) {
            super(id);
        }

        public void setB(byte value) {
            b = value;
        }

        public void setS(short value) {
            s = value;
        }

        public void setI(int value) {
            i = value;
        }
    }

    @Test
    void rejectsOutOfRangeIntegerValuesForPrimitiveBoxedAndListTargets() throws IOException {
        JsonNode vectors = fixture().path("vectors").path("typed-failures");

        for (String key : new String[] {"unsigned-64-max", "unsigned-64-over-int"}) {
            byte[] value = vector(vectors, key);
            assertDecodeFails(short.class, value);
            assertDecodeFails(Short.class, value);
            assertDecodeFails(byte.class, value);
            assertDecodeFails(int[].class, HEX.parseHex("91" + vectors.path(key).asText()));
        }
        assertDecodeFails(byte.class, vector(vectors, "unsigned-8-over-byte"));
        assertDecodeFails(AtomicLong.class, vector(vectors, "unsigned-64-max"));
        assertDecodeFails(long[].class, vector(vectors, "unsigned-64-max-in-list"));
        assertDecodeFails(Long.class, vector(vectors, "unsigned-64-max"));
        assertDecodeFails(long.class, vector(vectors, "unsigned-64-high-bit"));
        assertDecodeFails(Integer.class, vector(vectors, "unsigned-32-over-int"));
        assertDecodeFails(int.class, vector(vectors, "signed-64-max-over-int"));
        assertDecodeFails(LongList.class, vector(vectors, "unsigned-64-max-in-list-field"));
        assertDecodeFails(LongValue.class, wrapValue(vector(vectors, "unsigned-64-max")));
        assertDecodeFails(IntegerValue.class, wrapValue(vector(vectors, "unsigned-32-over-int")));
    }

    @Test
    void rejectsMismatchedScalarAndBinaryTypesAtRootAndInFields() throws IOException {
        JsonNode vectors = fixture().path("vectors").path("typed-failures");

        for (String key :
                List.of(
                        "integer-for-string",
                        "float-for-string",
                        "boolean-for-string",
                        "bin-for-string")) {
            assertDecodeFails(String.class, vector(vectors, key));
        }
        assertDecodeFails(byte[].class, vector(vectors, "str-for-bytes"));
        for (String key :
                List.of(
                        "nested-integer-for-string",
                        "nested-float-for-string",
                        "nested-boolean-for-string",
                        "nested-bin-for-string")) {
            assertDecodeFails(StringValue.class, vector(vectors, key));
        }
        assertDecodeFails(BytesValue.class, vector(vectors, "nested-str-for-bytes"));
    }

    @Test
    void missingPrimitiveRecordFieldsUseLanguageDefaultsButExplicitNilFails() throws IOException {
        JsonNode vectors = fixture().path("vectors").path("missing-primitives");
        PrimitiveValues decoded =
                ZLinkMessagePackPayloads.decode(
                        vector(vectors, "hex"), PrimitiveValues.class, "payload");

        assertEquals(0, decoded.intValue());
        assertEquals(false, decoded.boolValue());
        assertDecodeFails(PrimitiveValues.class, vector(vectors, "explicit-nil"));
    }

    @Test
    void refusesFrameworkMessageValuesAndUsesRoutingIdHexString() throws IOException {
        JsonNode vectors = fixture().path("vectors");
        try (Message message = Message.from(new byte[] {1, 2, 3})) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> ZLinkMessagePackPayloads.encode(message, "payload"));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> ZLinkMessagePackPayloads.encode(new MessageValue(message), "payload"));
        }
        assertDecodeFails(Message.class, vector(vectors.path("message-object"), "hex"));
        assertDecodeFails(MessageValue.class, vector(vectors.path("nested-message-object"), "hex"));

        RoutingValue routing = new RoutingValue(RoutingId.from(new byte[] {0, 0x41, 0x42}));
        byte[] expected = vector(vectors.path("routing-id"), "hex");
        assertArrayEquals(expected, ZLinkMessagePackPayloads.encode(routing, "payload"));
        assertEquals(
                routing, ZLinkMessagePackPayloads.decode(expected, RoutingValue.class, "payload"));
    }

    private static byte[] vector(JsonNode object, String key) {
        return HEX.parseHex(object.path(key).asText());
    }

    private static byte[] wrapValue(byte[] value) {
        byte[] key = "value".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        byte[] result = new byte[2 + key.length + value.length];
        result[0] = (byte) 0x81;
        result[1] = (byte) (0xa0 | key.length);
        System.arraycopy(key, 0, result, 2, key.length);
        System.arraycopy(value, 0, result, 2 + key.length, value.length);
        return result;
    }

    private static <T> void assertDecodeFails(Class<T> type, byte[] bytes) {
        assertThrows(
                IllegalArgumentException.class,
                () -> ZLinkMessagePackPayloads.decode(bytes, type, "payload"));
    }

    @Test
    void sharedMessagePackBoundaries() throws IOException {
        JsonNode vectors = fixture("typed-msgpack-boundaries.json");
        JsonNode integers = vectors.path("integers");
        byte[] bytes = HEX.parseHex(integers.path("hex").asText());
        long[] values = ZLinkMessagePackPayloads.decode(bytes, long[].class, "payload");
        assertArrayEquals(JSON.treeToValue(integers.path("expected"), long[].class), values);
        assertArrayEquals(bytes, ZLinkMessagePackPayloads.encode(values, "payload"));

        JsonNode flags = vectors.path("flags");
        byte[] mapBytes = HEX.parseHex(flags.path("hex").asText());
        var map = ZLinkMessagePackPayloads.decode(mapBytes, Map.class, "payload");
        assertEquals(JSON.treeToValue(flags.path("expected"), Map.class), map);
        assertArrayEquals(mapBytes, ZLinkMessagePackPayloads.encode(map, "payload"));
    }

    private static JsonNode fixture() throws IOException {
        return fixture("typed-msgpack-payloads.json");
    }

    private static JsonNode fixture(String file) throws IOException {
        Path root = Path.of("").toAbsolutePath();
        while (root != null && !Files.isDirectory(root.resolve("framework/test/fixtures"))) {
            root = root.getParent();
        }
        if (root == null) throw new IOException("could not locate framework/test/fixtures");
        return JSON.readTree(root.resolve("framework/test/fixtures").resolve(file).toFile());
    }

    enum State {
        READY
    }

    @JsonPropertyOrder({
        "str",
        "bin",
        "i64min",
        "i64max",
        "safeEdge",
        "safeOutside",
        "negativeSafeEdge",
        "negativeSafeOutside",
        "fraction",
        "enum",
        "nil",
        "array",
        "map",
        "date",
        "decimal",
        "uuid"
    })
    record WireValues(
            String str,
            byte[] bin,
            long i64min,
            long i64max,
            long safeEdge,
            long safeOutside,
            long negativeSafeEdge,
            long negativeSafeOutside,
            double fraction,
            @JsonProperty("enum") State enumeration,
            String nil,
            List<Integer> array,
            Map<String, Integer> map,
            LocalDate date,
            BigDecimal decimal,
            UUID uuid) {}

    record OptionalValues(String str, String missing) {}

    record IntegerWidths(List<Long> values) {}

    record LongList(List<Long> values) {}

    record LongValue(long value) {}

    record IntegerValue(int value) {}

    record StringValue(String value) {}

    record BytesValue(byte[] value) {}

    record PrimitiveValues(int intValue, boolean boolValue) {}

    record RoutingValue(RoutingId routingId) {}

    record MessageValue(Message message) {}
}
