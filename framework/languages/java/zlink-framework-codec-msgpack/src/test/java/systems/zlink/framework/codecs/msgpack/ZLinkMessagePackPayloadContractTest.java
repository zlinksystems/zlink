package systems.zlink.framework.codecs.msgpack;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;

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

    private static JsonNode fixture() throws IOException {
        Path root = Path.of("").toAbsolutePath();
        while (root != null && !Files.isDirectory(root.resolve("framework/test/fixtures"))) {
            root = root.getParent();
        }
        if (root == null) throw new IOException("could not locate framework/test/fixtures");
        return JSON.readTree(
                root.resolve("framework/test/fixtures/typed-msgpack-payloads.json").toFile());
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
}
