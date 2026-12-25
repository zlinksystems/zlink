package systems.zlink.framework.codecs.msgpack;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.protobuf.Empty;
import com.google.protobuf.ListValue;
import com.google.protobuf.MessageLite;
import com.google.protobuf.StringValue;
import com.google.protobuf.Value;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.stream.connector.ZLinkStreamCodec;
import systems.zlink.stream.connector.ZLinkStreamEncodedPayload;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/** The MessagePack codec refuses a Protobuf message anywhere in a value. */
final class ZLinkMessagePackProtobufRefusalTest {
    private static final ZLinkMessagePackCodec CODEC = ZLinkMessagePackCodec.defaultCodec();

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("refusedValues")
    void encodeRefusesAMessageAnywhereInTheValue(
            String messageName, String path, Object value, MessageLite message) {
        var failure =
                assertThrows(IllegalArgumentException.class, () -> CODEC.encode("packet", value));

        assertEquals(refusedEncode(value, path, message), failure.getMessage());
    }

    static List<Arguments> refusedValues() {
        var cases = new ArrayList<Arguments>();
        for (MessageLite message :
                List.of(
                        StringValue.of("payload-secret"),
                        ListValue.newBuilder()
                                .addValues(Value.newBuilder().setStringValue("payload-secret"))
                                .build(),
                        Empty.getDefaultInstance())) {
            add(cases, message, "$", message);
            add(cases, message, "body", new ObjectField(message));
            add(cases, message, "[0]", List.of(message));
            add(cases, message, "body[0]", new ObjectField(List.of(message)));
            add(cases, message, "key", Map.of("key", message));
            add(cases, message, "$", Map.of(message, "value"));
            add(cases, message, "body", new ObjectField(Map.of(message, "value")));
        }
        return cases;
    }

    private static void add(List<Arguments> cases, MessageLite message, String path, Object value) {
        cases.add(Arguments.of(message.getClass().getSimpleName(), path, value, message));
    }

    @Test
    void serverSerializerRefusesAMessageInBothDirections() {
        var serializer = ZLinkMessagePackMessageSerializer.INSTANCE;
        var value = new ObjectField(StringValue.of("payload-secret"));

        assertEquals(
                refusedEncode(value, "body", StringValue.getDefaultInstance()),
                assertThrows(IllegalArgumentException.class, () -> serializer.serialize(value))
                        .getMessage());
        assertEquals(
                refusedDecode(StringField.class, "body"),
                assertThrows(
                                IllegalArgumentException.class,
                                () ->
                                        serializer.deserialize(
                                                ZLinkEncodedPayload.from(bytes("{\"body\":{}}")),
                                                StringField.class))
                        .getMessage());
    }

    @ParameterizedTest
    @ValueSource(classes = {StringValue.class, ListValue.class, Empty.class, MessageLite.class})
    void decodeRefusesAMessageType(Class<?> type) {
        for (String json : List.of("{}", "null")) {
            var failure = assertThrows(IllegalArgumentException.class, () -> decode(json, type));

            assertEquals(refusedDecode(type, "$", type), failure.getMessage());
        }
    }

    @Test
    void decodeRefusesAMessageInsideTheValue() {
        assertRefusedDecode("{\"body\":{\"value\":\"payload-secret\"}}", StringField.class, "body");
        assertRefusedDecode("{\"items\":[{}]}", ListField.class, "items[0]");
        assertRefusedDecode("{\"items\":{\"key\":{}}}", MapField.class, "items.key");
    }

    @Test
    void decodeFailsForAMessageAsAMapKey() {
        assertThrows(
                IllegalArgumentException.class,
                () -> decode("{\"items\":{\"payload-secret\":\"value\"}}", KeyField.class));
    }

    @Test
    void valuesWithoutAMessageKeepTheirBytes() {
        assertEquals("{\"body\":null}", encode(new StringField(null)));
        assertEquals("{\"items\":[]}", encode(new ListField(List.of())));
        assertEquals("{\"items\":{}}", encode(new MapField(Map.of())));
        assertEquals("{\"body\":{\"key\":[1,\"text\"]}}", encode(nested()));
        assertEquals("null", encode(null));
        assertEquals(new StringField(null), decode("{\"body\":null}", StringField.class));
        assertEquals(
                new ListField(Collections.singletonList(null)),
                decode("{\"items\":[null]}", ListField.class));
        assertEquals(nested(), decode("{\"body\":{\"key\":[1,\"text\"]}}", ObjectField.class));
    }

    @Test
    void otherFailuresKeepTheirMessage() {
        var encode = assertThrows(IllegalArgumentException.class, () -> encode(new Object()));
        assertEquals(
                "failed to encode MessagePack stream payload: java.lang.Object",
                encode.getMessage());

        var decode =
                assertThrows(IllegalArgumentException.class, () -> decode("[", ObjectField.class));
        assertEquals(
                "failed to decode MessagePack stream payload as " + ObjectField.class.getName(),
                decode.getMessage());
    }

    private static ObjectField nested() {
        return new ObjectField(Map.of("key", List.of(1, "text")));
    }

    private static void assertRefusedDecode(String json, Class<?> type, String path) {
        var failure = assertThrows(IllegalArgumentException.class, () -> decode(json, type));

        assertEquals(refusedDecode(type, path), failure.getMessage());
        assertFalse(failure.getMessage().contains("payload-secret"));
    }

    private static String refusedEncode(Object value, String path, MessageLite message) {
        return "Message '"
                + value.getClass().getName()
                + "': Property '"
                + path
                + "': MessagePack codec does not accept Protobuf message '"
                + message.getClass().getName()
                + "'. If it is inside another value, send it as the message itself. If it"
                + " is the whole value, send it with the Protobuf codec.";
    }

    private static String refusedDecode(Class<?> type, String path) {
        return refusedDecode(type, path, StringValue.class);
    }

    private static String refusedDecode(Class<?> type, String path, Class<?> message) {
        return "Message '"
                + type.getName()
                + "': Property '"
                + path
                + "': MessagePack codec cannot decode Protobuf message '"
                + message.getName()
                + "'. The payload or reply arrived as JSON; its sender must send the message"
                + " itself with the Protobuf codec.";
    }

    private static String encode(Object value) {
        try (var payload = CODEC.encode("packet", value).payload()) {
            return new String(payload.toByteArray(), StandardCharsets.UTF_8);
        }
    }

    private static <T> T decode(String json, Class<T> type) {
        try (var payload = Message.from(json)) {
            return CODEC.decode(
                    new ZLinkStreamEncodedPayload(
                            "packet", payload, Map.of(), ZLinkStreamCodec.MESSAGE_PACK),
                    type);
        }
    }

    private static byte[] bytes(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    public record ObjectField(Object body) {}

    public record StringField(StringValue body) {}

    public record ListField(List<StringValue> items) {}

    public record MapField(Map<String, StringValue> items) {}

    public record KeyField(Map<StringValue, String> items) {}
}
