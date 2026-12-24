/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.google.protobuf.Empty;
import com.google.protobuf.ListValue;
import com.google.protobuf.MessageLite;
import com.google.protobuf.StringValue;
import com.google.protobuf.Value;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** The server JSON profile refuses a Protobuf message anywhere in a value. */
final class ZLinkProtobufInJsonTest {
    private static final List<MessageLite> MESSAGES =
            List.of(
                    StringValue.of("payload-secret"),
                    ListValue.newBuilder()
                            .addValues(Value.newBuilder().setStringValue("payload-secret"))
                            .build(),
                    Empty.getDefaultInstance());

    private final ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("shapes")
    void encodeRefusesAMessageAnywhereInTheValue(
            String messageName, String path, Object value, MessageLite message) {
        var failure =
                assertThrows(IllegalArgumentException.class, () -> serializer.serialize(value));

        assertEquals(
                "Message '"
                        + value.getClass().getName()
                        + "': Property '"
                        + path
                        + "': framework-json-v1 does not accept Protobuf message '"
                        + message.getClass().getName()
                        + "'. If it is inside another value, send it as the message itself. If it"
                        + " is the whole value, send it with the Protobuf codec.",
                failure.getMessage());
    }

    static List<Arguments> shapes() {
        var cases = new ArrayList<Arguments>();
        for (MessageLite message : MESSAGES) {
            add(cases, message, "$", message);
            add(cases, message, "body", new LiteField(message));
            add(cases, message, "body", new ObjectField(message));
            add(cases, message, "body", new TypedField(message));
            add(cases, message, "[0]", List.of(message));
            add(cases, message, "items[0]", new ListField(List.of(message)));
            add(cases, message, "key", Map.of("key", message));
            add(cases, message, "items.key", new MapField(Map.of("key", message)));
            add(cases, message, "[0]", new MessageLite[] {message});
            add(cases, message, "inner.items[0]", new Outer(new ListField(List.of(message))));
            add(cases, message, "$", Map.of(message, "value"));
        }
        add(cases, MESSAGES.get(0), "body", new StringField(StringValue.of("payload-secret")));
        return cases;
    }

    private static void add(List<Arguments> cases, MessageLite message, String path, Object value) {
        cases.add(Arguments.of(message.getClass().getSimpleName(), path, value, message));
    }

    @Test
    void encodeFailsForAMessageInAnOptional() {
        // The profile has no Optional support, so the mapper stops before it reaches the message.
        var value = new OptionalField(Optional.of(StringValue.of("payload-secret")));

        assertThrows(IllegalArgumentException.class, () -> serializer.serialize(value));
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
        var failure =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                decode(
                                        "{\"body\":{\"value\":\"payload-secret\"}}",
                                        StringField.class));

        assertEquals(
                refusedDecode(StringField.class, "body", StringValue.class), failure.getMessage());
        assertFalse(failure.getMessage().contains("payload-secret"));
    }

    @Test
    void valuesWithoutAMessageKeepTheirJson() {
        assertEquals("{\"body\":null}", encode(new StringField(null)));
        assertEquals("{\"items\":[]}", encode(new ListField(List.of())));
        assertEquals("{\"items\":{}}", encode(new MapField(Map.of())));
        assertEquals("{\"body\":\"text\"}", encode(new ObjectField("text")));
        assertEquals(new StringField(null), decode("{\"body\":null}", StringField.class));
    }

    private static String refusedDecode(Class<?> type, String path, Class<?> message) {
        return "Message '"
                + type.getName()
                + "': Property '"
                + path
                + "': framework-json-v1 cannot decode Protobuf message '"
                + message.getName()
                + "'. The payload or reply arrived as JSON; its sender must send the message"
                + " itself with the Protobuf codec.";
    }

    private String encode(Object value) {
        return new String(serializer.serialize(value).bytes(), StandardCharsets.UTF_8);
    }

    private <T> T decode(String json, Class<T> type) {
        return serializer.decodeJson(StandardCharsets.UTF_8.encode(json), type);
    }

    public record StringField(@Nullable StringValue body) {}

    public record LiteField(MessageLite body) {}

    public record ObjectField(Object body) {}

    public record OptionalField(Optional<MessageLite> body) {}

    public record TypedField(@JsonTypeInfo(use = JsonTypeInfo.Id.CLASS) Object body) {}

    public record ListField(List<MessageLite> items) {}

    public record MapField(Map<String, MessageLite> items) {}

    public record Outer(ListField inner) {}
}
