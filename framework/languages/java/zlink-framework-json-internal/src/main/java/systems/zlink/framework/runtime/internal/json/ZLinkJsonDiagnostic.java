package systems.zlink.framework.runtime.internal.json;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.exc.InvalidNullException;

import java.io.Closeable;
import java.io.IOException;

/** A typed JSON failure whose message contains wire names and never payload values. */
public final class ZLinkJsonDiagnostic extends IllegalArgumentException {
    private enum Kind {
        NULL,
        DECIMAL_STRING,
        PROTOBUF_ENCODE,
        PROTOBUF_KEY_ENCODE,
        PROTOBUF_DECODE
    }

    private static final class Violation extends Exception {
        private final Kind kind;
        private final String property;
        private final Class<?> protobufType;
        private final String codec;

        private Violation(Kind kind, String property, Class<?> protobufType, String codec) {
            super(null, null, false, false);
            this.kind = kind;
            this.property = property;
            this.protobufType = protobufType;
            this.codec = codec;
        }

        private String advice() {
            return switch (kind) {
                case NULL ->
                        " does not allow null. Declare it nullable (@Nullable). "
                                + "@ZLinkJsonOptional only allows omission.";
                case DECIMAL_STRING ->
                        " expects a decimal string for a 64-bit integer (framework-json-v1 §5).";
                case PROTOBUF_ENCODE, PROTOBUF_KEY_ENCODE ->
                        ": "
                                + codec
                                + " does not accept Protobuf message '"
                                + protobufType.getName()
                                + "'. If it is inside another value, send it as the message"
                                + " itself. If it is the whole value, send it with the Protobuf"
                                + " codec.";
                case PROTOBUF_DECODE ->
                        ": "
                                + codec
                                + " cannot decode Protobuf message '"
                                + protobufType.getName()
                                + "'. The payload or reply arrived as JSON; its sender must send"
                                + " the message itself with the Protobuf codec.";
            };
        }
    }

    private ZLinkJsonDiagnostic(String message, IOException cause) {
        super(message, cause);
    }

    static JsonMappingException nullProperty(Closeable source, String property) {
        return new JsonMappingException(
                source,
                "Property '" + property + "' does not allow null.",
                new Violation(Kind.NULL, property, null, null));
    }

    static JsonMappingException decimalStringExpected(JsonParser parser) {
        return JsonMappingException.from(
                parser,
                "64-bit integers must be decimal JSON strings",
                new Violation(Kind.DECIMAL_STRING, null, null, null));
    }

    static JsonMappingException protobufEncode(
            Closeable source, Class<?> type, boolean mapKey, String codec) {
        return new JsonMappingException(
                source,
                "Protobuf messages cannot be written as JSON",
                new Violation(
                        mapKey ? Kind.PROTOBUF_KEY_ENCODE : Kind.PROTOBUF_ENCODE,
                        null,
                        type,
                        codec));
    }

    static JsonMappingException protobufDecode(Closeable source, Class<?> type, String codec) {
        return new JsonMappingException(
                source,
                "Protobuf messages cannot be read from JSON",
                new Violation(Kind.PROTOBUF_DECODE, null, type, codec));
    }

    public static ZLinkJsonDiagnostic from(Class<?> messageType, IOException failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof InvalidNullException invalidNull) {
                var name = invalidNull.getPropertyName();
                return new ZLinkJsonDiagnostic(
                        describe(
                                messageType,
                                invalidNull,
                                new Violation(
                                        Kind.NULL,
                                        name == null ? null : name.getSimpleName(),
                                        null,
                                        null)),
                        failure);
            }
            if (cause instanceof JsonMappingException mapping
                    && mapping.getCause() instanceof Violation violation) {
                return new ZLinkJsonDiagnostic(describe(messageType, mapping, violation), failure);
            }
        }
        return null;
    }

    /** The diagnostic when {@code failure} is a refused Protobuf message, otherwise null. */
    public static ZLinkJsonDiagnostic fromProtobufRefusal(
            Class<?> messageType, IOException failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof Violation violation) {
                return violation.protobufType == null ? null : from(messageType, failure);
            }
        }
        return null;
    }

    private static String describe(
            Class<?> messageType, JsonMappingException mapping, Violation violation) {
        var references = mapping.getPath();
        if (violation.kind == Kind.PROTOBUF_KEY_ENCODE && !references.isEmpty()) {
            // The last reference is the message in the key as text, which is a payload value.
            references = references.subList(0, references.size() - 1);
        }
        var path = new StringBuilder();
        String lastField = null;
        for (var reference : references) {
            lastField = reference.getFieldName();
            if (lastField != null) {
                appendField(path, lastField);
            } else if (reference.getIndex() >= 0) {
                path.append('[').append(reference.getIndex()).append(']');
            }
        }
        String property = violation.property;
        if (property != null && !property.equals(lastField)) {
            appendField(path, property);
        }
        return "Message '"
                + messageType.getName()
                + "': Property '"
                + (path.isEmpty() ? "$" : path)
                + "'"
                + violation.advice();
    }

    private static void appendField(StringBuilder path, String field) {
        if (!path.isEmpty()) path.append('.');
        path.append(field);
    }
}
