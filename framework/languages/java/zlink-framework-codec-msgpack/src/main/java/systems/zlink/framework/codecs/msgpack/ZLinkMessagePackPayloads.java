package systems.zlink.framework.codecs.msgpack;

import com.fasterxml.jackson.core.Base64Variant;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.util.JsonParserDelegate;
import com.fasterxml.jackson.databind.BeanDescription;
import com.fasterxml.jackson.databind.DeserializationConfig;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.Module;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.deser.BeanDeserializerModifier;
import com.fasterxml.jackson.databind.deser.std.DelegatingDeserializer;
import com.fasterxml.jackson.databind.deser.std.StdDeserializer;
import com.fasterxml.jackson.databind.deser.std.StdScalarDeserializer;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import org.msgpack.core.MessageFormat;
import org.msgpack.core.MessagePack;
import org.msgpack.core.MessageUnpacker;
import org.msgpack.jackson.dataformat.MessagePackFactory;
import org.msgpack.value.ValueType;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.internal.json.ZLinkFrameworkJsonProfile;
import systems.zlink.framework.runtime.internal.json.ZLinkJsonDiagnostic;
import systems.zlink.framework.runtime.internal.json.ZLinkProtobufMessageRefusal;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;

final class ZLinkMessagePackPayloads {
    private static final ObjectMapper MAPPER = mapper();

    private ZLinkMessagePackPayloads() {}

    static byte[] encode(Object value, String surface) {
        try {
            return MAPPER.writeValueAsBytes(value);
        } catch (JsonProcessingException ex) {
            var refusal =
                    value == null
                            ? null
                            : ZLinkJsonDiagnostic.fromProtobufRefusal(value.getClass(), ex);
            if (refusal != null) throw refusal;
            throw new IllegalArgumentException(
                    "failed to encode MessagePack " + surface + ": " + valueTypeName(value), ex);
        }
    }

    static <T> T decode(byte[] bytes, Class<T> type, String surface) {
        try (MessageUnpacker unpacker = MessagePack.newDefaultUnpacker(bytes)) {
            unpacker.skipValue();
            if (unpacker.hasNext()) {
                throw new IllegalArgumentException("MessagePack payload contains trailing bytes");
            }
            try (JsonParser parser = new CheckedParser(MAPPER.createParser(bytes), bytes)) {
                return MAPPER.readValue(parser, type);
            }
        } catch (IOException ex) {
            var refusal = ZLinkJsonDiagnostic.fromProtobufRefusal(type, ex);
            if (refusal != null) throw refusal;
            throw new IllegalArgumentException(
                    "failed to decode MessagePack " + surface + " as " + type.getName(), ex);
        } catch (RuntimeException ex) {
            throw new IllegalArgumentException(
                    "failed to decode MessagePack " + surface + " as " + type.getName(), ex);
        }
    }

    private static ObjectMapper mapper() {
        ObjectMapper mapper =
                JsonMapper.builder(new MessagePackFactory())
                        .configure(MapperFeature.ACCEPT_CASE_INSENSITIVE_PROPERTIES, false)
                        .configure(MapperFeature.USE_STD_BEAN_NAMING, true)
                        .configure(MapperFeature.ALLOW_COERCION_OF_SCALARS, false)
                        .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
                        .configure(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES, false)
                        .configure(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES, true)
                        .configure(DeserializationFeature.ACCEPT_FLOAT_AS_INT, false)
                        .configure(DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS, true)
                        .configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false)
                        .propertyNamingStrategy(ZLinkFrameworkJsonProfile.propertyNamingStrategy())
                        // Let the Kotlin module construct its instantiator before we wrap it.
                        .addModule(ZLinkFrameworkJsonProfile.optionalPrimitiveValueModule())
                        .findAndAddModules()
                        .addModule(new JavaTimeModule())
                        .addModule(messagePackValueModule())
                        .addModule(ZLinkFrameworkJsonProfile.routingIdModule())
                        .addModule(ZLinkProtobufMessageRefusal.module("MessagePack codec"))
                        .build();
        ZLinkFrameworkJsonProfile.applyMessagePackConstructorRequiredness(mapper);
        return mapper;
    }

    private static Module messagePackValueModule() {
        SimpleModule module = new SimpleModule("zlink-msgpack-typed-values");
        module.setDeserializerModifier(
                new BeanDeserializerModifier() {
                    @Override
                    public JsonDeserializer<?> modifyDeserializer(
                            DeserializationConfig config,
                            BeanDescription description,
                            JsonDeserializer<?> deserializer) {
                        Class<?> type = description.getBeanClass();
                        return deserializer instanceof StdScalarDeserializer<?>
                                        && type != byte[].class
                                        && type != java.nio.ByteBuffer.class
                                ? new CheckedEmbeddedValueDeserializer(deserializer)
                                : deserializer;
                    }

                    @Override
                    public JsonDeserializer<?> modifyArrayDeserializer(
                            DeserializationConfig config,
                            com.fasterxml.jackson.databind.type.ArrayType type,
                            BeanDescription description,
                            JsonDeserializer<?> deserializer) {
                        return type.getRawClass() == char[].class
                                ? new CheckedEmbeddedValueDeserializer(deserializer)
                                : deserializer;
                    }
                });
        module.addDeserializer(byte.class, new CheckedByteDeserializer(byte.class));
        module.addDeserializer(Byte.class, new CheckedByteDeserializer(Byte.class));
        module.addDeserializer(
                String.class,
                new JsonDeserializer<>() {
                    @Override
                    public String deserialize(JsonParser parser, DeserializationContext context)
                            throws IOException {
                        if (parser.currentToken() != JsonToken.VALUE_STRING) {
                            throw JsonMappingException.from(
                                    parser, "string values require MessagePack str");
                        }
                        return parser.getText();
                    }
                });
        module.addDeserializer(
                byte[].class,
                new JsonDeserializer<>() {
                    @Override
                    public byte[] deserialize(JsonParser parser, DeserializationContext context)
                            throws IOException {
                        if (parser.currentToken() != JsonToken.VALUE_EMBEDDED_OBJECT) {
                            throw JsonMappingException.from(
                                    parser, "byte arrays require MessagePack bin");
                        }
                        return parser.getBinaryValue();
                    }
                });
        module.addSerializer(
                BigDecimal.class,
                new JsonSerializer<>() {
                    @Override
                    public void serialize(
                            BigDecimal value,
                            com.fasterxml.jackson.core.JsonGenerator generator,
                            SerializerProvider serializers)
                            throws IOException {
                        generator.writeString(value.toString());
                    }
                });
        module.addDeserializer(
                BigDecimal.class,
                new JsonDeserializer<>() {
                    @Override
                    public BigDecimal deserialize(JsonParser parser, DeserializationContext context)
                            throws IOException {
                        if (parser.currentToken() != JsonToken.VALUE_STRING) {
                            throw JsonMappingException.from(
                                    parser, "framework-json-v1 decimal must be a string");
                        }
                        try {
                            return new BigDecimal(parser.getText());
                        } catch (NumberFormatException failure) {
                            throw context.weirdStringException(
                                    parser.getText(), BigDecimal.class, "invalid decimal string");
                        }
                    }
                });
        module.addSerializer(
                Message.class,
                new JsonSerializer<>() {
                    @Override
                    public void serialize(
                            Message value,
                            com.fasterxml.jackson.core.JsonGenerator generator,
                            SerializerProvider serializers)
                            throws IOException {
                        throw JsonMappingException.from(
                                generator, "Message values are not supported by MessagePack");
                    }
                });
        module.addDeserializer(
                Message.class,
                new JsonDeserializer<>() {
                    @Override
                    public Message deserialize(JsonParser parser, DeserializationContext context)
                            throws IOException {
                        throw JsonMappingException.from(
                                parser, "Message values are not supported by MessagePack");
                    }
                });
        return module;
    }

    // TokenBuffer replays polymorphic properties with a parser that accepts unsigned bytes.
    private static final class CheckedByteDeserializer extends StdDeserializer<Byte> {
        private CheckedByteDeserializer(Class<Byte> type) {
            super(type);
        }

        @Override
        public Byte deserialize(JsonParser parser, DeserializationContext context)
                throws IOException {
            if (parser.currentToken() != JsonToken.VALUE_NUMBER_INT) {
                return (Byte) context.handleUnexpectedToken(handledType(), parser);
            }
            int value = parser.getIntValue();
            if (value < Byte.MIN_VALUE || value > Byte.MAX_VALUE) {
                throw JsonMappingException.from(parser, "integer value is outside the byte range");
            }
            return (byte) value;
        }

        @Override
        public Byte getNullValue(DeserializationContext context) throws JsonMappingException {
            if (handledType().isPrimitive()) {
                return context.reportInputMismatch(byte.class, "primitive byte cannot be null");
            }
            return null;
        }
    }

    private static final class CheckedEmbeddedValueDeserializer extends DelegatingDeserializer {
        private CheckedEmbeddedValueDeserializer(JsonDeserializer<?> delegate) {
            super(delegate);
        }

        @Override
        protected JsonDeserializer<?> newDelegatingInstance(JsonDeserializer<?> delegate) {
            return new CheckedEmbeddedValueDeserializer(delegate);
        }

        @Override
        public Object deserialize(JsonParser parser, DeserializationContext context)
                throws IOException {
            rejectEmbeddedValue(parser);
            return super.deserialize(parser, context);
        }

        @Override
        public Object deserializeWithType(
                JsonParser parser,
                DeserializationContext context,
                com.fasterxml.jackson.databind.jsontype.TypeDeserializer typeDeserializer)
                throws IOException {
            rejectEmbeddedValue(parser);
            return super.deserializeWithType(parser, context, typeDeserializer);
        }

        private static void rejectEmbeddedValue(JsonParser parser) throws JsonMappingException {
            if (parser.currentToken() == JsonToken.VALUE_EMBEDDED_OBJECT) {
                throw JsonMappingException.from(
                        parser, "scalar values do not accept MessagePack bin or ext");
            }
        }
    }

    private static final class CheckedParser extends JsonParserDelegate {
        private final byte[] bytes;

        private CheckedParser(JsonParser parser, byte[] bytes) {
            super(parser);
            this.bytes = bytes;
        }

        @Override
        public JsonToken nextToken() throws IOException {
            JsonToken token = super.nextToken();
            // MessagePackParser exposes keys as field names after converting them to text.
            if (token == JsonToken.FIELD_NAME) {
                ValueType keyType =
                        MessageFormat.valueOf(bytes[(int) currentTokenLocation().getByteOffset()])
                                .getValueType();
                if (keyType == ValueType.BINARY || keyType == ValueType.EXTENSION) {
                    throw JsonMappingException.from(
                            this, "binary and extension values cannot be map keys");
                }
            }
            return token;
        }

        @Override
        public byte[] getBinaryValue() throws IOException {
            requireByteSequence();
            return super.getBinaryValue();
        }

        @Override
        public byte[] getBinaryValue(Base64Variant variant) throws IOException {
            requireByteSequence();
            return super.getBinaryValue(variant);
        }

        private void requireByteSequence() throws IOException {
            if (currentToken() == JsonToken.VALUE_EMBEDDED_OBJECT
                    && getEmbeddedObject() instanceof byte[]) return;
            throw JsonMappingException.from(this, "byte sequences require MessagePack bin");
        }

        @Override
        public JsonParser skipChildren() throws IOException {
            if (currentToken() == JsonToken.START_OBJECT
                    || currentToken() == JsonToken.START_ARRAY) {
                int open = 1;
                while (open > 0) {
                    JsonToken token = nextToken();
                    if (token == null) return this;
                    if (token == JsonToken.START_OBJECT || token == JsonToken.START_ARRAY) {
                        open++;
                    } else if (token == JsonToken.END_OBJECT || token == JsonToken.END_ARRAY) {
                        open--;
                    }
                }
            }
            return this;
        }

        @Override
        public JsonToken nextValue() throws IOException {
            JsonToken token = nextToken();
            return token == JsonToken.FIELD_NAME ? nextToken() : token;
        }

        @Override
        public String nextFieldName() throws IOException {
            return nextToken() == JsonToken.FIELD_NAME ? currentName() : null;
        }

        @Override
        public boolean nextFieldName(com.fasterxml.jackson.core.SerializableString expected)
                throws IOException {
            return expected.getValue().equals(nextFieldName());
        }

        @Override
        public String nextTextValue() throws IOException {
            return nextToken() == JsonToken.VALUE_STRING ? getText() : null;
        }

        @Override
        public int getIntValue() throws IOException {
            return (int) checkedInteger(Integer.MIN_VALUE, Integer.MAX_VALUE);
        }

        @Override
        public long getLongValue() throws IOException {
            return checkedInteger(Long.MIN_VALUE, Long.MAX_VALUE);
        }

        @Override
        public short getShortValue() throws IOException {
            return (short) checkedInteger(Short.MIN_VALUE, Short.MAX_VALUE);
        }

        @Override
        public byte getByteValue() throws IOException {
            return (byte) checkedInteger(Byte.MIN_VALUE, Byte.MAX_VALUE);
        }

        private long checkedInteger(long minimum, long maximum) throws IOException {
            if (currentToken() != JsonToken.VALUE_NUMBER_INT) {
                throw JsonMappingException.from(this, "integer values require an integer");
            }
            BigInteger value = getBigIntegerValue();
            if (value.compareTo(BigInteger.valueOf(minimum)) < 0
                    || value.compareTo(BigInteger.valueOf(maximum)) > 0) {
                throw JsonMappingException.from(
                        this, "integer value is outside the receiving type's range");
            }
            return value.longValue();
        }
    }

    private static String valueTypeName(Object value) {
        return value == null ? "null" : value.getClass().getName();
    }
}
