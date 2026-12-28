package systems.zlink.framework.codecs.msgpack;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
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
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import org.msgpack.core.MessagePack;
import org.msgpack.core.MessageUnpacker;
import org.msgpack.jackson.dataformat.MessagePackFactory;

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
            return MAPPER.readValue(bytes, type);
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
                        .findAndAddModules()
                        .addModule(new JavaTimeModule())
                        .addModule(messagePackValueModule())
                        .addModule(ZLinkFrameworkJsonProfile.optionalPrimitiveValueModule())
                        .addModule(ZLinkFrameworkJsonProfile.routingIdModule())
                        .addModule(ZLinkProtobufMessageRefusal.module("MessagePack codec"))
                        .build();
        ZLinkFrameworkJsonProfile.applyMessagePackConstructorRequiredness(mapper);
        mapper.configure(DeserializationFeature.ACCEPT_FLOAT_AS_INT, false);
        return mapper;
    }

    private static Module messagePackValueModule() {
        SimpleModule module = new SimpleModule("zlink-msgpack-typed-values");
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
        JsonDeserializer<Long> longDeserializer =
                integralDeserializer(Long.class, Long.MIN_VALUE, Long.MAX_VALUE);
        module.addDeserializer(Long.class, longDeserializer);
        module.addDeserializer(Long.TYPE, longDeserializer);
        JsonDeserializer<Integer> intDeserializer =
                integralDeserializer(Integer.class, Integer.MIN_VALUE, Integer.MAX_VALUE);
        module.addDeserializer(Integer.class, intDeserializer);
        module.addDeserializer(Integer.TYPE, intDeserializer);
        return module;
    }

    private static <T extends Number> JsonDeserializer<T> integralDeserializer(
            Class<T> type, long minimum, long maximum) {
        return new JsonDeserializer<>() {
            @Override
            public T deserialize(JsonParser parser, DeserializationContext context)
                    throws IOException {
                if (parser.currentToken() != JsonToken.VALUE_NUMBER_INT) {
                    throw JsonMappingException.from(parser, "integer values require an integer");
                }
                BigInteger value = parser.getBigIntegerValue();
                if (value.compareTo(BigInteger.valueOf(minimum)) < 0
                        || value.compareTo(BigInteger.valueOf(maximum)) > 0) {
                    throw JsonMappingException.from(
                            parser, "integer value is outside the receiving type's range");
                }
                if (type == Long.class) return type.cast(Long.valueOf(value.longValue()));
                return type.cast(Integer.valueOf(value.intValue()));
            }
        };
    }

    private static String valueTypeName(Object value) {
        return value == null ? "null" : value.getClass().getName();
    }
}
