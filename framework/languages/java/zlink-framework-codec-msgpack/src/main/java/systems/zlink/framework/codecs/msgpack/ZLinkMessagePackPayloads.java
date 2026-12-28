package systems.zlink.framework.codecs.msgpack;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.module.SimpleModule;

import org.msgpack.core.MessagePack;
import org.msgpack.core.MessageUnpacker;
import org.msgpack.jackson.dataformat.MessagePackFactory;

import systems.zlink.framework.runtime.internal.json.ZLinkJsonDiagnostic;
import systems.zlink.framework.runtime.internal.json.ZLinkProtobufMessageRefusal;

import java.io.IOException;
import java.math.BigDecimal;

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
        SimpleModule frameworkStrings = new SimpleModule("framework-json-v1-strings");
        frameworkStrings.addSerializer(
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
        frameworkStrings.addDeserializer(
                BigDecimal.class,
                new JsonDeserializer<>() {
                    @Override
                    public BigDecimal deserialize(
                            JsonParser parser,
                            com.fasterxml.jackson.databind.DeserializationContext context)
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
        return JsonMapper.builder(new MessagePackFactory())
                .configure(MapperFeature.ACCEPT_CASE_INSENSITIVE_PROPERTIES, false)
                .configure(MapperFeature.USE_STD_BEAN_NAMING, true)
                .configure(MapperFeature.ALLOW_COERCION_OF_SCALARS, false)
                .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
                .configure(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES, false)
                .configure(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES, true)
                .configure(DeserializationFeature.ACCEPT_FLOAT_AS_INT, false)
                .configure(DeserializationFeature.FAIL_ON_NUMBERS_FOR_ENUMS, true)
                .configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false)
                .findAndAddModules()
                .addModule(frameworkStrings)
                .addModule(ZLinkProtobufMessageRefusal.module("MessagePack codec"))
                .build();
    }

    private static String valueTypeName(Object value) {
        return value == null ? "null" : value.getClass().getName();
    }
}
