/* SPDX-License-Identifier: Apache-2.0 */
package systems.zlink.framework.runtime.internal.json;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.BeanDescription;
import com.fasterxml.jackson.databind.DeserializationConfig;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.Module;
import com.fasterxml.jackson.databind.SerializationConfig;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.deser.Deserializers;
import com.fasterxml.jackson.databind.jsontype.TypeSerializer;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.fasterxml.jackson.databind.ser.Serializers;

import java.io.IOException;

/**
 * Refuses Protobuf messages wherever they occur in a JSON value, because Jackson would lose or
 * reshape their fields without an error (spec 05-message-model 5). It changes no other JSON, so a
 * mapper that is not framework-json-v1 can use it too. Register it last: the module registered last
 * decides first.
 */
public final class ZLinkProtobufMessageRefusal {
    // By name, because an application that sends no Protobuf message may lack protobuf-java.
    private static final String MESSAGE_INTERFACE_NAME = "com.google.protobuf.MessageLite";

    private ZLinkProtobufMessageRefusal() {}

    public static Module module() {
        return module("framework-json-v1");
    }

    /** {@code codec} is the name the failure shows the application. */
    public static Module module(String codec) {
        return new SimpleModule("zlink-protobuf-message-refusal") {
            @Override
            public void setupModule(SetupContext context) {
                // Jackson asks once for each type and keeps the answer.
                context.addSerializers(refuseMessages(new RefusingSerializer(codec, false)));
                context.addKeySerializers(refuseMessages(new RefusingSerializer(codec, true)));
                context.addDeserializers(
                        new Deserializers.Base() {
                            @Override
                            public JsonDeserializer<?> findBeanDeserializer(
                                    JavaType type,
                                    DeserializationConfig config,
                                    BeanDescription bean) {
                                return isMessage(type.getRawClass())
                                        ? new RefusingDeserializer(codec, type.getRawClass())
                                        : null;
                            }
                        });
            }
        };
    }

    private static Serializers refuseMessages(JsonSerializer<?> refusal) {
        return new Serializers.Base() {
            @Override
            public JsonSerializer<?> findSerializer(
                    SerializationConfig config, JavaType type, BeanDescription bean) {
                return isMessage(type.getRawClass()) ? refusal : null;
            }
        };
    }

    private static boolean isMessage(Class<?> type) {
        if (type == null) return false;
        if (type.getName().equals(MESSAGE_INTERFACE_NAME)) return true;
        for (Class<?> parent : type.getInterfaces()) {
            if (isMessage(parent)) return true;
        }
        return isMessage(type.getSuperclass());
    }

    private static final class RefusingSerializer extends JsonSerializer<Object> {
        private final String codec;
        private final boolean mapKey;

        private RefusingSerializer(String codec, boolean mapKey) {
            this.codec = codec;
            this.mapKey = mapKey;
        }

        @Override
        public void serialize(Object value, JsonGenerator generator, SerializerProvider provider)
                throws IOException {
            throw ZLinkJsonDiagnostic.protobufEncode(generator, value.getClass(), mapKey, codec);
        }

        @Override
        public void serializeWithType(
                Object value,
                JsonGenerator generator,
                SerializerProvider provider,
                TypeSerializer typeSerializer)
                throws IOException {
            serialize(value, generator, provider);
        }
    }

    private static final class RefusingDeserializer extends JsonDeserializer<Object> {
        private final String codec;
        private final Class<?> type;

        private RefusingDeserializer(String codec, Class<?> type) {
            this.codec = codec;
            this.type = type;
        }

        @Override
        public Object deserialize(JsonParser parser, DeserializationContext context)
                throws IOException {
            throw ZLinkJsonDiagnostic.protobufDecode(parser, type, codec);
        }

        // Jackson asks this instead of deserialize for a JSON null. A nullable field may be null,
        // but a message type as the whole value is always refused.
        @Override
        public Object getNullValue(DeserializationContext context) throws JsonMappingException {
            JsonParser parser = context.getParser();
            if (parser.getParsingContext().inRoot()) {
                throw ZLinkJsonDiagnostic.protobufDecode(parser, type, codec);
            }
            return null;
        }
    }
}
