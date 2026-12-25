package systems.zlink.framework.codecs.protobuf;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.internal.codecs.ZLinkProtobufMessageSerializer;
import systems.zlink.framework.runtime.internal.json.ZLinkJsonDiagnostic;
import systems.zlink.framework.runtime.internal.json.ZLinkProtobufMessageRefusal;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

final class ZLinkProtobufPayloads {
    private static final ObjectMapper MAPPER =
            JsonMapper.builder()
                    .configure(MapperFeature.ACCEPT_CASE_INSENSITIVE_PROPERTIES, true)
                    .configure(MapperFeature.USE_STD_BEAN_NAMING, true)
                    .findAndAddModules()
                    .addModule(ZLinkProtobufMessageRefusal.module("Protobuf Stream codec"))
                    .build();

    private ZLinkProtobufPayloads() {}

    static Message encodeStream(Object value) {
        if (value instanceof byte[] bytes) {
            return Message.from(bytes);
        }
        if (value instanceof Message message) {
            return Message.from(message);
        }
        if (value instanceof String text) {
            return Message.from(text);
        }
        try {
            return Message.from(MAPPER.writeValueAsBytes(value));
        } catch (JsonProcessingException ex) {
            var refusal =
                    value == null
                            ? null
                            : ZLinkJsonDiagnostic.fromProtobufRefusal(value.getClass(), ex);
            if (refusal != null) throw refusal;
            throw new IllegalArgumentException(
                    "failed to encode Protobuf stream payload: "
                            + ZLinkProtobufMessageSerializer.valueTypeName(value),
                    ex);
        }
    }

    static <T> T decodeStreamFallback(Message payload, Class<T> type) {
        if (type == Message.class) {
            return type.cast(Message.from(payload));
        }
        byte[] bytes = payload.toByteArray();
        if (type == String.class) {
            return type.cast(new String(bytes, StandardCharsets.UTF_8));
        }
        if (type == byte[].class) {
            return type.cast(bytes);
        }
        try {
            return MAPPER.readValue(bytes, type);
        } catch (IOException ex) {
            var refusal = ZLinkJsonDiagnostic.fromProtobufRefusal(type, ex);
            if (refusal != null) throw refusal;
            throw new IllegalArgumentException(
                    "failed to decode Protobuf stream payload as " + type.getName(), ex);
        }
    }
}
