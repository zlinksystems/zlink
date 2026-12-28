package systems.zlink.framework.codecs.protobuf;

import com.google.protobuf.MessageLite;

import systems.zlink.framework.runtime.internal.codecs.ZLinkProtobufMessageSerializer;
import systems.zlink.stream.connector.ZLinkStreamCodec;
import systems.zlink.stream.connector.ZLinkStreamError;
import systems.zlink.stream.connector.ZLinkStreamErrorCode;
import systems.zlink.stream.connector.ZLinkStreamException;
import systems.zlink.stream.connector.ZLinkStreamEncodedPayload;
import systems.zlink.stream.connector.ZLinkStreamTypedCodec;

enum ZLinkProtobufStreamCodec implements ZLinkStreamTypedCodec {
    INSTANCE;

    @Override
    public <T> ZLinkStreamEncodedPayload encode(String packetName, T value) {
        if (!(value instanceof MessageLite)) {
            String type = value == null ? "null" : value.getClass().getName();
            throw new ZLinkStreamException(
                    new ZLinkStreamError(
                            ZLinkStreamErrorCode.VALIDATION_FAILED,
                            "Protobuf stream codec requires a Protobuf message, got " + type));
        }
        return new ZLinkStreamEncodedPayload(
                packetName,
                ZLinkProtobufMessageSerializer.INSTANCE.serializeOwned(value),
                java.util.Map.of(),
                ZLinkStreamCodec.PROTOBUF);
    }

    @Override
    public <T> T decode(ZLinkStreamEncodedPayload payload, Class<T> type) {
        if (payload.codec() != ZLinkStreamCodec.PROTOBUF) {
            throw new IllegalArgumentException(
                    "stream payload codec is " + payload.codec() + ", not PROTOBUF");
        }
        if (!ZLinkProtobufMessageSerializer.canSerialize(type)) {
            throw new IllegalArgumentException(
                    "Protobuf stream codec cannot decode non-Protobuf type " + type.getName());
        }
        return ZLinkProtobufMessageSerializer.INSTANCE.deserializeBorrowed(
                payload.payload().dataBuffer(), type);
    }
}
