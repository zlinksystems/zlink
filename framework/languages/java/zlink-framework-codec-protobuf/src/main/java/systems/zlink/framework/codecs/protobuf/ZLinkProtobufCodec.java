package systems.zlink.framework.codecs.protobuf;

import systems.zlink.stream.connector.ZLinkStreamEncodedPayload;
import systems.zlink.stream.connector.ZLinkStreamTypedCodec;

public final class ZLinkProtobufCodec implements ZLinkStreamTypedCodec {
    private static final ZLinkProtobufCodec DEFAULT = new ZLinkProtobufCodec();

    private ZLinkProtobufCodec() {}

    public static ZLinkProtobufCodec defaultCodec() {
        return DEFAULT;
    }

    @Override
    public <T> ZLinkStreamEncodedPayload encode(String packetName, T value) {
        return ZLinkProtobufStreamCodec.INSTANCE.encode(packetName, value);
    }

    @Override
    public <T> T decode(ZLinkStreamEncodedPayload payload, Class<T> type) {
        return ZLinkProtobufStreamCodec.INSTANCE.decode(payload, type);
    }

}
