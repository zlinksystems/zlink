package systems.zlink.framework.runtime.internal.service;

import systems.zlink.contracts.messaging.Message;

import java.util.List;

public final class ZLinkMultipartPayloadTestAccess {
    private ZLinkMultipartPayloadTestAccess() {}

    public static Message encodeMultipartPayload(List<Message> parts) {
        return ZLinkServiceM6AWireCodec.encodeMultipartPayload(parts);
    }
}
