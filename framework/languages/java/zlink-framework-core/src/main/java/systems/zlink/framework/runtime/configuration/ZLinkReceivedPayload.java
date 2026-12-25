/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.configuration;

import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.streams.ZLinkStreamCodec;

import java.util.Objects;

/** Internal access to the codec metadata of a received message. */
public final class ZLinkReceivedPayload {
    private static volatile Access access;

    private ZLinkReceivedPayload() {}

    public interface Access {
        ZLinkMessage fromEncoded(
                ZLinkEncodedPayload payload, ZLinkMessageSerializer serializer, String contentType);

        String contentType(ZLinkMessage message);
    }

    public static synchronized void register(Access implementation) {
        if (access != null) {
            throw new IllegalStateException("Message access is already registered");
        }
        access = Objects.requireNonNull(implementation, "implementation");
    }

    public static ZLinkMessage fromEncoded(
            ZLinkEncodedPayload payload, ZLinkMessageSerializer serializer, String contentType) {
        if (access == null) {
            ZLinkMessage.empty();
        }
        return access.fromEncoded(payload, serializer, contentType);
    }

    public static String contentType(Object value, String fallback) {
        String received =
                value instanceof ZLinkMessage message ? access.contentType(message) : null;
        return received == null ? fallback : received;
    }

    public static ZLinkStreamCodec streamCodec(
            ZLinkMessageSerializer serializer, String contentType) {
        return ZLinkCodecRegistration.streamCodecForContentType(serializer, contentType);
    }
}
