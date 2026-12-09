/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.bench.withgrpc.shared;

import systems.zlink.framework.runtime.channels.ZLinkChannelContentTypeFrame;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.runtime.messaging.ZLinkPayloadEncoding;

import java.nio.ByteBuffer;

public record BenchTypedPayload(byte[] body) {
    public static final String CONTENT_TYPE = ZLinkChannelContentTypeFrame.DEFAULT_CONTENT_TYPE;
    private static final ZLinkJsonMessageSerializer SERIALIZER = new ZLinkJsonMessageSerializer();

    public ZLinkFrameworkMultipartView encode() {
        return ZLinkPayloadEncoding.encodeMessage(SERIALIZER, this, CONTENT_TYPE);
    }

    public static BenchTypedPayload decode(ByteBuffer bytes) {
        return SERIALIZER.deserializeBorrowed(bytes, BenchTypedPayload.class);
    }
}
