package systems.zlink.framework.runtime.internal.backend;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

public record ZLinkBackendTopicMessage(
        Optional<RoutingId> routingId,
        String channelName,
        String topic,
        MetadataFrame applicationMetadata,
        List<Message> parts,
        String contentType) {
    public ZLinkBackendTopicMessage {
        applicationMetadata =
                Objects.requireNonNull(applicationMetadata, "applicationMetadata");
    }

    public int applicationMetadataSize() {
        return applicationMetadata.getSerializedSize();
    }

    /** Backward-compatible constructor without an inbound content type. */
    public ZLinkBackendTopicMessage(
            Optional<RoutingId> routingId,
            String channelName,
            String topic,
            MetadataFrame applicationMetadata,
            List<Message> parts) {
        this(routingId, channelName, topic, applicationMetadata, parts, null);
    }

    public ZLinkBackendTopicMessage(
            Optional<RoutingId> routingId, String topic, List<Message> parts) {
        this(routingId, null, topic, MetadataFrame.getDefaultInstance(), parts, null);
    }

    public ZLinkBackendTopicMessage(
            Optional<RoutingId> routingId,
            String topic,
            MetadataFrame applicationMetadata,
            List<Message> parts) {
        this(routingId, null, topic, applicationMetadata, parts, null);
    }
}
