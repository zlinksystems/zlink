package systems.zlink.stream.connector;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletionStage;

final class ZLinkTypedStreamConnectorSendCall implements ZLinkTypedStreamSendCall {
    private final ZLinkStreamConnector connector;
    private final ZLinkStreamActor actor;
    private final Object payload;
    private String name;
    private Map<String, String> metadata;
    private boolean compressed;
    private Integer unreliableChannel;
    private final ZLinkStreamCallSubmission submission = new ZLinkStreamCallSubmission();

    ZLinkTypedStreamConnectorSendCall(
            ZLinkStreamConnector connector,
            ZLinkStreamActor actor,
            Object payload,
            String name,
            Map<String, String> metadata,
            boolean compressed) {
        Objects.requireNonNull(connector, "connector");
        Objects.requireNonNull(payload, "payload");
        if (payload instanceof ZLinkStreamEncodedPayload) {
            throw ZLinkStreamException.validationFailed(
                    "raw encoded payload must use the ZLinkStreamEncodedPayload overload");
        }
        this.connector = connector;
        this.actor = actor;
        this.payload = payload;
        this.name = name;
        this.metadata = metadata;
        this.compressed = compressed;
    }

    ZLinkTypedStreamConnectorSendCall(
            ZLinkStreamConnector connector, ZLinkStreamActor actor, Object payload, String name) {
        this(connector, actor, payload, name, Map.of(), false);
    }

    @Override
    public ZLinkTypedStreamSendCall packetName(String name) {
        this.name = DefaultZLinkStreamConnector.validatePacketName(name);
        return this;
    }

    @Override
    public ZLinkTypedStreamSendCall metadata(String key, String value) {
        Map<String, String> updated = new HashMap<>(metadata);
        updated.put(key, value);
        return metadata(updated);
    }

    @Override
    public ZLinkTypedStreamSendCall metadata(Map<String, String> metadata) {
        this.metadata = Map.copyOf(metadata);
        return this;
    }

    @Override
    public ZLinkTypedStreamSendCall compress() {
        compressed = true;
        return this;
    }

    @Override
    public ZLinkTypedStreamSendCall unreliable(int channel) {
        unreliableChannel = ZLinkStreamWireProtocol.validateUnreliableChannel(channel);
        return this;
    }

    @Override
    public CompletionStage<Void> submit() {
        if (!submission.tryClaim()) {
            return ZLinkStreamCallSubmission.duplicate();
        }
        ZLinkStreamEncodedPayload encoded =
                ZLinkStreamCallPayload.encodeTyped(connector, payload, name);
        ZLinkStreamSendCall call = actor == null ? connector.send(encoded) : actor.send(encoded);
        if (!metadata.isEmpty()) {
            call = call.metadata(metadata);
        }
        if (unreliableChannel != null) {
            call = call.unreliable(unreliableChannel);
        }
        return (compressed ? call.compress() : call).submit();
    }
}

final class ZLinkTypedStreamConnectorRequestCall implements ZLinkTypedStreamRequestCall {
    private final ZLinkStreamConnector connector;
    private final ZLinkStreamActor actor;
    private final Object payload;
    private String name;
    private Map<String, String> metadata;
    private boolean compressed;
    private Duration timeout;
    private final ZLinkStreamCallSubmission submission = new ZLinkStreamCallSubmission();

    ZLinkTypedStreamConnectorRequestCall(
            ZLinkStreamConnector connector,
            ZLinkStreamActor actor,
            Object payload,
            String name,
            Map<String, String> metadata,
            boolean compressed,
            Duration timeout) {
        Objects.requireNonNull(connector, "connector");
        Objects.requireNonNull(payload, "payload");
        if (payload instanceof ZLinkStreamEncodedPayload) {
            throw ZLinkStreamException.validationFailed(
                    "raw encoded payload must use the ZLinkStreamEncodedPayload overload");
        }
        this.connector = connector;
        this.actor = actor;
        this.payload = payload;
        this.name = name;
        this.metadata = metadata;
        this.compressed = compressed;
        this.timeout = timeout;
    }

    ZLinkTypedStreamConnectorRequestCall(
            ZLinkStreamConnector connector, ZLinkStreamActor actor, Object payload, String name) {
        this(connector, actor, payload, name, Map.of(), false, null);
    }

    @Override
    public ZLinkTypedStreamRequestCall packetName(String name) {
        this.name = DefaultZLinkStreamConnector.validatePacketName(name);
        return this;
    }

    @Override
    public ZLinkTypedStreamRequestCall metadata(String key, String value) {
        Map<String, String> updated = new HashMap<>(metadata);
        updated.put(key, value);
        return metadata(updated);
    }

    @Override
    public ZLinkTypedStreamRequestCall metadata(Map<String, String> metadata) {
        this.metadata = Map.copyOf(metadata);
        return this;
    }

    @Override
    public ZLinkTypedStreamRequestCall timeout(Duration timeout) {
        if (timeout == null || timeout.isZero() || timeout.isNegative()) {
            throw ZLinkStreamException.validationFailed("timeout must be positive");
        }
        this.timeout = timeout;
        return this;
    }

    @Override
    public ZLinkTypedStreamRequestCall compress() {
        compressed = true;
        return this;
    }

    @Override
    public <TReply> CompletionStage<TReply> submit(Class<TReply> replyType) {
        if (!submission.tryClaim()) {
            return ZLinkStreamCallSubmission.duplicate();
        }
        ZLinkStreamEncodedPayload encoded =
                ZLinkStreamCallPayload.encodeTyped(connector, payload, name);
        ZLinkStreamRequestCall call =
                actor == null ? connector.request(encoded) : actor.request(encoded);
        if (!metadata.isEmpty()) {
            call = call.metadata(metadata);
        }
        if (compressed) {
            call = call.compress();
        }
        if (timeout != null) {
            call = call.timeout(timeout);
        }
        return call.submit(replyType);
    }
}
