package systems.zlink.stream.connector;

import systems.zlink.framework.runtime.internal.json.ZLinkJsonDiagnostic;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;

final class ZLinkStreamConnectorSendCall implements ZLinkStreamSendCall {
    private final DefaultZLinkStreamConnector connector;
    private ZLinkStreamEncodedPayload payload;
    private boolean compressed;
    private Integer unreliableChannel;
    private final ZLinkStreamActorRegistry.DefaultActor actor;
    private final ZLinkStreamCallSubmission submission = new ZLinkStreamCallSubmission();

    ZLinkStreamConnectorSendCall(
            DefaultZLinkStreamConnector connector,
            ZLinkStreamEncodedPayload payload,
            boolean compressed,
            ZLinkStreamActorRegistry.DefaultActor actor) {
        this.connector = connector;
        this.payload = payload;
        this.compressed = compressed;
        this.actor = actor;
    }

    ZLinkStreamConnectorSendCall(
            DefaultZLinkStreamConnector connector,
            ZLinkStreamEncodedPayload payload,
            boolean compressed) {
        this(connector, payload, compressed, null);
    }

    @Override
    public ZLinkStreamSendCall packetName(String name) {
        payload = ZLinkStreamCallPayload.withPacketName(payload, name);
        return this;
    }

    @Override
    public ZLinkStreamSendCall metadata(String key, String value) {
        Map<String, String> metadata = new HashMap<>(payload.metadata());
        metadata.put(key, value);
        return metadata(metadata);
    }

    @Override
    public ZLinkStreamSendCall metadata(Map<String, String> metadata) {
        payload = ZLinkStreamCallPayload.withMetadata(payload, metadata);
        return this;
    }

    @Override
    public ZLinkStreamSendCall compress() {
        compressed = true;
        return this;
    }

    @Override
    public ZLinkStreamSendCall unreliable(int channel) {
        unreliableChannel = ZLinkStreamWireProtocol.validateUnreliableChannel(channel);
        return this;
    }

    @Override
    public CompletionStage<Void> submit() {
        if (!submission.tryClaim()) {
            return ZLinkStreamCallSubmission.duplicate();
        }
        return connector.submit(payload, compressed, actor, unreliableChannel);
    }
}

final class ZLinkStreamConnectorRequestCall implements ZLinkStreamRequestCall {
    private final DefaultZLinkStreamConnector connector;
    private ZLinkStreamEncodedPayload payload;
    private Duration timeout;
    private boolean compressed;
    private final ZLinkStreamActorRegistry.DefaultActor actor;
    private final ZLinkStreamCallSubmission submission = new ZLinkStreamCallSubmission();

    ZLinkStreamConnectorRequestCall(
            DefaultZLinkStreamConnector connector,
            ZLinkStreamEncodedPayload payload,
            Duration timeout,
            boolean compressed,
            ZLinkStreamActorRegistry.DefaultActor actor) {
        this.connector = connector;
        this.payload = payload;
        this.timeout = timeout;
        this.compressed = compressed;
        this.actor = actor;
    }

    ZLinkStreamConnectorRequestCall(
            DefaultZLinkStreamConnector connector,
            ZLinkStreamEncodedPayload payload,
            Duration timeout,
            boolean compressed) {
        this(connector, payload, timeout, compressed, null);
    }

    @Override
    public ZLinkStreamRequestCall packetName(String name) {
        payload = ZLinkStreamCallPayload.withPacketName(payload, name);
        return this;
    }

    @Override
    public ZLinkStreamRequestCall metadata(String key, String value) {
        Map<String, String> metadata = new HashMap<>(payload.metadata());
        metadata.put(key, value);
        return metadata(metadata);
    }

    @Override
    public ZLinkStreamRequestCall metadata(Map<String, String> metadata) {
        payload = ZLinkStreamCallPayload.withMetadata(payload, metadata);
        return this;
    }

    @Override
    public ZLinkStreamRequestCall compress() {
        compressed = true;
        return this;
    }

    @Override
    public ZLinkStreamRequestCall timeout(Duration timeout) {
        requirePositive(timeout, "timeout");
        this.timeout = timeout;
        return this;
    }

    @Override
    public CompletionStage<ZLinkStreamEncodedPayload> submit() {
        if (!submission.tryClaim()) {
            return ZLinkStreamCallSubmission.duplicate();
        }
        return connector.submitRequest(payload, timeout, compressed, actor);
    }

    @Override
    public <TReply> CompletionStage<TReply> submit(Class<TReply> replyType) {
        Objects.requireNonNull(replyType, "replyType");
        ZLinkStreamTypedCodec codec = connector.options().typedCodec();
        if (codec == null) {
            throw ZLinkStreamException.configurationError(
                    "typed stream reply API requires ZLinkStreamConnectorOptions.typedCodec");
        }
        String requestName = payload.packetName();
        CompletionStage<ZLinkStreamEncodedPayload> source = submit();
        CompletableFuture<TReply> result = new CompletableFuture<>();
        source.whenComplete(
                (reply, error) -> {
                    if (error != null) {
                        result.completeExceptionally(error);
                        return;
                    }
                    try {
                        result.complete(decodeReply(codec, replyType, reply, requestName));
                    } catch (Throwable failure) {
                        result.completeExceptionally(failure);
                    } finally {
                        reply.payload().close();
                    }
                });
        result.whenComplete(
                (ignored, error) -> {
                    if (result.isCancelled()) {
                        source.toCompletableFuture().cancel(false);
                    }
                });
        return result;
    }

    private <TReply> TReply decodeReply(
            ZLinkStreamTypedCodec codec,
            Class<TReply> replyType,
            ZLinkStreamEncodedPayload reply,
            String requestName) {
        try {
            return codec.decode(reply, replyType);
        } catch (RuntimeException ex) {
            //  A reply that does not decode as the requested type is a
            //  frame the connector could not turn into a value, so spec 32 9
            //  files it under FrameDecodeFailed.
            throw ZLinkStreamException.of(
                    ZLinkStreamErrorCode.FRAME_DECODE_FAILED,
                    "failed to decode stream reply request="
                            + requestName
                            + " reply="
                            + reply.packetName()
                            + (ex instanceof ZLinkJsonDiagnostic
                                    ? ": " + ex.getMessage()
                                    : " as "
                                            + replyType.getName()
                                            + " payload="
                                            + new String(
                                                    reply.payload().toByteArray(),
                                                    StandardCharsets.UTF_8)),
                    ex);
        }
    }

    private static void requirePositive(Duration value, String name) {
        if (value == null) {
            throw ZLinkStreamException.validationFailed(name + " is required");
        }
        if (value.isZero() || value.isNegative()) {
            throw ZLinkStreamException.validationFailed(name + " must be positive");
        }
    }
}

final class ZLinkStreamCallPayload {
    private ZLinkStreamCallPayload() {}

    static ZLinkStreamEncodedPayload withPacketName(
            ZLinkStreamEncodedPayload payload, String name) {
        return new ZLinkStreamEncodedPayload(
                DefaultZLinkStreamConnector.validatePacketName(name),
                payload.payload(),
                payload.metadata(),
                payload.codec());
    }

    static ZLinkStreamEncodedPayload withMetadata(
            ZLinkStreamEncodedPayload payload, Map<String, String> metadata) {
        return new ZLinkStreamEncodedPayload(
                payload.packetName(),
                payload.payload(),
                Map.copyOf(Objects.requireNonNull(metadata, "metadata")),
                payload.codec());
    }

    static ZLinkStreamEncodedPayload encodeTyped(
            ZLinkStreamConnector connector, Object payload, String explicitName) {
        String name =
                explicitName == null
                        ? connector.options().nameResolver().resolve(payload.getClass())
                        : explicitName;
        return connector.options().typedCodec().encode(name, payload);
    }
}

final class ZLinkStreamCallSubmission {
    private final AtomicBoolean submitted = new AtomicBoolean();

    boolean tryClaim() {
        return submitted.compareAndSet(false, true);
    }

    static <T> CompletionStage<T> duplicate() {
        return CompletableFuture.failedFuture(
                ZLinkStreamException.validationFailed(
                        "Builder instances can be executed only once."));
    }
}
