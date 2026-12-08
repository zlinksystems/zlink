package systems.zlink.stream.connector;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

final class DefaultZLinkStreamWaitCall implements ZLinkStreamWaitCall {
    private final ZLinkStreamConnector connector;
    private final String name;
    private final Duration timeout;
    private final ZLinkStreamTypedCodec codec;
    private final Predicate<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> predicate;

    DefaultZLinkStreamWaitCall(
            ZLinkStreamConnector connector,
            String name,
            Duration timeout,
            ZLinkStreamTypedCodec codec) {
        this(connector, name, timeout, codec, ignored -> true);
    }

    private DefaultZLinkStreamWaitCall(
            ZLinkStreamConnector connector,
            String name,
            Duration timeout,
            ZLinkStreamTypedCodec codec,
            Predicate<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> predicate) {
        this.connector = Objects.requireNonNull(connector, "connector");
        this.name = Objects.requireNonNull(name, "name");
        this.timeout = Objects.requireNonNull(timeout, "timeout");
        this.codec = codec;
        this.predicate = Objects.requireNonNull(predicate, "predicate");
    }

    @Override
    public ZLinkStreamWaitCall timeout(Duration timeout) {
        return new DefaultZLinkStreamWaitCall(connector, name, timeout, codec, predicate);
    }

    @Override
    public ZLinkStreamWaitCall where(
            Predicate<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> predicate) {
        Objects.requireNonNull(predicate, "predicate");
        return new DefaultZLinkStreamWaitCall(
                connector, name, timeout, codec, this.predicate.and(predicate));
    }

    @Override
    public <TPayload> ZLinkStreamWaitCall where(
            Class<TPayload> payloadType, Predicate<ZLinkStreamMessage<TPayload>> predicate) {
        Objects.requireNonNull(payloadType, "payloadType");
        Objects.requireNonNull(predicate, "predicate");
        if (codec == null) {
            throw ZLinkStreamException.configurationError(
                    "typed stream payload API requires ZLinkStreamConnectorOptions.typedCodec");
        }
        return where(message -> predicate.test(decodeMessage(message, payloadType)));
    }

    @Override
    public CompletionStage<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> submit() {
        if (connector instanceof DefaultZLinkStreamConnector concrete) {
            return ZLinkStreamWaitFailure.asValidationFailure(
                    ZLinkStreamExecutionResources.withTimeout(
                            concrete,
                            concrete.awaitMessage(name, predicate).toCompletableFuture(),
                            timeout.toMillis(),
                            TimeUnit.MILLISECONDS),
                    "No '" + name + "' message arrived within " + timeout + ".");
        }
        CompletableFuture<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> result =
                new CompletableFuture<>();
        AutoCloseable subscription =
                connector.on(
                        name,
                        message -> {
                            try {
                                if (predicate.test(message)) {
                                    if (!result.complete(message)) {
                                        ZLinkStreamCleanup.closeMessage(message);
                                    }
                                } else {
                                    ZLinkStreamCleanup.closeMessage(message);
                                }
                            } catch (RuntimeException ex) {
                                ZLinkStreamCleanup.closeMessage(message);
                                result.completeExceptionally(ex);
                            }
                            return CompletableFuture.completedFuture(null);
                        });
        result.whenComplete((ignored, error) -> ZLinkStreamCleanup.close(subscription));
        return ZLinkStreamWaitFailure.asValidationFailure(
                ZLinkStreamExecutionResources.withTimeout(
                        connector, result, timeout.toMillis(), TimeUnit.MILLISECONDS),
                "No '" + name + "' message arrived within " + timeout + ".");
    }

    @Override
    public <TPayload> CompletionStage<ZLinkStreamMessage<TPayload>> submit(
            Class<TPayload> payloadType) {
        Objects.requireNonNull(payloadType, "payloadType");
        if (codec == null) {
            throw ZLinkStreamException.configurationError(
                    "typed stream payload API requires ZLinkStreamConnectorOptions.typedCodec");
        }
        CompletionStage<ZLinkStreamMessage<ZLinkStreamEncodedPayload>> source = submit();
        CompletableFuture<ZLinkStreamMessage<TPayload>> result =
                ZLinkStreamWaitFailure.withCancellation(
                        () -> source.toCompletableFuture().cancel(false));
        source.whenComplete(
                (message, error) -> {
                    if (error != null) {
                        result.completeExceptionally(error);
                        return;
                    }
                    try {
                        result.complete(decodeMessage(message, payloadType));
                    } catch (Throwable failure) {
                        result.completeExceptionally(failure);
                    } finally {
                        ZLinkStreamCleanup.closeMessage(message);
                    }
                });
        return result;
    }

    private <TPayload> ZLinkStreamMessage<TPayload> decodeMessage(
            ZLinkStreamMessage<ZLinkStreamEncodedPayload> message, Class<TPayload> payloadType) {
        return new ZLinkStreamMessage<>(
                message.packetName(),
                codec.decode(message.payload(), payloadType),
                message.metadata(),
                message.actorId());
    }
}
