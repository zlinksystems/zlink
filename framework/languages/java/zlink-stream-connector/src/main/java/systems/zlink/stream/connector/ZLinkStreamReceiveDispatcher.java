package systems.zlink.stream.connector;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import systems.zlink.contracts.messaging.Message;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

final class ZLinkStreamReceiveDispatcher {
    private static final ObjectMapper ERROR_MAPPER = new ObjectMapper();
    private static final String ADMISSION_RETRY_AFTER = "$zlink.admission.retryAfterMs";
    static final String HEARTBEAT_PING_NAME = "$zlink.heartbeat.ping";
    static final String HEARTBEAT_PONG_NAME = "$zlink.heartbeat.pong";

    private final ZLinkStreamConnectorConfiguration configuration;
    private final Map<String, List<ZLinkStreamMessageHandler<ZLinkStreamEncodedPayload>>> handlers;
    private final ZLinkStreamDispatchQueue dispatchQueue;
    private final ZLinkStreamPendingRequests pendingRequests;
    private final ZLinkStreamConnectorPayloadCodec payloadCodec;
    private final Consumer<ZLinkStreamError> errorPublisher;
    private final Function<String, CompletionStage<Void>> controlSender;
    private final Consumer<ZLinkStreamCloseReason> sessionClosing;
    private final ZLinkStreamActorRegistry actors;

    ZLinkStreamReceiveDispatcher(
            ZLinkStreamConnectorConfiguration configuration,
            Map<String, List<ZLinkStreamMessageHandler<ZLinkStreamEncodedPayload>>> handlers,
            ZLinkStreamDispatchQueue dispatchQueue,
            ZLinkStreamPendingRequests pendingRequests,
            ZLinkStreamConnectorPayloadCodec payloadCodec,
            Consumer<ZLinkStreamError> errorPublisher,
            Function<String, CompletionStage<Void>> controlSender,
            Consumer<ZLinkStreamCloseReason> sessionClosing,
            ZLinkStreamActorRegistry actors) {
        this.configuration = configuration;
        this.handlers = handlers;
        this.dispatchQueue = dispatchQueue;
        this.pendingRequests = pendingRequests;
        this.payloadCodec = payloadCodec;
        this.errorPublisher = errorPublisher;
        this.controlSender = controlSender;
        this.sessionClosing = sessionClosing;
        this.actors = actors;
    }

    private final java.util.concurrent.atomic.AtomicLong unreliableDrops =
            new java.util.concurrent.atomic.AtomicLong();

    void dispatch(ZLinkStreamTransportConnection owner, byte[] encodedHeader, byte[] payload) {
        ZLinkStreamWireProtocol.Header header = ZLinkStreamWireProtocol.decodeHeader(encodedHeader);
        if (header.kind() == ZLinkStreamWireProtocol.KIND_CONTROL) {
            if (DefaultZLinkStreamConnector.traceEnabled()) {
                DefaultZLinkStreamConnector.trace(
                        () ->
                                "connector read-frame endpoint="
                                        + configuration.endpoint()
                                        + " kind="
                                        + header.kind()
                                        + " name="
                                        + header.name()
                                        + " requestSeq="
                                        + header.requestSeq()
                                        + " bytes="
                                        + payload.length
                                        + " correlation="
                                        + header.correlationId());
            }
            dispatchControl(header, payload);
            return;
        }
        if (header.unreliable() != null && !acceptUnreliable(header)) {
            return;
        }
        if (header.kind() == ZLinkStreamWireProtocol.KIND_SEND
                && (ZLinkStreamAdmissionQueue.POSITION.equals(header.name())
                        || ZLinkStreamAdmissionQueue.TICKET.equals(header.name()))) {
            pendingRequests.queue.pushed(
                    owner, header.name(), () -> payloadCodec.decode(header, payload));
            return;
        }
        long errorReceivedAt =
                header.kind() == ZLinkStreamWireProtocol.KIND_ERROR
                        ? pendingRequests.nanoTime()
                        : 0;
        byte[] decodedPayload;
        ZLinkStreamActorRegistry.DefaultActor actor;
        try {
            actor = header.actorSlot() == null ? null : actors.actor(header.actorSlot());
            if (header.kind() == ZLinkStreamWireProtocol.KIND_RESPONSE) {
                if (!completeResponse(header, payload)) {
                    pendingRequests.queue.response(
                            owner, header.requestSeq(), () -> payloadCodec.decode(header, payload));
                }
                return;
            }
            decodedPayload = payloadCodec.decode(header, payload);
        } catch (ZLinkStreamException failure) {
            if (failure.errorCode() != ZLinkStreamErrorCode.DECOMPRESSION_FAILED) {
                throw failure;
            }
            boolean pendingFailed =
                    header.requestSeq() != null
                            && pendingRequests.fail(header.requestSeq(), failure);
            if (!pendingFailed && header.kind() != ZLinkStreamWireProtocol.KIND_RESPONSE) {
                errorPublisher.accept(
                        new ZLinkStreamError(
                                ZLinkStreamErrorCode.DECOMPRESSION_FAILED,
                                failure.getMessage(),
                                failure));
            }
            return;
        }
        if (DefaultZLinkStreamConnector.traceEnabled()) {
            DefaultZLinkStreamConnector.trace(
                    () ->
                            "connector read-frame endpoint="
                                    + configuration.endpoint()
                                    + " kind="
                                    + header.kind()
                                    + " name="
                                    + header.name()
                                    + " requestSeq="
                                    + header.requestSeq()
                                    + " bytes="
                                    + decodedPayload.length
                                    + " correlation="
                                    + header.correlationId());
        }
        if (header.kind() == ZLinkStreamWireProtocol.KIND_ERROR) {
            dispatchError(owner, header, decodedPayload, errorReceivedAt);
            return;
        }
        if (header.kind() == ZLinkStreamWireProtocol.KIND_SEND
                || header.kind() == ZLinkStreamWireProtocol.KIND_REQUEST) {
            dispatchToHandlers(header, decodedPayload, actor);
        }
    }

    enum Control {
        ACTOR_BOUND,
        ACTOR_UNBOUND,
        ACTOR_GENERATION,
        SESSION_CLOSING,
        HEARTBEAT_PING,
        HEARTBEAT_PONG,
        UNKNOWN;

        static Control decode(String name) {
            if (ZLinkStreamActorRegistry.BOUND.equals(name)) return ACTOR_BOUND;
            if (ZLinkStreamActorRegistry.UNBOUND.equals(name)) return ACTOR_UNBOUND;
            if (ZLinkStreamActorRegistry.GENERATION.equals(name)) return ACTOR_GENERATION;
            if (ZLinkSessionClosingControl.NAME.equals(name)) return SESSION_CLOSING;
            if (HEARTBEAT_PING_NAME.equals(name)) return HEARTBEAT_PING;
            if (HEARTBEAT_PONG_NAME.equals(name)) return HEARTBEAT_PONG;
            return UNKNOWN;
        }
    }

    /**
     * Spec 5.6, same rule as UDP: an unreliable packet is accepted only when its binding
     * generation equals the slot's current one (0 without a slot). Anything else is dropped and
     * counted; the connection stays open.
     */
    private boolean acceptUnreliable(ZLinkStreamWireProtocol.Header header) {
        if (ZLinkStreamAdmissionQueue.POSITION.equals(header.name())
                || ZLinkStreamAdmissionQueue.TICKET.equals(header.name())) {
            unreliableDrops.incrementAndGet();
            return false;
        }
        int generation = 0;
        if (header.actorSlot() != null) {
            ZLinkStreamActorRegistry.DefaultActor actor = actors.actorOrNull(header.actorSlot());
            if (actor == null || actor.bindingGeneration() == 0) {
                unreliableDrops.incrementAndGet();
                return false;
            }
            generation = actor.bindingGeneration();
        }
        if (header.unreliable().bindingGeneration() != generation) {
            unreliableDrops.incrementAndGet();
            return false;
        }
        return true;
    }

    /** Unreliable packets dropped by the generation rule (spec 5.6). */
    long unreliableDrops() {
        return unreliableDrops.get();
    }

    private void dispatchControl(ZLinkStreamWireProtocol.Header header, byte[] payload) {
        Control control = Control.decode(header.name());
        switch (control) {
            case ACTOR_BOUND -> actors.bound(payload);
            case ACTOR_UNBOUND -> actors.unbound(payload);
            case ACTOR_GENERATION -> actors.generation(payload);
            case SESSION_CLOSING -> {
                // An invalid payload ends the receive path as a protocol violation (spec 32 §9).
                ZLinkStreamCloseReason reason = ZLinkSessionClosingControl.decode(payload);
                DefaultZLinkStreamConnector.trace(
                        () ->
                                "connector session-closing version="
                                        + ZLinkSessionClosingControl.VERSION
                                        + " reason="
                                        + reason.name().toLowerCase());
                sessionClosing.accept(reason);
            }
            case HEARTBEAT_PING -> {
                if (payload.length != 0) traceIgnoredControl(header.name(), payload.length);
                controlSender.apply(HEARTBEAT_PONG_NAME);
            }
            case HEARTBEAT_PONG -> {
                if (payload.length != 0) traceIgnoredControl(header.name(), payload.length);
            }
            case UNKNOWN -> {
                if (!header.name().startsWith("$zlink.")) {
                    throw new IllegalArgumentException("unknown control packet");
                }
                traceIgnoredControl(header.name(), payload.length);
            }
        }
    }

    private static void traceIgnoredControl(String name, int payloadLength) {
        DefaultZLinkStreamConnector.trace(
                () -> "Ignored STREAM control name=" + name + " payloadBytes=" + payloadLength);
    }

    private boolean completeResponse(ZLinkStreamWireProtocol.Header header, byte[] payload) {
        return pendingRequests.complete(
                header.requestSeq(),
                () ->
                        new ZLinkStreamEncodedPayload(
                                header.name(),
                                Message.from(payloadCodec.decode(header, payload)),
                                header.metadata(),
                                ZLinkStreamConnectorPayloadCodec.fromWireCodec(header.codec())));
    }

    private void dispatchError(
            ZLinkStreamTransportConnection owner,
            ZLinkStreamWireProtocol.Header header,
            byte[] payload,
            long receivedAt) {
        ZLinkStreamError error;
        RuntimeException requestFailure;
        try {
            JsonNode remote = ERROR_MAPPER.readTree(payload);
            JsonNode code = remote == null ? null : remote.get("code");
            JsonNode message = remote == null ? null : remote.get("message");
            if (remote == null
                    || !remote.isObject()
                    || code == null
                    || !code.isTextual()
                    || code.textValue().isBlank()
                    || message == null
                    || !message.isTextual()
                    || message.textValue().isBlank()) {
                throw new IOException("error payload requires string code and message fields");
            }
            if (header.requestSeq() != null
                    && "unavailable".equals(code.textValue())
                    && handleAdmissionError(header, receivedAt)) {
                return;
            }
            requestFailure =
                    new IllegalStateException(code.textValue() + ": " + message.textValue());
            error =
                    new ZLinkStreamError(
                            ZLinkStreamErrorCode.REMOTE_ERROR, message.textValue(), requestFailure);
        } catch (IOException ex) {
            requestFailure = new IllegalArgumentException("remote error payload is invalid", ex);
            error =
                    new ZLinkStreamError(
                            ZLinkStreamErrorCode.FRAME_DECODE_FAILED,
                            "Remote error payload is invalid.",
                            requestFailure);
        }
        var failure = new ZLinkStreamException(error);
        if (header.requestSeq() == null
                || (!pendingRequests.fail(header.requestSeq(), failure)
                        && !pendingRequests.queue.rejectResponse(
                                owner, header.requestSeq(), failure))) {
            errorPublisher.accept(error);
        }
    }

    private boolean handleAdmissionError(ZLinkStreamWireProtocol.Header header, long receivedAt) {
        String queueRequired = header.metadata().get(ZLinkStreamAdmissionQueue.REQUIRED);
        String retryAfter = header.metadata().get(ADMISSION_RETRY_AFTER);
        long sequence = header.requestSeq();
        if (queueRequired != null) {
            if (!"1".equals(queueRequired) || retryAfter != null) {
                return pendingRequests.fail(
                        sequence,
                        ZLinkStreamException.of(
                                ZLinkStreamErrorCode.FRAME_DECODE_FAILED,
                                "Invalid authentication admission metadata."));
            }
            return pendingRequests.queueRequired(sequence, receivedAt);
        }
        return retryAfter != null
                && pendingRequests.admissionRejected(sequence, retryAfter, receivedAt);
    }

    private void dispatchToHandlers(
            ZLinkStreamWireProtocol.Header header,
            byte[] payload,
            ZLinkStreamActorRegistry.DefaultActor actor) {
        //  The slot names the Actor when the packet arrives; the handlers of that
        //  Actor handle are read when the packet is dispatched.
        String actorId = actor == null ? null : actor.actorId();
        ZLinkStreamMessage<ZLinkStreamEncodedPayload> message =
                new ZLinkStreamMessage<>(
                        header.name(),
                        new ZLinkStreamEncodedPayload(
                                header.name(),
                                Message.from(payload),
                                header.metadata(),
                                ZLinkStreamConnectorPayloadCodec.fromWireCodec(header.codec())),
                        header.metadata(),
                        actorId);
        //  Spec 32 5.6, 7, 10: the connector and Actor handle handlers are the
        //  ones registered when the packet is dispatched, so one registered after
        //  it arrived takes it.
        Supplier<Supplier<CompletionStage<Void>>> selectDispatch =
                () -> {
                    List<ZLinkStreamMessageHandler<ZLinkStreamEncodedPayload>> activeRegistered =
                            List.copyOf(handlers.getOrDefault(header.name(), List.of()));
                    List<ZLinkStreamMessageHandler<ZLinkStreamEncodedPayload>>
                            activeActorRegistered = actorHandlers(actor, header.name());
                    if (activeRegistered.isEmpty() && activeActorRegistered.isEmpty()) {
                        return null;
                    }
                    return () -> {
                        invokeHandlers(activeRegistered, header, payload, actorId);
                        invokeHandlers(activeActorRegistered, header, payload, actorId);
                        message.payload().payload().close();
                        return CompletableFuture.completedFuture(null);
                    };
                };
        dispatchQueue.addMessage(
                message,
                selectDispatch,
                () ->
                        handlers.getOrDefault(header.name(), List.of()).size()
                                + actorHandlers(actor, header.name()).size(),
                configuration.dispatchMode() == ZLinkStreamDispatchMode.IMMEDIATE);
    }

    private static List<ZLinkStreamMessageHandler<ZLinkStreamEncodedPayload>> actorHandlers(
            ZLinkStreamActorRegistry.DefaultActor actor, String name) {
        if (actor == null) {
            return List.of();
        }
        return actor.handlers(name).stream()
                .filter(ZLinkStreamActorRegistry.DefaultActor.HandlerRegistration::active)
                .map(ZLinkStreamActorRegistry.DefaultActor.HandlerRegistration::handler)
                .toList();
    }

    private void invokeHandlers(
            List<ZLinkStreamMessageHandler<ZLinkStreamEncodedPayload>> registered,
            ZLinkStreamWireProtocol.Header header,
            byte[] payload,
            String actorId) {
        for (ZLinkStreamMessageHandler<ZLinkStreamEncodedPayload> handler : registered) {
            ZLinkStreamMessage<ZLinkStreamEncodedPayload> handlerMessage =
                    new ZLinkStreamMessage<>(
                            header.name(),
                            new ZLinkStreamEncodedPayload(
                                    header.name(),
                                    Message.from(payload),
                                    header.metadata(),
                                    ZLinkStreamConnectorPayloadCodec.fromWireCodec(header.codec())),
                            header.metadata(),
                            actorId);
            invokeUserCallback(() -> handler.handleAsync(handlerMessage));
        }
    }

    private CompletionStage<Void> invokeUserCallback(UserCallback callback) {
        try {
            return callback.invoke()
                    .exceptionally(
                            ex -> {
                                errorPublisher.accept(
                                        DefaultZLinkStreamConnector.userCallbackFailed(ex));
                                return null;
                            });
        } catch (Throwable ex) {
            errorPublisher.accept(DefaultZLinkStreamConnector.userCallbackFailed(ex));
            return CompletableFuture.completedFuture(null);
        }
    }

    @FunctionalInterface
    private interface UserCallback {
        CompletionStage<Void> invoke();
    }
}
