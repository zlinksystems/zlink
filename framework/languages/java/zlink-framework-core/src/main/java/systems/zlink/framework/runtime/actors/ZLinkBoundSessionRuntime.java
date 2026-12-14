package systems.zlink.framework.runtime.actors;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkBoundSessionSendCall;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.runtime.internal.backend.*;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.messaging.ZLinkPayloadEncoding;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.streams.ZLinkStreamCodec;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

final class ZLinkBoundSessionRuntime implements ZLinkSessionBoundSession {
    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(30);
    private final ZLinkBackendStreamSocket stream;
    private final ZLinkInternalSpotNode spotNode;
    private final RoutingId sessionRid;
    private final String actorId;
    private final ZLinkMessageSerializer serializer;
    private final ZLinkActorRuntime actorRuntime;
    private final ZLinkActor actor;
    private final ZLinkStreamCodec defaultCodec;
    private final ZLinkRelayMetadataPolicy metadataPolicy;
    private final ZLinkSessionActorsRuntime.ActorSlot actorSlot;
    private Consumer<ZLinkBackendActorRef> rebindListener = ignored -> {};

    ZLinkBoundSessionRuntime(
            ZLinkBackendStreamSocket stream,
            ZLinkInternalSpotNode spotNode,
            RoutingId sessionRid,
            String actorId,
            ZLinkMessageSerializer serializer,
            ZLinkActorRuntime actorRuntime,
            ZLinkActor actor,
            ZLinkSessionActorsRuntime.ActorSlot actorSlot,
            ZLinkStreamCodec defaultCodec,
            ZLinkRelayMetadataPolicy metadataPolicy) {
        this.stream = stream;
        this.spotNode = spotNode;
        this.sessionRid = sessionRid;
        this.actorId = actorId;
        this.serializer = serializer;
        this.actorRuntime = actorRuntime;
        this.actor = actor;
        this.actorSlot = actorSlot;
        this.defaultCodec = defaultCodec == null ? ZLinkStreamCodec.JSON : defaultCodec;
        this.metadataPolicy =
                metadataPolicy == null ? ZLinkRelayMetadataPolicy.EMPTY : metadataPolicy;
    }

    ZLinkInternalSpotNode spotNode() {
        return spotNode;
    }

    @Override
    public RoutingId sessionRid() {
        return sessionRid;
    }

    void setRebindListener(Consumer<ZLinkBackendActorRef> rebindListener) {
        this.rebindListener = rebindListener == null ? ignored -> {} : rebindListener;
    }

    void markNativeRebound(ZLinkBackendActorRef targetActor) {
        rebindListener.accept(targetActor);
    }

    CompletionStage<Void> rebindNativeActor(ZLinkBackendActorRef targetActor, Duration timeout) {
        if (!actorId.equals(targetActor.actorId())) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException("bound session actor id mismatch: " + actorId));
        }
        ZLinkBackendActorRef sourceActor = actorRuntime.refFor(actor);
        if (sourceActor.generation() != targetActor.generation()) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException(
                            "relocation cannot rebind bound session actor "
                                    + actorId
                                    + " from generation "
                                    + sourceActor.generation()
                                    + " to "
                                    + targetActor.generation()
                                    + "; a new actor incarnation requires an explicit bind"));
        }
        return bindActorWithRetry(stream, sessionRid, targetActor, actorSlot, timeout)
                .thenRun(() -> rebindListener.accept(targetActor));
    }

    static CompletionStage<Void> bindActorWithRetry(
            ZLinkBackendStreamSocket stream,
            RoutingId sessionRid,
            ZLinkBackendActorRef targetActor,
            Duration timeout) {
        return stream.bindActor(sessionRid, targetActor).submit(timeout);
    }

    static CompletionStage<Void> bindActorWithRetry(
            ZLinkBackendStreamSocket stream,
            RoutingId sessionRid,
            ZLinkBackendActorRef targetActor,
            ZLinkSessionActorsRuntime.ActorSlot actorSlot,
            Duration timeout) {
        return stream.bindActor(
                        sessionRid, targetActor, actorSlot.number(), actorSlot.udpGeneration())
                .submit(timeout);
    }

    static CompletionStage<Void> ignoreMissingBinding(CompletionStage<Void> stage) {
        return stage.handle(
                        (ignored, error) -> {
                            if (error == null || ZLinkActorSubmitFaults.requestNotFound(error)) {
                                return CompletableFuture.<Void>completedFuture(null);
                            }
                            return CompletableFuture.<Void>failedFuture(error);
                        })
                .thenCompose(result -> result);
    }

    @Override
    public ZLinkBoundSessionSendCall send(Object message) {
        ZLinkBoundSessionSendOptions options =
                ZLinkBoundSessionSendOptions.createForPayload(
                        serializer,
                        message,
                        ZLinkPayloadEncoding.resolvePacketName(message),
                        defaultCodec);
        ZLinkPayloadEncoding.EncodedPayload encoded =
                ZLinkPayloadEncoding.encode(serializer, message);
        return new SendCall(
                stream,
                sessionRid,
                actorRuntime,
                actor,
                encoded.payload().getFirst(),
                options,
                actorSlot,
                metadataPolicy);
    }

    @Override
    public CompletionStage<Void> disconnect() {
        return actorRuntime.closeNativeSessionBinding(actor, spotNode, DEFAULT_TIMEOUT);
    }

    @Override
    public CompletionStage<Void> disconnectForDestroy() {
        return actorRuntime.closeNativeSessionBindingForDestroy(actor, spotNode, DEFAULT_TIMEOUT);
    }

    private static final class SendCall implements ZLinkBoundSessionSendCall {
        private final ZLinkBackendStreamSocket stream;
        private final RoutingId sessionRid;
        private final ZLinkActorRuntime actorRuntime;
        private final ZLinkActor actor;
        private final Message payload;
        private ZLinkBoundSessionSendOptions options;
        private final ZLinkSessionActorsRuntime.ActorSlot actorSlot;
        private final ZLinkRelayMetadataPolicy metadataPolicy;
        private final AtomicBoolean submitGate;

        SendCall(
                ZLinkBackendStreamSocket stream,
                RoutingId sessionRid,
                ZLinkActorRuntime actorRuntime,
                ZLinkActor actor,
                Message payload,
                ZLinkBoundSessionSendOptions options,
                ZLinkSessionActorsRuntime.ActorSlot actorSlot,
                ZLinkRelayMetadataPolicy metadataPolicy,
                AtomicBoolean submitGate) {
            this.stream = stream;
            this.sessionRid = sessionRid;
            this.actorRuntime = actorRuntime;
            this.actor = actor;
            this.payload = payload;
            this.options = options;
            this.actorSlot = actorSlot;
            this.metadataPolicy = metadataPolicy;
            this.submitGate = submitGate;
        }

        SendCall(
                ZLinkBackendStreamSocket stream,
                RoutingId sessionRid,
                ZLinkActorRuntime actorRuntime,
                ZLinkActor actor,
                Message payload,
                ZLinkBoundSessionSendOptions options,
                ZLinkSessionActorsRuntime.ActorSlot actorSlot,
                ZLinkRelayMetadataPolicy metadataPolicy) {
            this(
                    stream,
                    sessionRid,
                    actorRuntime,
                    actor,
                    payload,
                    options,
                    actorSlot,
                    metadataPolicy,
                    new AtomicBoolean());
        }

        public ZLinkBoundSessionSendCall packetName(String packetName) {
            return new SendCall(
                    stream,
                    sessionRid,
                    actorRuntime,
                    actor,
                    payload,
                    options.withPacketName(packetName),
                    actorSlot,
                    metadataPolicy,
                    submitGate);
        }

        @Override
        public ZLinkBoundSessionSendCall metadata(String key, String value) {
            options = options.withMetadata(key, value);
            return this;
        }

        @Override
        public ZLinkBoundSessionSendCall unreliable(int channel) {
            options = options.withUnreliableChannel(channel);
            return this;
        }

        @Override
        public CompletionStage<Void> submit() {
            CompletionStage<Void> duplicate = ZLinkOneWayCalls.beginOneWay(submitGate);
            if (duplicate != null) {
                return duplicate;
            }
            ZLinkBoundSessionSendOptions selected = options;
            int channel = selected.unreliableChannel();
            try (ZLinkFlowContext.Scope flowScope =
                    actorRuntime != null ? actorRuntime.enterApplicationFlow() : null) {
                var authorityFailure = ZLinkActorRuntime.boundSessionAuthorityFailure(actor);
                if (authorityFailure != null) {
                    payload.close();
                    return CompletableFuture.failedFuture(authorityFailure);
                }
                ZLinkStreamHeader header = metadataPolicy.actorToSession(selected).header();
                if (actorSlot.number() != 0) {
                    header = header.withActorSlot(actorSlot.number());
                }
                Message payloadPart;
                try {
                    payloadPart = Message.from(payload);
                } finally {
                    payload.close();
                }
                CompletionStage<Void> submission;
                try {
                    submission =
                            channel < 0
                                    ? stream.sendAsync(sessionRid, header, List.of(payloadPart))
                                    : stream.sendUnreliableAsync(
                                            sessionRid,
                                            header,
                                            List.of(payloadPart),
                                            channel,
                                            actorSlot.udpGeneration());
                } catch (RuntimeException failure) {
                    payloadPart.close();
                    return CompletableFuture.failedFuture(failure);
                }
                return ZLinkOneWayCalls.adaptBoundSession(
                        submission.whenComplete((ignored, failure) -> payloadPart.close()),
                        channel);
            }
        }
    }
}
