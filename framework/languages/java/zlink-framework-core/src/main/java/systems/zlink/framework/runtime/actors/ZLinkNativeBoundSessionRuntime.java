package systems.zlink.framework.runtime.actors;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkBoundSessionSendCall;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.backend.*;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.messaging.ZLinkPayloadEncoding;
import systems.zlink.framework.streams.ZLinkStreamCodec;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;

final class ZLinkNativeBoundSessionRuntime implements ZLinkSessionBoundSession {
    private final ZLinkInternalSpotNode spotNode;
    private final ZLinkMessageSerializer serializer;
    private final ZLinkActorRuntime actorRuntime;
    private final ZLinkActor actor;
    private final RoutingId sourceNodeRid;
    private final RoutingId sourceSessionRid;
    private final Duration timeout;
    private final ZLinkStreamCodec defaultCodec;
    private final ZLinkRelayMetadataPolicy metadataPolicy;

    ZLinkNativeBoundSessionRuntime(
            ZLinkInternalSpotNode spotNode,
            ZLinkMessageSerializer serializer,
            ZLinkActorRuntime actorRuntime,
            ZLinkActor actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            Duration timeout,
            ZLinkStreamCodec defaultCodec,
            ZLinkRelayMetadataPolicy metadataPolicy) {
        this.spotNode = spotNode;
        this.serializer = serializer;
        this.actorRuntime = actorRuntime;
        this.actor = actor;
        this.sourceNodeRid = sourceNodeRid;
        this.sourceSessionRid = sourceSessionRid;
        this.timeout = timeout;
        this.defaultCodec = defaultCodec == null ? ZLinkStreamCodec.JSON : defaultCodec;
        this.metadataPolicy =
                metadataPolicy == null ? ZLinkRelayMetadataPolicy.EMPTY : metadataPolicy;
    }

    ZLinkInternalSpotNode spotNode() {
        return spotNode;
    }

    @Override
    public RoutingId sessionRid() {
        return sourceSessionRid;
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
                spotNode,
                actorRuntime,
                actor,
                sourceNodeRid,
                sourceSessionRid,
                encoded.payload(),
                options,
                metadataPolicy);
    }

    @Override
    public CompletionStage<Void> disconnect() {
        return actorRuntime.closeNativeSessionBinding(actor, spotNode, timeout);
    }

    @Override
    public CompletionStage<Void> disconnectForDestroy() {
        return actorRuntime.closeNativeSessionBindingForDestroy(actor, spotNode, timeout);
    }

    private static final class SendCall implements ZLinkBoundSessionSendCall {
        private final ZLinkInternalSpotNode spotNode;
        private final ZLinkActorRuntime actorRuntime;
        private final ZLinkActor actor;
        private final RoutingId sourceNodeRid;
        private final RoutingId sourceSessionRid;
        private final ZLinkFrameworkMultipartView payload;
        private ZLinkBoundSessionSendOptions options;
        private final ZLinkRelayMetadataPolicy metadataPolicy;
        private final AtomicBoolean submitGate;

        SendCall(
                ZLinkInternalSpotNode spotNode,
                ZLinkActorRuntime actorRuntime,
                ZLinkActor actor,
                RoutingId sourceNodeRid,
                RoutingId sourceSessionRid,
                ZLinkFrameworkMultipartView payload,
                ZLinkBoundSessionSendOptions options,
                ZLinkRelayMetadataPolicy metadataPolicy,
                AtomicBoolean submitGate) {
            this.spotNode = spotNode;
            this.actorRuntime = actorRuntime;
            this.actor = actor;
            this.sourceNodeRid = sourceNodeRid;
            this.sourceSessionRid = sourceSessionRid;
            this.payload = payload;
            this.options = options;
            this.metadataPolicy = metadataPolicy;
            this.submitGate = submitGate;
        }

        SendCall(
                ZLinkInternalSpotNode spotNode,
                ZLinkActorRuntime actorRuntime,
                ZLinkActor actor,
                RoutingId sourceNodeRid,
                RoutingId sourceSessionRid,
                ZLinkFrameworkMultipartView payload,
                ZLinkBoundSessionSendOptions options,
                ZLinkRelayMetadataPolicy metadataPolicy) {
            this(
                    spotNode,
                    actorRuntime,
                    actor,
                    sourceNodeRid,
                    sourceSessionRid,
                    payload,
                    options,
                    metadataPolicy,
                    new AtomicBoolean());
        }

        public ZLinkBoundSessionSendCall packetName(String packetName) {
            return new SendCall(
                    spotNode,
                    actorRuntime,
                    actor,
                    sourceNodeRid,
                    sourceSessionRid,
                    payload,
                    options.withPacketName(packetName),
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
            try (var flowScope = actorRuntime.enterApplicationFlow()) {
                ZLinkBackendActorRef currentActorRef;
                try {
                    currentActorRef = actorRuntime.actorRefForBoundSession(actor);
                } catch (ZLinkFrameworkException failure) {
                    payload.close();
                    return CompletableFuture.failedFuture(failure);
                }
                byte[] frameBytes;
                Message message = payload.detachFirst();
                try {
                    frameBytes = metadataPolicy.actorToSession(selected).encodeFrame(message);
                } finally {
                    message.close();
                }
                Message frame = Message.from(frameBytes);
                return submitBoundSessionFrame(
                        spotNode,
                        currentActorRef,
                        sourceNodeRid,
                        frame,
                        selected.unreliableChannel());
            }
        }
    }

    private static CompletionStage<Void> submitBoundSessionFrame(
            ZLinkInternalSpotNode spotNode,
            ZLinkBackendActorRef actorRef,
            RoutingId sourceNodeRid,
            Message frame,
            int channel) {
        if (spotNode.hasRemoteActorBoundSessionRoute(actorRef)) {
            CompletionStage<Void> submission;
            try {
                submission =
                        spotNode.sendRemoteActorBoundSession(actorRef, List.of(frame), channel);
            } catch (RuntimeException failure) {
                Message.closeAll(List.of(frame));
                return CompletableFuture.failedFuture(failure);
            }
            return ZLinkOneWayCalls.adaptBoundSession(
                    submission.whenComplete((ignored, failure) -> Message.closeAll(List.of(frame))),
                    channel);
        }
        if (!spotNode.hasLocalActorBoundSessionRoute(actorRef)
                && !spotNode.routingId().equals(sourceNodeRid)) {
            frame.close();
            return CompletableFuture.failedFuture(
                    ZLinkActorContextState.sessionNotBound(actorRef.actorId()));
        }
        CompletionStage<Void> submission;
        try {
            submission =
                    channel < 0
                            ? spotNode.sendLocalActorBoundSessionAsync(actorRef, List.of(frame))
                            : spotNode.sendLocalActorBoundSessionAsync(
                                    actorRef, List.of(frame), channel);
        } catch (RuntimeException failure) {
            frame.close();
            return CompletableFuture.failedFuture(failure);
        }
        submission.whenComplete((ignored, failure) -> frame.close());
        return ZLinkOneWayCalls.adaptBoundSession(submission, channel);
    }
}
