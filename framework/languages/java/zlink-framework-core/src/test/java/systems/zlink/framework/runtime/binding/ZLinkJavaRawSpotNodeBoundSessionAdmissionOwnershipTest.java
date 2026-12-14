package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkJavaRawSpotNodeBoundSessionAdmissionOwnershipTest {
    @Test
    @SuppressWarnings("unchecked")
    void publicPushIsUnavailableWhenLocalBindingIsGoneAtAdmission() {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId owner = RoutingId.from("local-push-owner");
            node.setRoutingId(owner);
            var spot = node.spotNode();
            var actors =
                    new ZLinkActorRuntime(
                            spot,
                            Map.of("probe", ProbeFactory.class),
                            Duration.ofSeconds(1),
                            new ZLinkJsonMessageSerializer());
            var actor =
                    actors.getOrCreateLocalActor("retired-push", ZLinkActor.class)
                            .toCompletableFuture()
                            .join()
                            .orElseThrow();
            var ref = new ZLinkBackendActorRef(owner, "retired-push", 1);
            // Model a binding retired after local route selection, before owner admission.
            var selected =
                    (ZLinkInternalSpotNode)
                            Proxy.newProxyInstance(
                                    ZLinkInternalSpotNode.class.getClassLoader(),
                                    new Class<?>[] {ZLinkInternalSpotNode.class},
                                    (proxy, method, args) ->
                                            switch (method.getName()) {
                                                case "routingId" -> owner;
                                                case "hasRemoteActorBoundSessionRoute" -> false;
                                                case "hasLocalActorBoundSessionRoute" -> true;
                                                case "sendLocalActorBoundSessionAsync" ->
                                                        spot.sendLocalActorBoundSessionAsync(
                                                                ref, (List<Message>) args[1]);
                                                default ->
                                                        throw new AssertionError(method.getName());
                                            });
            actors.bindNativeSession(actor, selected, ref, owner, RoutingId.from("retired-session"))
                    .toCompletableFuture()
                    .join();

            var failure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    actor.context()
                                            .boundSession()
                                            .send("payload")
                                            .submit()
                                            .toCompletableFuture()
                                            .join());
            var error = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, error.kind());
            var submitFailure = assertInstanceOf(ZlinkSubmitException.class, error.getCause());
            assertEquals(SubmitResult.NOT_CONNECTED, submitFailure.getResult());
        }
    }

    @Test
    void localActorAsyncPushCarriesItsPublishedSlot() throws Exception {
        AdmissionSink sink = new AdmissionSink();
        RoutingId sessionRid = RoutingId.from("local-actor-push-session");
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh");
                var stream = new ZLinkJavaStreamSocket(context.createStreamSocket(), node, sink);
                var frame =
                        Message.from(
                                ZLinkStreamFrameCodec.encode(
                                        new ZLinkStreamHeader(
                                                ZLinkStreamMessageKind.SEND,
                                                ZLinkStreamCodec.RAW,
                                                EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                                Optional.empty(),
                                                "Push",
                                                Map.of()),
                                        new byte[] {1}))) {
            node.setRoutingId(RoutingId.from("local-actor-push-node"));
            node.setBind("inproc://local-actor-push-" + System.nanoTime());
            node.start();
            ZLinkTestSessionOwners.install(node);
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = node.spotNode().createActor("local-actor-push", create);
            }
            stream.startSessionService();
            stream.bindActor(sessionRid, actor, 11, 1)
                    .submit(Duration.ofSeconds(1))
                    .toCompletableFuture()
                    .get(1, TimeUnit.SECONDS);
            stream.publishBoundActor(sessionRid, actor.actorId());

            node.spotNode().sendLocalActorBoundSessionAsync(actor, List.of(frame));

            assertEquals(11, sink.actorSlot);
            sink.terminal.complete(null);
        }
    }

    @Test
    void boundSessionReplyDelegatesOnceToTheStreamAdmissionTerminal() throws Exception {
        AdmissionSink sink = new AdmissionSink();
        RoutingId sessionRid = RoutingId.from("bound-session-reply");
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh");
                var stream = new ZLinkJavaStreamSocket(context.createStreamSocket(), node, sink);
                var reply =
                        Message.from(
                                ZLinkStreamFrameCodec.encode(
                                        ZLinkStreamHeader.createResponse(
                                                requestHeader(41L),
                                                ZLinkStreamCodec.RAW,
                                                EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                                "BoundSessionReply",
                                                Map.of()),
                                        new byte[] {1}))) {
            ((ZLinkJavaRawSpotNode) node.spotNode())
                    .replyBoundStreamSession(
                            stream, sessionRid, 7, requestHeader(41L), List.of(reply));

            Thread.sleep(40L);
            assertAll(
                    () -> assertEquals(1, sink.asyncAttempts.get()),
                    () -> assertEquals(0, sink.syncAttempts.get()),
                    () -> assertEquals(7, sink.actorSlot),
                    () -> assertFalse(sink.terminal.isDone()));

            sink.terminal.complete(null);
            sink.terminal.get(1, TimeUnit.SECONDS);
        }
    }

    @Test
    void boundSessionErrorReplyDelegatesOnceToTheStreamAdmissionTerminal() throws Exception {
        AdmissionSink sink = new AdmissionSink();
        RoutingId sessionRid = RoutingId.from("bound-session-error-reply");
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh");
                var stream = new ZLinkJavaStreamSocket(context.createStreamSocket(), node, sink)) {
            ((ZLinkJavaRawSpotNode) node.spotNode())
                    .replyBoundStreamError(
                            stream,
                            sessionRid,
                            9,
                            requestHeader(42L),
                            new IllegalStateException("failed"));

            Thread.sleep(40L);
            assertAll(
                    () -> assertEquals(1, sink.asyncAttempts.get()),
                    () -> assertEquals(0, sink.syncAttempts.get()),
                    () -> assertEquals(9, sink.actorSlot),
                    () -> assertFalse(sink.terminal.isDone()));

            sink.terminal.complete(null);
            sink.terminal.get(1, TimeUnit.SECONDS);
        }
    }

    public static final class ProbeFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new ProbeActor(context));
        }
    }

    private record ProbeActor(ZLinkActorContext context) implements ZLinkActor {}

    private static ZLinkStreamHeader requestHeader(long requestSequence) {
        return new ZLinkStreamHeader("BoundSessionRequest", Map.of(), Optional.of(requestSequence));
    }

    private static final class AdmissionSink implements ZLinkJavaStreamSocket.BoundSessionSink {
        private final AtomicInteger syncAttempts = new AtomicInteger();
        private final AtomicInteger asyncAttempts = new AtomicInteger();
        private final CompletableFuture<Void> terminal = new CompletableFuture<>();
        private volatile int actorSlot;

        @Override
        public boolean send(RoutingId sessionRid, List<Message> parts, SendFlags flags) {
            syncAttempts.incrementAndGet();
            return false;
        }

        @Override
        public CompletionStage<Void> sendAsync(RoutingId sessionRid, List<Message> parts) {
            asyncAttempts.incrementAndGet();
            ZLinkStreamFrameCodec.DecodedFrame decoded =
                    ZLinkStreamFrameCodec.tryDecode(parts.getFirst().toByteArray()).orElseThrow();
            actorSlot =
                    ZLinkStreamHeaderCodec.decodeOrPlain(decoded.header())
                            .actorSlot()
                            .orElseThrow();
            return terminal;
        }
    }
}
