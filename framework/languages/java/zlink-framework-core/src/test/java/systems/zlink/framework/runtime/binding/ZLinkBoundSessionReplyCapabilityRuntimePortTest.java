package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchInfo;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalAsyncSpotDispatchHandler;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

final class ZLinkBoundSessionReplyCapabilityRuntimePortTest {
    @Test
    void acceptedRequestRepliesThroughItsOriginalPhysicalSessionAfterRebind() throws Exception {
        RoutingId actorNodeRid = RoutingId.from("reply-capability-actor");
        RoutingId sessionNodeRid = RoutingId.from("reply-capability-session");
        RoutingId sessionRid = RoutingId.from("reply-capability-client");
        String endpoint = "inproc://jvm-reply-capability-" + System.nanoTime();
        CompletableFuture<List<ZLinkBackendActorReceived>> accepted = new CompletableFuture<>();
        CompletableFuture<String> originalReply = new CompletableFuture<>();
        CompletableFuture<Void> acceptedHandling = new CompletableFuture<>();
        CopyOnWriteArrayList<String> replacementReplies = new CopyOnWriteArrayList<>();

        try (var context = Zlink.createContext();
                var actorNode = new ZLinkJavaRawMeshNode(context, "mesh");
                var sessionNode = new ZLinkJavaRawMeshNode(context, "mesh");
                var originalSession =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                sessionNode,
                                (rid, parts, flags) -> {
                                    assertEquals(sessionRid, rid);
                                    originalReply.complete(frameBody(parts));
                                    return true;
                                });
                var replacementSession =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                sessionNode,
                                (rid, parts, flags) -> {
                                    assertEquals(sessionRid, rid);
                                    replacementReplies.add(frameBody(parts));
                                    return true;
                                })) {
            actorNode.setRoutingId(actorNodeRid);
            actorNode.setBind(endpoint);
            sessionNode.setRoutingId(sessionNodeRid);
            sessionNode.setBind("inproc://jvm-reply-capability-session-" + System.nanoTime());
            actorNode.start();
            sessionNode.start();
            actorNode.setPeerAuthorityResolver(
                    (meshName, candidateRid, candidateGeneration) ->
                            CompletableFuture.completedFuture(
                                    Optional.of(
                                            new ZLinkInternalMeshNode.PeerAuthorityFence(
                                                    candidateRid,
                                                    candidateGeneration,
                                                    "session-owner",
                                                    1))));
            sessionNode.connectPeer(endpoint, actorNodeRid);
            awaitAdmitted(sessionNode);

            ZLinkBackendSpot entry = actorNode.spotNode().entrySpot();
            entry.onDispatchEvent(
                    new ZLinkInternalAsyncSpotDispatchHandler() {
                        @Override
                        public CompletionStage<Void> handleAsync(
                                ZLinkBackendSpotDispatchInfo info) {
                            if (info.event() == ZLinkBackendSpotDispatchEvent.ACTOR_READABLE) {
                                accepted.complete(List.copyOf(info.actorMessages()));
                                // Spec 01-execution/02-handler-turn-and-execution-gate.ko.md:94 and
                                // 01-execution/08-messaging-hot-path.ko.md:216 keep the dispatch
                                // terminal after its reply operation.
                                return acceptedHandling;
                            }
                            return CompletableFuture.completedFuture(null);
                        }
                    });
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = actorNode.spotNode().createActor("reply-capability-actor", create);
            }
            actorNode
                    .spotNode()
                    .rememberActorAuthority(actor, 73, 1, actorNode.lifecycleGeneration());
            sessionNode
                    .spotNode()
                    .rememberActorAuthority(actor, 73, 1, actorNode.lifecycleGeneration());

            originalSession.startSessionService();
            replacementSession.startSessionService();
            originalSession
                    .bindActor(sessionRid, actor, 1, 1)
                    .submit(Duration.ofSeconds(1))
                    .toCompletableFuture()
                    .get(1, TimeUnit.SECONDS);
            originalSession.publishBoundActor(sessionRid, actor.actorId());
            long originalBinding =
                    originalSession.boundActorBindingGeneration(sessionRid, actor.actorId());
            ZLinkStreamHeader requestHeader =
                    new ZLinkStreamHeader("BoundRequest", Map.of(), Optional.of(91L));
            try (Message encodedHeader =
                            Message.from(ZLinkStreamHeaderCodec.encode(requestHeader));
                    Message payload = Message.from("request")) {
                assertTrue(
                        ((ZLinkJavaRawSpotNode) sessionNode.spotNode())
                                .forwardBoundStreamSession(
                                        actor,
                                        sessionRid,
                                        originalBinding,
                                        1,
                                        originalSession,
                                        requestHeader,
                                        List.of(encodedHeader, payload)));
            }

            List<ZLinkBackendActorReceived> frames = accepted.get(1, TimeUnit.SECONDS);
            replacementSession
                    .bindActor(sessionRid, actor, 2, 1)
                    .submit(Duration.ofSeconds(1))
                    .toCompletableFuture()
                    .get(1, TimeUnit.SECONDS);
            replacementSession.publishBoundActor(sessionRid, actor.actorId());
            assertTrue(
                    replacementSession.boundActorBindingGeneration(sessionRid, actor.actorId())
                            > originalBinding);

            ZLinkBackendActorReceived capability = frames.getFirst();
            byte[] replyFrame =
                    ZLinkStreamFrameCodec.encode(
                            ZLinkStreamMessageKind.RESPONSE,
                            ZLinkStreamCodec.RAW,
                            Optional.of(91L),
                            "",
                            "original-reply".getBytes(StandardCharsets.UTF_8));
            try (Message reply = Message.from(replyFrame)) {
                actorNode
                        .spotNode()
                        .replyActorNoBind(
                                capability.actor(),
                                capability.sourceNodeRid(),
                                capability.sourceSessionRid(),
                                capability.requestId(),
                                capability.flags(),
                                List.of(reply));
            } finally {
                frames.forEach(ZLinkBackendActorReceived::close);
                acceptedHandling.complete(null);
            }

            assertEquals("original-reply", originalReply.get(1, TimeUnit.SECONDS));
            Thread.sleep(25);
            assertFalse(replacementReplies.contains("original-reply"));
        }
    }

    private static String frameBody(List<Message> parts) {
        byte[] body =
                ZLinkStreamFrameCodec.tryDecode(parts.getLast().toByteArray()).orElseThrow().body();
        return new String(body, StandardCharsets.UTF_8);
    }

    private static void awaitAdmitted(ZLinkJavaRawMeshNode node) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
        while (node.peers().stream()
                        .noneMatch(
                                peer ->
                                        peer.state()
                                                == systems.zlink.framework.runtime.internal.binding
                                                        .spot.MeshPeerState.ADMITTED)
                && System.nanoTime() < deadline) {
            Thread.sleep(1);
        }
        assertTrue(
                node.peers().stream()
                        .anyMatch(
                                peer ->
                                        peer.state()
                                                == systems.zlink.framework.runtime.internal.binding
                                                        .spot.MeshPeerState.ADMITTED));
    }
}
