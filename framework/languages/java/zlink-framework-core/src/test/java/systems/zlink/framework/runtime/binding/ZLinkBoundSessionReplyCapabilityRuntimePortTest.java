package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkLocationRole;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchInfo;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalAsyncSpotDispatchHandler;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectPeer;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.streams.ZLinkStreamErrorPayload;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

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

    @ParameterizedTest
    @ValueSource(strings = {"Missing", "Fail"})
    void boundErrorPrecedesPushAndCloseFromNextTurn(String packet) throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        var locationStore = new ZLinkInMemoryLocationRepository();
        var ownerRepository = new ZLinkProviderLocationRepository(locationStore);
        var sessionOwnerLease =
                (ZLinkOwnerLeaseClaimed)
                        ownerRepository
                                .claimOwnerLease("session-owner", Duration.ofHours(1))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
        options.addLocationStore(locationStore);
        var mesh = options.addRouteMesh("mesh");
        mesh.listen("tcp://127.0.0.1:0").setRoutingIdPrefix("error-actor");
        var server = mesh.objects().server();
        server.addEntrySpot(Lobby.class);
        server.addActorFactory(
                "player", Player.class, Factory.class, factory -> factory.disableRelocation());
        var order = new CopyOnWriteArrayList<String>();
        var errorPushes = new AtomicInteger();
        var streamReplies = new AtomicInteger();
        var observed = new CompletableFuture<byte[]>();
        var client = RoutingId.from("client");
        try (var host = ZLinkFrameworkRuntimeTestAccess.start(options);
                var context = Zlink.createContext();
                var owner = new ZLinkJavaRawMeshNode(context, "mesh");
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                owner,
                                (rid, parts, flags) -> {
                                    order.add("STREAM");
                                    streamReplies.incrementAndGet();
                                    observed.complete(parts.getLast().toByteArray());
                                    return true;
                                })) {
            var target =
                    (ZLinkJavaRawMeshNode) ZLinkFrameworkRuntimeTestAccess.meshNode(host, "mesh");
            host.actorManager()
                    .create("player", "player")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            var actors = ZLinkFrameworkRuntimeTestAccess.actors(host);
            var player = (Player) actors.localActor("player").orElseThrow();
            var actor = actors.currentRef(player);
            var spots = target.spotNode();
            owner.setRoutingId(RoutingId.from("session-owner"));
            owner.setBind("tcp://127.0.0.1:0");
            owner.start();
            var ownerDescriptor = sessionOwnerDescriptor(owner, sessionOwnerLease);
            var published =
                    ownerRepository
                            .updateMeshNode(ownerDescriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            assertEquals(ZLinkLocationWriteStatus.STORED, published.status());
            var storedOwnerDescriptor =
                    ownerRepository
                            .listMeshNodes("mesh", ZLinkPageRequest.firstPage())
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .items()
                            .stream()
                            .filter(row -> row.rid().equals(owner.routingId()))
                            .findFirst()
                            .orElseThrow();
            assertEquals("session-owner", storedOwnerDescriptor.ownerId());
            assertEquals(owner.lifecycleGeneration(), storedOwnerDescriptor.lifecycleGeneration());
            assertEquals(
                    sessionOwnerLease.token().leaseGeneration(),
                    storedOwnerDescriptor.leaseGeneration());
            var endpoint = host.listenerStatus(ZLinkListenerKind.ROUTE_MESH, "mesh").endpoint();
            owner.connectPeer(endpoint, actor.nodeRid());
            awaitAdmitted(owner);
            awaitAdmitted(target);
            var observedOwnerPeer =
                    ZLinkFrameworkRuntimeTestAccess.storeLocationResolvers(host)
                            .listPeers(
                                    ZLinkAutoConnectType.ROUTE_MESH,
                                    "mesh",
                                    ZLinkLocationRole.ROUTER)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .stream()
                            .filter(peer -> peer.nodeRid().equals(owner.routingId()))
                            .findFirst()
                            .orElseThrow(
                                    () ->
                                            new AssertionError(
                                                    "Session owner was absent from host listing"));
            assertEquals(owner.lifecycleGeneration(), observedOwnerPeer.generation());
            assertEquals("session-owner", observedOwnerPeer.ownerId());
            assertEquals(
                    sessionOwnerLease.token().leaseGeneration(),
                    observedOwnerPeer.ownerLeaseGeneration());
            owner.spotNode()
                    .rememberActorAuthority(
                            actor,
                            spots.actorAuthorityOwnerGeneration(actor),
                            spots.actorAuthorityOwnerLeaseGeneration(actor),
                            target.lifecycleGeneration());
            stream.startSessionService();
            stream.bindActor(client, actor, 1, 1)
                    .submit(Duration.ofSeconds(5))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            var sessionOwnerRow = autoConnectPeer(storedOwnerDescriptor);
            target.refreshSessionFences(List.of(sessionOwnerRow), ownerRepository)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertTrue(
                    actors.hasBoundSession(player),
                    "Actor context has no bound Session after bind completed: actor="
                            + actor
                            + " session="
                            + client);
            assertTrue(
                    ((ZLinkJavaRawSpotNode) target.spotNode()).boundSessionRoute(actor).isPresent(),
                    "Target Spot has no bound Session route after bind completed: actor="
                            + actor
                            + " session="
                            + client);
            stream.publishBoundActor(client, actor.actorId());
            owner.setBoundSessionSendHandler(
                    (sender, generation, command, payload, remote) -> {
                        var frames = ZLinkServiceM6AWireCodec.decodeFrameworkMultipart(payload);
                        try {
                            var frame =
                                    ZLinkStreamFrameCodec.tryDecode(frames.getFirst().toByteArray())
                                            .orElseThrow();
                            var header = ZLinkStreamHeaderCodec.decodeOrPlain(frame.header());
                            if (header.kind() == ZLinkStreamMessageKind.ERROR) {
                                errorPushes.incrementAndGet();
                            }
                        } finally {
                            frames.forEach(Message::close);
                        }
                        order.add("push");
                        return CompletableFuture.completedFuture(true);
                    });
            owner.setBoundSessionCloseHandler(
                    (command, pending) -> {
                        order.add("close");
                        return CompletableFuture.completedFuture(null);
                    });

            var header =
                    new ZLinkStreamHeader(
                            ZLinkStreamMessageKind.REQUEST,
                            ZLinkStreamCodec.JSON,
                            EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                            Optional.of(91L),
                            packet,
                            Map.of());
            var ingress = (ZLinkJavaRawSpotNode) owner.spotNode();
            var responseFailure = new AtomicReference<Throwable>();
            try (var body = Message.from("{}")) {
                var response =
                        stream.requestBoundActor(
                                        client,
                                        actor.actorId(),
                                        header,
                                        List.of(body),
                                        Duration.ofSeconds(5))
                                .handle(
                                        (parts, failure) -> {
                                            if (failure == null) {
                                                assertEquals(1, parts.size());
                                                ingress.replyBoundStreamSession(
                                                        stream, client, 1, header, parts);
                                            } else {
                                                ingress.replyBoundStreamError(
                                                        stream, client, 1, header, failure);
                                                responseFailure.set(failure);
                                            }
                                            return null;
                                        })
                                .toCompletableFuture();
                var failing =
                        packet.equals("Fail")
                                ? awaitHandlerEntry(player, packet, responseFailure)
                                : null;
                if (failing == null) {
                    awaitBoundResponse(response, packet, observed, order, responseFailure);
                }
                var next =
                        actors.submitActorDispatch(
                                actor.actorId(),
                                () -> {
                                    var session = player.context().boundSession();
                                    session.send(new Push("next")).submit();
                                    return session.disconnect();
                                });
                if (failing != null) {
                    failing.completeExceptionally(
                            new IllegalArgumentException("Fail from handler"));
                }
                awaitBoundResponse(response, packet, observed, order, responseFailure);
                try {
                    next.toCompletableFuture().get(5, TimeUnit.SECONDS);
                } catch (Exception failure) {
                    throw new AssertionError(
                            "next actor turn failed for "
                                    + packet
                                    + "; responseFailure="
                                    + responseFailure.get()
                                    + "; hasBoundSession="
                                    + actors.hasBoundSession(player),
                            failure);
                }
                var data = observed.get(5, TimeUnit.SECONDS);
                var decoded = ZLinkStreamFrameCodec.tryDecode(data).orElseThrow();
                var reply = ZLinkStreamHeaderCodec.decodeOrPlain(decoded.header());
                assertEquals(ZLinkStreamMessageKind.ERROR, reply.kind());
                assertEquals(header.requestSequence(), reply.requestSequence());
                assertEquals(0, errorPushes.get(), "request errors must use boundSessionReply(56)");
                assertEquals(1, streamReplies.get(), "request error must be submitted once");
                var error = ZLinkStreamErrorPayload.decode(decoded.body());
                assertTrue(
                        error.message()
                                .contains(failing == null ? "Missing" : "The request failed."),
                        error::message);
                assertEquals(List.of("STREAM", "push", "close"), order);
                assertTrue(observed.isDone(), "exactly one STREAM error must be submitted");
            }
        }
    }

    private static CompletableFuture<Push> awaitHandlerEntry(
            Player player, String packet, AtomicReference<Throwable> responseFailure)
            throws Exception {
        try {
            return player.entered().get(5, TimeUnit.SECONDS);
        } catch (Exception failure) {
            throw new AssertionError(
                    "handler was not entered for "
                            + packet
                            + "; responseFailure="
                            + responseFailure.get(),
                    failure);
        }
    }

    private static ZLinkMeshNodeDescriptor sessionOwnerDescriptor(
            ZLinkJavaRawMeshNode owner, ZLinkOwnerLeaseClaimed lease) {
        var capacity = new ZLinkCapacityUsage(0, 0, 0);
        return new ZLinkMeshNodeDescriptor(
                "mesh",
                owner.routingId(),
                owner.lifecycleGeneration(),
                1,
                owner.status().localEndpoint(),
                Map.of(),
                1,
                List.of(),
                ZLinkMeshNodeObjectRole.NONE,
                Optional.empty(),
                100,
                new ZLinkPlacementCapacity(capacity, capacity, List.of()),
                new ZLinkActivationConcurrency(0, 1),
                Optional.empty(),
                ZLinkFrameworkRuntimeState.SERVING,
                "test-security",
                "session-owner",
                lease.token().leaseGeneration(),
                Instant.now());
    }

    private static ZLinkAutoConnectPeer autoConnectPeer(ZLinkMeshNodeDescriptor descriptor) {
        return new ZLinkAutoConnectPeer(
                ZLinkAutoConnectType.ROUTE_MESH,
                descriptor.meshName(),
                descriptor.rid(),
                ZLinkLocationRole.ROUTER,
                descriptor.endpoint(),
                1,
                descriptor.state(),
                descriptor.lifecycleGeneration(),
                Map.of(),
                List.of(),
                descriptor.ownerId(),
                descriptor.leaseGeneration(),
                descriptor.updatedAt());
    }

    private static void awaitBoundResponse(
            CompletableFuture<?> response,
            String packet,
            CompletableFuture<byte[]> observed,
            List<String> order,
            AtomicReference<Throwable> responseFailure)
            throws Exception {
        try {
            response.get(5, TimeUnit.SECONDS);
        } catch (java.util.concurrent.TimeoutException timeout) {
            throw new AssertionError(
                    "bound "
                            + packet
                            + " response timed out; streamObserved="
                            + observed.isDone()
                            + ", streamOrder="
                            + order
                            + ", responseFailure="
                            + responseFailure.get(),
                    timeout);
        }
    }

    public record Fail() {}

    public record Push(String value) {}

    public record Player(
            ZLinkActorContext context, CompletableFuture<CompletableFuture<Push>> entered)
            implements ZLinkActor {}

    public static final class Factory implements ZLinkActorFactory {
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(
                    new Player(context, new CompletableFuture<>()));
        }
    }

    public record Lobby(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        public void configure() {
            context.handlers().addHandler(FailingHandler.class);
        }

        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class FailingHandler
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, Fail, Push> {
        public CompletionStage<Push> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, Fail request) {
            var failure = new CompletableFuture<Push>();
            actor.entered().complete(failure);
            return failure;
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
