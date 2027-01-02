package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestReporter;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.actors.ZLinkActorManager;
import systems.zlink.framework.actors.ZLinkActorRelocationAdapter;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.handlers.ZLinkSpotActorRequest;
import systems.zlink.framework.handlers.ZLinkSpotActorSend;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntimeTestAccess;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkStreamError;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.io.DataInputStream;
import java.net.Socket;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkActorMultiMeshTest {
    private static final AtomicReference<CompletableFuture<Void>> ROOM_JOINED =
            new AtomicReference<>();
    private static final AtomicReference<String> ROOM_JOINED_ACTOR_ID = new AtomicReference<>();
    private static final AtomicReference<CompletableFuture<Void>> ROOM_JOIN_ATTEMPTED =
            new AtomicReference<>();
    private static final AtomicReference<String> ROOM_JOIN_ATTEMPTED_ACTOR_ID =
            new AtomicReference<>();
    private static final AtomicReference<CompletableFuture<ZLinkSessionContext>> SESSION_CONNECTED =
            new AtomicReference<>();
    private static final AtomicReference<CompletableFuture<Void>> SESSION_DISCONNECTED =
            new AtomicReference<>();
    private static final ConcurrentHashMap<String, AtomicInteger> DISCONNECT_COUNTS =
            new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, CompletableFuture<Void>>
            DISCONNECT_NOTIFICATIONS = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, CompletableFuture<ZLinkActorJoinCompletion>>
            JOIN_COMPLETIONS = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, CompletableFuture<Void>> PING_ATTEMPTS =
            new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, CompletableFuture<Reply>> PING_REPLIES =
            new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, ZLinkActorManager> DESTROY_MANAGERS =
            new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, CompletableFuture<Void>> RELAY_RECEIVED =
            new ConcurrentHashMap<>();
    private static final AtomicReference<CompletableFuture<EntryObservation>> ENTRY_JOINED =
            new AtomicReference<>();
    private static final AtomicReference<String> ENTRY_JOINED_ACTOR_ID = new AtomicReference<>();
    private static final ConcurrentHashMap<RoutingId, CompletableFuture<String>> SESSION_REPLACED =
            new ConcurrentHashMap<>();

    @Test
    void explicitMeshOwnsCreationRequestsAndDestruction() throws Exception {
        try (var host = start("first", "second")) {
            var manager = host.actorManager();
            var result = await(manager.create("a", "second").inMesh("second").submit());
            var second = assertInstanceOf(ZLinkActorCreateResult.Created.class, result).actor();
            assertEquals("second", second.meshName());
            assertEquals(RoutingId.from("node-second"), second.nodeRid());
            assertStoredMesh(host, "a", "second");
            assertEquals(second, await(manager.find("a")).orElseThrow());
            var existing = await(manager.getOrCreate("a", "second").inMesh("second").submit());
            assertEquals(new ZLinkActorCreateResult.Existing(second), existing);
            var another = await(manager.getOrCreate("b", "second").inMesh("second").submit());
            var created = assertInstanceOf(ZLinkActorCreateResult.Created.class, another);
            assertEquals("second", created.actor().meshName());
            assertStoredMesh(host, "b", "second");
            var first = await(manager.create("c", "first").inMesh("first").submit());
            var primary = assertInstanceOf(ZLinkActorCreateResult.Created.class, first);
            assertEquals("first", primary.actor().meshName());
            assertStoredMesh(host, "c", "first");

            var expected = new Reply("second", second.nodeRid().toString());
            assertEquals(expected, await(request(host, "a")));
            var reply = await(request(host, "c"));
            assertEquals("first", reply.meshName());
            assertEquals(primary.actor().nodeRid().toString(), reply.entryNode());
            assertTrue(await(manager.destroy(second)));
            assertTrue(await(manager.find("a")).isEmpty());
            assertEquals(expected, await(request(host, "b")));
        }
    }

    @Test
    void unknownMeshNeverFallsBackToPrimaryMeshNode() throws Exception {
        try (var host = start("first", "second")) {
            var manager = host.actorManager();
            assertThrows(
                    Exception.class,
                    () -> await(manager.create("missing-a", "first").inMesh("missing").submit()));
            assertThrows(
                    Exception.class,
                    () -> await(manager.create("unspecified-a", "first").submit()));
            assertTrue(await(manager.find("missing-a")).isEmpty());
            assertTrue(await(manager.find("unspecified-a")).isEmpty());
        }
    }

    @Test
    void sessionOwnerFenceGovernsConnectionClose() throws Exception {
        var store = new ZLinkInMemoryLocationRepository();
        var connected = new CompletableFuture<ZLinkSessionContext>();
        SESSION_CONNECTED.set(connected);
        try (var source = startPeer(store, "source-node", true);
                var target = startPeer(store, "target-node", true)) {
            var actor =
                    assertInstanceOf(
                                    ZLinkActorCreateResult.Created.class,
                                    await(
                                            target.actorManager()
                                                    .create("fenced-session", "second-allowed")
                                                    .inMesh("second")
                                                    .submit()))
                            .actor();
            var endpoint =
                    java.net.URI.create(
                            source.listenerStatus(
                                            ZLinkListenerKind.STREAM,
                                            "actor-multi-mesh-source-node")
                                    .endpoint());
            var owner = ZLinkFrameworkRuntimeTestAccess.meshNode(source, "second");
            var node = ZLinkFrameworkRuntimeTestAccess.meshNode(target, "second").spotNode();
            var ref = ZLinkActorRuntimeTestAccess.actorRef(target.actors(), actor.actorId());
            try (var client = new Socket(endpoint.getHost(), endpoint.getPort())) {
                client.setSoTimeout(5000);
                var session = await(connected);
                var bindings =
                        source.sessionActors(
                                "actor-multi-mesh-source-node", session.routingId().orElseThrow());
                await(bindings.bind(actor));
                assertBindingControls(client);
                var route = node.boundSessionRoute(ref).orElseThrow();
                var current = owner.localSessionOwner().orElseThrow();
                assertEquals(current.ownerId(), route.sessionOwnerId());
                var changed =
                        new ZLinkInternalMeshNode.PeerAuthorityFence(
                                current.sourceNodeRid(),
                                current.sourceNodeGeneration(),
                                current.ownerId() + "-next",
                                current.ownerLeaseGeneration());
                owner.clearLocalOwnerFence();
                owner.confirmLocalOwnerFence(changed);
                try {
                    assertEquals(changed, owner.localSessionOwner().orElseThrow());
                    assertFailure(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            node.closeActorBoundSessionAsync(ref, Duration.ofSeconds(5)));
                    assertEquals(route, node.boundSessionRoute(ref).orElseThrow());
                    assertTrue(await(target.actorManager().destroy(actor)));
                    await(
                            ZLinkActorRuntimeTestAccess.awaitTeardown(
                                    target.actors(), actor.actorId()));
                    assertTrue(node.boundSessionRoute(ref).isEmpty());
                    assertEquals(changed, owner.localSessionOwner().orElseThrow());
                } finally {
                    owner.clearLocalOwnerFence();
                    owner.confirmLocalOwnerFence(current);
                }
                // Reading the next binding's controls proves the original connection is live.
                var next =
                        assertInstanceOf(
                                        ZLinkActorCreateResult.Created.class,
                                        await(
                                                target.actorManager()
                                                        .create(
                                                                "next-session-actor",
                                                                "second-allowed")
                                                        .inMesh("second")
                                                        .submit()))
                                .actor();
                await(bindings.bind(next));
                assertBindingControls(client);
            }
        } finally {
            SESSION_CONNECTED.compareAndSet(connected, null);
        }
    }

    @Test
    void localSessionBindingEndsWithActor() throws Exception {
        assertSessionBindingEndsWithActor(false);
    }

    @Test
    void remoteSessionBindingEndsWithActor() throws Exception {
        assertSessionBindingEndsWithActor(true);
    }

    private static void assertSessionBindingEndsWithActor(boolean remote) throws Exception {
        var store = new ZLinkInMemoryLocationRepository();
        String id = remote ? "remote-session-end" : "local-session-end";
        var connected = new CompletableFuture<ZLinkSessionContext>();
        var disconnected = new CompletableFuture<Void>();
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Reply>();
        var notifications = new AtomicInteger();
        SESSION_CONNECTED.set(connected);
        SESSION_DISCONNECTED.set(disconnected);
        PING_ATTEMPTS.put(id, entered);
        PING_REPLIES.put(id, release);
        DISCONNECT_COUNTS.put(id, notifications);
        try (var source = startPeer(store, "source-node", true);
                var target = remote ? startPeer(store, "target-node", true) : null) {
            var owner = remote ? target : source;
            var actor =
                    assertInstanceOf(
                                    ZLinkActorCreateResult.Created.class,
                                    await(
                                            owner.actorManager()
                                                    .create(id, "second-allowed")
                                                    .inMesh("second")
                                                    .submit()))
                            .actor();
            var endpoint =
                    java.net.URI.create(
                            source.listenerStatus(
                                            ZLinkListenerKind.STREAM,
                                            "actor-multi-mesh-source-node")
                                    .endpoint());
            var node = ZLinkFrameworkRuntimeTestAccess.meshNode(owner, "second").spotNode();
            var ref = ZLinkActorRuntimeTestAccess.actorRef(owner.actors(), id);
            try (var client = new Socket(endpoint.getHost(), endpoint.getPort())) {
                var session = await(connected);
                await(
                        source.sessionActors(
                                        "actor-multi-mesh-source-node",
                                        session.routingId().orElseThrow())
                                .bind(actor));
                assertTrue(node.boundSessionRoute(ref).isPresent());
                var turn = request(owner, id);
                try {
                    await(entered);
                    assertTrue(await(owner.actorManager().destroy(actor)));
                    client.close();
                    await(disconnected);
                } finally {
                    release.complete(new Reply("second", actor.nodeRid().toString()));
                }
                await(turn);
                await(ZLinkActorRuntimeTestAccess.awaitTeardown(owner.actors(), id));
                awaitActorAuthorityRemoval(store, id);
                assertTrue(node.boundSessionRoute(ref).isEmpty());
                assertEquals(0, notifications.get());
            }
        } finally {
            SESSION_CONNECTED.compareAndSet(connected, null);
            SESSION_DISCONNECTED.compareAndSet(disconnected, null);
            PING_ATTEMPTS.remove(id);
            PING_REPLIES.remove(id);
            DISCONNECT_COUNTS.remove(id);
        }
    }

    @Test
    void secondMeshWithSameRidOwnsActorCreation() throws Exception {
        var connected = new CompletableFuture<ZLinkSessionContext>();
        var relayReceived = new CompletableFuture<Void>();
        SESSION_CONNECTED.set(connected);
        RELAY_RECEIVED.put("shared-rid-actor", relayReceived);
        try (var host = startWithSharedRid("first", "second")) {
            var created =
                    assertInstanceOf(
                            ZLinkActorCreateResult.Created.class,
                            await(
                                    host.actorManager()
                                            .create("shared-rid-actor", "second")
                                            .inMesh("second")
                                            .submit()));
            assertEquals("second", created.actor().meshName());
            assertEquals(RoutingId.from("shared-node"), created.actor().nodeRid());

            var endpoint =
                    java.net.URI.create(
                            host.listenerStatus(ZLinkListenerKind.STREAM, "multi-mesh-stream")
                                    .endpoint());
            try (var client = new java.net.Socket(endpoint.getHost(), endpoint.getPort())) {
                client.setSoTimeout(5_000);
                var session = connected.get(5, TimeUnit.SECONDS);
                var sessionActors =
                        host.sessionActors("multi-mesh-stream", session.routingId().orElseThrow());
                var bound = await(sessionActors.bind(created.actor()));
                assertEquals("second", bound.ref().meshName());

                await(
                        host.actorClient()
                                .sendToActor("shared-rid-actor", new RelayProbe("shared-rid-actor"))
                                .submit());
                relayReceived.get(5, TimeUnit.SECONDS);
                var pushed = readStreamFrame(client, RelayProbe.class.getSimpleName());
                assertEquals(
                        RelayProbe.class.getSimpleName(),
                        ZLinkStreamHeaderCodec.decodeOrPlain(pushed.header()).name());

                assertTrue(await(host.actorManager().destroy(created.actor())));
            }
        } finally {
            SESSION_CONNECTED.compareAndSet(connected, null);
            RELAY_RECEIVED.remove("shared-rid-actor", relayReceived);
        }
    }

    @Test
    void missingAndAmbiguousMeshesFailBeforePlacement() throws Exception {
        try (var host = start("first", "second")) {
            var manager = host.actorManager();
            assertFailure(
                    ZLinkFrameworkErrorKind.NOT_FOUND,
                    manager.create("missing", "first").inMesh("unknown").submit());
            assertFailure(
                    ZLinkFrameworkErrorKind.NOT_FOUND,
                    manager.create("plain", "first").inMesh("plain").submit());
            assertFailure(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    manager.getOrCreate("ambiguous", "second").submit());
        }
    }

    @Test
    void routeOnlyMeshCannotHostActors() throws Exception {
        try (var host = start()) {
            var manager = host.actorManager();
            assertFailure(
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED,
                    manager.create("no-object", "player").submit());
            assertFailure(
                    ZLinkFrameworkErrorKind.NOT_FOUND,
                    manager.create("plain", "player").inMesh("plain").submit());
        }
    }

    @Test
    void soleObjectMeshIsImplicit() throws Exception {
        try (var host = start("only")) {
            var result = await(host.actorManager().create("single", "only").submit());
            var created = assertInstanceOf(ZLinkActorCreateResult.Created.class, result);
            assertEquals("only", created.actor().meshName());
        }
    }

    @Test
    void secondMeshLocalSpotJoinStoresActorRefWithItsMesh() throws Exception {
        try (var host = start("first", "second")) {
            ROOM_JOINED.set(new CompletableFuture<>());
            ROOM_JOINED_ACTOR_ID.set("second-actor");
            await(host.actorManager().create("second-actor", "second").inMesh("second").submit());
            await(host.spotManager().getOrCreate("second-room", "room").inMesh("second").submit());

            await(request(host, "second-actor", new JoinRoom("second-room")));
            await(ROOM_JOINED.get());

            assertEquals(
                    "second",
                    await(host.actorManager().find("second-actor")).orElseThrow().meshName());
            assertStoredMesh(host, "second-actor", "second");
        }
    }

    @Test
    void secondMeshActorSessionBindingKeepsItsMeshName() throws Exception {
        var connected = new CompletableFuture<ZLinkSessionContext>();
        SESSION_CONNECTED.set(connected);
        try (var host = start("first", "second")) {
            var created =
                    assertInstanceOf(
                            ZLinkActorCreateResult.Created.class,
                            await(
                                    host.actorManager()
                                            .create("session-actor", "second")
                                            .inMesh("second")
                                            .submit()));
            var endpoint =
                    java.net.URI.create(
                            host.listenerStatus(ZLinkListenerKind.STREAM, "multi-mesh-stream")
                                    .endpoint());
            try (var client = new java.net.Socket(endpoint.getHost(), endpoint.getPort())) {
                var session = connected.get(5, TimeUnit.SECONDS);
                var sessionActors =
                        host.sessionActors("multi-mesh-stream", session.routingId().orElseThrow());

                var bound = await(sessionActors.bind(created.actor()));

                assertEquals("second", bound.ref().meshName());
            }
        } finally {
            SESSION_CONNECTED.compareAndSet(connected, null);
        }
    }

    @Test
    void routedActorRequestFailsWhenOnlyItsMeshNodeCloses(TestReporter reporter) throws Exception {
        var store = new ZLinkInMemoryLocationRepository();
        var handlerReached = new CompletableFuture<Void>();
        var heldReply = new CompletableFuture<Reply>();
        PING_ATTEMPTS.put("held-second-actor", handlerReached);
        PING_REPLIES.put("held-second-actor", heldReply);
        try (var source = startPeer(store, "source-node");
                var target = startPeer(store, "target-node")) {
            await(
                    target.actorManager()
                            .create("held-second-actor", "second-allowed")
                            .inMesh("second")
                            .submit());

            var request =
                    source.actorClient()
                            .requestToActor("held-second-actor", new Ping("held-second-actor"))
                            .timeout(Duration.ofSeconds(30))
                            .submit(Reply.class)
                            .toCompletableFuture();
            handlerReached.get(5, TimeUnit.SECONDS);

            ZLinkFrameworkRuntimeTestAccess.meshNode(source, "second").close();

            try {
                var failure =
                        assertThrows(
                                ExecutionException.class, () -> request.get(5, TimeUnit.SECONDS));
                var kind =
                        assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind();
                reporter.publishEntry("request failure", kind.name());
                assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, kind);
            } finally {
                heldReply.complete(new Reply("second", "node-second"));
            }
            assertTrue(source.isReady());
            assertEquals(
                    systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState.READY,
                    ZLinkFrameworkRuntimeTestAccess.meshNode(source, "first").status().state());
        } finally {
            heldReply.complete(new Reply("second", "node-second"));
            PING_ATTEMPTS.remove("held-second-actor");
            PING_REPLIES.remove("held-second-actor");
        }
    }

    @Test
    void routedActorRequestWaitingForMeshConnectionFailsWhenThatMeshNodeCloses(
            TestReporter reporter) throws Exception {
        var store = new ZLinkInMemoryLocationRepository();
        var handlerReached = new CompletableFuture<Void>();
        PING_ATTEMPTS.put("unreachable-second-actor", handlerReached);
        try (var source = startPeer(store, "source-node");
                var target = startPeer(store, "target-node")) {
            await(
                    target.actorManager()
                            .create("unreachable-second-actor", "second-allowed")
                            .inMesh("second")
                            .submit());

            var sourceSecond = ZLinkFrameworkRuntimeTestAccess.meshNode(source, "second");
            var targetSecond = ZLinkFrameworkRuntimeTestAccess.meshNode(target, "second");
            var targetStatus = targetSecond.status();
            targetSecond.close();
            sourceSecond.markPeerConnectionNotRequired(
                    RoutingId.from("target-node-second"),
                    targetStatus.localEndpoint(),
                    targetStatus.lifecycleGeneration());
            awaitNoAdmittedPeer(sourceSecond, RoutingId.from("target-node-second"));

            var request =
                    source.actorClient()
                            .requestToActor(
                                    "unreachable-second-actor",
                                    new Ping("unreachable-second-actor"))
                            .timeout(Duration.ofSeconds(30))
                            .submit(Reply.class)
                            .toCompletableFuture();
            awaitPendingActorRequest(source);
            assertFalse(
                    request.isDone(), "request must wait for the disconnected second Mesh peer");
            assertFalse(handlerReached.isDone());

            sourceSecond.close();

            var failure =
                    assertThrows(ExecutionException.class, () -> request.get(5, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            reporter.publishEntry("request failure", failure.getCause().toString());
            assertTrue(source.isReady());
            assertEquals(
                    systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState.READY,
                    ZLinkFrameworkRuntimeTestAccess.meshNode(source, "first").status().state());
        } finally {
            PING_ATTEMPTS.remove("unreachable-second-actor");
        }
    }

    @Test
    void hostShutdownEndsSecondMeshActorRequestWaitingForConnection(TestReporter reporter)
            throws Exception {
        var store = new ZLinkInMemoryLocationRepository();
        try (var source = startPeer(store, "source-node");
                var target = startPeer(store, "target-node")) {
            await(
                    target.actorManager()
                            .create("shutdown-waiting-actor", "second-allowed")
                            .inMesh("second")
                            .submit());
            var sourceSecond = ZLinkFrameworkRuntimeTestAccess.meshNode(source, "second");
            var targetSecond = ZLinkFrameworkRuntimeTestAccess.meshNode(target, "second");
            var targetStatus = targetSecond.status();
            targetSecond.close();
            sourceSecond.markPeerConnectionNotRequired(
                    RoutingId.from("target-node-second"),
                    targetStatus.localEndpoint(),
                    targetStatus.lifecycleGeneration());
            sourceSecond.connectionIntentIds().forEach(sourceSecond::removePeerConnection);
            awaitNoAdmittedPeer(sourceSecond, RoutingId.from("target-node-second"));

            var request =
                    source.actorClient()
                            .requestToActor(
                                    "shutdown-waiting-actor", new Ping("shutdown-waiting-actor"))
                            .timeout(Duration.ofSeconds(30))
                            .submit(Reply.class)
                            .toCompletableFuture();
            awaitPendingActorRequest(source);

            source.close();

            var failure =
                    assertThrows(ExecutionException.class, () -> request.get(5, TimeUnit.SECONDS));
            var kind = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind();
            reporter.publishEntry("host shutdown request kind", kind.name());
            assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, kind);
        }
    }

    @Test
    void hostShutdownEndsSentSecondMeshActorRequest(TestReporter reporter) throws Exception {
        var store = new ZLinkInMemoryLocationRepository();
        var handlerReached = new CompletableFuture<Void>();
        var heldReply = new CompletableFuture<Reply>();
        PING_ATTEMPTS.put("shutdown-sent-actor", handlerReached);
        PING_REPLIES.put("shutdown-sent-actor", heldReply);
        try (var source = startPeer(store, "source-node");
                var target = startPeer(store, "target-node")) {
            await(
                    target.actorManager()
                            .create("shutdown-sent-actor", "second-allowed")
                            .inMesh("second")
                            .submit());
            var request =
                    source.actorClient()
                            .requestToActor("shutdown-sent-actor", new Ping("shutdown-sent-actor"))
                            .timeout(Duration.ofSeconds(30))
                            .submit(Reply.class)
                            .toCompletableFuture();
            handlerReached.get(5, TimeUnit.SECONDS);

            try {
                source.close();

                var failure =
                        assertThrows(
                                ExecutionException.class, () -> request.get(5, TimeUnit.SECONDS));
                var kind =
                        assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind();
                reporter.publishEntry("host shutdown request kind", kind.name());
                assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, kind);
            } finally {
                heldReply.complete(new Reply("second", "node-second"));
            }
        } finally {
            heldReply.complete(new Reply("second", "node-second"));
            PING_ATTEMPTS.remove("shutdown-sent-actor");
            PING_REPLIES.remove("shutdown-sent-actor");
        }
    }

    @Test
    void secondMeshActorReceivesOneDisconnectNotification() throws Exception {
        var connected = new CompletableFuture<ZLinkSessionContext>();
        var disconnected = new CompletableFuture<Void>();
        var firstNotified = new CompletableFuture<Void>();
        DISCONNECT_COUNTS.put("disconnect-first", new AtomicInteger());
        DISCONNECT_NOTIFICATIONS.put("disconnect-first", firstNotified);
        SESSION_CONNECTED.set(connected);
        SESSION_DISCONNECTED.set(disconnected);
        DISCONNECT_COUNTS.put("disconnect-second", new AtomicInteger());
        var notified = new CompletableFuture<Void>();
        DISCONNECT_NOTIFICATIONS.put("disconnect-second", notified);
        try (var host = start("first", "second")) {
            var first =
                    assertInstanceOf(
                                    ZLinkActorCreateResult.Created.class,
                                    await(
                                            host.actorManager()
                                                    .create("disconnect-first", "first")
                                                    .inMesh("first")
                                                    .submit()))
                            .actor();
            var actor =
                    assertInstanceOf(
                                    ZLinkActorCreateResult.Created.class,
                                    await(
                                            host.actorManager()
                                                    .create("disconnect-second", "second")
                                                    .inMesh("second")
                                                    .submit()))
                            .actor();
            var endpoint =
                    java.net.URI.create(
                            host.listenerStatus(ZLinkListenerKind.STREAM, "multi-mesh-stream")
                                    .endpoint());
            try (var client = new java.net.Socket(endpoint.getHost(), endpoint.getPort())) {
                var session = connected.get(5, TimeUnit.SECONDS);
                await(
                        host.sessionActors("multi-mesh-stream", session.routingId().orElseThrow())
                                .bind(actor));
                await(
                        host.sessionActors("multi-mesh-stream", session.routingId().orElseThrow())
                                .bind(first));
                client.close();
                await(firstNotified);
                notified.get(5, TimeUnit.SECONDS);
                disconnected.get(5, TimeUnit.SECONDS);
            }
            assertEquals(1, DISCONNECT_COUNTS.get("disconnect-first").get());
            assertEquals(1, DISCONNECT_COUNTS.get("disconnect-second").get());
        } finally {
            SESSION_CONNECTED.compareAndSet(connected, null);
            SESSION_DISCONNECTED.compareAndSet(disconnected, null);
            DISCONNECT_COUNTS.remove("disconnect-first");
            DISCONNECT_NOTIFICATIONS.remove("disconnect-first");
            DISCONNECT_COUNTS.remove("disconnect-second");
            DISCONNECT_NOTIFICATIONS.remove("disconnect-second");
        }
    }

    @Test
    void remoteSecondMeshBindingRoutesAcrossTheSessionOwnerMesh() throws Exception {
        var store = new ZLinkInMemoryLocationRepository();
        var firstConnected = new CompletableFuture<ZLinkSessionContext>();
        var secondConnected = new CompletableFuture<ZLinkSessionContext>();
        var secondDisconnected = new CompletableFuture<Void>();
        var replacement = new CompletableFuture<String>();
        var relayReceived = new CompletableFuture<Void>();
        var roomJoined = new CompletableFuture<Void>();
        var entryJoined = new CompletableFuture<EntryObservation>();
        SESSION_CONNECTED.set(firstConnected);
        SESSION_DISCONNECTED.set(secondDisconnected);
        RELAY_RECEIVED.put("remote-second-actor", relayReceived);
        ROOM_JOINED.set(roomJoined);
        ROOM_JOINED_ACTOR_ID.set("remote-second-actor");
        try (var source = startPeer(store, "source-node", true);
                var target = startPeer(store, "target-node", true)) {
            await(
                    target.spotManager()
                            .getOrCreate("target-room", "room")
                            .inMesh("second")
                            .submit());
            var actor =
                    assertInstanceOf(
                                    ZLinkActorCreateResult.Created.class,
                                    await(
                                            source.actorManager()
                                                    .create("remote-second-actor", "second-allowed")
                                                    .inMesh("second")
                                                    .submit()))
                            .actor();
            var endpoint =
                    java.net.URI.create(
                            source.listenerStatus(
                                            ZLinkListenerKind.STREAM,
                                            "actor-multi-mesh-source-node")
                                    .endpoint());
            try (var firstClient = new Socket(endpoint.getHost(), endpoint.getPort())) {
                var firstSession = firstConnected.get(5, TimeUnit.SECONDS);
                var firstSessionId = firstSession.routingId().orElseThrow();
                SESSION_REPLACED.put(firstSessionId, replacement);
                var firstActors =
                        source.sessionActors("actor-multi-mesh-source-node", firstSessionId);
                var firstBinding = await(firstActors.bind(actor));
                assertEquals("second", firstBinding.ref().meshName());
                assertBindingControls(firstClient);

                assertEquals(
                        new Reply("second", "source-node-shared"),
                        await(request(source, "remote-second-actor")));
                // Capture the generation before the move: after relocation the source
                // registry may already have dropped the Actor, making actorRef null.
                var sourceActorRef =
                        ZLinkActorRuntimeTestAccess.actorRef(
                                source.actors(), "remote-second-actor");
                assertNotNull(sourceActorRef);
                await(request(source, "remote-second-actor", new JoinRoom("target-room")));
                roomJoined.get(5, TimeUnit.SECONDS);
                var relocated =
                        await(source.actorManager().find("remote-second-actor")).orElseThrow();
                assertEquals("second", relocated.meshName());
                assertEquals(RoutingId.from("target-node-shared"), relocated.nodeRid());
                await(
                        ZLinkActorRuntimeTestAccess.actorJoinRelocationPort(source.actors())
                                .awaitSourceCleanup(
                                        "remote-second-actor", sourceActorRef.generation()));
                assertNull(
                        ZLinkFrameworkRuntimeTestAccess.meshNode(source, "second")
                                .spotNode()
                                .actorLookup("remote-second-actor"),
                        "the source SpotNode must not retain the relocated Actor");

                assertEquals(
                        new Reply("second", "target-node-shared"),
                        await(request(source, "remote-second-actor")));
                assertEquals(
                        new Reply("second", "target-node-shared"),
                        await(
                                source.actorClient()
                                        .requestToActor(
                                                "remote-second-actor",
                                                new RelayProbe("remote-second-actor"))
                                        .submit(Reply.class)));
                relayReceived.get(5, TimeUnit.SECONDS);
                assertEquals(
                        RelayProbe.class.getSimpleName(),
                        ZLinkStreamHeaderCodec.decodeOrPlain(
                                        readStreamFrame(
                                                        firstClient,
                                                        RelayProbe.class.getSimpleName())
                                                .header())
                                .name());

                ENTRY_JOINED.set(entryJoined);
                ENTRY_JOINED_ACTOR_ID.set("remote-second-actor");
                await(
                        source.actorClient()
                                .requestToActor("remote-second-actor", new ReturnToEntry())
                                .submit(Reply.class));
                var returned = entryJoined.get(5, TimeUnit.SECONDS);
                assertEquals("second", returned.meshName());
                // joinEntrySpot placement-selects among eligible Entry nodes, so either
                // second-mesh node may receive the Actor; pinning one node is a coin flip.
                assertTrue(
                        returned.nodeRid().equals(RoutingId.from("source-node-shared"))
                                || returned.nodeRid().equals(RoutingId.from("target-node-shared")),
                        "returned node was " + returned.nodeRid());
                var returnedActor =
                        await(source.actorManager().find("remote-second-actor")).orElseThrow();
                assertEquals("second", returnedActor.meshName());
                assertEquals(returned.nodeRid(), returnedActor.nodeRid());

                firstActors.enterRelayDispatch(
                        new ZLinkStreamHeader(
                                RelayProbe.class.getSimpleName(), Map.of(), Optional.empty()));
                try {
                    await(
                            firstBinding
                                    .relay(ZLinkMessage.of(new RelayProbe("remote-second-actor")))
                                    .toCompletableFuture());
                } finally {
                    firstActors.exitRelayDispatch();
                }
                SESSION_CONNECTED.set(secondConnected);
                try (var secondClient = new Socket(endpoint.getHost(), endpoint.getPort())) {
                    var secondSession = secondConnected.get(5, TimeUnit.SECONDS);
                    var secondActors =
                            source.sessionActors(
                                    "actor-multi-mesh-source-node",
                                    secondSession.routingId().orElseThrow());
                    var secondBinding = await(secondActors.bind(returnedActor));
                    assertEquals("second", secondBinding.ref().meshName());
                    assertBindingControls(secondClient);
                    assertEquals("remote-second-actor", replacement.get(5, TimeUnit.SECONDS));

                    var owner =
                            returned.nodeRid().equals(RoutingId.from("target-node-shared"))
                                    ? target
                                    : source;
                    DESTROY_MANAGERS.put("remote-second-actor", owner.actorManager());
                    assertEquals(
                            new Reply("second", returned.nodeRid().toString()),
                            await(
                                    source.actorClient()
                                            .requestToActor(
                                                    "remote-second-actor", new DestroyAndReply())
                                            .submit(Reply.class)));
                    DESTROY_MANAGERS.remove("remote-second-actor", owner.actorManager());
                    awaitActorAuthorityRemoval(store, "remote-second-actor");
                    secondDisconnected.get(5, TimeUnit.SECONDS);
                } finally {
                    SESSION_REPLACED.remove(firstSessionId, replacement);
                }
            }
        } finally {
            SESSION_CONNECTED.compareAndSet(secondConnected, null);
            SESSION_DISCONNECTED.compareAndSet(secondDisconnected, null);
            RELAY_RECEIVED.remove("remote-second-actor", relayReceived);
            ROOM_JOINED.set(null);
            ROOM_JOINED_ACTOR_ID.set(null);
            ENTRY_JOINED.set(null);
            ENTRY_JOINED_ACTOR_ID.set(null);
            SESSION_REPLACED.values().remove(replacement);
            DESTROY_MANAGERS.remove("remote-second-actor");
        }
    }

    @Test
    void oneSessionCanRebindTheSameActorIdAcrossMeshes() throws Exception {
        var connected = new CompletableFuture<ZLinkSessionContext>();
        var disconnected = new CompletableFuture<Void>();
        var locations = new ZLinkInMemoryLocationRepository();
        SESSION_CONNECTED.set(connected);
        SESSION_DISCONNECTED.set(disconnected);
        try (var host =
                start(
                        locations,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .hostLocationStore(locations),
                        "first",
                        "second")) {
            var first =
                    assertInstanceOf(
                                    ZLinkActorCreateResult.Created.class,
                                    await(
                                            host.actorManager()
                                                    .create("reused-actor", "first")
                                                    .inMesh("first")
                                                    .submit()))
                            .actor();
            var endpoint =
                    java.net.URI.create(
                            host.listenerStatus(ZLinkListenerKind.STREAM, "multi-mesh-stream")
                                    .endpoint());
            try (var client = new java.net.Socket(endpoint.getHost(), endpoint.getPort())) {
                client.setSoTimeout(5_000);
                var session = connected.get(5, TimeUnit.SECONDS);
                var sessionActors =
                        host.sessionActors("multi-mesh-stream", session.routingId().orElseThrow());
                var firstBinding = await(sessionActors.bind(first));
                assertEquals("first", firstBinding.ref().meshName());
                var survivor =
                        assertInstanceOf(
                                        ZLinkActorCreateResult.Created.class,
                                        await(
                                                host.actorManager()
                                                        .create("survivor-actor", "second")
                                                        .inMesh("second")
                                                        .submit()))
                                .actor();
                var survivorBinding = await(sessionActors.bind(survivor));
                var relayReceived = new CompletableFuture<Void>();
                RELAY_RECEIVED.put("survivor-actor", relayReceived);
                assertTrue(await(host.actorManager().destroy(first)));
                awaitActorAuthorityRemoval(locations, "reused-actor");
                assertSame(survivorBinding, sessionActors.find("survivor-actor").orElseThrow());
                assertTrue(await(host.actorManager().find("reused-actor")).isEmpty());
                assertEquals(
                        "$zlink.actor.unbound",
                        ZLinkStreamHeaderCodec.decodeOrPlain(
                                        readStreamFrame(client, "$zlink.actor.unbound").header())
                                .name());
                sessionActors.enterRelayDispatch(
                        new ZLinkStreamHeader(
                                RelayProbe.class.getSimpleName(), Map.of(), Optional.empty()));
                try {
                    survivorBinding
                            .relay(ZLinkMessage.of(new RelayProbe("survivor-actor")))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
                } finally {
                    sessionActors.exitRelayDispatch();
                }
                relayReceived.get(5, TimeUnit.SECONDS);
                var pushed = readStreamFrame(client, RelayProbe.class.getSimpleName());
                var pushedHeader = ZLinkStreamHeaderCodec.decodeOrPlain(pushed.header());
                assertEquals(RelayProbe.class.getSimpleName(), pushedHeader.name());
                assertTrue(pushedHeader.actorSlot().isPresent());
                assertTrue(pushed.body().length > 0);
                var second =
                        assertInstanceOf(
                                        ZLinkActorCreateResult.Created.class,
                                        await(
                                                host.actorManager()
                                                        .create("reused-actor", "second")
                                                        .inMesh("second")
                                                        .submit()))
                                .actor();

                var secondBinding = await(sessionActors.bind(second));
                assertEquals("second", secondBinding.ref().meshName());
                assertEquals(
                        "$zlink.actor.bound",
                        ZLinkStreamHeaderCodec.decodeOrPlain(
                                        readStreamFrame(client, "$zlink.actor.bound").header())
                                .name());
                assertEquals(
                        "$zlink.actor.generation",
                        ZLinkStreamHeaderCodec.decodeOrPlain(
                                        readStreamFrame(client, "$zlink.actor.generation").header())
                                .name());
                assertEquals(second, await(host.actorManager().find("reused-actor")).orElseThrow());
                assertTrue(await(host.actorManager().destroy(second)));
                awaitActorAuthorityRemoval(locations, "reused-actor");
                assertTrue(await(host.actorManager().find("reused-actor")).isEmpty());
                assertEquals(
                        "$zlink.actor.unbound",
                        ZLinkStreamHeaderCodec.decodeOrPlain(
                                        readStreamFrame(client, "$zlink.actor.unbound").header())
                                .name());
                var third =
                        assertInstanceOf(
                                        ZLinkActorCreateResult.Created.class,
                                        await(
                                                host.actorManager()
                                                        .create("reused-actor", "first")
                                                        .inMesh("first")
                                                        .submit()))
                                .actor();
                var thirdBinding = await(sessionActors.bind(third));
                assertEquals("first", thirdBinding.ref().meshName());
                assertEquals(
                        "$zlink.actor.bound",
                        ZLinkStreamHeaderCodec.decodeOrPlain(
                                        readStreamFrame(client, "$zlink.actor.bound").header())
                                .name());
                assertEquals(
                        "$zlink.actor.generation",
                        ZLinkStreamHeaderCodec.decodeOrPlain(
                                        readStreamFrame(client, "$zlink.actor.generation").header())
                                .name());
                assertFalse(disconnected.isDone(), "destroy must keep the physical Session open");
                RELAY_RECEIVED.remove("survivor-actor");
            }
        } finally {
            SESSION_CONNECTED.compareAndSet(connected, null);
            SESSION_DISCONNECTED.compareAndSet(disconnected, null);
            RELAY_RECEIVED.remove("survivor-actor");
        }
    }

    @Test
    void secondMeshRelocationPolicyAndFactoryAreSelectedForRemoteSpotJoin() throws Exception {
        var store = new ZLinkInMemoryLocationRepository();
        try (var source = startPeer(store, "source-node");
                var target = startPeer(store, "target-node")) {
            ROOM_JOINED.set(new CompletableFuture<>());
            await(
                    target.spotManager()
                            .getOrCreate("target-room", "room")
                            .inMesh("second")
                            .submit());

            var disabled =
                    assertInstanceOf(
                                    ZLinkActorCreateResult.Created.class,
                                    await(
                                            source.actorManager()
                                                    .create("disabled-actor", "second-disabled")
                                                    .inMesh("second")
                                                    .submit()))
                            .actor();
            assertStoredMesh(source, "disabled-actor", "second");
            var disabledJoin = new CompletableFuture<ZLinkActorJoinCompletion>();
            JOIN_COMPLETIONS.put("disabled-actor", disabledJoin);
            assertEquals(
                    new Reply("second", disabled.nodeRid().toString()),
                    await(request(source, "disabled-actor", new JoinRoom("target-room"))));
            var disabledCompletion =
                    assertInstanceOf(ZLinkActorJoinCompletion.Failed.class, await(disabledJoin));
            assertEquals(ZLinkFrameworkErrorKind.REJECTED, disabledCompletion.kind());
            assertEquals("second", await(request(source, "disabled-actor")).meshName());
            assertEquals(
                    disabled.nodeRid(),
                    await(
                                    source.monitoringLocationRuntimeQuery()
                                            .findActorLocation("disabled-actor"))
                            .orElseThrow()
                            .nodeRid());
            assertFalse(ROOM_JOINED.get().isDone());

            ROOM_JOINED.set(new CompletableFuture<>());
            ROOM_JOINED_ACTOR_ID.set("allowed-actor");
            var allowed =
                    assertInstanceOf(
                                    ZLinkActorCreateResult.Created.class,
                                    await(
                                            source.actorManager()
                                                    .create("allowed-actor", "second-allowed")
                                                    .inMesh("second")
                                                    .submit()))
                            .actor();
            var allowedJoin = new CompletableFuture<ZLinkActorJoinCompletion>();
            JOIN_COMPLETIONS.put("allowed-actor", allowedJoin);
            var joinAttempted = new CompletableFuture<Void>();
            ROOM_JOIN_ATTEMPTED.set(joinAttempted);
            ROOM_JOIN_ATTEMPTED_ACTOR_ID.set("allowed-actor");
            await(
                    source.actorClient()
                            .requestToActor("allowed-actor", new JoinRoom("target-room"))
                            .submit(Reply.class));
            long joinDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            awaitUntil(joinAttempted, joinDeadline, "target Room.onActorJoin");
            var allowedCompletion =
                    assertInstanceOf(
                            ZLinkActorJoinCompletion.Accepted.class,
                            awaitUntil(allowedJoin, joinDeadline, "Actor.onJoinCompleted"));
            awaitUntil(ROOM_JOINED.get(), joinDeadline, "target Room.onJoinedActor");
            assertEquals("allowed-actor", allowedCompletion.actor().actorId());

            var stored =
                    await(
                                    source.monitoringLocationRuntimeQuery()
                                            .findActorLocation("allowed-actor"))
                            .orElseThrow();
            assertEquals("second", stored.meshName());
            assertEquals(RoutingId.from("target-node-second"), stored.nodeRid());
            var relocated = await(source.actorManager().find("allowed-actor")).orElseThrow();
            assertEquals("second", relocated.meshName());
            assertEquals(stored.nodeRid(), relocated.nodeRid());
            var pingAttempted = new CompletableFuture<Void>();
            PING_ATTEMPTS.put("allowed-actor", pingAttempted);
            try {
                assertEquals(
                        new Reply("second", stored.nodeRid().toString()),
                        await(request(source, "allowed-actor")));
            } catch (TimeoutException timeout) {
                throw new AssertionError(
                        "request timed out; target Ping handler reached=" + pingAttempted.isDone(),
                        timeout);
            } finally {
                PING_ATTEMPTS.remove("allowed-actor", pingAttempted);
            }
            assertNotEquals(allowed.nodeRid(), relocated.nodeRid());
        }
        ROOM_JOIN_ATTEMPTED.set(null);
        ROOM_JOIN_ATTEMPTED_ACTOR_ID.set(null);
    }

    private static ZLinkFrameworkRuntime start(String... names) throws Exception {
        return start(new ZLinkInMemoryLocationRepository(), null, names);
    }

    private static ZLinkFrameworkRuntime startWithSharedRid(String... names) throws Exception {
        return start(new ZLinkInMemoryLocationRepository(), null, true, names);
    }

    private static ZLinkFrameworkRuntime start(
            ZLinkInMemoryLocationRepository locations,
            ZLinkFrameworkRuntimeTestAccess.Construction construction,
            String... names)
            throws Exception {
        return start(locations, construction, false, names);
    }

    private static ZLinkFrameworkRuntime start(
            ZLinkInMemoryLocationRepository locations,
            ZLinkFrameworkRuntimeTestAccess.Construction construction,
            boolean sharedRid,
            String... names)
            throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        if (names.length > 0) {
            var stream =
                    options.addStreamNode("multi-mesh-stream")
                            .bind("tcp://127.0.0.1:0")
                            .enableActorDispatch();
            stream.registerSession(MultiMeshSession.class);
        }
        for (String name : names) {
            var node = options.addRouteMesh(name);
            node.listen("tcp://127.0.0.1:0")
                    .setRoutingId(
                            sharedRid
                                    ? RoutingId.from("shared-node")
                                    : RoutingId.from("node-" + name));
            var objects = node.objects().server().addEntrySpot(Entry.class);
            if (sharedRid) {
                objects.addActorFactory(
                        name,
                        Player.class,
                        Factory.class,
                        factory -> factory.preserveStateWith(TransferAdapter.class));
            } else {
                objects.addActorFactory(
                        name, Player.class, Factory.class, factory -> factory.disableRelocation());
            }
            if (name.equals("second")) {
                node.objects()
                        .server()
                        .addActorFactory(
                                "second-only",
                                Player.class,
                                Factory.class,
                                factory -> factory.disableRelocation());
            }
            node.objects()
                    .server()
                    .addSpotFactory("room", Room.class, factory -> factory.disableRelocation());
        }
        options.addRouteMesh("plain")
                .listen("tcp://127.0.0.1:0")
                .setRoutingId(RoutingId.from("node-plain"));
        var runtime =
                construction == null
                        ? ZLinkFrameworkRuntimeTestAccess.start(options)
                        : ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                                options,
                                new ZLinkJavaBackendAdapterFactory(),
                                ZLinkHandlerActivator.reflection(),
                                null,
                                construction);
        try {
            await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
            if (names.length == 0) return runtime;
            if (!runtime.isReady()) {
                assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
            }
            assertTrue(runtime.isReady());
            return runtime;
        } catch (Exception | Error failure) {
            runtime.close();
            throw failure;
        }
    }

    private static CompletionStage<Reply> request(ZLinkFrameworkRuntime host, String actorId) {
        return host.actorClient().requestToActor(actorId, new Ping(actorId)).submit(Reply.class);
    }

    private static CompletionStage<Reply> request(
            ZLinkFrameworkRuntime host, String actorId, JoinRoom request) {
        return host.actorClient().requestToActor(actorId, request).submit(Reply.class);
    }

    private static void assertBindingControls(Socket client) throws Exception {
        assertEquals(
                "$zlink.actor.bound",
                ZLinkStreamHeaderCodec.decodeOrPlain(
                                readStreamFrame(client, "$zlink.actor.bound").header())
                        .name());
        assertEquals(
                "$zlink.actor.generation",
                ZLinkStreamHeaderCodec.decodeOrPlain(
                                readStreamFrame(client, "$zlink.actor.generation").header())
                        .name());
    }

    private static void assertFailure(ZLinkFrameworkErrorKind kind, CompletionStage<?> operation) {
        var failure = assertThrows(ExecutionException.class, () -> await(operation));
        var error = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
        assertEquals(kind, error.kind());
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private static <T> T awaitUntil(CompletableFuture<T> signal, long deadlineNanos, String phase)
            throws Exception {
        long remainingNanos = deadlineNanos - System.nanoTime();
        if (remainingNanos <= 0) {
            throw new AssertionError(phase + " did not complete before the join deadline");
        }
        try {
            return signal.get(remainingNanos, TimeUnit.NANOSECONDS);
        } catch (java.util.concurrent.TimeoutException timeout) {
            throw new AssertionError(phase + " did not complete before the join deadline", timeout);
        }
    }

    private static void awaitPendingActorRequest(ZLinkFrameworkRuntime host) {
        var operations =
                ZLinkFrameworkRuntimeTestAccess.spots(host).primaryNode().operationRegistry();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (operations.pendingCount() == 0 && System.nanoTime() < deadline) Thread.yield();
        assertTrue(operations.pendingCount() > 0, "Actor request was not registered");
    }

    private static void awaitNoAdmittedPeer(ZLinkInternalMeshNode node, RoutingId peerRid) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (node.peers().stream()
                        .anyMatch(
                                peer ->
                                        peer.routingId().equals(peerRid)
                                                && peer.state() == MeshPeerState.ADMITTED)
                && System.nanoTime() < deadline) Thread.yield();
        assertFalse(
                node.peers().stream()
                        .anyMatch(
                                peer ->
                                        peer.routingId().equals(peerRid)
                                                && peer.state() == MeshPeerState.ADMITTED),
                "target peer must be disconnected before the request waits for connection");
    }

    private static void reportNonDeadlineFailure(
            TestReporter reporter, ExecutionException failure) {
        var cause = failure.getCause();
        while ((cause instanceof ExecutionException
                        || cause instanceof java.util.concurrent.CompletionException)
                && cause.getCause() != null) {
            cause = cause.getCause();
        }
        if (reporter != null) reporter.publishEntry("request-close-error", cause.toString());
        assertFalse(cause instanceof TimeoutException);
        assertFalse(
                cause instanceof ZLinkFrameworkException frameworkFailure
                        && frameworkFailure.kind() == ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED);
    }

    private static void assertStoredMesh(
            ZLinkFrameworkRuntime host, String actorId, String meshName) throws Exception {
        assertEquals(
                meshName,
                await(host.monitoringLocationRuntimeQuery().findActorLocation(actorId))
                        .orElseThrow()
                        .meshName());
    }

    private static ZLinkStreamFrameCodec.DecodedFrame readStreamFrame(
            Socket client, String packetName) throws Exception {
        var input = new DataInputStream(client.getInputStream());
        while (true) {
            int headerLength = input.readUnsignedShort();
            int bodyLength = input.readInt();
            byte[] header = input.readNBytes(headerLength);
            byte[] body = input.readNBytes(bodyLength);
            assertEquals(headerLength, header.length);
            assertEquals(bodyLength, body.length);
            var frame = new ZLinkStreamFrameCodec.DecodedFrame(header, body);
            var decodedHeader = ZLinkStreamHeaderCodec.decodeOrPlain(header);
            if (packetName.equals(decodedHeader.name())) return frame;
            assertEquals(ZLinkStreamMessageKind.CONTROL, decodedHeader.kind());
        }
    }

    private static void awaitActorAuthorityRemoval(
            ZLinkInMemoryLocationRepository locations, String actorId) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        ZLinkAuthorityReadResult observed = null;
        while (System.nanoTime() < deadline) {
            long remaining = deadline - System.nanoTime();
            observed =
                    locations
                            .read(ZLinkAuthorityKeyCodec.actor(actorId), () -> false)
                            .toCompletableFuture()
                            .get(remaining, TimeUnit.NANOSECONDS);
            if (observed instanceof ZLinkAuthorityMissing) return;
            Thread.yield();
        }
        if (observed instanceof ZLinkAuthoritySnapshot snapshot) {
            var actor = snapshot.requireActor(actorId);
            throw new AssertionError(
                    "Actor authority remains after destroy: mesh="
                            + actor.meshName()
                            + ", generation="
                            + snapshot.objectGeneration()
                            + ", allocationState="
                            + snapshot.allocation().state()
                            + ", actorState="
                            + actor.state());
        }
        throw new AssertionError("Actor authority removal was not observed");
    }

    private static ZLinkFrameworkRuntime startPeer(
            ZLinkInMemoryLocationRepository store, String nodeId) throws Exception {
        return startPeer(store, nodeId, false);
    }

    private static ZLinkFrameworkRuntime startPeer(
            ZLinkInMemoryLocationRepository store, String nodeId, boolean sharedRid)
            throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        var stream =
                options.addStreamNode("actor-multi-mesh-" + nodeId)
                        .bind("tcp://127.0.0.1:0")
                        .enableActorDispatch();
        stream.registerSession(MultiMeshSession.class);
        for (String meshName : List.of("first", "second")) {
            var mesh = options.addRouteMesh(meshName);
            mesh.listen("tcp://127.0.0.1:0")
                    .setRoutingId(
                            RoutingId.from(
                                    sharedRid ? nodeId + "-shared" : nodeId + "-" + meshName));
            var objects = mesh.objects().server().addEntrySpot(Entry.class);
            objects.addSpotFactory("room", Room.class, factory -> factory.disableRelocation());
            if (meshName.equals("second")) {
                objects.addActorFactory(
                        "second-disabled",
                        Player.class,
                        Factory.class,
                        factory -> factory.disableRelocation());
                objects.addActorFactory(
                        "second-allowed",
                        Player.class,
                        Factory.class,
                        factory -> factory.preserveStateWith(TransferAdapter.class));
            }
        }
        var runtime = ZLinkFrameworkRuntimeTestAccess.start(options);
        try {
            await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
            if (!runtime.isReady()) {
                assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
            }
            assertTrue(runtime.isReady());
            return runtime;
        } catch (Exception | Error failure) {
            runtime.close();
            throw failure;
        }
    }

    public record Ping(String actorId) {}

    public record RelayProbe(String actorId) {}

    public record ReturnToEntry() {}

    public record DestroyAndReply() {}

    public record EntryObservation(String meshName, RoutingId nodeRid) {}

    public record MultiMeshSession(ZLinkSessionContext context) implements ZLinkSession {
        @Override
        public CompletionStage<Void> onConnected() {
            var connected = SESSION_CONNECTED.get();
            if (connected != null) connected.complete(context);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDisconnected() {
            var disconnected = SESSION_DISCONNECTED.get();
            if (disconnected != null) disconnected.complete(null);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onActorBindingReplaced(String actorId) {
            context.routingId()
                    .map(SESSION_REPLACED::get)
                    .ifPresent(signal -> signal.complete(actorId));
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onError(ZLinkStreamError error) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDispatch(
                systems.zlink.framework.streams.ZLinkSessionDispatchContext dispatch,
                ZLinkMessage payload) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public record JoinRoom(String spotId) {}

    public record Reply(String meshName, String entryNode) {}

    public record Player(ZLinkActorContext context) implements ZLinkActor {
        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion completion) {
            var joined = JOIN_COMPLETIONS.get(context.actorId());
            if (joined != null) joined.complete(completion);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Factory implements ZLinkActorFactory {
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public static final class TransferAdapter implements ZLinkActorRelocationAdapter<Player> {
        public CompletionStage<byte[]> capture(
                Player actor,
                systems.zlink.framework.actors.ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(new byte[0]);
        }

        public CompletionStage<Void> restore(
                Player actor,
                byte[] state,
                systems.zlink.framework.actors.ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public record Entry(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        public void configure() {
            context.handlers().addHandler(Handler.class);
        }

        public CompletionStage<Void> onJoinedActor(Player actor) {
            String actorId = actor.context().actorId();
            CompletableFuture<EntryObservation> joined = ENTRY_JOINED.get();
            if (actorId.equals(ENTRY_JOINED_ACTOR_ID.get()) && joined != null) {
                joined.complete(
                        new EntryObservation(actor.context().meshName(), context.nodeRid()));
            }
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDisconnectActor(Player actor) {
            String actorId = actor.context().actorId();
            DISCONNECT_COUNTS
                    .computeIfAbsent(actorId, ignored -> new AtomicInteger())
                    .incrementAndGet();
            CompletableFuture<Void> notified = DISCONNECT_NOTIFICATIONS.get(actorId);
            if (notified != null) notified.complete(null);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Handler {
        @ZLinkSpotActorSend
        public CompletionStage<Void> relay(
                Entry spot, Player actor, ZLinkMessageContext context, RelayProbe request) {
            CompletableFuture<Void> received = RELAY_RECEIVED.get(request.actorId());
            if (received != null) received.complete(null);
            return actor.context().boundSession().send(request).submit();
        }

        @ZLinkSpotActorRequest
        public CompletionStage<Reply> ping(
                Entry spot, Player actor, ZLinkMessageContext context, Ping request) {
            assertEquals(request.actorId(), actor.context().actorId());
            CompletableFuture<Void> attempted = PING_ATTEMPTS.get(request.actorId());
            if (attempted != null) attempted.complete(null);
            CompletableFuture<Reply> held = PING_REPLIES.get(request.actorId());
            if (held != null) return held;
            return CompletableFuture.completedFuture(
                    new Reply(actor.context().meshName(), spot.context().nodeRid().toString()));
        }

        @ZLinkSpotActorRequest
        public CompletionStage<Reply> destroyAndReply(
                Entry spot, Player actor, ZLinkMessageContext context, DestroyAndReply request) {
            ZLinkActorManager manager = DESTROY_MANAGERS.get(actor.context().actorId());
            if (manager == null) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Actor destroy manager is unavailable"));
            }
            return manager.find(actor.context().actorId())
                    .thenCompose(found -> manager.destroy(found.orElseThrow()))
                    .thenApply(
                            ignored ->
                                    new Reply(
                                            actor.context().meshName(),
                                            spot.context().nodeRid().toString()));
        }

        @ZLinkSpotActorRequest
        public CompletionStage<Reply> joinRoom(
                Entry spot, Player actor, ZLinkMessageContext context, JoinRoom request) {
            actor.context().joinSpot(request.spotId()).defer();
            return CompletableFuture.completedFuture(
                    new Reply(actor.context().meshName(), spot.context().nodeRid().toString()));
        }
    }

    public record Room(ZLinkSpotContext context) implements ZLinkSpot<Player> {
        @Override
        public void configure() {
            context.handlers().addHandler(RoomHandler.class);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            CompletableFuture<Void> attempted = ROOM_JOIN_ATTEMPTED.get();
            if (actorId.equals(ROOM_JOIN_ATTEMPTED_ACTOR_ID.get()) && attempted != null) {
                attempted.complete(null);
            }
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            CompletableFuture<Void> joined = ROOM_JOINED.get();
            if (actor.context().actorId().equals(ROOM_JOINED_ACTOR_ID.get()) && joined != null) {
                joined.complete(null);
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class RoomHandler {
        @ZLinkSpotActorRequest
        public CompletionStage<Reply> relay(
                Room spot, Player actor, ZLinkMessageContext context, RelayProbe request) {
            CompletableFuture<Void> received = RELAY_RECEIVED.get(request.actorId());
            if (received != null) received.complete(null);
            return actor.context()
                    .boundSession()
                    .send(request)
                    .submit()
                    .thenApply(
                            ignored ->
                                    new Reply(
                                            actor.context().meshName(),
                                            spot.context().nodeRid().toString()));
        }

        @ZLinkSpotActorRequest
        public CompletionStage<Reply> returnToEntry(
                Room spot, Player actor, ZLinkMessageContext context, ReturnToEntry request) {
            actor.context().joinEntrySpot().defer();
            return CompletableFuture.completedFuture(
                    new Reply(actor.context().meshName(), spot.context().nodeRid().toString()));
        }

        @ZLinkSpotActorRequest
        public CompletionStage<Reply> ping(
                Room spot, Player actor, ZLinkMessageContext context, Ping request) {
            assertEquals(request.actorId(), actor.context().actorId());
            CompletableFuture<Void> attempted = PING_ATTEMPTS.get(request.actorId());
            if (attempted != null) attempted.complete(null);
            return CompletableFuture.completedFuture(
                    new Reply(actor.context().meshName(), spot.context().nodeRid().toString()));
        }
    }
}
