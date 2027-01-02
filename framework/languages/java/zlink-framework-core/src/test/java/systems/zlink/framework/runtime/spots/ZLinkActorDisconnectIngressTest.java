package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.runtime.actors.ZLinkActorSpotRoutePackets;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;

import java.lang.reflect.Proxy;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

final class ZLinkActorDisconnectIngressTest {
    private static final String ACTOR_ID = "player-1";
    private static final String ACTOR_TYPE = "player";
    private static final int TIMEOUT_SECONDS = 3;

    @Test
    void rejectedRemoteBoundRequestClosesCopiedHeaderMessage() throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        var objects =
                options.addRouteMesh("mesh")
                        .listen("inproc://rejected-remote-bound-request-" + UUID.randomUUID())
                        .objects()
                        .server();
        objects.addEntrySpot(Entry.class);
        objects.addActorFactory(
                ACTOR_TYPE, Player.class, Factory.class, factory -> factory.disableRelocation());
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            runtime.actorManager()
                    .create(ACTOR_ID, ACTOR_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            var actor = spots.actorSessions().localActor(ACTOR_ID).orElseThrow();
            var copiedHeader = Message.from("remote-request-header");
            var received =
                    new ZLinkBackendActorReceived(
                            spots.actorSessions().runtime().currentRef(actor),
                            RoutingId.from("remote-request-node"),
                            RoutingId.from("remote-request-session"),
                            Optional.of(1L),
                            1,
                            0,
                            copiedHeader,
                            false,
                            null,
                            null);
            try (received) {
                var header =
                        new ActorPacketFrames.Header(
                                "request",
                                Optional.of(1L),
                                0,
                                EnumSet.noneOf(
                                        systems.zlink.framework.runtime.streams
                                                .ZLinkStreamHeaderFlag.class),
                                Map.of(),
                                Optional.empty(),
                                Optional.empty(),
                                Optional.empty());
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                spots.replyActorDispatchError(
                                                "mesh",
                                                null,
                                                header,
                                                received,
                                                ACTOR_ID,
                                                new IllegalStateException("rejected"))
                                        .toCompletableFuture()
                                        .join());
                assertEquals(0, copiedHeader.refCount());
            }
        }
    }

    @Test
    void malformedHeaderDropsOnlyItsMessageAndDispatchesTheNextMessage() throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        var objects =
                options.addRouteMesh("mesh")
                        .listen("inproc://invalid-actor-batch-" + UUID.randomUUID())
                        .objects()
                        .server();
        objects.addEntrySpot(Entry.class);
        objects.addActorFactory(
                ACTOR_TYPE, Player.class, Factory.class, factory -> factory.disableRelocation());
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            runtime.actorManager()
                    .create(ACTOR_ID, ACTOR_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            var spots =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            runtime);
            var actor = spots.actorSessions().localActor(ACTOR_ID).orElseThrow();
            var entry = (Entry) spots.localActorSpotSurface(actor);
            entry.release.complete(null);
            var activation = spots.entrySpotActivationFor(entry.context().spotId());
            var ref = spots.actorSessions().runtime().currentRef(actor);
            var records =
                    new java.util.concurrent.CopyOnWriteArrayList<java.util.logging.LogRecord>();
            var logger =
                    java.util.logging.Logger.getLogger(
                            systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer.class
                                    .getName());
            var handler =
                    new java.util.logging.Handler() {
                        @Override
                        public void publish(java.util.logging.LogRecord record) {
                            records.add(record);
                        }

                        @Override
                        public void flush() {}

                        @Override
                        public void close() {}
                    };
            var headerClosed = new AtomicInteger();
            var bodyClosed = new AtomicInteger();
            systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
            logger.addHandler(handler);
            try (var invalidHeader =
                            new ZLinkBackendActorReceived(
                                    ref,
                                    ref.nodeRid(),
                                    null,
                                    Optional.empty(),
                                    0,
                                    0,
                                    Message.from("invalid-header"),
                                    true,
                                    null,
                                    null,
                                    headerClosed::incrementAndGet);
                    var invalidBody =
                            new ZLinkBackendActorReceived(
                                    ref,
                                    ref.nodeRid(),
                                    null,
                                    Optional.empty(),
                                    0,
                                    0,
                                    Message.from("invalid-body"),
                                    false,
                                    null,
                                    null,
                                    bodyClosed::incrementAndGet);
                    var validHeader =
                            new ZLinkBackendActorReceived(
                                    ref,
                                    ref.nodeRid(),
                                    null,
                                    Optional.empty(),
                                    0,
                                    0,
                                    Message.from(
                                            ZLinkStreamHeaderCodec.encode(
                                                    new ZLinkStreamHeader(
                                                            ZLinkActorSpotRoutePackets
                                                                    .SESSION_DISCONNECTED_PACKET_NAME,
                                                            Map.of(),
                                                            Optional.empty()))),
                                    true);
                    var validBody =
                            new ZLinkBackendActorReceived(
                                    ref,
                                    ref.nodeRid(),
                                    null,
                                    Optional.empty(),
                                    0,
                                    0,
                                    Message.from(identity(ref.nodeRid(), 2L, 7L)),
                                    false)) {
                activation
                        .dispatchActorMessages(
                                List.of(invalidHeader, invalidBody, validHeader, validBody))
                        .toCompletableFuture()
                        .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                assertEquals(1, entry.callbacks.get());
                assertEquals(1, headerClosed.get());
                assertEquals(1, bodyClosed.get());
                systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
                var invalidFrames =
                        records.stream()
                                .filter(
                                        record ->
                                                record.getMessage()
                                                        .contains("reason=invalid_frame"))
                                .toList();
                assertEquals(1, invalidFrames.size());
                org.junit.jupiter.api.Assertions.assertTrue(
                        invalidFrames.getFirst().getMessage().contains("action=drop"));
                org.junit.jupiter.api.Assertions.assertTrue(
                        invalidFrames.getFirst().getMessage().contains("surface=actor"));
            } finally {
                systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
                logger.removeHandler(handler);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void ingressRemainsOwnedUntilDisconnectCallbackTerminal(boolean failCallback) throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        var objects =
                options.addRouteMesh("mesh")
                        .listen("inproc://disconnect-ingress-" + UUID.randomUUID())
                        .objects()
                        .server();
        objects.addEntrySpot(Entry.class);
        objects.addActorFactory(
                ACTOR_TYPE, Player.class, Factory.class, factory -> factory.disableRelocation());
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            runtime.actorManager()
                    .create(ACTOR_ID, ACTOR_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            var spots =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            runtime);
            var actor = spots.actorSessions().localActor(ACTOR_ID).orElseThrow();
            var entry = (Entry) spots.localActorSpotSurface(actor);
            var activation = spots.entrySpotActivationFor(entry.context().spotId());
            var ref = spots.actorSessions().runtime().currentRef(actor);
            try (var header =
                            new ZLinkBackendActorReceived(
                                    ref,
                                    ref.nodeRid(),
                                    null,
                                    Optional.empty(),
                                    0,
                                    0,
                                    Message.from(
                                            ZLinkStreamHeaderCodec.encode(
                                                    new ZLinkStreamHeader(
                                                            ZLinkActorSpotRoutePackets
                                                                    .SESSION_DISCONNECTED_PACKET_NAME,
                                                            Map.of(),
                                                            Optional.empty()))),
                                    true,
                                    null,
                                    null);
                    var body =
                            new ZLinkBackendActorReceived(
                                    ref,
                                    ref.nodeRid(),
                                    null,
                                    Optional.empty(),
                                    0,
                                    0,
                                    Message.from(
                                            identity(
                                                    RoutingId.from("session-owner-node"), -1L, 7L)),
                                    false,
                                    null,
                                    null)) {
                try {
                    var dispatched =
                            activation
                                    .dispatchActorMessages(List.of(header, body))
                                    .toCompletableFuture();
                    entry.entered.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    assertFalse(
                            dispatched.isDone(),
                            "ingress terminal must follow the disconnect callback terminal");
                    if (failCallback) {
                        entry.release.completeExceptionally(
                                new IllegalStateException("callback failure"));
                    } else {
                        entry.release.complete(null);
                    }
                    dispatched.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                } finally {
                    entry.release.complete(null);
                }
            }
        }
    }

    @Test
    void canonicalDisconnectWithBodyIdentityRunsWithoutCurrentBinding() throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        var objects =
                options.addRouteMesh("mesh")
                        .listen("inproc://disconnect-canonical-" + UUID.randomUUID())
                        .objects()
                        .server();
        objects.addEntrySpot(Entry.class);
        objects.addActorFactory(
                ACTOR_TYPE, Player.class, Factory.class, factory -> factory.disableRelocation());
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            runtime.actorManager()
                    .create(ACTOR_ID, ACTOR_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            var spots =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            runtime);
            var actor = spots.actorSessions().localActor(ACTOR_ID).orElseThrow();
            var entry = (Entry) spots.localActorSpotSurface(actor);
            entry.release.complete(null);
            var activation = spots.entrySpotActivationFor(entry.context().spotId());
            var ref = spots.actorSessions().runtime().currentRef(actor);
            try (var header =
                            new ZLinkBackendActorReceived(
                                    ref,
                                    RoutingId.from("forwarder"),
                                    null,
                                    Optional.empty(),
                                    0,
                                    0,
                                    Message.from(
                                            ZLinkStreamHeaderCodec.encode(
                                                    new ZLinkStreamHeader(
                                                            ZLinkActorSpotRoutePackets
                                                                    .SESSION_DISCONNECTED_PACKET_NAME,
                                                            Map.of(),
                                                            Optional.empty()))),
                                    true,
                                    null,
                                    null);
                    var body =
                            new ZLinkBackendActorReceived(
                                    ref,
                                    RoutingId.from("forwarder"),
                                    null,
                                    Optional.empty(),
                                    0,
                                    0,
                                    Message.from(
                                            java.util.HexFormat.of()
                                                    .parseHex(
                                                            "066e6f64652d6100000000000000020000000000000007")),
                                    false,
                                    null,
                                    null)) {
                activation
                        .dispatchActorMessages(List.of(header, body))
                        .toCompletableFuture()
                        .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            }
            assertEquals(1, entry.callbacks.get());
            var warnings =
                    new java.util.concurrent.CopyOnWriteArrayList<java.util.logging.LogRecord>();
            var logger =
                    java.util.logging.Logger.getLogger(
                            systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer.class
                                    .getName());
            var handler =
                    new java.util.logging.Handler() {
                        @Override
                        public void publish(java.util.logging.LogRecord record) {
                            warnings.add(record);
                        }

                        @Override
                        public void flush() {}

                        @Override
                        public void close() {}
                    };
            systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
            logger.addHandler(handler);
            try {
                var golden =
                        new com.fasterxml.jackson.databind.ObjectMapper()
                                .readTree(
                                        ZLinkActorDisconnectIngressTest.class.getResourceAsStream(
                                                "/session-disconnected-v1.json"));
                for (var rejected : golden.path("rejected")) {
                    dispatchDisconnect(
                            activation,
                            ref,
                            java.util.HexFormat.of().parseHex(rejected.path("hex").asText()));
                }
                byte[] zeroLifecycle = identity(RoutingId.from("node-a"), 0L, 7L);
                byte[] zeroBinding = identity(RoutingId.from("node-a"), 2L, 0L);
                dispatchDisconnect(activation, ref, zeroLifecycle);
                dispatchDisconnect(activation, ref, zeroBinding);
                assertEquals(1, entry.callbacks.get());
                systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
                var malformed =
                        warnings.stream()
                                .filter(
                                        record ->
                                                record.getMessage()
                                                        .contains("reason=invalid_frame"))
                                .toList();
                assertEquals(7, malformed.size());
                for (var warning : malformed)
                    assertEquals(java.util.logging.Level.WARNING, warning.getLevel());
            } finally {
                systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
                logger.removeHandler(handler);
            }
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"false,false", "true,false", "false,true"})
    void disconnectOfAnotherBindingIsDroppedAndTheCurrentBindingRunsOnce(
            boolean failCallback, boolean rebind) throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        var objects =
                options.addRouteMesh("mesh")
                        .listen("inproc://disconnect-binding-" + UUID.randomUUID())
                        .objects()
                        .server();
        objects.addEntrySpot(Entry.class);
        objects.addActorFactory(
                ACTOR_TYPE, Player.class, Factory.class, factory -> factory.disableRelocation());
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            runtime.actorManager()
                    .create(ACTOR_ID, ACTOR_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            var spots =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            runtime);
            var actors = spots.actorSessions().runtime();
            var actor = spots.actorSessions().localActor(ACTOR_ID).orElseThrow();
            var entry = (Entry) spots.localActorSpotSurface(actor);
            var activation = spots.entrySpotActivationFor(entry.context().spotId());
            RoutingId sessionOwner = RoutingId.from("session-owner-node");
            RoutingId currentSession = RoutingId.from("current-session");
            var ref = actors.currentRef(actor);
            var binding =
                    new AtomicReference<>(
                            new ZLinkInternalSpotNode.BoundSessionRoute(
                                    sessionOwner, -1L, "session-owner", 1L, currentSession, 7L));
            var node =
                    (ZLinkInternalSpotNode)
                            Proxy.newProxyInstance(
                                    getClass().getClassLoader(),
                                    new Class<?>[] {ZLinkInternalSpotNode.class},
                                    (proxy, method, arguments) ->
                                            switch (method.getName()) {
                                                case "boundSessionRoute" ->
                                                        Optional.ofNullable(binding.get());
                                                case "routingId" -> ref.nodeRid();
                                                case "hashCode" -> System.identityHashCode(proxy);
                                                case "equals" -> proxy == arguments[0];
                                                case "toString" -> "disconnect-binding-node";
                                                case "retireDisconnectedSession" -> {
                                                    binding.compareAndSet(
                                                            (ZLinkInternalSpotNode
                                                                            .BoundSessionRoute)
                                                                    arguments[1],
                                                            null);
                                                    yield null;
                                                }
                                                case "closeActorBoundSessionAsync" -> {
                                                    binding.set(null);
                                                    yield CompletableFuture.completedFuture(null);
                                                }
                                                default ->
                                                        throw new UnsupportedOperationException(
                                                                method.getName());
                                            });
            actors.bindNativeSession(actor, node, ref, sessionOwner, currentSession)
                    .toCompletableFuture()
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

            dispatchDisconnect(activation, ref, identity(RoutingId.from("other-owner"), -1L, 7L));
            dispatchDisconnect(activation, ref, identity(sessionOwner, 2L, 7L));
            dispatchDisconnect(activation, ref, identity(sessionOwner, -1L, 8L));
            assertEquals(0, entry.callbacks.get());
            assertNotNull(binding.get());
            if (rebind) {
                var first =
                        actors.notifyDisconnected(
                                        actor,
                                        new systems.zlink.framework.runtime.actors
                                                .ZLinkSessionDisconnected(sessionOwner, -1L, 7L))
                                .toCompletableFuture();
                try {
                    entry.entered.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                    var second = RoutingId.from("second-session");
                    binding.set(
                            new ZLinkInternalSpotNode.BoundSessionRoute(
                                    sessionOwner, -1L, "session-owner", 1L, second, 8L));
                    actors.bindNativeSession(actor, node, ref, sessionOwner, second)
                            .toCompletableFuture()
                            .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                } finally {
                    entry.release.complete(null);
                }
                first.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                assertEquals(8L, binding.get().bindingGeneration());
                dispatchDisconnect(activation, ref, identity(sessionOwner, -1L, 8L));
                assertNull(binding.get());
                assertEquals(2, entry.callbacks.get());
                return;
            }
            if (failCallback) {
                entry.release.completeExceptionally(new IllegalStateException("callback failure"));
            } else {
                entry.release.complete(null);
            }
            ZLinkTargetEarlyAdmissionTest.replayFollowedDisconnect(
                    identity(sessionOwner, -1L, 7L),
                    () -> {
                        assertEquals(0, entry.callbacks.get());
                        assertNotNull(binding.get());
                    },
                    payload ->
                            org.junit.jupiter.api.Assertions.assertDoesNotThrow(
                                    () -> dispatchDisconnect(activation, ref, payload)));
            assertNull(binding.get());
            assertEquals(1, entry.callbacks.get());
            long oldToken =
                    actors.bindNativeSession(actor, node, ref, sessionOwner, currentSession)
                            .toCompletableFuture()
                            .join();
            actors.clearSessionBinding(actor, oldToken).toCompletableFuture().join();
            binding.set(
                    new ZLinkInternalSpotNode.BoundSessionRoute(
                            sessionOwner, 2L, "session-owner", 1L, currentSession, 9L));
            actors.bindNativeSession(actor, node, ref, sessionOwner, currentSession)
                    .toCompletableFuture()
                    .join();
            actors.notifyDisconnected(
                            actor,
                            new systems.zlink.framework.runtime.actors.ZLinkSessionDisconnected(
                                    sessionOwner, -1L, 7L))
                    .toCompletableFuture()
                    .join();
            assertEquals(
                    1,
                    entry.callbacks.get(),
                    "local clear then replacement must fence the old callback");
        }
    }

    private static void dispatchDisconnect(
            SpotActivationBase<?> activation, ZLinkBackendActorRef ref, byte[] identity)
            throws Exception {
        RoutingId sourceNodeRid = RoutingId.from("message-follow-forwarder");
        RoutingId sourceSessionRid = RoutingId.from("transport-session");
        try (var header =
                        new ZLinkBackendActorReceived(
                                ref,
                                sourceNodeRid,
                                sourceSessionRid,
                                Optional.empty(),
                                0,
                                0,
                                Message.from(
                                        ZLinkStreamHeaderCodec.encode(
                                                new ZLinkStreamHeader(
                                                        ZLinkActorSpotRoutePackets
                                                                .SESSION_DISCONNECTED_PACKET_NAME,
                                                        Map.of(),
                                                        Optional.empty()))),
                                true,
                                null,
                                null);
                var body =
                        new ZLinkBackendActorReceived(
                                ref,
                                sourceNodeRid,
                                sourceSessionRid,
                                Optional.empty(),
                                0,
                                0,
                                Message.from(identity),
                                false,
                                null,
                                null)) {
            activation
                    .dispatchActorMessages(List.of(header, body))
                    .toCompletableFuture()
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
    }

    private static byte[] identity(RoutingId owner, long lifecycle, long binding) {
        byte[] rid = owner.toBytes();
        return java.nio.ByteBuffer.allocate(Byte.BYTES + rid.length + Long.BYTES * 2)
                .put((byte) rid.length)
                .put(rid)
                .putLong(lifecycle)
                .putLong(binding)
                .array();
    }

    public static final class Entry implements ZLinkEntrySpot<ZLinkActor> {
        private final ZLinkEntrySpotContext context;
        final CompletableFuture<Void> entered = new CompletableFuture<>();
        final CompletableFuture<Void> release = new CompletableFuture<>();
        final AtomicInteger callbacks = new AtomicInteger();

        public Entry(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDisconnectActor(ZLinkActor actor) {
            callbacks.incrementAndGet();
            entered.complete(null);
            return release;
        }
    }

    public record Player(ZLinkActorContext context) implements ZLinkActor {}

    public static final class Factory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    @Test
    void closingEntrySpotRepliesShuttingDownWithoutInvokingHandlerAndClosesMessages()
            throws Exception {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        var objects =
                options.addRouteMesh("mesh")
                        .listen("inproc://closing-entry-spot-" + UUID.randomUUID())
                        .objects()
                        .server();
        objects.addEntrySpot(Entry.class);
        objects.addActorFactory(
                ACTOR_TYPE, Player.class, Factory.class, factory -> factory.disableRelocation());
        var replyFrame = new CompletableFuture<Message>();
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.startHost(options, captureActorReply(replyFrame))) {
            runtime.actorManager()
                    .create(ACTOR_ID, ACTOR_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            var spots =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            runtime);
            var actor = spots.actorSessions().localActor(ACTOR_ID).orElseThrow();
            var entry = (Entry) spots.localActorSpotSurface(actor);
            entry.release.complete(null);
            var activation = spots.entrySpotActivationFor(entry.context().spotId());
            var ref = spots.actorSessions().runtime().currentRef(actor);

            spots.setClosingForTest(true);

            var requestHeader =
                    new ZLinkStreamHeader(
                            systems.zlink.framework.streams.ZLinkStreamMessageKind.REQUEST,
                            systems.zlink.framework.streams.ZLinkStreamCodec.JSON,
                            java.util.EnumSet.noneOf(
                                    systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag
                                            .class),
                            Optional.of(42L),
                            "ping",
                            Map.of());
            var headerClosed = new AtomicInteger();
            var bodyClosed = new AtomicInteger();
            try (var header =
                            new ZLinkBackendActorReceived(
                                    ref,
                                    ref.nodeRid(),
                                    null,
                                    Optional.of(42L),
                                    42L,
                                    1,
                                    Message.from(ZLinkStreamHeaderCodec.encode(requestHeader)),
                                    true,
                                    null,
                                    null,
                                    headerClosed::incrementAndGet);
                    var body =
                            new ZLinkBackendActorReceived(
                                    ref,
                                    ref.nodeRid(),
                                    null,
                                    Optional.of(42L),
                                    42L,
                                    1,
                                    Message.from("{}"),
                                    false,
                                    null,
                                    null,
                                    bodyClosed::incrementAndGet)) {
                var info =
                        new systems.zlink.framework.runtime.internal.backend
                                .ZLinkBackendSpotDispatchInfo(
                                systems.zlink.framework.runtime.internal.backend
                                        .ZLinkBackendSpotDispatchEvent.ACTOR_READABLE,
                                List.of(header, body));
                activation
                        .handleDispatchEvent(info)
                        .toCompletableFuture()
                        .get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

                try (var reply = replyFrame.get(TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                    var decoded =
                            systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec.tryDecode(
                                            reply.toByteArray())
                                    .orElseThrow();
                    var replyHeader = ZLinkStreamHeaderCodec.decodeOrPlain(decoded.header());
                    assertEquals(
                            systems.zlink.framework.streams.ZLinkStreamMessageKind.ERROR,
                            replyHeader.kind());
                    var error =
                            systems.zlink.framework.runtime.internal.streams.ZLinkStreamErrorPayload
                                    .decode(decoded.body());
                    assertEquals(
                            systems.zlink.framework.errors.ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                            error.frameworkKind());
                }
                assertEquals(0, entry.callbacks.get());
                assertEquals(1, headerClosed.get());
                assertEquals(1, bodyClosed.get());
            } finally {
                spots.setClosingForTest(false);
            }
        }
    }

    /** Real nodes whose first Actor reply completes {@code reply} instead of leaving the node. */
    static ZLinkBackendAdapterProvider captureActorReply(CompletableFuture<Message> reply) {
        return ZLinkFrameworkRuntimeTestAccess.withMeshNodeDecorator(
                new ZLinkJavaBackendAdapterFactory(),
                mesh -> {
                    var spotNode =
                            decorate(
                                    ZLinkInternalSpotNode.class,
                                    mesh.spotNode(),
                                    "replyActorNoBind",
                                    args -> {
                                        reply.complete(
                                                Message.from(
                                                        (Message) ((List<?>) args[5]).getFirst()));
                                        return null;
                                    });
                    return decorate(
                            ZLinkInternalMeshNode.class, mesh, "spotNode", args -> spotNode);
                });
    }

    private static <T> T decorate(
            Class<T> type, T original, String method, Function<Object[], Object> replacement) {
        return type.cast(
                Proxy.newProxyInstance(
                        ZLinkActorDisconnectIngressTest.class.getClassLoader(),
                        new Class<?>[] {type},
                        (proxy, called, args) -> {
                            if (called.getName().equals(method)) return replacement.apply(args);
                            try {
                                return called.invoke(original, args);
                            } catch (java.lang.reflect.InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        }));
    }
}
