package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorManager;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.handlers.ZLinkSpotActorRequest;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkSessionDispatchContext;
import systems.zlink.framework.streams.ZLinkStreamError;
import systems.zlink.stream.connector.ZLinkStreamActor;
import systems.zlink.stream.connector.ZLinkStreamConnector;
import systems.zlink.stream.connector.ZLinkStreamConnectorFactory;
import systems.zlink.stream.connector.ZLinkStreamConnectorOptions;
import systems.zlink.stream.connector.ZLinkStreamDispatchMode;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * ST-E1C, the variant whose Session owner never receives the route update. Three real hosts share
 * one Location Store: the Session owner, the Actor owner that sends the seal, and the relocation
 * target that sends the late route update. The Actor never moves.
 */
final class ZLinkSessionSealReconnectIntegrationTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    /** Long enough for the reply to the seal to arrive first on a busy machine. */
    private static final Duration SEAL_TIMEOUT = Duration.ofSeconds(1);

    private static final String MESH = "game";
    private static final String STREAM = "clients";
    private static final String ACTOR_ID = "seal-reconnect-player";
    private static final String ACTOR_TYPE = "player";
    private static final String CHANGED_VALUE = "changed-before-seal";
    private static final String PUSH = "push-after-reconnect";
    private static final String LAST_PUSH = "last-push";

    @Test
    @DisplayName("ST-E1C a Session closed by the seal timeout reconnects to the same Actor")
    void stE1cSealTimeoutClosesTheSessionAndReconnectBindsTheSameActor() throws Exception {
        Player.creations.set(0);
        Entry.disconnects.set(0);
        Entry.disconnected = new CompletableFuture<>();
        GatewaySession.connected.clear();
        var locations = new ZLinkInMemoryLocationRepository();
        var routeUpdateSettled = new CompletableFuture<Void>();
        try (var actorOwner = startActorHost(locations);
                var sessionOwner = startSessionOwner(locations, actorOwner, routeUpdateSettled)) {
            GatewaySession.actorManager = sessionOwner.actorManager();
            var actorNode = ZLinkFrameworkRuntimeTestAccess.meshNode(actorOwner, MESH);
            var sessionNode = ZLinkFrameworkRuntimeTestAccess.meshNode(sessionOwner, MESH);
            awaitRoute(sessionNode, actorNode);

            try (var firstClient = connect(sessionOwner)) {
                // 1. Bind, change one value and record the identities.
                var first = enter(sessionOwner, firstClient);
                assertInstanceOf(ZLinkActorCreateResult.Created.class, first.result());
                assertEquals(
                        CHANGED_VALUE,
                        await(
                                first.actor()
                                        .request(new SetValue(CHANGED_VALUE))
                                        .submit(String.class)));

                try (var target = startActorHost(locations, meshEndpoint(sessionOwner))) {
                    var targetNode = ZLinkFrameworkRuntimeTestAccess.meshNode(target, MESH);
                    awaitRoute(targetNode, sessionNode);
                    awaitRoute(sessionNode, targetNode);
                    var authority = actorAuthority(locations);
                    var seal = seal(actorOwner, actorNode, targetNode, authority);

                    // 2. Seal the binding and withhold the route update.
                    var sealed =
                            await(
                                    actorNode.sealSessionRelocation(
                                            sessionNode.routingId(), seal, TIMEOUT));
                    assertTrue(sealed.sealed(), "the Session owner must accept the seal");
                    await(firstClient.closed());
                    await(Entry.disconnected);
                    long cleanupDeadline = System.nanoTime() + TIMEOUT.toNanos();
                    while (first.bindings().boundBindingGeneration(ACTOR_ID).isPresent()) {
                        if (System.nanoTime() > cleanupDeadline) {
                            throw new AssertionError("the closed Session binding was not removed");
                        }
                        Thread.onSpinWait();
                    }
                    assertEquals(
                            1,
                            Entry.disconnects.get(),
                            "the Actor owner must receive one disconnect callback");
                    assertEquals(
                            OptionalLong.empty(),
                            first.bindings().boundBindingGeneration(ACTOR_ID),
                            "the closed Session must not keep the Actor's binding");

                    try (var secondClient = connect(sessionOwner)) {
                        // 3. Reconnect and bind the same Actor.
                        var second = enter(sessionOwner, secondClient);
                        assertInstanceOf(ZLinkActorCreateResult.Existing.class, second.result());
                        assertEquals(first.ref().actorId(), second.ref().actorId());
                        assertEquals(
                                first.ref().objectGeneration(), second.ref().objectGeneration());
                        assertEquals(CHANGED_VALUE, readValue(second));
                        assertEquals(1, Player.creations.get(), "the Actor must not be recreated");
                        assertTrue(
                                second.bindingGeneration() > first.bindingGeneration(),
                                "the new binding generation must follow the closed one");
                        var boundRef = second.bindings().find(ACTOR_ID).orElseThrow().ref();

                        // 4. Deliver the route update of the closed binding.
                        await(
                                targetNode.sendSessionRelocationRoute(
                                        sessionNode.routingId(),
                                        lateRouteUpdate(seal, targetNode, authority)));
                        await(routeUpdateSettled);
                        assertEquals(
                                1,
                                Entry.disconnects.get(),
                                "the late route update must not repeat the disconnect callback");
                        assertEquals(
                                OptionalLong.empty(),
                                first.bindings().boundBindingGeneration(ACTOR_ID),
                                "the late route update must not restore the closed binding");
                        assertEquals(
                                OptionalLong.of(second.bindingGeneration()),
                                second.bindings().boundBindingGeneration(ACTOR_ID),
                                "the late route update must not replace the new binding");
                        assertEquals(
                                boundRef,
                                second.bindings().find(ACTOR_ID).orElseThrow().ref(),
                                "the late route update must not move the new binding");
                        assertFalse(
                                secondClient.closed().isDone(),
                                "the late route update must not close the new connection");

                        // 5. The new connection carries requests and pushes.
                        assertEquals(CHANGED_VALUE, readValue(second));
                        var boundSession = Player.current.context().boundSession();
                        await(boundSession.send(PUSH).submit());
                        await(boundSession.send(LAST_PUSH).submit());
                        await(secondClient.lastPush());
                        assertEquals(List.of(PUSH, LAST_PUSH), secondClient.pushes());
                        assertEquals(List.of(), firstClient.pushes());
                    }
                }
            }
        }
    }

    private static ZLinkFrameworkRuntime startActorHost(
            ZLinkInMemoryLocationRepository locations, String... peerEndpoints) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        var mesh = options.addRouteMesh(MESH).listen("tcp://127.0.0.1:0");
        mesh.objects()
                .server()
                .addEntrySpot(Entry.class)
                .addActorFactory(
                        ACTOR_TYPE,
                        Player.class,
                        PlayerFactory.class,
                        factory -> factory.disableRelocation());
        for (String endpoint : peerEndpoints) {
            mesh.peerConnections().connect(endpoint);
        }
        return RuntimeTestSupport.startFramework(options, new ZLinkJavaBackendAdapterFactory());
    }

    private static ZLinkFrameworkRuntime startSessionOwner(
            ZLinkInMemoryLocationRepository locations,
            ZLinkFrameworkRuntime actorOwner,
            CompletableFuture<Void> routeUpdateSettled) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        options.configureLocations().setSessionRelocationSealTimeout(SEAL_TIMEOUT);
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        var mesh = options.addRouteMesh(MESH).listen("tcp://127.0.0.1:0");
        mesh.objects().client();
        mesh.peerConnections().connect(meshEndpoint(actorOwner));
        options.addStreamNode(STREAM)
                .bind("tcp://127.0.0.1:0")
                .enableActorDispatch()
                // Longer than TIMEOUT, so only the seal timeout can close a connection in time.
                .heartbeat(Duration.ofSeconds(1), TIMEOUT.multipliedBy(3))
                .registerSession(GatewaySession.class);
        return RuntimeTestSupport.startFramework(
                options,
                ZLinkFrameworkRuntimeTestAccess.withMeshNodeDecorator(
                        new ZLinkJavaBackendAdapterFactory(),
                        node -> observeRouteUpdate(node, routeUpdateSettled)));
    }

    /** Completes {@code settled} when the host has finished handling a received route update. */
    private static ZLinkInternalMeshNode observeRouteUpdate(
            ZLinkInternalMeshNode node, CompletableFuture<Void> settled) {
        return (ZLinkInternalMeshNode)
                Proxy.newProxyInstance(
                        ZLinkInternalMeshNode.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalMeshNode.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("setSessionRelocationRouteHandler")) {
                                var handler =
                                        (ZLinkInternalMeshNode.SessionRelocationRouteHandler)
                                                arguments[0];
                                node.setSessionRelocationRouteHandler(
                                        (source, command) -> {
                                            var handled = handler.handle(source, command);
                                            // A late update may end with a warning or a failure.
                                            handled.whenComplete(
                                                    (ignored, failure) -> settled.complete(null));
                                            return handled;
                                        });
                                return null;
                            }
                            try {
                                return method.invoke(node, arguments);
                            } catch (InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
    }

    private static String meshEndpoint(ZLinkFrameworkRuntime runtime) {
        return runtime.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
    }

    private static void awaitRoute(ZLinkInternalMeshNode from, ZLinkInternalMeshNode to)
            throws Exception {
        await(from.secureSessionOwnerRoute(to.routingId(), to.lifecycleGeneration()));
    }

    private static ZLinkAuthoritySnapshot actorAuthority(ZLinkInMemoryLocationRepository locations)
            throws Exception {
        return assertInstanceOf(
                ZLinkAuthoritySnapshot.class,
                await(
                        new ZLinkProviderLocationRepository(locations)
                                .read(ZLinkAuthorityKeyCodec.actor(ACTOR_ID), () -> false)));
    }

    /** Builds the seal from the binding record and authority a relocation source reads. */
    private static ZLinkServiceM6BWireCodec.SessionRelocationSeal seal(
            ZLinkFrameworkRuntime actorOwner,
            ZLinkInternalMeshNode actorNode,
            ZLinkInternalMeshNode targetNode,
            ZLinkAuthoritySnapshot authority) {
        var binding =
                ZLinkFrameworkRuntimeTestAccess.actors(actorOwner)
                        .boundSessionRoute(Player.current)
                        .orElseThrow();
        return new ZLinkServiceM6BWireCodec.SessionRelocationSeal(
                new ZLinkServiceM6BWireCodec.RelocationIdentity(8, 9),
                new ZLinkServiceM6BWireCodec.RelocationCoordinatorFence(
                        authority.ownerId(),
                        authority.ownerLeaseGeneration(),
                        actorNode.routingId(),
                        actorNode.lifecycleGeneration(),
                        authority.storeVersion()),
                ZLinkServiceM6BWireCodec.RelocationRole.SOURCE,
                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                        new ZLinkBackendActorRef(
                                actorNode.routingId(), ACTOR_ID, authority.objectGeneration()),
                        actorNode.lifecycleGeneration(),
                        authority.authorityOwnerGeneration(),
                        authority.ownerLeaseGeneration()),
                new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                        binding.sessionOwnerNodeRid(),
                        binding.sessionOwnerNodeGeneration(),
                        binding.sessionOwnerId(),
                        binding.sessionOwnerLeaseGeneration(),
                        binding.sessionRid(),
                        binding.bindingGeneration()),
                targetNode.routingId(),
                targetNode.lifecycleGeneration());
    }

    /** Builds the target's commit for the sealed binding, which is the closed one by now. */
    private static ZLinkServiceM6BWireCodec.SessionRelocationRoute lateRouteUpdate(
            ZLinkServiceM6BWireCodec.SessionRelocationSeal seal,
            ZLinkInternalMeshNode targetNode,
            ZLinkAuthoritySnapshot authority) {
        return new ZLinkServiceM6BWireCodec.SessionRelocationRoute(
                seal.relocation(),
                seal.coordinator(),
                ZLinkServiceM6BWireCodec.RelocationRole.TARGET,
                new ZLinkServiceM6BWireCodec.ActorIdentity(ACTOR_ID, authority.objectGeneration()),
                seal.session(),
                ZLinkServiceM6BWireCodec.SessionRelocationRouteAction.COMMIT,
                authority.authorityOwnerGeneration(),
                authority.authorityOwnerGeneration() + 1,
                targetNode.routingId(),
                targetNode.lifecycleGeneration(),
                targetNode.localSessionOwner().orElseThrow().ownerLeaseGeneration());
    }

    private record Client(
            ZLinkStreamConnector connector,
            CompletableFuture<ZLinkStreamActor> bound,
            CompletableFuture<Void> closed,
            List<String> pushes,
            CompletableFuture<Void> lastPush)
            implements AutoCloseable {
        @Override
        public void close() throws Exception {
            await(connector.close().submit());
        }
    }

    private record Entered(
            ZLinkActorCreateResult result,
            ActorRef ref,
            ZLinkStreamActor actor,
            ZLinkSessionActorsRuntime bindings,
            long bindingGeneration) {}

    private static Client connect(ZLinkFrameworkRuntime runtime) throws Exception {
        var connector =
                ZLinkStreamConnectorFactory.create(
                        new ZLinkStreamConnectorOptions(
                                URI.create(
                                        runtime.listenerStatus(ZLinkListenerKind.STREAM, STREAM)
                                                .endpoint()),
                                ZLinkStreamDispatchMode.IMMEDIATE,
                                TIMEOUT,
                                3,
                                TIMEOUT,
                                false,
                                Duration.ofSeconds(1),
                                TIMEOUT,
                                false,
                                Duration.ofMillis(250),
                                TIMEOUT,
                                2.0));
        var client =
                new Client(
                        connector,
                        new CompletableFuture<>(),
                        new CompletableFuture<>(),
                        new CopyOnWriteArrayList<>(),
                        new CompletableFuture<>());
        connector.onActorBound(
                actor -> {
                    client.bound().complete(actor);
                    return CompletableFuture.completedFuture(null);
                });
        connector.onDisconnected(
                event -> {
                    client.closed().complete(null);
                    return CompletableFuture.completedFuture(null);
                });
        connector.on(
                "String",
                String.class,
                message -> {
                    client.pushes().add(message.payload());
                    if (message.payload().equals(LAST_PUSH)) client.lastPush().complete(null);
                    return CompletableFuture.completedFuture(null);
                });
        await(connector.connect().submit());
        return client;
    }

    /** The client asks its Session to get or create the Actor and bind it. */
    private static Entered enter(ZLinkFrameworkRuntime sessionOwner, Client client)
            throws Exception {
        var session = GatewaySession.connected.poll(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        assertNotNull(session, "the Session must observe the connection");
        assertEquals(
                ACTOR_ID,
                await(client.connector().request(new Enter(ACTOR_ID)).submit(String.class)));
        var result = await(session.entered);
        var bindings =
                sessionOwner.sessionActors(STREAM, session.context.routingId().orElseThrow());
        return new Entered(
                result,
                actorOf(result),
                await(client.bound()),
                bindings,
                bindings.boundBindingGeneration(ACTOR_ID).orElseThrow());
    }

    private static String readValue(Entered entered) throws Exception {
        return await(entered.actor().request(new ReadValue(ACTOR_ID)).submit(String.class));
    }

    private static ActorRef actorOf(ZLinkActorCreateResult result) {
        return switch (result) {
            case ZLinkActorCreateResult.Created created -> created.actor();
            case ZLinkActorCreateResult.Existing existing -> existing.actor();
            case ZLinkActorCreateResult.Rejected rejected ->
                    throw new IllegalStateException("actor creation rejected: " + rejected.reply());
        };
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
    }

    public record Enter(String actorId) {}

    public record SetValue(String value) {}

    public record ReadValue(String actorId) {}

    public static final class Player implements ZLinkActor {
        static final AtomicInteger creations = new AtomicInteger();
        static volatile Player current;

        private final ZLinkActorContext context;
        private volatile String value = "initial";

        Player(ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }
    }

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            Player.creations.incrementAndGet();
            Player.current = new Player(context);
            return CompletableFuture.completedFuture(Player.current);
        }
    }

    public static final class SetValueHandler {
        @ZLinkSpotActorRequest
        public CompletionStage<String> handle(Player actor, SetValue request) {
            actor.value = request.value();
            return CompletableFuture.completedFuture(actor.value);
        }
    }

    public static final class ReadValueHandler {
        @ZLinkSpotActorRequest
        public CompletionStage<String> handle(Player actor, ReadValue request) {
            return CompletableFuture.completedFuture(actor.value);
        }
    }

    public static final class Entry implements ZLinkEntrySpot<Player> {
        static final AtomicInteger disconnects = new AtomicInteger();
        static volatile CompletableFuture<Void> disconnected = new CompletableFuture<>();
        private final ZLinkEntrySpotContext context;

        public Entry(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(SetValueHandler.class);
            context.handlers().addHandler(ReadValueHandler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDisconnectActor(Player actor) {
            disconnects.incrementAndGet();
            disconnected.complete(null);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class GatewaySession implements ZLinkSession {
        static final BlockingQueue<GatewaySession> connected = new LinkedBlockingQueue<>();
        static volatile ZLinkActorManager actorManager;

        private final ZLinkSessionContext context;
        private final CompletableFuture<ZLinkActorCreateResult> entered = new CompletableFuture<>();

        public GatewaySession(ZLinkSessionContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSessionContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onConnected() {
            connected.add(this);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDisconnected() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onError(ZLinkStreamError error) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDispatch(
                ZLinkSessionDispatchContext dispatch, ZLinkMessage message) {
            if (dispatch.actor() != null) return dispatch.actor().relay(dispatch, message);
            return actorManager
                    .getOrCreate(message.decode(Enter.class).actorId(), ACTOR_TYPE)
                    .submit()
                    .thenCompose(
                            result ->
                                    context.actors()
                                            .bindOrGet(actorOf(result))
                                            .thenCompose(
                                                    bound -> {
                                                        entered.complete(result);
                                                        return context.client()
                                                                .reply(bound.actorId())
                                                                .submit();
                                                    }));
        }
    }
}
