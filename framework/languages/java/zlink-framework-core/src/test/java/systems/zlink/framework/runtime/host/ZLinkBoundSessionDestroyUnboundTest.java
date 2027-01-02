package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.*;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.monitoring.ZLinkObservedStatus;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.streams.ZLinkStreamActorControl;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkStreamError;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.InputStream;
import java.net.Socket;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

final class ZLinkBoundSessionDestroyUnboundTest {
    private static final Duration WAIT = Duration.ofSeconds(15);
    private static volatile CompletableFuture<ZLinkSessionContext> connected;
    private static volatile AtomicBoolean sessionDisconnected;

    public record PushNotice(String actorId) {}

    public record PushAndReply(String tag) {}

    public record Ping(String tag) {}

    public static final class Player implements ZLinkActor {
        private final ZLinkActorContext context;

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
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public record Lobby(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void configure() {
            context.handlers().addHandler(PushAndReplyHandler.class);
            context.handlers().addHandler(PingHandler.class);
        }
    }

    public static final class PushAndReplyHandler
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, PushAndReply, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, PushAndReply request) {
            return actor.context()
                    .boundSession()
                    .send(new PushNotice(actor.context().actorId()))
                    .submit()
                    .thenApply(ignored -> "reply:" + actor.context().actorId());
        }
    }

    public static final class PingHandler
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, Ping, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, Ping request) {
            return CompletableFuture.completedFuture("pong:" + actor.context().actorId());
        }
    }

    public record BoundSession(ZLinkSessionContext context) implements ZLinkSession {
        @Override
        public CompletionStage<Void> onConnected() {
            connected.complete(context);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDisconnected() {
            sessionDisconnected.set(true);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onError(ZLinkStreamError error) {
            return CompletableFuture.completedFuture(null);
        }
    }

    private record Bounded(ZLinkFrameworkRuntime runtime) implements AutoCloseable {
        private Bounded {
            try {
                ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                        .toCompletableFuture()
                        .get(WAIT.toSeconds(), TimeUnit.SECONDS);
            } catch (Exception failure) {
                throw new AssertionError("host startup did not complete", failure);
            }
        }

        @Override
        public void close() throws Exception {
            runtime.shutdown(WAIT)
                    .toCompletableFuture()
                    .get(2 * WAIT.toSeconds(), TimeUnit.SECONDS);
            runtime.close();
        }
    }

    private static Bounded readyHost(ZLinkFrameworkRuntime runtime) {
        var host = new Bounded(runtime);
        try {
            if (!runtime.isReady()) {
                assertTrue(
                        ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                                .toCompletableFuture()
                                .get(WAIT.toSeconds(), TimeUnit.SECONDS));
            }
            assertTrue(runtime.isReady());
            return host;
        } catch (Exception failure) {
            throw new AssertionError("host startup did not become ready", failure);
        }
    }

    private static DefaultZLinkFrameworkOptions actorOptions(
            String mesh,
            String rid,
            ZLinkInMemoryLocationRepository locations,
            boolean withStream) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        var node =
                options.addRouteMesh(mesh)
                        .listen("tcp://127.0.0.1:0")
                        .setRoutingId(RoutingId.from(rid));
        var objects = node.objects().server();
        objects.addEntrySpot(Lobby.class);
        objects.addActorFactory(
                "player", Player.class, PlayerFactory.class, f -> f.disableRelocation());
        if (withStream) {
            var stream = options.addStreamNode("gateway");
            stream.bind("tcp://127.0.0.1:0");
            stream.enableActorDispatch();
            stream.registerSession(BoundSession.class);
        }
        return options;
    }

    private static DefaultZLinkFrameworkOptions gatewayOptions(
            String mesh,
            String rid,
            ZLinkInMemoryLocationRepository locations,
            String peerEndpoint) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        var node =
                options.addRouteMesh(mesh)
                        .listen("tcp://127.0.0.1:0")
                        .setRoutingId(RoutingId.from(rid));
        node.objects().client();
        node.peerConnections().connect(peerEndpoint);
        var stream = options.addStreamNode("gateway");
        stream.bind("tcp://127.0.0.1:0");
        stream.enableActorDispatch();
        stream.registerSession(BoundSession.class);
        return options;
    }

    private static ZLinkStreamHeader readStreamFrameHeader(InputStream in) throws Exception {
        DataInputStream data = new DataInputStream(in);
        byte[] prefix = new byte[6];
        data.readFully(prefix);
        int headerLen = ((prefix[0] & 0xFF) << 8) | (prefix[1] & 0xFF);
        int bodyLen =
                ((prefix[2] & 0xFF) << 24)
                        | ((prefix[3] & 0xFF) << 16)
                        | ((prefix[4] & 0xFF) << 8)
                        | (prefix[5] & 0xFF);
        byte[] frame = new byte[6 + headerLen + bodyLen];
        System.arraycopy(prefix, 0, frame, 0, 6);
        data.readFully(frame, 6, headerLen + bodyLen);
        var decoded =
                ZLinkStreamFrameCodec.tryDecode(frame)
                        .orElseThrow(() -> new AssertionError("invalid STREAM frame"));
        return ZLinkStreamHeaderCodec.decodeOrPlain(decoded.header());
    }

    private static <T> Observation<T> observe(
            Flow.Publisher<ZLinkObservedStatus<T>> publisher, Predicate<T> predicate) {
        var observation = new Observation<T>(predicate);
        publisher.subscribe(observation);
        return observation;
    }

    private static final class Observation<T>
            implements Flow.Subscriber<ZLinkObservedStatus<T>>, AutoCloseable {
        final CompletableFuture<T> result = new CompletableFuture<>();
        private final Predicate<T> predicate;
        private Flow.Subscription subscription;

        Observation(Predicate<T> predicate) {
            this.predicate = predicate;
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
            subscription.request(Long.MAX_VALUE);
        }

        @Override
        public void onNext(ZLinkObservedStatus<T> item) {
            if (predicate.test(item.status())) {
                result.complete(item.status());
                if (subscription != null) subscription.cancel();
            }
        }

        @Override
        public void onError(Throwable throwable) {
            result.completeExceptionally(throwable);
        }

        @Override
        public void onComplete() {}

        @Override
        public void close() {
            if (subscription != null) subscription.cancel();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void actorDestroyEmitsUnboundAfterPushAndReplyWhileKeepingConnectionAndOtherBinding(
            boolean twoNodes) throws Exception {
        connected = new CompletableFuture<>();
        sessionDisconnected = new AtomicBoolean(false);
        var mesh =
                "du-" + (twoNodes ? "2n-" : "1n-") + UUID.randomUUID().toString().substring(0, 8);
        var locations = new ZLinkInMemoryLocationRepository();

        try (var actorHost =
                readyHost(
                        ZLinkFrameworkRuntimeTestAccess.start(
                                actorOptions(mesh, "actor-node", locations, !twoNodes)))) {
            var actorRuntime = actorHost.runtime();
            var actor1 =
                    assertInstanceOf(
                                    ZLinkActorCreateResult.Created.class,
                                    actorRuntime
                                            .actorManager()
                                            .create("actor-1", "player")
                                            .submit()
                                            .toCompletableFuture()
                                            .get(WAIT.toSeconds(), TimeUnit.SECONDS))
                            .actor();
            var actor2 =
                    assertInstanceOf(
                                    ZLinkActorCreateResult.Created.class,
                                    actorRuntime
                                            .actorManager()
                                            .create("actor-2", "player")
                                            .submit()
                                            .toCompletableFuture()
                                            .get(WAIT.toSeconds(), TimeUnit.SECONDS))
                            .actor();

            Bounded gatewayHost = null;
            try {
                ZLinkFrameworkRuntime streamRuntime;
                if (twoNodes) {
                    var peerEndpoint =
                            actorRuntime
                                    .listenerStatus(ZLinkListenerKind.ROUTE_MESH, mesh)
                                    .endpoint();
                    gatewayHost =
                            readyHost(
                                    ZLinkFrameworkRuntimeTestAccess.start(
                                            gatewayOptions(
                                                    mesh,
                                                    "session-node",
                                                    locations,
                                                    peerEndpoint)));
                    streamRuntime = gatewayHost.runtime();
                    try (var ready =
                            observe(
                                    streamRuntime.routeMeshRuntime().observe(mesh, 8),
                                    s -> s.isReady() && s.readyPeerCount() > 0)) {
                        ready.result.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    }
                } else {
                    streamRuntime = actorRuntime;
                }

                var address =
                        URI.create(
                                streamRuntime
                                        .listenerStatus(ZLinkListenerKind.STREAM, "gateway")
                                        .endpoint());
                try (var client = new Socket(address.getHost(), address.getPort())) {
                    client.setSoTimeout(5000);
                    var session = connected.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    var sessionActors = (ZLinkSessionActorsRuntime) session.actors();
                    var binding1 =
                            sessionActors
                                    .bind(actor1)
                                    .toCompletableFuture()
                                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    var binding2 =
                            sessionActors
                                    .bind(actor2)
                                    .toCompletableFuture()
                                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);

                    // Read $zlink.actor.bound for actor-1 and actor-2
                    var boundFrames = new ArrayList<String>();
                    while (boundFrames.size() < 2) {
                        var f = readStreamFrameHeader(client.getInputStream());
                        if (ZLinkStreamActorControl.BOUND.equals(f.packetName())) {
                            boundFrames.add(f.packetName());
                        }
                    }

                    // Send a request to actor-1 that pushes PushNotice and returns reply
                    var reqHeader =
                            new ZLinkStreamHeader(
                                    ZLinkStreamMessageKind.REQUEST,
                                    systems.zlink.framework.streams.ZLinkStreamCodec.JSON,
                                    java.util.EnumSet.noneOf(
                                            systems.zlink.framework.runtime.streams
                                                    .ZLinkStreamHeaderFlag.class),
                                    Optional.of(1L),
                                    PushAndReply.class.getSimpleName(),
                                    Map.of());
                    sessionActors.enterRelayDispatch(reqHeader);
                    try {
                        binding1.relay(ZLinkMessage.of(new PushAndReply("go")))
                                .toCompletableFuture()
                                .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    } finally {
                        sessionActors.exitRelayDispatch();
                    }

                    // Destroy actor-1
                    assertTrue(
                            actorRuntime
                                    .actorManager()
                                    .destroy(actor1)
                                    .toCompletableFuture()
                                    .get(WAIT.toSeconds(), TimeUnit.SECONDS));

                    // Expect PushNotice, then Response, then $zlink.actor.unbound (connection stays
                    // open!)
                    List<String> observed = new ArrayList<>();
                    while (observed.size() < 3) {
                        ZLinkStreamHeader header;
                        try {
                            header = readStreamFrameHeader(client.getInputStream());
                        } catch (EOFException eof) {
                            fail(
                                    "STREAM connection was closed on Actor destroy! observed="
                                            + observed);
                            return;
                        }
                        if (ZLinkStreamActorControl.GENERATION.equals(header.packetName())) {
                            continue;
                        }
                        if (ZLinkStreamActorControl.UNBOUND.equals(header.packetName())) {
                            observed.add("unbound");
                        } else if (header.kind() == ZLinkStreamMessageKind.RESPONSE) {
                            observed.add("reply");
                        } else if (PushNotice.class.getSimpleName().equals(header.packetName())) {
                            observed.add("push");
                        }
                    }

                    assertEquals(List.of("push", "reply", "unbound"), observed);
                    assertFalse(sessionDisconnected.get(), "Session must remain connected");
                    assertTrue(
                            sessionActors.bound().contains(binding2),
                            "Other Actor binding must remain active");

                    // Verify actor-2 still works on the same connection
                    var pingHeader =
                            new ZLinkStreamHeader(
                                    ZLinkStreamMessageKind.REQUEST,
                                    systems.zlink.framework.streams.ZLinkStreamCodec.JSON,
                                    java.util.EnumSet.noneOf(
                                            systems.zlink.framework.runtime.streams
                                                    .ZLinkStreamHeaderFlag.class),
                                    Optional.of(2L),
                                    Ping.class.getSimpleName(),
                                    Map.of());
                    sessionActors.enterRelayDispatch(pingHeader);
                    try {
                        binding2.relay(ZLinkMessage.of(new Ping("still-alive")))
                                .toCompletableFuture()
                                .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    } finally {
                        sessionActors.exitRelayDispatch();
                    }
                    var pingResp = readStreamFrameHeader(client.getInputStream());
                    assertEquals(ZLinkStreamMessageKind.RESPONSE, pingResp.kind());
                    assertFalse(sessionDisconnected.get());
                }
            } finally {
                if (gatewayHost != null) gatewayHost.close();
            }
        }
    }
}
