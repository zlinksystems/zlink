package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.management.HotSpotDiagnosticMXBean;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.channels.ZLinkSendHandler;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorSendHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotPacketHandler;
import systems.zlink.framework.spots.ZLinkSpotTimerHandler;
import systems.zlink.framework.spots.ZLinkTimer;
import systems.zlink.framework.spots.ZLinkTimerTick;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkSessionDispatchContext;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamError;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.lang.management.ManagementFactory;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.EnumSet;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

/** Shutdown while a handler waits for a channel call that no peer can take yet. */
final class ZLinkShutdownPendingChannelCallTest {
    private static final Duration SHUTDOWN = Duration.ofSeconds(1);
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(5);
    private static final long SETUP_SECONDS = 30;
    private static final long LIMIT_MILLIS = SHUTDOWN.toMillis() * 10;
    private static final String MESH = "pending-call";
    private static final RoutingId UNREADY_NODE = RoutingId.from("pending-call-unready");

    enum Place {
        ACTOR,
        SPOT,
        STREAM,
        CLIENT_SERVER
    }

    enum Call {
        /** The handler returns without a call. */
        NONE,
        /** ClientServer send to a server of weight 0. A send has no deadline. */
        SEND,
        /** ClientServer request to a server of weight 0. */
        REQUEST,
        /** Direct request to a known node whose connection is not ready. */
        NODE_REQUEST
    }

    private static volatile Probe probe;

    @ParameterizedTest
    @EnumSource(Call.class)
    void actorHandler(Call call) throws Exception {
        exercise(Place.ACTOR, call);
    }

    @ParameterizedTest
    @EnumSource(Call.class)
    void spotHandler(Call call) throws Exception {
        exercise(Place.SPOT, call);
    }

    @ParameterizedTest
    @EnumSource(Call.class)
    void streamHandler(Call call) throws Exception {
        exercise(Place.STREAM, call);
    }

    @ParameterizedTest
    @EnumSource(Call.class)
    void clientServerHandler(Call call) throws Exception {
        exercise(Place.CLIENT_SERVER, call);
    }

    private static void exercise(Place place, Call call) throws Exception {
        var current = new Probe(call);
        probe = current;
        try (var silent = new ServerSocket(0, 16, InetAddress.getLoopbackAddress());
                var server = startServer();
                var host = startHost(server)) {
            current.host = host;
            await(
                    "the client did not see weight 0",
                    () -> {
                        var status = host.clientServerRuntime().snapshot("orders");
                        return status.readyTargetCount() == 1
                                && status.targets().size() == 1
                                && status.targets().getFirst().weight() == 0;
                    });
            if (call == Call.NODE_REQUEST) connectUnreadyNode(host, silent);
            try (var trigger = invoke(place, host)) {
                var pending = current.submitted.get(SETUP_SECONDS, TimeUnit.SECONDS);
                if (call == Call.NONE) {
                    pending.toCompletableFuture().get(SETUP_SECONDS, TimeUnit.SECONDS);
                } else {
                    assertFalse(
                            pending.toCompletableFuture().isDone(),
                            () -> "the call must wait: " + describe(pending));
                    assertFalse(current.admitted.isDone(), "no peer may have taken the call");
                    assertEquals(0, current.received.get());
                }
                shutdownAndReport(place, current, server, host);
            }
        }
    }

    private static void shutdownAndReport(
            Place place, Probe current, ZLinkFrameworkRuntime server, ZLinkFrameworkRuntime host)
            throws Exception {
        String scene = place + "/" + current.call;
        long started = System.nanoTime();
        var settledAt = new CompletableFuture<Long>();
        current.submitted
                .join()
                .whenComplete((ignored, failure) -> settledAt.complete(millisSince(started)));
        var shutdown = host.shutdown(SHUTDOWN).toCompletableFuture();
        var finishedAt = new CompletableFuture<Long>();
        shutdown.whenComplete((ignored, failure) -> finishedAt.complete(millisSince(started)));
        boolean returned = true;
        try {
            finishedAt.get(LIMIT_MILLIS - millisSince(started), TimeUnit.MILLISECONDS);
        } catch (TimeoutException held) {
            returned = false;
            var file =
                    Path.of(System.getProperty("java.io.tmpdir"))
                            .toAbsolutePath()
                            .resolve(
                                    "pending-call-"
                                            + scene.replace('/', '-')
                                            + "-"
                                            + ProcessHandle.current().pid()
                                            + "-"
                                            + System.nanoTime()
                                            + ".threads.txt");
            ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class)
                    .dumpThreads(
                            file.toString(), HotSpotDiagnosticMXBean.ThreadDumpFormat.TEXT_PLAIN);
            System.out.println(
                    "HELD "
                            + scene
                            + " after="
                            + millisSince(started)
                            + "ms callDone="
                            + settledAt.isDone()
                            + " state="
                            + ZLinkFrameworkRuntimeTestAccess.state(host)
                            + " dump="
                            + file);
        }
        // A server that takes messages again ends the wait. It also shows what held the host.
        long raised = millisSince(started);
        server.channelRuntimeOptions()
                .clientServerChannel("orders")
                .configureServerSocket()
                .weight(100);
        var result = shutdown.get(LIMIT_MILLIS, TimeUnit.MILLISECONDS);
        long settled = settledAt.get(LIMIT_MILLIS, TimeUnit.MILLISECONDS);
        System.out.println(
                "RESULT "
                        + scene
                        + " returned="
                        + returned
                        + " shutdownMs="
                        + finishedAt.join()
                        + " outcome="
                        + result.outcome()
                        + "/"
                        + result.reason()
                        + " callMs="
                        + (current.call == Call.NONE ? "-" : settled)
                        + " call="
                        + describe(current.submitted.join())
                        + " raisedMs="
                        + raised
                        + " received="
                        + current.received.get());
        assertTrue(returned, "shutdown must end without a peer that takes the call");
    }

    private static ZLinkFrameworkRuntime startServer() {
        var options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("orders")
                .server()
                .setBindHost("127.0.0.1")
                .setWeight(0)
                .addSendHandler(OrderSendHandler.class, Order.class)
                .addRequestHandler(OrderRequestHandler.class, OrderQuery.class, String.class)
                .listen();
        return ZLinkFrameworkRuntimeTestAccess.start(options);
    }

    private static ZLinkFrameworkRuntime startHost(ZLinkFrameworkRuntime server) {
        var options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        options.addRouteMesh(MESH)
                .listen("tcp://127.0.0.1:0")
                .setRoutingId(RoutingId.from("pending-call-host"))
                .objects()
                .server()
                .addEntrySpot(Entry.class)
                .addActorFactory(
                        "player",
                        Player.class,
                        PlayerFactory.class,
                        factory -> factory.disableRelocation())
                .addSpotFactory("room", Room.class, factory -> factory.disableRelocation())
                .addSpotFactory("sender", Sender.class, factory -> factory.disableRelocation());
        var stream = options.addStreamNode("gateway");
        stream.bind("tcp://127.0.0.1:0");
        stream.registerSession(Session.class);
        options.addClientServerChannel("orders")
                .client()
                .connect(
                        server.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "orders")
                                .endpoint());
        options.addClientServerChannel("inbound")
                .server()
                .setBindHost("127.0.0.1")
                .addSendHandler(InboundHandler.class, Go.class)
                .listen();
        var host = ZLinkFrameworkRuntimeTestAccess.start(options);
        try {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(host).toCompletableFuture().join();
            if (!host.isReady()) {
                ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(host)
                        .toCompletableFuture()
                        .join();
            }
            assertTrue(host.isReady());
            return host;
        } catch (RuntimeException | Error failure) {
            host.close();
            throw failure;
        }
    }

    /** The listener accepts the TCP connection and never answers the handshake. */
    private static void connectUnreadyNode(ZLinkFrameworkRuntime host, ServerSocket silent) {
        String endpoint = "tcp://127.0.0.1:" + silent.getLocalPort();
        var node = ZLinkFrameworkRuntimeTestAccess.meshNode(host, MESH);
        node.observePeerAdmissionExpectation(
                        UNREADY_NODE,
                        endpoint,
                        1,
                        ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                        ZLinkMeshNodeObjectRole.SERVER)
                .toCompletableFuture()
                .join();
        node.connectPeer(endpoint, UNREADY_NODE);
    }

    /** Starts the handler with a one-way message, so that no caller waits for its reply. */
    private static AutoCloseable invoke(Place place, ZLinkFrameworkRuntime host) throws Exception {
        switch (place) {
            case ACTOR -> {
                assertInstanceOf(
                        ZLinkActorCreateResult.Created.class,
                        host.actorManager()
                                .getOrCreate("pending-player", "player")
                                .submit()
                                .toCompletableFuture()
                                .get(SETUP_SECONDS, TimeUnit.SECONDS));
                host.actorClient()
                        .sendToActor("pending-player", new Go("go"))
                        .submit()
                        .toCompletableFuture()
                        .get(SETUP_SECONDS, TimeUnit.SECONDS);
                return () -> {};
            }
            case SPOT -> {
                probe.roomId = createSpot(host, "room");
                createSpot(host, "sender");
                return () -> {};
            }
            case STREAM -> {
                int port =
                        URI.create(
                                        host.listenerStatus(ZLinkListenerKind.STREAM, "gateway")
                                                .endpoint())
                                .getPort();
                var client = new Socket("127.0.0.1", port);
                byte[] header =
                        ZLinkStreamHeaderCodec.encode(
                                new ZLinkStreamHeader(
                                        ZLinkStreamMessageKind.SEND,
                                        ZLinkStreamCodec.RAW,
                                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                        Optional.empty(),
                                        "Go",
                                        Map.of(),
                                        Optional.empty()));
                byte[] body = "\"go\"".getBytes(StandardCharsets.UTF_8);
                var frame = ByteBuffer.allocate(6 + header.length + body.length);
                frame.putShort((short) header.length).putInt(body.length).put(header).put(body);
                client.getOutputStream().write(frame.array());
                client.getOutputStream().flush();
                return client;
            }
            case CLIENT_SERVER -> {
                var options = new DefaultZLinkFrameworkOptions();
                options.addClientServerChannel("inbound")
                        .client()
                        .connect(
                                host.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "inbound")
                                        .endpoint());
                var driver = ZLinkFrameworkRuntimeTestAccess.start(options);
                driver.client()
                        .sendToChannel("inbound", new Go("go"))
                        .submit()
                        .toCompletableFuture()
                        .get(SETUP_SECONDS, TimeUnit.SECONDS);
                return driver;
            }
        }
        throw new AssertionError(place);
    }

    private static String createSpot(ZLinkFrameworkRuntime host, String type) throws Exception {
        return host.spotManager()
                .create(type)
                .inMesh(MESH)
                .submit()
                .toCompletableFuture()
                .get(SETUP_SECONDS, TimeUnit.SECONDS)
                .spot()
                .spotId();
    }

    private static void await(String message, BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(SETUP_SECONDS);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, message);
            Thread.sleep(5);
        }
    }

    private static long millisSince(long started) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
    }

    private static String describe(CompletionStage<?> call) {
        try {
            call.toCompletableFuture().join();
            return "completed";
        } catch (CancellationException cancelled) {
            return "CancellationException";
        } catch (CompletionException failure) {
            var cause = failure.getCause();
            return cause instanceof ZLinkFrameworkException framework
                    ? framework.kind().toString()
                    : String.valueOf(cause);
        }
    }

    private static final class Probe {
        final Call call;
        final CompletableFuture<CompletionStage<?>> submitted = new CompletableFuture<>();
        final AtomicInteger received = new AtomicInteger();
        volatile CompletableFuture<Void> admitted = new CompletableFuture<>();
        volatile ZLinkFrameworkRuntime host;
        volatile String roomId;

        Probe(Call call) {
            this.call = call;
        }

        /** The body of every handler: submits the call and stays until the call ends. */
        CompletionStage<Void> handle() {
            CompletionStage<?> pending =
                    switch (call) {
                        case NONE -> CompletableFuture.completedFuture(null);
                        case SEND -> host.client().sendToChannel("orders", new Order("1")).submit();
                        case REQUEST -> {
                            var request =
                                    host.client()
                                            .requestToChannel("orders", new OrderQuery("1"))
                                            .timeout(REQUEST_TIMEOUT)
                                            .submit(String.class);
                            admitted = request.admitted().toCompletableFuture();
                            yield request;
                        }
                        case NODE_REQUEST -> {
                            var request =
                                    host.route()
                                            .requestToNode(MESH, UNREADY_NODE, new OrderQuery("1"))
                                            .timeout(REQUEST_TIMEOUT)
                                            .submit(String.class);
                            admitted = request.admitted().toCompletableFuture();
                            yield request;
                        }
                    };
            submitted.complete(pending);
            return pending.handle((ignored, failure) -> null);
        }
    }

    public record Go(String value) {}

    public record Order(String value) {}

    public record OrderQuery(String value) {}

    public static final class OrderSendHandler implements ZLinkSendHandler<Order> {
        @Override
        public CompletionStage<Void> handle(Order message, ZLinkMessageContext context) {
            probe.received.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class OrderRequestHandler
            implements ZLinkRequestHandler<OrderQuery, String> {
        @Override
        public CompletionStage<String> handle(OrderQuery request, ZLinkMessageContext context) {
            probe.received.incrementAndGet();
            return CompletableFuture.completedFuture(request.value());
        }
    }

    public static final class InboundHandler implements ZLinkSendHandler<Go> {
        @Override
        public CompletionStage<Void> handle(Go message, ZLinkMessageContext context) {
            return probe.handle();
        }
    }

    public static final class RoomHandler implements ZLinkSpotPacketHandler<Room, Go> {
        @Override
        public CompletionStage<Void> handle(Room room, Go message) {
            return probe.handle();
        }
    }

    public static final class PlayerHandler
            implements ZLinkEntrySpotActorSendHandler<Entry, Player, Go> {
        @Override
        public CompletionStage<Void> handle(
                Entry entry, Player player, ZLinkMessageContext context, Go message) {
            return probe.handle();
        }
    }

    public record Player(ZLinkActorContext context) implements ZLinkActor {}

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public record Entry(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        @Override
        public void configure() {
            context.handlers().addHandler(PlayerHandler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public record Room(ZLinkSpotContext context) implements ZLinkSpot<Player> {
        @Override
        public void configure() {
            context.handlers().addHandler(RoomHandler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    /** Sends the message that starts the handler of the room. */
    public static final class Sender implements ZLinkSpot<Player> {
        private final ZLinkSpotContext context;
        private volatile ZLinkTimer timer;

        public Sender(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            return context.addTimer("go", Duration.ofMillis(10), SenderTimer.class, null)
                    .thenAccept(created -> timer = created);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class SenderTimer implements ZLinkSpotTimerHandler<Sender> {
        @Override
        public CompletionStage<Void> handle(Sender sender, ZLinkTimerTick tick) {
            sender.timer.cancel();
            return sender.context().outbound().sendToSpot(probe.roomId, new Go("go")).submit();
        }
    }

    public record Session(ZLinkSessionContext context) implements ZLinkSession {
        @Override
        public CompletionStage<Void> onConnected() {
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
                ZLinkSessionDispatchContext dispatch, ZLinkMessage payload) {
            return probe.handle();
        }
    }
}
