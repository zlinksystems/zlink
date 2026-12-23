package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.sun.management.HotSpotDiagnosticMXBean;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.RepetitionInfo;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.channels.ZLinkRouteMeshRuntimeOptions;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.monitoring.ZLinkPeerState;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkStreamBackendAdapter;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMutation;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityWriteResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamError;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;
import systems.zlink.framework.testsupport.ChildJvm;
import systems.zlink.framework.testsupport.ZLinkHostServing;
import systems.zlink.framework.testsupport.ZLinkStatusAwait;

import java.lang.management.ManagementFactory;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.Socket;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogManager;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

/**
 * Measures the first cross-node Actor Join of a process. Each repetition runs one Join in a new
 * JVM: the Actor starts on node B, the room and the optional Session are on node A.
 */
final class FirstCrossNodeJoinProbeTest {
    private static final int ROUNDS = 20;

    @RepeatedTest(ROUNDS)
    void firstJoinWithoutSession(RepetitionInfo round) throws Exception {
        runRound(round.getCurrentRepetition(), false);
    }

    @RepeatedTest(ROUNDS)
    void firstJoinWithBoundSession(RepetitionInfo round) throws Exception {
        runRound(round.getCurrentRepetition(), true);
    }

    private static void runRound(int round, boolean session) throws Exception {
        String log = "";
        try {
            log =
                    ChildJvm.runInJvm(
                            Child.class,
                            List.of("-Djava.io.tmpdir=" + System.getProperty("java.io.tmpdir")),
                            Boolean.toString(session));
        } catch (AssertionError failure) {
            // ChildJvm puts the whole child output in the failure message.
            log = failure.getMessage();
            throw failure;
        } finally {
            System.out.println(
                    "JOIN round="
                            + round
                            + " "
                            + line(
                                    log,
                                    Child.RESULT,
                                    "ready_to_join_ms=-1 join_to_callback_ms=-1"
                                            + " result=child_failed")
                            + " session="
                            + session);
            System.out.println(
                    "STEPS round="
                            + round
                            + " session="
                            + session
                            + " "
                            + line(log, Child.STEPS, "none"));
        }
    }

    private static String line(String log, String prefix, String missing) {
        return log.lines()
                .filter(line -> line.startsWith(prefix))
                .map(line -> line.substring(prefix.length()))
                .findFirst()
                .orElse(missing);
    }

    /** One process: two hosts and one Join. */
    public static final class Child {
        static final String RESULT = "CHILD_RESULT ";
        static final String STEPS = "CHILD_STEPS ";
        private static final String MESH = "game";
        private static final String GATEWAY = "gateway";
        private static final String ACTOR_ID = "first-player";
        private static final String ROOM_ID = "first-room";
        private static final long SETUP_SECONDS = 30;
        private static final long CALLBACK_SECONDS = 20;
        // A Join whose CUTOVER is lost fails at its default 30 second deadline.
        private static final long LATE_CALLBACK_SECONDS = 15;
        private static final long PROCESS_SECONDS = 120;

        private static final long START_NANOS = System.nanoTime();
        private static final ConcurrentLinkedQueue<String> JOIN_STEPS =
                new ConcurrentLinkedQueue<>();
        private static final CompletableFuture<ZLinkActorJoinCompletion> CALLBACK_STARTED =
                new CompletableFuture<>();
        private static final CompletableFuture<RoutingId> SESSION_CONNECTED =
                new CompletableFuture<>();
        private static volatile long readyNanos;
        private static volatile long joinNanos;
        private static volatile long callbackNanos;

        private Child() {}

        public static void main(String[] args) {
            logToStandardOutput();
            haltAfterProcessLimit();
            String result;
            try {
                result = join(Boolean.parseBoolean(args[0]));
            } catch (Throwable failure) {
                failure.printStackTrace(System.out);
                dumpThreads();
                result = "error_" + failure.getClass().getSimpleName();
            }
            finish(result);
        }

        private static String join(boolean withSession) throws Exception {
            var locations = new ZLinkInMemoryLocationStore();
            var relocations = new InMemoryRelocationStore();
            var a = start("A", options(locations, relocations, null));
            var b =
                    start(
                            "B",
                            options(
                                    locations,
                                    relocations,
                                    a.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH)
                                            .endpoint()));
            ZLinkHostServing.await(a);
            ZLinkHostServing.await(b);
            step("hosts.ready");
            RoutingId ridB = awaitPeer(a);
            RoutingId ridA = awaitPeer(b);
            readyNanos = System.nanoTime();
            step("peers.ready A=" + ridA + " B=" + ridB);

            var room = await(a.spotManager().getOrCreate(ROOM_ID, "room").submit());
            assertEquals(ridA, room.spot().nodeRid());
            // New Actors go to B only. The room already exists on A.
            ((ZLinkRouteMeshRuntimeOptions) a.routeMeshRuntime()).mesh(MESH).setPlacementWeight(0);
            var actor =
                    ((ZLinkActorCreateResult.Created)
                                    await(a.actorManager().create(ACTOR_ID, "player").submit()))
                            .actor();
            assertEquals(ridB, actor.nodeRid());
            step("actor.created");

            Socket client = withSession ? connectStream(a) : null;
            if (withSession) {
                await(a.sessionActors(GATEWAY, await(SESSION_CONNECTED)).bindOrGet(actor));
                step("session.bound");
            }

            var request = a.actorClient().requestToActor(actor.actorId(), new JoinRequest(ROOM_ID));
            joinNanos = System.nanoTime();
            step("join.request");
            request.submit(String.class)
                    .whenComplete(
                            (reply, failure) -> {
                                step("join.request.reply" + outcome(reply, failure));
                                if (failure != null) {
                                    CALLBACK_STARTED.completeExceptionally(failure);
                                }
                            });
            try {
                var completion = CALLBACK_STARTED.get(CALLBACK_SECONDS, TimeUnit.SECONDS);
                return completion instanceof ZLinkActorJoinCompletion.Accepted
                        ? "ok"
                        : "not_accepted_" + completion.getClass().getSimpleName();
            } catch (TimeoutException stalled) {
                step("callback.timeout");
                dumpThreads();
                observeLateCallback(client);
                return "no_callback";
            }
        }

        /** Shows whether a stalled Join ends by itself or when its Session disconnects. */
        private static void observeLateCallback(Socket client) throws Exception {
            if (client != null) {
                client.close();
                step("session.client.closed");
            }
            try {
                var completion = CALLBACK_STARTED.get(LATE_CALLBACK_SECONDS, TimeUnit.SECONDS);
                step("callback.late[" + completion.getClass().getSimpleName() + "]");
            } catch (TimeoutException missing) {
                step("callback.missing");
            }
        }

        private static ZLinkFrameworkRuntime start(
                String name, DefaultZLinkFrameworkOptions options) {
            var backend = tracedBackend(name);
            var construction =
                    new ZLinkFrameworkRuntimeTestAccess.Construction()
                            .aggregateRelocationAuthorityStoreDecorator(
                                    store ->
                                            traced(
                                                    ZLinkLocationRepository.class,
                                                    store,
                                                    name + ".store",
                                                    Set.of(
                                                            "compareExchange",
                                                            "prepareAggregate",
                                                            "commitAggregate")));
            var runtime =
                    ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                            options,
                            backend,
                            ZLinkHandlerActivator.reflection(),
                            null,
                            construction);
            step(name + ".started");
            return runtime;
        }

        private static DefaultZLinkFrameworkOptions options(
                ZLinkInMemoryLocationStore locations,
                InMemoryRelocationStore relocations,
                String peerEndpoint) {
            var options = new DefaultZLinkFrameworkOptions();
            options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
            options.addLocationStore(locations);
            options.addRelocationStore(relocations);
            var node = options.addRouteMesh(MESH);
            node.listen("tcp://127.0.0.1:0");
            node.objects()
                    .server()
                    .addEntrySpot(Entry.class)
                    .addActorFactory(
                            "player",
                            Player.class,
                            PlayerFactory.class,
                            factory -> factory.recreateOnRelocation());
            if (peerEndpoint == null) {
                node.objects()
                        .server()
                        .addSpotFactory("room", Room.class, factory -> factory.disableRelocation());
                var stream = options.addStreamNode(GATEWAY);
                stream.bind("tcp://127.0.0.1:0");
                stream.enableActorDispatch();
                stream.registerSession(GameSession.class);
            } else {
                node.peerConnections().connect(peerEndpoint);
            }
            return options;
        }

        private static RoutingId awaitPeer(ZLinkFrameworkRuntime runtime) throws Exception {
            var ready =
                    ZLinkStatusAwait.matching(
                            runtime.routeMeshRuntime().observe(MESH, 16),
                            mesh ->
                                    mesh.peers().stream()
                                            .anyMatch(
                                                    peer -> peer.state() == ZLinkPeerState.READY));
            return await(ready).peers().getFirst().nodeRid();
        }

        private static Socket connectStream(ZLinkFrameworkRuntime runtime) throws Exception {
            var endpoint =
                    URI.create(
                            runtime.listenerStatus(ZLinkListenerKind.STREAM, GATEWAY).endpoint());
            var client = new Socket("127.0.0.1", endpoint.getPort());
            byte[] header =
                    ZLinkStreamHeaderCodec.encode(
                            new ZLinkStreamHeader(
                                    ZLinkStreamMessageKind.SEND,
                                    ZLinkStreamCodec.RAW,
                                    EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                    Optional.empty(),
                                    "Open",
                                    Map.of(),
                                    Optional.empty()));
            byte[] body = "\"open\"".getBytes(StandardCharsets.UTF_8);
            var frame = ByteBuffer.allocate(6 + header.length + body.length);
            frame.putShort((short) header.length).putInt(body.length).put(header).put(body);
            client.getOutputStream().write(frame.array());
            client.getOutputStream().flush();
            return client;
        }

        private static <T> T await(CompletionStage<T> completion) throws Exception {
            return completion.toCompletableFuture().get(SETUP_SECONDS, TimeUnit.SECONDS);
        }

        /** Traces the mesh node. The stream adapter needs the node that the backend created. */
        private static ZLinkBackendAdapterProvider tracedBackend(String name) {
            var created = new CompletableFuture<ZLinkInternalMeshNode>();
            var backend =
                    ZLinkFrameworkRuntimeTestAccess.withMeshNodeDecorator(
                            new ZLinkJavaBackendAdapterFactory(),
                            node -> {
                                created.complete(node);
                                return traceNode(name, node);
                            });
            return proxy(
                    ZLinkBackendAdapterProvider.class,
                    (method, arguments) -> {
                        Object adapter = method.invoke(backend, arguments);
                        if (!(adapter instanceof ZLinkStreamBackendAdapter streams)) {
                            return adapter;
                        }
                        return proxy(
                                ZLinkStreamBackendAdapter.class,
                                (create, values) -> {
                                    for (int i = 0; i < values.length; i++) {
                                        if (values[i] instanceof ZLinkInternalMeshNode) {
                                            values[i] = created.join();
                                        }
                                    }
                                    return create.invoke(streams, values);
                                });
                    });
        }

        /** Records the relocation commands that this node submits and receives. */
        private static ZLinkInternalMeshNode traceNode(String name, ZLinkInternalMeshNode node) {
            var submitted =
                    traced(
                            ZLinkInternalMeshNode.class,
                            node,
                            name + ".submit",
                            Set.of(
                                    "requestCanonicalActorJoin",
                                    "requestCanonicalRelocationPrepare",
                                    "sendCanonicalRelocationControl",
                                    "sealSessionRelocation",
                                    "sendSessionRelocationRoute",
                                    "sendActorLeft"));
            return proxy(
                    ZLinkInternalMeshNode.class,
                    (method, arguments) -> {
                        if (method.getName().equals("setCanonicalRelocationControlHandler")) {
                            node.setCanonicalRelocationControlHandler(
                                    traced(
                                            ZLinkInternalMeshNode.CanonicalRelocationControlHandler
                                                    .class,
                                            (ZLinkInternalMeshNode
                                                            .CanonicalRelocationControlHandler)
                                                    arguments[0],
                                            name + ".receive",
                                            Set.of("handleRecord", "claimPrepare")));
                            return null;
                        }
                        return method.invoke(submitted, arguments);
                    });
        }

        /** Records the start and the end of the named asynchronous calls. */
        private static <T> T traced(Class<T> type, T target, String owner, Set<String> names) {
            return proxy(
                    type,
                    (method, arguments) -> {
                        if (!names.contains(method.getName())) {
                            return method.invoke(target, arguments);
                        }
                        String call = owner + "." + method.getName() + command(arguments);
                        step(call);
                        Object result = method.invoke(target, arguments);
                        if (result instanceof CompletionStage<?> stage) {
                            stage.whenComplete(
                                    (value, failure) ->
                                            step(call + ".done" + outcome(value, failure)));
                        }
                        return result;
                    });
        }

        private interface Call {
            Object invoke(java.lang.reflect.Method method, Object[] arguments) throws Exception;
        }

        private static <T> T proxy(Class<T> type, Call call) {
            return type.cast(
                    Proxy.newProxyInstance(
                            type.getClassLoader(),
                            new Class<?>[] {type},
                            (proxy, method, arguments) -> {
                                try {
                                    return call.invoke(method, arguments);
                                } catch (InvocationTargetException failure) {
                                    throw failure.getCause();
                                }
                            }));
        }

        /** Names the relocation command or the Store change, for example [RELOCATION_CUTOVER]. */
        private static String command(Object[] arguments) throws Exception {
            for (Object argument : arguments) {
                if (argument instanceof ZLinkAuthorityMutation) {
                    return "[" + argument.getClass().getSimpleName() + "]";
                }
                Object record =
                        argument
                                        instanceof
                                        ZLinkServiceM6AWireCodec.CanonicalRelocationPacket packet
                                ? packet.record()
                                : argument;
                if (record != null && record.getClass().getSimpleName().equals("ServiceRecord")) {
                    return "[" + record.getClass().getMethod("getCommandCase").invoke(record) + "]";
                }
            }
            return "";
        }

        private static String outcome(Object value, Throwable failure) {
            if (failure != null) return "(" + failure + ")";
            return value instanceof ZLinkAuthorityWriteResult
                    ? "[" + value.getClass().getSimpleName() + "]"
                    : "";
        }

        private static void step(String name) {
            long now = System.nanoTime();
            long joined = joinNanos;
            if (joined != 0) {
                JOIN_STEPS.add(name.replace(' ', '_') + "=" + millis(now - joined));
            }
            System.out.println("STEP " + millis(now - START_NANOS) + "ms " + name);
        }

        private static long millis(long nanos) {
            return TimeUnit.NANOSECONDS.toMillis(nanos);
        }

        private static void finish(String result) {
            long joined = joinNanos;
            long called = callbackNanos;
            System.out.println(
                    RESULT
                            + "ready_to_join_ms="
                            + (joined == 0 ? -1 : millis(joined - readyNanos))
                            + " join_to_callback_ms="
                            + (called == 0 ? -1 : millis(called - joined))
                            + " result="
                            + result);
            System.out.println(STEPS + String.join(" ", JOIN_STEPS));
            System.out.flush();
            Runtime.getRuntime().halt(result.equals("ok") ? 0 : 1);
        }

        /** Ends the process if a host start or a wait without its own limit does not return. */
        private static void haltAfterProcessLimit() {
            var limit =
                    new Thread(
                            () -> {
                                try {
                                    TimeUnit.SECONDS.sleep(PROCESS_SECONDS);
                                } catch (InterruptedException stopped) {
                                    return;
                                }
                                dumpThreads();
                                finish("process_timeout");
                            },
                            "probe-process-limit");
            limit.setDaemon(true);
            limit.start();
        }

        /** Prints every platform and virtual thread. */
        private static void dumpThreads() {
            try {
                Path file = Files.createTempDirectory("zlink-first-join-").resolve("threads.txt");
                ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class)
                        .dumpThreads(
                                file.toAbsolutePath().toString(),
                                HotSpotDiagnosticMXBean.ThreadDumpFormat.TEXT_PLAIN);
                System.out.println("THREAD DUMP");
                System.out.println(Files.readString(file, StandardCharsets.UTF_8));
                Files.delete(file);
                Files.delete(file.getParent());
            } catch (Exception failure) {
                failure.printStackTrace(System.out);
            }
        }

        /** Sends the framework log, with the message flow records, to standard output. */
        private static void logToStandardOutput() {
            LogManager.getLogManager().reset();
            var root = Logger.getLogger("");
            root.setLevel(Level.INFO);
            root.addHandler(
                    new Handler() {
                        @Override
                        public void publish(LogRecord record) {
                            System.out.println(
                                    "LOG "
                                            + millis(System.nanoTime() - START_NANOS)
                                            + "ms "
                                            + record.getLevel()
                                            + " "
                                            + record.getLoggerName()
                                            + " "
                                            + new java.util.logging.SimpleFormatter()
                                                    .formatMessage(record));
                            if (record.getThrown() != null) {
                                record.getThrown().printStackTrace(System.out);
                            }
                        }

                        @Override
                        public void flush() {}

                        @Override
                        public void close() {}
                    });
        }
    }

    public record JoinRequest(String spotId) {}

    public record Player(ZLinkActorContext context) implements ZLinkActor {
        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion completion) {
            Child.callbackNanos = System.nanoTime();
            Child.step("callback.start[" + completion.getClass().getSimpleName() + "]");
            Child.step("callback.end");
            Child.CALLBACK_STARTED.complete(completion);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            Child.step("actor.factory");
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public record Entry(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        @Override
        public void configure() {
            context.handlers().addHandler(JoinHandler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            Child.step("B.entry.onLeaveActor");
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class JoinHandler
            implements ZLinkEntrySpotActorRequestHandler<Entry, Player, JoinRequest, String> {
        @Override
        public CompletionStage<String> handle(
                Entry spot, Player actor, ZLinkMessageContext context, JoinRequest request) {
            Child.step("B.handler.join");
            actor.context().joinSpot(request.spotId()).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public record Room(ZLinkSpotContext context) implements ZLinkSpot<Player> {
        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            Child.step("A.room.onActorJoin");
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            Child.step("A.room.onJoinedActor");
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public record GameSession(ZLinkSessionContext context) implements ZLinkSession {
        @Override
        public CompletionStage<Void> onConnected() {
            Child.SESSION_CONNECTED.complete(context.routingId().orElseThrow());
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDisconnected() {
            Child.step("A.session.onDisconnected");
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onError(ZLinkStreamError error) {
            return CompletableFuture.completedFuture(null);
        }
    }
}
