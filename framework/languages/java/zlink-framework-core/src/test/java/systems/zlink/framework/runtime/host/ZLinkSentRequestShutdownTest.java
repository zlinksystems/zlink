package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.channels.ZLinkRequestCall;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.channels.ZLinkRequestStage;
import systems.zlink.framework.channels.ZLinkRouteMessageContext;
import systems.zlink.framework.channels.ZLinkRouteRequestHandler;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.handlers.ZLinkSpotActorRequest;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.binding.ZLinkJavaRawMeshNodeTestAccess;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreLifetime;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkInstanceSpot;
import systems.zlink.framework.spots.ZLinkInstanceSpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotCreateResponse;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;
import systems.zlink.framework.testsupport.ZLinkStatusAwait;

import java.io.OutputStream;
import java.io.PrintStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.UnaryOperator;

/**
 * Host relocation flow §14 step 3: Shutdown completes the requests the host already sent, up to its
 * deadline. Every order is fixed by a signal: the handler's entry, the drain stage the host reports
 * on standard error, and the result of Shutdown.
 */
@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class ZLinkSentRequestShutdownTest {
    private static final String MESH = "sent-requests";
    private static final String CHANNEL = "sent-requests-channel";
    private static final String CLIENT_SERVER = "sent-requests-client-server";
    private static final RoutingId SOURCE = RoutingId.from("sent-requests-source");
    private static final RoutingId TARGET = RoutingId.from("sent-requests-target");
    private static final String ROOM = "sent-requests-room";
    private static final String PLAYER = "sent-requests-player";
    private static final String DEVICE = "sent-requests-device";
    private static final Duration LONG = Duration.ofSeconds(20);
    private static final Map<String, Gate> GATES = new ConcurrentHashMap<>();

    /** The kinds of request an application can send. */
    enum Kind {
        CLIENT_SERVER {
            @Override
            ZLinkRequestCall call(ZLinkFrameworkRuntime from, RoutingId owner, Ask ask) {
                return from.client()
                        .requestToChannel(ZLinkSentRequestShutdownTest.CLIENT_SERVER, ask);
            }
        },
        MESH_CHANNEL {
            @Override
            ZLinkRequestCall call(ZLinkFrameworkRuntime from, RoutingId owner, Ask ask) {
                return from.route().requestToChannel(CHANNEL, ask);
            }
        },
        MESH_NODE {
            @Override
            ZLinkRequestCall call(ZLinkFrameworkRuntime from, RoutingId owner, Ask ask) {
                return from.route().requestToNode(MESH, owner, ask);
            }
        },
        USER_SPOT {
            @Override
            ZLinkRequestCall call(ZLinkFrameworkRuntime from, RoutingId owner, Ask ask) {
                return from.route().requestToSpot(ROOM, ask).inMesh(MESH);
            }
        },
        INSTANCE_SPOT {
            @Override
            ZLinkRequestCall call(ZLinkFrameworkRuntime from, RoutingId owner, Ask ask) {
                return from.route().requestToSpot(DEVICE, ask).instanceSpot("device").inMesh(MESH);
            }
        },
        ACTOR {
            @Override
            ZLinkRequestCall call(ZLinkFrameworkRuntime from, RoutingId owner, Ask ask) {
                return null;
            }

            @Override
            ZLinkRequestStage<Answer> submit(ZLinkFrameworkRuntime from, RoutingId owner, Ask ask) {
                return from.actorClient()
                        .requestToActor(PLAYER, ask)
                        .timeout(LONG)
                        .submit(Answer.class);
            }
        };

        abstract ZLinkRequestCall call(ZLinkFrameworkRuntime from, RoutingId owner, Ask ask);

        ZLinkRequestStage<Answer> submit(ZLinkFrameworkRuntime from, RoutingId owner, Ask ask) {
            return call(from, owner, ask).timeout(LONG).submit(Answer.class);
        }
    }

    /** Creating or closing an object of another host is a sent request too. */
    enum ObjectOperation {
        CREATE_ACTOR("create late-player") {
            @Override
            CompletableFuture<?> submit(ZLinkFrameworkRuntime from, Duration timeout) {
                return from.actorManager()
                        .create("late-player", "player")
                        .timeout(timeout)
                        .submit()
                        .toCompletableFuture();
            }
        },
        CREATE_SPOT("create late-room") {
            @Override
            CompletableFuture<?> submit(ZLinkFrameworkRuntime from, Duration timeout) {
                return from.spotManager()
                        .getOrCreate("late-room", "room")
                        .timeout(timeout)
                        .submit()
                        .toCompletableFuture();
            }
        },
        CLOSE_SPOT("close " + ROOM) {
            @Override
            CompletableFuture<?> submit(ZLinkFrameworkRuntime from, Duration timeout)
                    throws Exception {
                // The close call has no timeout of its own: it has the default of its host.
                var room = await(from.spotManager().find(ROOM)).orElseThrow();
                return from.spotManager().close(room).toCompletableFuture();
            }
        };

        /** The gate that holds this operation on the target. */
        final String key;

        ObjectOperation(String key) {
            this.key = key;
        }

        abstract CompletableFuture<?> submit(ZLinkFrameworkRuntime from, Duration timeout)
                throws Exception;

        CompletableFuture<?> submit(ZLinkFrameworkRuntime from) throws Exception {
            return submit(from, LONG);
        }
    }

    private PrintStream originalError;
    private final CompletableFuture<Void> sentRequestWait = new CompletableFuture<>();
    private final AtomicBoolean drainContinued = new AtomicBoolean();

    @BeforeEach
    void observeDrainStages() {
        GATES.clear();
        originalError = System.err;
        System.setErr(
                new PrintStream(OutputStream.nullOutputStream(), true, StandardCharsets.UTF_8) {
                    @Override
                    public void println(String line) {
                        originalError.println(line);
                        if (line.contains("stage=sent_requests transition=started"))
                            sentRequestWait.complete(null);
                        if (line.contains("stage=server_stream transition=started"))
                            drainContinued.set(true);
                    }
                });
    }

    @AfterEach
    void restoreError() {
        System.setErr(originalError);
        GATES.values().forEach(gate -> gate.answer().complete(null));
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    void replyInsideTheDeadlineCompletesASentRequest(Kind kind) throws Exception {
        try (var hosts = Hosts.connected()) {
            hosts.warmUp(kind);
            var gate = gate("held");
            var reply = kind.submit(hosts.source, TARGET, new Ask("held")).toCompletableFuture();
            await(gate.entered());

            var shutdown = hosts.source.shutdown(LONG).toCompletableFuture();
            // Without the wait the host stops, or the request fails, while the handler is held.
            CompletableFuture.anyOf(sentRequestWait, shutdown, settled(reply))
                    .get(LONG.toSeconds(), TimeUnit.SECONDS);
            assertFalse(shutdown.isDone(), "the host stopped before its sent request ended");
            gate.answer().complete(null);

            assertEquals(new Answer("held"), await(reply));
            assertStopped(await(shutdown));
        }
    }

    @ParameterizedTest
    @EnumSource(ObjectOperation.class)
    void replyInsideTheDeadlineCompletesASentObjectOperation(ObjectOperation operation)
            throws Exception {
        try (var hosts = Hosts.connected()) {
            var gate = gate(operation.key);
            var reply = operation.submit(hosts.source);
            await(gate.entered());

            var shutdown = hosts.source.shutdown(LONG).toCompletableFuture();
            CompletableFuture.anyOf(sentRequestWait, shutdown, settled(reply))
                    .get(LONG.toSeconds(), TimeUnit.SECONDS);
            assertFalse(shutdown.isDone(), "the host stopped before its sent request ended");
            gate.answer().complete(null);

            await(reply);
            assertStopped(await(shutdown));
        }
    }

    /**
     * The reply of the target is one step of the operation the application holds. The transport's
     * request has ended here and the application has no result yet, so Shutdown still waits.
     */
    @ParameterizedTest
    @EnumSource(ObjectOperation.class)
    void replyThatHasNotReachedTheApplicationHoldsShutdown(ObjectOperation operation)
            throws Exception {
        var held = new HeldReply();
        try (var hosts = Hosts.connected(true, held::observe, LONG)) {
            var gate = gate(operation.key);
            var reply = operation.submit(hosts.source);
            await(gate.entered());
            var shutdown = hosts.source.shutdown(LONG).toCompletableFuture();
            await(sentRequestWait);
            gate.answer().complete(null);
            await(held.arrived);

            // This asks the count itself, so the answer does not depend on how far Shutdown is.
            assertFalse(
                    ZLinkFrameworkRuntimeTestAccess.meshNode(hosts.source, MESH)
                            .awaitSentRequests()
                            .toCompletableFuture()
                            .isDone(),
                    "Shutdown stopped waiting before the application had its result");
            assertFalse(reply.isDone());
            assertFalse(shutdown.isDone());
            held.release.complete(null);

            await(reply);
            assertStopped(await(shutdown));
        } finally {
            held.release.complete(null);
        }
    }

    @ParameterizedTest
    @EnumSource(ObjectOperation.class)
    void cancelledObjectOperationDoesNotHoldShutdown(ObjectOperation operation) throws Exception {
        try (var hosts = Hosts.connected()) {
            var gate = gate(operation.key);
            var reply = operation.submit(hosts.source);
            await(gate.entered());
            assertTrue(reply.cancel(false));

            // Shorter than the operation's own timeout, which would end the wait as well.
            assertStopped(await(hosts.source.shutdown(LONG.dividedBy(2))));
            assertThrows(CancellationException.class, reply::join);
        }
    }

    @ParameterizedTest
    @EnumSource(ObjectOperation.class)
    void timedOutObjectOperationDoesNotHoldShutdown(ObjectOperation operation) throws Exception {
        var timeout = Duration.ofSeconds(5);
        try (var hosts = Hosts.connected(true, UnaryOperator.identity(), timeout)) {
            var gate = gate(operation.key);
            var reply = operation.submit(hosts.source, timeout);
            // The target has the request, so the operation times out as a sent one.
            await(gate.entered());

            assertStopped(await(hosts.source.shutdown(LONG)));
            assertFailure(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, reply);
        }
    }

    @ParameterizedTest
    @EnumSource(ObjectOperation.class)
    void deadlineEndsASentObjectOperationWithShuttingDown(ObjectOperation operation)
            throws Exception {
        try (var hosts = Hosts.connected()) {
            var gate = gate(operation.key);
            var reply = operation.submit(hosts.source);
            await(gate.entered());

            var result = await(hosts.source.shutdown(Duration.ofSeconds(1)));

            assertShuttingDown(reply);
            assertForcedByDeadline(hosts.source, hosts.sourceStoreLifetime, result);
            assertFalse(drainContinued.get(), "the drain continued behind the forced stop");
        }
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    void deadlineEndsASentRequestWithShuttingDown(Kind kind) throws Exception {
        try (var hosts = Hosts.connected()) {
            hosts.warmUp(kind);
            var gate = gate("held");
            var reply = kind.submit(hosts.source, TARGET, new Ask("held")).toCompletableFuture();
            await(gate.entered());

            var result = await(hosts.source.shutdown(Duration.ofSeconds(1)));

            assertShuttingDown(reply);
            assertForcedByDeadline(hosts.source, hosts.sourceStoreLifetime, result);
            assertFalse(drainContinued.get(), "the drain continued behind the forced stop");
        }
    }

    /** Closing the host without Shutdown does not wait for a reply. */
    @ParameterizedTest
    @EnumSource(Kind.class)
    void closeEndsASentRequestWithShuttingDown(Kind kind) throws Exception {
        try (var hosts = Hosts.connected()) {
            hosts.warmUp(kind);
            var gate = gate("held");
            var reply = kind.submit(hosts.source, TARGET, new Ask("held")).toCompletableFuture();
            await(gate.entered());

            closeWithoutWaiting(hosts.source);

            assertShuttingDown(reply);
        }
    }

    @ParameterizedTest
    @EnumSource(ObjectOperation.class)
    void closeEndsASentObjectOperationWithShuttingDown(ObjectOperation operation) throws Exception {
        try (var hosts = Hosts.connected()) {
            var gate = gate(operation.key);
            var reply = operation.submit(hosts.source);
            await(gate.entered());

            closeWithoutWaiting(hosts.source);

            assertShuttingDown(reply);
        }
    }

    /** Closing stops the discovered connections before it closes the client. */
    @Test
    void closeEndsARequestToADiscoveredServerWithShuttingDown() throws Exception {
        var locations = new ZLinkInMemoryLocationRepository();
        var options = options(SOURCE, locations);
        options.addClientServerChannel(CLIENT_SERVER).client();
        try (var target = start(server(TARGET, locations));
                var source = start(options)) {
            var gate = gate("held");
            var reply =
                    Kind.CLIENT_SERVER
                            .submit(source, TARGET, new Ask("held"))
                            .toCompletableFuture();
            await(gate.entered());

            try {
                closeWithoutWaiting(source);

                assertShuttingDown(reply);
            } finally {
                gate.answer().complete(null);
            }
        }
    }

    @ParameterizedTest
    @EnumSource(Kind.class)
    void cancelledRequestDoesNotHoldShutdown(Kind kind) throws Exception {
        try (var hosts = Hosts.connected()) {
            hosts.warmUp(kind);
            var gate = gate("held");
            var reply = kind.submit(hosts.source, TARGET, new Ask("held")).toCompletableFuture();
            await(gate.entered());
            assertTrue(reply.cancel(false));

            assertStopped(await(hosts.source.shutdown(LONG)));
            assertThrows(CancellationException.class, reply::join);
        }
    }

    /** A MeshNode is no peer of itself (Channel messaging §3), so it cannot ask itself. */
    @ParameterizedTest
    @EnumSource(
            value = Kind.class,
            mode = EnumSource.Mode.EXCLUDE,
            names = {"MESH_CHANNEL", "MESH_NODE"})
    void requestToTheOwnHostCompletesInsideShutdown(Kind kind) throws Exception {
        try (var host = Hosts.single()) {
            host.warmUp(kind);
            var gate = gate("own");
            var reply = kind.submit(host.source, SOURCE, new Ask("own")).toCompletableFuture();
            await(gate.entered());

            var shutdown = host.source.shutdown(LONG).toCompletableFuture();
            assertFalse(shutdown.isDone());
            gate.answer().complete(null);

            assertEquals(new Answer("own"), await(reply));
            assertStopped(await(shutdown));
        }
    }

    @Test
    void clientServerRequestWaitingForAConnectionDoesNotHoldShutdown() throws Exception {
        try (var source = client("tcp://127.0.0.1:" + unusedPort())) {
            var request = Kind.CLIENT_SERVER.submit(source, TARGET, new Ask("waiting"));
            assertFalse(request.admitted().toCompletableFuture().isDone());

            assertStopped(await(source.shutdown(LONG)));
            assertShuttingDown(request.toCompletableFuture());
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = Kind.class,
            names = {"USER_SPOT", "INSTANCE_SPOT", "ACTOR"})
    void routedRequestWaitingForPeerEndsWhenItsMeshNodeCloses(Kind kind) throws Exception {
        try (var hosts = Hosts.connected()) {
            var sourceNode = ZLinkFrameworkRuntimeTestAccess.meshNode(hosts.source, MESH);
            var targetNode = ZLinkFrameworkRuntimeTestAccess.meshNode(hosts.target, MESH);
            var targetStatus = targetNode.status();
            sourceNode.markPeerConnectionNotRequired(
                    TARGET, targetStatus.localEndpoint(), targetStatus.lifecycleGeneration());
            sourceNode.connectionIntentIds().forEach(sourceNode::removePeerConnection);
            awaitNoAdmittedPeer(sourceNode, TARGET);

            var request =
                    kind.submit(hosts.source, TARGET, new Ask("node-close-" + kind))
                            .toCompletableFuture();
            awaitPendingRoutedRequest(hosts.source, kind);
            awaitPeerObserver(sourceNode, TARGET);
            assertFalse(request.isDone());

            sourceNode.close();

            var failure =
                    assertThrows(ExecutionException.class, () -> request.get(5, TimeUnit.SECONDS));
            assertEquals(
                    kind == Kind.ACTOR
                            ? ZLinkFrameworkErrorKind.SHUTTING_DOWN
                            : ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        }
    }

    @Test
    void meshRequestWaitingForAConnectionDoesNotHoldShutdown() throws Exception {
        // The endpoint takes the connection and never answers, so the attempt neither ends nor
        // fails.
        try (var silent = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
                var source = meshClient("tcp://127.0.0.1:" + silent.getLocalPort())) {
            var request = Kind.MESH_NODE.submit(source, TARGET, new Ask("waiting"));
            assertFalse(request.admitted().toCompletableFuture().isDone());

            assertStopped(await(source.shutdown(LONG)));
            assertShuttingDown(request.toCompletableFuture());
        }
    }

    @Test
    void clientServerRequestAdmittedLateIsWaitedFor() throws Exception {
        int port = unusedPort();
        try (var source = client("tcp://127.0.0.1:" + port)) {
            var gate = gate("late");
            var request = Kind.CLIENT_SERVER.submit(source, TARGET, new Ask("late"));
            assertFalse(request.admitted().toCompletableFuture().isDone());
            var options = new DefaultZLinkFrameworkOptions();
            options.addClientServerChannel(CLIENT_SERVER)
                    .server()
                    .setBindHost("127.0.0.1")
                    .addRequestHandler(ChannelHandler.class, Ask.class, Answer.class)
                    .listen(port);
            try (var target = ZLinkFrameworkRuntimeTestAccess.start(options)) {
                await(request.admitted());
                await(gate.entered());
                var reply = request.toCompletableFuture();

                var shutdown = source.shutdown(LONG).toCompletableFuture();
                CompletableFuture.anyOf(sentRequestWait, shutdown, settled(reply))
                        .get(LONG.toSeconds(), TimeUnit.SECONDS);
                assertFalse(shutdown.isDone(), "the host stopped before its sent request ended");
                gate.answer().complete(null);

                assertEquals(new Answer("late"), await(reply));
                assertStopped(await(shutdown));
            }
        }
    }

    /** The accepted handler that called Shutdown has a request out, and ends with its reply. */
    @Test
    void handlerThatCalledShutdownReceivesTheReplyOfItsRequest() throws Exception {
        try (var hosts = Hosts.connected(false)) {
            hosts.warmUp(Kind.MESH_NODE);
            var remote = gate("remote");
            var stopping = new CompletableFuture<CompletionStage<?>>();
            gate("caller")
                    .replaceWith(
                            ask -> {
                                var reply =
                                        Kind.MESH_NODE.submit(
                                                hosts.source, TARGET, new Ask("remote"));
                                stopping.complete(hosts.source.shutdown(LONG));
                                return reply;
                            });
            var called = Kind.MESH_NODE.submit(hosts.target, SOURCE, new Ask("caller"));
            await(remote.entered());
            var shutdown = await(stopping).toCompletableFuture();
            remote.answer().complete(null);

            assertEquals(new Answer("remote"), await(called));
            assertStopped((ZLinkFrameworkTerminationResult) await(shutdown));
        }
    }

    /** The remote handler asks the stopping host back. It gets a refusal, so neither side waits. */
    @Test
    void remoteHandlerThatAsksTheStoppingHostDoesNotBlockIt() throws Exception {
        try (var hosts = Hosts.connected(false)) {
            hosts.warmUp(Kind.MESH_NODE);
            var remote = gate("remote");
            var back = new CompletableFuture<Throwable>();
            remote.replaceWith(
                    ask ->
                            remote.answer()
                                    .thenCompose(
                                            ignored ->
                                                    Kind.MESH_NODE.submit(
                                                            hosts.target, SOURCE, new Ask("back")))
                                    .handle(
                                            (value, failure) -> {
                                                back.complete(failure);
                                                return new Answer("refused");
                                            }));
            var reply = Kind.MESH_NODE.submit(hosts.source, TARGET, new Ask("remote"));
            await(remote.entered());
            var shutdown = hosts.source.shutdown(LONG).toCompletableFuture();
            CompletableFuture.anyOf(sentRequestWait, shutdown)
                    .get(LONG.toSeconds(), TimeUnit.SECONDS);
            assertFalse(shutdown.isDone());
            remote.answer().complete(null);

            assertEquals(new Answer("refused"), await(reply));
            assertInstanceOf(Throwable.class, await(back));
            assertStopped(await(shutdown));
        }
    }

    private record Hosts(
            ZLinkFrameworkRuntime source,
            ZLinkFrameworkRuntime target,
            ZLinkStoreLifetime sourceStoreLifetime)
            implements AutoCloseable {
        /** A source that owns nothing, and the target that answers every kind of request. */
        static Hosts connected() throws Exception {
            return connected(true);
        }

        /** An object Client registers no Node handler, so a source that is asked back is none. */
        static Hosts connected(boolean objectClient) throws Exception {
            return connected(objectClient, UnaryOperator.identity(), LONG);
        }

        static Hosts connected(
                boolean objectClient,
                UnaryOperator<ZLinkInternalMeshNode> sourceNode,
                Duration sourceDefaultTimeout)
                throws Exception {
            var locations = new ZLinkInMemoryLocationRepository();
            var target = start(server(TARGET, locations));
            try {
                var options = options(SOURCE, locations);
                options.setDefaultRequestTimeout(sourceDefaultTimeout);
                var mesh =
                        options.addRouteMesh(MESH).setRoutingId(SOURCE).listen("tcp://127.0.0.1:0");
                mesh.channelName(CHANNEL).client();
                if (objectClient) mesh.objects().client();
                else mesh.addRouteRequestHandler(NodeHandler.class, Ask.class, Answer.class);
                mesh.peerConnections()
                        .connect(TARGET, endpoint(target, ZLinkListenerKind.ROUTE_MESH, MESH));
                options.addClientServerChannel(CLIENT_SERVER)
                        .client()
                        .connect(endpoint(target, ZLinkListenerKind.CLIENT_SERVER, CLIENT_SERVER));
                var source =
                        ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(
                                ZLinkFrameworkRuntimeTestAccess.startHost(
                                        options,
                                        ZLinkFrameworkRuntimeTestAccess.withMeshNodeDecorator(
                                                new ZLinkJavaBackendAdapterFactory(), sourceNode)));
                await(
                        ZLinkStatusAwait.matching(
                                source.routeMeshRuntime().observe(MESH, 64),
                                status -> status.readyPeerCount() == 1));
                return new Hosts(source, target, options.registration().locations().storeLifetime())
                        .withObjects(target, TARGET);
            } catch (Exception | Error failure) {
                target.close();
                throw failure;
            }
        }

        static Hosts single() throws Exception {
            var options = server(SOURCE, new ZLinkInMemoryLocationRepository());
            var host = start(options);
            return new Hosts(host, host, options.registration().locations().storeLifetime())
                    .withObjects(host, SOURCE);
        }

        private Hosts withObjects(ZLinkFrameworkRuntime owner, RoutingId rid) throws Exception {
            assertEquals(
                    rid,
                    await(owner.spotManager().getOrCreate(ROOM, "room").submit()).spot().nodeRid());
            assertInstanceOf(
                    ZLinkActorCreateResult.Created.class,
                    await(owner.actorManager().create(PLAYER, "player").submit()));
            return this;
        }

        /** A completed request. Shutdown must not wait for it again. */
        void warmUp(Kind kind) throws Exception {
            gate("warmup").answer().complete(null);
            assertEquals(
                    new Answer("warmup"),
                    await(
                            kind.submit(
                                    source,
                                    source == target ? SOURCE : TARGET,
                                    new Ask("warmup"))));
        }

        @Override
        public void close() {
            GATES.values().forEach(gate -> gate.answer().complete(null));
            source.close();
            target.close();
        }
    }

    private static DefaultZLinkFrameworkOptions options(
            RoutingId rid, ZLinkInMemoryLocationRepository locations) {
        var options = new DefaultZLinkFrameworkOptions();
        if (rid.equals(SOURCE)) {
            // Only the stopping host reports its drain stages.
            options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        }
        if (locations != null) {
            // Keep periodic discovery scans and lease renewals outside the short shutdown deadline.
            options.configureLocations().setPollingInterval(Duration.ofSeconds(30));
            options.configureLocations().setOwnerLeaseRenewInterval(Duration.ofSeconds(30));
            options.configureLocations().setOwnerLeaseTtl(Duration.ofSeconds(60));
            options.configureLocations().setOwnerIsolationTimeout(Duration.ofMinutes(2));
            options.addLocationStore(locations);
        }
        return options;
    }

    private static DefaultZLinkFrameworkOptions server(
            RoutingId rid, ZLinkInMemoryLocationRepository locations) {
        var options = options(rid, locations);
        var mesh =
                options.addRouteMesh(MESH)
                        .setRoutingId(rid)
                        .listen("tcp://127.0.0.1:0")
                        .addRouteRequestHandler(NodeHandler.class, Ask.class, Answer.class);
        mesh.channelName(CHANNEL)
                .server()
                .addRequestHandler(ChannelHandler.class, Ask.class, Answer.class);
        mesh.objects()
                .server()
                .addEntrySpot(Entry.class)
                .addSpotFactory("room", Room.class, factory -> factory.disableRelocation())
                .addInstanceSpotFactory(
                        "device", Device.class, factory -> factory.disableRelocation())
                .addActorFactory(
                        "player",
                        Player.class,
                        PlayerFactory.class,
                        factory -> factory.disableRelocation());
        var clientServer = options.addClientServerChannel(CLIENT_SERVER);
        clientServer
                .server()
                .setBindHost("127.0.0.1")
                .addRequestHandler(ChannelHandler.class, Ask.class, Answer.class)
                .listen();
        if (rid.equals(SOURCE)) clientServer.client();
        return options;
    }

    private static ZLinkFrameworkRuntime client(String endpoint) throws Exception {
        var options = options(SOURCE, null);
        options.addClientServerChannel(CLIENT_SERVER).client().connect(endpoint);
        return start(options);
    }

    private static ZLinkFrameworkRuntime meshClient(String endpoint) {
        var options = options(SOURCE, null);
        options.addRouteMesh(MESH)
                .setRoutingId(SOURCE)
                .listen("tcp://127.0.0.1:0")
                .peerConnections()
                .connect(TARGET, endpoint);
        return start(options);
    }

    private static ZLinkFrameworkRuntime start(DefaultZLinkFrameworkOptions options) {
        return ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(
                ZLinkFrameworkRuntimeTestAccess.start(options));
    }

    private static String endpoint(
            ZLinkFrameworkRuntime host, ZLinkListenerKind kind, String name) {
        return host.listenerStatus(kind, name).endpoint();
    }

    private static int unusedPort() throws Exception {
        try (var socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
            return socket.getLocalPort();
        }
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(LONG.toSeconds() + 5, TimeUnit.SECONDS);
    }

    private static void awaitPendingRoutedRequest(ZLinkFrameworkRuntime host, Kind kind) {
        var operations =
                kind == Kind.ACTOR
                        ? ZLinkFrameworkRuntimeTestAccess.spots(host)
                                .primaryNode()
                                .operationRegistry()
                        : ZLinkFrameworkRuntimeTestAccess.channels(host).spotRequestOperations();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (operations.pendingCount() == 0 && System.nanoTime() < deadline) Thread.yield();
        assertTrue(operations.pendingCount() > 0, "Routed request was not registered");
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
                                                && peer.state() == MeshPeerState.ADMITTED));
    }

    private static void awaitPeerObserver(ZLinkInternalMeshNode node, RoutingId peerRid) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!ZLinkJavaRawMeshNodeTestAccess.observesPeer(node, peerRid)
                && System.nanoTime() < deadline) Thread.yield();
        assertTrue(
                ZLinkJavaRawMeshNodeTestAccess.observesPeer(node, peerRid),
                "Request did not register its peer lifecycle observer");
    }

    /** Closes the host while a reply is still held, and checks that it never began the wait. */
    private void closeWithoutWaiting(ZLinkFrameworkRuntime host) throws Exception {
        await(CompletableFuture.runAsync(host::close));
        assertFalse(sentRequestWait.isDone(), "close waited for a reply");
    }

    private static CompletableFuture<Void> settled(CompletableFuture<?> stage) {
        return stage.handle((value, failure) -> null);
    }

    private static void assertStopped(ZLinkFrameworkTerminationResult result) {
        assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, result.outcome(), result::toString);
    }

    private static void assertForcedByDeadline(
            ZLinkFrameworkRuntime source,
            ZLinkStoreLifetime storeLifetime,
            ZLinkFrameworkTerminationResult result)
            throws Exception {
        var outcome = await(source.hostStop.result());
        boolean handedOff = storeLifetime != null && storeLifetime.handedOff();
        String diagnostics =
                "result=" + result + ", handedOff=" + handedOff + ", failure=" + outcome.failure();
        assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, result.outcome(), diagnostics);
        assertEquals(
                ZLinkFrameworkTerminationReason.DEADLINE_EXCEEDED, result.reason(), diagnostics);
    }

    private static void assertShuttingDown(CompletableFuture<?> reply) {
        assertFailure(ZLinkFrameworkErrorKind.SHUTTING_DOWN, reply);
    }

    private static void assertFailure(ZLinkFrameworkErrorKind kind, CompletableFuture<?> reply) {
        var failure = assertThrows(ExecutionException.class, () -> await(reply));
        assertEquals(
                kind, assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
    }

    /** Holds the reply of an object request between its transport and the application's result. */
    private static final class HeldReply {
        private static final Set<String> REQUESTS =
                Set.of(
                        "requestActorCreate",
                        "requestAcceptedActorCreate",
                        "requestUserSpotCreate",
                        "requestAcceptedUserSpotCreate",
                        "requestUserSpotClose");
        private final CompletableFuture<Void> arrived = new CompletableFuture<>();
        private final CompletableFuture<Void> release = new CompletableFuture<>();

        ZLinkInternalMeshNode observe(ZLinkInternalMeshNode node) {
            return (ZLinkInternalMeshNode)
                    Proxy.newProxyInstance(
                            ZLinkInternalMeshNode.class.getClassLoader(),
                            new Class<?>[] {ZLinkInternalMeshNode.class},
                            (proxy, method, arguments) -> {
                                try {
                                    var result = method.invoke(node, arguments);
                                    return REQUESTS.contains(method.getName())
                                            ? hold((CompletionStage<?>) result)
                                            : result;
                                } catch (InvocationTargetException failure) {
                                    throw failure.getCause();
                                }
                            });
        }

        private <T> CompletionStage<T> hold(CompletionStage<T> reply) {
            return reply.thenCompose(
                    value -> {
                        arrived.complete(null);
                        return release.thenApply(ignored -> value);
                    });
        }
    }

    /** Holds one handler: it reports its entry and answers when the test allows it. */
    private static final class Gate {
        private final CompletableFuture<Void> entered = new CompletableFuture<>();
        private final CompletableFuture<Void> answer = new CompletableFuture<>();
        private volatile Function<Ask, CompletionStage<Answer>> work =
                ask -> answer.thenApply(ignored -> new Answer(ask.key()));

        CompletableFuture<Void> entered() {
            return entered;
        }

        CompletableFuture<Void> answer() {
            return answer;
        }

        void replaceWith(Function<Ask, CompletionStage<Answer>> value) {
            work = value;
        }
    }

    private static Gate gate(String key) {
        return GATES.computeIfAbsent(key, ignored -> new Gate());
    }

    private static CompletionStage<Answer> handle(Ask ask) {
        var gate = gate(ask.key());
        gate.entered().complete(null);
        return gate.work.apply(ask);
    }

    /** Holds an object callback only when the test asked for it. */
    private static CompletionStage<Void> hold(String key) {
        var gate = GATES.get(key);
        if (gate == null) return CompletableFuture.completedFuture(null);
        gate.entered().complete(null);
        return gate.answer();
    }

    public record Ask(String key) {}

    public record Answer(String key) {}

    public static final class ChannelHandler implements ZLinkRequestHandler<Ask, Answer> {
        @Override
        public CompletionStage<Answer> handle(Ask request, ZLinkMessageContext context) {
            return ZLinkSentRequestShutdownTest.handle(request);
        }
    }

    public static final class NodeHandler implements ZLinkRouteRequestHandler<Ask, Answer> {
        @Override
        public CompletionStage<Answer> handle(Ask request, ZLinkRouteMessageContext context) {
            return ZLinkSentRequestShutdownTest.handle(request);
        }
    }

    public record Room(ZLinkSpotContext context) implements ZLinkSpot<Player> {
        @Override
        public void configure() {
            context.handlers().addHandler(RoomHandler.class);
        }

        @Override
        public CompletionStage<ZLinkSpotCreateResponse> onCreate(ZLinkMessage request) {
            return hold("create " + context.spotId())
                    .thenApply(ignored -> ZLinkSpotCreateResponse.accept());
        }

        @Override
        public CompletionStage<Void> onClosing() {
            return hold("close " + context.spotId());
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

    public static final class RoomHandler implements ZLinkSpotRequestHandler<Room, Ask, Answer> {
        @Override
        public CompletionStage<Answer> handle(Room room, Ask request) {
            return ZLinkSentRequestShutdownTest.handle(request);
        }
    }

    public record Device(ZLinkInstanceSpotContext context) implements ZLinkInstanceSpot {
        @Override
        public void configure() {
            context.handlers().addPacket(DeviceHandler.class);
        }
    }

    public static final class DeviceHandler
            implements ZLinkSpotRequestHandler<Device, Ask, Answer> {
        @Override
        public CompletionStage<Answer> handle(Device device, Ask request) {
            return ZLinkSentRequestShutdownTest.handle(request);
        }
    }

    public record Player(ZLinkActorContext context) implements ZLinkActor {}

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return hold("create " + context.actorId()).thenApply(ignored -> new Player(context));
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

    public static final class PlayerHandler {
        @ZLinkSpotActorRequest
        public CompletionStage<Answer> handle(
                Entry entry, Player player, ZLinkMessageContext context, Ask request) {
            return ZLinkSentRequestShutdownTest.handle(request);
        }
    }
}
