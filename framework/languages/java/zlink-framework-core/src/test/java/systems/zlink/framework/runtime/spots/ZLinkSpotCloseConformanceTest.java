package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreDelete;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.InMemoryRelocationStore;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationOutcome;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityExpectFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityPut;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.spots.SpotRef;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotClosingContext;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotCreateResult;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

/**
 * Runs every scenario of the shared {@code framework/runtime/conformance/spot-close-v1.json}
 * fixture against the Java runtime with an in-memory Location Store (spec 06-spot-address-messaging
 * §7 and §9, handler turn and execution gate §7).
 */
final class ZLinkSpotCloseConformanceTest {
    private static final long WAIT_SECONDS = 10;
    private static final String SPOT_TYPE = "close-spot";
    private static final String ACTOR_ID = "close-player";

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.MethodSource("routeCacheCases")
    void closedSpotJoinInvalidatesWarmRoute(boolean remote, int iteration) throws Exception {
        try (var flow = routeFlowLog("close-" + remote + "-" + iteration)) {
            resetStatics();
            failureCompletion = new CompletableFuture<>();
            failureClosing = new CompletableFuture<>();
            failureRelease = CompletableFuture.completedFuture(null);
            String spotId = "route-close-" + UUID.randomUUID();
            FaultStore store = new FaultStore(new ZLinkInMemoryLocationStore(), spotId);
            try (var source = startReady(routeCacheOptions(store, "source-" + spotId, !remote))) {
                assertRouteCacheListenerBound(source);
                source.actorManager()
                        .getOrCreate(ACTOR_ID, "player")
                        .submit()
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS);
                try (var owner =
                        remote
                                ? startReady(routeCacheOptions(store, "owner-" + spotId, true))
                                : null) {
                    var target = remote ? owner : source;
                    if (remote) {
                        assertRouteCacheListenerBound(target);
                    }
                    var spot =
                            target.spotManager()
                                    .getOrCreate(spotId, SPOT_TYPE)
                                    .submit()
                                    .toCompletableFuture()
                                    .get(WAIT_SECONDS, TimeUnit.SECONDS)
                                    .spot();
                    var routes = ZLinkFrameworkRuntimeTestAccess.storeLocationResolvers(source);
                    var warmRoute =
                            routes.resolveSpot(spotId)
                                    .toCompletableFuture()
                                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
                    assertEquals(
                            RoutingId.from((remote ? "owner-" : "source-") + spotId),
                            warmRoute.nodeRid(),
                            "fixture owner, iteration=" + iteration);
                    assertTrue(closeStage(target, spot).get(WAIT_SECONDS, TimeUnit.SECONDS));
                    int reads = store.spotReads.get();
                    var first = joinFailure(source, spotId);
                    assertEquals(
                            remote
                                    ? ZLinkFrameworkErrorKind.UNAVAILABLE
                                    : ZLinkFrameworkErrorKind.NOT_FOUND,
                            first.kind(),
                            "iteration=" + iteration);
                    if (remote) {
                        assertEquals(reads, store.spotReads.get());
                        assertEquals(
                                ZLinkFrameworkErrorKind.NOT_FOUND,
                                joinFailure(source, spotId).kind(),
                                "iteration=" + iteration);
                    }
                    assertTrue(store.spotReads.get() > reads);
                    System.out.println(
                            "4908 close remote="
                                    + remote
                                    + " iteration="
                                    + iteration
                                    + " first="
                                    + first.kind()
                                    + " next=NOT_FOUND reads="
                                    + reads
                                    + "->"
                                    + store.spotReads.get());
                }
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(
            ints = {
                0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22,
                23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39
            })
    void readyResolveOverlappingClosingDoesNotRepopulateCache(int iteration) throws Exception {
        try (var flow = routeFlowLog("race-" + iteration)) {
            resetStatics();
            failureClosing = new CompletableFuture<>();
            failureRelease = new CompletableFuture<>();
            String spotId = "route-race-" + UUID.randomUUID();
            FaultStore store = new FaultStore(new ZLinkInMemoryLocationStore(), spotId);
            try (var host = startReady(routeCacheOptions(store, spotId, true))) {
                assertRouteCacheListenerBound(host);
                var spot =
                        host.spotManager()
                                .getOrCreate(spotId, SPOT_TYPE)
                                .submit()
                                .toCompletableFuture()
                                .get(WAIT_SECONDS, TimeUnit.SECONDS)
                                .spot();
                var routes = ZLinkFrameworkRuntimeTestAccess.storeLocationResolvers(host);
                routes.invalidateSpotRoute(spotId);
                store.holdReadyResult.set(true);
                var resolve = routes.resolveSpot(spotId).toCompletableFuture();
                store.readyResultHeld.get(WAIT_SECONDS, TimeUnit.SECONDS);
                var close = closeStage(host, spot);
                try {
                    failureClosing.get(WAIT_SECONDS, TimeUnit.SECONDS);
                    store.releaseReadyResult.complete(null);
                    resolve.get(WAIT_SECONDS, TimeUnit.SECONDS);
                    int reads = store.spotReads.get();
                    var next =
                            routes.resolveSpot(spotId)
                                    .toCompletableFuture()
                                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
                    assertEquals(
                            ZLinkServiceAuthorityPayloadCodec.State.CLOSING,
                            next.authorityState(),
                            "iteration=" + iteration);
                    assertTrue(store.spotReads.get() > reads);
                    System.out.println(
                            "4908 race iteration=" + iteration + " next=" + next.authorityState());
                } finally {
                    store.releaseReadyResult.complete(null);
                    failureRelease.complete(null);
                    assertTrue(close.get(WAIT_SECONDS, TimeUnit.SECONDS));
                }
            }
        }
    }

    private static AutoCloseable routeFlowLog(String scenario) throws Exception {
        String configured = System.getenv("ZLINK_TEST_LOG_DIR");
        Path directory =
                configured == null
                        ? Path.of(System.getProperty("java.io.tmpdir"))
                        : Path.of(configured);
        Files.createDirectories(directory);
        var handler =
                new java.util.logging.FileHandler(
                        directory.resolve("4908-" + scenario + ".flow").toString());
        handler.setFormatter(new java.util.logging.SimpleFormatter());
        handler.setLevel(java.util.logging.Level.ALL);
        var logger =
                Logger.getLogger(
                        systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer.class
                                .getName());
        var previous = logger.getLevel();
        boolean parents = logger.getUseParentHandlers();
        logger.setLevel(java.util.logging.Level.ALL);
        logger.setUseParentHandlers(false);
        logger.addHandler(handler);
        return () -> {
            ZLinkTelemetryTestFence.awaitIdle();
            logger.removeHandler(handler);
            logger.setLevel(previous);
            logger.setUseParentHandlers(parents);
            handler.close();
        };
    }

    static java.util.stream.Stream<org.junit.jupiter.params.provider.Arguments> routeCacheCases() {
        return java.util.stream.IntStream.range(0, 40)
                .boxed()
                .flatMap(
                        iteration ->
                                java.util.stream.Stream.of(
                                        org.junit.jupiter.params.provider.Arguments.of(
                                                false, iteration),
                                        org.junit.jupiter.params.provider.Arguments.of(
                                                true, iteration)));
    }

    private static DefaultZLinkFrameworkOptions routeCacheOptions(
            FaultStore store, String nodeId, boolean hostSpot) {
        var options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        options.configureDispatch()
                .messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
        options.addLocationStore(store);
        options.addRelocationStore(new InMemoryRelocationStore());
        var node = options.addRouteMesh("close-mesh");
        node.listen("tcp://127.0.0.1:0").setRoutingId(RoutingId.from(nodeId));
        var objects = node.objects().server();
        objects.addEntrySpot(FailureEntry.class);
        // A remote fixture must have one eligible Spot owner; GetOrCreate selects placement.
        if (hostSpot) {
            objects.addSpotFactory(
                    SPOT_TYPE, FailureRoom.class, factory -> factory.disableRelocation());
        }
        objects.addActorFactory(
                "player",
                FailurePlayer.class,
                FailureFactory.class,
                factory -> factory.recreateOnRelocation());
        return options;
    }

    private static void assertRouteCacheListenerBound(ZLinkFrameworkRuntime host) {
        String endpoint =
                host.listenerStatus(ZLinkListenerKind.ROUTE_MESH, "close-mesh").endpoint();
        assertTrue(URI.create(endpoint).getPort() > 0, endpoint);
    }

    private static ZLinkActorJoinCompletion.Failed joinFailure(
            ZLinkFrameworkRuntime source, String spotId) throws Exception {
        failureCompletion = new CompletableFuture<>();
        assertEquals(
                "scheduled",
                source.actorClient()
                        .requestToActor(ACTOR_ID, new JoinRequest(spotId))
                        .submit(String.class)
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS));
        return assertInstanceOf(
                ZLinkActorJoinCompletion.Failed.class,
                failureCompletion.get(WAIT_SECONDS, TimeUnit.SECONDS));
    }

    @org.junit.jupiter.params.ParameterizedTest(name = "{0}")
    @org.junit.jupiter.params.provider.MethodSource("joinFailureCases")
    void deferredJoinFailureContract(String name, String target, boolean warm, String expected)
            throws Exception {
        resetStatics();
        String spotId = "join-failure-" + UUID.randomUUID();
        FaultStore store = new FaultStore(new ZLinkInMemoryLocationStore(), spotId);
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        options.addLocationStore(store);
        var node = options.addRouteMesh("close-mesh");
        node.listen("inproc://" + spotId).setRoutingId(RoutingId.from(spotId));
        var objects = node.objects().server();
        objects.addEntrySpot(FailureEntry.class);
        objects.addSpotFactory(
                SPOT_TYPE, FailureRoom.class, factory -> factory.disableRelocation());
        objects.addActorFactory(
                "player",
                FailurePlayer.class,
                FailureFactory.class,
                factory -> factory.disableRelocation());
        failureCompletion = new CompletableFuture<>();
        failureClosing = new CompletableFuture<>();
        failureRelease = new CompletableFuture<>();
        try (ZLinkFrameworkRuntime runtime = startReady(options)) {
            SpotRef ref =
                    runtime.spotManager()
                            .getOrCreate(spotId, SPOT_TYPE)
                            .submit()
                            .toCompletableFuture()
                            .get(WAIT_SECONDS, TimeUnit.SECONDS)
                            .spot();
            store.captureReady = true;
            // Read through the provider SPI to preserve the Ready authority, without warming a
            // route.
            var repository = new ZLinkProviderLocationRepository(store);
            repository
                    .read(ZLinkAuthorityKeyCodec.spot(spotId), () -> false)
                    .toCompletableFuture()
                    .get();
            store.captureReady = false;
            String joinId = target.equals("missing") ? "missing-" + spotId : spotId;
            if (warm) {
                if (target.equals("missing")) {
                    var failure =
                            assertThrows(
                                    java.util.concurrent.ExecutionException.class,
                                    () ->
                                            request(runtime, joinId)
                                                    .get(WAIT_SECONDS, TimeUnit.SECONDS));
                    assertEquals(
                            ZLinkFrameworkErrorKind.NOT_FOUND,
                            assertInstanceOf(ZLinkFrameworkException.class, failure.getCause())
                                    .kind());
                } else {
                    request(runtime, spotId).get(WAIT_SECONDS, TimeUnit.SECONDS);
                }
            }
            runtime.actorManager()
                    .getOrCreate(ACTOR_ID, "player")
                    .submit()
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            CompletableFuture<Boolean> close = closeStage(runtime, ref);
            try {
                failureClosing.get(WAIT_SECONDS, TimeUnit.SECONDS);
                if (!target.equals("closing")) {
                    failureRelease.complete(null);
                    assertTrue(close.get(WAIT_SECONDS, TimeUnit.SECONDS));
                    store.replayReady = target.equals("absent");
                }
                assertInstanceOf(
                        ZLinkActorCreateResult.Existing.class,
                        runtime.actorManager()
                                .getOrCreate(ACTOR_ID, "player")
                                .submit()
                                .toCompletableFuture()
                                .get(WAIT_SECONDS, TimeUnit.SECONDS));
                assertEquals(
                        "scheduled",
                        runtime.actorClient()
                                .requestToActor(ACTOR_ID, new JoinRequest(joinId))
                                .submit(String.class)
                                .toCompletableFuture()
                                .get(WAIT_SECONDS, TimeUnit.SECONDS));
                var completion =
                        assertInstanceOf(
                                ZLinkActorJoinCompletion.Failed.class,
                                failureCompletion.get(WAIT_SECONDS, TimeUnit.SECONDS));
                String actual =
                        switch (completion.kind()) {
                            case NOT_FOUND -> "NotFound";
                            case UNAVAILABLE -> "Unavailable";
                            default -> completion.kind().name();
                        };
                System.out.println("4510 " + name + " expected=" + expected + " actual=" + actual);
                assertEquals(expected, actual);
            } finally {
                store.replayReady = false;
                failureRelease.complete(null);
                close.get(WAIT_SECONDS, TimeUnit.SECONDS);
            }
        }
    }

    static java.util.stream.Stream<org.junit.jupiter.params.provider.Arguments> joinFailureCases()
            throws Exception {
        java.util.List<org.junit.jupiter.params.provider.Arguments> cases =
                new java.util.ArrayList<>();
        for (JsonNode row :
                new ObjectMapper()
                        .readTree(ZLinkWireFiles.conformance("spot-close-v1.json").toFile())
                        .path("joinFailureCases"))
            cases.add(
                    org.junit.jupiter.params.provider.Arguments.of(
                            row.path("name").asText(),
                            row.path("target").asText(),
                            row.path("warmRoute").asBoolean(),
                            row.path("errorKind").asText()));
        return cases.stream();
    }

    private static volatile CompletableFuture<ZLinkActorJoinCompletion> failureCompletion;
    private static volatile CompletableFuture<Void> failureClosing;
    private static volatile CompletableFuture<Void> failureRelease;

    public static final class FailurePlayer implements ZLinkActor {
        private final ZLinkActorContext context;

        public FailurePlayer(ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion result) {
            failureCompletion.complete(result);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class FailureFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new FailurePlayer(context));
        }
    }

    public static final class FailureEntry implements ZLinkEntrySpot<FailurePlayer> {
        private final ZLinkEntrySpotContext context;

        public FailureEntry(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinedActor(FailurePlayer actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(FailurePlayer actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void configure() {
            context.handlers().addHandler(FailureJoin.class);
        }
    }

    public static final class FailureJoin
            implements ZLinkEntrySpotActorRequestHandler<
                    FailureEntry, FailurePlayer, JoinRequest, String> {
        @Override
        public CompletionStage<String> handle(
                FailureEntry spot,
                FailurePlayer actor,
                ZLinkMessageContext context,
                JoinRequest request) {
            actor.context().joinSpot(request.spotId()).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public static final class FailureRoom implements ZLinkSpot<FailurePlayer> {
        private final ZLinkSpotContext context;

        public FailureRoom(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinedActor(FailurePlayer actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(FailurePlayer actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void configure() {
            context.handlers().addHandler(FailureProbe.class);
        }

        @Override
        public CompletionStage<Void> onClosing(ZLinkSpotClosingContext context) {
            failureClosing.complete(null);
            return failureRelease;
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }
    }

    public static final class FailureProbe
            implements ZLinkSpotRequestHandler<FailureRoom, Probe, Reply> {
        @Override
        public CompletionStage<Reply> handle(FailureRoom spot, Probe request) {
            return CompletableFuture.completedFuture(new Reply(request.spotId()));
        }
    }

    @Test
    void contextCloseMapsAnExactVersionRaceToPublicUnavailable() throws Exception {
        resetStatics();
        String spotId = "version-close-" + UUID.randomUUID();
        var options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        var original = (ZLinkLocationRepository) new ZLinkInMemoryLocationStore();
        options.addLocationStore((ZLinkLocationStore) original);
        options.addRouteMesh("close-mesh")
                .listen("inproc://" + spotId)
                .objects()
                .server()
                .addSpotFactory(SPOT_TYPE, CloseSpot.class, factory -> factory.disableRelocation());
        var raced = new AtomicBoolean();
        var proxy =
                (java.util.function.UnaryOperator<ZLinkLocationRepository>)
                        authorityRepository ->
                                (ZLinkLocationRepository)
                                        java.lang.reflect.Proxy.newProxyInstance(
                                                ZLinkLocationRepository.class.getClassLoader(),
                                                new Class<?>[] {ZLinkLocationRepository.class},
                                                (ignored, method, args) -> {
                                                    if (method.getName().equals("read")
                                                            && ZLinkAuthorityKeyCodec.spot(spotId)
                                                                    .equals(args[0])) {
                                                        return authorityRepository
                                                                .read((String) args[0], () -> false)
                                                                .thenCompose(
                                                                        read -> {
                                                                            if (!(read
                                                                                    instanceof
                                                                                    ZLinkAuthoritySnapshot
                                                                                            before)) {
                                                                                return CompletableFuture
                                                                                        .completedFuture(
                                                                                                read);
                                                                            }
                                                                            var authority =
                                                                                    new systems
                                                                                                    .zlink
                                                                                                    .framework
                                                                                                    .runtime
                                                                                                    .locations
                                                                                                    .ZLinkServiceAuthorityPayloadCodec()
                                                                                            .decode(
                                                                                                    before
                                                                                                            .payload())
                                                                                            .orElseThrow();
                                                                            if (authority.state()
                                                                                            != systems
                                                                                                    .zlink
                                                                                                    .framework
                                                                                                    .runtime
                                                                                                    .locations
                                                                                                    .ZLinkServiceAuthorityPayloadCodec
                                                                                                    .State
                                                                                                    .READY
                                                                                    || !raced
                                                                                            .compareAndSet(
                                                                                                    false,
                                                                                                    true)) {
                                                                                return CompletableFuture
                                                                                        .completedFuture(
                                                                                                read);
                                                                            }
                                                                            return authorityRepository
                                                                                    .compareExchange(
                                                                                            (String)
                                                                                                    args[
                                                                                                            0],
                                                                                            new ZLinkAuthorityExpectFound(
                                                                                                    before
                                                                                                            .storeVersion()),
                                                                                            new ZLinkAuthorityPut(
                                                                                                    before
                                                                                                            .payload()),
                                                                                            () ->
                                                                                                    false)
                                                                                    .thenApply(
                                                                                            stored -> {
                                                                                                assertInstanceOf(
                                                                                                        systems
                                                                                                                .zlink
                                                                                                                .framework
                                                                                                                .runtime
                                                                                                                .internal
                                                                                                                .locations
                                                                                                                .ZLinkAuthorityStored
                                                                                                                .class,
                                                                                                        stored);
                                                                                                return before;
                                                                                            });
                                                                        });
                                                    }
                                                    try {
                                                        return method.invoke(
                                                                authorityRepository, args);
                                                    } catch (
                                                            java.lang.reflect
                                                                            .InvocationTargetException
                                                                    failure) {
                                                        throw failure.getCause();
                                                    }
                                                });
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator
                                .reflection(),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .spotOperationAuthorityStore(proxy))) {
            create(runtime, spotId);
            var host =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            runtime);
            var context = host.spotLifecycle().spotActivationFor(spotId).context;
            var closing = context.close().toCompletableFuture();
            var observed =
                    closing.handle((value, failure) -> failure).get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertTrue(raced.get(), "the target Close read must race an actual Store write");
            assertTrue(
                    observed != null,
                    "same-incarnation Store version race must fail the accepted Close");
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () -> closing.get(WAIT_SECONDS, TimeUnit.SECONDS));
            var typed = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, typed.kind());
            assertEquals(0, ON_CLOSING_CALLS.get());
            assertTrue(host.activeUserSpotIds().contains(spotId));
        }
    }

    private static final Set<String> SCENARIOS =
            Set.of(
                    "close-absent-incarnation-is-false",
                    "close-other-generation-is-invalid-operation",
                    "close-with-membership-is-false-and-keeps-authority",
                    "close-after-accepted-join-observes-its-membership",
                    "failure-before-closing-commit-keeps-authority",
                    "on-closing-failure-is-diagnostic-and-cleanup-continues");
    private static final Set<String> INVARIANTS =
            Set.of(
                    "contextCloseReturnsValue",
                    "onClosingCallsPerAcceptedClose",
                    "onClosingFailureChangesCloseResult",
                    "managerCloseResubmitsToNewOwner",
                    "closeRetargetsCurrentIncarnation",
                    "unexecutedTimersCancelled",
                    "oldIncarnationPendingHandlerCalls",
                    "messageTerminalsPerRequest");

    // One scenario runs at a time; the Spot and Actor types reach these through static state.
    static final AtomicInteger ON_CLOSING_CALLS = new AtomicInteger();
    static final AtomicInteger HANDLER_CALLS = new AtomicInteger();
    static final List<String> EVENTS = new CopyOnWriteArrayList<>();
    static final AtomicReference<String> HANDLER_MODE = new AtomicReference<>("reply");
    static final AtomicBoolean ON_CLOSING_THROWS = new AtomicBoolean();
    static final AtomicBoolean HOLD_JOIN_CALLBACK = new AtomicBoolean();
    static volatile CompletableFuture<Void> handlerBlock = CompletableFuture.completedFuture(null);
    static volatile CompletableFuture<Void> handlerEntered = new CompletableFuture<>();
    static volatile CompletableFuture<Void> joinCallbackEntered = new CompletableFuture<>();
    static volatile CompletableFuture<Void> joinCallbackRelease = new CompletableFuture<>();
    static volatile CompletableFuture<Void> joinCompleted = new CompletableFuture<>();

    @Test
    void emptySpotClosesThroughCreatedReference() throws Exception {
        closeEmptySpot(false, false);
    }

    @Test
    void emptySpotClosesThroughFoundReference() throws Exception {
        closeEmptySpot(true, false);
    }

    @Test
    void emptySpotClosesThroughCreatedReferenceAfterAsyncStoreRead() throws Exception {
        closeEmptySpot(false, true);
    }

    @Test
    void emptySpotClosesThroughFoundReferenceAfterAsyncStoreRead() throws Exception {
        closeEmptySpot(true, true);
    }

    private static void closeEmptySpot(boolean find, boolean asyncRead) throws Exception {
        closeEmptySpot(
                find,
                asyncRead
                        ? new AsyncStore(new ZLinkInMemoryLocationStore())
                        : new ZLinkInMemoryLocationStore());
    }

    static void closeEmptySpot(boolean find, ZLinkLocationStore store) throws Exception {
        resetStatics();
        String spotId = "empty-close-" + UUID.randomUUID();
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        options.configureDispatch()
                .messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
        options.addLocationStore(store);
        var node = options.addRouteMesh("empty-close-mesh");
        node.listen("inproc://" + spotId).setRoutingId(RoutingId.from(spotId));
        var objects = node.objects().server();
        objects.addEntrySpot(EntrySpot.class);
        objects.addSpotFactory(SPOT_TYPE, CloseSpot.class, factory -> factory.disableRelocation());
        ZLinkFrameworkRuntime runtime = startReady(options);
        try {
            SpotRef created = create(runtime, spotId);
            SpotRef ref =
                    find
                            ? runtime.spotManager()
                                    .find(spotId)
                                    .toCompletableFuture()
                                    .get(WAIT_SECONDS, TimeUnit.SECONDS)
                                    .orElseThrow()
                            : created;
            assertEquals(created, ref);
            CompletableFuture<Boolean> closing = closeStage(runtime, ref);
            assertTrue(closing.get(WAIT_SECONDS, TimeUnit.SECONDS));
            assertEquals(1, ON_CLOSING_CALLS.get());
            assertFalse(closeStage(runtime, ref).get(WAIT_SECONDS, TimeUnit.SECONDS));
            assertEquals(1, ON_CLOSING_CALLS.get());
        } finally {
            var termination =
                    runtime.shutdown(Duration.ofSeconds(WAIT_SECONDS))
                            .toCompletableFuture()
                            .get(WAIT_SECONDS * 2, TimeUnit.SECONDS);
            assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, termination.outcome());
            runtime.close();
        }
    }

    @Test
    void messageAcceptedWhileCloseAwaitsAuthorityReadAndMembershipPreventsCommit()
            throws Exception {
        resetStatics();
        String spotId = "close-race-" + UUID.randomUUID();
        FaultStore store = new FaultStore(new ZLinkInMemoryLocationStore(), spotId);
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        options.addLocationStore(store);
        var node = options.addRouteMesh("close-mesh");
        node.listen("inproc://spot-close-" + UUID.randomUUID())
                .setRoutingId(RoutingId.from("spot-close-" + UUID.randomUUID()));
        var objects = node.objects().server();
        objects.addEntrySpot(EntrySpot.class);
        objects.addSpotFactory(SPOT_TYPE, CloseSpot.class, factory -> factory.disableRelocation());
        objects.addActorFactory(
                "player",
                Player.class,
                PlayerFactory.class,
                factory -> factory.disableRelocation());

        try (ZLinkFrameworkRuntime runtime = startReady(options)) {
            SpotRef ref = create(runtime, spotId);
            store.holdNextAuthorityRead.set(true);
            CompletableFuture<Boolean> closing = closeStage(runtime, ref);
            store.authorityReadEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(
                    spotId, request(runtime, spotId).get(WAIT_SECONDS, TimeUnit.SECONDS).spotId());
            join(runtime, spotId);
            store.releaseAuthorityRead.complete(null);
            assertFalse(closing.get(WAIT_SECONDS, TimeUnit.SECONDS));
            assertEquals(1, HANDLER_CALLS.get());
        } finally {
            store.releaseAuthorityRead.complete(null);
        }
    }

    @Test
    void explicitCloseUsesConfiguredRequestDeadline() throws Exception {
        resetStatics();
        String spotId = "deadline-" + UUID.randomUUID();
        var options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        options.setDefaultRequestTimeout(Duration.ofSeconds(7));
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        options.addRouteMesh("close-mesh")
                .listen("inproc://" + spotId)
                .setRoutingId(RoutingId.from(spotId))
                .objects()
                .server()
                .addSpotFactory(SPOT_TYPE, CloseSpot.class, factory -> factory.disableRelocation());
        try (var runtime = startReady(options)) {
            var ref = create(runtime, spotId);
            var before = java.time.Instant.ofEpochMilli(System.currentTimeMillis());
            assertTrue(closeStage(runtime, ref).get(WAIT_SECONDS, TimeUnit.SECONDS));
            var after = java.time.Instant.ofEpochMilli(System.currentTimeMillis());
            assertTrue(
                    !closingDeadline.isBefore(before.plusSeconds(7)),
                    "Close deadline must include the configured request timeout");
            assertTrue(
                    !closingDeadline.isAfter(after.plusSeconds(7)),
                    "Close deadline must be fixed during the Close operation");
        }
    }

    @Test
    void drainingRejectsNewSpotAdmissionWithShuttingDown() throws Exception {
        resetStatics();
        handlerBlock = new CompletableFuture<>();
        String spotId = "draining-" + UUID.randomUUID();
        FaultStore store = new FaultStore(new ZLinkInMemoryLocationStore(), spotId);
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        options.addLocationStore(store);
        var node = options.addRouteMesh("close-mesh");
        node.listen("inproc://spot-close-" + UUID.randomUUID())
                .setRoutingId(RoutingId.from("spot-close-" + UUID.randomUUID()));
        var objects = node.objects().server();
        objects.addEntrySpot(EntrySpot.class);
        objects.addSpotFactory(SPOT_TYPE, CloseSpot.class, factory -> factory.disableRelocation());

        try (ZLinkFrameworkRuntime runtime = startReady(options)) {
            create(runtime, spotId);
            CompletableFuture<Reply> accepted = request(runtime, spotId);
            handlerEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
            CompletionStage<?> draining = runtime.shutdown(Duration.ofSeconds(30));
            ExecutionException failure =
                    assertThrows(
                            ExecutionException.class,
                            () -> request(runtime, spotId).get(WAIT_SECONDS, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            ExecutionException sendFailure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    runtime.route()
                                            .sendToSpot(spotId, new Probe(spotId))
                                            .submit()
                                            .toCompletableFuture()
                                            .get(WAIT_SECONDS, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    assertInstanceOf(ZLinkFrameworkException.class, sendFailure.getCause()).kind());
            handlerBlock.complete(null);
            accepted.get(WAIT_SECONDS, TimeUnit.SECONDS);
            draining.toCompletableFuture().get(WAIT_SECONDS * 3, TimeUnit.SECONDS);
        } finally {
            handlerBlock.complete(null);
        }
    }

    @Test
    void acceptedRequestReceivesHandlerFailureDuringHostDrain() throws Exception {
        resetStatics();
        handlerBlock = new CompletableFuture<>();
        String spotId = "draining-error-" + UUID.randomUUID();
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        var node = options.addRouteMesh("close-mesh");
        node.listen("inproc://spot-close-" + UUID.randomUUID())
                .setRoutingId(RoutingId.from("spot-close-" + UUID.randomUUID()));
        var objects = node.objects().server();
        objects.addEntrySpot(EntrySpot.class);
        objects.addSpotFactory(SPOT_TYPE, CloseSpot.class, factory -> factory.disableRelocation());

        try (ZLinkFrameworkRuntime runtime = startReady(options)) {
            create(runtime, spotId);
            CompletableFuture<Reply> accepted = request(runtime, spotId);
            handlerEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
            CompletionStage<?> draining = runtime.shutdown(Duration.ofSeconds(30));
            handlerBlock.completeExceptionally(new IllegalStateException("accepted-handler-error"));
            ExecutionException failure =
                    assertThrows(
                            ExecutionException.class,
                            () -> accepted.get(WAIT_SECONDS, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            draining.toCompletableFuture().get(WAIT_SECONDS * 3, TimeUnit.SECONDS);
        } finally {
            handlerBlock.complete(null);
        }
    }

    @Test
    void runsEverySpotCloseFixtureScenario() throws Exception {
        JsonNode fixture =
                new ObjectMapper()
                        .readTree(
                                Files.readString(ZLinkWireFiles.conformance("spot-close-v1.json")));
        assertEquals("zlink.framework.spot-close", fixture.path("fixture").asText());
        assertEquals(1, fixture.path("version").asInt());
        fixture.path("invariants")
                .fieldNames()
                .forEachRemaining(
                        name -> assertTrue(INVARIANTS.contains(name), "unknown invariant " + name));
        assertTrue(fixture.path("invariants").path("unexecutedTimersCancelled").asBoolean());
        assertEquals(
                0, fixture.path("invariants").path("oldIncarnationPendingHandlerCalls").asInt());
        assertEquals(1, fixture.path("invariants").path("messageTerminalsPerRequest").asInt());
        List<String> failures = new ArrayList<>();
        List<Throwable> failureCauses = new ArrayList<>();
        // Both context surfaces return the Close completion result.
        for (Class<?> surface :
                List.of(
                        systems.zlink.framework.spots.ZLinkSpotContext.class,
                        systems.zlink.framework.spots.ZLinkInstanceSpotContext.class)) {
            boolean returnsValue = surface.getMethod("close").getReturnType() != void.class;
            if (returnsValue
                    != fixture.path("invariants").path("contextCloseReturnsValue").asBoolean()) {
                failures.add(surface.getSimpleName() + ".close returns a value");
            }
        }
        List<String> ran = new ArrayList<>();
        for (JsonNode scenario : fixture.path("scenarios")) {
            String name = scenario.path("name").asText();
            if (!SCENARIOS.contains(name)) {
                fail("unknown spot-close scenario " + name);
            }
            try {
                runScenario(scenario);
            } catch (AssertionError | Exception failure) {
                failures.add(name + ": " + failure);
                failureCauses.add(failure);
            }
            ran.add(name);
        }
        assertEquals(SCENARIOS, Set.copyOf(ran));
        List<String> ranBranches = new ArrayList<>();
        for (JsonNode branch : fixture.path("closeBranches")) {
            String name = branch.path("name").asText();
            try {
                ZLinkInstanceSpotCloseConformanceTest.runBranch(branch);
            } catch (AssertionError | Exception failure) {
                failures.add(name + ": " + failure);
                failureCauses.add(failure);
            }
            ranBranches.add(name);
        }
        assertEquals(ZLinkInstanceSpotCloseConformanceTest.BRANCHES, Set.copyOf(ranBranches));
        assertFalse(fixture.path("successorCloseCases").isEmpty());
        for (JsonNode scenario : fixture.path("successorCloseCases")) {
            ZLinkInstanceSpotCloseConformanceTest.runSuccessorClose(scenario);
        }
        for (JsonNode routeCase : fixture.path("readyRouteCases")) {
            try {
                ZLinkInstanceSpotCloseConformanceTest.runReadyRouteCase(routeCase);
            } catch (AssertionError | Exception failure) {
                failures.add(routeCase.path("name").asText() + ": " + failure);
                failureCauses.add(failure);
            }
        }
        try {
            assertEquals(List.of(), failures);
        } catch (AssertionError assertion) {
            failureCauses.forEach(assertion::addSuppressed);
            throw assertion;
        }
    }

    private static void runScenario(JsonNode scenario) throws Exception {
        resetStatics();
        JsonNode given = scenario.path("given");
        JsonNode expect = scenario.path("expect");
        given.fieldNames()
                .forEachRemaining(
                        key ->
                                assertTrue(
                                        Set.of(
                                                        "runtime",
                                                        "authority",
                                                        "members",
                                                        "closeGeneration",
                                                        "closingCommit",
                                                        "failOnce",
                                                        "onClosing",
                                                        "handler")
                                                .contains(key),
                                        "unknown given " + key));
        String spotId = "close-" + UUID.randomUUID();
        FaultStore store = new FaultStore(new ZLinkInMemoryLocationStore(), spotId);
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        options.addLocationStore(store);
        String meshName = "close-mesh";
        var node = options.addRouteMesh(meshName);
        node.listen("inproc://spot-close-" + UUID.randomUUID())
                .setRoutingId(RoutingId.from("spot-close-" + UUID.randomUUID()));
        var objects = node.objects().server();
        objects.addEntrySpot(EntrySpot.class);
        objects.addSpotFactory(SPOT_TYPE, CloseSpot.class, factory -> factory.disableRelocation());
        objects.addActorFactory(
                "player",
                Player.class,
                PlayerFactory.class,
                factory -> factory.disableRelocation());
        RoutingId nodeRid = options.registration().meshNodes().getFirst().routingId();
        ZLinkLocationRepository repository = new ZLinkProviderLocationRepository(store);
        Outcome outcome = new Outcome();

        try (ZLinkFrameworkRuntime runtime = startReady(options)) {
            String authority = given.path("authority").asText();
            SpotRef ref;
            if ("Missing".equals(authority)) {
                ref = new SpotRef(spotId, 1, meshName, nodeRid);
            } else {
                ref = create(runtime, spotId);
                if ("previous".equals(given.path("closeGeneration").asText(""))) {
                    SpotRef previous = ref;
                    assertEquals(true, managerClose(runtime, previous));
                    ref = create(runtime, spotId);
                    assertNotEquals(previous.objectGeneration(), ref.objectGeneration());
                    resetStatics();
                    ref = previous;
                }
                if ("Closing".equals(authority)) {
                    commitClosing(repository, spotId);
                }
            }
            if (given.path("members").asInt(0) > 0) {
                join(runtime, spotId);
                assertTrue(joinCompleted.isDone());
            }
            if ("ownerFenceMismatch".equals(given.path("closingCommit").asText(""))) {
                store.conflictNextAuthorityPut.set(true);
            }
            if ("authorityReleased".equals(given.path("failOnce").asText(""))) {
                store.failNextAuthorityDelete.set(true);
            }
            if ("throws".equals(given.path("onClosing").asText(""))) {
                ON_CLOSING_THROWS.set(true);
            }
            if (given.has("handler")) {
                HANDLER_MODE.set(given.path("handler").asText());
            }
            CompletionStage<?> draining = null;
            if ("Draining".equals(given.path("runtime").asText())) {
                handlerBlock = new CompletableFuture<>();
                CompletableFuture<Reply> blocker = request(runtime, spotId);
                handlerEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
                draining = runtime.shutdown(Duration.ofSeconds(30));
                HANDLER_CALLS.set(0);
                outcome.blocker = blocker;
            }

            CapturedLog log = CapturedLog.install();
            try {
                act(
                        scenario.path("act").asText(),
                        runtime,
                        spotId,
                        ref,
                        store,
                        repository,
                        outcome);
                if (given.path("members").asInt(0) > 0
                        && scenario.path("act").asText().equals("managerClose")) {
                    var existing =
                            runtime.spotManager()
                                    .getOrCreate(spotId, SPOT_TYPE)
                                    .inMesh(meshName)
                                    .submit()
                                    .toCompletableFuture()
                                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
                    assertEquals(
                            systems.zlink.framework.spots.ZLinkSpotCreateState.EXISTING,
                            existing.state());
                    assertEquals(ref.objectGeneration(), existing.spot().objectGeneration());
                }
            } finally {
                log.close();
                handlerBlock.complete(null);
            }
            if (draining != null) {
                draining.toCompletableFuture().get(WAIT_SECONDS * 3, TimeUnit.SECONDS);
            }
            verify(expect, outcome, repository, runtime, spotId, log);
        }
    }

    private static void act(
            String act,
            ZLinkFrameworkRuntime runtime,
            String spotId,
            SpotRef ref,
            FaultStore store,
            ZLinkLocationRepository repository,
            Outcome outcome)
            throws Exception {
        switch (act) {
            case "directRequestWithoutInstanceIntent" -> {
                CompletableFuture<Reply> reply = request(runtime, spotId);
                outcome.result = settle(reply);
                if (!"reply".equals(HANDLER_MODE.get())) {
                    store.authorityDeleted.get(WAIT_SECONDS, TimeUnit.SECONDS);
                }
            }
            case "managerClose" -> outcome.result = settle(closeStage(runtime, ref));
            case "managerCloseThenManagerCloseAgain" -> {
                outcome.results.add(settle(closeStage(runtime, ref)));
                outcome.authorityAfterFailure = authority(repository, spotId);
                outcome.results.add(settle(closeStage(runtime, ref)));
            }
            case "joinAcceptedThenManagerClose" -> {
                HOLD_JOIN_CALLBACK.set(true);
                scheduleJoin(runtime, spotId);
                joinCallbackEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
                CompletableFuture<Boolean> close = closeStage(runtime, ref);
                close.whenComplete((ignored, failure) -> EVENTS.add("closeCompleted"));
                joinCallbackRelease.complete(null);
                outcome.result = settle(close);
                joinCompleted.get(WAIT_SECONDS, TimeUnit.SECONDS);
            }
            default -> fail("unknown spot-close act " + act);
        }
    }

    private static void verify(
            JsonNode expect,
            Outcome outcome,
            ZLinkLocationRepository repository,
            ZLinkFrameworkRuntime runtime,
            String spotId,
            CapturedLog log)
            throws Exception {
        for (var field : (Iterable<java.util.Map.Entry<String, JsonNode>>) expect::fields) {
            String key = field.getKey();
            JsonNode value = field.getValue();
            switch (key) {
                case "result" -> assertResult(value, outcome.result);
                case "results" -> {
                    assertEquals(value.size(), outcome.results.size());
                    for (int index = 0; index < value.size(); index++) {
                        assertResult(value.get(index), outcome.results.get(index));
                    }
                }
                case "authority" -> assertEquals(value.asText(), authority(repository, spotId));
                case "authorityAfterFailure" ->
                        assertEquals(value.asText(), outcome.authorityAfterFailure);
                case "admission" -> {
                    assertEquals("open", value.asText());
                    int before = HANDLER_CALLS.get();
                    HANDLER_MODE.set("reply");
                    assertEquals(
                            spotId,
                            request(runtime, spotId).get(WAIT_SECONDS, TimeUnit.SECONDS).spotId());
                    assertEquals(before + 1, HANDLER_CALLS.get());
                }
                case "onClosingCalls" -> assertEquals(value.asInt(), ON_CLOSING_CALLS.get());
                case "handlerCalls" -> assertEquals(value.asInt(), HANDLER_CALLS.get());
                case "creationIntent" ->
                        // The act sends through requestToSpot without instanceSpot(...).
                        assertFalse(value.asBoolean());
                case "order" -> {
                    List<String> expected = new ArrayList<>();
                    value.forEach(item -> expected.add(item.asText()));
                    assertEquals(expected, List.copyOf(EVENTS));
                }
                case "diagnostics" -> {
                    for (JsonNode item : value) {
                        assertEquals("onClosingFailed", item.asText());
                        assertTrue(
                                log.sawOnClosingFailure(),
                                "OnClosing failure was not recorded in diagnostics");
                    }
                }
                default -> fail("unknown spot-close expectation " + key);
            }
        }
    }

    private static void assertResult(JsonNode expected, Object actual) {
        if (expected.isBoolean()) {
            assertEquals(expected.asBoolean(), actual);
            return;
        }
        String text = expected.asText();
        switch (text) {
            case "handlerReply" -> assertInstanceOf(Reply.class, actual);
            case "handlerFailure" -> {
                Throwable failure = assertInstanceOf(Throwable.class, actual);
                assertTrue(
                        messageChain(failure).contains("close-then-throw"),
                        "handler failure was not returned: " + failure);
            }
            case "failure" -> assertInstanceOf(Throwable.class, actual);
            default -> {
                ZLinkFrameworkException failure =
                        assertInstanceOf(
                                ZLinkFrameworkException.class,
                                actual,
                                "expected " + text + " but was " + actual);
                assertEquals(kind(text), failure.kind(), failure.getMessage());
            }
        }
    }

    private static ZLinkFrameworkErrorKind kind(String pascal) {
        return ZLinkFrameworkErrorKind.valueOf(
                pascal.replaceAll("([a-z])([A-Z])", "$1_$2").toUpperCase(Locale.ROOT));
    }

    private static Object settle(CompletionStage<?> stage) throws Exception {
        try {
            return stage.toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
        } catch (ExecutionException failure) {
            Throwable cause = failure.getCause();
            while (cause instanceof CompletionException && cause.getCause() != null) {
                cause = cause.getCause();
            }
            return cause;
        }
    }

    private static String messageChain(Throwable failure) {
        StringBuilder text = new StringBuilder();
        for (Throwable current = failure; current != null; current = current.getCause()) {
            text.append(current.getMessage()).append('\n');
        }
        return text.toString();
    }

    private static SpotRef create(ZLinkFrameworkRuntime runtime, String spotId) throws Exception {
        ZLinkSpotCreateResult created =
                runtime.spotManager()
                        .getOrCreate(spotId, SPOT_TYPE)
                        .submit()
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS);
        return created.spot();
    }

    private static ZLinkFrameworkRuntime startReady(DefaultZLinkFrameworkOptions options)
            throws Exception {
        ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.start(
                        options, new ZLinkJavaBackendAdapterFactory());
        try {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertTrue(
                    ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                            .toCompletableFuture()
                            .get(WAIT_SECONDS, TimeUnit.SECONDS));
            return runtime;
        } catch (Exception | Error failure) {
            runtime.close();
            throw failure;
        }
    }

    private static CompletableFuture<Boolean> closeStage(
            ZLinkFrameworkRuntime runtime, SpotRef ref) {
        return runtime.spotManager().close(ref).toCompletableFuture();
    }

    private static boolean managerClose(ZLinkFrameworkRuntime runtime, SpotRef ref)
            throws Exception {
        return closeStage(runtime, ref).get(WAIT_SECONDS, TimeUnit.SECONDS);
    }

    private static CompletableFuture<Reply> request(ZLinkFrameworkRuntime runtime, String spotId) {
        return runtime.route()
                .requestToSpot(spotId, new Probe(spotId))
                .timeout(Duration.ofSeconds(WAIT_SECONDS))
                .submit(Reply.class)
                .toCompletableFuture();
    }

    private static void scheduleJoin(ZLinkFrameworkRuntime runtime, String spotId)
            throws Exception {
        ZLinkActorCreateResult.Created created =
                assertInstanceOf(
                        ZLinkActorCreateResult.Created.class,
                        runtime.actorManager()
                                .create(ACTOR_ID, "player")
                                .submit()
                                .toCompletableFuture()
                                .get(WAIT_SECONDS, TimeUnit.SECONDS));
        assertEquals(
                "scheduled",
                runtime.actorClient()
                        .requestToActor(created.actor().actorId(), new JoinRequest(spotId))
                        .timeout(Duration.ofSeconds(WAIT_SECONDS))
                        .submit(String.class)
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS));
    }

    private static void join(ZLinkFrameworkRuntime runtime, String spotId) throws Exception {
        scheduleJoin(runtime, spotId);
        joinCompleted.get(WAIT_SECONDS, TimeUnit.SECONDS);
    }

    private static void commitClosing(ZLinkLocationRepository repository, String spotId)
            throws Exception {
        String key = ZLinkAuthorityKeyCodec.spot(spotId);
        ZLinkAuthoritySnapshot snapshot =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        repository.read(key, () -> false).toCompletableFuture().get());
        var codec = new ZLinkServiceAuthorityPayloadCodec();
        var current = codec.decode(snapshot.payload()).orElseThrow();
        byte[] closing =
                codec.encodeUser(
                        ZLinkServiceAuthorityPayloadCodec.State.CLOSING,
                        current.stableType(),
                        current.spotId(),
                        current.ownerId(),
                        current.ownerLeaseGeneration(),
                        current.meshName(),
                        current.nodeRid(),
                        current.nodeGeneration());
        repository
                .compareExchange(
                        key,
                        new ZLinkAuthorityExpectFound(snapshot.storeVersion()),
                        new ZLinkAuthorityPut(closing),
                        () -> false)
                .toCompletableFuture()
                .get();
    }

    private static String authority(ZLinkLocationRepository repository, String spotId)
            throws Exception {
        var read =
                repository
                        .read(ZLinkAuthorityKeyCodec.spot(spotId), () -> false)
                        .toCompletableFuture()
                        .get();
        if (read instanceof ZLinkAuthorityMissing) {
            return "Missing";
        }
        ZLinkAuthoritySnapshot snapshot = assertInstanceOf(ZLinkAuthoritySnapshot.class, read);
        return switch (new ZLinkServiceAuthorityPayloadCodec()
                .decode(snapshot.payload())
                .orElseThrow()
                .state()) {
            case CREATING -> "Creating";
            case READY -> "Ready";
            case CLOSING -> "Closing";
        };
    }

    private static void resetStatics() {
        ON_CLOSING_CALLS.set(0);
        HANDLER_CALLS.set(0);
        EVENTS.clear();
        HANDLER_MODE.set("reply");
        ON_CLOSING_THROWS.set(false);
        HOLD_JOIN_CALLBACK.set(false);
        handlerBlock = CompletableFuture.completedFuture(null);
        handlerEntered = new CompletableFuture<>();
        joinCallbackEntered = new CompletableFuture<>();
        joinCallbackRelease = new CompletableFuture<>();
        joinCompleted = new CompletableFuture<>();
    }

    private static final class Outcome {
        Object result;
        final List<Object> results = new ArrayList<>();
        String authorityAfterFailure;
        CompletableFuture<Reply> blocker;
    }

    /** Captures runtime log records so the test can find the OnClosing diagnostics record. */
    private static final class CapturedLog extends Handler implements AutoCloseable {
        private final List<LogRecord> records = new CopyOnWriteArrayList<>();

        static CapturedLog install() {
            CapturedLog log = new CapturedLog();
            Logger.getLogger("").addHandler(log);
            return log;
        }

        boolean sawOnClosingFailure() {
            for (LogRecord record : records) {
                if (String.valueOf(record.getMessage()).contains(OnClosingFailure.MARKER)) {
                    return true;
                }
                for (Throwable current = record.getThrown();
                        current != null;
                        current = current.getCause()) {
                    if (current instanceof OnClosingFailure) {
                        return true;
                    }
                }
                Object[] parameters = record.getParameters();
                if (parameters != null) {
                    for (Object parameter : parameters) {
                        if (String.valueOf(parameter).contains(OnClosingFailure.MARKER)) {
                            return true;
                        }
                    }
                }
            }
            return false;
        }

        @Override
        public void publish(LogRecord record) {
            records.add(record);
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            try {
                ZLinkTelemetryTestFence.awaitIdle();
            } finally {
                Logger.getLogger("").removeHandler(this);
            }
        }
    }

    /** Completes Store operations outside the Spot turn, as a network Store does. */
    private record AsyncStore(ZLinkLocationStore inner) implements ZLinkLocationStore {
        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return CompletableFuture.supplyAsync(() -> inner.read(key, cancellation))
                    .thenCompose(stage -> stage);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            return CompletableFuture.supplyAsync(() -> inner.write(request, cancellation))
                    .thenCompose(stage -> stage);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return CompletableFuture.supplyAsync(() -> inner.scan(request, cancellation))
                    .thenCompose(stage -> stage);
        }
    }

    /** Location Store that injects one Closing-commit conflict or one release failure. */
    private static final class FaultStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner;
        private final String spotId;
        final AtomicInteger spotReads = new AtomicInteger();
        final AtomicBoolean holdReadyResult = new AtomicBoolean();
        final CompletableFuture<Void> readyResultHeld = new CompletableFuture<>();
        final CompletableFuture<Void> releaseReadyResult = new CompletableFuture<>();
        volatile boolean captureReady;
        volatile boolean replayReady;
        final java.util.Map<ZLinkStoreKey, ZLinkStoreReadResult> readyReads =
                new java.util.concurrent.ConcurrentHashMap<>();
        final AtomicBoolean conflictNextAuthorityPut = new AtomicBoolean();
        final AtomicBoolean failNextAuthorityDelete = new AtomicBoolean();
        final AtomicBoolean holdNextAuthorityRead = new AtomicBoolean();
        final AtomicBoolean watchNextAuthorityPut = new AtomicBoolean();
        final CompletableFuture<Void> authorityReadEntered = new CompletableFuture<>();
        final CompletableFuture<Void> closingAuthorityStored = new CompletableFuture<>();
        final CompletableFuture<Void> releaseAuthorityRead = new CompletableFuture<>();
        final CompletableFuture<Void> authorityDeleted = new CompletableFuture<>();

        FaultStore(ZLinkLocationStore inner, String spotId) {
            this.inner = inner;
            this.spotId = spotId;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            if (key.value().startsWith("authority\0")
                    && key.value().endsWith("\0" + spotId)
                    && holdNextAuthorityRead.compareAndSet(true, false)) {
                authorityReadEntered.complete(null);
                return releaseAuthorityRead.thenCompose(ignored -> inner.read(key, cancellation));
            }
            if (replayReady && readyReads.containsKey(key))
                return CompletableFuture.completedFuture(readyReads.get(key));
            return inner.read(key, cancellation)
                    .thenCompose(
                            result -> {
                                if (key.value().startsWith("authority\0")
                                        && key.value().endsWith("\0" + spotId)) {
                                    spotReads.incrementAndGet();
                                    if (holdReadyResult.compareAndSet(true, false)) {
                                        readyResultHeld.complete(null);
                                        return releaseReadyResult.thenApply(ignored -> result);
                                    }
                                }
                                return CompletableFuture.completedFuture(result);
                            })
                    .thenApply(
                            result -> {
                                if (captureReady && key.value().contains(spotId))
                                    readyReads.put(key, result);
                                return result;
                            });
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            // The provider repository keys the authority row as "authority", kind and id joined by
            // NUL.
            String authorityKey = "\0" + spotId;
            boolean authorityPut =
                    request.mutations().stream()
                            .anyMatch(
                                    mutation ->
                                            mutation instanceof ZLinkStorePut put
                                                    && put.key().value().startsWith("authority\0")
                                                    && put.key().value().endsWith(authorityKey));
            boolean authorityDelete =
                    request.mutations().stream()
                            .anyMatch(
                                    mutation ->
                                            mutation instanceof ZLinkStoreDelete delete
                                                    && delete.key()
                                                            .value()
                                                            .startsWith("authority\0")
                                                    && delete.key().value().endsWith(authorityKey));
            if (authorityPut && conflictNextAuthorityPut.compareAndSet(true, false)) {
                ZLinkStoreKey key =
                        request.mutations().stream()
                                .filter(ZLinkStorePut.class::isInstance)
                                .map(ZLinkStorePut.class::cast)
                                .map(ZLinkStorePut::key)
                                .filter(
                                        candidate ->
                                                candidate.value().startsWith("authority\0")
                                                        && candidate.value().endsWith(authorityKey))
                                .findFirst()
                                .orElseThrow();
                return inner.read(key, cancellation)
                        .thenCompose(
                                read -> {
                                    var current =
                                            (systems.zlink.framework.locationprovider
                                                            .ZLinkStoreReadFound)
                                                    read;
                                    return inner.write(
                                                    new ZLinkStoreWriteRequest(
                                                            List.of(),
                                                            List.of(
                                                                    new ZLinkStorePut(
                                                                            key,
                                                                            current.value().bytes(),
                                                                            null))),
                                                    cancellation)
                                            .thenCompose(
                                                    rewritten -> {
                                                        var applied =
                                                                (ZLinkStoreWriteApplied) rewritten;
                                                        assertNotEquals(
                                                                current.value().version(),
                                                                applied.putVersions().get(key));
                                                        return inner.write(request, cancellation)
                                                                .thenApply(
                                                                        result -> {
                                                                            assertInstanceOf(
                                                                                    systems.zlink
                                                                                            .framework
                                                                                            .locationprovider
                                                                                            .ZLinkStoreWriteConflict
                                                                                            .class,
                                                                                    result);
                                                                            return result;
                                                                        });
                                                    });
                                });
            }
            if (authorityDelete && failNextAuthorityDelete.compareAndSet(true, false)) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("injected authority release failure"));
            }
            CompletionStage<ZLinkStoreWriteResult> written = inner.write(request, cancellation);
            if (authorityPut && watchNextAuthorityPut.compareAndSet(true, false)) {
                written =
                        written.thenApply(
                                result -> {
                                    if (result instanceof ZLinkStoreWriteApplied) {
                                        closingAuthorityStored.complete(null);
                                    }
                                    return result;
                                });
            }
            if (!authorityDelete) {
                return written;
            }
            return written.thenApply(
                    result -> {
                        if (result instanceof ZLinkStoreWriteApplied) {
                            EVENTS.add("authorityReleased");
                            authorityDeleted.complete(null);
                        }
                        return result;
                    });
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }
    }

    static final class OnClosingFailure extends RuntimeException {
        static final String MARKER = "spot-close-on-closing-failure";

        OnClosingFailure() {
            super(MARKER);
        }
    }

    public record Probe(String spotId) {}

    public record Reply(@Nullable String spotId) {}

    public record JoinRequest(String spotId) {}

    private static volatile java.time.Instant closingDeadline;

    public static final class CloseSpot implements ZLinkSpot<Player> {
        private final ZLinkSpotContext context;

        public CloseSpot(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(ProbeHandler.class);
        }

        @Override
        public CompletionStage<Void> onClosing(ZLinkSpotClosingContext closing) {
            closingDeadline = closing.deadline();
            ON_CLOSING_CALLS.incrementAndGet();
            EVENTS.add("onClosing");
            if (ON_CLOSING_THROWS.get()) {
                throw new OnClosingFailure();
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            if (HOLD_JOIN_CALLBACK.compareAndSet(true, false)) {
                joinCallbackEntered.complete(null);
                return joinCallbackRelease.thenApply(ignored -> ZLinkSpotActorJoinResult.accept());
            }
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            EVENTS.add("joinCompleted");
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class ProbeHandler
            implements ZLinkSpotRequestHandler<CloseSpot, Probe, Reply> {
        @Override
        public CompletionStage<Reply> handle(CloseSpot spot, Probe request) {
            int call = HANDLER_CALLS.incrementAndGet();
            CompletableFuture<Void> blocked = handlerBlock;
            handlerEntered.complete(null);
            switch (HANDLER_MODE.get()) {
                case "firstBlock" -> {
                    CompletionStage<Reply> reply =
                            blocked.thenApply(ignored -> new Reply(request.spotId()));
                    return call == 1 ? reply : ZLinkSerialExecutionQueue.yieldCurrent(reply);
                }
                case "yieldUntilRelease" -> {
                    return ZLinkSerialExecutionQueue.yieldCurrent(
                            handlerBlock.thenApply(ignored -> new Reply(request.spotId())));
                }
                case "closeTwiceThenComplete" -> {
                    spot.context().close();
                    spot.context().close();
                    EVENTS.add("handlerReturned");
                    return CompletableFuture.completedFuture(new Reply(request.spotId()));
                }
                case "closeThenThrow" -> {
                    spot.context().close();
                    EVENTS.add("handlerThrew");
                    throw new IllegalStateException("close-then-throw");
                }
                default -> {
                    return handlerBlock.thenApply(ignored -> new Reply(request.spotId()));
                }
            }
        }
    }

    public static final class Player implements ZLinkActor {
        private final ZLinkActorContext context;

        public Player(ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion completion) {
            assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, completion);

            joinCompleted.complete(null);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public static final class EntrySpot implements ZLinkEntrySpot<Player> {
        private final ZLinkEntrySpotContext context;

        public EntrySpot(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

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
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class JoinHandler
            implements ZLinkEntrySpotActorRequestHandler<EntrySpot, Player, JoinRequest, String> {
        @Override
        public CompletionStage<String> handle(
                EntrySpot spot, Player actor, ZLinkMessageContext context, JoinRequest request) {
            actor.context().joinSpot(request.spotId()).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }
}
