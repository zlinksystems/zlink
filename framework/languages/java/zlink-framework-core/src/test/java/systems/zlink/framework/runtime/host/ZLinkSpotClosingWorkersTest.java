package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.SpotRef;
import systems.zlink.framework.spots.ZLinkActorCreateResponse;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkInstanceSpot;
import systems.zlink.framework.spots.ZLinkInstanceSpotContext;
import systems.zlink.framework.spots.ZLinkIoWorkerTask;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotCloseReason;
import systems.zlink.framework.spots.ZLinkSpotClosingContext;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;
import systems.zlink.framework.spots.ZLinkWorkerCall;
import systems.zlink.framework.spots.ZLinkWorkerTask;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Spot model §3.4 & §6.2 & Host relocation §13: closing waits for workers without blocking peers.
 */
final class ZLinkSpotClosingWorkersTest {
    private static final String MESH = "closing-workers";
    private static final Duration WAIT = Duration.ofSeconds(10);

    private interface WorkerTarget {
        String spotId();

        <T> ZLinkWorkerCall<T> runCpuWorker(ZLinkWorkerTask<T> work);

        <T> ZLinkWorkerCall<T> runIoWorker(ZLinkIoWorkerTask<T> work);

        static WorkerTarget of(ZLinkSpotContext ctx) {
            return new WorkerTarget() {
                @Override
                public String spotId() {
                    return ctx.spotId();
                }

                @Override
                public <T> ZLinkWorkerCall<T> runCpuWorker(ZLinkWorkerTask<T> work) {
                    return ctx.runCpuWorker(work);
                }

                @Override
                public <T> ZLinkWorkerCall<T> runIoWorker(ZLinkIoWorkerTask<T> work) {
                    return ctx.runIoWorker(work);
                }
            };
        }

        static WorkerTarget of(ZLinkInstanceSpotContext ctx) {
            return new WorkerTarget() {
                @Override
                public String spotId() {
                    return ctx.spotId();
                }

                @Override
                public <T> ZLinkWorkerCall<T> runCpuWorker(ZLinkWorkerTask<T> work) {
                    return ctx.runCpuWorker(work);
                }

                @Override
                public <T> ZLinkWorkerCall<T> runIoWorker(ZLinkIoWorkerTask<T> work) {
                    return ctx.runIoWorker(work);
                }
            };
        }
    }

    private static final Map<String, WorkerTarget> CONTEXTS = new ConcurrentHashMap<>();
    private static final Map<String, AtomicInteger> CLOSING_COUNTS = new ConcurrentHashMap<>();
    private static final Map<String, ClosingRecord> CLOSING_RECORDS = new ConcurrentHashMap<>();
    private static final Map<String, CompletableFuture<Void>> CLOSED_SIGNALS =
            new ConcurrentHashMap<>();
    private static final AtomicReference<CompletableFuture<Void>> HOLD_CLOSING =
            new AtomicReference<>();
    private static final AtomicReference<CompletableFuture<Void>> CLOSING_ENTERED =
            new AtomicReference<>();
    private static final AtomicReference<Boolean> RUN_WORKER_IN_CLOSING =
            new AtomicReference<>(false);
    private static final AtomicReference<ProbeActor> LAST_ACTOR = new AtomicReference<>();
    private static final AtomicReference<HeldWorker> ACTOR_HELD_WORKER = new AtomicReference<>();
    private static final AtomicReference<CompletableFuture<Void>> ACTOR_LEFT_SIGNAL =
            new AtomicReference<>();
    private static final AtomicReference<Boolean> SUBMIT_WORKER_ON_JOIN =
            new AtomicReference<>(false);
    private static final AtomicReference<Boolean> START_HELD_WORKER_ON_PING_IO =
            new AtomicReference<>();
    private static final AtomicReference<HeldWorker> PING_HELD_WORKER = new AtomicReference<>();
    private static final AtomicInteger CALLBACK_WORKER_RESULT = new AtomicInteger();

    record ClosingRecord(ZLinkSpotCloseReason reason, Instant deadline, Instant calledAt) {}

    record PingRequest(String text) {}

    record PingReply(String text) {}

    @AfterEach
    void resetProbes() {
        var hold = HOLD_CLOSING.getAndSet(null);
        if (hold != null) hold.complete(null);
        CLOSING_ENTERED.set(null);
        LAST_ACTOR.set(null);
        ACTOR_HELD_WORKER.set(null);
        ACTOR_LEFT_SIGNAL.set(null);
        SUBMIT_WORKER_ON_JOIN.set(false);
        START_HELD_WORKER_ON_PING_IO.set(null);
        var pingWorker = PING_HELD_WORKER.getAndSet(null);
        if (pingWorker != null) pingWorker.release();
        RUN_WORKER_IN_CLOSING.set(false);
        CALLBACK_WORKER_RESULT.set(0);
        CONTEXTS.clear();
        CLOSING_COUNTS.clear();
        CLOSING_RECORDS.clear();
        CLOSED_SIGNALS.clear();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void explicitCloseWaitsForWorkerWithoutBlockingOtherSpot(boolean io) throws Exception {
        var store = new ZLinkInMemoryLocationRepository();
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.start(
                        singleHostOptions(RoutingId.from("exp-" + io), store, null))) {
            awaitReady(runtime);
            var spots = runtime.spotManager();
            SpotRef spotA =
                    await(
                                    spots.getOrCreate("spot-a", "user")
                                            .inMesh(MESH)
                                            .request(ZLinkMessage.empty())
                                            .timeout(WAIT)
                                            .submit())
                            .spot();
            SpotRef spotB =
                    await(
                                    spots.getOrCreate("spot-b", "user")
                                            .inMesh(MESH)
                                            .request(ZLinkMessage.empty())
                                            .timeout(WAIT)
                                            .submit())
                            .spot();

            try (var worker = startHeldWorker(CONTEXTS.get("spot-a"), io)) {
                worker.awaitStarted();
                var closeA = spots.close(spotA).toCompletableFuture();
                assertTrue(await(spots.close(spotB)));

                assertEquals(1, closingCount("spot-b"));
                assertEquals(0, closingCount("spot-a"));
                assertFalse(closeA.isDone());

                worker.release();
                assertTrue(await(closeA));
                assertEquals(1, closingCount("spot-a"));
                var record = CLOSING_RECORDS.get("spot-a");
                assertEquals(ZLinkSpotCloseReason.EXPLICIT_CLOSE, record.reason());
                assertTrue(record.deadline().isAfter(record.calledAt().plusSeconds(1)));
            }
        }
    }

    @Test
    void explicitCloseWaitsForSecondWorkerAndAllowsCallbackWorker() throws Exception {
        RUN_WORKER_IN_CLOSING.set(true);
        var store = new ZLinkInMemoryLocationRepository();
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.start(
                        singleHostOptions(RoutingId.from("rearm"), store, null))) {
            awaitReady(runtime);
            var spots = runtime.spotManager();
            SpotRef spot =
                    await(
                                    spots.getOrCreate("rearm-spot", "user")
                                            .inMesh(MESH)
                                            .request(ZLinkMessage.empty())
                                            .timeout(WAIT)
                                            .submit())
                            .spot();
            var ctx = CONTEXTS.get("rearm-spot");
            var firstStarted = new CompletableFuture<Void>();
            var firstRelease = new CompletableFuture<Void>();
            var secondStarted = new CompletableFuture<Void>();
            var secondRelease = new CompletableFuture<Void>();
            try {
                ctx.runIoWorker(
                                ct1 -> {
                                    firstStarted.complete(null);
                                    return firstRelease.thenApply(
                                            ignored -> {
                                                ctx.runIoWorker(
                                                                ct2 -> {
                                                                    secondStarted.complete(null);
                                                                    return secondRelease.thenApply(
                                                                            v -> 2);
                                                                })
                                                        .submit();
                                                return 1;
                                            });
                                })
                        .submit();
                await(firstStarted);

                var closeFuture = spots.close(spot).toCompletableFuture();
                Thread.sleep(30);
                assertEquals(0, closingCount("rearm-spot"));

                firstRelease.complete(null);
                await(secondStarted);
                Thread.sleep(30);
                assertEquals(0, closingCount("rearm-spot"));

                secondRelease.complete(null);
                assertTrue(await(closeFuture));
                assertEquals(1, closingCount("rearm-spot"));
                assertEquals(99, CALLBACK_WORKER_RESULT.get());
            } finally {
                firstRelease.complete(null);
                secondRelease.complete(null);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void idleEvictedDefersWhileWorkerRunsAndEvictsAfterCompletion(boolean io) throws Exception {
        var store = new ZLinkInMemoryLocationRepository();
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.start(
                        singleHostOptions(
                                RoutingId.from("idle-" + io), store, Duration.ofMillis(100)))) {
            awaitReady(runtime);
            START_HELD_WORKER_ON_PING_IO.set(io);
            await(
                    runtime.route()
                            .requestToSpot("idle-inst", new PingRequest("hi"))
                            .instanceSpot("instance")
                            .inMesh(MESH)
                            .timeout(WAIT)
                            .submit(PingReply.class));

            HeldWorker worker = PING_HELD_WORKER.get();
            assertNotNull(worker);
            try (worker) {
                worker.awaitStarted();
                await(
                        runtime.route()
                                .requestToSpot("idle-probe", new PingRequest("probe"))
                                .instanceSpot("instance")
                                .inMesh(MESH)
                                .timeout(WAIT)
                                .submit(PingReply.class));
                awaitClosed("idle-probe");
                assertEquals(0, closingCount("idle-inst"));

                worker.release();
                awaitClosed("idle-inst");
                assertEquals(1, closingCount("idle-inst"));
                assertEquals(
                        ZLinkSpotCloseReason.IDLE_EVICTED,
                        CLOSING_RECORDS.get("idle-inst").reason());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void relocateCompletesWithoutWaitingForHeldWorkerAndShutdownWaits(boolean shutdownWhileHeld)
            throws Exception {
        var store = new ZLinkInMemoryLocationRepository();
        try (var source =
                ZLinkFrameworkRuntimeTestAccess.start(
                        relocationHostOptions(RoutingId.from("reloc-src"), store, null))) {
            awaitReady(source);
            var spots = source.spotManager();
            await(
                    spots.getOrCreate("reloc-1", "user")
                            .inMesh(MESH)
                            .request(ZLinkMessage.empty())
                            .timeout(WAIT)
                            .submit());
            await(
                    spots.getOrCreate("reloc-2", "user")
                            .inMesh(MESH)
                            .request(ZLinkMessage.empty())
                            .timeout(WAIT)
                            .submit());
            String sourceEndpoint =
                    source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
            try (var target =
                    ZLinkFrameworkRuntimeTestAccess.start(
                            relocationHostOptions(
                                    RoutingId.from("reloc-dst"), store, sourceEndpoint))) {
                awaitReady(target);
                for (var host : java.util.List.of(source, target)) {
                    try (var ready =
                            ZLinkRelocationObservationPublicTest.observe(
                                    host.routeMeshRuntime().observe(MESH, 8),
                                    status -> status.isReady() && status.readyPeerCount() > 0)) {
                        await(ready.result);
                    }
                }

                try (var worker = startHeldWorker(CONTEXTS.get("reloc-1"), true)) {
                    worker.awaitStarted();
                    var result =
                            await(
                                    source.relocate(
                                            new ZLinkFrameworkRelocationOptions(
                                                    ZLinkFrameworkRelocationMode
                                                            .PLANNED_MAINTENANCE,
                                                    null,
                                                    WAIT)));
                    assertEquals(
                            ZLinkFrameworkRelocationOutcome.RELOCATED,
                            result.outcome(),
                            result::toString);
                    assertEquals(
                            ZLinkFrameworkRelocationReason.NONE, result.reason(), result::toString);
                    assertEquals(0, closingCount("reloc-1"));

                    if (shutdownWhileHeld) {
                        var shutdown = source.shutdown(Duration.ofSeconds(5)).toCompletableFuture();
                        Thread.sleep(80);
                        assertFalse(shutdown.isDone());
                        assertEquals(0, closingCount("reloc-1"));

                        worker.release();
                        await(shutdown);
                    } else {
                        worker.release();
                        awaitClosed("reloc-1");
                    }
                    assertEquals(1, closingCount("reloc-1"));
                    assertEquals(
                            ZLinkSpotCloseReason.RELOCATION_OUT,
                            CLOSING_RECORDS.get("reloc-1").reason());
                }
            }
        }
    }

    @Test
    void explicitCloseMidWaitHostShutdownWaitsAndCallsOnClosingOnce() throws Exception {
        var store = new ZLinkInMemoryLocationRepository();
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.start(
                        singleHostOptions(RoutingId.from("mid-shut"), store, null))) {
            awaitReady(runtime);
            var spots = runtime.spotManager();
            SpotRef spot =
                    await(
                                    spots.getOrCreate("mid-spot", "user")
                                            .inMesh(MESH)
                                            .request(ZLinkMessage.empty())
                                            .timeout(WAIT)
                                            .submit())
                            .spot();

            try (var worker = startHeldWorker(CONTEXTS.get("mid-spot"), true)) {
                worker.awaitStarted();
                var closeFuture = spots.close(spot).toCompletableFuture();
                Thread.sleep(30);
                assertEquals(0, closingCount("mid-spot"));

                var shutdown = runtime.shutdown(Duration.ofSeconds(5)).toCompletableFuture();
                Thread.sleep(80);
                assertFalse(shutdown.isDone());
                assertEquals(0, closingCount("mid-spot"));

                worker.release();
                await(shutdown);
                assertTrue(await(closeFuture));
                assertEquals(1, closingCount("mid-spot"));
            }
        }
    }

    @Test
    void actorSubmittedWorkerIsWaitedBySubmittingSpotBeforeOnClosing() throws Exception {
        SUBMIT_WORKER_ON_JOIN.set(true);
        var leftSignal = new CompletableFuture<Void>();
        ACTOR_LEFT_SIGNAL.set(leftSignal);
        var store = new ZLinkInMemoryLocationRepository();
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.start(
                        singleHostOptions(RoutingId.from("actor-worker-host"), store, null))) {
            awaitReady(runtime);
            var spots = runtime.spotManager();
            SpotRef spot =
                    await(
                                    spots.getOrCreate("actor-spot", "user")
                                            .inMesh(MESH)
                                            .request(ZLinkMessage.empty())
                                            .timeout(WAIT)
                                            .submit())
                            .spot();
            await(
                    runtime.actorManager()
                            .getOrCreate("actor-w-1", "probe-actor")
                            .inMesh(MESH)
                            .request(ZLinkMessage.empty())
                            .timeout(WAIT)
                            .submit());
            assertEquals(
                    "scheduled",
                    await(
                            runtime.actorClient()
                                    .requestToActor("actor-w-1", new JoinSpotCommand())
                                    .timeout(WAIT)
                                    .submit(String.class)));
            await(leftSignal);

            try (var worker = ACTOR_HELD_WORKER.get()) {
                assertNotNull(worker);
                worker.awaitStarted();

                var closeFuture = spots.close(spot).toCompletableFuture();
                Thread.sleep(40);
                assertFalse(closeFuture.isDone());
                assertEquals(0, closingCount("actor-spot"));

                worker.release();
                assertTrue(await(closeFuture));
                assertEquals(1, closingCount("actor-spot"));
            }
        }
    }

    private static int closingCount(String spotId) {
        var counter = CLOSING_COUNTS.get(spotId);
        return counter == null ? 0 : counter.get();
    }

    private static void awaitClosed(String spotId) throws Exception {
        await(CLOSED_SIGNALS.computeIfAbsent(spotId, ignored -> new CompletableFuture<>()));
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static void awaitReady(ZLinkFrameworkRuntime runtime) throws Exception {
        await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
        if (!runtime.isReady()) {
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
        }
        assertTrue(runtime.isReady());
    }

    private static DefaultZLinkFrameworkOptions singleHostOptions(
            RoutingId rid, ZLinkInMemoryLocationRepository store, Duration idleTimeout) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.setDefaultRequestTimeout(Duration.ofSeconds(5));
        var node = options.addRouteMesh(MESH).listen("tcp://127.0.0.1:0").setRoutingId(rid);
        if (idleTimeout != null) node.setInstanceSpotIdleTimeout(idleTimeout);
        var server = node.objects().server();
        server.addEntrySpot(ProbeEntrySpot.class);
        server.addActorFactory(
                "probe-actor",
                ProbeActor.class,
                ProbeActorFactory.class,
                f -> f.disableRelocation());
        server.addSpotFactory("user", ProbeUserSpot.class, f -> f.disableRelocation());
        server.addInstanceSpotFactory(
                "instance", ProbeInstanceSpot.class, f -> f.disableRelocation());
        return options;
    }

    private static DefaultZLinkFrameworkOptions relocationHostOptions(
            RoutingId rid, ZLinkInMemoryLocationRepository store, String peer) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.configureLocations().setRouteCacheMaxAge(Duration.ZERO);
        options.setDefaultRequestTimeout(Duration.ofSeconds(5));
        var node = options.addRouteMesh(MESH).listen("tcp://127.0.0.1:0").setRoutingId(rid);
        if (peer != null) node.peerConnections().connect(peer);
        var server = node.objects().server();
        server.addEntrySpot(ProbeEntrySpot.class);
        server.addSpotFactory(
                "user",
                ProbeUserSpot.class,
                f -> {
                    f.executionMode(ZLinkUserSpotExecutionMode.SPOT_WIDE);
                    f.recreateOnRelocation();
                });
        return options;
    }

    private static HeldWorker startHeldWorker(WorkerTarget ctx, boolean io) {
        var started = new CompletableFuture<Void>();
        var ioRelease = new CompletableFuture<Void>();
        var cpuRelease = new CountDownLatch(1);
        if (io) {
            ctx.runIoWorker(
                            ct -> {
                                started.complete(null);
                                return ioRelease.thenApply(v -> 1);
                            })
                    .submit();
        } else {
            ctx.runCpuWorker(
                            ct -> {
                                started.complete(null);
                                try {
                                    cpuRelease.await(WAIT.toMillis(), TimeUnit.MILLISECONDS);
                                } catch (InterruptedException e) {
                                    Thread.currentThread().interrupt();
                                }
                                return 1;
                            })
                    .submit();
        }
        return new HeldWorker(started, ioRelease, cpuRelease);
    }

    private static final class HeldWorker implements AutoCloseable {
        private final CompletableFuture<Void> started;
        private final CompletableFuture<Void> ioRelease;
        private final CountDownLatch cpuRelease;

        HeldWorker(
                CompletableFuture<Void> started,
                CompletableFuture<Void> ioRelease,
                CountDownLatch cpuRelease) {
            this.started = started;
            this.ioRelease = ioRelease;
            this.cpuRelease = cpuRelease;
        }

        void awaitStarted() throws Exception {
            await(started);
        }

        void release() {
            ioRelease.complete(null);
            cpuRelease.countDown();
        }

        @Override
        public void close() {
            release();
        }
    }

    private static CompletionStage<Void> recordClosing(
            WorkerTarget ctx, ZLinkSpotClosingContext closing) {
        CLOSING_COUNTS.computeIfAbsent(ctx.spotId(), k -> new AtomicInteger()).incrementAndGet();
        CLOSING_RECORDS.put(
                ctx.spotId(),
                new ClosingRecord(closing.reason(), closing.deadline(), Instant.now()));
        var entered = CLOSING_ENTERED.get();
        if (entered != null) entered.complete(null);

        CompletionStage<Void> stage = CompletableFuture.completedFuture(null);
        if (Boolean.TRUE.equals(RUN_WORKER_IN_CLOSING.get())) {
            stage =
                    ctx.runIoWorker(ct -> CompletableFuture.completedFuture(99))
                            .submit()
                            .thenAccept(CALLBACK_WORKER_RESULT::set);
        }
        var hold = HOLD_CLOSING.get();
        if (hold != null) {
            stage = stage.thenCompose(ignored -> hold);
        }
        return stage.whenComplete(
                (ignored, err) ->
                        CLOSED_SIGNALS
                                .computeIfAbsent(ctx.spotId(), k -> new CompletableFuture<>())
                                .complete(null));
    }

    public record ProbeActor(ZLinkActorContext context) implements ZLinkActor {}

    public static final class ProbeActorFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new ProbeActor(context));
        }
    }

    public record JoinSpotCommand() {}

    public static final class JoinSpotHandler
            implements ZLinkEntrySpotActorRequestHandler<
                    ProbeEntrySpot, ProbeActor, JoinSpotCommand, String> {
        @Override
        public CompletionStage<String> handle(
                ProbeEntrySpot spot,
                ProbeActor actor,
                ZLinkMessageContext context,
                JoinSpotCommand request) {
            actor.context().joinSpot("actor-spot").defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public record ProbeEntrySpot(ZLinkEntrySpotContext context)
            implements ZLinkEntrySpot<ProbeActor> {
        @Override
        public void configure() {
            context.handlers().addHandler(JoinSpotHandler.class);
        }

        @Override
        public CompletionStage<ZLinkActorCreateResponse> onCreateActor(
                ProbeActor actor, ZLinkMessage request) {
            LAST_ACTOR.set(actor);
            return CompletableFuture.completedFuture(ZLinkActorCreateResponse.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ProbeActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ProbeActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public record ProbeUserSpot(ZLinkSpotContext context) implements ZLinkSpot<ProbeActor> {
        @Override
        public void configure() {
            CONTEXTS.put(context.spotId(), WorkerTarget.of(context));
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ProbeActor actor) {
            if (Boolean.TRUE.equals(SUBMIT_WORKER_ON_JOIN.get())) {
                ACTOR_HELD_WORKER.set(startHeldWorker(WorkerTarget.of(context), true));
                return context.leaveActor(actor)
                        .whenComplete(
                                (ignored, err) -> {
                                    var signal = ACTOR_LEFT_SIGNAL.get();
                                    if (signal != null) {
                                        if (err != null) signal.completeExceptionally(err);
                                        else signal.complete(null);
                                    }
                                });
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ProbeActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onClosing(ZLinkSpotClosingContext closing) {
            return recordClosing(WorkerTarget.of(context), closing);
        }
    }

    public record ProbeInstanceSpot(ZLinkInstanceSpotContext context) implements ZLinkInstanceSpot {
        @Override
        public void configure() {
            CONTEXTS.put(context.spotId(), WorkerTarget.of(context));
            context.handlers().addPacket(PingHandler.class);
        }

        @Override
        public CompletionStage<Void> onClosing(ZLinkSpotClosingContext closing) {
            return recordClosing(WorkerTarget.of(context), closing);
        }
    }

    public static final class PingHandler
            implements ZLinkSpotRequestHandler<ProbeInstanceSpot, PingRequest, PingReply> {
        @Override
        public CompletionStage<PingReply> handle(ProbeInstanceSpot spot, PingRequest request) {
            Boolean io = START_HELD_WORKER_ON_PING_IO.get();
            if (io != null && "idle-inst".equals(spot.context().spotId())) {
                HeldWorker worker = startHeldWorker(WorkerTarget.of(spot.context()), io);
                PING_HELD_WORKER.set(worker);
                return worker.started.thenApply(ignored -> new PingReply(request.text()));
            }
            return CompletableFuture.completedFuture(new PingReply(request.text()));
        }
    }
}
