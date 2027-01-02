/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorClient;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.actors.ZLinkActorRelocationAdapter;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationMode;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOutcome;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationResult;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntimeTestAccess;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkSpotActorSendHandler;
import systems.zlink.framework.spots.ZLinkSpotContext;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

/**
 * A transferred Actor must already carry confirmed authority tracking when it becomes visible in
 * the target registry, so messages sent from {@code OnJoinedActor} or arriving from another node
 * are admitted under the committed authority (Location runtime §7, Relocation flow §4).
 */
final class ZLinkTransferredActorPublicationAuthorityTest {
    private static final long WAIT_SECONDS = 10;
    private static final String PLAYER = "player-1";
    private static final String TABLE = "table-1";
    private static final String ACTOR_KEY = "authority\0actor\0" + PLAYER;
    private static final AtomicReference<ZLinkActorClient> TARGET_CLIENT = new AtomicReference<>();
    private static final AtomicReference<String> JOIN_SEND_RESULT = new AtomicReference<>();
    private static final AtomicReference<String> JOIN_REQUEST_RESULT = new AtomicReference<>();
    private static final CopyOnWriteArrayList<String> UNCONFIRMED_LOGS =
            new CopyOnWriteArrayList<>();

    private static CompletableFuture<Void> joinedEntered;
    private static CompletableFuture<Void> joinedRelease;
    private static CompletableFuture<Void> joinCallsDone;
    private static CompletableFuture<Void> pingHandled;
    private static CompletableFuture<Void> completionRelease;
    private static AtomicBoolean sendFromJoined;
    private static AtomicBoolean requestFromJoined;

    @BeforeEach
    void reset() {
        TARGET_CLIENT.set(null);
        JOIN_SEND_RESULT.set(null);
        JOIN_REQUEST_RESULT.set(null);
        UNCONFIRMED_LOGS.clear();
        joinedEntered = new CompletableFuture<>();
        joinedRelease = CompletableFuture.completedFuture(null);
        joinCallsDone = new CompletableFuture<>();
        pingHandled = new CompletableFuture<>();
        completionRelease = CompletableFuture.completedFuture(null);
        sendFromJoined = new AtomicBoolean();
        requestFromJoined = new AtomicBoolean();
    }

    @ParameterizedTest
    @CsvSource({"PER_ACTOR", "SPOT_WIDE"})
    void joinedCallbackSendAndRequestAreAdmittedAfterAuthorityTracking(
            ZLinkUserSpotExecutionMode executionMode) throws Exception {
        sendFromJoined.set(true);
        // SPOT_WIDE shares one gate between Spot and member Actor, so awaiting a member request
        // inside OnJoinedActor is rejected by rule.
        requestFromJoined.set(executionMode == ZLinkUserSpotExecutionMode.PER_ACTOR);
        var store = new CommitGateStore();
        var logHandler = attachUnconfirmedLogObserver();
        try (var source = start(options("pub-src", store, null, false, executionMode))) {
            source.actorManager()
                    .create(PLAYER, "player")
                    .submit()
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            try (var target =
                    start(
                            options(
                                    "pub-tgt",
                                    store,
                                    source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, "game")
                                            .endpoint(),
                                    true,
                                    executionMode))) {
                awaitServing(source, target);
                TARGET_CLIENT.set(target.actorClient());
                target.spotManager()
                        .getOrCreate(TABLE, "table")
                        .submit()
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS);

                var laneEntered = new CompletableFuture<Void>();
                var laneRelease = new CompletableFuture<Void>();
                store.armHoldBeforePublishRead(
                        ZLinkFrameworkRuntimeTestAccess.locationRuntime(target),
                        laneEntered,
                        laneRelease);
                try {
                    assertEquals(
                            "scheduled",
                            source.actorClient()
                                    .requestToActor(PLAYER, new JoinRequest(TABLE))
                                    .timeout(Duration.ofSeconds(WAIT_SECONDS))
                                    .submit(String.class)
                                    .toCompletableFuture()
                                    .get(WAIT_SECONDS, TimeUnit.SECONDS));
                    laneEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
                    boolean enteredWhileHeld = awaitBriefly(joinedEntered, 250);
                    if (enteredWhileHeld) {
                        joinCallsDone.get(WAIT_SECONDS, TimeUnit.SECONDS);
                    }
                    assertFalse(
                            enteredWhileHeld,
                            "OnJoinedActor entered before authority tracking finished; send="
                                    + JOIN_SEND_RESULT.get()
                                    + " request="
                                    + JOIN_REQUEST_RESULT.get()
                                    + " logs="
                                    + UNCONFIRMED_LOGS);
                } finally {
                    laneRelease.complete(null);
                }

                joinedEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
                joinCallsDone.get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals("ok", JOIN_SEND_RESULT.get(), "logs=" + UNCONFIRMED_LOGS);
                if (requestFromJoined.get()) {
                    assertEquals("echo:hi", JOIN_REQUEST_RESULT.get(), "logs=" + UNCONFIRMED_LOGS);
                } else {
                    assertEquals("echo:hi", observeRequest(target.actorClient(), new Echo("hi")));
                }
                pingHandled.get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertTrue(
                        UNCONFIRMED_LOGS.isEmpty(),
                        "unexpected rejection logs: " + UNCONFIRMED_LOGS);
            }
        } finally {
            detachLogObserver(logHandler);
        }
    }

    @Test
    void crossNodeSendAndRequestAreAdmittedAfterAuthorityTracking() throws Exception {
        joinedRelease = new CompletableFuture<>();
        var store = new CommitGateStore();
        var logHandler = attachUnconfirmedLogObserver();
        try (var source =
                start(
                        options(
                                "xnode-src",
                                store,
                                null,
                                false,
                                ZLinkUserSpotExecutionMode.PER_ACTOR))) {
            source.actorManager()
                    .create(PLAYER, "player")
                    .submit()
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            try (var target =
                    start(
                            options(
                                    "xnode-tgt",
                                    store,
                                    source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, "game")
                                            .endpoint(),
                                    true,
                                    ZLinkUserSpotExecutionMode.PER_ACTOR))) {
                awaitServing(source, target);
                target.spotManager()
                        .getOrCreate(TABLE, "table")
                        .submit()
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS);

                var laneEntered = new CompletableFuture<Void>();
                var laneRelease = new CompletableFuture<Void>();
                store.armHoldBeforePublishRead(
                        ZLinkFrameworkRuntimeTestAccess.locationRuntime(target),
                        laneEntered,
                        laneRelease);
                String sendOutcome = null;
                String requestOutcome = null;
                boolean enteredWhileHeld = false;
                try {
                    assertEquals(
                            "scheduled",
                            source.actorClient()
                                    .requestToActor(PLAYER, new JoinRequest(TABLE))
                                    .timeout(Duration.ofSeconds(WAIT_SECONDS))
                                    .submit(String.class)
                                    .toCompletableFuture()
                                    .get(WAIT_SECONDS, TimeUnit.SECONDS));
                    laneEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
                    enteredWhileHeld = awaitBriefly(joinedEntered, 250);
                    if (enteredWhileHeld) {
                        sendOutcome = observeSend(source.actorClient(), new Ping());
                        requestOutcome = observeRequest(source.actorClient(), new Echo("xnode"));
                    }
                    assertFalse(
                            enteredWhileHeld,
                            "Actor became reachable before authority tracking finished; sender"
                                    + " send="
                                    + sendOutcome
                                    + " request="
                                    + requestOutcome
                                    + " targetLogs="
                                    + UNCONFIRMED_LOGS);
                } finally {
                    joinedRelease.complete(null);
                    laneRelease.complete(null);
                }

                joinedEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertEquals("ok", observeSend(source.actorClient(), new Ping()));
                assertEquals("echo:xnode", observeRequest(source.actorClient(), new Echo("xnode")));
                pingHandled.get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertTrue(
                        UNCONFIRMED_LOGS.isEmpty(),
                        "unexpected rejection logs: " + UNCONFIRMED_LOGS);
            }
        } finally {
            detachLogObserver(logHandler);
        }
    }

    @Test
    void aggregateRelocatedActorIsPublishedWithConfirmedAuthority() throws Exception {
        var store = new CommitGateStore();
        var logHandler = attachUnconfirmedLogObserver();
        try (var source =
                start(
                        options(
                                "agg-src",
                                store,
                                null,
                                true,
                                ZLinkUserSpotExecutionMode.SPOT_WIDE))) {
            source.spotManager()
                    .getOrCreate(TABLE, "table")
                    .submit()
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            source.actorManager()
                    .create(PLAYER, "player")
                    .submit()
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(
                    "scheduled",
                    source.actorClient()
                            .requestToActor(PLAYER, new JoinRequest(TABLE))
                            .timeout(Duration.ofSeconds(WAIT_SECONDS))
                            .submit(String.class)
                            .toCompletableFuture()
                            .get(WAIT_SECONDS, TimeUnit.SECONDS));
            joinedEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
            joinedEntered = new CompletableFuture<>();
            try (var target =
                    start(
                            options(
                                    "agg-tgt",
                                    store,
                                    source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, "game")
                                            .endpoint(),
                                    true,
                                    ZLinkUserSpotExecutionMode.SPOT_WIDE))) {
                awaitServing(source, target);

                var laneEntered = new CompletableFuture<Void>();
                var laneRelease = new CompletableFuture<Void>();
                store.armHoldBeforePublishRead(
                        ZLinkFrameworkRuntimeTestAccess.locationRuntime(target),
                        laneEntered,
                        laneRelease);
                CompletableFuture<ZLinkFrameworkRelocationResult> relocation;
                try {
                    relocation =
                            source.relocate(
                                            new ZLinkFrameworkRelocationOptions(
                                                    ZLinkFrameworkRelocationMode
                                                            .PLANNED_MAINTENANCE,
                                                    null,
                                                    Duration.ofSeconds(20)))
                                    .toCompletableFuture();
                    laneEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
                    boolean publishedWhileHeld =
                            awaitBrieflyUntil(
                                    () ->
                                            ZLinkFrameworkRuntimeTestAccess.actors(target)
                                                    .actorIdsInSpot(TABLE)
                                                    .contains(PLAYER),
                                    250);
                    String sendOutcome = null;
                    String requestOutcome = null;
                    if (publishedWhileHeld) {
                        sendOutcome = observeSend(target.actorClient(), new Ping());
                        requestOutcome = observeRequest(target.actorClient(), new Echo("agg"));
                    }
                    assertFalse(
                            publishedWhileHeld,
                            "aggregate Actor became visible before authority tracking finished;"
                                    + " send="
                                    + sendOutcome
                                    + " request="
                                    + requestOutcome
                                    + " targetLogs="
                                    + UNCONFIRMED_LOGS);
                } finally {
                    laneRelease.complete(null);
                }

                assertEquals(
                        ZLinkFrameworkRelocationOutcome.RELOCATED,
                        relocation.get(WAIT_SECONDS, TimeUnit.SECONDS).outcome());
                assertEquals("echo:agg", observeRequest(target.actorClient(), new Echo("agg")));
                assertEquals("ok", observeSend(target.actorClient(), new Ping()));
                pingHandled.get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertTrue(
                        UNCONFIRMED_LOGS.isEmpty(),
                        "unexpected rejection logs: " + UNCONFIRMED_LOGS);
            }
        } finally {
            detachLogObserver(logHandler);
        }
    }

    private static String observeSend(ZLinkActorClient client, Object message) {
        try {
            Object result =
                    client.sendToActor(PLAYER, message)
                            .submit()
                            .toCompletableFuture()
                            .get(WAIT_SECONDS, TimeUnit.SECONDS);
            return result == null ? "ok" : String.valueOf(result);
        } catch (Exception failure) {
            Throwable cause = failure.getCause() == null ? failure : failure.getCause();
            return cause.getClass().getSimpleName() + ": " + cause.getMessage();
        }
    }

    private static String observeRequest(ZLinkActorClient client, Object message) {
        try {
            return client.requestToActor(PLAYER, message)
                    .timeout(Duration.ofSeconds(WAIT_SECONDS))
                    .submit(String.class)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
        } catch (Exception failure) {
            Throwable cause = failure.getCause() == null ? failure : failure.getCause();
            return cause.getClass().getSimpleName() + ": " + cause.getMessage();
        }
    }

    private static boolean awaitBriefly(CompletableFuture<Void> future, long millis)
            throws Exception {
        try {
            future.get(millis, TimeUnit.MILLISECONDS);
            return true;
        } catch (TimeoutException ignored) {
            return false;
        }
    }

    private static boolean awaitBrieflyUntil(
            java.util.function.BooleanSupplier condition, long millis) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) return true;
            Thread.onSpinWait();
        }
        return condition.getAsBoolean();
    }

    private static Handler attachUnconfirmedLogObserver() {
        var logger =
                Logger.getLogger(
                        "systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer");
        var handler =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        String line = record.getMessage();
                        if (line != null && line.contains("not confirmed")) {
                            UNCONFIRMED_LOGS.add(line);
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        handler.setLevel(Level.ALL);
        logger.addHandler(handler);
        logger.setLevel(Level.ALL);
        return handler;
    }

    private static void detachLogObserver(Handler handler) {
        var logger =
                Logger.getLogger(
                        "systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer");
        logger.removeHandler(handler);
        handler.close();
    }

    private static ZLinkFrameworkRuntime start(DefaultZLinkFrameworkOptions options) {
        return assertTimeoutPreemptively(
                Duration.ofSeconds(WAIT_SECONDS),
                () -> ZLinkFrameworkRuntimeTestAccess.start(options));
    }

    private static void awaitServing(ZLinkFrameworkRuntime... runtimes) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        for (var runtime : runtimes) {
            while (runtime.status().state() != ZLinkFrameworkRuntimeState.SERVING) {
                assertTrue(
                        System.nanoTime() < deadline,
                        "runtime did not reach Serving: " + runtime.status().state());
                Thread.sleep(10);
            }
        }
    }

    private static DefaultZLinkFrameworkOptions options(
            String routingIdPrefix,
            ZLinkLocationStore locations,
            String sourceEndpoint,
            boolean hostsTable,
            ZLinkUserSpotExecutionMode executionMode) {
        var options = new DefaultZLinkFrameworkOptions();
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        options.addLocationStore(locations);
        var node = options.addRouteMesh("game");
        node.listen("tcp://127.0.0.1:0").setRoutingIdPrefix(routingIdPrefix);
        if (sourceEndpoint != null) node.peerConnections().connect(sourceEndpoint);
        var objects = node.objects().server();
        objects.addEntrySpot(Lobby.class);
        objects.addActorFactory(
                "player",
                Player.class,
                PlayerFactory.class,
                factory -> factory.preserveStateWith(EmptyState.class));
        if (hostsTable) {
            objects.addSpotFactory(
                    "table",
                    Table.class,
                    factory -> {
                        factory.executionMode(executionMode);
                        factory.recreateOnRelocation();
                    });
        }
        return options;
    }

    /**
     * Holds the target's location state lane once the relocated Actor authority has been committed
     * and is read back for publication.
     */
    private static final class CommitGateStore implements ZLinkLocationStore {
        private final ZLinkInMemoryLocationRepository inner = new ZLinkInMemoryLocationRepository();
        private volatile boolean armed;
        private volatile boolean committed;
        private final AtomicBoolean held = new AtomicBoolean();
        private volatile systems.zlink.framework.runtime.locations.ZLinkLocationRuntime
                targetLocation;
        private volatile CompletableFuture<Void> entered;
        private volatile CompletableFuture<Void> release;

        void armHoldBeforePublishRead(
                systems.zlink.framework.runtime.locations.ZLinkLocationRuntime targetLocation,
                CompletableFuture<Void> entered,
                CompletableFuture<Void> release) {
            this.targetLocation = targetLocation;
            this.entered = entered;
            this.release = release;
            this.committed = false;
            this.held.set(false);
            this.armed = true;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            if (armed
                    && committed
                    && ACTOR_KEY.equals(key.value())
                    && isPublishAuthorityRead()
                    && held.compareAndSet(false, true)) {
                ZLinkLocationRuntimeTestAccess.holdStateLane(targetLocation, entered, release);
                entered.join();
            }
            return inner.read(key, cancellation);
        }

        private static boolean isPublishAuthorityRead() {
            for (StackTraceElement frame : Thread.currentThread().getStackTrace()) {
                if (frame.getMethodName().equals("readTargetAuthorities")) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            return inner.write(request, cancellation)
                    .thenApply(
                            result -> {
                                if (armed
                                        && result instanceof ZLinkStoreWriteApplied
                                        && targetLocation != null
                                        && request.mutations().stream()
                                                .anyMatch(
                                                        mutation ->
                                                                mutation
                                                                                instanceof
                                                                                ZLinkStorePut put
                                                                        && ACTOR_KEY.equals(
                                                                                put.key().value())
                                                                        && new String(
                                                                                        put.bytes(),
                                                                                        java.nio
                                                                                                .charset
                                                                                                .StandardCharsets
                                                                                                .UTF_8)
                                                                                .contains(
                                                                                        targetLocation
                                                                                                .ownerId()))) {
                                    committed = true;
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

    public record JoinRequest(String spotId) {}

    public record Ping() {}

    public record Echo(String text) {}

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
            return completionRelease;
        }
    }

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public static final class EmptyState implements ZLinkActorRelocationAdapter<Player> {
        @Override
        public CompletionStage<byte[]> capture(
                Player actor, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(new byte[0]);
        }

        @Override
        public CompletionStage<Void> restore(
                Player actor, byte[] state, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Lobby implements ZLinkEntrySpot<Player> {
        private final ZLinkEntrySpotContext context;

        public Lobby(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(JoinHandler.class);
            context.handlers().addHandler(LobbyEchoHandler.class);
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

    public static final class Table implements ZLinkSpot<Player> {
        private final ZLinkSpotContext context;

        public Table(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(PingHandler.class);
            context.handlers().addHandler(EchoHandler.class);
            context.handlers().addHandler(TableJoinHandler.class);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, systems.zlink.framework.messaging.ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            joinedEntered.complete(null);
            ZLinkActorClient client = TARGET_CLIENT.get();
            CompletionStage<Void> sendStage =
                    sendFromJoined.get() && client != null
                            ? client.sendToActor(actor.context().actorId(), new Ping())
                                    .submit()
                                    .handle(
                                            (ignored, failure) -> {
                                                JOIN_SEND_RESULT.set(
                                                        failure == null
                                                                ? "ok"
                                                                : failure.toString());
                                                return null;
                                            })
                            : CompletableFuture.completedFuture(null);
            CompletionStage<Void> requestStage =
                    requestFromJoined.get() && client != null
                            ? client.requestToActor(actor.context().actorId(), new Echo("hi"))
                                    .timeout(Duration.ofSeconds(WAIT_SECONDS))
                                    .submit(String.class)
                                    .handle(
                                            (value, failure) -> {
                                                JOIN_REQUEST_RESULT.set(
                                                        failure == null
                                                                ? value
                                                                : failure.toString());
                                                joinCallsDone.complete(null);
                                                return null;
                                            })
                            : CompletableFuture.completedFuture(null);
            if (!requestFromJoined.get() || client == null) {
                return sendStage
                        .whenComplete((ignored, failure) -> joinCallsDone.complete(null))
                        .thenCompose(ignored -> joinedRelease);
            }
            return sendStage.thenCompose(ignored -> joinedRelease);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class JoinHandler
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, JoinRequest, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, JoinRequest request) {
            actor.context().joinSpot(request.spotId()).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public static final class TableJoinHandler
            implements ZLinkSpotActorRequestHandler<Table, Player, JoinRequest, String> {
        @Override
        public CompletionStage<String> handle(
                Table spot, Player actor, ZLinkMessageContext context, JoinRequest request) {
            actor.context().joinSpot(request.spotId()).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public static final class PingHandler
            implements ZLinkSpotActorSendHandler<Table, Player, Ping> {
        @Override
        public CompletionStage<Void> handle(
                Table spot, Player actor, ZLinkMessageContext context, Ping message) {
            pingHandled.complete(null);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class EchoHandler
            implements ZLinkSpotActorRequestHandler<Table, Player, Echo, String> {
        @Override
        public CompletionStage<String> handle(
                Table spot, Player actor, ZLinkMessageContext context, Echo message) {
            return CompletableFuture.completedFuture("echo:" + message.text());
        }
    }

    public static final class LobbyEchoHandler
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, Echo, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, Echo message) {
            return CompletableFuture.completedFuture("echo:" + message.text());
        }
    }
}
