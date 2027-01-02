package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.*;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.*;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * A User Spot leaves two same-node Actors one after the other. Each {@code leaveActor} returns the
 * Actor to the Entry Spot: the Entry Spot {@code OnJoinedActor} precedes the source callback and
 * the User Spot {@code OnLeaveActor} runs for both Actors (membership §4.1 return to Entry).
 */
final class ZLinkSpotLeaveToEntryTest {
    private static final String ROOM = "leave-room";
    private static final List<String> PLAYERS = List.of("player-1", "player-2");
    private static final List<String> EVENTS = new CopyOnWriteArrayList<>();
    private static final Map<String, Player> MEMBERS = new ConcurrentHashMap<>();
    private static volatile CompletableFuture<Void> joined;
    private static volatile CountDownLatch roomLeft;
    private static volatile boolean firstLeaveYields;
    private static volatile boolean destroyOnEntryJoin;
    private static volatile boolean rejoinOnEntryJoin;
    private static volatile CompletableFuture<Void> rejoinedFromEntry;
    private static volatile boolean leaveOnJoined;
    private static volatile String heldEntryJoinActor;
    private static volatile CompletableFuture<Void> entryJoinEntered;
    private static volatile CompletableFuture<Void> holdEntryJoin;
    private static final Map<String, ZLinkSpotContext> ROOMS = new ConcurrentHashMap<>();
    private static volatile CountDownLatch entryLeft;

    private static volatile EntryGate entryGate;

    private static final class EntryGate {
        final CompletableFuture<Void> started = new CompletableFuture<>();
        final CompletableFuture<Void> release = new CompletableFuture<>();
    }

    private static final class Store implements ZLinkLocationStore {
        private final ZLinkLocationStore inner = new ZLinkInMemoryLocationRepository();
        volatile ZLinkStoreKey refused;

        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return inner.read(key, cancellation);
        }

        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            if (refused != null
                    && request.mutations().stream()
                            .anyMatch(
                                    m ->
                                            m instanceof ZLinkStorePut put
                                                    && put.key().equals(refused))) {
                refused = null;
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Store unavailable"));
            }
            return inner.write(request, cancellation);
        }

        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }
    }

    @ParameterizedTest
    @EnumSource(ZLinkUserSpotExecutionMode.class)
    void lifecycleMembershipCompletion(ZLinkUserSpotExecutionMode mode) throws Exception {
        leaveTwoActors(false, false, false, mode, true);
    }

    @ParameterizedTest
    @EnumSource(ZLinkUserSpotExecutionMode.class)
    void rejoinWaitsForEntryCallbackAfterNestedLeave(ZLinkUserSpotExecutionMode mode)
            throws Exception {
        entryGate = new EntryGate();
        try {
            leaveTwoActors(false, false, false, mode, true);
        } finally {
            entryGate.release.complete(null);
            entryGate = null;
        }
    }

    @ParameterizedTest
    @EnumSource(ZLinkUserSpotExecutionMode.class)
    void returnedActorNextMessageWaitsForEntryOnJoinedActorAfterLifecycleLeave(
            ZLinkUserSpotExecutionMode mode) throws Exception {
        heldEntryJoinActor = PLAYERS.getLast();
        entryJoinEntered = new CompletableFuture<>();
        holdEntryJoin = new CompletableFuture<>();
        try {
            leaveTwoActors(false, false, false, mode, true);
        } finally {
            heldEntryJoinActor = null;
            entryJoinEntered = null;
            holdEntryJoin = null;
        }
    }

    @ParameterizedTest
    @EnumSource(ZLinkUserSpotExecutionMode.class)
    void returnedActorNextMessageWaitsForEntryOnJoinedActorAfterSpotLeave(
            ZLinkUserSpotExecutionMode mode) throws Exception {
        leaveOnJoined = false;
        firstLeaveYields = false;
        destroyOnEntryJoin = false;
        heldEntryJoinActor = PLAYERS.getLast();
        entryJoinEntered = new CompletableFuture<>();
        holdEntryJoin = new CompletableFuture<>();
        EVENTS.clear();
        MEMBERS.clear();
        ROOMS.clear();
        entryLeft = null;
        roomLeft = new CountDownLatch(PLAYERS.size());
        try {
            DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
            options.addLocationStore(new Store());
            options.configureDispatch()
                    .messageFlow(
                            systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.ERRORS);
            var node = options.addRouteMesh("game");
            node.listen("inproc://spot-leave-entry-" + System.nanoTime())
                    .setRoutingId(RoutingId.from("spot-leave-entry"));
            var objects = node.objects().server();
            objects.addEntrySpot(Entry.class);
            objects.addSpotFactory(
                    "room",
                    Room.class,
                    factory -> {
                        factory.executionMode(mode);
                        factory.recreateOnRelocation();
                    });
            objects.addActorFactory(
                    "player", Player.class, Factory.class, factory -> factory.disableRelocation());
            try (ZLinkFrameworkRuntime runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
                try {
                    ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
                    assertTrue(
                            ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                                    .toCompletableFuture()
                                    .get(3, TimeUnit.SECONDS));
                    runtime.spotManager()
                            .getOrCreate(ROOM, "room")
                            .submit()
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
                    for (String actorId : PLAYERS) {
                        assertInstanceOf(
                                ZLinkActorCreateResult.Created.class,
                                runtime.actorManager()
                                        .create(actorId, "player")
                                        .submit()
                                        .toCompletableFuture()
                                        .get(3, TimeUnit.SECONDS));
                        joined = new CompletableFuture<>();
                        assertEquals(
                                "scheduled",
                                runtime.actorClient()
                                        .requestToActor(actorId, new JoinRoom())
                                        .timeout(Duration.ofSeconds(3))
                                        .submit(String.class)
                                        .toCompletableFuture()
                                        .get(3, TimeUnit.SECONDS));
                        joined.get(3, TimeUnit.SECONDS);
                    }
                    EVENTS.clear();
                    assertEquals("left", leaveFromSpot(runtime), EVENTS.toString());
                    entryJoinEntered.get(3, TimeUnit.SECONDS);
                    joined = new CompletableFuture<>();
                    String id = PLAYERS.getLast();
                    CompletableFuture<String> nextJoin =
                            runtime.actorClient()
                                    .requestToActor(id, new JoinRoom())
                                    .timeout(Duration.ofSeconds(3))
                                    .submit(String.class)
                                    .toCompletableFuture();
                    assertThrows(
                            java.util.concurrent.TimeoutException.class,
                            () -> nextJoin.get(100, TimeUnit.MILLISECONDS),
                            "next message must wait for Entry.onJoinedActor");
                    holdEntryJoin.complete(null);
                    assertEquals("scheduled", nextJoin.get(3, TimeUnit.SECONDS), EVENTS.toString());
                    joined.get(3, TimeUnit.SECONDS);
                    int done = EVENTS.indexOf("entry-joined-done:" + id);
                    int handle = EVENTS.indexOf("entry-handle:" + id);
                    assertTrue(done >= 0 && handle > done, EVENTS.toString());
                } finally {
                    holdEntryJoin.complete(null);
                }
            }
        } finally {
            heldEntryJoinActor = null;
            entryJoinEntered = null;
            holdEntryJoin = null;
        }
    }

    @Test
    void returnedActorNextMessageUnblocksWhenEntryOnJoinedActorFails() throws Exception {
        leaveOnJoined = true;
        firstLeaveYields = false;
        destroyOnEntryJoin = false;
        heldEntryJoinActor = PLAYERS.getLast();
        entryJoinEntered = new CompletableFuture<>();
        holdEntryJoin = new CompletableFuture<>();
        EVENTS.clear();
        MEMBERS.clear();
        ROOMS.clear();
        entryLeft = new CountDownLatch(2);
        roomLeft = new CountDownLatch(PLAYERS.size());
        try {
            DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
            options.addLocationStore(new Store());
            options.configureDispatch()
                    .messageFlow(
                            systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.ERRORS);
            var node = options.addRouteMesh("game");
            node.listen("inproc://spot-leave-entry-fail-" + System.nanoTime())
                    .setRoutingId(RoutingId.from("spot-leave-entry-fail"));
            var objects = node.objects().server();
            objects.addEntrySpot(Entry.class);
            objects.addSpotFactory(
                    "room",
                    Room.class,
                    factory -> {
                        factory.executionMode(ZLinkUserSpotExecutionMode.PER_ACTOR);
                        factory.recreateOnRelocation();
                    });
            objects.addActorFactory(
                    "player", Player.class, Factory.class, factory -> factory.disableRelocation());
            try (ZLinkFrameworkRuntime runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
                try {
                    ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
                    assertTrue(
                            ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                                    .toCompletableFuture()
                                    .get(3, TimeUnit.SECONDS));
                    runtime.spotManager()
                            .getOrCreate(ROOM, "room")
                            .submit()
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
                    for (String actorId : PLAYERS) {
                        assertInstanceOf(
                                ZLinkActorCreateResult.Created.class,
                                runtime.actorManager()
                                        .create(actorId, "player")
                                        .submit()
                                        .toCompletableFuture()
                                        .get(3, TimeUnit.SECONDS));
                        joined = new CompletableFuture<>();
                        assertEquals(
                                "scheduled",
                                runtime.actorClient()
                                        .requestToActor(actorId, new JoinRoom())
                                        .timeout(Duration.ofSeconds(3))
                                        .submit(String.class)
                                        .toCompletableFuture()
                                        .get(3, TimeUnit.SECONDS));
                        joined.get(3, TimeUnit.SECONDS);
                    }
                    entryJoinEntered.get(3, TimeUnit.SECONDS);
                    joined = new CompletableFuture<>();
                    CompletableFuture<String> nextJoin =
                            runtime.actorClient()
                                    .requestToActor(PLAYERS.getLast(), new JoinRoom())
                                    .timeout(Duration.ofSeconds(3))
                                    .submit(String.class)
                                    .toCompletableFuture();
                    assertThrows(
                            java.util.concurrent.TimeoutException.class,
                            () -> nextJoin.get(100, TimeUnit.MILLISECONDS),
                            "next message must wait for Entry.onJoinedActor");
                    holdEntryJoin.completeExceptionally(new IllegalStateException("entry boom"));
                    assertEquals("scheduled", nextJoin.get(3, TimeUnit.SECONDS), EVENTS.toString());
                    joined.get(3, TimeUnit.SECONDS);
                } finally {
                    holdEntryJoin.complete(null);
                }
            }
        } finally {
            heldEntryJoinActor = null;
            entryJoinEntered = null;
            holdEntryJoin = null;
        }
    }

    @Test
    void entryOnJoinedActorCanDeferRejoinWithoutDeadlock() throws Exception {
        leaveOnJoined = true;
        firstLeaveYields = false;
        destroyOnEntryJoin = false;
        rejoinOnEntryJoin = true;
        rejoinedFromEntry = new CompletableFuture<>();
        heldEntryJoinActor = null;
        entryJoinEntered = null;
        holdEntryJoin = null;
        EVENTS.clear();
        MEMBERS.clear();
        ROOMS.clear();
        entryLeft = new CountDownLatch(2);
        roomLeft = new CountDownLatch(PLAYERS.size());
        try {
            DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
            options.addLocationStore(new Store());
            options.configureDispatch()
                    .messageFlow(
                            systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.ERRORS);
            var node = options.addRouteMesh("game");
            node.listen("inproc://spot-leave-entry-rejoin-" + System.nanoTime())
                    .setRoutingId(RoutingId.from("spot-leave-entry-rejoin"));
            var objects = node.objects().server();
            objects.addEntrySpot(Entry.class);
            objects.addSpotFactory(
                    "room",
                    Room.class,
                    factory -> {
                        factory.executionMode(ZLinkUserSpotExecutionMode.PER_ACTOR);
                        factory.recreateOnRelocation();
                    });
            objects.addActorFactory(
                    "player", Player.class, Factory.class, factory -> factory.disableRelocation());
            try (ZLinkFrameworkRuntime runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
                ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                        .toCompletableFuture()
                        .get(3, TimeUnit.SECONDS);
                assertTrue(
                        ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS));
                runtime.spotManager()
                        .getOrCreate(ROOM, "room")
                        .submit()
                        .toCompletableFuture()
                        .get(3, TimeUnit.SECONDS);
                for (String actorId : PLAYERS) {
                    assertInstanceOf(
                            ZLinkActorCreateResult.Created.class,
                            runtime.actorManager()
                                    .create(actorId, "player")
                                    .submit()
                                    .toCompletableFuture()
                                    .get(3, TimeUnit.SECONDS));
                    joined = new CompletableFuture<>();
                    assertEquals(
                            "scheduled",
                            runtime.actorClient()
                                    .requestToActor(actorId, new JoinRoom())
                                    .timeout(Duration.ofSeconds(3))
                                    .submit(String.class)
                                    .toCompletableFuture()
                                    .get(3, TimeUnit.SECONDS));
                    joined.get(3, TimeUnit.SECONDS);
                }
                assertTrue(roomLeft.await(3, TimeUnit.SECONDS));
                rejoinedFromEntry.get(3, TimeUnit.SECONDS);
                assertTrue(EVENTS.contains("entry-rejoin-rejected:" + PLAYERS.getLast()));
                joined = new CompletableFuture<>();
                assertEquals(
                        "scheduled",
                        runtime.actorClient()
                                .requestToActor(PLAYERS.getLast(), new JoinRoom())
                                .timeout(Duration.ofSeconds(3))
                                .submit(String.class)
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS));
                joined.get(3, TimeUnit.SECONDS);
            }
        } finally {
            rejoinOnEntryJoin = false;
            rejoinedFromEntry = null;
        }
    }

    @Test
    void hostShutdownCompletesWhenEntryOnJoinedActorIsHeld() throws Exception {
        leaveOnJoined = true;
        firstLeaveYields = false;
        destroyOnEntryJoin = false;
        heldEntryJoinActor = PLAYERS.getLast();
        entryJoinEntered = new CompletableFuture<>();
        holdEntryJoin = new CompletableFuture<>();
        EVENTS.clear();
        MEMBERS.clear();
        ROOMS.clear();
        entryLeft = new CountDownLatch(2);
        roomLeft = new CountDownLatch(PLAYERS.size());
        try {
            DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
            options.addLocationStore(new Store());
            options.configureDispatch()
                    .messageFlow(
                            systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.ERRORS);
            var node = options.addRouteMesh("game");
            node.listen("inproc://spot-leave-entry-shutdown-" + System.nanoTime())
                    .setRoutingId(RoutingId.from("spot-leave-entry-shutdown"));
            var objects = node.objects().server();
            objects.addEntrySpot(Entry.class);
            objects.addSpotFactory(
                    "room",
                    Room.class,
                    factory -> {
                        factory.executionMode(ZLinkUserSpotExecutionMode.PER_ACTOR);
                        factory.recreateOnRelocation();
                    });
            objects.addActorFactory(
                    "player", Player.class, Factory.class, factory -> factory.disableRelocation());
            try (ZLinkFrameworkRuntime runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
                try {
                    ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
                    assertTrue(
                            ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                                    .toCompletableFuture()
                                    .get(3, TimeUnit.SECONDS));
                    runtime.spotManager()
                            .getOrCreate(ROOM, "room")
                            .submit()
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
                    for (String actorId : PLAYERS) {
                        assertInstanceOf(
                                ZLinkActorCreateResult.Created.class,
                                runtime.actorManager()
                                        .create(actorId, "player")
                                        .submit()
                                        .toCompletableFuture()
                                        .get(3, TimeUnit.SECONDS));
                        joined = new CompletableFuture<>();
                        assertEquals(
                                "scheduled",
                                runtime.actorClient()
                                        .requestToActor(actorId, new JoinRoom())
                                        .timeout(Duration.ofSeconds(3))
                                        .submit(String.class)
                                        .toCompletableFuture()
                                        .get(3, TimeUnit.SECONDS));
                        joined.get(3, TimeUnit.SECONDS);
                    }
                    entryJoinEntered.get(3, TimeUnit.SECONDS);
                    var shuttingDown =
                            runtime.shutdown(Duration.ofSeconds(3)).toCompletableFuture();
                    holdEntryJoin.complete(null);
                    var termination = shuttingDown.get(5, TimeUnit.SECONDS);
                    assertNotNull(termination);
                } finally {
                    holdEntryJoin.complete(null);
                }
            }
        } finally {
            heldEntryJoinActor = null;
            entryJoinEntered = null;
            holdEntryJoin = null;
        }
    }

    /** The Bingo cleanup: the first OnLeaveActor yields and the Entry Spot destroys the Actor. */
    @Test
    void spotLeavesTwoActorsWhileFirstOnLeaveActorYields() throws Exception {
        leaveTwoActors(true, true, false);
    }

    @Test
    void spotLeavesTwoActorsToEntrySpot() throws Exception {
        leaveTwoActors(false, false, false);
    }

    /**
     * The TicTacToe leave: each Actor leaves from its own Spot handler and the Entry destroys it.
     */
    @Test
    void actorHandlersLeaveTheirSpot() throws Exception {
        leaveTwoActors(false, true, true);
    }

    private static void leaveTwoActors(
            boolean yieldFirstLeave, boolean destroyOnEntry, boolean fromActorHandler)
            throws Exception {
        leaveTwoActors(
                yieldFirstLeave,
                destroyOnEntry,
                fromActorHandler,
                ZLinkUserSpotExecutionMode.SPOT_WIDE,
                false);
    }

    private static void leaveTwoActors(
            boolean yieldFirstLeave,
            boolean destroyOnEntry,
            boolean fromActorHandler,
            ZLinkUserSpotExecutionMode mode,
            boolean lifecycle)
            throws Exception {
        leaveOnJoined = lifecycle;
        firstLeaveYields = yieldFirstLeave;
        destroyOnEntryJoin = destroyOnEntry;
        EVENTS.clear();
        MEMBERS.clear();
        ROOMS.clear();
        entryLeft = lifecycle ? new CountDownLatch(2) : null;
        roomLeft = new CountDownLatch(PLAYERS.size());
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        Store store = new Store();
        options.addLocationStore(store);
        options.configureDispatch()
                .messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.ERRORS);
        var node = options.addRouteMesh("game");
        node.listen("inproc://spot-leave-entry-" + System.nanoTime())
                .setRoutingId(RoutingId.from("spot-leave-entry"));
        var objects = node.objects().server();
        objects.addEntrySpot(Entry.class);
        objects.addSpotFactory(
                "room",
                Room.class,
                factory -> {
                    factory.executionMode(mode);
                    factory.recreateOnRelocation();
                });
        objects.addActorFactory(
                "player", Player.class, Factory.class, factory -> factory.disableRelocation());
        try (ZLinkFrameworkRuntime runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);
            assertTrue(
                    ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS));
            var room =
                    runtime.spotManager()
                            .getOrCreate(ROOM, "room")
                            .submit()
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
            for (String actorId : PLAYERS) {
                assertInstanceOf(
                        ZLinkActorCreateResult.Created.class,
                        runtime.actorManager()
                                .create(actorId, "player")
                                .submit()
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS));
                joined = new CompletableFuture<>();
                assertEquals(
                        "scheduled",
                        runtime.actorClient()
                                .requestToActor(actorId, new JoinRoom())
                                .timeout(Duration.ofSeconds(3))
                                .submit(String.class)
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS));
                joined.get(3, TimeUnit.SECONDS);
            }
            if (!lifecycle) EVENTS.clear();
            if (!lifecycle && !destroyOnEntry) {
                runtime.spotManager()
                        .getOrCreate("other", "room")
                        .submit()
                        .toCompletableFuture()
                        .get(3, TimeUnit.SECONDS);
                Player member = MEMBERS.get(PLAYERS.getFirst());
                var wrong =
                        assertThrows(
                                java.util.concurrent.ExecutionException.class,
                                () ->
                                        ROOMS.get("other")
                                                .leaveActor(member)
                                                .toCompletableFuture()
                                                .get(3, TimeUnit.SECONDS));
                assertEquals(
                        ZLinkFrameworkErrorKind.NOT_FOUND,
                        assertInstanceOf(ZLinkFrameworkException.class, wrong.getCause()).kind());
                store.refused =
                        ZLinkAuthorityKeyCodec.storeKey(
                                ZLinkAuthorityKeyCodec.actor(PLAYERS.getFirst()));
                var failed =
                        assertThrows(
                                java.util.concurrent.ExecutionException.class,
                                () ->
                                        ROOMS.get(ROOM)
                                                .leaveActor(member)
                                                .toCompletableFuture()
                                                .get(3, TimeUnit.SECONDS));
                assertNull(store.refused);
                assertInstanceOf(ZLinkFrameworkException.class, failed.getCause());
                assertEquals(ROOM, member.context().spotId().orElseThrow());
                assertTrue(EVENTS.isEmpty(), EVENTS.toString());
            }

            String left =
                    lifecycle
                            ? "left"
                            : fromActorHandler
                                    ? leaveFromActorHandlers(runtime)
                                    : leaveFromSpot(runtime);

            assertEquals("left", left, EVENTS.toString());
            try {
                if (lifecycle) {
                    joined = new CompletableFuture<>();
                    String id = PLAYERS.getLast();
                    if (entryGate != null) entryGate.started.get(3, TimeUnit.SECONDS);
                    if (entryJoinEntered != null) {
                        entryJoinEntered.get(3, TimeUnit.SECONDS);
                    }
                    CompletableFuture<String> nextJoin =
                            runtime.actorClient()
                                    .requestToActor(id, new JoinRoom())
                                    .timeout(Duration.ofSeconds(3))
                                    .submit(String.class)
                                    .toCompletableFuture();
                    if (entryGate != null) {
                        assertThrows(
                                TimeoutException.class,
                                () -> nextJoin.get(100, TimeUnit.MILLISECONDS));
                        entryGate.release.complete(null);
                    }
                    if (holdEntryJoin != null) {
                        assertThrows(
                                java.util.concurrent.TimeoutException.class,
                                () -> nextJoin.get(100, TimeUnit.MILLISECONDS),
                                "next message must wait for Entry.onJoinedActor");
                        holdEntryJoin.complete(null);
                    }
                    assertEquals("scheduled", nextJoin.get(3, TimeUnit.SECONDS), EVENTS.toString());
                    joined.get(3, TimeUnit.SECONDS);
                    assertTrue(entryLeft.await(3, TimeUnit.SECONDS), EVENTS.toString());
                    int returned = EVENTS.lastIndexOf("entry-joined:" + id);
                    assertTrue(
                            returned >= 0 && returned < EVENTS.lastIndexOf("entry-left:" + id),
                            EVENTS.toString());
                    if (entryJoinEntered != null) {
                        int done = EVENTS.indexOf("entry-joined-done:" + id);
                        int handle = EVENTS.lastIndexOf("entry-handle:" + id);
                        assertTrue(done >= 0 && handle > done, EVENTS.toString());
                    }
                }
            } finally {
                if (entryGate != null) entryGate.release.complete(null);
                if (holdEntryJoin != null) {
                    holdEntryJoin.complete(null);
                }
            }
            if (destroyOnEntry && !fromActorHandler) {
                assertTrue(
                        runtime.spotManager()
                                .close(room.spot())
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS));
                for (var id : PLAYERS) {
                    int departure = EVENTS.indexOf("room-left:" + id);
                    assertTrue(
                            departure >= 0 && departure < EVENTS.indexOf("room-closing"),
                            EVENTS.toString());
                }
            }
            assertTrue(roomLeft.await(3, TimeUnit.SECONDS), EVENTS.toString());
            if (!destroyOnEntry) {
                var snapshot = List.copyOf(EVENTS);
                ROOMS.get(ROOM)
                        .leaveActor(MEMBERS.get(PLAYERS.getFirst()))
                        .toCompletableFuture()
                        .get(3, TimeUnit.SECONDS);
                assertEquals(snapshot, EVENTS);
            }
            String entryEvent = destroyOnEntry ? "entry-destroyed:" : "entry-joined:";
            for (String actorId : PLAYERS) {
                int entry = EVENTS.indexOf(entryEvent + actorId);
                assertTrue(entry >= 0, EVENTS.toString());
                assertTrue(EVENTS.contains("leave-completed:" + actorId), EVENTS.toString());
                assertTrue(entry < EVENTS.indexOf("room-left:" + actorId), EVENTS.toString());
                assertTrue(EVENTS.contains("room-left:" + actorId), EVENTS.toString());
            }
            assertTrue(
                    EVENTS.indexOf("leave-completed:player-1")
                            < EVENTS.indexOf("leave-completed:player-2"),
                    EVENTS.toString());
        }
    }

    private static String leaveFromSpot(ZLinkFrameworkRuntime runtime) throws Exception {
        return runtime.route()
                .requestToSpot(ROOM, new LeaveAll())
                .timeout(Duration.ofSeconds(5))
                .submit(String.class)
                .toCompletableFuture()
                .handle((value, error) -> error == null ? value : error.toString())
                .get(10, TimeUnit.SECONDS);
    }

    private static String leaveFromActorHandlers(ZLinkFrameworkRuntime runtime) throws Exception {
        for (String actorId : PLAYERS) {
            String left =
                    runtime.actorClient()
                            .requestToActor(actorId, new LeaveSelf())
                            .timeout(Duration.ofSeconds(5))
                            .submit(String.class)
                            .toCompletableFuture()
                            .handle((value, error) -> error == null ? value : error.toString())
                            .get(10, TimeUnit.SECONDS);
            if (!left.equals("left")) {
                return left;
            }
        }
        return "left";
    }

    public record JoinRoom() {}

    public record LeaveAll() {}

    public record LeaveSelf() {}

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
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion result) {
            if (result instanceof ZLinkActorJoinCompletion.Accepted && joined != null) {
                joined.complete(null);
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Factory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public static final class Entry implements ZLinkEntrySpot<Player> {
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
            context.handlers().addHandler(EntryJoinRoom.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            String actorId = actor.context().actorId();
            EVENTS.add("entry-joined:" + actorId);
            if (entryGate != null && actorId.equals(PLAYERS.getLast())) {
                entryGate.started.complete(null);
                return entryGate.release;
            }
            CompletionStage<Void> gate = CompletableFuture.completedFuture(null);
            if (actorId.equals(heldEntryJoinActor) && holdEntryJoin != null) {
                heldEntryJoinActor = null;
                if (entryJoinEntered != null) entryJoinEntered.complete(null);
                gate = holdEntryJoin;
            }
            if (!destroyOnEntryJoin) {
                return gate.thenRun(
                        () -> {
                            EVENTS.add("entry-joined-done:" + actorId);
                            if (rejoinOnEntryJoin
                                    && actorId.equals(PLAYERS.getLast())
                                    && MEMBERS.containsKey(actorId)) {
                                rejoinOnEntryJoin = false;
                                try {
                                    ZLinkFrameworkException rejected =
                                            assertThrows(
                                                    ZLinkFrameworkException.class,
                                                    () ->
                                                            actor.context()
                                                                    .joinSpot(ROOM, new JoinRoom())
                                                                    .defer());
                                    assertEquals(
                                            ZLinkFrameworkErrorKind.UNAVAILABLE, rejected.kind());
                                    EVENTS.add("entry-rejoin-rejected:" + actorId);
                                    if (rejoinedFromEntry != null) {
                                        rejoinedFromEntry.complete(null);
                                    }
                                } catch (Throwable failure) {
                                    if (rejoinedFromEntry != null) {
                                        rejoinedFromEntry.completeExceptionally(failure);
                                    }
                                    throw failure;
                                }
                            }
                        });
            }
            return gate.thenCompose(
                    ignored ->
                            context.destroyActor(actor)
                                    .thenRun(() -> EVENTS.add("entry-destroyed:" + actorId)));
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            if (entryLeft != null && actor.context().actorId().equals(PLAYERS.getLast())) {
                EVENTS.add("entry-left:" + actor.context().actorId());
                entryLeft.countDown();
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Room implements ZLinkSpot<Player> {
        private final ZLinkSpotContext context;

        public Room(ZLinkSpotContext context) {
            this.context = context;
            ROOMS.put(context.spotId(), context);
        }

        @Override
        public CompletionStage<Void> onClosing() {
            EVENTS.add("room-closing");
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(LeaveAllHandler.class);
            context.handlers().addHandler(LeaveSelfHandler.class);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            MEMBERS.put(actor.context().actorId(), actor);
            if (rejoinedFromEntry != null
                    && !rejoinOnEntryJoin
                    && actor.context().actorId().equals(PLAYERS.getLast())) {
                rejoinedFromEntry.complete(null);
            }
            if (leaveOnJoined && MEMBERS.size() == PLAYERS.size()) {
                leaveOnJoined = false;
                return leaveAll().thenApply(ignored -> null);
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            String actorId = actor.context().actorId();
            if (!firstLeaveYields || !actorId.equals(PLAYERS.getFirst())) {
                return CompletableFuture.completedFuture(null).thenRun(() -> markRoomLeft(actorId));
            }
            // The first OnLeaveActor yields the Spot turn while it waits, like a sample that
            // reports the result to another service before it removes the member.
            return context.runCpuWorker(
                            cancellation -> {
                                Thread.sleep(100);
                                return null;
                            })
                    .yield()
                    .thenRun(() -> markRoomLeft(actorId));
        }

        private static void markRoomLeft(String actorId) {
            EVENTS.add("room-left:" + actorId);
            roomLeft.countDown();
        }

        CompletionStage<String> leaveAll() {
            CompletionStage<Void> leaving = CompletableFuture.completedFuture(null);
            for (String actorId : PLAYERS) {
                Player actor = MEMBERS.get(actorId);
                leaving =
                        leaving.thenCompose(ignored -> context.leaveActor(actor))
                                .thenRun(() -> EVENTS.add("leave-completed:" + actorId));
            }
            return leaving.thenApply(ignored -> "left");
        }
    }

    public static final class EntryJoinRoom
            implements ZLinkEntrySpotActorRequestHandler<Entry, Player, JoinRoom, String> {
        @Override
        public CompletionStage<String> handle(
                Entry spot, Player actor, ZLinkMessageContext context, JoinRoom request) {
            EVENTS.add("entry-handle:" + actor.context().actorId());
            actor.context().joinSpot(ROOM, new JoinRoom()).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public static final class LeaveAllHandler
            implements ZLinkSpotRequestHandler<Room, LeaveAll, String> {
        @Override
        public CompletionStage<String> handle(Room spot, LeaveAll request) {
            return spot.leaveAll();
        }
    }

    public static final class LeaveSelfHandler
            implements ZLinkSpotActorRequestHandler<Room, Player, LeaveSelf, String> {
        @Override
        public CompletionStage<String> handle(
                Room spot, Player actor, ZLinkMessageContext context, LeaveSelf request) {
            String actorId = actor.context().actorId();
            return spot.context()
                    .leaveActor(actor)
                    .thenApply(
                            ignored -> {
                                EVENTS.add("leave-completed:" + actorId);
                                return "left";
                            });
        }
    }
}
