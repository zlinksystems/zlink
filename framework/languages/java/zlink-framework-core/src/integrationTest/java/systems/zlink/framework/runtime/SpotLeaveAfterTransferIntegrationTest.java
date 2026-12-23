package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.actors.ZLinkActorRelocationAdapter;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.spots.SpotRef;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A SpotWide User Spot sends back an Actor that joined it from another node. The order is the one
 * of every same-node return to the Entry Spot (membership §4.1): membership commit, Entry Spot
 * {@code OnJoinedActor}, then the one-way {@code OnLeaveActor} of the User Spot in a turn of its
 * own.
 */
@Timeout(30)
final class SpotLeaveAfterTransferIntegrationTest {
    private static final String ROOM = "leave-room";
    private static final String ROUTED = "routed-player";
    private static final String LOCAL = "local-player";
    private static final long WAIT_SECONDS = 5;

    private static LeaveStore store;
    private static ZLinkActorRuntime roomActors;
    private static Map<String, Player> members;
    private static Map<String, CompletableFuture<Void>> joins;
    private static volatile boolean leaveInsideJoined;
    private static CompletableFuture<String> leaveInsideJoinedResult;
    private static volatile boolean entryFails;
    private static volatile String entrySpotId;
    private static CompletableFuture<Void> routedAtEntry;

    /** True while the application code of the Room handler that called leaveActor runs. */
    private static volatile boolean roomHandlerRuns;

    private static CompletableFuture<Void> routedLeaveEntered;
    private static CompletableFuture<Void> leavesSubmitted;
    private static List<String> leaveCallbacks;
    private static Set<String> overlaps;
    private static Map<String, String> committedSpotAtLeave;
    private static List<String> reports;
    private static List<String> reportFailures;
    private static CountDownLatch leaveCallbacksDone;

    @BeforeEach
    void reset() {
        store = new LeaveStore();
        roomActors = null;
        members = new ConcurrentHashMap<>();
        joins = new ConcurrentHashMap<>();
        leaveInsideJoined = false;
        leaveInsideJoinedResult = new CompletableFuture<>();
        entryFails = false;
        entrySpotId = null;
        routedAtEntry = new CompletableFuture<>();
        roomHandlerRuns = false;
        routedLeaveEntered = new CompletableFuture<>();
        leavesSubmitted = new CompletableFuture<>();
        leaveCallbacks = new CopyOnWriteArrayList<>();
        overlaps = ConcurrentHashMap.newKeySet();
        committedSpotAtLeave = new ConcurrentHashMap<>();
        reports = new CopyOnWriteArrayList<>();
        reportFailures = new CopyOnWriteArrayList<>();
    }

    /**
     * The Room handler goes on after it called {@code leaveActor} for the Actor from the other
     * node; with {@code withLocalActor} it then also sends back an Actor of its own node, like the
     * end of a Bingo game.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void sourceLeaveFollowsTheCommitInItsOwnTurn(boolean withLocalActor) throws Exception {
        List<String> players = withLocalActor ? List.of(ROUTED, LOCAL) : List.of(ROUTED);
        leaveCallbacksDone = new CountDownLatch(players.size());
        runInRoom(
                players,
                (runtime, room) -> {
                    String left = request(runtime, new Leave(players, true));

                    assertTrue(
                            leaveCallbacksDone.await(WAIT_SECONDS, TimeUnit.SECONDS),
                            "every Actor has its OnLeaveActor: " + leaveCallbacks);
                    // The probe is behind every notice that the leaves could have submitted.
                    assertEquals(entrySpotId, request(runtime, new Probe()));
                    assertAll(
                            () -> assertEquals("left", left),
                            () ->
                                    assertEquals(
                                            Set.of(),
                                            overlaps,
                                            "OnLeaveActor ran beside the Room handler"),
                            () ->
                                    assertEquals(
                                            entrySpotId,
                                            committedSpotAtLeave.get(ROUTED),
                                            "OnLeaveActor ran before the membership commit"),
                            () ->
                                    assertEquals(
                                            List.of(),
                                            reportFailures,
                                            "yield inside OnLeaveActor was refused"),
                            () ->
                                    assertEquals(
                                            players.stream().sorted().toList(),
                                            reports.stream().sorted().toList()),
                            () ->
                                    assertEquals(
                                            players.stream().sorted().toList(),
                                            leaveCallbacks.stream().sorted().toList(),
                                            "OnLeaveActor runs once for each Actor"));
                    assertTrue(
                            runtime.spotManager()
                                    .close(room)
                                    .toCompletableFuture()
                                    .get(WAIT_SECONDS, TimeUnit.SECONDS),
                            "the Room has no member left");
                });
    }

    @Test
    void failedCommitKeepsTheActorInItsSourceSpot() throws Exception {
        leaveCallbacksDone = new CountDownLatch(1);
        runInRoom(
                List.of(ROUTED),
                (runtime, room) -> {
                    store.failNextRoutedWrite.set(true);
                    assertEquals("failed", request(runtime, new Leave(List.of(ROUTED), false)));
                    assertEquals(ROOM, request(runtime, new Probe()));
                    assertEquals(List.of(), leaveCallbacks, "OnLeaveActor needs the commit");
                    assertEquals(ROOM, committedSpot(ROUTED));

                    assertEquals("left", request(runtime, new Leave(List.of(ROUTED), false)));
                    assertTrue(leaveCallbacksDone.await(WAIT_SECONDS, TimeUnit.SECONDS));
                    assertEquals(entrySpotId, request(runtime, new Probe()));
                    assertEquals(List.of(ROUTED), leaveCallbacks);
                });
    }

    /** The commit stands when the Entry Spot callback fails, so the source still hears of it. */
    @Test
    void failedEntryCallbackKeepsTheCommittedLeave() throws Exception {
        leaveCallbacksDone = new CountDownLatch(1);
        runInRoom(
                List.of(ROUTED),
                (runtime, room) -> {
                    entryFails = true;
                    assertEquals("failed", request(runtime, new Leave(List.of(ROUTED), false)));
                    assertTrue(
                            leaveCallbacksDone.await(WAIT_SECONDS, TimeUnit.SECONDS),
                            "a committed leave has its OnLeaveActor");
                    assertEquals(entrySpotId, request(runtime, new Probe()));
                    assertEquals(List.of(ROUTED), leaveCallbacks);
                    assertEquals(entrySpotId, committedSpotAtLeave.get(ROUTED));
                });
    }

    /** {@code leaveActor} inside {@code OnJoinedActor} fails and leaves the open Join as it is. */
    @Test
    void refusedLeaveDoesNotEndTheOpenJoin() throws Exception {
        leaveInsideJoined = true;
        leaveCallbacksDone = new CountDownLatch(1);
        runInRoom(
                List.of(ROUTED),
                (runtime, room) -> {
                    assertEquals(
                            "failed moving=true",
                            leaveInsideJoinedResult.get(WAIT_SECONDS, TimeUnit.SECONDS));
                    assertEquals(ROOM, request(runtime, new Probe()));
                    assertEquals(List.of(), leaveCallbacks);

                    assertEquals("left", request(runtime, new Leave(List.of(ROUTED), false)));
                    assertTrue(leaveCallbacksDone.await(WAIT_SECONDS, TimeUnit.SECONDS));
                    assertEquals(List.of(ROUTED), leaveCallbacks);
                });
    }

    @FunctionalInterface
    private interface RoomScenario {
        void run(ZLinkFrameworkRuntime runtime, SpotRef room) throws Exception;
    }

    /**
     * Starts two hosts, moves the players into the Room on the second host and runs the scenario.
     */
    private static void runInRoom(List<String> players, RoomScenario scenario) throws Exception {
        var relocations = new InMemoryRelocationStore();
        try (var origin =
                RuntimeTestSupport.startFixedRidFramework(
                        options("leave-origin", relocations, null),
                        new ZLinkJavaBackendAdapterFactory())) {
            var routed = create(origin, ROUTED, "player");
            assertEquals(RoutingId.from("leave-origin"), routed.actor().nodeRid());
            var endpoint = origin.listenerStatus(ZLinkListenerKind.ROUTE_MESH, "game").endpoint();
            try (var runtime =
                    RuntimeTestSupport.startFixedRidFramework(
                            options("leave-target", relocations, endpoint),
                            new ZLinkJavaBackendAdapterFactory())) {
                roomActors = ZLinkFrameworkRuntimeTestAccess.actors(runtime);
                var room =
                        runtime.spotManager()
                                .getOrCreate(ROOM, "room")
                                .submit()
                                .toCompletableFuture()
                                .get(WAIT_SECONDS, TimeUnit.SECONDS)
                                .spot();
                assertEquals(RoutingId.from("leave-target"), room.nodeRid());
                if (players.contains(LOCAL)) {
                    var local = create(runtime, LOCAL, "resident");
                    assertEquals(room.nodeRid(), local.actor().nodeRid());
                }
                for (String actorId : players) {
                    var joined = new CompletableFuture<Void>();
                    joins.put(actorId, joined);
                    var host = actorId.equals(ROUTED) ? origin : runtime;
                    assertEquals(
                            "scheduled",
                            host.actorClient()
                                    .requestToActor(actorId, new Join())
                                    .timeout(Duration.ofSeconds(WAIT_SECONDS))
                                    .submit(String.class)
                                    .toCompletableFuture()
                                    .get(WAIT_SECONDS, TimeUnit.SECONDS));
                    joined.get(WAIT_SECONDS, TimeUnit.SECONDS);
                    assertEquals(ROOM, committedSpot(actorId));
                }
                scenario.run(runtime, room);
            }
        }
    }

    private static ZLinkActorCreateResult.Created create(
            ZLinkFrameworkRuntime runtime, String actorId, String actorType) throws Exception {
        return assertInstanceOf(
                ZLinkActorCreateResult.Created.class,
                runtime.actorManager()
                        .create(actorId, actorType)
                        .submit()
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS));
    }

    private static String request(ZLinkFrameworkRuntime runtime, Object message) throws Exception {
        return runtime.route()
                .requestToSpot(ROOM, message)
                .timeout(Duration.ofSeconds(2 * WAIT_SECONDS))
                .submit(String.class)
                .toCompletableFuture()
                .get(2 * WAIT_SECONDS, TimeUnit.SECONDS);
    }

    private static DefaultZLinkFrameworkOptions options(
            String rid, InMemoryRelocationStore relocations, String originEndpoint) {
        var options = new DefaultZLinkFrameworkOptions();
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.ERRORS);
        options.addLocationStore(store);
        options.addRelocationStore(relocations);
        var node = options.addRouteMesh("game");
        node.listen("tcp://127.0.0.1:0").setRoutingId(RoutingId.from(rid));
        var objects = node.objects().server();
        objects.addEntrySpot(Entry.class);
        objects.addActorFactory(
                "player",
                Player.class,
                PlayerFactory.class,
                factory -> factory.preserveStateWith(EmptyState.class));
        if (originEndpoint != null) {
            node.peerConnections().connect(originEndpoint);
            objects.addSpotFactory("room", Room.class, factory -> factory.disableRelocation());
            // Only this node can create a resident, so the resident starts on the node of the Room.
            objects.addActorFactory(
                    "resident",
                    Player.class,
                    PlayerFactory.class,
                    factory -> factory.disableRelocation());
            options.addClientServerChannel("records")
                    .server()
                    .listen()
                    .addRequestHandler(ReportHandler.class, Report.class, String.class);
            options.addClientServerChannel("records").client();
        }
        return options;
    }

    private static String committedSpot(String actorId) {
        var snapshot =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        new ZLinkProviderLocationRepository(store)
                                .read(ZLinkAuthorityKeyCodec.actor(actorId), () -> false)
                                .toCompletableFuture()
                                .join());
        return new ZLinkActorAuthorityPayloadCodec()
                .decode(snapshot.payload())
                .orElseThrow()
                .currentSpotId();
    }

    /** Fails the next write that touches the Actor that came from the other node. */
    private static final class LeaveStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner = new ZLinkInMemoryLocationStore();
        private final AtomicBoolean failNextRoutedWrite = new AtomicBoolean();

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            boolean routed =
                    request.mutations().stream()
                            .anyMatch(
                                    mutation ->
                                            mutation instanceof ZLinkStorePut put
                                                    && put.key().value().contains(ROUTED));
            return routed && failNextRoutedWrite.compareAndSet(true, false)
                    ? CompletableFuture.failedFuture(
                            new IllegalStateException("leave commit failed"))
                    : inner.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }
    }

    public record Join() {}

    /** With {@code hold} the handler runs until the routed Actor finished its return. */
    public record Leave(List<String> actorIds, boolean hold) {}

    public record Probe() {}

    public record Report(String actorId) {}

    public static final class ReportHandler implements ZLinkRequestHandler<Report, String> {
        @Override
        public CompletionStage<String> handle(Report request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(request.actorId());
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
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion result) {
            var joined = joins.get(context.actorId());
            if (result instanceof ZLinkActorJoinCompletion.Accepted) joined.complete(null);
            else joined.completeExceptionally(new AssertionError(result));
            return CompletableFuture.completedFuture(null);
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
            context.handlers().addHandler(JoinHandler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            entrySpotId = context.spotId();
            if (actor.context().actorId().equals(ROUTED)) routedAtEntry.complete(null);
            return entryFails
                    ? CompletableFuture.failedFuture(new IllegalStateException("entry failed"))
                    : CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class JoinHandler
            implements ZLinkEntrySpotActorRequestHandler<Entry, Player, Join, String> {
        @Override
        public CompletionStage<String> handle(
                Entry spot, Player actor, ZLinkMessageContext context, Join request) {
            actor.context().joinSpot(ROOM, new Join()).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public static final class Room implements ZLinkSpot<Player> {
        private final ZLinkSpotContext context;

        public Room(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(LeaveHandler.class);
            context.handlers().addHandler(ProbeHandler.class);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            members.put(actor.context().actorId(), actor);
            if (!leaveInsideJoined) return CompletableFuture.completedFuture(null);
            return context.leaveActor(actor)
                    .handle(
                            (ignored, failure) -> {
                                leaveInsideJoinedResult.complete(
                                        (failure == null ? "left" : "failed")
                                                + " moving="
                                                + roomActors.isMoving(actor));
                                return null;
                            });
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            String actorId = actor.context().actorId();
            if (roomHandlerRuns) overlaps.add(actorId);
            // The Store read runs outside this turn, so it cannot wait on the turn.
            committedSpotAtLeave.put(
                    actorId, CompletableFuture.supplyAsync(() -> committedSpot(actorId)).join());
            leaveCallbacks.add(actorId);
            if (actorId.equals(ROUTED)) routedLeaveEntered.complete(null);
            join(leavesSubmitted);
            return CompletableFuture.completedFuture((Void) null)
                    .thenCompose(
                            ignored ->
                                    context.outbound()
                                            .requestToChannel("records", new Report(actorId))
                                            .timeout(Duration.ofSeconds(WAIT_SECONDS))
                                            .yield(String.class))
                    .handle(
                            (reported, failure) -> {
                                if (failure == null) reports.add(reported);
                                else reportFailures.add(actorId + ": " + failure);
                                leaveCallbacksDone.countDown();
                                return null;
                            });
        }

        CompletionStage<String> leave(Leave request) {
            roomHandlerRuns = true;
            var leaves = new ArrayList<CompletableFuture<Void>>();
            for (String actorId : request.actorIds()) {
                Player actor = members.get(actorId);
                leaves.add(context.leaveActor(actor).toCompletableFuture());
                if (request.hold() && actorId.equals(ROUTED)) {
                    // The end of the move follows the source notice, so a notice that could run
                    // beside this handler has started when either signal comes.
                    join(
                            CompletableFuture.anyOf(
                                    routedLeaveEntered,
                                    routedAtEntry.thenCompose(
                                            ignored -> roomActors.awaitMoveCompletion(actor))));
                }
            }
            roomHandlerRuns = false;
            leavesSubmitted.complete(null);
            return CompletableFuture.allOf(leaves.toArray(CompletableFuture[]::new))
                    .handle((ignored, failure) -> failure == null ? "left" : "failed");
        }

        private static void join(CompletableFuture<?> signal) {
            signal.copy().orTimeout(WAIT_SECONDS, TimeUnit.SECONDS).join();
        }
    }

    public static final class LeaveHandler implements ZLinkSpotRequestHandler<Room, Leave, String> {
        @Override
        public CompletionStage<String> handle(Room spot, Leave request) {
            return spot.leave(request);
        }
    }

    public static final class ProbeHandler implements ZLinkSpotRequestHandler<Room, Probe, String> {
        @Override
        public CompletionStage<String> handle(Room spot, Probe request) {
            return CompletableFuture.completedFuture(
                    members.get(ROUTED).context().spotId().orElseThrow());
        }
    }
}
