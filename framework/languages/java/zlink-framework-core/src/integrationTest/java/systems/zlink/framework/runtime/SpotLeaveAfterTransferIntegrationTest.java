package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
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
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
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
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess;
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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * A SpotWide User Spot sends back an Actor that joined it from another node. The order is the one
 * of every same-node return to the Entry Spot (membership §4.1): membership commit, Entry Spot
 * {@code OnJoinedActor}, then the one-way {@code OnLeaveActor} of the User Spot in a turn of its
 * own.
 */
@Timeout(30)
final class SpotLeaveAfterTransferIntegrationTest {
    private static final String ROOM = "leave-room";
    private static final String NEXT_ROOM = "next-room";
    private static final String ROUTED = "routed-player";
    private static final String LOCAL = "local-player";
    private static final long WAIT_SECONDS = 5;

    private static LeaveStore store;
    private static ZLinkActorRuntime roomActors;
    private static Map<String, Player> members;
    private static Map<String, CompletableFuture<Void>> joins;
    private static volatile boolean leaveInsideJoined;
    private static volatile boolean leaveOutsideJoined;
    private static volatile boolean leaveDetachedInsideJoined;
    private static CompletableFuture<String> leaveInsideJoinedResult;
    private static CompletableFuture<String> leaveOutsideJoinedResult;
    private static CompletableFuture<Throwable> leaveDetachedInsideJoinedResult;
    private static List<String> joinedLeaveTimeline;
    private static CompletableFuture<String> completionSpot;
    private static volatile boolean entryFails;
    private static volatile boolean roomFails;

    /** The admission of a Room waits for this stage; null admits at once. */
    private static volatile Supplier<CompletionStage<Void>> admissionHold;

    /** The Spot of each OnJoinedActor. */
    private static List<String> joinedSpots;

    private static CompletableFuture<Void> actorLeftTargetEntry;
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
        leaveOutsideJoined = false;
        leaveDetachedInsideJoined = false;
        leaveInsideJoinedResult = new CompletableFuture<>();
        leaveOutsideJoinedResult = new CompletableFuture<>();
        leaveDetachedInsideJoinedResult = new CompletableFuture<>();
        joinedLeaveTimeline = new CopyOnWriteArrayList<>();
        completionSpot = new CompletableFuture<>();
        entryFails = false;
        roomFails = false;
        admissionHold = null;
        joinedSpots = new CopyOnWriteArrayList<>();
        actorLeftTargetEntry = new CompletableFuture<>();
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

    /**
     * The commit stands when the Entry Spot callback fails: the leave succeeds, the failure is
     * reported and the source hears of it.
     */
    @Test
    void failedEntryCallbackKeepsTheCommittedLeave() throws Exception {
        leaveCallbacksDone = new CountDownLatch(1);
        runInRoom(
                List.of(ROUTED),
                (runtime, room) -> {
                    var errors =
                            ZLinkSpotRuntimeTestAccess.dispatchErrors(
                                    ZLinkFrameworkRuntimeTestAccess.spots(runtime));
                    long reportsBefore = errors.reportedCount();
                    entryFails = true;
                    assertEquals("left", request(runtime, new Leave(List.of(ROUTED), false)));
                    assertTrue(
                            leaveCallbacksDone.await(WAIT_SECONDS, TimeUnit.SECONDS),
                            "a committed leave has its OnLeaveActor");
                    assertEquals(
                            reportsBefore + 1,
                            errors.reportedCount(),
                            "the failed callback is reported once");
                    assertEquals(entrySpotId, request(runtime, new Probe()));
                    assertEquals(List.of(ROUTED), leaveCallbacks);
                    assertEquals(entrySpotId, committedSpotAtLeave.get(ROUTED));
                });
    }

    /**
     * The Actor is destroyed after the commit, while the return waits for its next Entry Spot turn.
     * The node record is then gone: the leave still succeeds, the failure is reported and the
     * source hears of it. The Entry Spot has no Actor to receive.
     */
    @Test
    void destroyAfterTheCommitKeepsTheCommittedLeave() throws Exception {
        leaveCallbacksDone = new CountDownLatch(1);
        runInRoom(
                List.of(ROUTED),
                (runtime, room) -> {
                    var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
                    var errors = ZLinkSpotRuntimeTestAccess.dispatchErrors(spots);
                    long reportsBefore = errors.reportedCount();
                    var actor = members.get(ROUTED);
                    var commit = new CompletableFuture<Void>();
                    var entryHeld = new CompletableFuture<Void>();
                    var releaseEntry = new CompletableFuture<Void>();
                    store.routedWrites = commit;
                    try {
                        var leaving = submit(runtime, new Leave(List.of(ROUTED), false));
                        // The return has its Entry Spot turn and yields it for the commit.
                        awaitState(() -> roomActors.isMoving(actor), "the return begins");
                        ZLinkSpotRuntimeTestAccess.dispatchEntrySpot(
                                spots,
                                () -> {
                                    entryHeld.complete(null);
                                    return releaseEntry;
                                });
                        entryHeld.get(WAIT_SECONDS, TimeUnit.SECONDS);
                        commit.complete(null);
                        awaitState(() -> roomActors.currentSpot(actor) == null, "the commit ends");

                        var ref =
                                runtime.actorManager()
                                        .find(ROUTED)
                                        .toCompletableFuture()
                                        .get(WAIT_SECONDS, TimeUnit.SECONDS)
                                        .orElseThrow();
                        assertTrue(
                                runtime.actorManager()
                                        .destroy(ref)
                                        .toCompletableFuture()
                                        .get(WAIT_SECONDS, TimeUnit.SECONDS));
                        // The cleanup deletes the authority after the node record.
                        awaitState(() -> storedSpot(ROUTED).isEmpty(), "the destroy cleans up");
                        assertNull(spots.primaryNode().actorLookup(ROUTED));

                        releaseEntry.complete(null);
                        assertEquals("left", leaving.get(2 * WAIT_SECONDS, TimeUnit.SECONDS));
                    } finally {
                        commit.complete(null);
                        releaseEntry.complete(null);
                    }
                    assertTrue(
                            leaveCallbacksDone.await(WAIT_SECONDS, TimeUnit.SECONDS),
                            "a committed leave has its OnLeaveActor");
                    assertEquals(List.of(ROUTED), leaveCallbacks);
                    assertEquals(List.of(ROOM), joinedSpots, "OnJoinedActor has no Actor");
                    assertEquals(
                            reportsBefore + 1,
                            errors.reportedCount(),
                            "the missing node record is reported once");
                });
    }

    /** The same for a Join: a resident gets Accepted although the Room callback fails. */
    @Test
    void failedRoomCallbackKeepsTheCommittedJoin() throws Exception {
        roomFails = true;
        // Runs the scenario only after the Join completion was Accepted.
        runInRoom(
                List.of(LOCAL),
                (runtime, room) -> {
                    assertEquals(List.of(ROOM), joinedSpots);
                    assertEquals(ROOM, members.get(LOCAL).context().spotId().orElseThrow());
                    assertFalse(roomActors.isMoving(members.get(LOCAL)));
                    actorLeftTargetEntry.get(WAIT_SECONDS, TimeUnit.SECONDS);
                });
    }

    /**
     * Two moves of one Actor to one target are both called while the Actor is in the Room. The one
     * that starts second finds the Actor at the target and changes nothing.
     */
    @Test
    void secondMoveToTheSameTargetFindsTheActorThere() throws Exception {
        leaveCallbacksDone = new CountDownLatch(1);
        leavesSubmitted.complete(null);
        runInRoom(
                List.of(ROUTED),
                (runtime, room) -> {
                    createRoom(runtime, NEXT_ROOM);
                    var bothCalled = new CompletableFuture<Void>();
                    var firstMoved = new CompletableFuture<Void>();
                    var admissions = new AtomicInteger();
                    admissionHold =
                            () ->
                                    admissions.getAndIncrement() == 0
                                            ? bothCalled
                                            : bothCalled.thenCompose(ignored -> firstMoved);
                    var one = moveRouted(NEXT_ROOM);
                    var other = moveRouted(NEXT_ROOM);
                    CompletableFuture.anyOf(one, other)
                            .whenComplete((ignored, failure) -> firstMoved.complete(null));
                    bothCalled.complete(null);

                    assertTrue(one.get(WAIT_SECONDS, TimeUnit.SECONDS).accepted());
                    assertTrue(other.get(WAIT_SECONDS, TimeUnit.SECONDS).accepted());
                    assertEquals(2, admissions.get());
                    assertTrue(leaveCallbacksDone.await(WAIT_SECONDS, TimeUnit.SECONDS));
                    // The probe is behind every notice that the moves could have submitted.
                    assertEquals(NEXT_ROOM, request(runtime, new Probe()));
                    assertEquals(
                            1,
                            Collections.frequency(joinedSpots, NEXT_ROOM),
                            "OnJoinedActor runs once for the one move");
                    assertEquals(
                            List.of(ROUTED),
                            leaveCallbacks,
                            "OnLeaveActor runs once for the one move");
                    assertFalse(
                            roomActors.isMoving(members.get(ROUTED)),
                            "the move without a change has ended");
                });
    }

    /**
     * The Actor returns to the Entry Spot while a Join to another Room waits for its admission. The
     * source of that Join is then the Entry Spot, not the Room of the call.
     */
    @Test
    void moveLeavesTheSpotWhereTheActorIsWhenItStarts() throws Exception {
        leaveCallbacksDone = new CountDownLatch(1);
        runInRoom(
                List.of(ROUTED),
                (runtime, room) -> {
                    createRoom(runtime, NEXT_ROOM);
                    var admissionEntered = new CompletableFuture<Void>();
                    var admit = new CompletableFuture<Void>();
                    admissionHold =
                            () -> {
                                admissionEntered.complete(null);
                                return admit;
                            };
                    var joining = moveRouted(NEXT_ROOM);
                    admissionEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
                    assertEquals("left", request(runtime, new Leave(List.of(ROUTED), false)));
                    assertTrue(leaveCallbacksDone.await(WAIT_SECONDS, TimeUnit.SECONDS));
                    assertEquals(entrySpotId, committedSpot(ROUTED));

                    admit.complete(null);
                    assertTrue(joining.get(WAIT_SECONDS, TimeUnit.SECONDS).accepted());
                    assertEquals(NEXT_ROOM, request(runtime, new Probe()));
                    assertEquals(
                            List.of(ROUTED),
                            leaveCallbacks,
                            "the Room that the Actor already left hears of it once");
                    actorLeftTargetEntry.get(WAIT_SECONDS, TimeUnit.SECONDS);
                    assertEquals(NEXT_ROOM, committedSpot(ROUTED));
                });
    }

    /**
     * {@code leaveActor} inside {@code OnJoinedActor} commits inline and runs {@code OnLeaveActor}
     * after {@code OnJoinedActor}.
     */
    @Test
    void leaveInsideOnJoinedActorCommitsAndRunsOnLeaveActorAfterJoined() throws Exception {
        leaveInsideJoined = true;
        leavesSubmitted.complete(null);
        leaveCallbacksDone = new CountDownLatch(1);
        runInRoom(
                List.of(ROUTED),
                (runtime, room) -> {
                    assertEquals(
                            "left moving=true",
                            leaveInsideJoinedResult.get(WAIT_SECONDS, TimeUnit.SECONDS));
                    assertTrue(leaveCallbacksDone.await(WAIT_SECONDS, TimeUnit.SECONDS));
                    assertEquals(List.of(ROUTED), leaveCallbacks);
                    assertEquals(
                            List.of(
                                    "room:joined-start",
                                    "room:leave-ended",
                                    "room:joined-end",
                                    "room:left"),
                            joinedLeaveTimeline.stream()
                                    .filter(
                                            event ->
                                                    event.equals("room:joined-start")
                                                            || event.equals("room:leave-ended")
                                                            || event.equals("room:joined-end")
                                                            || event.equals("room:left"))
                                    .toList());
                    assertEquals(entrySpotId, completionSpot.get(WAIT_SECONDS, TimeUnit.SECONDS));
                    assertTrue(
                            joinedLeaveTimeline.indexOf("room:joined-end")
                                    < joinedLeaveTimeline.indexOf(
                                            "completed:accepted:" + entrySpotId),
                            "timeline=" + joinedLeaveTimeline);
                    assertEquals(entrySpotId, committedSpot(ROUTED));
                    awaitState(
                            () -> {
                                var read =
                                        new ZLinkProviderLocationRepository(store)
                                                .read(
                                                        ZLinkAuthorityKeyCodec.actor(ROUTED),
                                                        () -> false)
                                                .toCompletableFuture()
                                                .join();
                                return read instanceof ZLinkAuthoritySnapshot snapshot
                                        && snapshot.relocation() == null;
                            },
                            "relocation normalized");
                    assertEquals(entrySpotId, committedSpot(ROUTED));
                });
    }

    /** A {@code leaveActor} called outside {@code OnJoinedActor} while it runs is not exempted. */
    @Test
    void leaveOutsideOnJoinedActorIsNotExempted() throws Exception {
        leaveOutsideJoined = true;
        leavesSubmitted.complete(null);
        leaveCallbacksDone = new CountDownLatch(1);
        runInRoom(
                List.of(ROUTED),
                (runtime, room) -> {
                    assertEquals(
                            "failed moving=true",
                            leaveOutsideJoinedResult.get(WAIT_SECONDS, TimeUnit.SECONDS));
                    assertEquals(ROOM, request(runtime, new Probe()));
                    assertEquals(List.of(), leaveCallbacks);

                    assertEquals("left", request(runtime, new Leave(List.of(ROUTED), false)));
                    assertTrue(leaveCallbacksDone.await(WAIT_SECONDS, TimeUnit.SECONDS));
                    assertEquals(List.of(ROUTED), leaveCallbacks);
                });
    }

    /**
     * When OnJoinedActor starts leaveActor without awaiting it and returns while the Store read is
     * still in flight, the resumed commit must not be exempted.
     */
    @Test
    void detachedLeaveResumingAfterOnJoinedActorEndsIsRejected() throws Exception {
        leaveDetachedInsideJoined = true;
        leavesSubmitted.complete(null);
        leaveCallbacksDone = new CountDownLatch(1);
        var releaseRead = new CompletableFuture<Void>();
        var releaseNormalize = new CompletableFuture<Void>();
        var normalizeEntered = new CompletableFuture<Void>();
        store.releaseRoutedRead = releaseRead;
        store.routedWriteEntered = normalizeEntered;
        store.releaseRoutedWrite = releaseNormalize;
        var driver =
                CompletableFuture.runAsync(
                        () -> {
                            try {
                                normalizeEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
                                releaseRead.complete(null);
                                leaveDetachedInsideJoinedResult.get(WAIT_SECONDS, TimeUnit.SECONDS);
                            } catch (Exception e) {
                                throw new CompletionException(e);
                            } finally {
                                releaseRead.complete(null);
                                releaseNormalize.complete(null);
                            }
                        });
        try {
            runInRoom(
                    List.of(ROUTED),
                    (runtime, room) -> {
                        driver.get(WAIT_SECONDS, TimeUnit.SECONDS);
                        assertTrue(normalizeEntered.isDone());
                        var failure =
                                leaveDetachedInsideJoinedResult.get(WAIT_SECONDS, TimeUnit.SECONDS);
                        var frameworkError =
                                assertInstanceOf(ZLinkFrameworkException.class, failure);
                        assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, frameworkError.kind());
                        assertTrue(
                                frameworkError
                                        .getMessage()
                                        .contains("Actor relocation publication is incomplete"),
                                frameworkError.getMessage());
                        assertEquals(ROOM, request(runtime, new Probe()));
                        assertEquals(List.of(), leaveCallbacks);
                    });
        } finally {
            releaseRead.complete(null);
            releaseNormalize.complete(null);
            driver.handle((ignored, error) -> null).join();
        }
    }

    @FunctionalInterface
    private interface RoomScenario {
        void run(ZLinkFrameworkRuntime runtime, SpotRef room) throws Exception;
    }

    /**
     * Starts two hosts, moves the players into the Room on the second host and runs the scenario.
     */
    private static void runInRoom(List<String> players, RoomScenario scenario) throws Exception {
        try (var origin =
                RuntimeTestSupport.startFixedRidFramework(
                        options("leave-origin", null), new ZLinkJavaBackendAdapterFactory())) {
            var routed = create(origin, ROUTED, "player");
            assertEquals(RoutingId.from("leave-origin"), routed.actor().nodeRid());
            var endpoint = origin.listenerStatus(ZLinkListenerKind.ROUTE_MESH, "game").endpoint();
            try (var runtime =
                    RuntimeTestSupport.startFixedRidFramework(
                            options("leave-target", endpoint),
                            new ZLinkJavaBackendAdapterFactory())) {
                roomActors = ZLinkFrameworkRuntimeTestAccess.actors(runtime);
                var room = createRoom(runtime, ROOM);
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
                    if (!leaveInsideJoined) {
                        assertEquals(ROOM, committedSpot(actorId));
                    }
                    // A Join from the other node ends its move after the Join completion.
                    awaitState(() -> !roomActors.isMoving(members.get(actorId)), "the Join ends");
                }
                scenario.run(runtime, room);
            }
        }
    }

    /** Only the second host can create a Room. */
    private static SpotRef createRoom(ZLinkFrameworkRuntime runtime, String spotId)
            throws Exception {
        var room =
                runtime.spotManager()
                        .getOrCreate(spotId, "room")
                        .submit()
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS)
                        .spot();
        assertEquals(RoutingId.from("leave-target"), room.nodeRid());
        return room;
    }

    /** Calls the one entry of every same-node move; it reads the Actor before it returns. */
    private static CompletableFuture<ZLinkSpotActorJoinResult> moveRouted(String spotId) {
        try (Message request = Message.from(new byte[0])) {
            return roomActors
                    .joinLocalActor(members.get(ROUTED), spotId, request)
                    .toCompletableFuture();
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
        return submit(runtime, message).get(2 * WAIT_SECONDS, TimeUnit.SECONDS);
    }

    private static CompletableFuture<String> submit(ZLinkFrameworkRuntime runtime, Object message) {
        return runtime.route()
                .requestToSpot(ROOM, message)
                .timeout(Duration.ofSeconds(2 * WAIT_SECONDS))
                .submit(String.class)
                .toCompletableFuture();
    }

    /** Waits for a state of the runtime that has no signal of its own. */
    private static void awaitState(BooleanSupplier state, String description) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        while (!state.getAsBoolean()) {
            assertTrue(System.nanoTime() - deadline < 0, description);
            Thread.onSpinWait();
        }
    }

    private static DefaultZLinkFrameworkOptions options(String rid, String originEndpoint) {
        var options = new DefaultZLinkFrameworkOptions();
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.ERRORS);
        options.addLocationStore(store);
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
        return storedSpot(actorId).orElseThrow();
    }

    /** The committed Spot of the Actor; empty when the Actor has no authority. */
    private static Optional<String> storedSpot(String actorId) {
        var read =
                new ZLinkProviderLocationRepository(store)
                        .read(ZLinkAuthorityKeyCodec.actor(actorId), () -> false)
                        .toCompletableFuture()
                        .join();
        return read instanceof ZLinkAuthoritySnapshot snapshot
                ? new ZLinkActorAuthorityPayloadCodec()
                        .decode(snapshot.payload())
                        .map(authority -> authority.currentSpotId())
                : Optional.empty();
    }

    /** Fails the next write that touches the Actor from the other node, or holds these writes. */
    private static final class LeaveStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner = new ZLinkInMemoryLocationRepository();
        private final AtomicBoolean failNextRoutedWrite = new AtomicBoolean();
        private final AtomicBoolean holdNextRoutedRead = new AtomicBoolean();
        private final AtomicBoolean holdNextRoutedWrite = new AtomicBoolean();
        private volatile CompletableFuture<Void> routedReadEntered = new CompletableFuture<>();
        private volatile CompletableFuture<Void> releaseRoutedRead =
                CompletableFuture.completedFuture(null);
        private volatile CompletableFuture<Void> routedWriteEntered = new CompletableFuture<>();
        private volatile CompletableFuture<Void> releaseRoutedWrite =
                CompletableFuture.completedFuture(null);
        private volatile CompletableFuture<Void> routedWrites =
                CompletableFuture.completedFuture(null);

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            if (key.value().contains(ROUTED) && holdNextRoutedRead.compareAndSet(true, false)) {
                return inner.read(key, cancellation)
                        .thenCompose(
                                result -> {
                                    routedReadEntered.complete(null);
                                    return releaseRoutedRead.thenApply(ignored -> result);
                                });
            }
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
            if (!routed) return inner.write(request, cancellation);
            if (holdNextRoutedWrite.compareAndSet(true, false)) {
                routedWriteEntered.complete(null);
                return releaseRoutedWrite.thenCompose(
                        ignored -> inner.write(request, cancellation));
            }
            return failNextRoutedWrite.compareAndSet(true, false)
                    ? CompletableFuture.failedFuture(
                            new IllegalStateException("leave commit failed"))
                    : routedWrites.thenCompose(ignored -> inner.write(request, cancellation));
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
            if (result instanceof ZLinkActorJoinCompletion.Accepted) {
                String spot = context.spotId().orElse("entry");
                joinedLeaveTimeline.add("completed:accepted:" + spot);
                if (ROUTED.equals(context.actorId())) completionSpot.complete(spot);
                joined.complete(null);
            } else {
                joined.completeExceptionally(new AssertionError(result));
            }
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
            joinedSpots.add(context.spotId());
            if (actor.context().actorId().equals(ROUTED)) routedAtEntry.complete(null);
            return entryFails
                    ? CompletableFuture.failedFuture(new IllegalStateException("entry failed"))
                    : CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            if (context.nodeRid().equals(RoutingId.from("leave-target"))) {
                actorLeftTargetEntry.complete(null);
            }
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
            var hold = admissionHold;
            return (hold == null ? CompletableFuture.<Void>completedFuture(null) : hold.get())
                    .thenApply(ignored -> ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            members.put(actor.context().actorId(), actor);
            joinedSpots.add(context.spotId());
            if (roomFails) {
                return CompletableFuture.failedFuture(new IllegalStateException("room failed"));
            }
            if (leaveOutsideJoined) {
                return CompletableFuture.supplyAsync(() -> context.leaveActor(actor))
                        .thenCompose(stage -> stage)
                        .handle(
                                (ignored, failure) -> {
                                    leaveOutsideJoinedResult.complete(
                                            (failure == null ? "left" : "failed")
                                                    + " moving="
                                                    + roomActors.isMoving(actor));
                                    return null;
                                });
            }
            if (leaveDetachedInsideJoined) {
                store.holdNextRoutedRead.set(true);
                context.leaveActor(actor)
                        .handle(
                                (ignored, failure) -> {
                                    Throwable cause =
                                            failure instanceof CompletionException
                                                            && failure.getCause() != null
                                                    ? failure.getCause()
                                                    : failure;
                                    leaveDetachedInsideJoinedResult.complete(cause);
                                    return null;
                                });
                return store.routedReadEntered
                        .copy()
                        .orTimeout(WAIT_SECONDS, TimeUnit.SECONDS)
                        .thenRun(() -> store.holdNextRoutedWrite.set(true));
            }
            if (!leaveInsideJoined) return CompletableFuture.completedFuture(null);
            joinedLeaveTimeline.add("room:joined-start");
            return context.leaveActor(actor)
                    .handle(
                            (ignored, failure) -> {
                                joinedLeaveTimeline.add("room:leave-ended");
                                leaveInsideJoinedResult.complete(
                                        (failure == null ? "left" : "failed")
                                                + " moving="
                                                + roomActors.isMoving(actor));
                                return null;
                            })
                    .thenCompose(
                            ignored ->
                                    CompletableFuture.runAsync(
                                            () -> {
                                                try {
                                                    Thread.sleep(50);
                                                } catch (InterruptedException e) {
                                                    Thread.currentThread().interrupt();
                                                }
                                            }))
                    .thenRun(() -> joinedLeaveTimeline.add("room:joined-end"));
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            String actorId = actor.context().actorId();
            joinedLeaveTimeline.add("room:left");
            if (roomHandlerRuns) overlaps.add(actorId);
            // The Store read runs outside this turn, so it cannot wait on the turn.
            committedSpotAtLeave.put(
                    actorId,
                    CompletableFuture.supplyAsync(() -> storedSpot(actorId).orElse("none")).join());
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
