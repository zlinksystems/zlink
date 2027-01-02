package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;
import systems.zlink.framework.spots.ZLinkSpotTimerHandler;
import systems.zlink.framework.spots.ZLinkTimerTick;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Delayed;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

/**
 * Verifies Handler turn and execution gate §2: {@code onLeaveActor} runs in its own Spot turn on
 * the shared Spot gate, never nested inside the calling handler's turn, and both subsequent
 * handlers and timers wait until {@code onLeaveActor} finishes before running.
 */
final class ActorLeaveCallbackTurnTest {
    private static final String ROOM_ID = "leave-turn-room";
    private static final String ACTOR_ID = "player-1";
    private static final Duration LIMIT = Duration.ofSeconds(5);

    enum Mode {
        BeforeAnyWait,
        AfterTheHandlerWaited
    }

    @ParameterizedTest(name = "{0}")
    @EnumSource(Mode.class)
    void runsInItsOwnTurnOfTheSpot(Mode mode) throws Exception {
        boolean afterWait = mode == Mode.AfterTheHandlerWaited;
        var probe = new Probe();
        var scheduler = new ManualScheduler();
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        var node = options.addRouteMesh("game");
        String suffix = UUID.randomUUID().toString();
        node.listen("inproc://actor-leave-turn-" + suffix)
                .setRoutingId(RoutingId.from("actor-leave-turn-" + suffix));
        var objects = node.objects().server();
        objects.addEntrySpot(Entry.class);
        objects.addSpotFactory("room", Room.class, factory -> factory.disableRelocation());
        objects.addActorFactory(
                "player", Player.class, Factory.class, factory -> factory.disableRelocation());

        try (ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                        options,
                        new ZLinkJavaBackendAdapterFactory(),
                        ZLinkHandlerActivator.services().add(Probe.class, probe),
                        null,
                        new ZLinkFrameworkRuntimeTestAccess.Construction()
                                .spotTimerExecutor(scheduler))) {
            probe.spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            probe.requestSource =
                    () ->
                            runtime.route()
                                    .requestToSpot(ROOM_ID, new Ping())
                                    .timeout(LIMIT)
                                    .submit(String.class);
            assertTrue(
                    ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                            .toCompletableFuture()
                            .get(LIMIT.toSeconds(), TimeUnit.SECONDS));

            runtime.spotManager()
                    .getOrCreate(ROOM_ID, "room")
                    .submit()
                    .toCompletableFuture()
                    .get(LIMIT.toSeconds(), TimeUnit.SECONDS);
            assertInstanceOf(
                    ZLinkActorCreateResult.Created.class,
                    runtime.actorManager()
                            .create(ACTOR_ID, "player")
                            .submit()
                            .toCompletableFuture()
                            .get(LIMIT.toSeconds(), TimeUnit.SECONDS));
            assertEquals(
                    "scheduled",
                    runtime.actorClient()
                            .requestToActor(ACTOR_ID, new JoinRoom())
                            .timeout(LIMIT)
                            .submit(String.class)
                            .toCompletableFuture()
                            .get(LIMIT.toSeconds(), TimeUnit.SECONDS));
            probe.joined.get(LIMIT.toSeconds(), TimeUnit.SECONDS);

            assertEquals(
                    "registered",
                    runtime.route()
                            .requestToSpot(ROOM_ID, new RegisterTimer())
                            .timeout(LIMIT)
                            .submit(String.class)
                            .toCompletableFuture()
                            .get(LIMIT.toSeconds(), TimeUnit.SECONDS));
            Runnable timerTick = scheduler.due.poll(LIMIT.toSeconds(), TimeUnit.SECONDS);
            assertNotNull(timerTick, "Spot timer tick was not scheduled");

            try {
                CompletableFuture<String> leaveRequest =
                        runtime.route()
                                .requestToSpot(ROOM_ID, new LeaveMember(afterWait))
                                .timeout(Duration.ofSeconds(10))
                                .submit(String.class)
                                .toCompletableFuture();
                probe.turnEntered.get(LIMIT.toSeconds(), TimeUnit.SECONDS);

                if (afterWait) {
                    // Confirm the calling handler yielded the Spot gate before calling leaveActor.
                    assertEquals(
                            "pong",
                            runtime.route()
                                    .requestToSpot(ROOM_ID, new Ping())
                                    .timeout(LIMIT)
                                    .submit(String.class)
                                    .toCompletableFuture()
                                    .get(LIMIT.toSeconds(), TimeUnit.SECONDS));
                    probe.proceedToLeave.complete(null);
                }

                probe.entryStarted.get(LIMIT.toSeconds(), TimeUnit.SECONDS);
                probe.leaveReturned.get(LIMIT.toSeconds(), TimeUnit.SECONDS);
                assertFalse(probe.entryRelease.isDone());
                assertEquals("pong", probe.sourceReply.get(LIMIT.toSeconds(), TimeUnit.SECONDS));
                probe.entryRelease.complete(null);
                probe.leaveEntered.get(LIMIT.toSeconds(), TimeUnit.SECONDS);
                assertTrue(
                        probe.callerTurnWasSpotGateCurrent.get(),
                        "calling handler did not hold the Spot gate");
                assertTrue(
                        probe.leaveTurnWasSpotGateCurrent.get(),
                        "onLeaveActor did not run inside the Spot gate");
                Object callerTurn = probe.callerTurn;
                Object leaveTurn = probe.leaveTurn;
                assertNotNull(callerTurn, "calling handler turn identity was not captured");
                assertNotNull(leaveTurn, "onLeaveActor turn identity was not captured");
                assertNotSame(
                        callerTurn,
                        leaveTurn,
                        "onLeaveActor ran inside the calling handler's Spot turn");
                assertFalse(
                        probe.leaveNestedInCallerBody.get(),
                        "onLeaveActor started inside the calling handler turn");
                assertSame(
                        leaveTurn,
                        ZLinkSpotRuntimeTestAccess.activeSpotTurn(probe.spots, ROOM_ID),
                        "onLeaveActor does not hold the Spot gate while waiting");
                assertEquals(
                        1,
                        probe.maxConcurrentSpotTurns.get(),
                        "onLeaveActor overlapped with another Spot turn");

                // leaveActor's resume continuation lives in continuationPending, separate from
                // applicationPending, so newly queued application handlers and timers strictly
                // increment pendingApplicationCount above this baseline.
                int baselinePending =
                        ZLinkSpotRuntimeTestAccess.pendingApplicationCount(probe.spots, ROOM_ID);

                CompletableFuture<String> afterLeaveHandler =
                        runtime.route()
                                .requestToSpot(ROOM_ID, new AfterLeave())
                                .timeout(Duration.ofSeconds(10))
                                .submit(String.class)
                                .toCompletableFuture();
                awaitCondition(
                        () ->
                                probe.afterLeaveHandlerEntered.isDone()
                                        || ZLinkSpotRuntimeTestAccess.pendingApplicationCount(
                                                        probe.spots, ROOM_ID)
                                                >= baselinePending + 1,
                        LIMIT,
                        "AfterLeave handler did not reach the Spot queue");

                timerTick.run();
                awaitCondition(
                        () ->
                                probe.afterLeaveHandlerEntered.isDone()
                                        || probe.afterLeaveTimerEntered.isDone()
                                        || ZLinkSpotRuntimeTestAccess.pendingApplicationCount(
                                                        probe.spots, ROOM_ID)
                                                >= baselinePending + 2,
                        LIMIT,
                        "AfterLeave timer did not reach the Spot queue");

                assertSame(
                        leaveTurn,
                        ZLinkSpotRuntimeTestAccess.activeSpotTurn(probe.spots, ROOM_ID),
                        "Spot gate was released before onLeaveActor completed");
                assertFalse(
                        probe.afterLeaveHandlerEntered.isDone(),
                        "A handler ran while onLeaveActor was waiting");
                assertFalse(
                        probe.afterLeaveTimerEntered.isDone(),
                        "A timer ran while onLeaveActor was waiting");
                assertFalse(
                        afterLeaveHandler.isDone(),
                        "A handler completed while onLeaveActor was waiting");
                assertEquals(
                        1,
                        probe.maxConcurrentSpotTurns.get(),
                        "Spot callbacks overlapped while onLeaveActor was waiting");

                probe.leaveRelease.complete(null);

                assertEquals("left", leaveRequest.get(LIMIT.toSeconds(), TimeUnit.SECONDS));
                assertEquals("after", afterLeaveHandler.get(LIMIT.toSeconds(), TimeUnit.SECONDS));
                probe.afterLeaveTimerEntered.get(LIMIT.toSeconds(), TimeUnit.SECONDS);
                probe.leaveReturned.get(LIMIT.toSeconds(), TimeUnit.SECONDS);

                assertEquals(afterWait, probe.resumedAfterWait.get());
                assertFalse(
                        probe.leaveInFlightOnReturn.get(),
                        "onLeaveActor was still active when leaveActor resumed");
                assertTrue(
                        probe.handlerFollowedLeave.get(),
                        "A handler ran before onLeaveActor finished");
                assertTrue(
                        probe.timerFollowedLeave.get(), "A timer ran before onLeaveActor finished");
                assertEquals(
                        1,
                        probe.maxConcurrentSpotTurns.get(),
                        "Spot callbacks overlapped across turns");

                int leaveFinishedIndex = probe.events.indexOf("on-leave-finished");
                int handlerIndex = probe.events.indexOf("after-leave-handler");
                int timerIndex = probe.events.indexOf("after-leave-timer");
                assertTrue(leaveFinishedIndex >= 0, probe.events.toString());
                assertTrue(handlerIndex > leaveFinishedIndex, probe.events.toString());
                assertTrue(timerIndex > leaveFinishedIndex, probe.events.toString());
                assertTrue(timerIndex > handlerIndex, probe.events.toString());
            } finally {
                probe.entryRelease.complete(null);
                probe.proceedToLeave.complete(null);
                probe.leaveRelease.complete(null);
            }
        } finally {
            scheduler.shutdownNow();
        }
    }

    private static void awaitCondition(
            BooleanSupplier condition, Duration timeout, String message) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, message);
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(1));
        }
    }

    public record JoinRoom() {}

    public record RegisterTimer() {}

    public record LeaveMember(boolean afterWait) {}

    public record Ping() {}

    public record AfterLeave() {}

    public static final class Probe {
        java.util.function.Supplier<CompletionStage<String>> requestSource;
        final CompletableFuture<String> sourceReply = new CompletableFuture<>();
        final CompletableFuture<Void> entryStarted = new CompletableFuture<>();
        final CompletableFuture<Void> entryRelease = new CompletableFuture<>();
        final CompletableFuture<Void> joined = new CompletableFuture<>();
        final CompletableFuture<Void> turnEntered = new CompletableFuture<>();
        final CompletableFuture<Void> proceedToLeave = new CompletableFuture<>();
        final CompletableFuture<Void> leaveEntered = new CompletableFuture<>();
        final CompletableFuture<Void> leaveRelease = new CompletableFuture<>();
        final CompletableFuture<Void> leaveFinished = new CompletableFuture<>();
        final CompletableFuture<Void> leaveReturned = new CompletableFuture<>();
        final CompletableFuture<Void> afterLeaveHandlerEntered = new CompletableFuture<>();
        final CompletableFuture<Void> afterLeaveTimerEntered = new CompletableFuture<>();
        final AtomicBoolean callingHandlerActive = new AtomicBoolean();
        final AtomicBoolean leaveNestedInCallerBody = new AtomicBoolean();
        final AtomicBoolean callerTurnWasSpotGateCurrent = new AtomicBoolean();
        final AtomicBoolean leaveTurnWasSpotGateCurrent = new AtomicBoolean();
        final AtomicBoolean leaveInFlightOnReturn = new AtomicBoolean();
        final AtomicBoolean resumedAfterWait = new AtomicBoolean();
        final AtomicBoolean handlerFollowedLeave = new AtomicBoolean();
        final AtomicBoolean timerFollowedLeave = new AtomicBoolean();
        final AtomicInteger activeSpotTurns = new AtomicInteger();
        final AtomicInteger maxConcurrentSpotTurns = new AtomicInteger();
        final List<String> events = new CopyOnWriteArrayList<>();
        volatile systems.zlink.framework.runtime.spots.ZLinkSpotRuntime spots;
        volatile Object callerTurn;
        volatile Object leaveTurn;
        volatile Player member;

        void enterSpotTurn() {
            int active = activeSpotTurns.incrementAndGet();
            maxConcurrentSpotTurns.accumulateAndGet(active, Math::max);
        }

        void leaveSpotTurn() {
            activeSpotTurns.decrementAndGet();
        }
    }

    public static final class Player implements ZLinkActor {
        private final ZLinkActorContext context;
        private final Probe probe;

        public Player(ZLinkActorContext context, Probe probe) {
            this.context = context;
            this.probe = probe;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion result) {
            if (result instanceof ZLinkActorJoinCompletion.Accepted) {
                probe.joined.complete(null);
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Factory implements ZLinkActorFactory {
        private final Probe probe;

        public Factory(Probe probe) {
            this.probe = probe;
        }

        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context, probe));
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
            if (actor.probe.member != actor) return CompletableFuture.completedFuture(null);
            actor.probe.entryStarted.complete(null);
            return actor.probe
                    .requestSource
                    .get()
                    .thenCompose(
                            reply -> {
                                actor.probe.sourceReply.complete(reply);
                                return actor.probe.entryRelease;
                            });
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class EntryJoinRoom
            implements ZLinkEntrySpotActorRequestHandler<Entry, Player, JoinRoom, String> {
        @Override
        public CompletionStage<String> handle(
                Entry spot, Player actor, ZLinkMessageContext context, JoinRoom request) {
            actor.context().joinSpot(ROOM_ID, new JoinRoom()).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public static final class Room implements ZLinkSpot<Player> {
        private final ZLinkSpotContext context;
        private final Probe probe;

        public Room(ZLinkSpotContext context, Probe probe) {
            this.context = context;
            this.probe = probe;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(RegisterTimerHandler.class);
            context.handlers().addHandler(LeaveMemberHandler.class);
            context.handlers().addHandler(PingHandler.class);
            context.handlers().addHandler(AfterLeaveHandler.class);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            probe.member = actor;
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            probe.leaveTurnWasSpotGateCurrent.set(
                    ZLinkSpotRuntimeTestAccess.isCurrentSpotTurn(probe.spots, ROOM_ID));
            probe.leaveTurn = ZLinkSpotRuntimeTestAccess.activeSpotTurn(probe.spots, ROOM_ID);
            probe.leaveNestedInCallerBody.set(probe.callingHandlerActive.get());
            probe.enterSpotTurn();
            probe.leaveEntered.complete(null);
            return probe.leaveRelease.thenRun(
                    () -> {
                        try {
                            probe.events.add("on-leave-finished");
                            probe.leaveFinished.complete(null);
                        } finally {
                            probe.leaveSpotTurn();
                        }
                    });
        }
    }

    public static final class RegisterTimerHandler
            implements ZLinkSpotRequestHandler<Room, RegisterTimer, String> {
        @Override
        public CompletionStage<String> handle(Room spot, RegisterTimer request) {
            return spot.context()
                    .addTimer("after-leave", Duration.ofDays(1), AfterLeaveTimer.class, null)
                    .thenApply(ignored -> "registered");
        }
    }

    public static final class LeaveMemberHandler
            implements ZLinkSpotRequestHandler<Room, LeaveMember, String> {
        private final Probe probe;

        public LeaveMemberHandler(Probe probe) {
            this.probe = probe;
        }

        @Override
        public CompletionStage<String> handle(Room spot, LeaveMember request) {
            if (request.afterWait()) {
                probe.turnEntered.complete(null);
                return spot.context()
                        .runIoWorker(cancellation -> probe.proceedToLeave)
                        .yield()
                        .thenCompose(
                                ignored -> {
                                    probe.resumedAfterWait.set(true);
                                    return invokeLeave(spot);
                                });
            }
            probe.turnEntered.complete(null);
            return invokeLeave(spot);
        }

        private CompletionStage<String> invokeLeave(Room spot) {
            probe.enterSpotTurn();
            probe.callerTurnWasSpotGateCurrent.set(
                    ZLinkSpotRuntimeTestAccess.isCurrentSpotTurn(probe.spots, ROOM_ID));
            probe.callerTurn = ZLinkSpotRuntimeTestAccess.activeSpotTurn(probe.spots, ROOM_ID);
            probe.callingHandlerActive.set(true);
            CompletionStage<Void> leaving;
            try {
                leaving = spot.context().leaveActor(probe.member);
            } finally {
                probe.callingHandlerActive.set(false);
                probe.leaveSpotTurn();
            }
            return leaving.thenApply(
                    ignored -> {
                        probe.enterSpotTurn();
                        try {
                            probe.leaveInFlightOnReturn.set(
                                    probe.leaveEntered.isDone() && !probe.leaveFinished.isDone());
                            probe.leaveReturned.complete(null);
                            return "left";
                        } finally {
                            probe.leaveSpotTurn();
                        }
                    });
        }
    }

    public static final class PingHandler implements ZLinkSpotRequestHandler<Room, Ping, String> {
        private final Probe probe;

        public PingHandler(Probe probe) {
            this.probe = probe;
        }

        @Override
        public CompletionStage<String> handle(Room spot, Ping request) {
            probe.enterSpotTurn();
            try {
                return CompletableFuture.completedFuture("pong");
            } finally {
                probe.leaveSpotTurn();
            }
        }
    }

    public static final class AfterLeaveHandler
            implements ZLinkSpotRequestHandler<Room, AfterLeave, String> {
        private final Probe probe;

        public AfterLeaveHandler(Probe probe) {
            this.probe = probe;
        }

        @Override
        public CompletionStage<String> handle(Room spot, AfterLeave request) {
            probe.enterSpotTurn();
            try {
                probe.handlerFollowedLeave.set(probe.leaveFinished.isDone());
                probe.events.add("after-leave-handler");
                probe.afterLeaveHandlerEntered.complete(null);
                return CompletableFuture.completedFuture("after");
            } finally {
                probe.leaveSpotTurn();
            }
        }
    }

    public static final class AfterLeaveTimer implements ZLinkSpotTimerHandler<Room> {
        private final Probe probe;

        public AfterLeaveTimer(Probe probe) {
            this.probe = probe;
        }

        @Override
        public CompletionStage<Void> handle(Room spot, ZLinkTimerTick tick) {
            probe.enterSpotTurn();
            try {
                probe.timerFollowedLeave.set(probe.leaveFinished.isDone());
                probe.events.add("after-leave-timer");
                probe.afterLeaveTimerEntered.complete(null);
                return CompletableFuture.completedFuture(null);
            } finally {
                probe.leaveSpotTurn();
            }
        }
    }

    private static final class ManualScheduler extends ScheduledThreadPoolExecutor {
        final LinkedBlockingQueue<Runnable> due = new LinkedBlockingQueue<>();

        ManualScheduler() {
            super(1);
        }

        @Override
        public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
            if (unit != TimeUnit.NANOSECONDS) {
                return super.schedule(command, delay, unit);
            }
            var task = new ManualFuture(command, delay);
            due.add(task);
            return task;
        }
    }

    private static final class ManualFuture extends FutureTask<Void>
            implements ScheduledFuture<Void> {
        private final long delayNanos;

        ManualFuture(Runnable command, long delayNanos) {
            super(command, null);
            this.delayNanos = delayNanos;
        }

        @Override
        public long getDelay(TimeUnit unit) {
            return unit.convert(delayNanos, TimeUnit.NANOSECONDS);
        }

        @Override
        public int compareTo(Delayed other) {
            return Long.compare(delayNanos, other.getDelay(TimeUnit.NANOSECONDS));
        }
    }
}
