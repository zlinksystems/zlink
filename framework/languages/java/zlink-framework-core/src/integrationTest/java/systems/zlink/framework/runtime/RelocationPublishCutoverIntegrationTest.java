/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.channels.ZLinkPublishMessageContext;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.handlers.ZLinkSpotSubscription;
import systems.zlink.framework.monitoring.ZLinkPeerState;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.binding.ZLinkJavaRawSpotNodeTestAccess;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationMode;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOutcome;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationResult;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinatorTestAccess;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess;
import systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTesting;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;
import systems.zlink.framework.spots.ZLinkSpotSubscriptionHandler;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

/**
 * Relocation flow §4.4: the subscription of a moving User Spot passes from the source to the target
 * at the cutover, and a publish either side accepts runs once on the owner, after the backlog.
 */
final class RelocationPublishCutoverIntegrationTest {
    private static final String MESH = "publish-cutover";
    private static final String SPOT_ID = "room";
    private static final String CHANNEL = "relay-events";
    private static final String EVENT_TOPIC = "event";
    private static final String MARK_TOPIC = "mark";
    private static final RoutingId CLIENT = RoutingId.from("client");
    private static final RoutingId SOURCE = RoutingId.from("source");
    private static final RoutingId TARGET = RoutingId.from("target");
    private static final Duration WAIT = Duration.ofSeconds(15);

    private static final List<String> handled = new CopyOnWriteArrayList<>();
    private static final List<String> publishers = new CopyOnWriteArrayList<>();
    private static final Map<String, CompletableFuture<Void>> signals = new ConcurrentHashMap<>();
    private static final Map<RoutingId, ZLinkEntrySpotContext> entrySpots =
            new ConcurrentHashMap<>();
    private static final Map<RoutingId, ZLinkSpotContext> rooms = new ConcurrentHashMap<>();

    /** Where the one node that accepts the publish stands in the relocation. */
    enum PublishTime {
        HELD_BY_STOPPED_SOURCE,
        AFTER_CUTOVER_BEFORE_COMMIT
    }

    @ParameterizedTest
    @CsvSource({
        "HELD_BY_STOPPED_SOURCE, SPOT_WIDE",
        "HELD_BY_STOPPED_SOURCE, PER_ACTOR",
        "AFTER_CUTOVER_BEFORE_COMMIT, SPOT_WIDE",
        "AFTER_CUTOVER_BEFORE_COMMIT, PER_ACTOR"
    })
    void publishAcceptedByOneSideOfTheCutoverRunsOnTheTarget(
            PublishTime time, ZLinkUserSpotExecutionMode mode) throws Exception {
        boolean held = time == PublishTime.HELD_BY_STOPPED_SOURCE;
        relocate(
                mode,
                held,
                move -> {
                    var relocation = move.start();
                    await(held ? move.prepare().entered : move.commit().entered);
                    var node = held ? SOURCE : TARGET;
                    publish(node, "event");
                    // A local publish crosses the infrastructure queue of the Spot it matches.
                    await(
                            ZLinkSpotRuntimeTesting.retainsApplicationAfterPublication(
                                    rooms.get(node)));
                    move.prepare().release.complete(null);
                    await(move.commit().entered);
                    assertEquals(List.of(), handled, "the event must wait for the commit");

                    move.finish();
                    assertRelocated(relocation);
                    assertEquals("[event@target]", handledByRoom());
                });
    }

    /** Both nodes receive each publish, and at any time at most one of them subscribes. */
    @ParameterizedTest
    @EnumSource(ZLinkUserSpotExecutionMode.class)
    void publishesOfOneSenderRunOnceInOrderAcrossTheCutover(ZLinkUserSpotExecutionMode mode)
            throws Exception {
        relocate(
                mode,
                true,
                move -> {
                    var relocation = move.start();
                    // The target has restored the Spot and the source still holds its queue.
                    await(move.prepare().entered);
                    publish(CLIENT, "held-1");
                    publish(CLIENT, "held-2");
                    move.prepare().release.complete(null);
                    // The source has closed its subscriptions and the target has opened its own.
                    await(move.commit().entered);
                    publish(CLIENT, "new-1");
                    publish(CLIENT, "new-2");
                    assertEquals(List.of(), handled, "the events must wait for the commit");

                    move.finish();
                    assertRelocated(relocation);
                    publish(CLIENT, "after");
                    await(signal("after@target"));
                    assertEquals(
                            List.of(
                                    "held-1@target",
                                    "held-2@target",
                                    "new-1@target",
                                    "new-2@target",
                                    "after@target"),
                            handled);
                    // A relocation record names the node that passes the publish on.
                    assertEquals(
                            List.of("source", "source", "client", "client", "client"), publishers);
                });
    }

    /** The source runs what it held, and the target has not subscribed yet. */
    @ParameterizedTest
    @EnumSource(ZLinkUserSpotExecutionMode.class)
    void refusedPrepareRunsTheHeldPublishOnTheSource(ZLinkUserSpotExecutionMode mode)
            throws Exception {
        relocate(
                mode,
                true,
                move -> {
                    var relocation = move.start();
                    await(move.prepare().entered);
                    publish(CLIENT, "held");
                    assertEquals(List.of(), handled, "the source has stopped the Spot");
                    move.prepare().refuse();
                    await(signal("held@source"));
                    assertNotEquals(
                            ZLinkFrameworkRelocationOutcome.RELOCATED, await(relocation).outcome());
                    publish(CLIENT, "after");
                    await(signal("after@source"));
                    assertEquals(List.of("held@source", "after@source"), handled);
                });
    }

    /** The source runs what it held, and what the target has accepted is dropped with it. */
    @ParameterizedTest
    @EnumSource(ZLinkUserSpotExecutionMode.class)
    void refusedCommitRunsOnlyTheHeldPublishOnTheSource(ZLinkUserSpotExecutionMode mode)
            throws Exception {
        relocate(
                mode,
                true,
                move -> {
                    // A source that has sent the cutover takes the Spot back at this deadline.
                    var relocation = move.start(Duration.ofSeconds(5));
                    await(move.prepare().entered);
                    publish(CLIENT, "held");
                    move.prepare().release.complete(null);
                    await(move.commit().entered);
                    publish(CLIENT, "new");
                    assertTrue(
                            ZLinkSpotRuntimeTestAccess.hasTemporarySpotIngress(
                                    move.ingress(), SPOT_ID),
                            "the target must have accepted the later publish");
                    var settled = move.publication();
                    move.commit().refuse();
                    await(settled.handle((ignored, failure) -> null));
                    await(signal("held@source"));
                    assertNotEquals(
                            ZLinkFrameworkRelocationOutcome.RELOCATED, await(relocation).outcome());
                    publish(CLIENT, "after");
                    await(signal("after@source"));
                    assertEquals(List.of("held@source", "after@source"), handled);
                });
    }

    /**
     * Publishes one event and waits until both nodes have decided about it. The publishes of one
     * sender may overtake each other, so the mark that follows the event is sent once both nodes
     * have the event.
     */
    private static void publish(RoutingId node, String name) throws Exception {
        var publisher = entrySpots.get(node).outbound();
        await(publisher.publish(CHANNEL, EVENT_TOPIC, new Event(name)).submit());
        awaitReceived("event:" + name);
        await(publisher.publish(CHANNEL, MARK_TOPIC, new Mark(name)).submit());
        awaitReceived("mark:" + name);
    }

    private static void awaitReceived(String message) throws Exception {
        await(signal(message + "@" + SOURCE));
        await(signal(message + "@" + TARGET));
    }

    private static String handledByRoom() throws Exception {
        return await(
                entrySpots
                        .get(CLIENT)
                        .outbound()
                        .requestToSpot(SPOT_ID, new Handled())
                        .timeout(WAIT)
                        .submit(String.class));
    }

    private static CompletableFuture<Void> signal(String name) {
        return signals.computeIfAbsent(name, ignored -> new CompletableFuture<>());
    }

    @FunctionalInterface
    private interface MoveTest {
        void run(Move move) throws Exception;
    }

    /** One relocation from the source to the target whose Store writes the test controls. */
    private record Move(
            ZLinkFrameworkRuntime source,
            ZLinkFrameworkRuntime target,
            Object ingress,
            Gate prepare,
            Gate commit) {
        private CompletionStage<ZLinkFrameworkRelocationResult> start() {
            return start(WAIT);
        }

        private CompletionStage<ZLinkFrameworkRelocationResult> start(Duration timeout) {
            return source.relocate(
                    new ZLinkFrameworkRelocationOptions(
                            ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE, null, timeout));
        }

        private CompletableFuture<Void> publication() {
            return ZLinkSpotRuntimeTestAccess.firstTargetAttemptTerminal(
                    ZLinkSpotRuntimeTestAccess.firstRelocationStateMachine(
                            ZLinkFrameworkRuntimeTestAccess.spotRetire(target)));
        }

        private void finish() throws Exception {
            var publication = publication();
            commit.release.complete(null);
            await(publication);
        }
    }

    /** Holds one Store write of the target until the test releases or refuses it. */
    private static final class Gate {
        private final CompletableFuture<Void> entered = new CompletableFuture<>();
        private final CompletableFuture<Void> release = new CompletableFuture<>();

        private void refuse() {
            release.completeExceptionally(
                    new ZLinkFrameworkException(ZLinkFrameworkErrorKind.DATA_LOST, "refused"));
        }
    }

    private static void assertRelocated(CompletionStage<ZLinkFrameworkRelocationResult> relocation)
            throws Exception {
        assertEquals(ZLinkFrameworkRelocationOutcome.RELOCATED, await(relocation).outcome());
    }

    private static void relocate(
            ZLinkUserSpotExecutionMode mode, boolean holdPrepare, MoveTest test) throws Exception {
        handled.clear();
        publishers.clear();
        signals.clear();
        entrySpots.clear();
        rooms.clear();
        var store = new ZLinkInMemoryLocationRepository();
        try (var source = start(SOURCE, mode, store);
                var client = start(CLIENT, mode, store)) {
            awaitPeer(client, SOURCE);
            await(source.spotManager().getOrCreate(SPOT_ID, "room").submit());
            try (var target = start(TARGET, mode, store)) {
                for (var runtime : List.of(source, client)) awaitPeer(runtime, TARGET);
                for (var rid : List.of(SOURCE, CLIENT)) awaitPeer(target, rid);
                var ingress =
                        ZLinkJavaRawSpotNodeTestAccess.relocationStagingIngressHandler(
                                ZLinkFrameworkRuntimeTestAccess.meshNode(target, MESH).spotNode());
                var coordinator =
                        (ZLinkAggregateRelocationCoordinator)
                                ZLinkSpotRuntimeTestAccess.aggregateCoordinator(ingress);
                var prepare = new Gate();
                var commit = new Gate();
                if (!holdPrepare) prepare.release.complete(null);
                ZLinkAggregateRelocationCoordinatorTestAccess.holdPrepare(
                        coordinator, () -> prepare.entered.complete(null), prepare.release);
                ZLinkAggregateRelocationCoordinatorTestAccess.interceptCommit(
                        coordinator,
                        submit -> {
                            commit.entered.complete(null);
                            return commit.release.thenCompose(ignored -> submit.get());
                        });
                try {
                    test.run(new Move(source, target, ingress, prepare, commit));
                } finally {
                    prepare.release.complete(null);
                    commit.release.complete(null);
                }
            }
        }
    }

    private static ZLinkFrameworkRuntime start(
            RoutingId rid, ZLinkUserSpotExecutionMode mode, ZLinkInMemoryLocationRepository store) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.configureLocations().setPollingInterval(Duration.ofMillis(20));
        options.configureLocations().setRouteCacheMaxAge(Duration.ZERO);
        options.configureLocations().setMessageFollowDuration(Duration.ofSeconds(5));
        var mesh = options.addRouteMesh(MESH).listen("tcp://127.0.0.1:0").setRoutingId(rid);
        // A subscribing Spot needs a mesh that takes part in the channel.
        mesh.channelName(CHANNEL).server();
        var objects = mesh.objects();
        if (rid.equals(CLIENT)) objects.client();
        objects.server().addEntrySpot(Lobby.class);
        if (!rid.equals(CLIENT)) {
            objects.server()
                    .addSpotFactory(
                            "room",
                            Room.class,
                            factory -> {
                                factory.executionMode(mode);
                                factory.recreateOnRelocation();
                            });
        }
        return RuntimeTestSupport.startFixedRidFramework(
                options,
                new ZLinkJavaBackendAdapterFactory(),
                new ZLinkFrameworkRuntimeTestAccess.Construction()
                        .aggregateRelocationAuthorityStoreDecorator(
                                ZLinkAggregateRelocationCoordinatorTestAccess::interceptingStore));
    }

    private static void awaitPeer(ZLinkFrameworkRuntime runtime, RoutingId rid) throws Exception {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (runtime.routeMeshRuntime().snapshot(MESH).peers().stream()
                .noneMatch(
                        peer ->
                                peer.nodeRid().equals(rid)
                                        && peer.state() == ZLinkPeerState.READY)) {
            assertTrue(System.nanoTime() < deadline, () -> "RouteMesh peer not ready: " + rid);
            Thread.sleep(2);
        }
    }

    private static <T> T await(CompletionStage<T> completion) throws Exception {
        return completion.toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS);
    }

    public record Handled() {}

    public record Event(String name) {}

    public record Mark(String name) {}

    public record Lobby(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<ZLinkActor> {
        @Override
        public void configure() {
            context.handlers().addHandler(LobbyEvent.class);
            context.handlers().addHandler(LobbyMark.class);
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            entrySpots.put(context.nodeRid(), context);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public record Room(ZLinkSpotContext context) implements ZLinkSpot<ZLinkActor> {
        @Override
        public void configure() {
            context.handlers().addHandler(RoomHandled.class);
            context.handlers().addHandler(RoomEvent.class);
            rooms.put(context.nodeRid(), context);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    @ZLinkSpotSubscription(channelName = CHANNEL, topic = EVENT_TOPIC)
    public static final class LobbyEvent implements ZLinkSpotSubscriptionHandler<Lobby, Event> {
        @Override
        public CompletionStage<Void> handle(Lobby spot, Event message) {
            signal("event:" + message.name() + "@" + spot.context().nodeRid()).complete(null);
            return CompletableFuture.completedFuture(null);
        }
    }

    @ZLinkSpotSubscription(channelName = CHANNEL, topic = MARK_TOPIC)
    public static final class LobbyMark implements ZLinkSpotSubscriptionHandler<Lobby, Mark> {
        @Override
        public CompletionStage<Void> handle(Lobby spot, Mark message) {
            signal("mark:" + message.name() + "@" + spot.context().nodeRid()).complete(null);
            return CompletableFuture.completedFuture(null);
        }
    }

    @ZLinkSpotSubscription(channelName = CHANNEL, topic = EVENT_TOPIC)
    public static final class RoomEvent implements ZLinkSpotSubscriptionHandler<Room, Event> {
        @Override
        public CompletionStage<Void> handle(Room spot, Event message) {
            throw new AssertionError("the runtime must pass the publish context");
        }

        @Override
        public CompletionStage<Void> handle(
                Room spot, Event message, ZLinkPublishMessageContext context) {
            publishers.add(context.source().orElseThrow().toString());
            String run = message.name() + "@" + spot.context().nodeRid();
            handled.add(run);
            signal(run).complete(null);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class RoomHandled
            implements ZLinkSpotRequestHandler<Room, Handled, String> {
        @Override
        public CompletionStage<String> handle(Room spot, Handled request) {
            return CompletableFuture.completedFuture(List.copyOf(handled).toString());
        }
    }
}
