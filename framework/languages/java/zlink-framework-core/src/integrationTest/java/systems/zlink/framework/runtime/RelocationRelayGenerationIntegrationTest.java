package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.actors.ZLinkActorRelocationAdapter;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkPeerState;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.binding.ZLinkJavaRawMeshNodeTestAccess;
import systems.zlink.framework.runtime.binding.ZLinkJavaRawSpotNodeTestAccess;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationMode;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOutcome;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationResult;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinatorTestAccess;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkMeshPeerAuthorityResolver;
import systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotActorSendHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkSpotActorSendHandler;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotPacketHandler;
import systems.zlink.framework.spots.ZLinkSpotRelocationAdapter;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * A message that crosses a relocation is handled once by the target, whichever owner generation it
 * carries and whichever side of the commit it arrives on (#960).
 */
final class RelocationRelayGenerationIntegrationTest {
    private static final String MESH = "relay-generation";
    private static final String SPOT_ID = "room";
    private static final String ACTOR_ID = "player";
    private static final RoutingId CLIENT = RoutingId.from("client");
    private static final RoutingId SOURCE = RoutingId.from("source");
    private static final RoutingId TARGET = RoutingId.from("target");
    private static final RoutingId LAST = RoutingId.from("last");
    private static final Duration WAIT = Duration.ofSeconds(15);
    private static final Duration MESSAGE_FOLLOW = Duration.ofSeconds(5);

    private static final List<String> handled = new CopyOnWriteArrayList<>();
    private static final Map<RoutingId, ZLinkEntrySpotContext> entrySpots =
            new ConcurrentHashMap<>();
    private static CompletableFuture<ZLinkActorJoinCompletion> joined;
    private static Duration messageFollow = MESSAGE_FOLLOW;

    enum Kind {
        SPOT_SEND,
        SPOT_REQUEST,
        MEMBER_ACTOR_SEND,
        MEMBER_ACTOR_REQUEST,
        ENTRY_ACTOR_SEND,
        ENTRY_ACTOR_REQUEST;

        boolean request() {
            return name().endsWith("REQUEST");
        }

        boolean spot() {
            return name().startsWith("SPOT");
        }

        /** The Actor moves alone from its Entry Spot instead of with a User Spot. */
        boolean standalone() {
            return name().startsWith("ENTRY");
        }
    }

    /** When the target decides about the relayed message it has already received. */
    enum Admission {
        BEFORE_COMMIT,
        BETWEEN_COMMIT_AND_PUBLICATION,
        AFTER_PUBLICATION
    }

    /** How a message that already carries the committed generation reaches the target. */
    enum Route {
        FROM_CLIENT,
        THROUGH_SOURCE
    }

    /** Which earlier owner still has the message when the object has moved on. */
    enum Holder {
        SOURCE,
        TARGET
    }

    @ParameterizedTest(name = "{0} {1}")
    @CsvSource({
        "SPOT_SEND, BEFORE_COMMIT",
        "SPOT_SEND, BETWEEN_COMMIT_AND_PUBLICATION",
        "SPOT_SEND, AFTER_PUBLICATION",
        "SPOT_REQUEST, BEFORE_COMMIT",
        "SPOT_REQUEST, BETWEEN_COMMIT_AND_PUBLICATION",
        "SPOT_REQUEST, AFTER_PUBLICATION",
        "MEMBER_ACTOR_SEND, BEFORE_COMMIT",
        "MEMBER_ACTOR_SEND, BETWEEN_COMMIT_AND_PUBLICATION",
        "MEMBER_ACTOR_SEND, AFTER_PUBLICATION",
        "MEMBER_ACTOR_REQUEST, BEFORE_COMMIT",
        "MEMBER_ACTOR_REQUEST, BETWEEN_COMMIT_AND_PUBLICATION",
        "MEMBER_ACTOR_REQUEST, AFTER_PUBLICATION",
        // The source holds a message for a lone Actor until the commit, so the target cannot
        // receive it earlier.
        "ENTRY_ACTOR_SEND, BETWEEN_COMMIT_AND_PUBLICATION",
        "ENTRY_ACTOR_SEND, AFTER_PUBLICATION",
        "ENTRY_ACTOR_REQUEST, BETWEEN_COMMIT_AND_PUBLICATION",
        "ENTRY_ACTOR_REQUEST, AFTER_PUBLICATION"
    })
    void messageReceivedBySourceBeforeCommitReachesTheTarget(Kind kind, Admission admission)
            throws Exception {
        relocate(
                kind,
                move -> {
                    var commit = move.commit();
                    var sourceArrival = new ArrivalGate(move.source(), move.store(), CLIENT);
                    var targetArrival = new ArrivalGate(move.target(), move.store(), SOURCE);
                    CompletionStage<String> reply = null;
                    try {
                        var relocation = move.start();
                        await(commit.entered);
                        var publication = commit.publication();

                        // The client still reads the source as the owner, so the source receives
                        // the message before the commit.
                        sourceArrival.arm();
                        targetArrival.arm();
                        reply = submit(move.client(), kind);
                        await(sourceArrival.received);
                        sourceArrival.release.complete(null);
                        if (!kind.standalone()) await(targetArrival.received);
                        assertEquals(
                                move.before().authorityOwnerGeneration(),
                                authority(move.store(), kind).authorityOwnerGeneration(),
                                "the source must receive the message before the commit");

                        if (admission == Admission.BEFORE_COMMIT) targetArrival.admit();
                        commit.submit.complete(null);
                        await(commit.stored);
                        assertTrue(
                                authority(move.store(), kind).authorityOwnerGeneration()
                                        > move.before().authorityOwnerGeneration());
                        await(targetArrival.received);
                        if (admission == Admission.BETWEEN_COMMIT_AND_PUBLICATION) {
                            targetArrival.admit();
                        }
                        assertFalse(
                                publication.isDone(), "publication must wait for the commit reply");
                        commit.reply.complete(null);
                        await(publication);
                        assertTrue(
                                acceptsSourceGeneration(move, kind),
                                "the target must know where the object came from");
                        if (admission == Admission.AFTER_PUBLICATION) targetArrival.admit();

                        assertEquals(
                                ZLinkFrameworkRelocationOutcome.RELOCATED,
                                await(relocation).outcome());
                        assertHandledOnce(TARGET, move.client(), kind, reply);
                    } finally {
                        sourceArrival.release.complete(null);
                        targetArrival.release.complete(null);
                        if (reply != null) reply.exceptionally(ignored -> null);
                    }
                });
        assertEquals(1, handled.size(), handled::toString);
    }

    @ParameterizedTest(name = "{0} {1}")
    @CsvSource({
        "SPOT_SEND, FROM_CLIENT",
        "SPOT_SEND, THROUGH_SOURCE",
        "SPOT_REQUEST, FROM_CLIENT",
        "SPOT_REQUEST, THROUGH_SOURCE",
        "MEMBER_ACTOR_SEND, FROM_CLIENT",
        "MEMBER_ACTOR_SEND, THROUGH_SOURCE",
        "MEMBER_ACTOR_REQUEST, FROM_CLIENT",
        "MEMBER_ACTOR_REQUEST, THROUGH_SOURCE",
        // A lone Actor's message through the source always carries the committed generation, so
        // BETWEEN_COMMIT_AND_PUBLICATION above covers that route.
        "ENTRY_ACTOR_SEND, FROM_CLIENT",
        "ENTRY_ACTOR_REQUEST, FROM_CLIENT"
    })
    void messageWithCommittedGenerationWaitsForThePublication(Kind kind, Route route)
            throws Exception {
        boolean direct = route == Route.FROM_CLIENT;
        relocate(
                kind,
                move -> {
                    var commit = move.commit();
                    var sourceArrival = new ArrivalGate(move.source(), move.store(), CLIENT);
                    var targetArrival =
                            new ArrivalGate(move.target(), move.store(), direct ? CLIENT : SOURCE);
                    CompletionStage<String> reply = null;
                    try {
                        var relocation = move.start();
                        await(commit.entered);
                        var publication = commit.publication();
                        if (!direct) {
                            // The client reads the owner before the commit, and the source looks
                            // for the forward after it.
                            sourceArrival.arm();
                            reply = submit(move.client(), kind);
                            await(sourceArrival.received);
                        }
                        commit.submit.complete(null);
                        await(commit.stored);
                        // The source has confirmed the commit, so its forward now carries the
                        // committed generation.
                        assertEquals(
                                ZLinkFrameworkRelocationOutcome.RELOCATED,
                                await(relocation).outcome());

                        targetArrival.arm();
                        if (direct) reply = submit(move.client(), kind);
                        else sourceArrival.release.complete(null);
                        await(targetArrival.received);
                        targetArrival.admit();
                        assertFalse(
                                publication.isDone(), "publication must wait for the commit reply");
                        commit.reply.complete(null);
                        await(publication);

                        assertHandledOnce(TARGET, move.client(), kind, reply);
                    } finally {
                        sourceArrival.release.complete(null);
                        targetArrival.release.complete(null);
                        if (reply != null) reply.exceptionally(ignored -> null);
                    }
                });
        assertEquals(1, handled.size(), handled::toString);
    }

    @ParameterizedTest(name = "{0} held by {1}")
    @CsvSource({
        "SPOT_SEND, SOURCE",
        "SPOT_SEND, TARGET",
        "SPOT_REQUEST, SOURCE",
        "SPOT_REQUEST, TARGET",
        "MEMBER_ACTOR_SEND, SOURCE",
        "MEMBER_ACTOR_SEND, TARGET",
        "MEMBER_ACTOR_REQUEST, SOURCE",
        "MEMBER_ACTOR_REQUEST, TARGET",
        "ENTRY_ACTOR_SEND, SOURCE",
        "ENTRY_ACTOR_REQUEST, SOURCE"
    })
    void messageHeldByAnEarlierOwnerFollowsTheNextMove(Kind kind, Holder holder) throws Exception {
        moveAwayFrom(
                kind,
                holder,
                (move, held, reply) -> {
                    try (var last = move.startLast()) {
                        moveToLast(move, last, kind);
                        held.admit();
                        assertHandledOnce(LAST, move.client(), kind, reply);
                    }
                });
        assertEquals(1, handled.size(), handled::toString);
    }

    @ParameterizedTest(name = "{0} held by {1}, moved on: {2}")
    @CsvSource({
        "SPOT_REQUEST, SOURCE, true",
        "SPOT_SEND, TARGET, false",
        "SPOT_REQUEST, TARGET, false",
        "MEMBER_ACTOR_REQUEST, SOURCE, true",
        "MEMBER_ACTOR_SEND, TARGET, false",
        "MEMBER_ACTOR_REQUEST, TARGET, false",
        "ENTRY_ACTOR_REQUEST, SOURCE, true"
    })
    void messageArrivingAfterMessageFollowIsRefused(Kind kind, Holder holder, boolean movedOn)
            throws Exception {
        messageFollow = Duration.ofSeconds(1);
        try {
            moveAwayFrom(
                    kind,
                    holder,
                    (move, held, reply) -> {
                        try (var last = movedOn ? move.startLast() : null) {
                            if (movedOn) moveToLast(move, last, kind);
                            awaitMessageFollowEnd(move, kind, holder);
                            held.admit();
                            if (kind.request()) {
                                assertThrows(ExecutionException.class, () -> await(reply));
                            }
                            assertEquals("[]", await(query(move.client(), kind)));
                        }
                    });
        } finally {
            messageFollow = MESSAGE_FOLLOW;
        }
        assertEquals(List.of(), handled);
    }

    @FunctionalInterface
    private interface HeldTest {
        void run(Move move, ArrivalGate held, CompletionStage<String> reply) throws Exception;
    }

    /**
     * Runs the test after the object has moved to the target, while the holder has a message that
     * the client sent before that move's commit.
     */
    private static void moveAwayFrom(Kind kind, Holder holder, HeldTest test) throws Exception {
        relocate(
                kind,
                move -> {
                    var commit = move.commit();
                    var sourceArrival = new ArrivalGate(move.source(), move.store(), CLIENT);
                    var targetArrival = new ArrivalGate(move.target(), move.store(), SOURCE);
                    CompletionStage<String> reply = null;
                    try {
                        var relocation = move.start();
                        await(commit.entered);
                        var publication = commit.publication();
                        sourceArrival.arm();
                        reply = submit(move.client(), kind);
                        await(sourceArrival.received);
                        if (holder == Holder.TARGET) {
                            targetArrival.arm();
                            sourceArrival.release.complete(null);
                            await(targetArrival.received);
                        }
                        commit.submit.complete(null);
                        commit.reply.complete(null);
                        await(publication);
                        assertEquals(
                                ZLinkFrameworkRelocationOutcome.RELOCATED,
                                await(relocation).outcome());
                        test.run(
                                move,
                                holder == Holder.SOURCE ? sourceArrival : targetArrival,
                                reply);
                    } finally {
                        sourceArrival.release.complete(null);
                        targetArrival.release.complete(null);
                        if (reply != null) reply.exceptionally(ignored -> null);
                    }
                });
    }

    private static void moveToLast(Move move, ZLinkFrameworkRuntime last, Kind kind)
            throws Exception {
        for (var runtime : List.of(move.target(), move.client())) awaitPeer(runtime, LAST);
        for (var rid : List.of(TARGET, CLIENT)) awaitPeer(last, rid);
        assertEquals(
                ZLinkFrameworkRelocationOutcome.RELOCATED,
                await(move.target().relocate(relocationOptions())).outcome());
        assertEquals(LAST, authority(move.store(), kind).allocation().descriptor().rid());
    }

    /** Waits until the holder no longer keeps what it needs to pass the message on. */
    private static void awaitMessageFollowEnd(Move move, Kind kind, Holder holder)
            throws Exception {
        // Every forward of the finished moves was installed before this point.
        Thread.sleep(messageFollow.plusMillis(50).toMillis());
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (holder == Holder.SOURCE
                ? !kind.spot() && relaysActor(move.source())
                : acceptsSourceGeneration(move, kind)) {
            assertTrue(System.nanoTime() < deadline, "Message Follow must end");
            Thread.sleep(2);
        }
    }

    private static boolean relaysActor(ZLinkFrameworkRuntime runtime) {
        return ZLinkJavaRawSpotNodeTestAccess.messageFollowRelayHandler(
                        ZLinkFrameworkRuntimeTestAccess.meshNode(runtime, MESH).spotNode())
                .hasSource(ACTOR_ID);
    }

    private static boolean acceptsSourceGeneration(Move move, Kind kind) {
        var before = move.before();
        var source = before.allocation();
        return ZLinkJavaRawSpotNodeTestAccess.relocationStagingIngressHandler(
                                ZLinkFrameworkRuntimeTestAccess.meshNode(move.target(), MESH)
                                        .spotNode())
                        .currentOwnerGeneration(
                                new ZLinkInternalMeshNode.PeerAuthorityFence(
                                        SOURCE,
                                        source.descriptorLifecycleGeneration(),
                                        "source-owner",
                                        1),
                                !kind.spot(),
                                kind.spot() ? SPOT_ID : ACTOR_ID,
                                before.objectGeneration(),
                                before.authorityOwnerGeneration())
                != before.authorityOwnerGeneration();
    }

    /** The owner has the message or it is on its way from the node that decided about it. */
    private static void assertHandledOnce(
            RoutingId owner, ZLinkFrameworkRuntime client, Kind kind, CompletionStage<String> reply)
            throws Exception {
        var message = (kind.request() ? "Ask@" : "Tell@") + owner;
        if (kind.request()) assertEquals(message, await(reply));
        var result = await(query(client, kind));
        if (owner.equals(LAST)) {
            long deadline = System.nanoTime() + WAIT.toNanos();
            while (result.equals("[]") && System.nanoTime() < deadline) {
                Thread.sleep(2);
                result = await(query(client, kind));
            }
        }
        assertEquals("[" + message + "]", result);
    }

    @FunctionalInterface
    private interface MoveTest {
        void run(Move move) throws Exception;
    }

    /** One relocation from the source to the target whose commit the test controls. */
    private record Move(
            ZLinkFrameworkRuntime source,
            ZLinkFrameworkRuntime client,
            ZLinkFrameworkRuntime target,
            ZLinkInMemoryLocationStore store,
            InMemoryRelocationStore relocations,
            ZLinkAuthoritySnapshot before,
            CommitGate commit) {
        private CompletionStage<ZLinkFrameworkRelocationResult> start() {
            return source.relocate(relocationOptions());
        }

        private ZLinkFrameworkRuntime startLast() {
            return RelocationRelayGenerationIntegrationTest.start(LAST, store, relocations);
        }
    }

    private static ZLinkFrameworkRelocationOptions relocationOptions() {
        return new ZLinkFrameworkRelocationOptions(
                ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE, null, WAIT);
    }

    private static void relocate(Kind kind, MoveTest test) throws Exception {
        handled.clear();
        entrySpots.clear();
        joined = new CompletableFuture<>();
        var store = new ZLinkInMemoryLocationStore();
        var relocations = new InMemoryRelocationStore();
        try (var source = start(SOURCE, store, relocations);
                var client = start(CLIENT, store, relocations)) {
            awaitPeer(client, SOURCE);
            createObjects(source, kind);
            var before = authority(store, kind);
            assertEquals(SOURCE, before.allocation().descriptor().rid());
            try (var target = start(TARGET, store, relocations)) {
                for (var runtime : List.of(source, client)) awaitPeer(runtime, TARGET);
                for (var rid : List.of(SOURCE, CLIENT)) awaitPeer(target, rid);
                var commit = new CommitGate(target);
                try {
                    test.run(new Move(source, client, target, store, relocations, before, commit));
                } finally {
                    commit.submit.complete(null);
                    commit.reply.complete(null);
                }
            }
        }
    }

    /** Submits the one message under test; only a request has a reply. */
    private static CompletionStage<String> submit(ZLinkFrameworkRuntime client, Kind kind)
            throws Exception {
        if (kind.spot()) {
            var outbound = entrySpots.get(CLIENT).outbound();
            if (kind.request()) {
                return outbound.requestToSpot(SPOT_ID, new Ask())
                        .timeout(WAIT)
                        .submit(String.class);
            }
            await(outbound.sendToSpot(SPOT_ID, new Tell()).submit());
            return null;
        }
        if (kind.request()) {
            return client.actorClient()
                    .requestToActor(ACTOR_ID, new Ask())
                    .timeout(WAIT)
                    .submit(String.class);
        }
        await(client.actorClient().sendToActor(ACTOR_ID, new Tell()).submit());
        return null;
    }

    private static CompletionStage<String> query(ZLinkFrameworkRuntime client, Kind kind)
            throws Exception {
        return kind.spot()
                ? entrySpots
                        .get(CLIENT)
                        .outbound()
                        .requestToSpot(SPOT_ID, new Handled())
                        .timeout(WAIT)
                        .submit(String.class)
                : client.actorClient()
                        .requestToActor(ACTOR_ID, new Handled())
                        .timeout(WAIT)
                        .submit(String.class);
    }

    private static void createObjects(ZLinkFrameworkRuntime source, Kind kind) throws Exception {
        await(source.actorManager().create(ACTOR_ID, "player").submit());
        if (kind.standalone()) return;
        await(source.spotManager().getOrCreate(SPOT_ID, "room").submit());
        await(
                source.actorClient()
                        .requestToActor(ACTOR_ID, new Join())
                        .timeout(WAIT)
                        .submit(String.class));
        assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, await(joined));
    }

    private static ZLinkAuthoritySnapshot authority(ZLinkInMemoryLocationStore store, Kind kind)
            throws Exception {
        var key =
                kind.spot()
                        ? ZLinkAuthorityKeyCodec.spot(SPOT_ID)
                        : ZLinkAuthorityKeyCodec.actor(ACTOR_ID);
        return assertInstanceOf(
                ZLinkAuthoritySnapshot.class,
                await(new ZLinkProviderLocationRepository(store).read(key, () -> false)));
    }

    private static ZLinkFrameworkRuntime start(
            RoutingId rid, ZLinkInMemoryLocationStore store, InMemoryRelocationStore relocations) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.addRelocationStore(relocations);
        options.configureLocations().setPollingInterval(Duration.ofMillis(20));
        options.configureLocations().setRouteCacheMaxAge(Duration.ZERO);
        options.configureLocations().setMessageFollowDuration(messageFollow);
        var mesh = options.addRouteMesh(MESH).listen("tcp://127.0.0.1:0").setRoutingId(rid);
        var objects = mesh.objects();
        if (rid.equals(CLIENT)) {
            objects.client();
            objects.server().addEntrySpot(Client.class);
        } else {
            objects.server().addEntrySpot(Lobby.class);
            objects.server()
                    .addActorFactory(
                            "player",
                            Player.class,
                            PlayerFactory.class,
                            factory -> factory.preserveStateWith(PlayerState.class));
            objects.server()
                    .addSpotFactory(
                            "room",
                            Room.class,
                            factory -> factory.preserveStateWith(RoomState.class));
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

    /** Holds the target's commit before the Store takes it, and its reply afterwards. */
    private static final class CommitGate {
        private final CompletableFuture<Void> entered = new CompletableFuture<>();
        private final CompletableFuture<Void> submit = new CompletableFuture<>();
        private final CompletableFuture<Void> stored = new CompletableFuture<>();
        private final CompletableFuture<Void> reply = new CompletableFuture<>();
        private final ZLinkFrameworkRuntime target;

        private CommitGate(ZLinkFrameworkRuntime target) {
            this.target = target;
            var coordinator =
                    (ZLinkAggregateRelocationCoordinator)
                            ZLinkSpotRuntimeTestAccess.aggregateCoordinator(
                                    ZLinkJavaRawSpotNodeTestAccess.relocationStagingIngressHandler(
                                            ZLinkFrameworkRuntimeTestAccess.meshNode(target, MESH)
                                                    .spotNode()));
            ZLinkAggregateRelocationCoordinatorTestAccess.interceptCommit(coordinator, this::hold);
            ZLinkAggregateRelocationCoordinatorTestAccess.interceptStandaloneCommit(
                    coordinator,
                    (repository, key, expected, move, cancellation) ->
                            hold(
                                    () ->
                                            repository.compareExchange(
                                                    key, expected, move, cancellation)));
        }

        private <T> CompletionStage<T> hold(Supplier<CompletionStage<T>> commit) {
            entered.complete(null);
            return submit.thenCompose(ignored -> commit.get())
                    .thenCompose(
                            result -> {
                                stored.complete(null);
                                return reply.thenApply(ignored -> result);
                            });
        }

        private CompletableFuture<Void> publication() {
            return ZLinkSpotRuntimeTestAccess.firstTargetAttemptTerminal(
                    ZLinkSpotRuntimeTestAccess.firstRelocationStateMachine(
                            ZLinkFrameworkRuntimeTestAccess.spotRetire(target)));
        }
    }

    /**
     * Holds the owner lease read a node makes for a message it has received from one sender, before
     * it checks the owner generation and puts the message into a queue.
     */
    private static final class ArrivalGate implements ZLinkInternalMeshNode.PeerAuthorityResolver {
        private final CompletableFuture<Void> received = new CompletableFuture<>();
        private final CompletableFuture<Void> release = new CompletableFuture<>();
        private final ZLinkInternalMeshNode.PeerAuthorityResolver delegate;
        private final ZLinkInternalMeshNode node;
        private final RoutingId sender;
        private volatile boolean armed;

        private ArrivalGate(
                ZLinkFrameworkRuntime runtime, ZLinkInMemoryLocationStore store, RoutingId sender) {
            this.sender = sender;
            node = ZLinkFrameworkRuntimeTestAccess.meshNode(runtime, MESH);
            delegate =
                    new ZLinkMeshPeerAuthorityResolver(
                            new ZLinkProviderLocationRepository(store), Duration.ofMillis(20));
            node.setPeerAuthorityResolver(this);
        }

        private void arm() {
            armed = true;
        }

        /** Lets the held message continue and waits until the node has decided about it. */
        private void admit() throws Exception {
            // The node starts the read just before the message takes its place in arrival order.
            long deadline = System.nanoTime() + WAIT.toNanos();
            var decided = ZLinkJavaRawMeshNodeTestAccess.waitingIngressSettled(node);
            while (decided.isDone()) {
                assertTrue(System.nanoTime() < deadline, "no message waits for the lease read");
                Thread.sleep(2);
                decided = ZLinkJavaRawMeshNodeTestAccess.waitingIngressSettled(node);
            }
            release.complete(null);
            await(decided);
        }

        @Override
        public CompletionStage<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>> resolve(
                String meshName, RoutingId sourceNodeRid, long sourceNodeGeneration) {
            var read = delegate.resolve(meshName, sourceNodeRid, sourceNodeGeneration);
            if (!armed || !sender.equals(sourceNodeRid)) return read;
            received.complete(null);
            return read.thenCombine(release, (fence, ignored) -> fence);
        }
    }

    public record Join() {}

    public record Tell() {}

    public record Ask() {}

    public record Handled() {}

    private static CompletionStage<Void> tell(RoutingId owner) {
        handled.add("Tell@" + owner);
        return CompletableFuture.completedFuture(null);
    }

    private static CompletionStage<String> ask(RoutingId owner) {
        handled.add("Ask@" + owner);
        return CompletableFuture.completedFuture("Ask@" + owner);
    }

    private static CompletionStage<String> handledMessages() {
        return CompletableFuture.completedFuture(List.copyOf(handled).toString());
    }

    public record Player(ZLinkActorContext context) implements ZLinkActor {
        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion completion) {
            joined.complete(completion);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public static final class PlayerState implements ZLinkActorRelocationAdapter<Player> {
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

    public static final class RoomState implements ZLinkSpotRelocationAdapter<Room> {
        @Override
        public CompletionStage<byte[]> capture(
                Room spot, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(new byte[0]);
        }

        @Override
        public CompletionStage<Void> restore(
                Room spot, byte[] state, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public record Client(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<ZLinkActor> {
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

    public record Lobby(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        @Override
        public void configure() {
            context.handlers().addHandler(JoinHandler.class);
            context.handlers().addHandler(LobbyTell.class);
            context.handlers().addHandler(LobbyAsk.class);
            context.handlers().addHandler(LobbyHandled.class);
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            entrySpots.put(context.nodeRid(), context);
            return CompletableFuture.completedFuture(null);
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

    public record Room(ZLinkSpotContext context) implements ZLinkSpot<Player> {
        @Override
        public void configure() {
            context.handlers().addHandler(RoomTell.class);
            context.handlers().addHandler(RoomAsk.class);
            context.handlers().addHandler(RoomHandled.class);
            context.handlers().addHandler(MemberTell.class);
            context.handlers().addHandler(MemberAsk.class);
            context.handlers().addHandler(MemberHandled.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }
    }

    public static final class JoinHandler
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, Join, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, Join request) {
            actor.context().joinSpot(SPOT_ID).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public static final class LobbyTell
            implements ZLinkEntrySpotActorSendHandler<Lobby, Player, Tell> {
        @Override
        public CompletionStage<Void> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, Tell message) {
            return tell(spot.context().nodeRid());
        }
    }

    public static final class LobbyAsk
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, Ask, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, Ask request) {
            return ask(spot.context().nodeRid());
        }
    }

    public static final class LobbyHandled
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, Handled, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, Handled request) {
            return handledMessages();
        }
    }

    public static final class RoomTell implements ZLinkSpotPacketHandler<Room, Tell> {
        @Override
        public CompletionStage<Void> handle(Room spot, Tell message) {
            return tell(spot.context().nodeRid());
        }
    }

    public static final class RoomAsk implements ZLinkSpotRequestHandler<Room, Ask, String> {
        @Override
        public CompletionStage<String> handle(Room spot, Ask request) {
            return ask(spot.context().nodeRid());
        }
    }

    public static final class RoomHandled
            implements ZLinkSpotRequestHandler<Room, Handled, String> {
        @Override
        public CompletionStage<String> handle(Room spot, Handled request) {
            return handledMessages();
        }
    }

    public static final class MemberTell implements ZLinkSpotActorSendHandler<Room, Player, Tell> {
        @Override
        public CompletionStage<Void> handle(
                Room spot, Player actor, ZLinkMessageContext context, Tell message) {
            return tell(spot.context().nodeRid());
        }
    }

    public static final class MemberAsk
            implements ZLinkSpotActorRequestHandler<Room, Player, Ask, String> {
        @Override
        public CompletionStage<String> handle(
                Room spot, Player actor, ZLinkMessageContext context, Ask request) {
            return ask(spot.context().nodeRid());
        }
    }

    public static final class MemberHandled
            implements ZLinkSpotActorRequestHandler<Room, Player, Handled, String> {
        @Override
        public CompletionStage<String> handle(
                Room spot, Player actor, ZLinkMessageContext context, Handled request) {
            return handledMessages();
        }
    }
}
