package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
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
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * A message the source received before the relocation commit is not lost when the target admits it
 * while, or right after, the commit moves the owner generation (#960).
 */
final class RelocationRelayGenerationIntegrationTest {
    private static final String MESH = "relay-generation";
    private static final String SPOT_ID = "room";
    private static final String ACTOR_ID = "player";
    private static final RoutingId CLIENT = RoutingId.from("client");
    private static final RoutingId SOURCE = RoutingId.from("source");
    private static final RoutingId TARGET = RoutingId.from("target");
    private static final Duration WAIT = Duration.ofSeconds(15);

    private static final List<String> handled = new CopyOnWriteArrayList<>();
    private static CompletableFuture<ZLinkEntrySpotContext> clientSpot;
    private static CompletableFuture<ZLinkActorJoinCompletion> joined;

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
        handled.clear();
        clientSpot = new CompletableFuture<>();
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
                var sourceArrival = new ArrivalGate(source, store, CLIENT);
                var targetArrival = new ArrivalGate(target, store, SOURCE);
                CompletionStage<String> reply = null;
                try {
                    var relocation =
                            source.relocate(
                                    new ZLinkFrameworkRelocationOptions(
                                            ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                            null,
                                            WAIT));
                    await(commit.entered);
                    var publication = commit.publication();

                    // The client still reads the source as the owner, so the source receives the
                    // message before the commit.
                    sourceArrival.arm();
                    targetArrival.arm();
                    reply = submit(client, kind);
                    await(sourceArrival.received);
                    sourceArrival.release.complete(null);
                    if (!kind.standalone()) await(targetArrival.received);
                    assertEquals(
                            before.authorityOwnerGeneration(),
                            authority(store, kind).authorityOwnerGeneration(),
                            "the source must receive the message before the commit");

                    if (admission == Admission.BEFORE_COMMIT) targetArrival.admit();
                    commit.submit.complete(null);
                    await(commit.stored);
                    assertTrue(
                            authority(store, kind).authorityOwnerGeneration()
                                    > before.authorityOwnerGeneration());
                    await(targetArrival.received);
                    if (admission == Admission.BETWEEN_COMMIT_AND_PUBLICATION) {
                        targetArrival.admit();
                    }
                    assertFalse(publication.isDone(), "publication must wait for the commit reply");
                    commit.reply.complete(null);
                    await(publication);
                    if (admission == Admission.AFTER_PUBLICATION) targetArrival.admit();

                    assertEquals(
                            ZLinkFrameworkRelocationOutcome.RELOCATED, await(relocation).outcome());
                    if (kind.request()) assertEquals("Ask@target", await(reply));
                    // The target has decided about the message, so this later request sees its work.
                    assertEquals(
                            kind.request() ? "[Ask@target]" : "[Tell@target]",
                            await(query(client, kind)));
                } finally {
                    sourceArrival.release.complete(null);
                    targetArrival.release.complete(null);
                    commit.submit.complete(null);
                    commit.reply.complete(null);
                    if (reply != null) reply.exceptionally(ignored -> null);
                }
            }
        }
    }

    /** Submits the one message under test; only a request has a reply. */
    private static CompletionStage<String> submit(ZLinkFrameworkRuntime client, Kind kind)
            throws Exception {
        if (kind.spot()) {
            var outbound = await(clientSpot).outbound();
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
                ? await(clientSpot)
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
        options.configureLocations().setMessageFollowDuration(Duration.ofSeconds(5));
        var objects =
                options.addRouteMesh(MESH).listen("tcp://127.0.0.1:0").setRoutingId(rid).objects();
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
            var decided = ZLinkJavaRawMeshNodeTestAccess.waitingIngressSettled(node);
            assertFalse(decided.isDone(), "the message must still wait for the owner lease read");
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
            clientSpot.complete(context);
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

    public static final class MemberTell
            implements ZLinkSpotActorSendHandler<Room, Player, Tell> {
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
