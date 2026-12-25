package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.monitoring.ZLinkMeshNodeSnapshot;
import systems.zlink.framework.runtime.actors.ZLinkActorDispatchTarget;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotRequestHandler;
import systems.zlink.framework.testsupport.ZLinkHostServing;
import systems.zlink.framework.testsupport.ZLinkStatusAwait;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

final class ZLinkLocalAdmissionOrderTest {
    private static final int MESSAGE_COUNT = 16;
    static final String ACTOR = "actor-a";
    static final String OTHER_ACTOR = "actor-b";
    private static final java.util.List<Integer> received =
            new java.util.concurrent.CopyOnWriteArrayList<>();
    private static final Map<Integer, CompletableFuture<Void>> handled = new ConcurrentHashMap<>();
    private static volatile DefaultEntrySpotContext entrySpot;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void localMessagesKeepSubmissionOrderAfterCapacityWait(boolean actor) throws Exception {
        reset();
        var logger =
                java.util.logging.Logger.getLogger(
                        systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer.class
                                .getName());
        var previousLevel = logger.getLevel();
        var log = new java.util.logging.FileHandler("build/local-admission-" + actor + ".flow");
        logger.addHandler(log);
        logger.setLevel(java.util.logging.Level.ALL);
        var options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setOwnerLeaseFencingMargin(java.time.Duration.ofNanos(1));
        options.configureDispatch()
                .messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
        options.registration().inboundDispatch().setMaxQueuedApplicationJobs(1);
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        var objects =
                options.addRouteMesh("order")
                        .listen("inproc://local-order-" + System.nanoTime())
                        .setRoutingId(RoutingId.from("local-order"))
                        .objects()
                        .server();
        objects.addEntrySpot(Entry.class);
        objects.addSpotFactory("room", Room.class, f -> f.disableRelocation());
        objects.addActorFactory("actor", Actor.class, Factory.class, f -> f.disableRelocation());
        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.start(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertTrue(
                    ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                            .toCompletableFuture()
                            .get(5, java.util.concurrent.TimeUnit.SECONDS));
            runtime.spotManager()
                    .getOrCreate("room-a", "room")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            runtime.actorManager()
                    .create("actor-a", "actor")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            var queue = options.registration().applicationJobQueue();
            var submissions = new java.util.ArrayList<CompletableFuture<?>>();
            var held =
                    queue.acquire(
                                    systems.zlink.framework.runtime.internal.dispatch
                                            .ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            held.setPayloadBytes(queue.jobMemoryLimitBytes());
            held.queued();
            try (held) {
                for (int index = 0; index < MESSAGE_COUNT; index++) {
                    var probe = new Probe(index);
                    submissions.add(
                            actor
                                    ? runtime.actorClient()
                                            .sendToActor("actor-a", probe)
                                            .submit()
                                            .toCompletableFuture()
                                    : runtime.route()
                                            .requestToSpot("room-a", probe)
                                            .submit(String.class)
                                            .toCompletableFuture());
                }
                assertTrue(received.isEmpty());
                assertEquals(MESSAGE_COUNT, queue.snapshot().capacityWaiters());
            }
            try {
                CompletableFuture.allOf(
                                java.util.stream.IntStream.range(0, MESSAGE_COUNT)
                                        .mapToObj(ZLinkLocalAdmissionOrderTest::handled)
                                        .toArray(CompletableFuture[]::new))
                        .get(5, TimeUnit.SECONDS);
            } catch (java.util.concurrent.TimeoutException failure) {
                fail(
                        "received="
                                + received
                                + " queue="
                                + queue.snapshot()
                                + " submissions="
                                + submissions,
                        failure);
            }
            CompletableFuture.allOf(submissions.toArray(CompletableFuture[]::new))
                    .get(5, TimeUnit.SECONDS);
            assertEquals(
                    java.util.stream.IntStream.range(0, MESSAGE_COUNT).boxed().toList(), received);
            assertEquals(0, queue.snapshot().capacityWaiters());
            assertEquals(0, queue.snapshot().permitsInUse());
        } finally {
            logger.removeHandler(log);
            logger.setLevel(previousLevel);
            log.close();
        }
    }

    /**
     * The first message waits in its Actor lookup while the second one passes the same Spot. The
     * message to the other Actor follows the second one through that Spot, so once it has run the
     * second one has had its chance to enter the Actor queue.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void messageWhoseLookupWaitsStaysAheadOfTheNextMessage(boolean fromAnotherHost)
            throws Exception {
        reset();
        var locations = new ZLinkInMemoryLocationStore();
        try (var owner = startOwner(locations);
                var caller = fromAnotherHost ? startCaller(locations, owner) : null) {
            var client = (fromAnotherHost ? caller : owner).actorClient();
            var lookup = new HeldLookup(owner);
            try {
                var first = client.sendToActor(ACTOR, new Probe(0)).submit();
                // A send that never leaves must end the test with its own failure.
                first.whenComplete(
                        (sent, failure) -> {
                            if (failure != null) lookup.held.completeExceptionally(failure);
                        });
                // A lookup that is not needed leaves nothing to wait behind.
                await(CompletableFuture.anyOf(lookup.held, handled(0)));
                var second = client.sendToActor(ACTOR, new Probe(1)).submit();
                var other = client.sendToActor(OTHER_ACTOR, new Probe(2)).submit();
                await(handled(2));
                lookup.release.complete(null);
                await(first);
                await(second);
                await(other);
                await(handled(0));
                await(handled(1));
                assertEquals(List.of(0, 1), receivedByActor());
            } finally {
                lookup.release.complete(null);
            }
        }
    }

    static void reset() {
        received.clear();
        handled.clear();
    }

    static CompletableFuture<Void> handled(int index) {
        return handled.computeIfAbsent(index, ignored -> new CompletableFuture<>());
    }

    /** What the Actor with the held lookup ran; index 2 belongs to the other Actor. */
    static List<Integer> receivedByActor() {
        return received.stream().filter(index -> index != 2).toList();
    }

    private static void record(int index) {
        received.add(index);
        handled(index).complete(null);
    }

    static ZLinkFrameworkRuntime startOwner(ZLinkInMemoryLocationStore locations) throws Exception {
        var options = hostOptions(locations);
        var objects = options.addRouteMesh("order").listen("tcp://127.0.0.1:0").objects().server();
        objects.addEntrySpot(Entry.class);
        objects.addActorFactory("actor", Actor.class, Factory.class, f -> f.disableRelocation());
        var owner = start(options);
        try {
            await(owner.actorManager().create(ACTOR, "actor").submit());
            await(owner.actorManager().create(OTHER_ACTOR, "actor").submit());
            return owner;
        } catch (Exception | Error failure) {
            owner.close();
            throw failure;
        }
    }

    private static ZLinkFrameworkRuntime startCaller(
            ZLinkInMemoryLocationStore locations, ZLinkFrameworkRuntime owner) throws Exception {
        var options = hostOptions(locations);
        var mesh = options.addRouteMesh("order").listen("tcp://127.0.0.1:0");
        mesh.peerConnections()
                .connect(owner.listenerStatus(ZLinkListenerKind.ROUTE_MESH, "order").endpoint());
        mesh.objects().client();
        var caller = start(options);
        try {
            // Serving does not include the connection to a peer.
            await(readyPeer(owner));
            await(readyPeer(caller));
            return caller;
        } catch (Exception | Error failure) {
            caller.close();
            throw failure;
        }
    }

    private static CompletionStage<ZLinkMeshNodeSnapshot> readyPeer(ZLinkFrameworkRuntime host) {
        return ZLinkStatusAwait.matching(
                host.routeMeshRuntime().observe("order", 8), node -> node.readyPeerCount() > 0);
    }

    private static DefaultZLinkFrameworkOptions hostOptions(ZLinkInMemoryLocationStore locations) {
        var options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setOwnerLeaseFencingMargin(java.time.Duration.ofNanos(1));
        options.addLocationStore(locations);
        return options;
    }

    private static ZLinkFrameworkRuntime start(DefaultZLinkFrameworkOptions options)
            throws Exception {
        var runtime =
                ZLinkFrameworkRuntimeTestAccess.start(
                        options, new ZLinkJavaBackendAdapterFactory());
        try {
            await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
            ZLinkHostServing.await(runtime);
            return runtime;
        } catch (Exception | Error failure) {
            runtime.close();
            throw failure;
        }
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    /** Holds the first lookup of the Actor; each lookup still finds what the host would find. */
    static final class HeldLookup {
        final CompletableFuture<Void> held = new CompletableFuture<>();
        final CompletableFuture<Void> release = new CompletableFuture<>();

        HeldLookup(ZLinkFrameworkRuntime owner) {
            var actors = ZLinkFrameworkRuntimeTestAccess.actors(owner);
            actors.setActorDispatchTargetResolver(
                    actorId -> {
                        var found = actors.localActorAsync(actorId).thenApply(HeldLookup::snapshot);
                        return actorId.equals(ACTOR) && held.complete(null)
                                ? release.thenCompose(ignored -> found)
                                : found;
                    });
        }

        private static ZLinkActorDispatchTarget.ActivationSnapshot snapshot(
                Optional<ZLinkActor> actor) {
            return new ZLinkActorDispatchTarget.ActivationSnapshot(
                    entrySpot.actorDispatchTarget(), actor.map(ZLinkActor::context).orElse(null));
        }
    }

    public record Probe(int index) {}

    public static final class Actor implements ZLinkActor {
        private final ZLinkActorContext context;

        public Actor(ZLinkActorContext context) {
            this.context = context;
        }

        public ZLinkActorContext context() {
            return context;
        }
    }

    public static final class Factory implements ZLinkActorFactory {
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Actor(context));
        }
    }

    public static final class Entry implements ZLinkEntrySpot<Actor> {
        private final ZLinkEntrySpotContext context;

        public Entry(ZLinkEntrySpotContext context) {
            this.context = context;
            entrySpot = (DefaultEntrySpotContext) context;
        }

        public ZLinkEntrySpotContext context() {
            return context;
        }

        public void configure() {
            context.handlers().addHandler(ActorHandler.class);
        }

        public CompletionStage<Void> onJoinedActor(Actor actor) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onLeaveActor(Actor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Room implements ZLinkSpot<Actor> {
        private final ZLinkSpotContext context;

        public Room(ZLinkSpotContext context) {
            this.context = context;
        }

        public ZLinkSpotContext context() {
            return context;
        }

        public void configure() {
            context.handlers().addHandler(SpotHandler.class);
        }

        public CompletionStage<Void> onJoinedActor(Actor actor) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onLeaveActor(Actor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class ActorHandler
            implements systems.zlink.framework.spots.ZLinkEntrySpotActorSendHandler<
                    Entry, Actor, Probe> {
        public CompletionStage<Void> handle(
                Entry spot, Actor actor, ZLinkMessageContext context, Probe request) {
            record(request.index());
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class SpotHandler implements ZLinkSpotRequestHandler<Room, Probe, String> {
        public CompletionStage<String> handle(Room spot, Probe request) {
            record(request.index());
            return CompletableFuture.completedFuture("reply");
        }
    }
}
