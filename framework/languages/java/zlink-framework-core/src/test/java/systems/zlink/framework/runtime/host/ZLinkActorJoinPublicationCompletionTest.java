package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.*;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.*;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Execution(ExecutionMode.SAME_THREAD)
final class ZLinkActorJoinPublicationCompletionTest {
    private static final String MESH = "join-publication-completion";
    private static final String ACTOR = "pub-comp-player";
    private static final String ROOM = "pub-comp-room";
    private static final RoutingId SOURCE = RoutingId.from("pub-comp-source");
    private static final RoutingId TARGET = RoutingId.from("pub-comp-target");
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final ZLinkStoreKey ACTOR_ROW =
            ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.actor(ACTOR));
    private static final ObjectMapper JSON = new ObjectMapper();
    private static volatile Scenario scenario;

    @Test
    void crossNodeJoinCompletesAfterSinglePostCommitAuthorityReadFailure() throws Exception {
        runScenario(true);
    }

    @Test
    void crossNodeJoinCompletesAfterSingleNormalizationWriteFailure() throws Exception {
        runScenario(false);
    }

    @Test
    void shutdownEndsWhenPostCommitAuthorityReadNeverReplies() throws Exception {
        var observations = new Scenario(true, true);
        scenario = observations;
        try (var source =
                ZLinkFrameworkRuntimeTestAccess.start(
                        options(SOURCE, observations.sharedStore, null, false))) {
            awaitReady(source);
            var endpoint = source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
            try (var target =
                            ZLinkFrameworkRuntimeTestAccess.start(
                                    options(TARGET, observations.targetStore, endpoint, true));
                    AutoCloseable boundedStop =
                            () -> {
                                target.shutdown(Duration.ofSeconds(2));
                                source.shutdown(Duration.ofSeconds(2));
                            }) {
                awaitReady(target);
                awaitPeer(source);
                awaitPeer(target);

                assertEquals(
                        TARGET,
                        await(target.spotManager().getOrCreate(ROOM, "room").submit())
                                .spot()
                                .nodeRid());
                assertInstanceOf(
                        ZLinkActorCreateResult.Created.class,
                        await(source.actorManager().create(ACTOR, "player").submit()));

                assertEquals(
                        "scheduled",
                        await(
                                source.actorClient()
                                        .requestToActor(ACTOR, new Move())
                                        .submit(String.class)));

                await(observations.injected);
                var term =
                        target.shutdown(Duration.ofMillis(400))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
                assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, term.outcome());
                assertEquals(ZLinkFrameworkTerminationReason.TEARDOWN_FAILED, term.reason());
                assertEquals(0, observations.callbackCount.get());
                assertFalse(observations.completion.isDone());
            }
        }
    }

    private static void runScenario(boolean failReadAfterCommit) throws Exception {
        var observations = new Scenario(failReadAfterCommit);
        scenario = observations;
        var sharedStore = observations.sharedStore;
        var targetStore = observations.targetStore;
        try (var source =
                ZLinkFrameworkRuntimeTestAccess.start(options(SOURCE, sharedStore, null, false))) {
            awaitReady(source);
            var endpoint = source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
            try (var target =
                            ZLinkFrameworkRuntimeTestAccess.start(
                                    options(TARGET, targetStore, endpoint, true));
                    AutoCloseable boundedStop =
                            () -> {
                                target.shutdown(Duration.ofSeconds(2));
                                source.shutdown(Duration.ofSeconds(2));
                            }) {
                awaitReady(target);
                awaitPeer(source);
                awaitPeer(target);

                assertEquals(
                        TARGET,
                        await(target.spotManager().getOrCreate(ROOM, "room").submit())
                                .spot()
                                .nodeRid());
                assertInstanceOf(
                        ZLinkActorCreateResult.Created.class,
                        await(source.actorManager().create(ACTOR, "player").submit()));

                assertEquals(
                        "scheduled",
                        await(
                                source.actorClient()
                                        .requestToActor(ACTOR, new Move())
                                        .submit(String.class)));

                await(observations.injected);
                var completion = await(observations.completion);
                assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, completion);
                assertEquals(
                        7,
                        await(
                                target.actorClient()
                                        .requestToActor(ACTOR, new Probe(7))
                                        .submit(Integer.class)));
                assertEquals(1, observations.callbackCount.get());
            }
        }
    }

    private static void awaitReady(ZLinkFrameworkRuntime runtime) throws Exception {
        await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
        if (!runtime.isReady()) {
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
        }
        assertTrue(runtime.isReady());
    }

    private static void awaitPeer(ZLinkFrameworkRuntime runtime) throws Exception {
        var mesh = ZLinkFrameworkRuntimeTestAccess.meshNode(runtime, MESH);
        var targetRid = mesh.status().routingId().equals(SOURCE) ? TARGET : SOURCE;
        var ready = new CompletableFuture<Void>();
        Runnable observe =
                () -> {
                    if (mesh.observePeerRoute(targetRid).ready()) {
                        ready.complete(null);
                    }
                };
        try (var subscription = mesh.onPeerStateChanged(targetRid, observe, () -> {})) {
            observe.run();
            await(ready);
        }
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS);
    }

    private static DefaultZLinkFrameworkOptions options(
            RoutingId rid, ZLinkLocationStore locations, String peer, boolean hostsRoom) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        var node = options.addRouteMesh(MESH).listen("tcp://127.0.0.1:0").setRoutingId(rid);
        if (peer != null) {
            node.peerConnections().connect(peer);
        }
        var objects = node.objects().server();
        objects.addEntrySpot(Entry.class);
        objects.addActorFactory(
                "player",
                Player.class,
                PlayerFactory.class,
                factory -> factory.recreateOnRelocation());
        if (hostsRoom) {
            objects.addSpotFactory("room", Room.class, factory -> factory.recreateOnRelocation());
        }
        return options;
    }

    private static final class Scenario {
        final ZLinkLocationStore sharedStore = new ZLinkInMemoryLocationRepository();
        final CompletableFuture<Void> injected = new CompletableFuture<>();
        final CompletableFuture<ZLinkActorJoinCompletion> completion = new CompletableFuture<>();
        final java.util.concurrent.atomic.AtomicInteger callbackCount =
                new java.util.concurrent.atomic.AtomicInteger();
        final ZLinkLocationStore targetStore;

        Scenario(boolean failReadAfterCommit) {
            this(failReadAfterCommit, false);
        }

        Scenario(boolean failReadAfterCommit, boolean hangReadAfterCommit) {
            this.targetStore =
                    new TargetFaultStore(
                            sharedStore, failReadAfterCommit, hangReadAfterCommit, injected);
        }
    }

    private static final class TargetFaultStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner;
        private final boolean failReadAfterCommit;
        private final boolean hangReadAfterCommit;
        private final CompletableFuture<Void> injected;
        private final AtomicBoolean targetCommitted = new AtomicBoolean();
        private final AtomicBoolean faultFired = new AtomicBoolean();

        TargetFaultStore(
                ZLinkLocationStore inner,
                boolean failReadAfterCommit,
                boolean hangReadAfterCommit,
                CompletableFuture<Void> injected) {
            this.inner = inner;
            this.failReadAfterCommit = failReadAfterCommit;
            this.hangReadAfterCommit = hangReadAfterCommit;
            this.injected = injected;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            if (failReadAfterCommit
                    && key.equals(ACTOR_ROW)
                    && targetCommitted.get()
                    && faultFired.compareAndSet(false, true)) {
                injected.complete(null);
                if (hangReadAfterCommit) {
                    return new CompletableFuture<>();
                }
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Store unavailable"));
            }
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            for (var mutation : request.mutations()) {
                if (mutation instanceof ZLinkStorePut put && put.key().equals(ACTOR_ROW)) {
                    boolean normalization =
                            !hasRelocation(put.bytes())
                                    && request.conditions().stream()
                                            .anyMatch(
                                                    condition ->
                                                            condition
                                                                            instanceof
                                                                            ZLinkStoreVersionCondition
                                                                                    version
                                                                    && version.key()
                                                                            .equals(ACTOR_ROW));
                    if (!failReadAfterCommit
                            && normalization
                            && targetCommitted.get()
                            && faultFired.compareAndSet(false, true)) {
                        injected.complete(null);
                        return CompletableFuture.failedFuture(
                                new IllegalStateException("Store unavailable"));
                    }
                    if (failReadAfterCommit
                            && "activating".equals(relocationPhase(put.bytes()))
                            && request.conditions().stream()
                                    .anyMatch(
                                            condition ->
                                                    condition
                                                                    instanceof
                                                                    ZLinkStoreVersionCondition
                                                                            version
                                                            && version.key().equals(ACTOR_ROW))) {
                        return inner.write(request, cancellation)
                                .thenApply(
                                        result -> {
                                            if (result instanceof ZLinkStoreWriteApplied) {
                                                targetCommitted.set(true);
                                            }
                                            return result;
                                        });
                    }
                    if (!failReadAfterCommit && hasRelocation(put.bytes())) {
                        return inner.write(request, cancellation)
                                .thenApply(
                                        result -> {
                                            if (result instanceof ZLinkStoreWriteApplied) {
                                                targetCommitted.set(true);
                                            }
                                            return result;
                                        });
                    }
                }
            }
            return inner.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }

        private static boolean hasRelocation(byte[] bytes) {
            return relocationPhase(bytes) != null;
        }

        private static String relocationPhase(byte[] bytes) {
            try {
                var relocation = JSON.readTree(bytes).path("aggregate").get("relocation");
                if (relocation == null || relocation.isNull()) {
                    return null;
                }
                var phase = relocation.get("phase");
                return phase == null || phase.isNull() ? null : phase.asText();
            } catch (IOException failure) {
                return null;
            }
        }
    }

    public record Move() {}

    public record Probe(int value) {}

    public record Player(ZLinkActorContext context) implements ZLinkActor {
        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion completion) {
            scenario.callbackCount.incrementAndGet();
            scenario.completion.complete(completion);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public record Entry(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void configure() {
            context.handlers().addHandler(MoveHandler.class);
        }
    }

    public static final class MoveHandler
            implements ZLinkEntrySpotActorRequestHandler<Entry, Player, Move, String> {
        @Override
        public CompletionStage<String> handle(
                Entry entry, Player actor, ZLinkMessageContext context, Move request) {
            actor.context().joinSpot(ROOM, request).timeout(WAIT).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public static final class ProbeHandler
            implements ZLinkSpotActorRequestHandler<Room, Player, Probe, Integer> {
        @Override
        public CompletionStage<Integer> handle(
                Room room, Player actor, ZLinkMessageContext context, Probe request) {
            return CompletableFuture.completedFuture(request.value());
        }
    }

    public record Room(ZLinkSpotContext context) implements ZLinkSpot<Player> {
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

        @Override
        public void configure() {
            context.handlers().addHandler(ProbeHandler.class);
        }
    }
}
