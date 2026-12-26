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
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.spots.*;

import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

@Execution(ExecutionMode.SAME_THREAD)
final class ZLinkRelocationNormalizationRecoveryTest {
    private static final String MESH = "relocation-norm-recovery";
    private static final String ROOM = "norm-room";
    private static final String ACTOR = "norm-player";
    private static final RoutingId SOURCE = RoutingId.from("norm-source");
    private static final RoutingId TARGET = RoutingId.from("norm-target");
    private static final RoutingId THIRD = RoutingId.from("norm-third");
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final ZLinkStoreKey ACTOR_ROW =
            ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.actor(ACTOR));
    private static final ObjectMapper JSON = new ObjectMapper();
    private static volatile CompletableFuture<ZLinkActorJoinCompletion> joinAfterRecovery;

    @Test
    void relocatedActorReturnsToSteadyAndAllowsOperationsAfterSingleNormalizationFailure()
            throws Exception {
        joinAfterRecovery = new CompletableFuture<>();
        var shared = new ZLinkInMemoryLocationStore();
        var targetStore = new SingleNormalizationFailureStore(shared, ACTOR_ROW);
        var repository = new ZLinkProviderLocationRepository(shared);
        try (var source =
                ZLinkFrameworkRuntimeTestAccess.start(options(SOURCE, shared, null, false))) {
            awaitReady(source);
            var createdActor =
                    assertInstanceOf(
                            ZLinkActorCreateResult.Created.class,
                            await(source.actorManager().create(ACTOR, "player").submit()));
            assertEquals(SOURCE, createdActor.actor().nodeRid());
            var endpoint = source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
            try (var target =
                    ZLinkFrameworkRuntimeTestAccess.start(
                            options(TARGET, targetStore, endpoint, false))) {
                awaitReady(target);
                awaitPeer(source, TARGET);
                awaitPeer(target, SOURCE);

                // First relocate source -> target; target fails one normalization write on ACTOR.
                var relocated =
                        await(
                                source.relocate(
                                        new ZLinkFrameworkRelocationOptions(
                                                ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                                null,
                                                WAIT)));
                assertEquals(ZLinkFrameworkRelocationOutcome.RELOCATED, relocated.outcome());
                await(targetStore.injected);
                await(targetStore.normalized);

                try (var third =
                        ZLinkFrameworkRuntimeTestAccess.start(
                                options(THIRD, shared, endpoint, true))) {
                    awaitReady(third);
                    awaitPeer(target, THIRD);
                    awaitPeer(third, TARGET);
                    assertEquals(
                            THIRD,
                            await(third.spotManager().getOrCreate(ROOM, "room").submit())
                                    .spot()
                                    .nodeRid());

                    // With the Store healthy again, check steady state, relocation, join, and
                    // destroy.
                    var actorAuthority =
                            (ZLinkAuthoritySnapshot)
                                    await(
                                            repository.read(
                                                    ZLinkAuthorityKeyCodec.actor(ACTOR),
                                                    () -> false));
                    var secondRelocation =
                            target.relocate(
                                            new ZLinkFrameworkRelocationOptions(
                                                    ZLinkFrameworkRelocationMode
                                                            .PLANNED_MAINTENANCE,
                                                    null,
                                                    WAIT))
                                    .toCompletableFuture()
                                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    var currentHost =
                            secondRelocation.outcome() == ZLinkFrameworkRelocationOutcome.RELOCATED
                                    ? third
                                    : target;
                    var relocatedActor =
                            await(currentHost.actorManager().find(ACTOR)).orElseThrow();
                    var destroyError =
                            currentHost
                                    .actorManager()
                                    .destroy(relocatedActor)
                                    .toCompletableFuture()
                                    .handle((ignored, error) -> error)
                                    .get(WAIT.toSeconds(), TimeUnit.SECONDS);

                    assertAll(
                            () ->
                                    assertTrue(
                                            actorAuthority.steadyReady(),
                                            "actor authority should become steady, was relocation="
                                                    + (actorAuthority.relocation() == null
                                                            ? null
                                                            : actorAuthority.relocation().phase())),
                            () ->
                                    assertEquals(
                                            ZLinkFrameworkRelocationOutcome.RELOCATED,
                                            secondRelocation.outcome(),
                                            "subsequent relocation should succeed, reason="
                                                    + secondRelocation.reason()),
                            () ->
                                    assertNull(
                                            destroyError,
                                            "actor destroy should succeed after store recovery: "
                                                    + destroyError));
                }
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

    private static void awaitPeer(ZLinkFrameworkRuntime runtime, RoutingId peerRid)
            throws Exception {
        var mesh = ZLinkFrameworkRuntimeTestAccess.meshNode(runtime, MESH);
        var ready = new CompletableFuture<Void>();
        Runnable observe =
                () -> {
                    if (mesh.observePeerRoute(peerRid).ready()) {
                        ready.complete(null);
                    }
                };
        try (var subscription = mesh.onPeerStateChanged(peerRid, observe, () -> {})) {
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
        var node =
                options.addRouteMesh(MESH)
                        .listen("tcp://127.0.0.1:0")
                        .setRoutingId(rid)
                        .setPlacementWeight(
                                SOURCE.equals(rid) ? 100 : (TARGET.equals(rid) ? 10 : 1));
        // Auto-connect discovers peers through the Location Store so host relocation is permitted.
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

    private static final class SingleNormalizationFailureStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner;
        private final ZLinkStoreKey row;
        final CompletableFuture<Void> injected = new CompletableFuture<>();
        final CompletableFuture<Void> normalized = new CompletableFuture<>();
        private final AtomicBoolean targetCommitted = new AtomicBoolean();
        private final AtomicBoolean faultFired = new AtomicBoolean();

        SingleNormalizationFailureStore(ZLinkLocationStore inner, ZLinkStoreKey row) {
            this.inner = inner;
            this.row = row;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            for (var mutation : request.mutations()) {
                if (mutation instanceof ZLinkStorePut put && put.key().equals(row)) {
                    boolean hasRelocation = hasRelocation(put.bytes());
                    boolean versioned =
                            request.conditions().stream()
                                    .anyMatch(
                                            condition ->
                                                    condition
                                                                    instanceof
                                                                    ZLinkStoreVersionCondition
                                                                            version
                                                            && version.key().equals(row));
                    if (!hasRelocation && versioned && targetCommitted.get()) {
                        if (faultFired.compareAndSet(false, true)) {
                            injected.complete(null);
                            return CompletableFuture.failedFuture(
                                    new IllegalStateException("Store unavailable"));
                        }
                        return inner.write(request, cancellation)
                                .thenApply(
                                        result -> {
                                            if (result instanceof ZLinkStoreWriteApplied) {
                                                normalized.complete(null);
                                            }
                                            return result;
                                        });
                    }
                    if (hasRelocation && versioned) {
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
            try {
                return JSON.readTree(bytes).path("aggregate").hasNonNull("relocation");
            } catch (IOException failure) {
                return false;
            }
        }
    }

    public record Join() {}

    public record Player(ZLinkActorContext context) implements ZLinkActor {
        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion completion) {
            joinAfterRecovery.complete(completion);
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
            context.handlers().addHandler(JoinHandler.class);
        }
    }

    public static final class JoinHandler
            implements ZLinkEntrySpotActorRequestHandler<Entry, Player, Join, String> {
        @Override
        public CompletionStage<String> handle(
                Entry entry, Player actor, ZLinkMessageContext context, Join request) {
            actor.context().joinSpot(ROOM, request).timeout(WAIT).defer();
            return CompletableFuture.completedFuture("scheduled");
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
    }
}
