package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreDelete;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotClosingContext;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.testsupport.ZLinkTestRepeat.RepeatTest;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkSpotContextCloseJoinTest {
    private static final String MESH = "context-close-join";
    private static final long WAIT_SECONDS = 10;

    @Test
    void contextCloseJoinsAfterActivationDetachWithTheSharedSuccessOrFailure() throws Exception {
        for (boolean failRelease : new boolean[] {false, true}) {
            String spotId = "context-close-join-" + UUID.randomUUID();
            var store = new CloseStore(new ZLinkInMemoryLocationStore(), spotId);
            try (var runtime = start(spotId, store)) {
                createSpot(runtime, spotId);

                var host = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
                var activation = host.spotLifecycle().spotActivationFor(spotId);
                assertNotNull(activation);
                var context = ((RoomSpot) activation.spot()).context();
                var detached = new CompletableFuture<Void>();
                var releaseDetached = new CompletableFuture<Void>();
                host.setCountChanged(
                        () -> {
                            if (host.spotLifecycle().spotActivationFor(spotId) == null
                                    && detached.complete(null)) {
                                releaseDetached.join();
                            }
                        });
                if (failRelease) store.failNextAuthorityDelete.set(true);

                var owner = context.close().toCompletableFuture();
                try {
                    detached.get(WAIT_SECONDS, TimeUnit.SECONDS);
                    assertFalse(
                            owner.isDone(), "Close must remain pending after activation detach");
                    var joined = context.close().toCompletableFuture();
                    assertFalse(joined.isDone(), "joined Close must await the shared terminal");
                    var cancelled = context.close().toCompletableFuture();
                    assertTrue(cancelled.cancel(false));
                    assertFalse(
                            owner.isDone() || joined.isDone(),
                            "a joined caller's cancel must not settle the shared Close");
                    releaseDetached.complete(null);
                    if (failRelease) {
                        var ownerFailure =
                                assertThrows(
                                        ExecutionException.class,
                                        () -> owner.get(WAIT_SECONDS, TimeUnit.SECONDS));
                        var joinedFailure =
                                assertThrows(
                                        ExecutionException.class,
                                        () -> joined.get(WAIT_SECONDS, TimeUnit.SECONDS));
                        assertSame(ownerFailure.getCause(), joinedFailure.getCause());
                    } else {
                        assertTrue(owner.get(WAIT_SECONDS, TimeUnit.SECONDS));
                        assertTrue(joined.get(WAIT_SECONDS, TimeUnit.SECONDS));
                    }
                } finally {
                    releaseDetached.complete(null);
                }
            }
        }
    }

    @RepeatTest(40)
    void remoteCloseAfterAuthorityDeleteBeforeContextResultUsesSharedResult() throws Exception {
        String spotId = "context-close-release-race-" + UUID.randomUUID();
        var store = new CloseStore(new ZLinkInMemoryLocationStore(), spotId);
        try (var runtime = start(spotId, store)) {
            createSpot(runtime, spotId);

            var host = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            var activation = host.spotLifecycle().spotActivationFor(spotId);
            assertNotNull(activation);
            var room = (RoomSpot) activation.spot();
            var handler = host.userSpotOperationHandlers.get(MESH);
            var readyRequest = closeRequest(host, handler, spotId, 1);
            var finishClosing = new CompletableFuture<Void>();
            room.finishClosing = finishClosing;
            var boundaryEntered = new CompletableFuture<Void>();
            var releaseBoundary = new CompletableFuture<Void>();
            handler.setAfterCloseAuthorityDeletedForTest(
                    () -> {
                        boundaryEntered.complete(null);
                        releaseBoundary.join();
                    });

            var owner = room.context().close().toCompletableFuture();
            try {
                await(room.closingEntered);
                var closingRequest = closeRequest(host, handler, spotId, 2);
                finishClosing.complete(null);
                boundaryEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
                assertNull(host.spotLifecycle().spotActivationFor(spotId));
                assertFalse(owner.isDone());
                var readyRemote = handler.close(readyRequest);
                var closingRemote = handler.close(closingRequest);
                releaseBoundary.complete(null);
                assertTrue(await(owner));
                assertEquals(
                        java.util.List.of(true, true),
                        java.util.List.of(
                                await(readyRemote).closed(), await(closingRemote).closed()),
                        "remote Close must share the context result for both authority versions");
            } finally {
                finishClosing.complete(null);
                releaseBoundary.complete(null);
            }
        }
    }

    @Test
    void remoteCloseJoinsLocalContextClose() throws Exception {
        assertRemoteAndLocalCloseJoin(false);
    }

    @Test
    void localContextCloseJoinsRemoteClose() throws Exception {
        assertRemoteAndLocalCloseJoin(true);
    }

    private static void assertRemoteAndLocalCloseJoin(boolean remoteFirst) throws Exception {
        String spotId = "context-close-join-" + UUID.randomUUID();
        var store = new CloseStore(new ZLinkInMemoryLocationStore(), spotId);
        try (var runtime = start(spotId, store)) {
            createSpot(runtime, spotId);
            var host = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            var activation = host.spotLifecycle().spotActivationFor(spotId);
            var room = (RoomSpot) activation.spot();
            var handler = host.userSpotOperationHandlers.get(MESH);
            var request = closeRequest(host, handler, spotId, 1);
            var finishClosing = new CompletableFuture<Void>();
            room.finishClosing = finishClosing;
            try {
                var owner = startClose(room, handler, request, remoteFirst);
                await(room.closingEntered);
                assertSame(activation, host.spotLifecycle().spotActivationFor(spotId));
                var joined = startClose(room, handler, request, !remoteFirst);
                assertFalse(owner.toCompletableFuture().isDone());
                assertFalse(joined.toCompletableFuture().isDone());
                finishClosing.complete(null);
                assertTrue(await(owner));
                assertTrue(await(joined));
                assertEquals(1, room.closingCalls.get());
            } finally {
                finishClosing.complete(null);
            }
        }
    }

    private static ZLinkInternalMeshNode.UserSpotCloseRequest closeRequest(
            ZLinkSpotRuntime host,
            ZLinkUserSpotOperationHandler handler,
            String spotId,
            long operationId)
            throws Exception {
        var snapshot =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        await(
                                handler.authorityStore.read(
                                        ZLinkAuthorityKeyCodec.spot(spotId), () -> false)));
        var node = host.routeMeshNodesByName.get(MESH).status();
        var fence =
                new ZLinkServiceM6BWireCodec.UserSpotCloseFence(
                        spotId,
                        snapshot.objectGeneration(),
                        node.routingId(),
                        node.lifecycleGeneration(),
                        snapshot.authorityOwnerGeneration(),
                        snapshot.storeVersion());
        return new ZLinkInternalMeshNode.UserSpotCloseRequest(
                node.routingId(),
                node.lifecycleGeneration(),
                0,
                operationId,
                new ZLinkInternalMeshNode.UserSpotCloseIntent(
                        fence,
                        System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(WAIT_SECONDS)));
    }

    private static CompletionStage<Boolean> startClose(
            RoomSpot room,
            ZLinkUserSpotOperationHandler handler,
            ZLinkInternalMeshNode.UserSpotCloseRequest request,
            boolean remote) {
        return remote
                ? handler.close(request)
                        .thenApply(ZLinkInternalMeshNode.UserSpotCloseResponse::closed)
                : room.context().close();
    }

    private static ZLinkFrameworkRuntime start(String spotId, CloseStore store) {
        var options = new DefaultZLinkFrameworkOptions();
        options.configureLocations().setOwnerLeaseFencingMargin(Duration.ofNanos(1));
        options.addLocationStore(store);
        options.addRouteMesh(MESH)
                .listen("inproc://" + spotId)
                .setRoutingId(RoutingId.from(spotId))
                .objects()
                .server()
                .addSpotFactory("room", RoomSpot.class, factory -> factory.disableRelocation());
        return ZLinkFrameworkRuntimeTestAccess.start(options, new ZLinkJavaBackendAdapterFactory());
    }

    private static void createSpot(ZLinkFrameworkRuntime runtime, String spotId) throws Exception {
        await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
        assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
        await(runtime.spotManager().getOrCreate(spotId, "room").submit());
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
    }

    private static final class CloseStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner;
        private final String spotId;
        private final AtomicBoolean failNextAuthorityDelete = new AtomicBoolean();

        CloseStore(ZLinkLocationStore inner, String spotId) {
            this.inner = inner;
            this.spotId = spotId;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            boolean authorityDelete =
                    request.mutations().stream()
                            .anyMatch(
                                    mutation ->
                                            mutation instanceof ZLinkStoreDelete delete
                                                    && delete.key()
                                                            .value()
                                                            .startsWith("authority\0")
                                                    && delete.key()
                                                            .value()
                                                            .endsWith("\0" + spotId));
            if (authorityDelete && failNextAuthorityDelete.compareAndSet(true, false)) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("injected authority release failure"));
            }
            return inner.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }
    }

    public static final class RoomSpot implements ZLinkSpot<TestActor> {
        private final ZLinkSpotContext context;
        private final CompletableFuture<Void> closingEntered = new CompletableFuture<>();
        private final AtomicInteger closingCalls = new AtomicInteger();
        private CompletableFuture<Void> finishClosing = CompletableFuture.completedFuture(null);

        public RoomSpot(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onClosing(ZLinkSpotClosingContext closing) {
            closingCalls.incrementAndGet();
            closingEntered.complete(null);
            return finishClosing;
        }

        @Override
        public CompletionStage<Void> onJoinedActor(TestActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(TestActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    private static final class TestActor implements ZLinkActor {
        @Override
        public ZLinkActorContext context() {
            return null;
        }
    }
}
