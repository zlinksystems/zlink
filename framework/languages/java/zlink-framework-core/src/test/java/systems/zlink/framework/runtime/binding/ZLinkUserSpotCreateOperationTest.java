/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.backend.ZLinkUserSpotOperationException;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.ZLinkActorCreateResponse;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorMembershipLifecycle;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotCreateResponse;
import systems.zlink.framework.spots.ZLinkSpotCreateState;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * User Spot creation deduplicates only while the operation is still in flight. Once it finishes, a
 * re-sent creation with the same operation ID is processed again (Location runtime §7, §7.1).
 */
final class ZLinkUserSpotCreateOperationTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final long WAIT_SECONDS = 10;

    private static AtomicInteger callbackCount;
    private static CompletableFuture<Void> firstEntered;
    private static CompletableFuture<Void> firstRelease;

    @BeforeEach
    void reset() {
        callbackCount = new AtomicInteger();
        firstEntered = new CompletableFuture<>();
        firstRelease = CompletableFuture.completedFuture(null);
    }

    @ParameterizedTest
    @ValueSource(
            ints = {
                FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE,
                FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE
            })
    void reSentCreationAfterTransientFailureRunsAgain(int failureCode) throws Exception {
        String endpoint = "inproc://spot-create-retry-" + System.nanoTime();
        RoutingId targetRid = RoutingId.from("spot-create-retry-target");
        var invocations = new AtomicInteger();
        try (var context = Zlink.createContext();
                var target = new ZLinkJavaRawMeshNode(context, "mesh");
                var source = new ZLinkJavaRawMeshNode(context, "mesh")) {
            target.setRoutingId(targetRid);
            target.setBind(endpoint);
            target.setUserSpotOperationHandler(
                    new CreateOnlyHandler(
                            request -> {
                                if (invocations.incrementAndGet() == 1) {
                                    int[] pair =
                                            ZLinkRequestFailureMapping.outgoing(
                                                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                    failureCode);
                                    return CompletableFuture.failedFuture(
                                            new ZLinkUserSpotOperationException(
                                                    pair[0], pair[1], "transient failure"));
                                }
                                return CompletableFuture.completedFuture(
                                        new ZLinkInternalMeshNode.UserSpotCreateResponse(
                                                ZLinkServiceM6BWireCodec.UserSpotCreateResult
                                                        .CREATED,
                                                request.intent().spotId(),
                                                23,
                                                List.of()));
                            }));
            source.setRoutingId(RoutingId.from("spot-create-retry-source"));
            source.setBind("inproc://spot-create-retry-source-" + System.nanoTime());
            target.start();
            source.start();
            source.connectPeer(endpoint, targetRid);

            var intent = intent(targetRid, target.lifecycleGeneration());
            var first =
                    source.requestUserSpotCreate(
                                    targetRid,
                                    intent,
                                    TIMEOUT,
                                    1L,
                                    700L,
                                    ZLinkJavaRawMeshNodeTestAccess.applicationOperation())
                            .toCompletableFuture();
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () -> first.get(WAIT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());

            var second =
                    source.requestUserSpotCreate(
                                    targetRid,
                                    intent,
                                    TIMEOUT,
                                    1L,
                                    700L,
                                    ZLinkJavaRawMeshNodeTestAccess.applicationOperation())
                            .toCompletableFuture()
                            .get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(2, invocations.get());
            assertEquals(ZLinkServiceM6BWireCodec.UserSpotCreateResult.CREATED, second.result());
        }
    }

    @Test
    void duplicateInFlightCreationRunsHandlerOnce() throws Exception {
        String endpoint = "inproc://spot-create-inflight-" + System.nanoTime();
        RoutingId targetRid = RoutingId.from("spot-create-inflight-target");
        var invocations = new AtomicInteger();
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<ZLinkInternalMeshNode.UserSpotCreateResponse>();
        try (var context = Zlink.createContext();
                var target = new ZLinkJavaRawMeshNode(context, "mesh");
                var source = new ZLinkJavaRawMeshNode(context, "mesh")) {
            target.setRoutingId(targetRid);
            target.setBind(endpoint);
            target.setUserSpotOperationHandler(
                    new CreateOnlyHandler(
                            request -> {
                                invocations.incrementAndGet();
                                entered.complete(null);
                                return release;
                            }));
            source.setRoutingId(RoutingId.from("spot-create-inflight-source"));
            source.setBind("inproc://spot-create-inflight-source-" + System.nanoTime());
            target.start();
            source.start();
            source.connectPeer(endpoint, targetRid);

            var intent = intent(targetRid, target.lifecycleGeneration());
            var first =
                    source.requestUserSpotCreate(
                                    targetRid,
                                    intent,
                                    TIMEOUT,
                                    1L,
                                    701L,
                                    ZLinkJavaRawMeshNodeTestAccess.applicationOperation())
                            .toCompletableFuture();
            entered.get(WAIT_SECONDS, TimeUnit.SECONDS);

            var second =
                    source.requestUserSpotCreate(
                                    targetRid,
                                    intent,
                                    TIMEOUT,
                                    1L,
                                    701L,
                                    ZLinkJavaRawMeshNodeTestAccess.applicationOperation())
                            .toCompletableFuture();
            var probeIntent =
                    new ZLinkInternalMeshNode.UserSpotCreateIntent(
                            "room-probe",
                            intent.stableType(),
                            intent.targetNodeRid(),
                            intent.targetNodeGeneration(),
                            intent.payload(),
                            intent.deadlineUnixMs());
            var probe =
                    source.requestUserSpotCreate(
                                    targetRid,
                                    probeIntent,
                                    TIMEOUT,
                                    1L,
                                    701L,
                                    ZLinkJavaRawMeshNodeTestAccess.applicationOperation())
                            .toCompletableFuture();
            var probeFailure =
                    assertThrows(
                            ExecutionException.class,
                            () -> probe.get(WAIT_SECONDS, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    assertInstanceOf(ZLinkFrameworkException.class, probeFailure.getCause())
                            .kind());
            release.complete(
                    new ZLinkInternalMeshNode.UserSpotCreateResponse(
                            ZLinkServiceM6BWireCodec.UserSpotCreateResult.CREATED,
                            intent.spotId(),
                            31,
                            List.of()));

            var firstReply = first.get(WAIT_SECONDS, TimeUnit.SECONDS);
            var secondReply = second.get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertEquals(1, invocations.get());
            assertEquals(
                    ZLinkServiceM6BWireCodec.UserSpotCreateResult.CREATED, firstReply.result());
            assertEquals(
                    ZLinkServiceM6BWireCodec.UserSpotCreateResult.CREATED, secondReply.result());
            assertEquals(31L, firstReply.objectGeneration());
            assertEquals(31L, secondReply.objectGeneration());
        }
    }

    @Test
    void concurrentUserSpotGetOrCreateCreatesAfterFirstRejection() throws Exception {
        firstRelease = new CompletableFuture<>();
        var store = new OverlapReadStore("authority\0spot\0room-overlap");
        try (var source = startHost("spot-overlap-src", store, null, false);
                var target =
                        startHost(
                                "spot-overlap-tgt",
                                store,
                                source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, "game")
                                        .endpoint(),
                                true)) {
            awaitServing(source, target);
            var first =
                    source.spotManager()
                            .getOrCreate("room-overlap", "room")
                            .timeout(Duration.ofSeconds(5))
                            .submit()
                            .toCompletableFuture();
            store.firstReserveArrived.get(WAIT_SECONDS, TimeUnit.SECONDS);
            var second =
                    source.spotManager()
                            .getOrCreate("room-overlap", "room")
                            .timeout(Duration.ofSeconds(5))
                            .submit()
                            .toCompletableFuture();
            store.bothReadMissing.get(WAIT_SECONDS, TimeUnit.SECONDS);
            firstEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
            store.secondReachedTarget.get(WAIT_SECONDS, TimeUnit.SECONDS);
            firstRelease.complete(null);

            assertEquals(
                    ZLinkSpotCreateState.REJECTED,
                    first.get(WAIT_SECONDS, TimeUnit.SECONDS).state());
            assertEquals(
                    ZLinkSpotCreateState.CREATED,
                    second.get(WAIT_SECONDS, TimeUnit.SECONDS).state());
            assertEquals(2, callbackCount.get());
        } finally {
            firstRelease.complete(null);
            store.bothReadMissing.complete(null);
        }
    }

    @Test
    void concurrentActorGetOrCreateCreatesAfterFirstRejection() throws Exception {
        firstRelease = new CompletableFuture<>();
        var store = new OverlapReadStore("authority\0actor\0player-overlap");
        var arrivals = new AtomicInteger();
        var secondArrived = new CompletableFuture<Void>();
        var targetBackend =
                ZLinkFrameworkRuntimeTestAccess.withMeshNodeDecorator(
                        new ZLinkJavaBackendAdapterFactory(),
                        node -> observeActorCreateArrivals(node, arrivals, secondArrived));
        try (var source = startHost("actor-overlap-src", store, null, false);
                var target =
                        startHost(
                                "actor-overlap-tgt",
                                store,
                                source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, "game")
                                        .endpoint(),
                                true,
                                targetBackend)) {
            awaitServing(source, target);
            var first =
                    source.actorManager()
                            .getOrCreate("player-overlap", "player")
                            .timeout(Duration.ofSeconds(5))
                            .submit()
                            .toCompletableFuture();
            store.firstReserveArrived.get(WAIT_SECONDS, TimeUnit.SECONDS);
            var second =
                    source.actorManager()
                            .getOrCreate("player-overlap", "player")
                            .timeout(Duration.ofSeconds(5))
                            .submit()
                            .toCompletableFuture();
            store.bothReadMissing.get(WAIT_SECONDS, TimeUnit.SECONDS);
            firstEntered.get(WAIT_SECONDS, TimeUnit.SECONDS);
            secondArrived.get(WAIT_SECONDS, TimeUnit.SECONDS);
            firstRelease.complete(null);

            assertInstanceOf(
                    ZLinkActorCreateResult.Rejected.class,
                    first.get(WAIT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(
                    ZLinkActorCreateResult.Created.class,
                    second.get(WAIT_SECONDS, TimeUnit.SECONDS));
            assertEquals(2, callbackCount.get());
        } finally {
            firstRelease.complete(null);
            store.bothReadMissing.complete(null);
        }
    }

    private static ZLinkInternalMeshNode.UserSpotCreateIntent intent(
            RoutingId target, long targetGeneration) {
        return new ZLinkInternalMeshNode.UserSpotCreateIntent(
                "room-1",
                "room",
                target,
                targetGeneration,
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        "ZLinkFrameworkCreationRequest", "application/json", new byte[] {'{', '}'}),
                System.currentTimeMillis() + TIMEOUT.toMillis());
    }

    private static ZLinkFrameworkRuntime startHost(
            String prefix, ZLinkLocationStore store, String connectEndpoint, boolean server) {
        return startHost(prefix, store, connectEndpoint, server, null);
    }

    private static ZLinkFrameworkRuntime startHost(
            String prefix,
            ZLinkLocationStore store,
            String connectEndpoint,
            boolean server,
            systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider backend) {
        var options = new DefaultZLinkFrameworkOptions();
        options.configureDispatch()
                .messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
        options.addLocationStore(store);
        var mesh = options.addRouteMesh("game");
        mesh.listen("tcp://127.0.0.1:0").setRoutingIdPrefix(prefix);
        if (connectEndpoint != null) mesh.peerConnections().connect(connectEndpoint);
        if (server) {
            mesh.objects()
                    .server()
                    .addEntrySpot(Lobby.class)
                    .addActorFactory(
                            "player",
                            Player.class,
                            PlayerFactory.class,
                            factory -> factory.disableRelocation())
                    .addSpotFactory("room", Room.class, factory -> factory.disableRelocation());
        } else {
            mesh.objects().client();
        }
        return backend == null
                ? ZLinkFrameworkRuntimeTestAccess.start(options)
                : ZLinkFrameworkRuntimeTestAccess.startHost(options, backend);
    }

    private static ZLinkInternalMeshNode observeActorCreateArrivals(
            ZLinkInternalMeshNode delegate,
            AtomicInteger arrivals,
            CompletableFuture<Void> secondArrived) {
        return (ZLinkInternalMeshNode)
                java.lang.reflect.Proxy.newProxyInstance(
                        ZLinkInternalMeshNode.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalMeshNode.class},
                        (proxy, method, args) -> {
                            if ("setActorCreateOperationHandler".equals(method.getName())) {
                                var handler =
                                        (ZLinkInternalMeshNode.ActorCreateOperationHandler) args[0];
                                delegate.setActorCreateOperationHandler(
                                        request -> {
                                            if (arrivals.incrementAndGet() >= 2) {
                                                secondArrived.complete(null);
                                            }
                                            return handler.create(request);
                                        });
                                return null;
                            }
                            try {
                                return method.invoke(delegate, args);
                            } catch (java.lang.reflect.InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
    }

    private static void awaitServing(ZLinkFrameworkRuntime... runtimes) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        for (var runtime : runtimes) {
            while (runtime.status().state() != ZLinkFrameworkRuntimeState.SERVING) {
                assertTrue(
                        System.nanoTime() < deadline,
                        "runtime did not reach Serving: " + runtime.status().state());
                Thread.sleep(10);
            }
        }
    }

    /**
     * Sequences both callers to observe Missing before the first reservation commits, then signals
     * once the second caller's attempt conflicts with the held reservation.
     */
    private static final class OverlapReadStore implements ZLinkLocationStore {
        private final ZLinkInMemoryLocationRepository inner = new ZLinkInMemoryLocationRepository();
        private final String authorityKey;
        private final AtomicInteger writeAttempts = new AtomicInteger();
        private final CompletableFuture<Void> firstReserveArrived = new CompletableFuture<>();
        private final CompletableFuture<Void> bothReadMissing = new CompletableFuture<>();
        private final CompletableFuture<Void> secondReachedTarget = new CompletableFuture<>();

        OverlapReadStore(String authorityKey) {
            this.authorityKey = authorityKey;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return inner.read(key, cancellation)
                    .thenApply(
                            result -> {
                                if (firstReserveArrived.isDone()
                                        && authorityKey.equals(key.value())
                                        && result instanceof ZLinkStoreReadMissing) {
                                    bothReadMissing.complete(null);
                                }
                                if (firstEntered.isDone()
                                        && authorityKey.equals(key.value())
                                        && result
                                                instanceof
                                                systems.zlink.framework.locationprovider
                                                        .ZLinkStoreReadFound) {
                                    secondReachedTarget.complete(null);
                                }
                                return result;
                            });
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            boolean touchesAuthority =
                    request.mutations().stream()
                            .anyMatch(
                                    mutation ->
                                            mutation instanceof ZLinkStorePut put
                                                    && authorityKey.equals(put.key().value()));
            if (!touchesAuthority) {
                return inner.write(request, cancellation);
            }
            int attempt = writeAttempts.incrementAndGet();
            if (attempt == 1) {
                firstReserveArrived.complete(null);
                return bothReadMissing.thenCompose(ignored -> inner.write(request, cancellation));
            }
            return inner.write(request, cancellation)
                    .thenApply(
                            result -> {
                                if (!(result instanceof ZLinkStoreWriteApplied)) {
                                    secondReachedTarget.complete(null);
                                }
                                return result;
                            });
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }
    }

    private static final class CreateOnlyHandler
            implements ZLinkInternalMeshNode.UserSpotOperationHandler {
        private final java.util.function.Function<
                        ZLinkInternalMeshNode.UserSpotCreateRequest,
                        CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse>>
                handler;

        CreateOnlyHandler(
                java.util.function.Function<
                                ZLinkInternalMeshNode.UserSpotCreateRequest,
                                CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse>>
                        handler) {
            this.handler = handler;
        }

        @Override
        public CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> create(
                ZLinkInternalMeshNode.UserSpotCreateRequest request) {
            return handler.apply(request);
        }

        @Override
        public CompletionStage<ZLinkInternalMeshNode.UserSpotCloseResponse> close(
                ZLinkInternalMeshNode.UserSpotCloseRequest request) {
            return CompletableFuture.failedFuture(new UnsupportedOperationException());
        }
    }

    public record Player(ZLinkActorContext context) implements ZLinkActor {}

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public record Lobby(ZLinkEntrySpotContext context)
            implements ZLinkEntrySpot<ZLinkActor>, Membership {
        @Override
        public CompletionStage<ZLinkActorCreateResponse> onCreateActor(
                ZLinkActor actor, ZLinkMessage request) {
            int n = callbackCount.incrementAndGet();
            if (n == 1) {
                firstEntered.complete(null);
                return firstRelease.thenApply(ignored -> ZLinkActorCreateResponse.reject());
            }
            return CompletableFuture.completedFuture(ZLinkActorCreateResponse.accept());
        }
    }

    public record Room(ZLinkSpotContext context) implements ZLinkSpot<ZLinkActor>, Membership {
        @Override
        public CompletionStage<ZLinkSpotCreateResponse> onCreate(ZLinkMessage request) {
            if (callbackCount.incrementAndGet() == 1) {
                firstEntered.complete(null);
                return firstRelease.thenApply(ignored -> ZLinkSpotCreateResponse.reject());
            }
            return CompletableFuture.completedFuture(ZLinkSpotCreateResponse.accept());
        }
    }

    private interface Membership extends ZLinkSpotActorMembershipLifecycle<ZLinkActor> {
        @Override
        default CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        default CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }
}
