package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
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
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.binding.ZLinkJavaDurableRequest;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.ActorCreateIntent;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.ActorCreateRequest;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.ActorCreateResponse;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.ReservationFence;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;
import systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;

import java.lang.reflect.Proxy;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

final class ZLinkObjectCreationDeadlineTest {
    private static final RoutingId NODE = RoutingId.from("local-node");
    private static final String ACTOR = "late-actor";

    @Test
    void malformedStoredCreationContentFailsWithoutMutatingTheReservation() throws Exception {
        var repository = new ZLinkProviderLocationRepository(new ZLinkInMemoryProviderLocationStore());
        await(repository.claimOwnerLease("owner", Duration.ofHours(1)));
        var descriptor = ActorPlacementFixture.descriptor(NODE, 100);
        await(repository.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM));
        var key = ZLinkAuthorityKeyCodec.actor(ACTOR);
        var creating = new ZLinkActorAuthorityPayloadCodec().encode(
                ZLinkActorAuthorityPayloadCodec.State.CREATING, "player", ACTOR,
                descriptor.entrySpotId().orElseThrow(), 1, 1, "owner", 1, "mesh", NODE, 1);
        // The reference, length and digest agree. The decoded byte cannot hold an application.
        var reservation = assertInstanceOf(
                        ZLinkObjectReserved.class,
                        await(repository.reserve(
                                new ZLinkObjectReservationRequest(
                                        ZLinkPlacementObjectKind.ACTOR, key, "player", "inline-v1:AA",
                                        MessageDigest.getInstance("SHA-256").digest(new byte[] {0}),
                                        1, new ZLinkMeshNodeDescriptorKey("mesh", NODE), 1,
                                        new ZLinkLocationOwnerToken("owner", 1), creating,
                                        ZLinkPlacementCapacityBundle.actor(1)),
                                () -> false)))
                .reservation();
        var before = assertInstanceOf(
                ZLinkAuthoritySnapshot.class, await(repository.read(key, () -> false)));
        var mesh = new LocalActorCreateTransport();
        var serializer = new ZLinkJsonMessageSerializer();
        var actors = new ZLinkActorRuntime(
                spotNode(), Map.of("player", PlayerFactory.class), Duration.ofSeconds(30), serializer);
        actors.setMeshName("mesh");
        try (var registry = new ZLinkServiceOperationRegistry(
                        new IllegalStateException("closed"),
                        () -> new TimeoutException("service operation timed out"));
                var discovery = new ZLinkStoreLocationResolvers(
                        ZLinkRegisteredLocationStores.fromUnified(repository),
                        new ZLinkLocationOptions())) {
            var coordinator = new ZLinkActorCreationCoordinator(
                    "mesh", mesh.node, registry, repository, discovery, actors, serializer,
                    new ZLinkActivationAdmission(1), stableType -> true);
            var fence = new ReservationFence(
                    reservation.reservationVersion(), reservation.storeVersion(),
                    reservation.objectGeneration(), reservation.authorityOwnerGeneration(),
                    NODE, 1, "owner", 1, 1);
            var intent = new ActorCreateIntent(
                    ACTOR, "player", fence, 1, 2, System.currentTimeMillis() + 30_000);
            var request = new ActorCreateRequest(NODE, 1, 1, 2, intent);
            var failure = assertThrows(
                    ExecutionException.class, () -> await(coordinator.create(request)));
            assertEquals(ZLinkFrameworkErrorKind.DATA_LOST,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            var after = assertInstanceOf(
                    ZLinkAuthoritySnapshot.class, await(repository.read(key, () -> false)));
            assertEquals(before.storeVersion(), after.storeVersion());
            assertEquals("inline-v1:AA", after.pendingCreation().orElseThrow().requestContentReference());
            assertInstanceOf(ZLinkCreationTerminalMissing.class,
                    await(repository.readCreationTerminal(
                            new ZLinkCreationOperationIdentity(NODE, 1, 1, 2), () -> false)));
        } finally {
            await(actors.closeAsync());
        }
    }

    @RepeatedTest(20)
    void lateSuccessfulCreationDoesNotChangeCallerDeadlineResult() throws Exception {
        var clock = new AtomicLong();
        var timeout = Duration.ofSeconds(30);
        var store = new DelayedCommitStore();
        var repository = new ZLinkProviderLocationRepository(store);
        var owner =
                assertInstanceOf(
                        ZLinkOwnerLeaseClaimed.class,
                        await(repository.claimOwnerLease("owner", Duration.ofHours(1))));
        assertEquals(1, owner.token().leaseGeneration());
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                await(
                                repository.updateMeshNode(
                                        ActorPlacementFixture.descriptor(NODE, 100),
                                        ZLinkLocationWriteIntent.NEW_CLAIM))
                        .status());

        var mesh = new LocalActorCreateTransport();
        var serializer = new ZLinkJsonMessageSerializer();
        var actors =
                new ZLinkActorRuntime(
                        spotNode(), Map.of("player", PlayerFactory.class), timeout, serializer);
        actors.setMeshName("mesh");
        try (var registry =
                        new ZLinkServiceOperationRegistry(
                                new IllegalStateException("closed"),
                                () ->
                                        ZLinkJavaDurableRequest.requestFailure(
                                                new TimeoutException(
                                                        "service operation timed out")),
                                clock::get);
                var discovery =
                        new ZLinkStoreLocationResolvers(
                                ZLinkRegisteredLocationStores.fromUnified(repository),
                                new ZLinkLocationOptions())) {
            var coordinator =
                    new ZLinkActorCreationCoordinator(
                            "mesh",
                            mesh.node,
                            registry,
                            repository,
                            discovery,
                            actors,
                            serializer,
                            new ZLinkActivationAdmission(1),
                            stableType -> true);
            mesh.target = coordinator;
            await(discovery.listPeers(ZLinkAutoConnectType.ROUTE_MESH, "mesh", null));

            var caller =
                    coordinator.submit(ACTOR, "player", ZLinkMessage.of("create"), false, timeout);
            await(store.commitStarted);
            var submitted = await(mesh.submitted);
            var request = submitted.request();
            var operation =
                    new ZLinkCreationOperationIdentity(
                            request.sourceNodeRid(), request.sourceNodeGeneration(),
                            request.operationHigh(), request.operationLow());
            var key = ZLinkAuthorityKeyCodec.actor(ACTOR);
            var pending =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class, await(repository.read(key, () -> false)));
            assertEquals(ZLinkPlacementAllocationState.PENDING, pending.allocation().state());
            assertInstanceOf(
                    ZLinkCreationTerminalMissing.class,
                    await(repository.readCreationTerminal(operation, () -> false)));
            assertFalse(caller.toCompletableFuture().isDone());

            clock.set(timeout.toNanos());
            var callerFailure = assertThrows(ExecutionException.class, () -> await(caller));
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, callerFailure.getCause())
                            .kind());

            store.releaseCommit.complete(null);
            var response = await(submitted.response());
            var ready =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class, await(repository.read(key, () -> false)));
            assertTrue(ready.steadyReady());
            assertTrue(ready.sameIncarnation(pending));
            var terminal =
                    assertInstanceOf(
                            ZLinkCreationTerminalFound.class,
                            await(repository.readCreationTerminal(operation, () -> false)));
            assertArrayEquals(response.terminalEnvelope(), terminal.terminalEnvelope());
            assertArrayEquals(
                    terminal.terminalEnvelope(),
                    await(coordinator.create(request)).terminalEnvelope());
            assertSame(
                    callerFailure.getCause(),
                    assertThrows(ExecutionException.class, () -> await(caller)).getCause());
        } finally {
            store.releaseCommit.complete(null);
            await(actors.closeAsync());
        }
    }

    @RepeatedTest(20)
    void expiredCallerDeadlineBeforeReservationReplyDoesNotHandoff() throws Exception {
        var timeout = Duration.ofMillis(200);
        var store = new DelayedCommitStore(true);
        var repository = new ZLinkProviderLocationRepository(store);
        await(repository.claimOwnerLease("owner", Duration.ofHours(1)));
        await(
                repository.updateMeshNode(
                        ActorPlacementFixture.descriptor(NODE, 100),
                        ZLinkLocationWriteIntent.NEW_CLAIM));

        var mesh = new LocalActorCreateTransport();
        var serializer = new ZLinkJsonMessageSerializer();
        var actors =
                new ZLinkActorRuntime(
                        spotNode(), Map.of("player", PlayerFactory.class), timeout, serializer);
        actors.setMeshName("mesh");
        try (var registry =
                        new ZLinkServiceOperationRegistry(
                                new IllegalStateException("closed"),
                                () ->
                                        ZLinkJavaDurableRequest.requestFailure(
                                                new TimeoutException(
                                                        "service operation timed out")));
                var discovery =
                        new ZLinkStoreLocationResolvers(
                                ZLinkRegisteredLocationStores.fromUnified(repository),
                                new ZLinkLocationOptions())) {
            var coordinator =
                    new ZLinkActorCreationCoordinator(
                            "mesh",
                            mesh.node,
                            registry,
                            repository,
                            discovery,
                            actors,
                            serializer,
                            new ZLinkActivationAdmission(1),
                            stableType -> true);
            mesh.target = coordinator;
            await(discovery.listPeers(ZLinkAutoConnectType.ROUTE_MESH, "mesh", null));

            var actorId = "deadline-race-" + System.nanoTime();
            var caller =
                    coordinator.submit(
                            actorId, "player", ZLinkMessage.of("create"), false, timeout);
            await(store.reservationWriteStarted);
            var callerFailure =
                    assertThrows(
                            ExecutionException.class,
                            () -> caller.toCompletableFuture().get(3, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, callerFailure.getCause())
                            .kind());

            store.releaseReservationWrite.complete(null);
            assertThrows(
                    TimeoutException.class, () -> mesh.submitted.get(100, TimeUnit.MILLISECONDS));
            assertInstanceOf(
                    ZLinkAuthorityMissing.class,
                    await(repository.read(ZLinkAuthorityKeyCodec.actor(actorId), () -> false)));
        } finally {
            store.releaseReservationWrite.complete(null);
            await(actors.closeAsync());
        }
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private static ZLinkInternalSpotNode spotNode() {
        return (ZLinkInternalSpotNode)
                Proxy.newProxyInstance(
                        ZLinkInternalSpotNode.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalSpotNode.class},
                        (proxy, method, args) ->
                                switch (method.getName()) {
                                    case "routingId" -> NODE;
                                    case "actorLookup" -> null;
                                    case "createActor" -> {
                                        ((Message) args[2]).close();
                                        yield new ZLinkBackendActorRef(
                                                NODE, (String) args[0], (long) args[1]);
                                    }
                                    case "destroyActor" -> CompletableFuture.completedFuture(null);
                                    default -> {
                                        if (method.isDefault())
                                            yield java.lang.reflect.InvocationHandler.invokeDefault(
                                                    proxy, method, args);
                                        throw new AssertionError("Unexpected Spot call: " + method);
                                    }
                                });
    }

    private static final class LocalActorCreateTransport {
        final CompletableFuture<SubmittedCreate> submitted = new CompletableFuture<>();
        ZLinkActorCreationCoordinator target;
        final ZLinkInternalMeshNode node =
                (ZLinkInternalMeshNode)
                        Proxy.newProxyInstance(
                                ZLinkInternalMeshNode.class.getClassLoader(),
                                new Class<?>[] {ZLinkInternalMeshNode.class},
                                (proxy, method, args) ->
                                        switch (method.getName()) {
                                            case "status" ->
                                                    ActorPlacementFixture.status(
                                                            NODE, MeshNodeState.READY, 1);
                                            case "peers" -> List.of();
                                            case "actorCreateFailure" ->
                                                    java.lang.reflect.InvocationHandler.invokeDefault(
                                                            proxy, method, args);
                                            case "requestActorCreate" -> {
                                                assertEquals(NODE, args[0]);
                                                var intent = (ActorCreateIntent) args[1];
                                                var received =
                                                        new ActorCreateRequest(
                                                                NODE,
                                                                1,
                                                                intent.operationHigh(),
                                                                intent.operationLow(),
                                                                intent);
                                                var reply = target.create(received);
                                                submitted.complete(
                                                        new SubmittedCreate(received, reply));
                                                yield reply;
                                            }
                                            default ->
                                                    throw new AssertionError(
                                                            "Unexpected mesh call: " + method);
                                        });
    }

    private record SubmittedCreate(
            ActorCreateRequest request, CompletionStage<ActorCreateResponse> response) {}

    private static final class DelayedCommitStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate = new ZLinkInMemoryProviderLocationStore();
        final CompletableFuture<Void> commitStarted = new CompletableFuture<>();
        final CompletableFuture<Void> releaseCommit = new CompletableFuture<>();
        final CompletableFuture<Void> reservationWriteStarted = new CompletableFuture<>();
        final CompletableFuture<Void> releaseReservationWrite = new CompletableFuture<>();
        private final boolean delayReservationWrite;

        DelayedCommitStore() {
            this(false);
        }

        DelayedCommitStore(boolean delayReservationWrite) {
            this.delayReservationWrite = delayReservationWrite;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            if (request.mutations().stream()
                    .anyMatch(
                            mutation ->
                                    mutation instanceof ZLinkStorePut put
                                            && put.key()
                                                    .value()
                                                    .startsWith("creation-terminal\0"))) {
                commitStarted.complete(null);
                return releaseCommit.thenCompose(ignored -> delegate.write(request, cancellation));
            }
            if (delayReservationWrite
                    && request.mutations().stream()
                            .anyMatch(
                                    mutation ->
                                            mutation.key()
                                                    .value()
                                                    .startsWith(
                                                            "authority\0actor\0deadline-race-"))) {
                return delegate.write(request, cancellation)
                        .thenCompose(
                                result -> {
                                    reservationWriteStarted.complete(null);
                                    return releaseReservationWrite.thenApply(ignored -> result);
                                });
            }
            return delegate.write(request, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    private record Player(ZLinkActorContext context) implements ZLinkActor {}
}
