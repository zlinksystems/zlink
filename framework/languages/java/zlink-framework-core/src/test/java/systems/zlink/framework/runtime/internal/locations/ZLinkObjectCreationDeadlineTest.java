package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SubmitResult;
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
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.binding.ZLinkJavaDurableRequest;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.ActorCreateIntent;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.ActorCreateRequest;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.ActorCreateResponse;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;
import systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.testsupport.ZLinkTestRepeat.RepeatTest;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

final class ZLinkObjectCreationDeadlineTest {
    private static final RoutingId NODE = RoutingId.from("local-node");
    private static final RoutingId REMOTE = RoutingId.from("remote-node");
    private static final String ACTOR = "late-actor";

    @Test
    void rejectedRemoteSubmissionReleasesReservationForTheSameActorId() throws Exception {
        var store = new DelayedCommitStore();
        var repository = new ZLinkProviderLocationRepository(store);
        await(repository.claimOwnerLease("owner", Duration.ofHours(1)));
        await(
                repository.updateMeshNode(
                        ActorPlacementFixture.descriptor(REMOTE, 100),
                        ZLinkLocationWriteIntent.NEW_CLAIM));
        var mesh = new LocalActorCreateTransport();
        mesh.targetRid = REMOTE;
        mesh.requestFailure = new ZlinkSubmitException(SubmitResult.NOT_ADMITTED);
        var serializer = new ZLinkJsonMessageSerializer();
        var actors =
                new ZLinkActorRuntime(
                        spotNode(),
                        Map.of("player", PlayerFactory.class),
                        Duration.ofSeconds(5),
                        serializer);
        actors.setMeshName("mesh");
        try (var registry = new ZLinkServiceOperationRegistry();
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
            await(discovery.listPeers(ZLinkAutoConnectType.ROUTE_MESH, "mesh", null));

            for (int attempt = 1; attempt <= 2; attempt++) {
                var failed =
                        coordinator
                                .submit(
                                        "retryable-actor",
                                        "player",
                                        ZLinkMessage.of("create"),
                                        false,
                                        Duration.ofSeconds(5),
                                        null)
                                .toCompletableFuture();
                assertThrows(ExecutionException.class, () -> await(failed));
                assertEquals(attempt, mesh.submissionCount.get());
                assertInstanceOf(
                        ZLinkAuthorityMissing.class,
                        await(
                                repository.read(
                                        ZLinkAuthorityKeyCodec.actor("retryable-actor"),
                                        () -> false)));
            }
        } finally {
            await(actors.closeAsync());
        }
    }

    // Removed: #624 reserves at the target after dispatch, so an unknown requester submission
    // cannot prove a requester reservation was retained; target-owned reservation recovery is
    // covered in ZLinkTargetOwnedCreationContractTest.
    @Test
    void callbackResultAfterDeadlineIsDiscardedWhenFutureHandoffIsDelayed() throws Exception {
        var accepted = new Object();
        var callback =
                new CompletableFuture<Object>() {
                    @Override
                    public CompletableFuture<Object> toCompletableFuture() {
                        // Delay handing off the future until the application result is available.
                        join();
                        return this;
                    }
                };
        long deadline = System.currentTimeMillis() + 250;
        ZLinkExecutionSubmission.scheduleAfter(
                () -> callback.complete(accepted), 300, TimeUnit.MILLISECONDS);
        var result = ZLinkObjectCreationDeadline.runWithinDeadline(deadline, () -> callback);

        var error = assertThrows(ExecutionException.class, () -> await(result));
        assertEquals(
                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                assertInstanceOf(ZLinkFrameworkException.class, error.getCause()).kind());
        assertSame(accepted, await(callback));
    }

    @RepeatTest(20)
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
        var localSpot =
                new systems.zlink.framework.runtime.locations.ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(repository),
                        Duration.ofHours(1),
                        Duration.ofMinutes(10));
        var localLifecycle =
                new systems.zlink.framework.runtime.locations.ZLinkLocationLifecycle(localSpot);
        localSpot.start(NODE).toCompletableFuture().get(5, TimeUnit.SECONDS);
        var localOwner = localSpot.currentOwnerToken();
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                await(
                                repository.updateMeshNode(
                                        descriptorWithOwner(NODE, 100, localOwner),
                                        ZLinkLocationWriteIntent.NEW_CLAIM))
                        .status());
        actors.setLocationLifecycle(localLifecycle);
        try (var ignoredRuntime = localSpot;
                var ignoredLifecycle = localLifecycle;
                var registry =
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
                    coordinator.submit(
                            ACTOR, "player", ZLinkMessage.of("create"), false, timeout, null);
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

    @RepeatTest(20)
    void expiredCallerDeadlineBeforeReservationReplyDoesNotHandoff() throws Exception {
        // The deadline runs on the real clock. On a slow machine it can pass before the write
        // starts, which is not the case under test; a new attempt then gets more time.
        var timeout = Duration.ofMillis(200);
        while (!deadlineExpiredAfterReservationWrite(timeout)) {
            timeout = timeout.multipliedBy(2);
            assertTrue(timeout.compareTo(Duration.ofSeconds(4)) < 0, "the write never started");
        }
    }

    /** Returns false when the deadline passed before the reservation write started. */
    private static boolean deadlineExpiredAfterReservationWrite(Duration timeout) throws Exception {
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
        var localSpot =
                new systems.zlink.framework.runtime.locations.ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(repository),
                        Duration.ofHours(1),
                        Duration.ofMinutes(10));
        var localLifecycle =
                new systems.zlink.framework.runtime.locations.ZLinkLocationLifecycle(localSpot);
        localSpot.start(NODE).toCompletableFuture().get(5, TimeUnit.SECONDS);
        var localOwner = localSpot.currentOwnerToken();
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                await(
                                repository.updateMeshNode(
                                        descriptorWithOwner(NODE, 100, localOwner),
                                        ZLinkLocationWriteIntent.NEW_CLAIM))
                        .status());
        actors.setLocationLifecycle(localLifecycle);
        try (var ignoredRuntime = localSpot;
                var ignoredLifecycle = localLifecycle;
                var registry =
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
            var submitted =
                    coordinator
                            .submit(
                                    actorId,
                                    "player",
                                    ZLinkMessage.of("create"),
                                    false,
                                    timeout,
                                    null)
                            .toCompletableFuture();
            await(
                    CompletableFuture.anyOf(
                            store.reservationWriteStarted,
                            submitted.handle((result, failure) -> null)));
            boolean writeStarted = store.reservationWriteStarted.isDone();
            var callerFailure =
                    assertThrows(
                            ExecutionException.class, () -> submitted.get(5, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, callerFailure.getCause())
                            .kind());
            if (!writeStarted) return false;

            store.releaseReservationWrite.complete(null);
            await(mesh.submitted)
                    .response()
                    .toCompletableFuture()
                    .handle((ignored, err) -> null)
                    .get(5, TimeUnit.SECONDS);
            assertInstanceOf(
                    ZLinkAuthorityMissing.class,
                    await(repository.read(ZLinkAuthorityKeyCodec.actor(actorId), () -> false)));
            return true;
        } finally {
            store.releaseReservationWrite.complete(null);
            await(actors.closeAsync());
        }
    }

    @ParameterizedTest
    @EnumSource(TargetFailure.class)
    void targetFrameworkFailureDoesNotRecordApplicationOutcome(TargetFailure failure)
            throws Exception {
        var store = new DelayedCommitStore();
        store.releaseCommit.complete(null);
        var repository = new ZLinkProviderLocationRepository(store);
        await(repository.claimOwnerLease("owner", Duration.ofHours(1)));
        await(
                repository.updateMeshNode(
                        ActorPlacementFixture.descriptor(NODE, 100),
                        ZLinkLocationWriteIntent.NEW_CLAIM));
        var mesh = new LocalActorCreateTransport();
        mesh.targetFailure = failure;
        var serializer = new ZLinkJsonMessageSerializer();
        var actors =
                new ZLinkActorRuntime(
                        spotNode(),
                        Map.of("player", PlayerFactory.class),
                        Duration.ofSeconds(5),
                        serializer);
        actors.setMeshName("mesh");
        var admissions = new ZLinkActivationAdmission(1);
        var localSpot =
                new systems.zlink.framework.runtime.locations.ZLinkLocationRuntime(
                        ZLinkRegisteredLocationStores.fromUnified(repository),
                        Duration.ofHours(1),
                        Duration.ofMinutes(10));
        var localLifecycle =
                new systems.zlink.framework.runtime.locations.ZLinkLocationLifecycle(localSpot);
        localSpot.start(NODE).toCompletableFuture().get(5, TimeUnit.SECONDS);
        var localOwner = localSpot.currentOwnerToken();
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                await(
                                repository.updateMeshNode(
                                        descriptorWithOwner(NODE, 100, localOwner),
                                        ZLinkLocationWriteIntent.NEW_CLAIM))
                        .status());
        actors.setLocationLifecycle(localLifecycle);
        try (var ignoredRuntime = localSpot;
                var ignoredLifecycle = localLifecycle;
                var held =
                        failure == TargetFailure.ACTIVATION_ADMISSION
                                ? admissions.acquire("held activation")
                                : null;
                var registry = new ZLinkServiceOperationRegistry();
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
                            admissions,
                            stableType -> failure != TargetFailure.ENTRY_SPOT);
            mesh.target = coordinator;
            await(discovery.listPeers(ZLinkAutoConnectType.ROUTE_MESH, "mesh", null));

            coordinator.submit(
                    ACTOR, "player", ZLinkMessage.of("create"), false, Duration.ofSeconds(5), null);
            var submitted = await(mesh.submitted);
            var request = submitted.request();
            var operation =
                    new ZLinkCreationOperationIdentity(
                            request.sourceNodeRid(), request.sourceNodeGeneration(),
                            request.operationHigh(), request.operationLow());
            if (failure == TargetFailure.RESERVATION_ID) {
                var terminal =
                        new ZLinkServiceM6BWireCodec()
                                .decodeCreationOperationTerminal(
                                        await(submitted.response()).terminalEnvelope(),
                                        "mesh",
                                        NODE);
                assertEquals(
                        zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode
                                .FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE,
                        terminal.failureCode());
                assertInstanceOf(
                        ZLinkAuthorityMissing.class,
                        await(repository.read(ZLinkAuthorityKeyCodec.actor(ACTOR), () -> false)));
            } else {
                var terminal =
                        new ZLinkServiceM6BWireCodec()
                                .decodeCreationOperationTerminal(
                                        await(submitted.response()).terminalEnvelope(),
                                        "mesh",
                                        NODE);
                int[] expected =
                        failure == TargetFailure.DEADLINE
                                ? ZLinkRequestFailureMapping.outgoing(
                                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED)
                                : ZLinkRequestFailureMapping.outgoing(
                                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                                        zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode
                                                .FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE);
                assertEquals(expected[0], terminal.terminalResult());
                assertEquals(expected[1], terminal.failureCode());
                assertInstanceOf(
                        ZLinkAuthorityMissing.class,
                        await(repository.read(ZLinkAuthorityKeyCodec.actor(ACTOR), () -> false)));
            }
            assertInstanceOf(
                    ZLinkCreationTerminalMissing.class,
                    await(repository.readCreationTerminal(operation, () -> false)));
        } finally {
            await(actors.closeAsync());
        }
    }

    private static ZLinkMeshNodeDescriptor descriptorWithOwner(
            RoutingId rid, int weight, ZLinkLocationOwnerToken owner) {
        var base = ActorPlacementFixture.descriptor(rid, weight);
        return new ZLinkMeshNodeDescriptor(
                base.meshName(),
                base.rid(),
                base.lifecycleGeneration(),
                base.descriptorRevision(),
                base.endpoint(),
                base.channelWeights(),
                base.applicationVersion(),
                base.objectCapabilities(),
                base.objectRole(),
                base.entrySpotId(),
                base.placementWeight(),
                base.capacity(),
                base.activationConcurrency(),
                base.maintenanceWave(),
                base.state(),
                base.securityIdentity(),
                owner.ownerId(),
                owner.leaseGeneration(),
                base.updatedAt());
    }

    private enum TargetFailure {
        ENTRY_SPOT,
        ACTIVATION_ADMISSION,
        DEADLINE,
        RESERVATION_ID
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
        final AtomicLong submissionCount = new AtomicLong();
        Throwable requestFailure;
        RoutingId targetRid = NODE;
        ZLinkActorCreationCoordinator target;
        TargetFailure targetFailure;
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
                                            case "isServing" -> true;
                                            case "localEntrySpotId" ->
                                                    java.util.Optional.of(
                                                            "entry-00000000-0000-4000-8000-000000000001");
                                            case "peers" ->
                                                    targetRid.equals(NODE)
                                                            ? List.of()
                                                            : List.of(
                                                                    ActorPlacementFixture.peer(
                                                                            targetRid,
                                                                            MeshPeerState.ADMITTED,
                                                                            1));
                                            case "actorCreateFailure" ->
                                                    java.lang.reflect.InvocationHandler
                                                            .invokeDefault(proxy, method, args);
                                            case "requestActorCreate" -> {
                                                submissionCount.incrementAndGet();
                                                if (requestFailure != null) {
                                                    var rejected =
                                                            ZLinkServiceOperationRegistry
                                                                    .<ActorCreateResponse>
                                                                            prepareOperation(
                                                                                    ZLinkServiceOperationIds
                                                                                            .next());
                                                    assertTrue(rejected.tryMarkSubmissionStarted());
                                                    if (requestFailure
                                                            instanceof ZlinkSubmitException)
                                                        rejected.markSubmissionRejected();
                                                    rejected.completeExceptionally(requestFailure);
                                                    yield rejected;
                                                }
                                                assertEquals(targetRid, args[0]);
                                                var intent = (ActorCreateIntent) args[1];
                                                if (targetFailure != null) {
                                                    intent = overrideIntent(intent, targetFailure);
                                                }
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
                                            default -> {
                                                if (method.isDefault()) {
                                                    yield java.lang.reflect.InvocationHandler
                                                            .invokeDefault(proxy, method, args);
                                                }
                                                throw new AssertionError(
                                                        "Unexpected mesh call: " + method);
                                            }
                                        });
    }

    private static ActorCreateIntent overrideIntent(
            ActorCreateIntent intent, TargetFailure failure) {
        long targetGeneration =
                failure == TargetFailure.RESERVATION_ID
                        ? intent.targetNodeGeneration() + 1
                        : intent.targetNodeGeneration();
        return new ActorCreateIntent(
                intent.actorId(),
                intent.stableType(),
                intent.targetNodeRid(),
                targetGeneration,
                intent.payload(),
                intent.operationHigh(),
                intent.operationLow(),
                failure == TargetFailure.DEADLINE
                        ? System.currentTimeMillis() - 1
                        : intent.deadlineUnixMs());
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
