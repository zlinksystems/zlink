package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkObjectCapability;
import systems.zlink.framework.locations.ZLinkObjectMaintenancePolicyKind;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinatorTestAccess;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityExpectation;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityPut;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityWriteResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectCommitResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservationRequest;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReserved;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;

import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Shared relocation settlement harness: a source and a target state machine over one in-memory
 * Location Store.
 */
final class ZLinkRelocationSettlementFixture {
    static final java.time.Instant STAGE_DEADLINE = java.time.Instant.parse("2100-01-01T00:00:00Z");
    static final ZLinkStoreCancellation OPEN = () -> false;

    private ZLinkRelocationSettlementFixture() {}

    static final class Fixture {
        final AtomicReference<ZLinkAuthoritySnapshot> authorityRead = new AtomicReference<>();

        /** Every Location Store call the source and target machines made. */
        final AtomicInteger storeCalls = new AtomicInteger();

        /** While set, authority reads of the unit stay pending until it completes. */
        volatile CompletableFuture<Void> heldReads;

        Function<ZLinkStoreCancellation, CompletionStage<ZLinkAuthorityReadResult>> readAuthority;

        /** While set, authority reads of the unit fail. */
        final AtomicBoolean failReads = new AtomicBoolean();

        final RoutingId sourceRid = RoutingId.from("source-node");
        final RoutingId targetRid = RoutingId.from("target-node");
        final ZLinkInMemoryLocationRepository locations = new ZLinkInMemoryLocationRepository();
        final AtomicInteger commits = new AtomicInteger();
        final AtomicBoolean connected = new AtomicBoolean(true);
        final java.util.concurrent.atomic.AtomicLong routeGeneration =
                new java.util.concurrent.atomic.AtomicLong(1);
        final AtomicBoolean silentlyDrop = new AtomicBoolean();
        final java.util.concurrent.BlockingQueue<Runnable> management =
                new java.util.concurrent.LinkedBlockingQueue<>();
        final AtomicBoolean dropCutover = new AtomicBoolean();
        final AtomicReference<java.util.function.Predicate<WireRecord>> dropData =
                new AtomicReference<>(record -> false);
        final List<List<byte[]>> data = new CopyOnWriteArrayList<>();
        final AtomicReference<byte[]> cutover = new AtomicReference<>();
        final AtomicReference<Runnable> cutoverWarning = new AtomicReference<>();
        final RecordingEndpoint endpoint = new RecordingEndpoint();
        final ZLinkLocationOwnerToken sourceOwner;
        final ZLinkLocationOwnerToken targetOwner;
        final String authorityKey;
        final ZLinkSpotRetireControl.StageRequest request;
        final ZLinkCanonicalRelocationStateMachine source;
        final ZLinkCanonicalRelocationStateMachine target;

        Function<
                        Supplier<CompletionStage<ZLinkAuthorityWriteResult>>,
                        CompletionStage<ZLinkAuthorityWriteResult>>
                preserveWrite = Supplier::get;

        final AtomicBoolean ambiguousCommit = new AtomicBoolean();
        final CompletableFuture<Void> reconciliationEntered = new CompletableFuture<>();
        final CompletableFuture<Void> reconciliationRelease = new CompletableFuture<>();
        CompletableFuture<Void> stateDelivery = CompletableFuture.completedFuture(null);
        final CompletableFuture<Void> stateEntered = new CompletableFuture<>();
        final AtomicInteger failedReplies = new AtomicInteger();
        final AtomicLong targetAttemptGeneration = new AtomicLong();
        final List<Integer> failedFailureCodes = new CopyOnWriteArrayList<>();
        CompletableFuture<Void> prepareCompletion = CompletableFuture.completedFuture(null);
        final CompletableFuture<CompletionStage<?>> prepareEntered = new CompletableFuture<>();
        volatile boolean honorPrepareCancellation;
        final AtomicReference<ZLinkStoreCancellation> targetStoreCancellation =
                new AtomicReference<>();

        private void releaseOnCancellation(
                ZLinkStoreCancellation cancellation, CompletableFuture<Void> release) {
            if (cancellation.isCancellationRequested()) {
                release.complete(null);
                return;
            }
            CompletableFuture.delayedExecutor(5, TimeUnit.MILLISECONDS)
                    .execute(() -> releaseOnCancellation(cancellation, release));
        }

        Fixture() {
            this(false, null);
        }

        Fixture(boolean manualManagement) {
            this(manualManagement, null);
        }

        Fixture(boolean manualManagement, ZLinkDispatchErrorReporter dispatchErrors) {
            this(manualManagement, dispatchErrors, InstantSource.system());
        }

        Fixture(
                boolean manualManagement,
                ZLinkDispatchErrorReporter dispatchErrors,
                InstantSource sourceClock) {
            String actorId = "actor-settlement";
            authorityKey = ZLinkAuthorityKeyCodec.actor(actorId);
            sourceOwner = owner("source-owner");
            targetOwner = owner("target-owner");
            locations
                    .updateMeshNode(
                            descriptor(sourceRid, 11, sourceOwner, "source-entry"),
                            ZLinkLocationWriteIntent.NEW_CLAIM)
                    .toCompletableFuture()
                    .join();
            locations
                    .updateMeshNode(
                            descriptor(targetRid, 12, targetOwner, "target-entry"),
                            ZLinkLocationWriteIntent.NEW_CLAIM)
                    .toCompletableFuture()
                    .join();
            byte[] sourceAuthority =
                    new ZLinkActorAuthorityPayloadCodec()
                            .encode(
                                    ZLinkActorAuthorityPayloadCodec.State.READY,
                                    "actor-type",
                                    actorId,
                                    "source-entry",
                                    1,
                                    1,
                                    sourceOwner.ownerId(),
                                    sourceOwner.leaseGeneration(),
                                    "mesh",
                                    sourceRid,
                                    11);
            var reservation =
                    assertInstanceOf(
                                    ZLinkObjectReserved.class,
                                    locations
                                            .reserve(
                                                    new ZLinkObjectReservationRequest(
                                                            ZLinkPlacementObjectKind.ACTOR,
                                                            authorityKey,
                                                            "actor-type",
                                                            systems.zlink.framework.testing
                                                                    .ZLinkTestCreationOperations
                                                                    .next(),
                                                            new ZLinkMeshNodeDescriptorKey(
                                                                    "mesh", sourceRid),
                                                            11,
                                                            sourceOwner,
                                                            sourceAuthority,
                                                            ZLinkPlacementCapacityBundle.actor(1)),
                                                    OPEN)
                                            .toCompletableFuture()
                                            .join())
                            .reservation();
            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    locations
                            .commit(reservation, sourceAuthority, OPEN)
                            .toCompletableFuture()
                            .join());
            ZLinkAuthoritySnapshot snapshot = authority();
            var releasedLeases =
                    java.util.concurrent.ConcurrentHashMap.<ZLinkLocationOwnerToken>newKeySet();
            ZLinkLocationRepository observed =
                    (ZLinkLocationRepository)
                            Proxy.newProxyInstance(
                                    ZLinkLocationRepository.class.getClassLoader(),
                                    new Class<?>[] {ZLinkLocationRepository.class},
                                    (proxy, method, args) -> {
                                        storeCalls.incrementAndGet();
                                        if (method.getName().equals("releaseOwnerLease")
                                                && args[0] instanceof ZLinkLocationOwnerToken t) {
                                            releasedLeases.add(t);
                                        }
                                        if (method.getName().equals("read")
                                                && readAuthority != null
                                                && authorityKey.equals(args[0])) {
                                            return readAuthority.apply(
                                                    (ZLinkStoreCancellation) args[1]);
                                        }
                                        if (method.getName().equals("read")
                                                && heldReads != null
                                                && authorityKey.equals(args[0]))
                                            return heldReads.thenCompose(
                                                    ignored -> locations.read(authorityKey, OPEN));
                                        if (method.getName().equals("read")
                                                && failReads.get()
                                                && authorityKey.equals(args[0]))
                                            return CompletableFuture.failedFuture(
                                                    new IllegalStateException("Store unavailable"));
                                        if (method.getName().equals("read")
                                                && authorityRead.get() != null
                                                && authorityKey.equals(args[0]))
                                            return CompletableFuture.completedFuture(
                                                    authorityRead.get());
                                        if (ZLinkAggregateRelocationCoordinatorTestAccess
                                                        .isStandaloneAbort(method, args)
                                                && authorityKey.equals(args[0])) {
                                            return preserveWrite.apply(
                                                    () ->
                                                            locations.compareExchange(
                                                                    authorityKey,
                                                                    (ZLinkAuthorityExpectation)
                                                                            args[1],
                                                                    (ZLinkAuthorityPut) args[2],
                                                                    (ZLinkStoreCancellation)
                                                                            args[3]));
                                        }
                                        if (ZLinkAggregateRelocationCoordinatorTestAccess
                                                .isStandalonePrepare(method, args)) {
                                            for (Object argument : args) {
                                                if (argument
                                                        instanceof
                                                        ZLinkStoreCancellation cancellation) {
                                                    targetStoreCancellation.set(cancellation);
                                                    if (honorPrepareCancellation) {
                                                        releaseOnCancellation(
                                                                cancellation, prepareCompletion);
                                                    }
                                                }
                                            }
                                            var write =
                                                    prepareCompletion.thenCompose(
                                                            ignored -> {
                                                                try {
                                                                    return (CompletionStage<?>)
                                                                            method.invoke(
                                                                                    locations,
                                                                                    args);
                                                                } catch (
                                                                        ReflectiveOperationException
                                                                                failure) {
                                                                    return CompletableFuture
                                                                            .failedFuture(failure);
                                                                }
                                                            });
                                            prepareEntered.complete(write);
                                            return write;
                                        }
                                        if (ZLinkAggregateRelocationCoordinatorTestAccess
                                                .isStandaloneCommit(method, args)) {
                                            commits.incrementAndGet();
                                            if (ambiguousCommit.get()) {
                                                return ((CompletionStage<?>)
                                                                method.invoke(locations, args))
                                                        .thenCompose(
                                                                ignored ->
                                                                        CompletableFuture
                                                                                .failedFuture(
                                                                                        new IllegalStateException(
                                                                                                "CAS response"
                                                                                                        + " lost")));
                                            }
                                        }
                                        if (method.getName().equals("read")
                                                && authorityKey.equals(args[0])
                                                && ambiguousCommit.get()
                                                && commits.get() != 0
                                                && reconciliationEntered.complete(null)) {
                                            for (Object argument : args) {
                                                if (argument
                                                        instanceof
                                                        ZLinkStoreCancellation cancellation) {
                                                    targetStoreCancellation.set(cancellation);
                                                    if (honorPrepareCancellation) {
                                                        releaseOnCancellation(
                                                                cancellation,
                                                                reconciliationRelease);
                                                    }
                                                }
                                            }
                                            return reconciliationRelease.thenCompose(
                                                    ignored -> locations.read(authorityKey, OPEN));
                                        }
                                        try {
                                            return method.invoke(locations, args);
                                        } catch (InvocationTargetException failure) {
                                            throw failure.getCause();
                                        }
                                    });
            byte[] targetAuthority =
                    new ZLinkActorAuthorityPayloadCodec()
                            .encode(
                                    ZLinkActorAuthorityPayloadCodec.State.READY,
                                    "actor-type",
                                    actorId,
                                    "target-entry",
                                    12,
                                    1,
                                    targetOwner.ownerId(),
                                    targetOwner.leaseGeneration(),
                                    "mesh",
                                    targetRid,
                                    12);
            var coordinator =
                    new ZLinkAggregateRelocationCoordinator(
                            observed,
                            token ->
                                    !releasedLeases.contains(token)
                                            && !(locations
                                                            .readOwnerLease(token.ownerId(), OPEN)
                                                            .toCompletableFuture()
                                                            .join()
                                                    instanceof
                                                    systems.zlink.framework.runtime.internal
                                                            .locations.ZLinkOwnerLeaseMissing));
            UUID relocationId = UUID.randomUUID();
            ZLinkSealedActorInventoryFixture.seal(
                    coordinator, relocationId, authorityKey, snapshot, targetAuthority, OPEN);
            byte[] root =
                    ZLinkCanonicalActorRelocationEnvelope.encode(
                            relocationId,
                            actorId,
                            snapshot.objectGeneration(),
                            snapshot.authorityOwnerGeneration(),
                            true,
                            new byte[] {1},
                            List.of());
            request =
                    new ZLinkSpotRetireControl.StageRequest(
                            new ZLinkSpotRetireControl.Fence(relocationId, 1),
                            sourceRid,
                            11,
                            sourceOwner.ownerId(),
                            sourceOwner.leaseGeneration(),
                            targetRid,
                            12,
                            targetOwner.ownerId(),
                            targetOwner.leaseGeneration(),
                            "mesh",
                            "target-entry",
                            "actor-type",
                            false,
                            true,
                            ZLinkRelocationStreamFixture.receive(root),
                            List.of(
                                    new ZLinkSpotRetireControl.ParticipantFence(
                                            authorityKey,
                                            ZLinkPlacementObjectKind.ACTOR.value(),
                                            actorId,
                                            "actor-type",
                                            true,
                                            snapshot.objectGeneration(),
                                            snapshot.authorityOwnerGeneration())),
                            List.of());
            var options =
                    new ZLinkRelocationPayloadTransfer.Options(
                            262_144L,
                            16_777_216L,
                            0L,
                            Duration.ofMillis(50),
                            Duration.ofMillis(100));
            AtomicReference<ZLinkCanonicalRelocationStateMachine> sourceRef =
                    new AtomicReference<>();
            AtomicReference<ZLinkCanonicalRelocationStateMachine> targetRef =
                    new AtomicReference<>();
            source =
                    new ZLinkCanonicalRelocationStateMachine(
                            node(sourceRid, 11, targetRef, true),
                            "mesh",
                            "source-entry",
                            observed,
                            coordinator,
                            new RecordingEndpoint(),
                            (deadline, cleanup) -> {},
                            options,
                            System::nanoTime,
                            (delay, task) -> {
                                if (manualManagement) management.add(task);
                                else
                                    CompletableFuture.delayedExecutor(
                                                    delay.toMillis(), TimeUnit.MILLISECONDS)
                                            .execute(task);
                            },
                            () -> false,
                            null,
                            sourceClock);
            target =
                    new ZLinkCanonicalRelocationStateMachine(
                            node(targetRid, 12, sourceRef, false),
                            "mesh",
                            "target-entry",
                            observed,
                            coordinator,
                            endpoint,
                            (deadline, cleanup) -> {},
                            options,
                            System::nanoTime,
                            (delay, task) -> {
                                if (delay.equals(options.cutoverWaitTimeout())) {
                                    cutoverWarning.set(task);
                                } else if (manualManagement) {
                                    management.add(task);
                                } else {
                                    CompletableFuture.delayedExecutor(
                                                    delay.toMillis(), TimeUnit.MILLISECONDS)
                                            .execute(task);
                                }
                            },
                            dispatchErrors);
            sourceRef.set(source);
            targetRef.set(target);
        }

        void nextManagementTurn(CompletableFuture<?> settlement) throws Exception {
            // Store confirmation can finish settlement without scheduling another turn.
            settlement.whenComplete((ignored, failure) -> management.add(() -> {}));
            var turn = management.poll(3, TimeUnit.SECONDS);
            assertNotNull(turn, "source must schedule its authority observation");
            turn.run();
        }

        void stage() {
            startStage().join();
        }

        CompletableFuture<Void> startStage() {
            return source.stage(targetRid, request, Duration.ofSeconds(2), STAGE_DEADLINE)
                    .toCompletableFuture();
        }

        ZLinkFrameworkRuntime startTargetHost() throws Exception {
            var options = new DefaultZLinkFrameworkOptions();
            options.addLocationStore(new ZLinkInMemoryLocationRepository());
            var mesh =
                    options.addRouteMesh("shutdown-target")
                            .listen("inproc://shutdown-target-" + UUID.randomUUID());
            mesh.channelName("shutdown-target").server();
            mesh.objects().server();
            var runtime =
                    ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                            options,
                            new systems.zlink.framework.runtime.binding
                                    .ZLinkJavaBackendAdapterFactory(),
                            systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator
                                    .reflection(),
                            null,
                            new ZLinkFrameworkRuntimeTestAccess.Construction()
                                    .relocationStateMachines(List.of(target)));
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);
            runtime.setMessageFlowModeAsync(ZLinkMessageFlowLogMode.NORMAL).join();
            Object bridge = ZLinkFrameworkRuntimeTestAccess.spotRetire(runtime);
            assertNotNull(bridge);
            return runtime;
        }

        void relay(WireRecord... records) {
            for (WireRecord record : records) {
                source.relay(targetRid, request.fence(), record, Duration.ofSeconds(2))
                        .toCompletableFuture()
                        .handle((ignored, failure) -> null)
                        .join();
            }
        }

        void stageAndRelay(WireRecord... records) {
            stage();
            relay(records);
        }

        void publish() {
            source.publish(targetRid, request.fence(), Duration.ofSeconds(2))
                    .toCompletableFuture()
                    .join();
        }

        void applyDataToTarget(List<byte[]> frames) {
            ZLinkCanonicalRelocationProtocolTest.deliverControl(target, sourceRid, frames)
                    .toCompletableFuture()
                    .join();
        }

        void applyToTarget(int command, byte[] encoded) {
            ZLinkCanonicalRelocationProtocolTest.applyControl(target, sourceRid, command, encoded)
                    .toCompletableFuture()
                    .handle((ignored, failure) -> null)
                    .join();
        }

        ZLinkAuthoritySnapshot authority() {
            return assertInstanceOf(
                    ZLinkAuthoritySnapshot.class,
                    locations.read(authorityKey, OPEN).toCompletableFuture().join());
        }

        private ZLinkLocationOwnerToken owner(String ownerId) {
            return assertInstanceOf(
                            ZLinkOwnerLeaseClaimed.class,
                            locations
                                    .claimOwnerLease(ownerId, Duration.ofMinutes(5))
                                    .toCompletableFuture()
                                    .join())
                    .token();
        }

        private ZLinkInternalMeshNode node(
                RoutingId localRid,
                long generation,
                AtomicReference<ZLinkCanonicalRelocationStateMachine> peer,
                boolean sourceSide) {
            MeshNodeStatus status =
                    new MeshNodeStatus(
                            MeshNodeState.READY,
                            localRid,
                            "mesh",
                            "",
                            generation,
                            1,
                            0,
                            1,
                            1,
                            0,
                            0,
                            0,
                            0,
                            0,
                            0);
            return (ZLinkInternalMeshNode)
                    Proxy.newProxyInstance(
                            ZLinkInternalMeshNode.class.getClassLoader(),
                            new Class<?>[] {ZLinkInternalMeshNode.class},
                            (proxy, method, args) ->
                                    switch (method.getName()) {
                                        case "status" -> status;
                                        case "isPeerTransportConnected" -> connected.get();
                                        case "observePeerRoute" ->
                                                new ZLinkInternalMeshNode.PeerRouteObservation(
                                                        routeGeneration.get(), connected.get());
                                        case "onStateChanged", "onPeerStateChanged" -> {
                                            ((Runnable)
                                                            args[
                                                                    method.getName()
                                                                                    .equals(
                                                                                            "onPeerStateChanged")
                                                                            ? 1
                                                                            : 0])
                                                    .run();
                                            yield (AutoCloseable) () -> {};
                                        }
                                        case "requestCanonicalRelocationPrepare" -> {
                                            byte[] encoded =
                                                    ZLinkCanonicalRelocationProtocolTest
                                                            .prepareHead(args[1]);
                                            targetAttemptGeneration.set(
                                                    ZLinkCanonicalRelocationProtocolTest
                                                            .decodePrepare(encoded)
                                                            .targetAttemptGeneration());
                                            var reply =
                                                    ZLinkCanonicalRelocationProtocolTest
                                                            .applyControl(
                                                                    peer.get(),
                                                                    localRid,
                                                                    1L,
                                                                    ZLinkCanonicalRelocationProtocolTest
                                                                            .command(encoded),
                                                                    encoded);
                                            ((CompletableFuture<Void>) args[3]).complete(null);
                                            yield reply.thenApply(
                                                    encodedReply -> {
                                                        if (ZLinkCanonicalRelocationProtocolTest
                                                                        .command(encodedReply)
                                                                == ServiceRecord
                                                                        .RELOCATION_FAILED_FIELD_NUMBER) {
                                                            failedReplies.incrementAndGet();
                                                            failedFailureCodes.add(
                                                                    ZLinkCanonicalRelocationProtocolTest
                                                                            .decodeFailed(
                                                                                    encodedReply)
                                                                            .failureCode());
                                                        }
                                                        return ZLinkCanonicalRelocationProtocolTest
                                                                .replyRecord(encodedReply);
                                                    });
                                        }
                                        case "sendCanonicalRelocationControl" -> {
                                            var frames =
                                                    ZLinkCanonicalRelocationProtocolTest.wireFrames(
                                                            args);
                                            byte[] encoded = frames.getFirst();
                                            int command =
                                                    ZLinkCanonicalRelocationProtocolTest.command(
                                                            encoded);
                                            if (!sourceSide
                                                    && command
                                                            == ServiceRecord
                                                                    .RELOCATION_FAILED_FIELD_NUMBER) {
                                                failedReplies.incrementAndGet();
                                            }
                                            if (sourceSide
                                                    && command
                                                            == ServiceRecord
                                                                    .RELOCATION_STATE_FIELD_NUMBER) {
                                                stateEntered.complete(null);
                                                yield stateDelivery.thenCompose(
                                                        ignored ->
                                                                ZLinkCanonicalRelocationProtocolTest
                                                                        .deliverControl(
                                                                                peer.get(),
                                                                                localRid,
                                                                                frames));
                                            }
                                            if (sourceSide
                                                    && command
                                                            == ServiceRecord
                                                                    .RELOCATION_DATA_FIELD_NUMBER) {
                                                data.add(frames);
                                                WireRecord record =
                                                        ZLinkCanonicalRelocationProtocolTest
                                                                .decodeData(frames)
                                                                .frozen();
                                                if (dropData.get().test(record)) {
                                                    if (silentlyDrop.get())
                                                        yield CompletableFuture.completedFuture(
                                                                null);
                                                    yield CompletableFuture.failedFuture(
                                                            new IllegalStateException(
                                                                    "DATA lost with the"
                                                                            + " connection"));
                                                }
                                            }
                                            if (sourceSide
                                                    && command
                                                            == ServiceRecord
                                                                    .RELOCATION_CUTOVER_FIELD_NUMBER) {
                                                cutover.set(encoded);
                                                if (dropCutover.get()) {
                                                    if (silentlyDrop.get())
                                                        yield CompletableFuture.completedFuture(
                                                                null);
                                                    yield CompletableFuture.failedFuture(
                                                            new IllegalStateException(
                                                                    "CUTOVER lost with the"
                                                                            + " connection"));
                                                }
                                            }
                                            yield ZLinkCanonicalRelocationProtocolTest
                                                    .deliverControl(peer.get(), localRid, frames);
                                        }
                                        case "awaitPendingCanonicalPrepareReplies" ->
                                                CompletableFuture.completedFuture(null);
                                        default ->
                                                throw new UnsupportedOperationException(
                                                        method.getName());
                                    });
        }

        private static ZLinkMeshNodeDescriptor descriptor(
                RoutingId rid, long generation, ZLinkLocationOwnerToken owner, String entrySpotId) {
            return new ZLinkMeshNodeDescriptor(
                    "mesh",
                    rid,
                    generation,
                    1,
                    "tcp://127.0.0.1:" + (7_000 + generation),
                    Map.of(),
                    1,
                    List.of(
                            new ZLinkObjectCapability(
                                    ZLinkPlacementObjectKind.ACTOR,
                                    "actor-type",
                                    ZLinkObjectMaintenancePolicyKind.SNAPSHOT,
                                    true,
                                    0)),
                    ZLinkMeshNodeObjectRole.SERVER,
                    Optional.of(entrySpotId),
                    100,
                    new ZLinkPlacementCapacity(
                            new ZLinkCapacityUsage(0, 0, 8),
                            new ZLinkCapacityUsage(0, 0, 0),
                            List.of()),
                    new ZLinkActivationConcurrency(0, 32),
                    Optional.empty(),
                    ZLinkFrameworkRuntimeState.SERVING,
                    "security",
                    owner.ownerId(),
                    owner.leaseGeneration(),
                    Instant.now());
        }
    }

    static final class RecordingEndpoint implements ZLinkSpotRetireControl.TargetEndpoint {
        final AtomicInteger aborted = new AtomicInteger();
        final AtomicInteger abortedBeforeInstalled = new AtomicInteger();
        final CompletableFuture<Void> stageEntered = new CompletableFuture<>();
        CompletableFuture<Void> stageCompletion = CompletableFuture.completedFuture(null);
        boolean installed;
        final AtomicInteger published = new AtomicInteger();
        final CompletableFuture<Void> abortedEvent = new CompletableFuture<>();
        final CompletableFuture<Void> publishedEvent = new CompletableFuture<>();
        CompletableFuture<Void> relayCompletion = CompletableFuture.completedFuture(null);
        private final List<WireRecord> relayed = new CopyOnWriteArrayList<>();

        /** While set, relayed records get the check of the production endpoint. */
        final AtomicBoolean checkRelayed = new AtomicBoolean();

        List<WireRecord> relayed() {
            return new ArrayList<>(relayed);
        }

        @Override
        public CompletionStage<Void> stage(ZLinkSpotRetireControl.StageRequest request) {
            stageEntered.complete(null);
            return stageCompletion.thenRun(() -> installed = true);
        }

        @Override
        public void requireReplayable(
                ZLinkCanonicalRelocationProtocol.ObjectFence unit, WireRecord frozenRecord) {
            if (checkRelayed.get())
                ZLinkAcceptedJournalReplayer.requireRelayReplayable(unit, frozenRecord);
        }

        @Override
        public CompletionStage<Void> stageRelayedRecord(
                ZLinkSpotRetireControl.StageRequest request, WireRecord frozenRecord) {
            relayed.add(frozenRecord);
            return relayCompletion;
        }

        @Override
        public ZLinkTargetRelocationReplies prepareCompletions(
                ZLinkSpotRetireControl.StageRequest request,
                List<WireRecord> verifiedBatch,
                java.util.function.Consumer<Runnable> resubmit) {
            return ZLinkSpotRuntimeTestAccess.noAcceptedRelocationRequests(request, resubmit);
        }

        @Override
        public CompletionStage<Void> publish(
                ZLinkSpotRetireControl.StageRequest request,
                ZLinkTargetRelocationReplies completions) {
            published.incrementAndGet();
            publishedEvent.complete(null);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> abort(ZLinkSpotRetireControl.StageRequest request) {
            if (!installed) {
                abortedBeforeInstalled.incrementAndGet();
                return CompletableFuture.failedFuture(
                        new IllegalStateException("target stage is unavailable"));
            }
            installed = false;
            aborted.incrementAndGet();
            abortedEvent.complete(null);
            return CompletableFuture.completedFuture(null);
        }
    }
}
