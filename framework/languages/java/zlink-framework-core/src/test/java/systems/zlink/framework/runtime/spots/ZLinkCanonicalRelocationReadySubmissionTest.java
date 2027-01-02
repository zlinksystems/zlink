package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture.authoritySnapshot;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST_VALUE;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkObjectCapability;
import systems.zlink.framework.locations.ZLinkObjectMaintenancePolicyKind;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinatorTestAccess;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectCommitResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservationRequest;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReserved;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocation;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocationState;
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
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkCanonicalRelocationReadySubmissionTest {
    private final CompletableFuture<byte[]> rejectedReady = new CompletableFuture<>();
    private final java.util.List<
                    systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry>
            requestOwners = new java.util.ArrayList<>();

    @org.junit.jupiter.api.AfterEach
    void closeRequestOwners() {
        requestOwners.forEach(
                systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry
                        ::close);
    }

    private systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry
            requestOwner() {
        var owner =
                new systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry(
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.SHUTTING_DOWN, "test backend closed"),
                        () ->
                                new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                                        "test request deadline"));
        requestOwners.add(owner);
        return owner;
    }

    private static final java.time.Instant STAGE_DEADLINE =
            java.time.Instant.parse("2100-01-01T00:00:00Z");
    private static final ZLinkStoreCancellation OPEN = () -> false;

    @Test
    void restoreKeepsThePreparedResultUntilSourceSettlement() throws Exception {
        exerciseReadySubmission(false, true);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void readySubmissionFailureRetainsStageAndExactPrepareRetriesReady(boolean corruptCommit)
            throws Exception {
        exerciseReadySubmission(corruptCommit, false);
    }

    private void exerciseReadySubmission(boolean corruptCommit, boolean preserve) throws Exception {
        RoutingId sourceRid = RoutingId.from("source-node");
        RoutingId targetRid = RoutingId.from("target-node");
        String actorId = "actor-ready-race";
        String authorityKey = ZLinkAuthorityKeyCodec.actor(actorId);
        ZLinkInMemoryLocationRepository locations = new ZLinkInMemoryLocationRepository();
        ZLinkLocationOwnerToken sourceOwner = owner(locations, "source-owner");
        ZLinkLocationOwnerToken targetOwner = owner(locations, "target-owner");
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
        byte[] sourceAuthority = actorAuthority(actorId, sourceRid, sourceOwner).payload();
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
                                                                .ZLinkTestCreationOperations.next(),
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
                locations.commit(reservation, sourceAuthority, OPEN).toCompletableFuture().join());
        ZLinkAuthoritySnapshot sourceSnapshot =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        locations.read(authorityKey, OPEN).toCompletableFuture().join());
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

        AtomicInteger commits = new AtomicInteger();
        AtomicInteger authorityAborts = new AtomicInteger();
        CompletableFuture<Void> preserveStarted = new CompletableFuture<>();
        CompletableFuture<Void> allowPreserve = new CompletableFuture<>();
        ZLinkLocationRepository observedLocations =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if (ZLinkAggregateRelocationCoordinatorTestAccess
                                            .isStandaloneCommit(method, args)) {
                                        if (commits.incrementAndGet() == 1 && corruptCommit) {
                                            return CompletableFuture.failedFuture(
                                                    new ZLinkFrameworkException(
                                                            ZLinkFrameworkErrorKind.DATA_LOST,
                                                            "Location Store capacity record is"
                                                                    + " inconsistent"));
                                        }
                                    } else if (ZLinkAggregateRelocationCoordinatorTestAccess
                                            .isStandaloneAbort(method, args)) {
                                        authorityAborts.incrementAndGet();
                                        if (preserve) {
                                            preserveStarted.complete(null);
                                            return allowPreserve.thenCompose(
                                                    ignored -> {
                                                        try {
                                                            return (CompletionStage<?>)
                                                                    method.invoke(locations, args);
                                                        } catch (
                                                                InvocationTargetException failure) {
                                                            return CompletableFuture.failedFuture(
                                                                    failure.getCause());
                                                        } catch (
                                                                ReflectiveOperationException
                                                                        failure) {
                                                            return CompletableFuture.failedFuture(
                                                                    failure);
                                                        }
                                                    });
                                        }
                                    }
                                    try {
                                        return method.invoke(locations, args);
                                    } catch (InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        var coordinator =
                new ZLinkAggregateRelocationCoordinator(observedLocations, ignored -> true);
        UUID relocationId = UUID.randomUUID();
        ZLinkSealedActorInventoryFixture.seal(
                coordinator, relocationId, authorityKey, sourceSnapshot, targetAuthority, OPEN);
        byte[] root =
                ZLinkCanonicalActorRelocationEnvelope.encode(
                        relocationId,
                        actorId,
                        sourceSnapshot.objectGeneration(),
                        sourceSnapshot.authorityOwnerGeneration(),
                        true,
                        new byte[] {1},
                        List.of());
        var request =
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
                                        sourceSnapshot.objectGeneration(),
                                        sourceSnapshot.authorityOwnerGeneration())),
                        List.of());

        var timedOutSource =
                new ZLinkCanonicalRelocationStateMachine(
                        droppingNode(sourceRid, 11),
                        "mesh",
                        "source-entry",
                        observedLocations,
                        coordinator,
                        new CountingEndpoint());
        ExecutionException readyTimeout =
                assertThrows(
                        ExecutionException.class,
                        () ->
                                timedOutSource
                                        .stage(
                                                targetRid,
                                                request,
                                                Duration.ofMillis(25),
                                                STAGE_DEADLINE)
                                        .toCompletableFuture()
                                        .get(250, TimeUnit.MILLISECONDS));
        assertInstanceOf(java.util.concurrent.TimeoutException.class, readyTimeout.getCause());
        assertEquals(
                0,
                timedOutSource.attemptCountsForTest().sources(),
                "READY timeout must release the canonical source attempt");

        CompletableFuture<byte[]> overlappingPrepare = new CompletableFuture<>();
        var overlappingSource =
                new ZLinkCanonicalRelocationStateMachine(
                        droppingNode(sourceRid, 11, overlappingPrepare),
                        "mesh",
                        "source-entry",
                        observedLocations,
                        coordinator,
                        new CountingEndpoint());
        CompletableFuture<Void> ownerWaiter =
                overlappingSource
                        .stage(targetRid, request, Duration.ofMillis(250), STAGE_DEADLINE)
                        .toCompletableFuture();
        CompletableFuture<Void> shortWaiter =
                overlappingSource
                        .stage(targetRid, request, Duration.ofMillis(25), STAGE_DEADLINE)
                        .toCompletableFuture();
        assertThrows(ExecutionException.class, () -> shortWaiter.get(200, TimeUnit.MILLISECONDS));
        assertEquals(
                1,
                overlappingSource.attemptCountsForTest().sources(),
                "a duplicate waiter timeout must not remove the owner attempt");
        var overlapping =
                ZLinkCanonicalRelocationProtocolTest.decodePrepare(
                        overlappingPrepare.get(3, TimeUnit.SECONDS));
        ZLinkCanonicalRelocationProtocolTest.applyControl(
                        overlappingSource,
                        targetRid,
                        ServiceRecord.RELOCATION_READY_FIELD_NUMBER,
                        ZLinkCanonicalRelocationProtocolTest.encodeReady(
                                new ZLinkCanonicalRelocationProtocol.Ready(
                                        overlapping.id(),
                                        overlapping.targetAttemptGeneration(),
                                        overlapping.coordinator(),
                                        overlapping.target(),
                                        overlapping.object(),
                                        ZLinkCanonicalRelocationProtocol.TARGET)))
                .toCompletableFuture()
                .join();
        ownerWaiter.get(200, TimeUnit.MILLISECONDS);
        overlappingSource
                .publish(targetRid, request.fence(), Duration.ofMillis(100))
                .toCompletableFuture()
                .join();
        assertEquals(
                1,
                overlappingSource.attemptCountsForTest().sources(),
                "the CUTOVER submit terminal is not settlement: the source keeps its attempt"
                        + " until authority settles (spec 28 §4.4)");

        CompletableFuture<byte[]> failedPrepare = new CompletableFuture<>();
        var failedSource =
                new ZLinkCanonicalRelocationStateMachine(
                        droppingNode(sourceRid, 11, failedPrepare),
                        "mesh",
                        "source-entry",
                        observedLocations,
                        coordinator,
                        new CountingEndpoint());
        CompletableFuture<Void> failedStage =
                ZLinkRelocationHandOff.relocate(
                                failedSource,
                                request,
                                ignored -> CompletableFuture.completedFuture(null),
                                Duration.ofMillis(500),
                                STAGE_DEADLINE,
                                new ZLinkRelocationMetricOperation(request, System.nanoTime()),
                                () -> CompletableFuture.completedFuture(null),
                                () -> CompletableFuture.completedFuture(null),
                                () -> CompletableFuture.completedFuture(null),
                                ignored -> CompletableFuture.completedFuture(null))
                        .toCompletableFuture();
        var failed =
                ZLinkCanonicalRelocationProtocolTest.decodePrepare(
                        failedPrepare.get(3, TimeUnit.SECONDS));
        ZLinkCanonicalRelocationProtocolTest.applyControl(
                        failedSource,
                        targetRid,
                        ServiceRecord.RELOCATION_FAILED_FIELD_NUMBER,
                        ZLinkCanonicalRelocationProtocolTest.encodeFailed(
                                new ZLinkCanonicalRelocationProtocol.Failed(
                                        failed.id(),
                                        failed.targetAttemptGeneration(),
                                        failed.coordinator(),
                                        failed.target(),
                                        failed.object(),
                                        ZLinkCanonicalRelocationProtocol.TARGET,
                                        FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST_VALUE)))
                .toCompletableFuture()
                .join();
        ExecutionException stageFailure =
                assertThrows(
                        ExecutionException.class,
                        () -> failedStage.get(500, TimeUnit.MILLISECONDS),
                        "a pre-prepare target stage failure must terminate at the source");
        assertTrue(
                failedStage.isCompletedExceptionally(),
                "an exact target failure reply must complete the source waiter");
        var typedRejection =
                assertInstanceOf(
                        systems.zlink.framework.errors.ZLinkFrameworkException.class,
                        stageFailure.getCause(),
                        "a wire failure code decodes to the typed framework error");
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.DATA_LOST,
                typedRejection.kind(),
                "relocationDataLost(35) decodes to the DataLost kind");

        AtomicReference<ZLinkCanonicalRelocationStateMachine> source = new AtomicReference<>();
        AtomicReference<ZLinkCanonicalRelocationStateMachine> target = new AtomicReference<>();
        AtomicBoolean rejectFirstReady = new AtomicBoolean(true);
        AtomicBoolean rejectFirstCutover = new AtomicBoolean(true);
        AtomicReference<byte[]> rejectedCutover = new AtomicReference<>();
        AtomicReference<byte[]> submittedPrepare = new AtomicReference<>();
        List<ScheduledExpiry> retainedExpiry = new CopyOnWriteArrayList<>();
        CountingEndpoint targetEndpoint = new CountingEndpoint();
        source.set(
                new ZLinkCanonicalRelocationStateMachine(
                        node(
                                sourceRid,
                                11,
                                target,
                                rejectFirstReady,
                                rejectFirstCutover,
                                rejectedCutover,
                                submittedPrepare),
                        "mesh",
                        "source-entry",
                        observedLocations,
                        coordinator,
                        new CountingEndpoint()));
        target.set(
                new ZLinkCanonicalRelocationStateMachine(
                        node(
                                targetRid,
                                12,
                                source,
                                rejectFirstReady,
                                rejectFirstCutover,
                                rejectedCutover,
                                submittedPrepare),
                        "mesh",
                        "target-entry",
                        observedLocations,
                        coordinator,
                        targetEndpoint,
                        (deadline, cleanup) ->
                                retainedExpiry.add(new ScheduledExpiry(deadline, cleanup))));

        if (preserve) {
            var deadline = Instant.now().plusSeconds(5);
            try {
                var settled =
                        ZLinkRelocationHandOff.run(
                                        source.get(),
                                        request,
                                        ignored -> {
                                            throw new AssertionError("no relay without READY");
                                        },
                                        Duration.ofSeconds(1),
                                        deadline,
                                        new ZLinkRelocationMetricOperation(
                                                request, System.nanoTime()),
                                        null,
                                        null,
                                        () ->
                                                CompletableFuture.failedFuture(
                                                        new AssertionError("explicit rejection")),
                                        () ->
                                                CompletableFuture.failedFuture(
                                                        new AssertionError("early abort")),
                                        (restore, failure) ->
                                                ZLinkRelocationHandOff.failAfter(
                                                        restore.get(), failure),
                                        () -> CompletableFuture.completedFuture(null),
                                        settlement -> {
                                            assertEquals(
                                                    ZLinkRelocationTransitionClient.Settlement
                                                            .SOURCE_PRESERVED,
                                                    settlement.outcome());
                                            assertTrue(
                                                    allowPreserve.isDone(),
                                                    "source opens only after Preserve confirms");
                                            assertTrue(
                                                    Instant.now().isBefore(deadline),
                                                    "missing PREPARE reply starts Preserve before"
                                                            + " restoreDeadline");
                                            return CompletableFuture.completedFuture(null);
                                        },
                                        cleanup -> cleanup)
                                .toCompletableFuture();
                byte[] original = rejectedReady.get(3, TimeUnit.SECONDS);
                preserveStarted.get(3, TimeUnit.SECONDS);
                assertTrue(
                        Instant.now().isBefore(deadline),
                        "Preserve must start immediately before restoreDeadline");
                assertEquals(1, target.get().attemptCountsForTest().targets());
                assertFalse(settled.isDone(), "source must stay closed until Preserve confirms");
                var duplicate =
                        ZLinkCanonicalRelocationProtocolTest.applyControl(
                                        target.get(),
                                        sourceRid,
                                        2L,
                                        ServiceRecord.RELOCATION_PREPARE_FIELD_NUMBER,
                                        submittedPrepare.get())
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS);
                assertArrayEquals(original, duplicate);
                assertEquals(1, targetEndpoint.staged.get());
                assertEquals(0, targetEndpoint.aborted.get());
                allowPreserve.complete(null);
                settled.get(5, TimeUnit.SECONDS);
                targetEndpoint.ended.get(5, TimeUnit.SECONDS);
                assertEquals(1, targetEndpoint.aborted.get());
            } finally {
                allowPreserve.complete(null);
            }
            var late =
                    ZLinkCanonicalRelocationProtocolTest.applyControl(
                                    target.get(),
                                    sourceRid,
                                    2L,
                                    ServiceRecord.RELOCATION_PREPARE_FIELD_NUMBER,
                                    submittedPrepare.get())
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    ZLinkCanonicalRelocationStateMachine.wireFailureKind(
                            ZLinkCanonicalRelocationProtocolTest.decodeFailed(late).failureCode()));
            assertEquals(1, targetEndpoint.staged.get());
            assertEquals(0, commits.get());
            assertNull(rejectedCutover.get());
            return;
        }

        assertThrows(
                CompletionException.class,
                () ->
                        source.get()
                                .stage(targetRid, request, Duration.ofMillis(100), STAGE_DEADLINE)
                                .toCompletableFuture()
                                .join());
        assertEquals(0, commits.get(), "a failed READY submission cannot authorize a commit");
        assertEquals(
                0,
                targetEndpoint.aborted.get(),
                "a retryable READY conflict retains the hidden Restore stage");
        assertEquals(
                0,
                authorityAborts.get(),
                "the exact immutable Prepare fence remains retryable rather than terminal ABORTED");
        assertEquals(1, target.get().attemptCountsForTest().targets());
        assertEquals(0, retainedExpiry.size(), "the target must not choose a Restore expiry");

        var changed =
                new ZLinkSpotRetireControl.StageRequest(
                        request.fence(),
                        request.sourceNodeRid(),
                        request.sourceNodeGeneration(),
                        request.sourceOwnerId(),
                        request.sourceOwnerLeaseGeneration(),
                        request.targetNodeRid(),
                        request.targetNodeGeneration(),
                        request.targetOwnerId() + "-different",
                        request.targetOwnerLeaseGeneration(),
                        request.meshName(),
                        request.spotId(),
                        request.stableType(),
                        request.instanceSpot(),
                        request.restoreSpotSnapshot(),
                        ZLinkRelocationStreamFixture.receive(request.relocationPayload()),
                        request.participants(),
                        request.sessionRoutes());
        assertThrows(
                CompletionException.class,
                () ->
                        source.get()
                                .stage(targetRid, changed, Duration.ofMillis(100), STAGE_DEADLINE)
                                .toCompletableFuture()
                                .join(),
                "a non-exact retry on the same fence remains a conflict");
        assertEquals(1, targetEndpoint.staged.get());

        Throwable retryFailure = null;
        try {
            source.get()
                    .stage(targetRid, request, Duration.ofMillis(250), STAGE_DEADLINE)
                    .toCompletableFuture()
                    .join();
        } catch (CompletionException failure) {
            retryFailure = failure.getCause();
        }
        assertNull(
                retryFailure,
                "the exact same Prepare retry must resubmit READY on its retained stage");
        assertEquals(
                1,
                targetEndpoint.staged.get(),
                "a READY retry must not recreate or lose the Actor target stage");
        assertEquals(
                0,
                targetEndpoint.aborted.get(),
                "a retryable READY conflict must not abort the retained target stage");
        assertThrows(
                CompletionException.class,
                () ->
                        source.get()
                                .publish(targetRid, request.fence(), Duration.ofSeconds(1))
                                .toCompletableFuture()
                                .join());
        assertEquals(
                1,
                source.get().attemptCountsForTest().sources(),
                "a failed CUTOVER submission is not a terminal: the source retains the attempt"
                        + " and its boundary batch until authority settles (spec 28 §4.4)");
        assertEquals(
                0,
                commits.get(),
                "the cutover wait is a Warning only: no target CAS without a verified CUTOVER");
        assertEquals(0, targetEndpoint.published.get(), "dispatch stays closed without CUTOVER");
        assertEquals(
                1, target.get().attemptCountsForTest().targets(), "the target keeps its staging");
        // A verified CUTOVER allows the target to submit its first commit.
        var cutoverResult =
                ZLinkCanonicalRelocationProtocolTest.applyControl(
                                target.get(),
                                sourceRid,
                                ServiceRecord.RELOCATION_CUTOVER_FIELD_NUMBER,
                                rejectedCutover.get())
                        .toCompletableFuture();
        if (corruptCommit) {
            var failure =
                    assertThrows(
                            ExecutionException.class, () -> cutoverResult.get(3, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.DATA_LOST,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertEquals(1, commits.get());
            assertEquals(0, targetEndpoint.published.get());
            return;
        }
        cutoverResult.join();
        assertEquals(1, commits.get());
        assertEquals(1, targetEndpoint.published.get());
        assertEquals(
                ZLinkRelocationTransitionClient.Settlement.TARGET_COMMITTED,
                source.get()
                        .settle(targetRid, request.fence(), Instant.now().plusSeconds(5))
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS),
                "the source confirms the target commit from the Location Store");
        assertEquals(0, source.get().attemptCountsForTest().sources());
        assertEquals(
                0,
                target.get().attemptCountsForTest().targets(),
                "a terminal target publication must release its active attempt");
        assertEquals(
                1,
                target.get().attemptCountsForTest().terminalTargets(),
                "the exact terminal identity remains as a bounded tombstone");
        int stagedBeforeTerminalDuplicate = targetEndpoint.staged.get();
        ZLinkCanonicalRelocationProtocolTest.applyControl(
                        target.get(),
                        sourceRid,
                        2L,
                        ServiceRecord.RELOCATION_PREPARE_FIELD_NUMBER,
                        submittedPrepare.get())
                .toCompletableFuture()
                .join();
        assertEquals(
                stagedBeforeTerminalDuplicate,
                targetEndpoint.staged.get(),
                "terminal duplicate PREPARE must not reuse the released target stage");
        var prepared = ZLinkCanonicalRelocationProtocolTest.decodePrepare(submittedPrepare.get());
        List<byte[]> terminalData =
                ZLinkCanonicalRelocationProtocolTest.encodeData(
                        new ZLinkCanonicalRelocationProtocol.Data(
                                prepared.id(),
                                prepared.targetAttemptGeneration(),
                                prepared.coordinator(),
                                ZLinkCanonicalRelocationProtocol.SOURCE,
                                prepared.object(),
                                ZLinkCanonicalRelocationProtocolTest.frozenPayload(
                                        new byte[] {1})));
        assertThrows(
                CompletionException.class,
                () ->
                        ZLinkCanonicalRelocationProtocolTest.deliverControl(
                                        target.get(), sourceRid, terminalData)
                                .toCompletableFuture()
                                .join(),
                "terminal DATA must not enter a released target stage");
        byte[] cutover = rejectedCutover.get();
        ZLinkCanonicalRelocationProtocolTest.applyControl(
                        target.get(),
                        sourceRid,
                        ServiceRecord.RELOCATION_CUTOVER_FIELD_NUMBER,
                        cutover)
                .toCompletableFuture()
                .join();
        ZLinkCanonicalRelocationProtocolTest.applyControl(
                        target.get(),
                        sourceRid,
                        ServiceRecord.RELOCATION_CUTOVER_FIELD_NUMBER,
                        cutover)
                .toCompletableFuture()
                .join();
        assertEquals(1, commits.get(), "late and duplicate CUTOVER after commit mutate nothing");
        assertEquals(
                1, retainedExpiry.size(), "only the terminal tombstone has a cleanup schedule");
        retainedExpiry.forEach(value -> value.cleanup().run());
        assertEquals(0, target.get().attemptCountsForTest().targets());
        assertEquals(0, target.get().attemptCountsForTest().terminalTargets());
        assertThrows(
                CompletionException.class,
                () ->
                        ZLinkCanonicalRelocationProtocolTest.applyControl(
                                        target.get(),
                                        sourceRid,
                                        ServiceRecord.RELOCATION_CUTOVER_FIELD_NUMBER,
                                        cutover)
                                .toCompletableFuture()
                                .join(),
                "an expired tombstone must not turn unknown CUTOVER into success");
    }

    private static ZLinkLocationOwnerToken owner(
            ZLinkInMemoryLocationRepository locations, String ownerId) {
        return assertInstanceOf(
                        ZLinkOwnerLeaseClaimed.class,
                        locations
                                .claimOwnerLease(ownerId, Duration.ofMinutes(5))
                                .toCompletableFuture()
                                .join())
                .token();
    }

    private static ZLinkAuthoritySnapshot actorAuthority(
            String actorId, RoutingId sourceRid, ZLinkLocationOwnerToken sourceOwner) {
        byte[] payload =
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
        return authoritySnapshot(
                "store-1",
                payload,
                3,
                5,
                sourceOwner.ownerId(),
                sourceOwner.leaseGeneration(),
                new ZLinkPlacementAllocation(
                        ZLinkPlacementAllocationState.ACTIVE,
                        ZLinkPlacementObjectKind.ACTOR,
                        "actor-type",
                        new ZLinkMeshNodeDescriptorKey("mesh", sourceRid),
                        11,
                        ZLinkPlacementCapacityBundle.actor(1)),
                Instant.now());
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

    private ZLinkInternalMeshNode node(
            RoutingId localRid,
            long generation,
            AtomicReference<ZLinkCanonicalRelocationStateMachine> peer,
            AtomicBoolean rejectFirstReady,
            AtomicBoolean rejectFirstCutover,
            AtomicReference<byte[]> rejectedCutover,
            AtomicReference<byte[]> submittedPrepare) {
        var requests = requestOwner();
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
                                    case "observePeerRoute" ->
                                            new ZLinkInternalMeshNode.PeerRouteObservation(1, true);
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
                                    case "status" -> status;
                                    case "requestCanonicalRelocationPrepare" -> {
                                        byte[] encoded =
                                                ZLinkCanonicalRelocationProtocolTest.prepareHead(
                                                        args[1]);
                                        submittedPrepare.set(encoded);
                                        yield requests.<byte[]>submitTerminal(
                                                        systems.zlink.framework.runtime.internal
                                                                .service.ZLinkServiceOperationIds
                                                                .next(),
                                                        (Duration) args[2],
                                                        terminal -> {
                                                            var delivered =
                                                                    ZLinkCanonicalRelocationProtocolTest
                                                                            .applyControl(
                                                                                    peer.get(),
                                                                                    localRid,
                                                                                    1L,
                                                                                    ServiceRecord
                                                                                            .RELOCATION_PREPARE_FIELD_NUMBER,
                                                                                    encoded);
                                                            ((CompletableFuture<Void>) args[3])
                                                                    .complete(null);
                                                            delivered.whenComplete(
                                                                    (reply, failure) -> {
                                                                        if (reply != null
                                                                                && ZLinkCanonicalRelocationProtocolTest
                                                                                                .command(
                                                                                                        reply)
                                                                                        == ServiceRecord
                                                                                                .RELOCATION_READY_FIELD_NUMBER
                                                                                && rejectFirstReady
                                                                                        .compareAndSet(
                                                                                                true,
                                                                                                false)) {
                                                                            rejectedReady.complete(
                                                                                    reply);
                                                                            terminal.accept(
                                                                                    null,
                                                                                    new IllegalStateException(
                                                                                            "READY"
                                                                                                    + " transport"
                                                                                                    + " rejected"));
                                                                        } else {
                                                                            terminal.accept(
                                                                                    reply, failure);
                                                                        }
                                                                    });
                                                            return null;
                                                        },
                                                        ignored -> {})
                                                .thenApply(
                                                        ZLinkCanonicalRelocationProtocolTest
                                                                ::replyRecord);
                                    }
                                    case "sendCanonicalRelocationControl" -> {
                                        var frames =
                                                ZLinkCanonicalRelocationProtocolTest.wireFrames(
                                                        args);
                                        byte[] encoded = frames.getFirst();
                                        int command =
                                                ZLinkCanonicalRelocationProtocolTest.command(
                                                        encoded);
                                        if (command == ServiceRecord.RELOCATION_CUTOVER_FIELD_NUMBER
                                                && rejectFirstCutover.compareAndSet(true, false)) {
                                            rejectedCutover.set(encoded.clone());
                                            yield CompletableFuture.failedFuture(
                                                    new IllegalStateException(
                                                            "CUTOVER transport rejected"));
                                        }
                                        yield ZLinkCanonicalRelocationProtocolTest.deliverControl(
                                                peer.get(), localRid, frames);
                                    }
                                    default ->
                                            throw new UnsupportedOperationException(
                                                    method.getName());
                                });
    }

    private ZLinkInternalMeshNode droppingNode(RoutingId localRid, long generation) {
        return droppingNode(localRid, generation, new CompletableFuture<>());
    }

    private ZLinkInternalMeshNode droppingNode(
            RoutingId localRid, long generation, CompletableFuture<byte[]> submittedPrepare) {
        var requests = requestOwner();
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
                                    case "observePeerRoute" ->
                                            new ZLinkInternalMeshNode.PeerRouteObservation(1, true);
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
                                    case "status" -> status;
                                    case "requestCanonicalRelocationPrepare" -> {
                                        byte[] encoded =
                                                ZLinkCanonicalRelocationProtocolTest.prepareHead(
                                                        args[1]);
                                        yield requests.<byte[]>submitTerminal(
                                                        systems.zlink.framework.runtime.internal
                                                                .service.ZLinkServiceOperationIds
                                                                .next(),
                                                        (Duration) args[2],
                                                        terminal -> {
                                                            submittedPrepare.complete(encoded);
                                                            ((CompletableFuture<Void>) args[3])
                                                                    .complete(null);
                                                            return null;
                                                        },
                                                        ignored -> {})
                                                .thenApply(
                                                        ZLinkCanonicalRelocationProtocolTest
                                                                ::replyRecord);
                                    }
                                    case "sendCanonicalRelocationControl" -> {
                                        var frames =
                                                ZLinkCanonicalRelocationProtocolTest.wireFrames(
                                                        args);
                                        byte[] encoded = frames.getFirst();
                                        if (ZLinkCanonicalRelocationProtocolTest.command(encoded)
                                                == ServiceRecord.RELOCATION_PREPARE_FIELD_NUMBER) {
                                            submittedPrepare.complete(encoded.clone());
                                        }
                                        yield CompletableFuture.completedFuture(null);
                                    }
                                    default ->
                                            throw new UnsupportedOperationException(
                                                    method.getName());
                                });
    }

    private record ScheduledExpiry(Instant deadline, Runnable cleanup) {}

    private static final class CountingEndpoint implements ZLinkSpotRetireControl.TargetEndpoint {
        private final AtomicInteger staged = new AtomicInteger();
        private final AtomicInteger aborted = new AtomicInteger();
        private final CompletableFuture<Void> ended = new CompletableFuture<>();
        private final AtomicInteger published = new AtomicInteger();
        private final boolean rejectStage;

        private CountingEndpoint() {
            this(false);
        }

        private CountingEndpoint(boolean rejectStage) {
            this.rejectStage = rejectStage;
        }

        @Override
        public CompletionStage<Void> stage(ZLinkSpotRetireControl.StageRequest request) {
            staged.incrementAndGet();
            return rejectStage
                    ? CompletableFuture.failedFuture(
                            new IllegalStateException("target stage rejected"))
                    : CompletableFuture.completedFuture(null);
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
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> abort(ZLinkSpotRetireControl.StageRequest request) {
            aborted.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> endPrepare(UUID relocationId, CompletionStage<Void> terminal) {
            ended.complete(null);
            return CompletableFuture.completedFuture(null);
        }
    }
}
