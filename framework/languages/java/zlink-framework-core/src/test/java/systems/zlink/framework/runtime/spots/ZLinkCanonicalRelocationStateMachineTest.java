package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture.authoritySnapshot;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.CodedOutputStream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkObjectCapability;
import systems.zlink.framework.locations.ZLinkObjectMaintenancePolicyKind;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeStatus;
import systems.zlink.framework.runtime.internal.execution.ZLinkDrainDeadline;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateFence;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinatorTest;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinatorTestAccess;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityConflict;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityEntry;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityExpectFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityNewOwner;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityPut;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityStored;
import systems.zlink.framework.runtime.internal.locations.ZLinkCanonicalRelocationAuthorityStateCodecTestAccess;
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
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationReplyRow;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.internal.relocation.ZLinkAuthorityUnsettledAtStopException;
import systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1;
import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntConsumer;
import java.util.zip.CRC32C;

final class ZLinkCanonicalRelocationStateMachineTest {
    private static final Duration PREPARE_REPLY_WAIT = Duration.ofSeconds(3);
    static final java.time.Instant STAGE_DEADLINE = java.time.Instant.parse("2100-01-01T00:00:00Z");
    static final ZLinkStoreCancellation OPEN = () -> false;
    private static final java.time.Clock STORE_CLOCK =
            java.time.Clock.fixed(Instant.parse("2026-11-08T00:00:00Z"), java.time.ZoneOffset.UTC);

    @Test
    void pendingInventoryDeletionAllowsPublicationAndSubsequentJoin() {
        var deletion = new CompletableFuture<Void>();
        var signal =
                ZLinkAggregateRelocationCoordinatorTest.publishWithPendingInventoryDelete(deletion);
        var join =
                ZLinkActorJoinCanonicalAdapter.waitForPublication(
                        signal,
                        System.nanoTime() + Duration.ofSeconds(5).toNanos(),
                        System::nanoTime);
        assertTrue(signal.isDone());
        assertTrue(join.isDone());
        assertNull(join.join());
        assertFalse(deletion.isDone());
        deletion.completeExceptionally(new IllegalStateException("Inventory unavailable"));
        assertNull(signal.join());
    }

    @Test
    void boundaryChecksumMatchesGoldenH() throws IOException {
        var golden = boundaryGolden();
        CRC32C checksum = new CRC32C();
        int recordCount = 0;
        for (var record : golden.required("frozenRecordHex")) {
            checksum.update(HexFormat.of().parseHex(record.asText()));
            recordCount++;
        }
        assertEquals(golden.required("boundaryRecordCount").intValue(), recordCount);
        assertEquals(golden.required("expectedCrc32c").longValue(), checksum.getValue());
    }

    private static JsonNode wireRegressionGoldens() throws IOException {
        var fixture = ZLinkWireFiles.golden("canonical-wire-regressions-v2.json");
        return new ObjectMapper().readTree(Files.readString(fixture));
    }

    private static JsonNode boundaryGolden() throws IOException {
        for (var entry : wireRegressionGoldens().required("canonical")) {
            if (entry.required("name").asText().equals("H.boundaryChecksum")) return entry;
        }
        throw new AssertionError("boundary checksum golden is missing");
    }

    @Test
    void sourcePhaseCasPrecedesPrepareWithoutChangingApplicationPayload() {
        Fixture fixture = fixture();
        fixture.source
                .stage(
                        fixture.targetRid,
                        fixture.request(new byte[] {1}),
                        Duration.ofSeconds(2),
                        STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        assertEquals(
                2,
                fixture.sourcePhaseWrites().size(),
                "Preparing and Captured require authority CAS before PREPARE");
        assertEquals(
                fixture.sourceSnapshot.storeVersion(),
                fixture.sourcePhaseWrites().getFirst().getKey());
        assertNotEquals(
                fixture.sourcePhaseWrites().getFirst().getKey(),
                fixture.sourcePhaseWrites().getLast().getKey());
        for (var write : fixture.sourcePhaseWrites())
            assertArrayEquals(fixture.sourceSnapshot.payload(), write.getValue());
        assertEquals(
                fixture.sourceSnapshot.storeVersion(),
                fixture.sentPrepare().get().coordinator().expectedAuthorityStoreVersion());
        assertEquals(1, fixture.endpoint.staged.get());
        assertEquals(0, fixture.endpoint.published.get());
    }

    @Test
    void markerlessActorInventoryUsesSourceAuthorityWhenTargetProjectionChanges() {
        var provider =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        STORE_CLOCK);
        Fixture fixture =
                fixture(
                        new CountingEndpoint() {
                            @Override
                            public CompletionStage<ZLinkSpotRetireControl.TargetProfile>
                                    applyTargetProfile(
                                            ZLinkSpotRetireControl.TargetProfile profile,
                                            java.util.function.Supplier<CompletionStage<Void>>
                                                    awaitShellPublication) {
                                return CompletableFuture.completedFuture(
                                        new ZLinkSpotRetireControl.TargetProfile(
                                                profile.request(),
                                                profile.actorSpotGeneration() + 1,
                                                profile.actorSpotKind()));
                            }
                        },
                        false,
                        null,
                        null,
                        null,
                        java.util.function.UnaryOperator.identity(),
                        new ZLinkProviderLocationRepository(provider));
        var root =
                new ZLinkStoreKey(
                        "zlink:v11:aggregate-inventory:" + fixture.relocationId() + ":1:root");
        assertInstanceOf(
                ZLinkStoreReadMissing.class,
                provider.read(root, () -> false).toCompletableFuture().join());
        var stage =
                fixture.source()
                        .stage(
                                fixture.targetRid(),
                                fixture.request(new byte[] {1}),
                                Duration.ofSeconds(2),
                                STAGE_DEADLINE)
                        .toCompletableFuture();
        stage.join();
        assertEquals(1, fixture.endpoint().staged.get());
        assertInstanceOf(
                ZLinkStoreReadMissing.class,
                provider.read(root, () -> false).toCompletableFuture().join());
        var aggregate = new ZLinkStoreKey("zlink:v11:aggregate:" + fixture.relocationId() + ":1");
        assertInstanceOf(
                ZLinkStoreReadMissing.class,
                provider.read(aggregate, () -> false).toCompletableFuture().join());
        var authority =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        fixture.locations()
                                .read(fixture.authorityKey(), OPEN)
                                .toCompletableFuture()
                                .join());
        assertEquals(0, authority.aggregateGeneration());
        assertEquals(1, fixture.prepareInvocations().get());
    }

    @Test
    void markerlessActorRejectsSourceAuthorityThatDiffersFromSealedInventory() {
        Fixture fixture = fixture();
        var snapshot =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        fixture.locations()
                                .read(fixture.authorityKey(), OPEN)
                                .toCompletableFuture()
                                .join());
        var relocationId = UUID.randomUUID();
        var mutation =
                ZLinkCanonicalRelocationAuthorityStateCodecTestAccess.sourcePhaseMutation(
                        snapshot,
                        relocationId,
                        "captured",
                        1,
                        snapshot.storeVersion(),
                        false,
                        "00".repeat(32));
        var stored =
                assertInstanceOf(
                        ZLinkAuthorityStored.class,
                        fixture.locations()
                                .compareExchange(
                                        fixture.authorityKey(),
                                        new ZLinkAuthorityExpectFound(snapshot.storeVersion()),
                                        mutation,
                                        OPEN)
                                .toCompletableFuture()
                                .join());
        var primary =
                new ZLinkAuthorityEntry(
                        fixture.authorityKey(),
                        assertInstanceOf(
                                ZLinkAuthoritySnapshot.class,
                                fixture.locations()
                                        .read(fixture.authorityKey(), OPEN)
                                        .toCompletableFuture()
                                        .join()));

        var failure =
                assertThrows(
                        ZLinkAggregateRelocationCoordinator.RelocationDataLostException.class,
                        () ->
                                ZLinkAggregateRelocationCoordinator.reconstructActorInventory(
                                        primary, snapshot.payload(), snapshot.payload()));

        assertEquals("Actor authority differs from sealed inventory", failure.getMessage());
        assertEquals(ZLinkFrameworkErrorKind.DATA_LOST, failure.kind());
        assertEquals(0, fixture.endpoint().staged.get());
        assertEquals(0, fixture.prepareInvocations().get());
    }

    @Test
    void standaloneActorCommitsAndPublishesWithoutAggregateRecords() {
        var accesses = new CopyOnWriteArrayList<String>();
        var locations = markerlessLocations(accesses);
        var coordinator = new ZLinkAggregateRelocationCoordinator(locations, ignored -> true);
        var authority =
                new AtomicReference<ZLinkAggregateRelocationCoordinator.TargetIngressAuthority>();
        var endpoint =
                new CountingEndpoint() {
                    @Override
                    public CompletionStage<Void> stage(
                            ZLinkSpotRetireControl.StageRequest request,
                            ZLinkAggregateRelocationCoordinator.TargetIngressAuthority ingress) {
                        authority.set(ingress);
                        return super.stage(request);
                    }

                    @Override
                    public CompletionStage<Void> publish(
                            ZLinkSpotRetireControl.StageRequest request,
                            ZLinkTargetRelocationReplies completions) {
                        var prepared = authority.get().prepared().get();
                        return coordinator
                                .readTargetOwnerGenerations(prepared, OPEN)
                                .thenCompose(
                                        generations -> {
                                            assertEquals(
                                                    authority
                                                            .get()
                                                            .committed()
                                                            .get()
                                                            .targetOwnerGenerations(),
                                                    generations);
                                            return coordinator.normalizePublished(prepared, OPEN);
                                        })
                                .thenCompose(ignored -> super.publish(request, completions));
                    }
                };
        var fixture = markerlessFixture(endpoint, locations);
        var request = fixture.request(new byte[] {1});
        fixture.source()
                .stage(fixture.targetRid(), request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        var prepared = readActorAuthority(fixture);
        assertEquals("prepared", prepared.relocation().phase());
        assertEquals(request.sourceOwnerId(), prepared.ownerId());
        assertEquals(
                fixture.sourceSnapshot().authorityOwnerGeneration(),
                prepared.authorityOwnerGeneration());
        assertEquals(0, prepared.aggregateGeneration());
        assertActorCapacity(fixture, 1, 0);

        fixture.source()
                .publish(fixture.targetRid(), request.fence(), Duration.ofSeconds(2))
                .toCompletableFuture()
                .join();
        var published = readActorAuthority(fixture);
        assertEquals(1, fixture.endpoint().published.get());
        assertEquals(request.targetOwnerId(), published.ownerId());
        assertEquals(prepared.objectGeneration(), published.objectGeneration());
        assertEquals(prepared.authorityOwnerGeneration() + 1, published.authorityOwnerGeneration());
        assertEquals(fixture.targetRid(), published.allocation().descriptor().rid());
        assertEquals(0, published.aggregateGeneration());
        assertNull(published.relocation());
        assertActorCapacity(fixture, 0, 1);
        assertEquals(List.of(), accesses);
    }

    @Test
    void standaloneActorAbortsWithoutAggregateRecords() {
        var accesses = new CopyOnWriteArrayList<String>();
        var fixture = markerlessFixture(new CountingEndpoint(), markerlessLocations(accesses));
        var request = fixture.request(new byte[] {1});
        fixture.source()
                .stage(fixture.targetRid(), request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        assertEquals("prepared", readActorAuthority(fixture).relocation().phase());

        fixture.source()
                .abort(fixture.targetRid(), request.fence(), Duration.ofSeconds(2))
                .toCompletableFuture()
                .join();
        fixture.target().sealAcceptedTargetRelocations().toCompletableFuture().join();
        var coordinator =
                new ZLinkAggregateRelocationCoordinator(fixture.locations(), ignored -> true);
        coordinator
                .clearStandaloneSourceProgress(
                        new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                                fixture.authorityKey(),
                                fixture.sourceSnapshot().objectGeneration(),
                                fixture.sourceSnapshot().authorityOwnerGeneration()),
                        fixture.relocationId(),
                        request.sourceOwnerId(),
                        request.sourceOwnerLeaseGeneration(),
                        OPEN)
                .toCompletableFuture()
                .join();

        var aborted = readActorAuthority(fixture);
        assertEquals(1, fixture.endpoint().aborted.get());
        assertEquals(0, fixture.endpoint().published.get());
        assertTrue(aborted.sameIncarnation(fixture.sourceSnapshot()));
        assertArrayEquals(fixture.sourceSnapshot().payload(), aborted.payload());
        assertEquals(0, aborted.aggregateGeneration());
        assertNull(aborted.relocation());
        assertActorCapacity(fixture, 1, 0);
        assertEquals(List.of(), accesses);
    }

    @Test
    void standaloneActorKeepsTargetStageWhenCommitReplyAndReadAreLost() {
        var verificationReadFailed = new CompletableFuture<Void>();
        var locations =
                ZLinkAggregateRelocationCoordinatorTestAccess.loseStandaloneCommitReplyAndRead(
                        markerlessLocations(new CopyOnWriteArrayList<>()), verificationReadFailed);
        var endpoint = new CountingEndpoint();
        var fixture = markerlessFixture(endpoint, locations);
        var request = fixture.request(new byte[] {1});
        fixture.source()
                .stage(fixture.targetRid(), request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        var terminal = targetAttempt(fixture.target(), request.fence()).terminal();
        assertEquals(1, endpoint.staged.get());

        var publication =
                fixture.source()
                        .publish(fixture.targetRid(), request.fence(), Duration.ofSeconds(2));
        var cleanupFailure = terminal.handle((ignored, error) -> error).join();
        assertTrue(verificationReadFailed.isDone());
        assertEquals(request.targetOwnerId(), readActorAuthority(fixture).ownerId());
        assertAll(
                () ->
                        assertEquals(
                                0, endpoint.aborted.get(), "committed target staging must remain"),
                () -> assertEquals(1, endpoint.published.get(), "target dispatch must open"),
                () -> assertNull(cleanupFailure),
                () -> publication.toCompletableFuture().join());
    }

    @Test
    void standaloneActorDiscardsTargetStageAfterTransientAbortCasFailures()
            throws InterruptedException {
        assertStandaloneAbortSettlement(false);
    }

    @Test
    void standaloneActorTargetFollowsHostRelocationSectionFourteen() {
        assertActorTargetDisposal(true);
    }

    @Test
    void standaloneActorTargetFollowsLocationRuntimeSectionTen() {
        assertActorTargetDisposal(false);
    }

    private void assertActorTargetDisposal(boolean deadline) {
        var delegate = markerlessLocations(new CopyOnWriteArrayList<>());
        var submissions = new AtomicInteger();
        var pending = new CompletableFuture<Object>();
        var locations =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if (ZLinkAggregateRelocationCoordinatorTestAccess
                                            .isStandaloneAbort(method, args)) {
                                        submissions.incrementAndGet();
                                        return pending;
                                    }
                                    return method.invoke(delegate, args);
                                });
        var fixture = markerlessFixture(new CountingEndpoint(), locations);
        var request = fixture.request(new byte[] {1});
        fixture.source()
                .stage(fixture.targetRid(), request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        var drain = fixture.target().sealAcceptedTargetRelocations().toCompletableFuture();
        assertEquals(1, submissions.get());
        assertFalse(drain.isDone());
        if (deadline) fixture.target().stopAt(ZLinkDrainDeadline.after(Duration.ZERO));
        else
            pending.completeExceptionally(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.DATA_LOST, "Store failure"));
        drain.handle((ignored, failure) -> failure)
                .orTimeout(5, java.util.concurrent.TimeUnit.SECONDS)
                .join();
        if (deadline) pending.completeExceptionally(new IllegalStateException());
        assertEquals(1, submissions.get());
        assertEquals(1, fixture.endpoint().aborted.get());
        assertTrue(readActorAuthority(fixture).relocation().prepared());
    }

    @Test
    void standaloneActorStopsSubmittingAbortCasAfterTargetLeaseLoss() throws InterruptedException {
        assertStandaloneAbortSettlement(true);
    }

    private void assertStandaloneAbortSettlement(boolean loseLease) throws InterruptedException {
        var delegate = markerlessLocations(new CopyOnWriteArrayList<>());
        var attempts = new AtomicInteger();
        var targetLease = new AtomicReference<ZLinkLocationOwnerToken>();
        var targetLeaseLive = new AtomicBoolean(true);
        var locations =
                ZLinkAggregateRelocationCoordinatorTestAccess.failStandaloneAbort(
                        delegate,
                        2,
                        attempt -> {
                            attempts.set(attempt);
                            if (loseLease && attempt == 1) {
                                delegate.releaseOwnerLease(targetLease.get())
                                        .toCompletableFuture()
                                        .join();
                                targetLeaseLive.set(false);
                            }
                        });
        var endpoint = new CountingEndpoint();
        var scheduled = new java.util.concurrent.LinkedBlockingQueue<Runnable>();
        List<Runnable> capturedSchedule =
                new java.util.AbstractList<>() {
                    @Override
                    public boolean add(Runnable work) {
                        return scheduled.add(work);
                    }

                    @Override
                    public Runnable get(int index) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public int size() {
                        return scheduled.size();
                    }
                };
        var fixture =
                fixture(
                        endpoint,
                        false,
                        null,
                        capturedSchedule,
                        null,
                        java.util.function.UnaryOperator.identity(),
                        locations,
                        owner -> !loseLease || targetLeaseLive.get());
        var request = fixture.request(new byte[] {1});
        targetLease.set(
                new ZLinkLocationOwnerToken(
                        request.targetOwnerId(), request.targetOwnerLeaseGeneration()));
        fixture.source()
                .stage(fixture.targetRid(), request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        var terminal = targetAttempt(fixture.target(), request.fence()).terminal();
        assertEquals(1, endpoint.staged.get());

        Runnable cutoverWarning = scheduled.poll(5, java.util.concurrent.TimeUnit.SECONDS);
        assertNotNull(cutoverWarning, "cutover warning must be scheduled after preparation");
        fixture.target().sealAcceptedTargetRelocations();
        if (!loseLease) {
            for (int retry = 0; retry < 2; retry++) {
                Runnable retryTask = scheduled.poll(5, java.util.concurrent.TimeUnit.SECONDS);
                assertNotNull(retryTask, "abort CAS retry " + (retry + 1) + " must be scheduled");
                retryTask.run();
            }
        }
        terminal.handle((ignored, error) -> error)
                .orTimeout(5, java.util.concurrent.TimeUnit.SECONDS)
                .join();
        assertTrue(scheduled.isEmpty(), "no unexpected abort CAS retry after settlement");

        var authority = readActorAuthority(fixture);
        assertEquals(request.sourceOwnerId(), authority.ownerId());
        assertAll(
                () -> assertEquals(loseLease ? 1 : 3, attempts.get(), "abort CAS submissions"),
                () -> assertEquals(1, endpoint.aborted.get(), "target staging must be discarded"),
                () -> assertEquals(0, endpoint.published.get(), "target dispatch must stay closed"),
                () -> assertEquals(!loseLease, authority.relocation().aborted()));
        if (!loseLease) {
            var nextId = UUID.randomUUID();
            var coordinator = new ZLinkAggregateRelocationCoordinator(locations, ignored -> true);
            ZLinkSealedActorInventoryFixture.seal(
                    coordinator,
                    nextId,
                    fixture.authorityKey(),
                    authority,
                    authority.payload(),
                    OPEN);
            coordinator
                    .clearStandaloneSourceProgress(
                            new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                                    fixture.authorityKey(),
                                    authority.objectGeneration(),
                                    authority.authorityOwnerGeneration()),
                            fixture.relocationId(),
                            authority.ownerId(),
                            authority.ownerLeaseGeneration(),
                            OPEN)
                    .toCompletableFuture()
                    .join();
            var next = readActorAuthority(fixture).relocation();
            assertEquals(nextId, next.relocationId());
            assertEquals("preparing", next.phase());
        }
    }

    @Test
    void standaloneActorAdvancesSuccessorAttemptAndFencesPreviousNewOwner() {
        var locations = markerlessLocations(new CopyOnWriteArrayList<>());
        var fixture = markerlessFixture(new CountingEndpoint(), locations);
        var stage = fixture.request(new byte[] {1}, 1);
        fixture.source()
                .stage(fixture.targetRid(), stage, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        var first = targetAttempt(fixture.target(), stage.fence()).prepared().join();
        var original = first.request();
        var authority = first.representativeAuthority();
        var participant = original.participants().getFirst();
        var successorParticipant =
                new ZLinkAggregateRelocationCoordinator.Participant(
                        participant.authorityKey(),
                        participant.objectKind(),
                        participant.objectGeneration(),
                        participant.authorityOwnerGeneration(),
                        participant.expectedStoreVersion(),
                        participant.ownerTransition(),
                        participant.applicationAuthorityPayload(),
                        participant.membershipMutation(),
                        authority.storeVersion());
        var successor =
                new ZLinkAggregateRelocationCoordinator.Request(
                        original.aggregateId(),
                        original.aggregateGeneration(),
                        2,
                        List.of(successorParticipant),
                        ZLinkRelocationStreamFixture.receive(original.rootPayload().bytes()),
                        original.targetDescriptor(),
                        original.targetDescriptorLifecycleGeneration(),
                        original.capacityBundle(),
                        original.targetOwner(),
                        original.coordinatorExpectedStoreVersion());
        var coordinator = new ZLinkAggregateRelocationCoordinator(locations, ignored -> true);
        var replacement =
                coordinator.prepare(successor, authority, OPEN).toCompletableFuture().join();
        var current = readActorAuthority(fixture);
        assertEquals("2", current.relocation().target().path("attemptGeneration").textValue());

        var staleMove =
                new ZLinkAuthorityNewOwner(
                        authority.relocation(),
                        original.targetOwner(),
                        original.targetDescriptor(),
                        original.targetDescriptorLifecycleGeneration(),
                        participant.applicationAuthorityPayload(),
                        java.util.List.of());
        assertInstanceOf(
                ZLinkAuthorityConflict.class,
                locations
                        .compareExchange(
                                fixture.authorityKey(),
                                new ZLinkAuthorityExpectFound(current.storeVersion()),
                                staleMove,
                                OPEN)
                        .toCompletableFuture()
                        .join());
        assertEquals(stage.sourceOwnerId(), readActorAuthority(fixture).ownerId());

        coordinator.commit(replacement, List.of(), OPEN).toCompletableFuture().join();
        assertEquals(stage.targetOwnerId(), readActorAuthority(fixture).ownerId());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void standaloneActorCommitStoresTheAcceptedReplyRows(boolean inMemoryAuthority) {
        var fixture = standaloneAuthorityFixture(inMemoryAuthority);
        var locations = fixture.locations();
        var stage = fixture.request(new byte[] {1});
        fixture.source()
                .stage(fixture.targetRid(), stage, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        var prepared = targetAttempt(fixture.target(), stage.fence()).prepared().join();
        var request = prepared.request();
        var rows =
                java.util.stream.IntStream.rangeClosed(1, 2)
                        .mapToObj(
                                index ->
                                        new ZLinkRelocationReplyRow(
                                                request.aggregateId(),
                                                fixture.authorityKey(),
                                                new ZLinkRelocationReplyRow.Source(
                                                        stage.sourceOwnerId(), 1, "01", 1),
                                                "%032x".formatted(index),
                                                Integer.toString(index),
                                                request.targetOwner(),
                                                ZLinkRelocationReplyRow.State.ACCEPTED,
                                                null))
                        .toList();

        new ZLinkAggregateRelocationCoordinator(locations, ignored -> true)
                .commit(prepared, rows, OPEN)
                .toCompletableFuture()
                .join();

        assertEquals(stage.targetOwnerId(), readActorAuthority(fixture).ownerId());
        for (var row : rows) {
            var stored =
                    locations
                            .readRelocationReply(
                                    row.relocationId(), row.source(), row.operationId(), OPEN)
                            .toCompletableFuture()
                            .join()
                            .orElseThrow();
            assertEquals(ZLinkRelocationReplyRow.State.ACCEPTED, stored.state());
        }
    }

    Fixture standaloneAuthorityFixture(boolean inMemoryAuthority) {
        ZLinkLocationRepository locations =
                inMemoryAuthority
                        ? new ZLinkInMemoryLocationRepository(STORE_CLOCK)
                        : markerlessLocations(new CopyOnWriteArrayList<>());
        return markerlessFixture(new CountingEndpoint(), locations);
    }

    private Fixture markerlessFixture(
            CountingEndpoint endpoint, ZLinkLocationRepository locations) {
        return fixture(
                endpoint,
                false,
                null,
                null,
                null,
                java.util.function.UnaryOperator.identity(),
                locations);
    }

    static ZLinkAuthoritySnapshot readActorAuthority(Fixture fixture) {
        return assertInstanceOf(
                ZLinkAuthoritySnapshot.class,
                fixture.locations()
                        .read(fixture.authorityKey(), OPEN)
                        .toCompletableFuture()
                        .join());
    }

    private static void assertActorCapacity(Fixture fixture, int source, int target) {
        var nodes =
                fixture.locations()
                        .listMeshNodes("mesh", ZLinkPageRequest.firstPage())
                        .toCompletableFuture()
                        .join()
                        .items();
        assertEquals(2, nodes.size());
        for (var node : nodes) {
            assertEquals(0, node.capacity().actors().reserved());
            assertEquals(
                    node.rid().equals(fixture.sourceRid()) ? source : target,
                    node.capacity().actors().active());
        }
    }

    private static ZLinkLocationRepository markerlessLocations(List<String> accesses) {
        var delegate =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        STORE_CLOCK);
        var store =
                (ZLinkLocationStore)
                        Proxy.newProxyInstance(
                                ZLinkLocationStore.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationStore.class},
                                (proxy, method, args) -> {
                                    if (args[0] instanceof ZLinkStoreKey key) {
                                        recordAggregateAccess(accesses, method.getName(), key);
                                    } else if (args[0] instanceof ZLinkStoreWriteRequest write) {
                                        write.conditions()
                                                .forEach(
                                                        condition ->
                                                                condition
                                                                        .keys()
                                                                        .forEach(
                                                                                key ->
                                                                                        recordAggregateAccess(
                                                                                                accesses,
                                                                                                "condition",
                                                                                                key)));
                                        write.mutations()
                                                .forEach(
                                                        mutation ->
                                                                recordAggregateAccess(
                                                                        accesses,
                                                                        "mutation",
                                                                        mutation.key()));
                                    }
                                    try {
                                        return method.invoke(delegate, args);
                                    } catch (InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        return new ZLinkProviderLocationRepository(store);
    }

    private static void recordAggregateAccess(
            List<String> accesses, String operation, ZLinkStoreKey key) {
        if (key.value().startsWith("zlink:v11:aggregate:")
                || key.value().startsWith("zlink:v11:aggregate-inventory:")) {
            accesses.add(operation + " " + key.value());
        }
    }

    @Test
    void skipsSendingPrepareWhenTheFirstAttemptIsOutOfSequence() {
        var fixture = fixture();
        var request = fixture.request(new byte[] {1}, 2);
        var sourceWrites = List.copyOf(fixture.sourcePhaseWrites());
        var failure =
                assertThrows(
                        CompletionException.class,
                        () -> relocate(fixture, request).toCompletableFuture().join());
        assertEquals(
                FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE_VALUE,
                ZLinkCanonicalRelocationStateMachine.wireFailureCode(failure.getCause()));
        assertNull(fixture.sentPrepare().get());
        assertEquals(sourceWrites, fixture.sourcePhaseWrites());
    }

    @Test
    void directJoinRetryAttemptTwoUsesTheCapturedRelocation() {
        Fixture fixture = fixture();
        var firstAttempt = fixture.request(new byte[] {1}, 1);
        fixture.source()
                .stage(fixture.targetRid(), firstAttempt, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        var request = fixture.request(new byte[] {1}, 2);

        fixture.source()
                .stage(fixture.targetRid(), request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();

        assertEquals(2, fixture.sentPrepare().get().targetAttemptGeneration());
        var attempt =
                targetAttempt(
                        fixture.target(),
                        new ZLinkSpotRetireControl.Fence(fixture.relocationId(), 2));
        assertNotNull(attempt);
        var prepared = attempt.prepared().join();
        assertEquals(fixture.relocationId(), prepared.fence().aggregateId());
        assertEquals(1, prepared.fence().aggregateGeneration());
        assertEquals(2, prepared.request().targetAttemptGeneration());
        assertEquals(2, fixture.endpoint().staged.get());

        fixture.source()
                .publish(fixture.targetRid(), request.fence(), Duration.ofSeconds(2))
                .toCompletableFuture()
                .join();

        assertEquals(1, fixture.endpoint().published.get());
    }

    @Test
    void actorAttemptFollowsLocationRuntimeSectionTen() {
        var fixture =
                fixture(
                        new CountingEndpoint() {
                            @Override
                            public CompletionStage<Void> stage(
                                    ZLinkSpotRetireControl.StageRequest request) {
                                if (request.fence().aggregateGeneration() == 2) {
                                    return CompletableFuture.failedFuture(
                                            new IllegalStateException("Restore failed"));
                                }
                                return super.stage(request);
                            }
                        });
        fixture.source()
                .stage(
                        fixture.targetRid(),
                        fixture.request(new byte[] {1}, 1),
                        Duration.ofSeconds(2),
                        STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        var first = readActorAuthority(fixture);
        assertTrue(first.relocation().prepared());
        assertThrows(
                CompletionException.class,
                () ->
                        fixture.source()
                                .stage(
                                        fixture.targetRid(),
                                        fixture.request(new byte[] {1}, 2),
                                        Duration.ofSeconds(2),
                                        STAGE_DEADLINE)
                                .toCompletableFuture()
                                .join());
        var ended = readActorAuthority(fixture).relocation();
        assertEquals(first.relocation().target(), ended.target());
        assertTrue(ended.aborted());
    }

    @Test
    void directJoinRetryAttemptTwoAbortsGenerationOnePreparedFence() {
        Fixture fixture = fixture();
        var firstAttempt = fixture.request(new byte[] {1}, 1);
        fixture.source()
                .stage(fixture.targetRid(), firstAttempt, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        var request = fixture.request(new byte[] {1}, 2);

        fixture.source()
                .stage(fixture.targetRid(), request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();

        fixture.source()
                .abort(fixture.targetRid(), request.fence(), Duration.ofSeconds(2))
                .toCompletableFuture()
                .join();
    }

    @Test
    void boundRelocationWithNoPriorPeerWaitsForNativeAdmissionAndFirstPushSucceeds()
            throws Exception {
        try (var nativeRoute =
                new systems.zlink.framework.runtime.binding.ZLinkNativeSessionRouteFixture()) {
            var ready = nativeRoute.routeReady();
            assertFalse(ready.isDone());
            var deadlines = new java.util.ArrayList<Runnable>();
            Fixture f = fixture(new CountingEndpoint(), false, ready, deadlines);
            var request = f.boundRequest(nativeRoute.sessionOwnerGeneration());
            var staged =
                    f.source
                            .stage(f.targetRid, request, Duration.ofSeconds(2), STAGE_DEADLINE)
                            .toCompletableFuture();
            f.routeWaitStarted.join();
            assertEquals(
                    List.of(
                            Map.entry(
                                    RoutingId.from("session-owner"),
                                    nativeRoute.sessionOwnerGeneration())),
                    f.securedRoutes);
            assertFalse(staged.isDone());
            assertFalse(f.targetCommands.contains(ServiceRecord.RELOCATION_READY_FIELD_NUMBER));
            nativeRoute.connect();
            staged.get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertTrue(f.targetCommands.contains(ServiceRecord.RELOCATION_READY_FIELD_NUMBER));
            f.source
                    .publish(f.targetRid, request.fence(), Duration.ofSeconds(2))
                    .toCompletableFuture()
                    .join();
            assertEquals(1, f.endpoint.published.get());
            nativeRoute.firstPush();
        }
    }

    @Test
    void boundRelocationWithholdsReadyUntilSessionOwnerRouteIsReady() throws Exception {
        var route = new CompletableFuture<Void>();
        var deadlines = new java.util.ArrayList<Runnable>();
        Fixture f = fixture(new CountingEndpoint(), false, route, deadlines);
        var staged =
                f.source
                        .stage(f.targetRid, f.boundRequest(), Duration.ofSeconds(2), STAGE_DEADLINE)
                        .toCompletableFuture();
        f.routeWaitStarted.join();
        assertEquals(1, f.endpoint.staged.get());
        assertEquals(List.of(Map.entry(RoutingId.from("session-owner"), 13L)), f.securedRoutes);
        var carriedPrepare = targetAttempt(f.target, f.boundRequest().fence()).prepare();
        assertEquals(
                STAGE_DEADLINE.toEpochMilli(),
                carriedPrepare.deadlineUnixMs(),
                "command 40 must carry the source deadline unchanged");
        assertFalse(staged.isDone(), "relay-ready must wait for the Session owner route");
        assertFalse(f.targetCommands.contains(ServiceRecord.RELOCATION_READY_FIELD_NUMBER));
        assertEquals(0, f.prepareInvocations.get());
        route.complete(null);
        staged.join();
        assertEquals(1, f.prepareInvocations.get());
        assertTrue(f.targetCommands.contains(ServiceRecord.RELOCATION_READY_FIELD_NUMBER));
        assertEquals(
                0, f.endpoint.published.get(), "route readiness alone must not commit or publish");
    }

    @Test
    void sourceDeadlineFailsAssemblyAfterPrepareTakeover() {
        var deadlines = new java.util.ArrayList<Runnable>();
        var accepted = new CompletableFuture<CompletionStage<Void>>();
        CountingEndpoint endpoint =
                new CountingEndpoint() {
                    @Override
                    public CompletionStage<Boolean> beginPrepare(
                            UUID id,
                            Instant arrivedAt,
                            CompletionStage<Void> terminal,
                            Runnable superseded) {
                        accepted.complete(terminal);
                        return CompletableFuture.completedFuture(true);
                    }
                };
        Fixture f = fixture(endpoint, false, null, deadlines);
        var request = f.request(new byte[] {1});
        var prepare = prepare(f, request);
        var reply =
                ZLinkCanonicalRelocationProtocolTest.applyControl(
                                f.target,
                                f.sourceRid,
                                1L,
                                ServiceRecord.RELOCATION_PREPARE_FIELD_NUMBER,
                                ZLinkCanonicalRelocationProtocolTest.encodePrepare(prepare))
                        .toCompletableFuture();
        var attempt = targetAttempt(f.target, request.fence());
        var assembly = attempt.assembler().assembled().toCompletableFuture();
        assertSame(attempt.terminal(), accepted.getNow(null));
        assertEquals(STAGE_DEADLINE.toEpochMilli(), prepare.deadlineUnixMs());
        assertFalse(assembly.isDone(), "the state chunk is withheld after takeover");
        assertFalse(reply.isDone());

        List.copyOf(deadlines).forEach(Runnable::run);

        assertTrue(
                assembly.isCompletedExceptionally(),
                () ->
                        "assembly still pending after advancing the source deadline; scheduled tasks: "
                                + deadlines.size());
        var failure = assertThrows(java.util.concurrent.CompletionException.class, assembly::join);
        var classified = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
        assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, classified.kind());
        var failed = ZLinkCanonicalRelocationProtocolTest.decodeFailed(reply.join());
        assertEquals(FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT_VALUE, failed.failureCode());
        assertEquals(0, endpoint.staged.get());
        assertEquals(0, f.prepareInvocations.get());
    }

    @Test
    void sourceDeadlineFailsRouteWaitAndDiscardsStaging() {
        var route = new CompletableFuture<Void>();
        var deadlines = new java.util.ArrayList<Runnable>();
        var endpoint = new CountingEndpoint();
        Fixture f = fixture(endpoint, false, route, deadlines);
        var staged = relocate(f, f.boundRequest()).toCompletableFuture();
        f.routeWaitStarted.join();
        assertFalse(f.targetCommands.contains(ServiceRecord.RELOCATION_READY_FIELD_NUMBER));
        assertFalse(staged.isDone());
        assertEquals(0, f.prepareInvocations.get(), "route waiting must not prepare authority");
        assertEquals(1, deadlines.size());
        deadlines.get(0).run();
        var failure = assertThrows(java.util.concurrent.CompletionException.class, staged::join);
        var timeout =
                assertInstanceOf(java.util.concurrent.TimeoutException.class, failure.getCause());
        var classified = assertInstanceOf(ZLinkFrameworkException.class, timeout.getCause());
        assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, classified.kind());
        assertEquals(
                FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT_VALUE,
                ZLinkRequestFailureMapping.causeCode(classified));
        assertTrue(f.targetCommands.contains(ServiceRecord.RELOCATION_FAILED_FIELD_NUMBER));
        assertEquals(1, endpoint.aborted.get());
        assertTrue(route.isCancelled(), "deadline must remove the outstanding route observation");
        assertEquals(0, endpoint.published.get());
        assertEquals(
                0, f.prepareInvocations.get(), "route deadline must leave authority unprepared");
    }

    @Test
    void targetAdmissionSealCancelsOutstandingSessionRouteObservation() {
        var route = new CompletableFuture<Void>();
        var deadlines = new java.util.ArrayList<Runnable>();
        Fixture f = fixture(new CountingEndpoint(), false, route, deadlines);
        var staged =
                f.source
                        .stage(f.targetRid, f.boundRequest(), Duration.ofSeconds(2), STAGE_DEADLINE)
                        .toCompletableFuture();
        f.routeWaitStarted.join();
        assertFalse(f.targetCommands.contains(ServiceRecord.RELOCATION_READY_FIELD_NUMBER));
        assertFalse(staged.isDone());
        f.target.sealAcceptedTargetRelocations().toCompletableFuture().join();
        assertTrue(route.isCancelled());
        assertThrows(java.util.concurrent.CompletionException.class, staged::join);
        assertTrue(f.targetCommands.contains(ServiceRecord.RELOCATION_FAILED_FIELD_NUMBER));
        assertEquals(1, f.endpoint.aborted.get());
        assertFalse(f.targetCommands.contains(ServiceRecord.RELOCATION_READY_FIELD_NUMBER));
    }

    @Test
    void rejectedPrepareDeadlineResumesSourceWithoutStore() {
        assertPrepareDeadlineResumesSourceWithoutStore(true);
    }

    @Test
    void sourcePrepareDeadlineResumesSourceWithoutStore() {
        assertPrepareDeadlineResumesSourceWithoutStore(false);
    }

    private void assertPrepareDeadlineResumesSourceWithoutStore(boolean targetRejects) {
        var unavailable = new java.util.concurrent.atomic.AtomicBoolean();
        var storeRead = new CompletableFuture<Void>();
        var releaseRead = new CompletableFuture<Void>();
        var delegate = new ZLinkInMemoryLocationRepository(STORE_CLOCK);
        var deadline = new java.util.concurrent.TimeoutException("source prepare deadline");
        var locations =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("read") && unavailable.get()) {
                                        if (!targetRejects)
                                            return CompletableFuture.failedFuture(deadline);
                                        storeRead.complete(null);
                                        return releaseRead.thenCompose(
                                                ignored ->
                                                        CompletableFuture.failedFuture(deadline));
                                    }
                                    try {
                                        return method.invoke(delegate, args);
                                    } catch (InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        var endpoint =
                new CountingEndpoint() {
                    @Override
                    public CompletionStage<Void> stage(
                            ZLinkSpotRetireControl.StageRequest request) {
                        unavailable.set(true);
                        return CompletableFuture.failedFuture(
                                new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                                        "target prepare deadline"));
                    }
                };
        var fixture =
                fixture(
                        endpoint,
                        false,
                        null,
                        null,
                        null,
                        java.util.function.UnaryOperator.identity(),
                        locations);
        var request = fixture.request(new byte[] {1});
        unavailable.set(!targetRejects);
        var resumed = new CompletableFuture<Void>();
        var result =
                ZLinkRelocationHandOff.relocate(
                        fixture.source,
                        request,
                        ignored -> CompletableFuture.completedFuture(null),
                        Duration.ofSeconds(2),
                        STAGE_DEADLINE,
                        new ZLinkRelocationMetricOperation(request, System.nanoTime()),
                        () ->
                                locations
                                        .read(fixture.authorityKey, () -> false)
                                        .thenAccept(ignored -> {}),
                        () -> {
                            resumed.complete(null);
                            return resumed;
                        },
                        () -> CompletableFuture.completedFuture(null),
                        ignored -> CompletableFuture.completedFuture(null));
        try {
            CompletableFuture.anyOf(resumed, storeRead)
                    .orTimeout(30, java.util.concurrent.TimeUnit.SECONDS)
                    .join();
            assertTrue(resumed.isDone(), "explicit PREPARE failure resumes the source");
        } finally {
            releaseRead.complete(null);
        }
        var failure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () -> result.toCompletableFuture().join());
        var cause =
                assertInstanceOf(java.util.concurrent.TimeoutException.class, failure.getCause());
        if (!targetRejects) {
            org.junit.jupiter.api.Assertions.assertSame(deadline, cause);
            assertEquals(null, fixture.sentPrepare.get());
        } else {
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, cause.getCause()).kind());
        }
    }

    @Test
    void failedPrepareRepliesAfterCleanup() {
        assertFailedPrepareRepliesAfterCleanup(false);
    }

    @Test
    void failedPrepareRepliesAfterFailedCleanup() {
        assertFailedPrepareRepliesAfterCleanup(true);
    }

    private void assertFailedPrepareRepliesAfterCleanup(boolean failCleanup) {
        var cleanupEntered = new CompletableFuture<Void>();
        var cleanup = new CompletableFuture<Void>();
        var endpoint =
                new CountingEndpoint() {
                    @Override
                    public CompletionStage<Void> stage(
                            ZLinkSpotRetireControl.StageRequest request) {
                        return CompletableFuture.failedFuture(
                                new IllegalStateException("restore rejected"));
                    }

                    @Override
                    public CompletionStage<Void> endPrepare(
                            UUID id, CompletionStage<Void> terminal) {
                        cleanupEntered.complete(null);
                        return cleanup;
                    }
                };
        var fixture = fixture(endpoint);
        var staged =
                fixture.source
                        .stage(
                                fixture.targetRid,
                                fixture.request(new byte[] {1}),
                                Duration.ofSeconds(2),
                                STAGE_DEADLINE)
                        .toCompletableFuture();
        try {
            cleanupEntered.orTimeout(30, java.util.concurrent.TimeUnit.SECONDS).join();
            assertFalse(
                    fixture.target.targets.values().iterator().next().ready().isDone(),
                    "PREPARE failure follows target cleanup");
        } finally {
            if (failCleanup)
                cleanup.completeExceptionally(new IllegalStateException("cleanup failed"));
            else cleanup.complete(null);
        }
        var rejection =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () -> staged.orTimeout(30, java.util.concurrent.TimeUnit.SECONDS).join());
        assertInstanceOf(ZLinkFrameworkException.class, rejection.getCause().getCause());
        assertTrue(fixture.targetCommands.contains(ServiceRecord.RELOCATION_FAILED_FIELD_NUMBER));
    }

    @Test
    void failedPreparePreservesItsCauseWhenCleanupThrows() {
        var fixture =
                fixture(
                        new CountingEndpoint() {
                            @Override
                            public CompletionStage<Void> stage(
                                    ZLinkSpotRetireControl.StageRequest request) {
                                return CompletableFuture.failedFuture(
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                                                "target prepare deadline"));
                            }

                            @Override
                            public CompletionStage<Void> endPrepare(
                                    UUID id, CompletionStage<Void> terminal) {
                                throw new IllegalStateException("cleanup rejected");
                            }
                        });
        var answer = relocate(fixture, fixture.request(new byte[] {1})).toCompletableFuture();
        var failure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () -> answer.orTimeout(30, java.util.concurrent.TimeUnit.SECONDS).join());
        var timeout =
                assertInstanceOf(java.util.concurrent.TimeoutException.class, failure.getCause());
        assertEquals(
                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                assertInstanceOf(ZLinkFrameworkException.class, timeout.getCause()).kind());
        assertTrue(
                fixture.target.awaitAcceptedTargetRelocations().toCompletableFuture().isDone(),
                "completed PREPARE cleanup releases the target attempt");
        assertTrue(fixture.targetCommands.contains(ServiceRecord.RELOCATION_FAILED_FIELD_NUMBER));
    }

    @Test
    void discardedAttemptAnswersFailedAfterCleanupWhenPrepareSucceeds() {
        var stageEntered = new CompletableFuture<Void>();
        var stageRelease = new CompletableFuture<Void>();
        var cleanupEntered = new CompletableFuture<Void>();
        var cleanup = new CompletableFuture<Void>();
        var fixture =
                fixture(
                        new CountingEndpoint() {
                            @Override
                            public CompletionStage<Void> stage(
                                    ZLinkSpotRetireControl.StageRequest request) {
                                stageEntered.complete(null);
                                return stageRelease;
                            }

                            @Override
                            public CompletionStage<Void> endPrepare(
                                    UUID id, CompletionStage<Void> terminal) {
                                cleanupEntered.complete(null);
                                return cleanup;
                            }
                        });
        var staged =
                fixture.source
                        .stage(
                                fixture.targetRid,
                                fixture.request(new byte[] {1}),
                                Duration.ofSeconds(2),
                                STAGE_DEADLINE)
                        .toCompletableFuture();
        CompletableFuture<Void> sealed = null;
        try {
            stageEntered.orTimeout(30, java.util.concurrent.TimeUnit.SECONDS).join();
            var attempt = fixture.target.targets.values().iterator().next();
            sealed = fixture.target.sealAcceptedTargetRelocations().toCompletableFuture();
            assertNotNull(attempt.publication(), "discard claimed publication");
            stageRelease.complete(null);
            cleanupEntered.orTimeout(30, java.util.concurrent.TimeUnit.SECONDS).join();
            assertFalse(attempt.ready().isDone(), "discarded PREPARE waits for target cleanup");
            assertEquals(
                    0,
                    java.util.Collections.frequency(
                            fixture.targetCommands, ServiceRecord.RELOCATION_READY_FIELD_NUMBER));
        } finally {
            stageRelease.complete(null);
            cleanup.complete(null);
        }
        if (sealed != null) sealed.orTimeout(30, java.util.concurrent.TimeUnit.SECONDS).join();
        assertThrows(
                CompletionException.class,
                () -> staged.orTimeout(30, java.util.concurrent.TimeUnit.SECONDS).join());
        assertEquals(
                1,
                java.util.Collections.frequency(
                        fixture.targetCommands, ServiceRecord.RELOCATION_FAILED_FIELD_NUMBER));
        assertEquals(
                0,
                java.util.Collections.frequency(
                        fixture.targetCommands, ServiceRecord.RELOCATION_READY_FIELD_NUMBER));
    }

    @Test
    void prepareCompletionSharesStateLaneWithPublicationClaim() {
        var stageEntered = new CompletableFuture<Void>();
        var stageRelease = new CompletableFuture<Void>();
        var fixture =
                fixture(
                        new CountingEndpoint() {
                            @Override
                            public CompletionStage<Void> stage(
                                    ZLinkSpotRetireControl.StageRequest request) {
                                stageEntered.complete(null);
                                return stageRelease;
                            }
                        });
        var staged =
                fixture.source
                        .stage(
                                fixture.targetRid,
                                fixture.request(new byte[] {1}),
                                Duration.ofSeconds(2),
                                STAGE_DEADLINE)
                        .toCompletableFuture();
        CompletableFuture<Boolean> completedOnLane;
        try {
            stageEntered.orTimeout(30, java.util.concurrent.TimeUnit.SECONDS).join();
            var attempt = fixture.target.targets.values().iterator().next();
            // A dependent of ready runs on the thread, and in the lane turn, that completes it.
            completedOnLane =
                    attempt.ready()
                            .thenApply(
                                    ignored ->
                                            systems.zlink.framework.runtime.internal.execution
                                                            .ZLinkStateLane.current()
                                                    != null);
        } finally {
            stageRelease.complete(null);
        }
        assertTrue(
                completedOnLane.orTimeout(30, java.util.concurrent.TimeUnit.SECONDS).join(),
                "PREPARE completion and publication claim share the attempt state lane");
        staged.orTimeout(30, java.util.concurrent.TimeUnit.SECONDS).join();
        assertEquals(
                1,
                java.util.Collections.frequency(
                        fixture.targetCommands, ServiceRecord.RELOCATION_READY_FIELD_NUMBER));
        assertEquals(
                0,
                java.util.Collections.frequency(
                        fixture.targetCommands, ServiceRecord.RELOCATION_FAILED_FIELD_NUMBER));
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "true,false",
        "true,true",
        "false,false",
        "false,true"
    })
    void earlyCutoverStillReceivesOnePrepareReply(boolean succeeds, boolean sealed) {
        var stageEntered = new CompletableFuture<Void>();
        var stageRelease = new CompletableFuture<Void>();
        var cleanupEntered = new CompletableFuture<Void>();
        var cleanup = new CompletableFuture<Void>();
        var fixture =
                fixture(
                        new CountingEndpoint() {
                            @Override
                            public CompletionStage<Void> stage(
                                    ZLinkSpotRetireControl.StageRequest request) {
                                stageEntered.complete(null);
                                return stageRelease;
                            }

                            @Override
                            public CompletionStage<Void> endPrepare(
                                    UUID id, CompletionStage<Void> terminal) {
                                cleanupEntered.complete(null);
                                return cleanup;
                            }
                        });
        var staged =
                fixture.source
                        .stage(
                                fixture.targetRid,
                                fixture.request(new byte[] {1}),
                                Duration.ofSeconds(2),
                                STAGE_DEADLINE)
                        .toCompletableFuture();
        try {
            stageEntered.orTimeout(30, java.util.concurrent.TimeUnit.SECONDS).join();
            var attempt = fixture.target.targets.values().iterator().next();
            // Added first, so these run after what CUTOVER and the stop add: the preparation ends
            // only when the terminal has settled, and it still gives the answer.
            var settled = attempt.terminal().handle((ignored, failure) -> null);
            var preparedLast =
                    attempt.prepared()
                            .thenRun(
                                    () -> {
                                        if (sealed)
                                            settled.orTimeout(
                                                            30,
                                                            java.util.concurrent.TimeUnit.SECONDS)
                                                    .join();
                                    });
            var prepare = attempt.prepare();
            var cutover =
                    new ZLinkCanonicalRelocationProtocol.Cutover(
                            prepare.id(),
                            prepare.targetAttemptGeneration(),
                            prepare.coordinator(),
                            ZLinkCanonicalRelocationProtocol.SOURCE,
                            prepare.object(),
                            0,
                            0);
            var earlyCutover =
                    fixture.target
                            .applyRecord(
                                    fixture.sourceRid,
                                    ZLinkCanonicalRelocationProtocol.buildCutover(cutover),
                                    new byte[0],
                                    com.google.protobuf.ByteString.EMPTY)
                            .toCompletableFuture();
            assertNotNull(attempt.receivedCutover(), "early CUTOVER claimed publication");
            // A target that stops after CUTOVER does not discard the attempt (relocation §4.4).
            if (sealed) fixture.target.sealAcceptedTargetRelocations();
            if (succeeds) {
                // The terminal waits for this cleanup.
                cleanup.complete(null);
                stageRelease.complete(null);
                staged.orTimeout(30, java.util.concurrent.TimeUnit.SECONDS).join();
                earlyCutover.orTimeout(30, java.util.concurrent.TimeUnit.SECONDS).join();
                preparedLast.orTimeout(30, java.util.concurrent.TimeUnit.SECONDS).join();
                assertEquals(
                        1,
                        java.util.Collections.frequency(
                                fixture.targetCommands,
                                ServiceRecord.RELOCATION_READY_FIELD_NUMBER));
                assertEquals(
                        0,
                        java.util.Collections.frequency(
                                fixture.targetCommands,
                                ServiceRecord.RELOCATION_FAILED_FIELD_NUMBER));
            } else {
                stageRelease.completeExceptionally(
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.UNAVAILABLE, "restore rejected"));
                cleanupEntered.orTimeout(30, java.util.concurrent.TimeUnit.SECONDS).join();
                assertFalse(attempt.ready().isDone(), "PREPARE failure follows target cleanup");
                cleanup.complete(null);
                var rejection =
                        assertThrows(
                                CompletionException.class,
                                () ->
                                        staged.orTimeout(30, java.util.concurrent.TimeUnit.SECONDS)
                                                .join());
                assertEquals(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        assertInstanceOf(
                                        ZLinkFrameworkException.class,
                                        rejection.getCause().getCause())
                                .kind());
                assertEquals(
                        1,
                        java.util.Collections.frequency(
                                fixture.targetCommands,
                                ServiceRecord.RELOCATION_FAILED_FIELD_NUMBER));
                assertEquals(
                        0,
                        java.util.Collections.frequency(
                                fixture.targetCommands,
                                ServiceRecord.RELOCATION_READY_FIELD_NUMBER));
            }
        } finally {
            stageRelease.complete(null);
            cleanup.complete(null);
        }
    }

    @Test
    void targetDrainWaitsForAdmissionResourceCleanup() throws Exception {
        var cleanupEntered = new CompletableFuture<Void>();
        var cleanup = new CompletableFuture<Void>();
        CountingEndpoint endpoint =
                new CountingEndpoint() {
                    @Override
                    public CompletionStage<Void> endPrepare(
                            UUID relocationId, CompletionStage<Void> terminal) {
                        cleanupEntered.complete(null);
                        return cleanup;
                    }
                };
        Fixture fixture = fixture(endpoint);
        var request = fixture.request(new byte[] {1});
        fixture.source
                .stage(fixture.targetRid, request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        var publishing =
                fixture.source.publish(fixture.targetRid, request.fence(), Duration.ofSeconds(2));
        cleanupEntered.get(2, java.util.concurrent.TimeUnit.SECONDS);
        var drain = fixture.target.awaitAcceptedTargetRelocations().toCompletableFuture();
        try {
            assertThrows(
                    java.util.concurrent.TimeoutException.class,
                    () -> drain.get(100, java.util.concurrent.TimeUnit.MILLISECONDS),
                    "the target owns its resources until terminal cleanup finishes");
        } finally {
            cleanup.complete(null);
        }
        drain.get(2, java.util.concurrent.TimeUnit.SECONDS);
        publishing.toCompletableFuture().get(2, java.util.concurrent.TimeUnit.SECONDS);
    }

    @Test
    void targetDrainWaitsForAcceptedPublication() {
        var publicationEntered = new CompletableFuture<Void>();
        CompletableFuture<Void> publication = new CompletableFuture<>();
        CountingEndpoint endpoint =
                new CountingEndpoint() {
                    @Override
                    public CompletionStage<Void> publish(
                            ZLinkSpotRetireControl.StageRequest request,
                            ZLinkTargetRelocationReplies completions) {
                        super.publish(request, completions);
                        publicationEntered.complete(null);
                        return publication;
                    }
                };
        Fixture fixture = fixture(endpoint);
        ZLinkSpotRetireControl.StageRequest request = fixture.request(new byte[] {1});

        fixture.source
                .stage(fixture.targetRid, request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        CompletionStage<Void> publishing =
                fixture.source.publish(fixture.targetRid, request.fence(), Duration.ofSeconds(2));
        CompletionStage<Void> drain = fixture.target.awaitAcceptedTargetRelocations();

        publicationEntered.join();
        assertEquals(1, endpoint.published.get());
        assertFalse(drain.toCompletableFuture().isDone(), "accepted publication must hold drain");
        publication.complete(null);
        publishing.toCompletableFuture().join();
        drain.toCompletableFuture().join();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(
            value = ZLinkFrameworkErrorKind.class,
            names = {"SHUTTING_DOWN", "UNAVAILABLE"})
    void subsequentJoinReceivesTheTargetPublicationFailure(ZLinkFrameworkErrorKind kind) {
        var entered = new CompletableFuture<Void>();
        var reply = new CompletableFuture<Void>();
        var fixture =
                fixture(
                        new CountingEndpoint() {
                            @Override
                            public CompletionStage<Void> publish(
                                    ZLinkSpotRetireControl.StageRequest request,
                                    ZLinkTargetRelocationReplies completions) {
                                entered.complete(null);
                                return reply;
                            }
                        });
        var request = fixture.request(new byte[] {1});
        fixture.source
                .stage(fixture.targetRid, request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        var publishing =
                fixture.source.publish(fixture.targetRid, request.fence(), Duration.ofSeconds(2));
        entered.join();
        var signal = fixture.target.targetPublication(request.fence().aggregateId()).orElseThrow();
        var join =
                ZLinkActorJoinCanonicalAdapter.waitForPublication(
                        signal,
                        System.nanoTime() + Duration.ofSeconds(5).toNanos(),
                        System::nanoTime);
        assertFalse(join.isDone());
        reply.completeExceptionally(new ZLinkFrameworkException(kind, "Join cleanup stopped"));
        var failure = assertThrows(CompletionException.class, join::join);
        var cause = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
        assertEquals(kind, cause.kind());
        publishing.handle((ignored, error) -> null).toCompletableFuture().join();
    }

    @Test
    void drainingTargetRepliesFailedWithoutAdmittingPrepare() throws Exception {
        assertTargetRefusesPrepare(false);
    }

    @Test
    void hostSealedServingTargetRepliesFailedWithoutAdmittingPrepare() throws Exception {
        assertTargetRefusesPrepare(true);
    }

    private void assertTargetRefusesPrepare(boolean hostSealed) throws Exception {
        var drains =
                new systems.zlink.framework.runtime.internal.drain.ZLinkMeshDrainCoordinator(
                        List.of("mesh"));
        Fixture fixture =
                fixture(new CountingEndpoint(), false, null, null, () -> drains.isSealed("mesh"));
        var request = fixture.request(new byte[] {1});
        fixture.source
                .stage(fixture.targetRid, request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        var accepted = targetAttempt(fixture.target, request.fence()).prepare();
        if (hostSealed) drains.sealAll();
        else fixture.targetState.set(MeshNodeState.DRAINING);
        var late =
                new ZLinkCanonicalRelocationProtocol.Prepare(
                        UUID.randomUUID(),
                        accepted.targetAttemptGeneration(),
                        accepted.coordinator(),
                        accepted.target(),
                        accepted.initiatorRole(),
                        accepted.object(),
                        accepted.sourceNodeRid(),
                        accepted.sourceNodeGeneration(),
                        accepted.manifest(),
                        accepted.applicationVersion(),
                        accepted.deadlineUnixMs());
        byte[] encoded = ZLinkCanonicalRelocationProtocolTest.encodePrepare(late);

        byte[] reply =
                ZLinkCanonicalRelocationProtocolTest.applyControl(
                                fixture.target,
                                fixture.sourceRid,
                                2L,
                                ServiceRecord.RELOCATION_PREPARE_FIELD_NUMBER,
                                encoded)
                        .toCompletableFuture()
                        .get(
                                PREPARE_REPLY_WAIT.toMillis(),
                                java.util.concurrent.TimeUnit.MILLISECONDS);
        var failed = ZLinkCanonicalRelocationProtocolTest.decodeFailed(reply);
        assertEquals(late.id(), failed.id());
        assertEquals(FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE, failed.failureCode());
        assertEquals(1, fixture.endpoint.staged.get());

        byte[] repeatedReply =
                ZLinkCanonicalRelocationProtocolTest.applyControl(
                                fixture.target,
                                fixture.sourceRid,
                                3L,
                                ServiceRecord.RELOCATION_PREPARE_FIELD_NUMBER,
                                encoded)
                        .toCompletableFuture()
                        .join();
        assertEquals(
                ServiceRecord.RELOCATION_FAILED_FIELD_NUMBER,
                ZLinkCanonicalRelocationProtocolTest.command(repeatedReply));
        assertEquals(failed, ZLinkCanonicalRelocationProtocolTest.decodeFailed(repeatedReply));
        assertFalse(fixture.targetCommands.contains(ServiceRecord.RELOCATION_FAILED_FIELD_NUMBER));

        Fixture rejectedSource = fixture();
        rejectedSource.targetState.set(MeshNodeState.DRAINING);
        RuntimeException sourceFailure =
                assertThrows(
                        RuntimeException.class,
                        () ->
                                relocate(rejectedSource, rejectedSource.request(new byte[] {1}))
                                        .toCompletableFuture()
                                        .join());
        ZLinkFrameworkException frameworkFailure =
                assertInstanceOf(ZLinkFrameworkException.class, sourceFailure.getCause());
        assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, frameworkFailure.kind());
        assertEquals(0, rejectedSource.endpoint.staged.get());
        fixture.target.sealAcceptedTargetRelocations().toCompletableFuture().join();
    }

    private static final AtomicReference<IntConsumer> canonicalControlHook =
            new AtomicReference<>();

    @Test
    void prepareReadyAndOneWayCutoverAreTheOnlyAttemptTransitions() {
        RoutingId sourceRid = RoutingId.from("source-node");
        RoutingId targetRid = RoutingId.from("target-node");
        String actorId = "actor-a";
        String authorityKey = ZLinkAuthorityKeyCodec.actor(actorId);
        var locations = new ZLinkProviderLocationRepository(new ZLinkInMemoryLocationStore());
        ZLinkLocationOwnerToken sourceOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                locations
                                        .claimOwnerLease("source-owner", Duration.ofMinutes(5))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        ZLinkLocationOwnerToken targetOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                locations
                                        .claimOwnerLease("target-owner", Duration.ofMinutes(5))
                                        .toCompletableFuture()
                                        .join())
                        .token();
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
        AtomicInteger commitAttempts = new AtomicInteger();
        ZLinkLocationRepository retryingLocations =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if (ZLinkAggregateRelocationCoordinatorTestAccess
                                                    .isStandaloneCommit(method, args)
                                            && commitAttempts.getAndIncrement() == 0) {
                                        return CompletableFuture.failedFuture(
                                                new IllegalStateException(
                                                        "transient Location Store failure"));
                                    }
                                    try {
                                        return method.invoke(locations, args);
                                    } catch (InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        var coordinator =
                new ZLinkAggregateRelocationCoordinator(retryingLocations, ignored -> true);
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
        AtomicReference<ZLinkCanonicalRelocationStateMachine> source = new AtomicReference<>();
        AtomicReference<ZLinkCanonicalRelocationStateMachine> target = new AtomicReference<>();
        var sourceCommands = new CopyOnWriteArrayList<Integer>();
        var targetCommands = new CopyOnWriteArrayList<Integer>();
        CountingEndpoint endpoint = new CountingEndpoint();
        source.set(
                new ZLinkCanonicalRelocationStateMachine(
                        node(
                                sourceRid,
                                11,
                                target,
                                sourceCommands,
                                new AtomicReference<>(MeshNodeState.READY),
                                CompletableFuture.completedFuture(null),
                                new CopyOnWriteArrayList<>(),
                                targetCommands),
                        "mesh",
                        "source-entry",
                        retryingLocations,
                        coordinator,
                        new CountingEndpoint()));
        target.set(
                new ZLinkCanonicalRelocationStateMachine(
                        node(targetRid, 12, source, targetCommands),
                        "mesh",
                        "target-entry",
                        retryingLocations,
                        coordinator,
                        endpoint));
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
                                        1,
                                        actorId,
                                        "actor-type",
                                        true,
                                        sourceSnapshot.objectGeneration(),
                                        sourceSnapshot.authorityOwnerGeneration())),
                        List.of());

        source.get()
                .stage(targetRid, request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        source.get()
                .relay(
                        targetRid,
                        request.fence(),
                        ZLinkCanonicalRelocationProtocolTest.frozenPayload(new byte[] {1, 2, 3}),
                        Duration.ofSeconds(2))
                .toCompletableFuture()
                .join();
        source.get()
                .publish(targetRid, request.fence(), Duration.ofSeconds(2))
                .toCompletableFuture()
                .join();

        assertEquals(
                List.of(
                        ServiceRecord.RELOCATION_PREPARE_FIELD_NUMBER,
                        ServiceRecord.RELOCATION_STATE_FIELD_NUMBER,
                        ServiceRecord.RELOCATION_DATA_FIELD_NUMBER,
                        ServiceRecord.RELOCATION_CUTOVER_FIELD_NUMBER),
                sourceCommands);
        assertEquals(List.of(ServiceRecord.RELOCATION_READY_FIELD_NUMBER), targetCommands);
        assertEquals(1, endpoint.staged.get());
        assertEquals(1, endpoint.published.get());
        assertEquals(1, endpoint.relayed.get());
        assertEquals(
                2,
                commitAttempts.get(),
                "the target retries the same CAS fence after a retryable failure");
        ZLinkAuthoritySnapshot published =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        locations.read(authorityKey, OPEN).toCompletableFuture().join());
        assertEquals(
                targetOwner.ownerId(),
                published.ownerId(),
                "only the target command handler performs the owner CAS");
    }

    /**
     * Spec 15 §4.2: the target's advertised relocation state chunk receive limit additionally
     * bounds this relocation's chunk size — proven by observing more command 52 chunks for a small
     * advertised limit than for the unadvertised (node-budget-only) baseline over an identical
     * payload.
     */
    @Test
    void advertisedReceiveChunkLimitIsAppliedAsAMinimumOnTheSourceChunkPlan() {
        byte[] payload = new byte[20];
        java.util.Arrays.fill(payload, (byte) 7);

        Fixture unadvertised = fixture();
        var baselineRequest = unadvertised.requestWithAdvertisedLimit(payload, 0L);
        unadvertised
                .source
                .stage(
                        unadvertised.targetRid,
                        baselineRequest,
                        Duration.ofSeconds(2),
                        STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        long baselineChunks =
                unadvertised.sourceCommands.stream()
                        .filter(command -> command == ServiceRecord.RELOCATION_STATE_FIELD_NUMBER)
                        .count();

        Fixture advertised = fixture();
        var boundedRequest = advertised.requestWithAdvertisedLimit(payload, 4L);
        advertised
                .source
                .stage(advertised.targetRid, boundedRequest, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        long boundedChunks =
                advertised.sourceCommands.stream()
                        .filter(command -> command == ServiceRecord.RELOCATION_STATE_FIELD_NUMBER)
                        .count();

        int rootLength = unadvertised.root(payload).length;
        long expectedBoundedChunks = (rootLength + 3) / 4;
        assertEquals(
                1,
                baselineChunks,
                "the encoded relocation root fits in one chunk under the node" + " budget alone");
        assertEquals(
                expectedBoundedChunks,
                boundedChunks,
                "a 4-byte advertised limit splits the same root into ceil(len/4)" + " chunks");
        assertTrue(
                boundedChunks > baselineChunks,
                "the advertised limit measurably increases the chunk count");
    }

    @Test
    void wireFailureCodeMapsAChecksumFailureToRelocationDataLost() {
        assertEquals(
                FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST_VALUE,
                ZLinkCanonicalRelocationStateMachine.wireFailureCode(
                        new systems.zlink.framework.errors.ZLinkFrameworkException(
                                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.DATA_LOST,
                                "relocation base payload checksum differs from the "
                                        + "manifest")));
    }

    @Test
    void readyReplyReentrySharesThePreparedTargetForTheFence() throws Exception {
        Fixture fixture = fixture();
        var request = fixture.request(new byte[] {1});
        var reentrantReply = new CompletableFuture<byte[]>();
        var reentrantAttempt =
                new AtomicReference<ZLinkCanonicalRelocationStateMachine.TargetAttempt>();
        canonicalControlHook.set(
                command -> {
                    if (command == ServiceRecord.RELOCATION_READY_FIELD_NUMBER) {
                        var attempt = targetAttempt(fixture.target, request.fence());
                        reentrantAttempt.set(attempt);
                        ZLinkCanonicalRelocationProtocolTest.applyControl(
                                        fixture.target,
                                        fixture.sourceRid,
                                        2L,
                                        ServiceRecord.RELOCATION_PREPARE_FIELD_NUMBER,
                                        ZLinkCanonicalRelocationProtocolTest.encodePrepare(
                                                attempt.prepare()))
                                .whenComplete(
                                        (reply, failure) -> {
                                            if (failure == null) reentrantReply.complete(reply);
                                            else reentrantReply.completeExceptionally(failure);
                                        });
                    }
                });
        try {
            fixture.source
                    .stage(fixture.targetRid, request, Duration.ofSeconds(2), STAGE_DEADLINE)
                    .toCompletableFuture()
                    .join();
            var ready =
                    ZLinkCanonicalRelocationProtocolTest.decodeReady(
                            reentrantReply.get(2, java.util.concurrent.TimeUnit.SECONDS));
            assertEquals(request.fence().aggregateId(), ready.id());
            assertSame(targetAttempt(fixture.target, request.fence()), reentrantAttempt.get());
            assertEquals(1, fixture.endpoint.staged.get());
            assertEquals(
                    List.of(ServiceRecord.RELOCATION_READY_FIELD_NUMBER), fixture.targetCommands);
        } finally {
            canonicalControlHook.set(null);
        }
    }

    @Test
    void completedTargetPublishPrefixReentrySubmitsTheFenceOnlyOnce() throws Exception {
        Fixture fixture = fixture();
        var request = fixture.request(new byte[] {1, 2, 3});
        var reentered = observePublicationOnEndpointReentry(fixture, request);

        fixture.source
                .stage(fixture.targetRid, request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        fixture.source
                .relay(
                        fixture.targetRid,
                        request.fence(),
                        ZLinkCanonicalRelocationProtocolTest.frozenPayload(new byte[] {1, 2, 3}),
                        Duration.ofSeconds(2))
                .toCompletableFuture()
                .join();
        fixture.source
                .publish(fixture.targetRid, request.fence(), Duration.ofSeconds(2))
                .toCompletableFuture()
                .join();

        assertTrue(reentered.get());
        assertEquals(
                1,
                fixture.endpoint.published.get(),
                "the completed target prefix must not submit the same fence twice");
    }

    @Test
    void completedStagePublishReentrySubmitsTheRetireEndpointOnlyOnce() throws Exception {
        Fixture fixture = fixture();
        var request = fixture.request(new byte[] {1});
        var reentered = observePublicationOnEndpointReentry(fixture, request);

        fixture.source
                .stage(fixture.targetRid, request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        fixture.source
                .publish(fixture.targetRid, request.fence(), Duration.ofSeconds(2))
                .toCompletableFuture()
                .join();

        assertTrue(reentered.get());
        assertEquals(
                1,
                fixture.endpoint.published.get(),
                "inline publish after an empty boundary must observe the retained publication");
    }

    private static AtomicBoolean observePublicationOnEndpointReentry(
            Fixture fixture, ZLinkSpotRetireControl.StageRequest request) {
        AtomicBoolean reentered = new AtomicBoolean();
        fixture.endpoint.onPublish =
                () -> {
                    if (reentered.compareAndSet(false, true)) {
                        var attempt = targetAttempt(fixture.target, request.fence());
                        var publication = attempt.publication();
                        assertNotNull(
                                publication,
                                "the owner claims publication before calling the endpoint");
                        fixture.target
                                .applyRecord(
                                        request.sourceNodeRid(),
                                        ZLinkCanonicalRelocationProtocol.buildCutover(
                                                attempt.receivedCutover()),
                                        null,
                                        com.google.protobuf.ByteString.EMPTY)
                                .toCompletableFuture()
                                .join();
                        assertSame(
                                publication,
                                attempt.publication(),
                                "reentry must preserve the exact owned publication stage");
                    }
                };
        return reentered;
    }

    /**
     * Golden H (canonical-wire-regressions-v2) through the production relay path: the source's
     * CUTOVER (command 34) carries the relayed record count and the CRC-32C over the relayed frozen
     * record bytes in relay order, and the target accepts that boundary as the whole relayed batch
     * (spec 28 §4.4).
     */
    @Test
    void cutoverBoundaryChecksumMatchesCanonicalWireRegression() throws Exception {
        var expected = boundaryGolden();
        var frozenRecords =
                ZLinkCanonicalRelocationProtocolTest.boundaryData().stream()
                        .map(ZLinkCanonicalRelocationProtocol.Data::frozen)
                        .toList();
        var staged = new CopyOnWriteArrayList<WireRecord>();
        CountingEndpoint endpoint =
                new CountingEndpoint() {
                    @Override
                    public CompletionStage<Void> stageRelayedRecord(
                            ZLinkSpotRetireControl.StageRequest request, WireRecord frozenRecord) {
                        staged.add(frozenRecord);
                        return CompletableFuture.completedFuture(null);
                    }
                };
        var sentControls = new CopyOnWriteArrayList<byte[]>();
        Fixture fixture =
                fixture(
                        endpoint,
                        false,
                        null,
                        null,
                        null,
                        source ->
                                (ZLinkInternalMeshNode)
                                        Proxy.newProxyInstance(
                                                ZLinkInternalMeshNode.class.getClassLoader(),
                                                new Class<?>[] {ZLinkInternalMeshNode.class},
                                                (proxy, method, args) -> {
                                                    if (method.getName()
                                                            .equals(
                                                                    "sendCanonicalRelocationControl"))
                                                        sentControls.add(
                                                                (ZLinkCanonicalRelocationProtocolTest
                                                                                .wireFrames(args))
                                                                        .getFirst()
                                                                        .clone());
                                                    try {
                                                        return method.invoke(source, args);
                                                    } catch (InvocationTargetException failure) {
                                                        throw failure.getCause();
                                                    }
                                                }));
        var request = fixture.request(new byte[] {1});

        fixture.source
                .stage(fixture.targetRid, request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        for (WireRecord record : frozenRecords) {
            fixture.source
                    .relay(fixture.targetRid, request.fence(), record, Duration.ofSeconds(2))
                    .toCompletableFuture()
                    .join();
        }
        var prepare = targetAttempt(fixture.target, request.fence()).prepare();
        var rejected = wireRegressionGoldens().required("reject");
        assertEquals(2, rejected.size());
        for (var row : rejected) {
            String name = row.required("name").asText();
            assertTrue(List.of("H.reorderedRecords", "H.framedInput").contains(name), name);
            assertCutoverBoundaryRejected(
                    fixture,
                    prepare,
                    expected.required("boundaryRecordCount").longValue(),
                    row.required("crc32c").longValue());
        }
        assertTrue(staged.isEmpty());
        var published =
                fixture.source
                        .publish(fixture.targetRid, request.fence(), Duration.ofSeconds(2))
                        .toCompletableFuture();

        var cutovers =
                sentControls.stream()
                        .filter(
                                frame ->
                                        ZLinkCanonicalRelocationProtocolTest.command(frame)
                                                == ServiceRecord.RELOCATION_CUTOVER_FIELD_NUMBER)
                        .toList();
        assertEquals(1, cutovers.size());
        var cutover = ZLinkCanonicalRelocationProtocolTest.decodeCutover(cutovers.getFirst());
        assertEquals(expected.path("boundaryRecordCount").asLong(), cutover.boundaryRecordCount());
        assertEquals(expected.path("expectedCrc32c").asLong(), cutover.boundaryChecksumCrc32c());
        published.join();
        assertEquals(1, fixture.endpoint.published.get());
        assertEquals(frozenRecords.size(), staged.size());
        for (int index = 0; index < frozenRecords.size(); index++) {
            assertEquals(frozenRecords.get(index), staged.get(index));
        }
    }

    @Test
    void cutoverChecksReceivedFrozenFieldBytes() throws Exception {
        var fixture =
                fixture(
                        new CountingEndpoint() {
                            @Override
                            public CompletionStage<Void> stageRelayedRecord(
                                    ZLinkSpotRetireControl.StageRequest request,
                                    WireRecord frozenRecord) {
                                return CompletableFuture.completedFuture(null);
                            }
                        });
        var request = fixture.request(new byte[] {1});
        fixture.source
                .stage(fixture.targetRid, request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        var prepare = targetAttempt(fixture.target, request.fence()).prepare();
        var frozen = ZLinkCanonicalRelocationProtocolTest.boundaryData().getFirst().frozen();
        var data =
                ZLinkCanonicalRelocationProtocol.buildData(
                                new ZLinkCanonicalRelocationProtocol.Data(
                                        prepare.id(),
                                        prepare.targetAttemptGeneration(),
                                        prepare.coordinator(),
                                        ZLinkCanonicalRelocationProtocol.SOURCE,
                                        prepare.object(),
                                        frozen))
                        .getRelocationData();
        byte[] normalizedFrozen = frozen.header().toByteArray();
        byte[] receivedFrozen =
                encodedBytes(
                        output -> {
                            output.writeRawBytes(normalizedFrozen);
                            output.writeEnum(
                                    ServiceWireV1.FrozenRecord.OPERATION_KIND_FIELD_NUMBER,
                                    frozen.header().getOperationKindValue());
                        });
        assertEquals(frozen.header(), ServiceWireV1.FrozenRecord.parseFrom(receivedFrozen));
        byte[] receivedData =
                encodedBytes(
                        output -> {
                            data.toBuilder().clearRecord().build().writeTo(output);
                            output.writeByteArray(
                                    ServiceWireV1.RelocationData.RECORD_FIELD_NUMBER,
                                    receivedFrozen);
                        });
        byte[] head =
                encodedBytes(
                        output ->
                                output.writeByteArray(
                                        ServiceWireV1.ServiceRecord.RELOCATION_DATA_FIELD_NUMBER,
                                        receivedData));
        ZLinkCanonicalRelocationProtocolTest.deliverControl(
                        fixture.target,
                        prepare.sourceNodeRid(),
                        List.of(
                                systems.zlink.framework.testfixtures.ZLinkWireFiles.serviceRecord(
                                        head, frozen.payload())))
                .toCompletableFuture()
                .join();

        var receivedCrc = new CRC32C();
        receivedCrc.update(receivedFrozen);
        var normalizedCrc = new CRC32C();
        normalizedCrc.update(normalizedFrozen);
        assertNotEquals(receivedCrc.getValue(), normalizedCrc.getValue());
        assertCutoverBoundaryRejected(fixture, prepare, 1, normalizedCrc.getValue());
        deliverBoundaryCutover(fixture, prepare, 1, receivedCrc.getValue())
                .toCompletableFuture()
                .join();
        assertEquals(1, fixture.endpoint.published.get());
    }

    private static void assertCutoverBoundaryRejected(
            Fixture fixture,
            ZLinkCanonicalRelocationProtocol.Prepare prepare,
            long count,
            long checksum) {
        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                deliverBoundaryCutover(fixture, prepare, count, checksum)
                                        .toCompletableFuture()
                                        .join());
        var cause = assertInstanceOf(IllegalStateException.class, failure.getCause());
        assertEquals("canonical relocation cutover boundary differs", cause.getMessage());
        assertEquals(0, fixture.endpoint.published.get());
    }

    private static CompletionStage<Void> deliverBoundaryCutover(
            Fixture fixture,
            ZLinkCanonicalRelocationProtocol.Prepare prepare,
            long count,
            long checksum) {
        var cutover =
                new ZLinkCanonicalRelocationProtocol.Cutover(
                        prepare.id(),
                        prepare.targetAttemptGeneration(),
                        prepare.coordinator(),
                        ZLinkCanonicalRelocationProtocol.SOURCE,
                        prepare.object(),
                        count,
                        checksum);
        return ZLinkCanonicalRelocationProtocolTest.deliverControl(
                fixture.target,
                prepare.sourceNodeRid(),
                List.of(ZLinkCanonicalRelocationProtocolTest.encodeCutover(cutover)));
    }

    private static byte[] encodedBytes(ProtobufWrite write) throws IOException {
        var bytes = new ByteArrayOutputStream();
        var output = CodedOutputStream.newInstance(bytes);
        write.write(output);
        output.flush();
        return bytes.toByteArray();
    }

    @FunctionalInterface
    private interface ProtobufWrite {
        void write(CodedOutputStream output) throws IOException;
    }

    @Test
    void wireFailureCodeMapsInternalFailureToTheClosestDefinedWireCode() {
        assertEquals(
                FRAMEWORK_ERROR_CODE_REQUEST_FAILED_VALUE,
                ZLinkCanonicalRelocationStateMachine.wireFailureCode(
                        new systems.zlink.framework.errors.ZLinkFrameworkException(
                                systems.zlink.framework.errors.ZLinkFrameworkErrorKind
                                        .INTERNAL_FAILURE,
                                "Capture/factory/restore/staging failed internally")));
    }

    @Test
    void wireFailureCodeTreatsAnUnclassifiedThrowableAsOpaqueRequestFailure() {
        assertEquals(
                FRAMEWORK_ERROR_CODE_REQUEST_FAILED_VALUE,
                ZLinkCanonicalRelocationStateMachine.wireFailureCode(
                        new IllegalStateException("opaque failure")));
    }

    @Test
    void wireFailureCodeKeepsAuthorityConflictsWithoutAKnownCauseOpaque() {
        assertAll(
                () ->
                        assertEquals(
                                FRAMEWORK_ERROR_CODE_REQUEST_FAILED_VALUE,
                                ZLinkCanonicalRelocationStateMachine.wireFailureCode(
                                        new ZLinkAggregateRelocationCoordinator
                                                .AuthorityConflictException(
                                                new systems.zlink.framework.runtime.internal
                                                        .locations.ZLinkAggregateConflict()))),
                () ->
                        assertEquals(
                                FRAMEWORK_ERROR_CODE_REQUEST_FAILED_VALUE,
                                ZLinkCanonicalRelocationStateMachine.wireFailureCode(
                                        new ZLinkAggregateRelocationCoordinator
                                                .AuthorityConflictException(
                                                systems.zlink.framework.runtime.internal.locations
                                                        .ZLinkAggregateCommitResult.STALE))));
    }

    @Test
    void wireFailureKindDecodesWorkerTimedOutToDeadlineExceeded() {
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                ZLinkCanonicalRelocationStateMachine.wireFailureKind(
                        FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT_VALUE));
    }

    @Test
    void wireFailureKindDecodesWorkerQueueFullToUnavailable() {
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                ZLinkCanonicalRelocationStateMachine.wireFailureKind(
                        FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL_VALUE));
    }

    @Test
    void wireFailureKindDecodesRelocationDataLostToDataLost() {
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.DATA_LOST,
                ZLinkCanonicalRelocationStateMachine.wireFailureKind(
                        FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST_VALUE));
    }

    @Test
    void wireFailureKindDecodesRequestRejectedToRejected() {
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.REJECTED,
                ZLinkCanonicalRelocationStateMachine.wireFailureKind(
                        FRAMEWORK_ERROR_CODE_REQUEST_REJECTED_VALUE));
    }

    @Test
    void wireFailureKindFallsBackToInternalFailureForAnUnknownCode() {
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                ZLinkCanonicalRelocationStateMachine.wireFailureKind(999));
    }

    @Test
    void unregisteredAdapterTakesTheUnchangedFullPayloadPath() {
        Fixture fixture = fixture();
        var request = fixture.request(new byte[] {1});

        fixture.source
                .stage(fixture.targetRid, request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();

        assertArrayEquals(
                fixture.root(new byte[] {1}),
                fixture.endpoint.lastStaged.get().relocationPayload());
    }

    @Test
    void preStageCleanupExceptionDoesNotSuppressTheFailedReply() {
        FailingCleanupEndpoint endpoint = new FailingCleanupEndpoint();
        Fixture fixture = fixture(endpoint);

        assertThrows(
                java.util.concurrent.CompletionException.class,
                () ->
                        fixture.source
                                .stage(
                                        fixture.targetRid,
                                        fixture.request(new byte[] {1}),
                                        Duration.ofSeconds(2),
                                        STAGE_DEADLINE)
                                .toCompletableFuture()
                                .join());

        assertTrue(
                fixture.targetCommands.contains(ServiceRecord.RELOCATION_FAILED_FIELD_NUMBER),
                "the target must send FAILED even when pre-stage cleanup throws");
    }

    @Test
    void prepareAdmissionPrecedesEveryStateChunk() {
        var control = new PrepareControl(true, false);
        Fixture fixture = fixture(new CountingEndpoint(), false, null, null, null, control::wrap);
        var staged =
                fixture.source
                        .stage(
                                fixture.targetRid,
                                fixture.request(new byte[] {1}),
                                Duration.ofSeconds(2),
                                STAGE_DEADLINE)
                        .toCompletableFuture();
        assertFalse(staged.isDone());
        assertEquals(0, control.stateChunks.get());
        control.admission.join().complete(null);
        staged.join();
        assertTrue(control.stateChunks.get() > 0);
        assertEquals(1, fixture.endpoint.staged.get());
    }

    @Test
    void prepareReplyFailureEndsStageWhileAStateChunkIsPending() {
        var control = new PrepareControl(false, true);
        Fixture fixture = fixture(new CountingEndpoint(), false, null, null, null, control::wrap);
        var staged =
                fixture.source
                        .stage(
                                fixture.targetRid,
                                fixture.request(new byte[] {1}),
                                Duration.ofSeconds(2),
                                STAGE_DEADLINE)
                        .toCompletableFuture();
        control.chunkSubmitted.join();
        assertEquals(1, control.stateChunks.get());
        assertFalse(staged.isDone());
        var cause =
                new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.UNAVAILABLE, "physical PREPARE reply failed");
        control.reply.completeExceptionally(cause);
        // The terminal may be delivered on another thread; a bounded wait keeps a delayed terminal
        // a failure instead of a hang, while the chunk below stays pending.
        org.junit.jupiter.api.Assertions.assertDoesNotThrow(
                () ->
                        staged.handle((ignored, failure) -> null)
                                .get(30, java.util.concurrent.TimeUnit.SECONDS),
                "a pending chunk must not delay the request terminal");
        assertSame(
                cause,
                assertThrows(java.util.concurrent.CompletionException.class, staged::join)
                        .getCause());
        assertFalse(control.chunk.isDone());
    }

    private static final class PrepareControl {
        final boolean holdAdmission;
        final boolean stallChunk;
        final CompletableFuture<CompletableFuture<Void>> admission = new CompletableFuture<>();
        final AtomicInteger stateChunks = new AtomicInteger();
        final CompletableFuture<Void> chunkSubmitted = new CompletableFuture<>();
        final CompletableFuture<byte[]> reply = new CompletableFuture<>();
        final CompletableFuture<Void> chunk = new CompletableFuture<>();

        PrepareControl(boolean holdAdmission, boolean stallChunk) {
            this.holdAdmission = holdAdmission;
            this.stallChunk = stallChunk;
        }

        ZLinkInternalMeshNode wrap(ZLinkInternalMeshNode delegate) {
            return (ZLinkInternalMeshNode)
                    Proxy.newProxyInstance(
                            ZLinkInternalMeshNode.class.getClassLoader(),
                            new Class<?>[] {ZLinkInternalMeshNode.class},
                            (proxy, method, args) -> {
                                if (method.getName().equals("requestCanonicalRelocationPrepare")) {
                                    var submitted = (CompletableFuture<Void>) args[3];
                                    admission.complete(submitted);
                                    Object[] physicalArgs = args.clone();
                                    physicalArgs[3] = new CompletableFuture<Void>();
                                    Object physical = method.invoke(delegate, physicalArgs);
                                    if (!holdAdmission) submitted.complete(null);
                                    return stallChunk
                                            ? reply.thenApply(
                                                    ZLinkCanonicalRelocationProtocolTest
                                                            ::replyRecord)
                                            : physical;
                                }
                                if (method.getName().equals("sendCanonicalRelocationControl")
                                        && ZLinkCanonicalRelocationProtocolTest.command(
                                                        (ZLinkCanonicalRelocationProtocolTest
                                                                        .wireFrames(args))
                                                                .getFirst())
                                                == ServiceRecord.RELOCATION_STATE_FIELD_NUMBER) {
                                    stateChunks.incrementAndGet();
                                    chunkSubmitted.complete(null);
                                    if (stallChunk) return chunk;
                                }
                                try {
                                    return method.invoke(delegate, args);
                                } catch (java.lang.reflect.InvocationTargetException failure) {
                                    throw failure.getCause();
                                }
                            });
        }
    }

    @Test
    void actorJoinPrepareDoesNotReplayAfterAnAdmittedRequestDisconnects() {
        Fixture fixture = fixtureWithTransientPrepareDisconnect();

        var failure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                fixture.source
                                        .stage(
                                                fixture.targetRid,
                                                fixture.request(new byte[] {1}),
                                                Duration.ofSeconds(2),
                                                STAGE_DEADLINE)
                                        .toCompletableFuture()
                                        .join());
        assertInstanceOf(ZlinkRequestException.class, failure.getCause());
        assertEquals(
                1L,
                fixture.sourceCommands.stream()
                        .filter(command -> command == ServiceRecord.RELOCATION_PREPARE_FIELD_NUMBER)
                        .count());
        assertEquals(
                1, fixture.endpoint.staged.get(), "the admitted PREPARE retains its target stage");
    }

    @Test
    void stageForHandoffClassifiesPreReadyDisconnectAsUnavailable() {
        var control = new PrepareControl(false, true);
        Fixture fixture = fixture(new CountingEndpoint(), false, null, null, null, control::wrap);
        var staged =
                fixture.source
                        .stageForHandoff(
                                fixture.targetRid,
                                fixture.request(new byte[] {1}),
                                Duration.ofSeconds(2),
                                STAGE_DEADLINE)
                        .toCompletableFuture();
        control.chunkSubmitted.join();
        control.reply.completeExceptionally(
                new ZlinkRequestException(
                        systems.zlink.contracts.sockets.RequestResult.NOT_CONNECTED));
        assertEquals(
                ZLinkRelocationTransitionClient.Preparation.UNKNOWN_UNAVAILABLE, staged.join());
    }

    @Test
    void stageForHandoffClassifiesPreReadyDeadlineExpiryAsUnknown() {
        var control = new PrepareControl(false, true);
        Fixture fixture = fixture(new CountingEndpoint(), false, null, null, null, control::wrap);
        var staged =
                fixture.source
                        .stageForHandoff(
                                fixture.targetRid,
                                fixture.request(new byte[] {1}),
                                Duration.ofSeconds(2),
                                STAGE_DEADLINE)
                        .toCompletableFuture();
        control.chunkSubmitted.join();
        control.reply.completeExceptionally(
                new ZlinkRequestException(systems.zlink.contracts.sockets.RequestResult.TIMED_OUT));
        assertEquals(ZLinkRelocationTransitionClient.Preparation.UNKNOWN, staged.join());
    }

    @Test
    void stageForHandoffRecordsChunkDisconnectWhenChunkFailsBeforePrepareTimeout() {
        var control = new PrepareControl(false, true);
        Fixture fixture = fixture(new CountingEndpoint(), false, null, null, null, control::wrap);
        var staged =
                fixture.source
                        .stageForHandoff(
                                fixture.targetRid,
                                fixture.request(new byte[] {1}),
                                Duration.ofSeconds(2),
                                STAGE_DEADLINE)
                        .toCompletableFuture();
        control.chunkSubmitted.join();
        control.chunk.completeExceptionally(
                new systems.zlink.contracts.errors.ZlinkSubmitException(
                        systems.zlink.contracts.sockets.SubmitResult.NOT_CONNECTED));
        assertEquals(
                ZLinkRelocationTransitionClient.Preparation.UNKNOWN_UNAVAILABLE, staged.join());
        control.reply.completeExceptionally(
                new ZlinkRequestException(systems.zlink.contracts.sockets.RequestResult.TIMED_OUT));
    }

    @Test
    void stageForHandoffClassifiesMappedNotFoundRequestAndChunkAsUnavailable() {
        // Real requestFailure projection wraps RequestResult.NOT_FOUND in
        // ZLinkFrameworkException(NOT_FOUND).
        {
            var control = new PrepareControl(false, true);
            Fixture fixture =
                    fixture(new CountingEndpoint(), false, null, null, null, control::wrap);
            var staged =
                    fixture.source
                            .stageForHandoff(
                                    fixture.targetRid,
                                    fixture.request(new byte[] {1}),
                                    Duration.ofSeconds(2),
                                    STAGE_DEADLINE)
                            .toCompletableFuture();
            control.chunkSubmitted.join();
            Throwable mappedRequestNotFound =
                    systems.zlink.framework.runtime.binding.ZLinkJavaDurableRequest.requestFailure(
                            new ZlinkRequestException(
                                    systems.zlink.contracts.sockets.RequestResult.NOT_FOUND));
            assertEquals(
                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind.NOT_FOUND,
                    assertInstanceOf(
                                    systems.zlink.framework.errors.ZLinkFrameworkException.class,
                                    mappedRequestNotFound)
                            .kind());
            control.reply.completeExceptionally(mappedRequestNotFound);
            assertEquals(
                    ZLinkRelocationTransitionClient.Preparation.UNKNOWN_UNAVAILABLE, staged.join());
        }

        // Real one-way submit projection wraps SubmitResult.NOT_FOUND in
        // ZLinkFrameworkException(NOT_FOUND).
        {
            var control = new PrepareControl(false, true);
            Fixture fixture =
                    fixture(new CountingEndpoint(), false, null, null, null, control::wrap);
            var staged =
                    fixture.source
                            .stageForHandoff(
                                    fixture.targetRid,
                                    fixture.request(new byte[] {1}),
                                    Duration.ofSeconds(2),
                                    STAGE_DEADLINE)
                            .toCompletableFuture();
            control.chunkSubmitted.join();
            Throwable mappedChunkNotFound =
                    systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls.adaptOneWay(
                                    CompletableFuture.failedFuture(
                                            new systems.zlink.contracts.errors.ZlinkSubmitException(
                                                    systems.zlink.contracts.sockets.SubmitResult
                                                            .NOT_FOUND)))
                            .toCompletableFuture()
                            .handle((ignored, err) -> err)
                            .join();
            control.chunk.completeExceptionally(mappedChunkNotFound);
            assertEquals(
                    ZLinkRelocationTransitionClient.Preparation.UNKNOWN_UNAVAILABLE, staged.join());
        }

        // Inner typed binding result takes precedence over an outer UNAVAILABLE framework wrapper.
        {
            var control = new PrepareControl(false, true);
            Fixture fixture =
                    fixture(new CountingEndpoint(), false, null, null, null, control::wrap);
            var staged =
                    fixture.source
                            .stageForHandoff(
                                    fixture.targetRid,
                                    fixture.request(new byte[] {1}),
                                    Duration.ofSeconds(2),
                                    STAGE_DEADLINE)
                            .toCompletableFuture();
            control.chunkSubmitted.join();
            Throwable mappedBackpressured =
                    new systems.zlink.framework.errors.ZLinkFrameworkException(
                            systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "backpressured",
                            new systems.zlink.contracts.errors.ZlinkSubmitException(
                                    systems.zlink.contracts.sockets.SubmitResult.BACKPRESSURED));
            control.chunk.completeExceptionally(mappedBackpressured);
            assertEquals(ZLinkRelocationTransitionClient.Preparation.UNKNOWN, staged.join());
        }
    }

    @Test
    void targetRejectsChangedCoordinatorOwner() throws Exception {
        assertTargetCoordinatorFence("owner");
    }

    @Test
    void targetRejectsChangedCoordinatorLease() throws Exception {
        assertTargetCoordinatorFence("lease");
    }

    @Test
    void targetRejectsChangedCoordinatorBaseline() throws Exception {
        assertTargetCoordinatorFence("baseline");
    }

    @Test
    void targetAcceptsMatchingCoordinatorFence() throws Exception {
        assertTargetCoordinatorFence("matching");
    }

    @Test
    void targetRejectsChangedCoordinatorNodeRid() throws Exception {
        assertTargetCoordinatorFence("nodeRid");
    }

    @Test
    void targetRejectsChangedCoordinatorNodeGeneration() throws Exception {
        assertTargetCoordinatorFence("nodeGeneration");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void targetAcceptsMatchingCapturedCoordinatorRecord(boolean legacy) throws Exception {
        assertCapturedCoordinatorRecord("matching", legacy);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void targetRejectsCapturedRecordWithChangedCoordinatorBaseline(boolean legacy)
            throws Exception {
        assertCapturedCoordinatorRecord("baseline", legacy);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void targetRejectsCapturedRecordThatIsNotCaptured(boolean legacy) throws Exception {
        assertCapturedCoordinatorRecord("phase", legacy);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void targetRejectsCapturedRecordOfAnotherRelocation(boolean legacy) throws Exception {
        assertCapturedCoordinatorRecord("aggregate", legacy);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void targetPreparationFollowsRelocationFlowSectionNine(boolean restored) throws Exception {
        var restore = new CompletableFuture<Void>();
        var cleanup = new CompletableFuture<Void>();
        var entered = new CompletableFuture<Void>();
        var ending = new CompletableFuture<Void>();
        var calls = new AtomicInteger();
        var endpoint =
                new CountingEndpoint() {
                    @Override
                    public CompletionStage<Void> stage(
                            ZLinkSpotRetireControl.StageRequest request) {
                        if (calls.incrementAndGet() == 1) {
                            entered.complete(null);
                            return restore;
                        }
                        return CompletableFuture.failedFuture(
                                new IllegalStateException("restore rejected"));
                    }

                    @Override
                    public CompletionStage<Void> endPrepare(
                            UUID id, CompletionStage<Void> terminal) {
                        ending.complete(null);
                        return cleanup;
                    }
                };
        var f = fixture(endpoint);
        capture(f);
        var request = f.request(new byte[] {1});
        var first = prepare(f, request);
        var second =
                new ZLinkCanonicalRelocationProtocol.Prepare(
                        first.id(),
                        first.targetAttemptGeneration() + 1,
                        first.coordinator(),
                        first.target(),
                        first.initiatorRole(),
                        first.object(),
                        first.sourceNodeRid(),
                        first.sourceNodeGeneration(),
                        first.manifest(),
                        first.applicationVersion(),
                        first.deadlineUnixMs());
        var a = submitPrepare(f, request, first);
        entered.get(10, java.util.concurrent.TimeUnit.SECONDS);
        var b = submitPrepare(f, request, second);
        var duplicate =
                ZLinkCanonicalRelocationProtocolTest.applyControl(
                                f.target,
                                f.sourceRid,
                                3L,
                                ServiceRecord.RELOCATION_PREPARE_FIELD_NUMBER,
                                ZLinkCanonicalRelocationProtocolTest.encodePrepare(second))
                        .toCompletableFuture();
        try {
            assertEquals(1, calls.get());
            if (restored) restore.complete(null);
            else restore.completeExceptionally(new IllegalStateException("restore rejected"));
            ending.get(10, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(1, calls.get());
            assertFalse(b.isDone());
        } finally {
            restore.completeExceptionally(new IllegalStateException("restore rejected"));
            cleanup.complete(null);
        }
        CompletableFuture.allOf(a, b, duplicate).get(10, java.util.concurrent.TimeUnit.SECONDS);
        assertEquals(2, calls.get());
        assertArrayEquals(b.join(), duplicate.join());
    }

    @ParameterizedTest
    @ValueSource(strings = {"ready", "deadline", "shutdown", "retained"})
    void targetAttemptFollowsRelocationFlowSectionFour(String outcome) throws Exception {
        var cleanup = new CompletableFuture<Void>();
        var entered = new CompletableFuture<Void>();
        var deadlines = new CopyOnWriteArrayList<Runnable>();
        CountingEndpoint endpoint =
                new CountingEndpoint() {
                    @Override
                    public CompletionStage<Void> abort(
                            ZLinkSpotRetireControl.StageRequest request) {
                        entered.complete(null);
                        return cleanup;
                    }

                    @Override
                    public boolean hasHiddenStage(ZLinkSpotRetireControl.Fence fence) {
                        return outcome.equals("retained") && fence.aggregateGeneration() == 1;
                    }
                };
        var f = fixture(endpoint, false, null, deadlines);
        var source = f.request(new byte[] {1}, 1);
        f.source
                .stage(f.targetRid, source, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        var first = f.sentPrepare.get();
        var second =
                new ZLinkCanonicalRelocationProtocol.Prepare(
                        first.id(),
                        2,
                        first.coordinator(),
                        first.target(),
                        first.initiatorRole(),
                        first.object(),
                        first.sourceNodeRid(),
                        first.sourceNodeGeneration(),
                        first.manifest(),
                        first.applicationVersion(),
                        first.deadlineUnixMs());
        var reply = submitPrepare(f, source, second);
        entered.get(10, java.util.concurrent.TimeUnit.SECONDS);
        assertEquals(1, endpoint.staged.get());
        assertFalse(reply.isDone());
        if (outcome.equals("deadline") || outcome.equals("shutdown")) {
            if (outcome.equals("deadline")) deadlines.getLast().run();
            else f.target.sealAcceptedTargetRelocations();
            var failure =
                    ZLinkCanonicalRelocationProtocolTest.decodeFailed(
                            reply.get(10, java.util.concurrent.TimeUnit.SECONDS));
            if (outcome.equals("deadline"))
                assertEquals(FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT_VALUE, failure.failureCode());
            assertFalse(cleanup.isDone());
        }
        cleanup.complete(null);
        var result = reply.get(10, java.util.concurrent.TimeUnit.SECONDS);
        if (outcome.equals("ready")) {
            assertEquals(
                    2,
                    ZLinkCanonicalRelocationProtocolTest.decodeReady(result)
                            .targetAttemptGeneration());
            assertEquals(2, endpoint.staged.get());
        } else {
            assertEquals(
                    ServiceRecord.RELOCATION_FAILED_FIELD_NUMBER,
                    ZLinkCanonicalRelocationProtocolTest.command(result));
            assertEquals(1, endpoint.staged.get());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"same", "failure", "missing", "changed"})
    void targetAuthorityFollowsRelocationFlowSectionNine(String observation) throws Exception {
        var base = new ZLinkInMemoryLocationRepository(STORE_CLOCK);
        var next = fixture();
        capture(next);
        var current = new AtomicReference<ZLinkLocationRepository>(base);
        var reads = new AtomicInteger();
        var observed = new CompletableFuture<Void>();
        var abort = new CompletableFuture<Void>();
        var cleanup = new CompletableFuture<Void>();
        var deadlines = new CopyOnWriteArrayList<Runnable>();
        ZLinkLocationRepository store =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    var delegate = current.get();
                                    if (delegate != base
                                            && method.getName().equals("read")
                                            && reads.incrementAndGet() == 2) {
                                        observed.complete(null);
                                        switch (observation) {
                                            case "same" -> delegate = base;
                                            case "failure" -> {
                                                return CompletableFuture.failedFuture(
                                                        new IllegalStateException(
                                                                "Store unavailable"));
                                            }
                                            case "missing" -> {
                                                return CompletableFuture.completedFuture(
                                                        new systems.zlink.framework.runtime.internal
                                                                .locations.ZLinkAuthorityMissing(
                                                                STORE_CLOCK.instant()));
                                            }
                                            default -> {}
                                        }
                                    }
                                    try {
                                        return method.invoke(delegate, args);
                                    } catch (InvocationTargetException e) {
                                        throw e.getCause();
                                    }
                                });
        CountingEndpoint endpoint =
                new CountingEndpoint() {
                    @Override
                    public CompletionStage<Void> abort(
                            ZLinkSpotRetireControl.StageRequest request) {
                        abort.complete(null);
                        return cleanup;
                    }
                };
        var f =
                fixture(
                        endpoint,
                        false,
                        null,
                        deadlines,
                        null,
                        java.util.function.UnaryOperator.identity(),
                        store);
        f.source
                .stage(
                        f.targetRid,
                        f.request(new byte[] {1}),
                        Duration.ofSeconds(2),
                        STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        current.set(next.locations);
        var request = next.request(new byte[] {2});
        var reply = submitPrepare(f, request, prepare(next, request));
        observed.get(10, java.util.concurrent.TimeUnit.SECONDS);
        assertFalse(reply.isDone());
        assertEquals(1, endpoint.staged.get());
        if (observation.equals("same") || observation.equals("failure")) {
            deadlines.getLast().run();
            var failed =
                    ZLinkCanonicalRelocationProtocolTest.decodeFailed(
                            reply.get(10, java.util.concurrent.TimeUnit.SECONDS));
            assertEquals(FRAMEWORK_ERROR_CODE_WORKER_TIMED_OUT_VALUE, failed.failureCode());
            assertFalse(abort.isDone());
        } else {
            abort.get(10, java.util.concurrent.TimeUnit.SECONDS);
            assertFalse(reply.isDone());
            cleanup.complete(null);
            var result = reply.get(10, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(
                    next.relocationId,
                    ZLinkCanonicalRelocationProtocolTest.decodeReady(result).id());
            assertTrue(reads.get() >= 3);
            assertEquals(2, endpoint.staged.get());
        }
    }

    private static void capture(Fixture f) {
        new ZLinkAggregateRelocationCoordinator(f.locations(), ignored -> true)
                .captureSource(
                        List.of(
                                new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                                        f.authorityKey(),
                                        f.sourceSnapshot().objectGeneration(),
                                        f.sourceSnapshot().authorityOwnerGeneration())),
                        f.authorityKey(),
                        new ZLinkAggregateFence(f.relocationId(), 1),
                        1,
                        OPEN)
                .toCompletableFuture()
                .join();
    }

    private static CompletableFuture<byte[]> submitPrepare(
            Fixture f,
            ZLinkSpotRetireControl.StageRequest request,
            ZLinkCanonicalRelocationProtocol.Prepare submitted)
            throws Exception {
        var reply =
                ZLinkCanonicalRelocationProtocolTest.applyControl(
                                f.target,
                                f.sourceRid,
                                1L,
                                ServiceRecord.RELOCATION_PREPARE_FIELD_NUMBER,
                                ZLinkCanonicalRelocationProtocolTest.encodePrepare(submitted))
                        .toCompletableFuture();
        ZLinkCanonicalRelocationProtocolTest.applyControl(
                        f.target,
                        f.sourceRid,
                        ServiceRecord.RELOCATION_STATE_FIELD_NUMBER,
                        ZLinkCanonicalRelocationProtocolTest.encodeState(
                                new ZLinkCanonicalRelocationProtocol.State(
                                        submitted.id(),
                                        submitted.targetAttemptGeneration(),
                                        submitted.coordinator(),
                                        ZLinkCanonicalRelocationProtocol.SOURCE,
                                        submitted.object(),
                                        0,
                                        request.relocationPayload())))
                .toCompletableFuture()
                .join();
        return reply;
    }

    private void assertTargetCoordinatorFence(String changed) throws Exception {
        Fixture f = fixture();
        capture(f);
        var request = f.request(new byte[] {1});
        var original = prepare(f, request);
        var coordinator = original.coordinator();
        var submitted =
                new ZLinkCanonicalRelocationProtocol.Prepare(
                        original.id(),
                        original.targetAttemptGeneration(),
                        new ZLinkCanonicalRelocationProtocol.Coordinator(
                                coordinator.ownerId() + (changed.equals("owner") ? "-changed" : ""),
                                coordinator.ownerLeaseGeneration()
                                        + (changed.equals("lease") ? 1 : 0),
                                changed.equals("nodeRid")
                                        ? RoutingId.from("changed-node")
                                        : coordinator.nodeRid(),
                                coordinator.nodeGeneration()
                                        + (changed.equals("nodeGeneration") ? 1 : 0),
                                coordinator.expectedAuthorityStoreVersion()
                                        + (changed.equals("baseline") ? "-changed" : "")),
                        original.target(),
                        original.initiatorRole(),
                        original.object(),
                        original.sourceNodeRid(),
                        original.sourceNodeGeneration(),
                        original.manifest(),
                        original.applicationVersion(),
                        original.deadlineUnixMs());
        assertPrepareOutcome(f, request, submitted, changed.equals("matching"), changed);
    }

    private void assertCapturedCoordinatorRecord(String variant, boolean legacy) throws Exception {
        Fixture f = fixture();
        var request = f.request(new byte[] {1});
        var submitted = prepare(f, request);
        var coordinator = submitted.coordinator();
        String recordedVersion =
                coordinator.expectedAuthorityStoreVersion()
                        + (variant.equals("baseline") ? "-changed" : "");
        var current =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        f.locations.read(f.authorityKey, OPEN).toCompletableFuture().join());
        var mutation =
                ZLinkCanonicalRelocationAuthorityStateCodecTestAccess.sourcePhaseMutation(
                        current,
                        variant.equals("aggregate") ? UUID.randomUUID() : submitted.id(),
                        variant.equals("phase") ? "preparing" : "captured",
                        submitted.applicationVersion(),
                        recordedVersion,
                        legacy,
                        current.relocation().json().path("sourceInventorySha256").asText());
        var stored =
                assertInstanceOf(
                        ZLinkAuthorityStored.class,
                        f.locations
                                .compareExchange(
                                        f.authorityKey,
                                        new ZLinkAuthorityExpectFound(current.storeVersion()),
                                        mutation,
                                        OPEN)
                                .toCompletableFuture()
                                .join());
        assertFalse(
                stored.storeVersion().equals(coordinator.expectedAuthorityStoreVersion()),
                "the Captured record is judged by its recorded version, not the snapshot version");
        assertPrepareOutcome(f, request, submitted, variant.equals("matching") && !legacy, variant);
    }

    private static void assertPrepareOutcome(
            Fixture f,
            ZLinkSpotRetireControl.StageRequest request,
            ZLinkCanonicalRelocationProtocol.Prepare submitted,
            boolean accepted,
            String changed)
            throws Exception {
        var reply = submitPrepare(f, request, submitted);
        byte[] encodedReply = reply.get(5, java.util.concurrent.TimeUnit.SECONDS);
        if (accepted) {
            assertEquals(
                    submitted.id(),
                    ZLinkCanonicalRelocationProtocolTest.decodeReady(encodedReply).id());
            assertEquals(1, f.endpoint.staged.get());
            assertEquals(1, f.prepareInvocations.get());
        } else {
            assertEquals(
                    ServiceRecord.RELOCATION_FAILED_FIELD_NUMBER,
                    ZLinkCanonicalRelocationProtocolTest.command(encodedReply),
                    changed);
            assertEquals(0, f.endpoint.staged.get(), changed + " must not stage dispatch");
            assertEquals(0, f.prepareInvocations.get(), changed + " must not prepare authority");
        }
        assertEquals(0, f.endpoint.published.get(), "PREPARE must not publish NewOwner");
    }

    @Test
    void conflictingPrepareRepliesFailedWithoutReplacingTheOriginalStage() {
        Fixture fixture = fixture();
        var request = fixture.request(new byte[] {1});
        fixture.source
                .stage(fixture.targetRid, request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();

        var prepare = fixture.sentPrepare().get();
        assertNotNull(prepare);
        assertPrepareConflictReply(fixture, prepare);
        byte[] exactReply =
                ZLinkCanonicalRelocationProtocolTest.applyControl(
                                fixture.target,
                                fixture.sourceRid,
                                3L,
                                ServiceRecord.RELOCATION_PREPARE_FIELD_NUMBER,
                                ZLinkCanonicalRelocationProtocolTest.encodePrepare(prepare))
                        .toCompletableFuture()
                        .join();
        assertEquals(
                prepare.id(), ZLinkCanonicalRelocationProtocolTest.decodeReady(exactReply).id());
        assertEquals(1, fixture.endpoint.staged.get());
        fixture.source
                .publish(fixture.targetRid, request.fence(), Duration.ofSeconds(2))
                .toCompletableFuture()
                .join();
        assertEquals(1, fixture.endpoint.published.get());
    }

    @Test
    void exactPrepareRequestAfterTargetCutoverRepliesReady() throws Exception {
        Fixture fixture = fixture();
        var request = fixture.request(new byte[] {1});
        fixture.source
                .stage(fixture.targetRid, request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();
        var prepare = fixture.sentPrepare().get();
        assertNotNull(prepare);
        byte[] encodedPrepare = ZLinkCanonicalRelocationProtocolTest.encodePrepare(prepare);
        fixture.source
                .publish(fixture.targetRid, request.fence(), Duration.ofSeconds(2))
                .toCompletableFuture()
                .join();

        byte[] encodedReady =
                ZLinkCanonicalRelocationProtocolTest.applyControl(
                                fixture.target,
                                fixture.sourceRid,
                                2L,
                                ServiceRecord.RELOCATION_PREPARE_FIELD_NUMBER,
                                encodedPrepare)
                        .toCompletableFuture()
                        .join();
        var ready = ZLinkCanonicalRelocationProtocolTest.decodeReady(encodedReady);

        assertEquals(prepare.id(), ready.id());
        assertEquals(ZLinkCanonicalRelocationProtocol.TARGET, ready.senderRole());
        assertEquals(
                1,
                fixture.endpoint.staged.get(),
                "an exact terminal PREPARE must not stage the target again");
        assertPrepareConflictReply(fixture, prepare);
        assertEquals(1, fixture.endpoint.staged.get());
    }

    private static void assertPrepareConflictReply(
            Fixture fixture, ZLinkCanonicalRelocationProtocol.Prepare prepare) {
        var conflicting =
                new ZLinkCanonicalRelocationProtocol.Prepare(
                        prepare.id(),
                        prepare.targetAttemptGeneration(),
                        prepare.coordinator(),
                        prepare.target(),
                        prepare.initiatorRole(),
                        prepare.object(),
                        prepare.sourceNodeRid(),
                        prepare.sourceNodeGeneration(),
                        new ZLinkCanonicalRelocationProtocol.Manifest(
                                prepare.manifest().totalLength(),
                                prepare.manifest().chunkCount(),
                                prepare.manifest().checksumCrc32c() ^ 1),
                        prepare.applicationVersion(),
                        prepare.deadlineUnixMs());
        byte[] reply =
                ZLinkCanonicalRelocationProtocolTest.applyControl(
                                fixture.target,
                                fixture.sourceRid,
                                2L,
                                ServiceRecord.RELOCATION_PREPARE_FIELD_NUMBER,
                                ZLinkCanonicalRelocationProtocolTest.encodePrepare(conflicting))
                        .toCompletableFuture()
                        .join();
        var failed = ZLinkCanonicalRelocationProtocolTest.decodeFailed(reply);
        assertEquals(prepare.id(), failed.id());
        assertEquals(prepare.targetAttemptGeneration(), failed.targetAttemptGeneration());
        assertEquals(prepare.coordinator(), failed.coordinator());
        assertEquals(prepare.target(), failed.target());
        assertEquals(prepare.object(), failed.object());
        assertEquals(FRAMEWORK_ERROR_CODE_RELOCATION_DATA_LOST_VALUE, failed.failureCode());
        var differentIdentity =
                new ZLinkCanonicalRelocationProtocol.Prepare(
                        conflicting.id(),
                        conflicting.targetAttemptGeneration(),
                        new ZLinkCanonicalRelocationProtocol.Coordinator(
                                prepare.coordinator().ownerId(),
                                prepare.coordinator().ownerLeaseGeneration(),
                                prepare.coordinator().nodeRid(),
                                prepare.coordinator().nodeGeneration(),
                                prepare.coordinator().expectedAuthorityStoreVersion()
                                        + "-different"),
                        conflicting.target(),
                        conflicting.initiatorRole(),
                        conflicting.object(),
                        conflicting.sourceNodeRid(),
                        conflicting.sourceNodeGeneration(),
                        conflicting.manifest(),
                        conflicting.applicationVersion(),
                        conflicting.deadlineUnixMs());
        assertNull(
                ZLinkCanonicalRelocationProtocolTest.applyControl(
                                fixture.target,
                                fixture.sourceRid,
                                4L,
                                ServiceRecord.RELOCATION_PREPARE_FIELD_NUMBER,
                                ZLinkCanonicalRelocationProtocolTest.encodePrepare(
                                        differentIdentity))
                        .toCompletableFuture()
                        .join());
        var differentTarget =
                new ZLinkCanonicalRelocationProtocol.Prepare(
                        conflicting.id(),
                        conflicting.targetAttemptGeneration(),
                        conflicting.coordinator(),
                        new ZLinkCanonicalRelocationProtocol.Target(
                                prepare.target().nodeRid(),
                                prepare.target().nodeGeneration(),
                                prepare.target().ownerId() + "-different",
                                prepare.target().ownerLeaseGeneration()),
                        conflicting.initiatorRole(),
                        conflicting.object(),
                        conflicting.sourceNodeRid(),
                        conflicting.sourceNodeGeneration(),
                        conflicting.manifest(),
                        conflicting.applicationVersion(),
                        conflicting.deadlineUnixMs());
        assertNull(
                ZLinkCanonicalRelocationProtocolTest.applyControl(
                                fixture.target,
                                fixture.sourceRid,
                                5L,
                                ServiceRecord.RELOCATION_PREPARE_FIELD_NUMBER,
                                ZLinkCanonicalRelocationProtocolTest.encodePrepare(differentTarget))
                        .toCompletableFuture()
                        .join());
    }

    private static ZLinkCanonicalRelocationProtocol.Prepare prepare(
            Fixture fixture, ZLinkSpotRetireControl.StageRequest request) {
        var participant = request.participants().getFirst();
        byte[] payload = request.relocationPayload();
        return new ZLinkCanonicalRelocationProtocol.Prepare(
                request.fence().aggregateId(),
                request.fence().aggregateGeneration(),
                new ZLinkCanonicalRelocationProtocol.Coordinator(
                        request.sourceOwnerId(),
                        request.sourceOwnerLeaseGeneration(),
                        request.sourceNodeRid(),
                        request.sourceNodeGeneration(),
                        fixture.sourceSnapshot.storeVersion()),
                new ZLinkCanonicalRelocationProtocol.Target(
                        request.targetNodeRid(),
                        request.targetNodeGeneration(),
                        request.targetOwnerId(),
                        request.targetOwnerLeaseGeneration()),
                ZLinkCanonicalRelocationProtocol.SOURCE,
                new ZLinkCanonicalRelocationProtocol.ObjectFence(
                        participant.placementKind(),
                        participant.objectId(),
                        "",
                        participant.objectGeneration(),
                        participant.sourceAuthorityOwnerGeneration()),
                request.sourceNodeRid(),
                request.sourceNodeGeneration(),
                ZLinkRelocationPayloadTransfer.manifest(payload, payload.length),
                ZLinkRelocationStreamFixture.decode(payload).applicationVersion(),
                STAGE_DEADLINE.toEpochMilli());
    }

    private static CompletionStage<Void> relocate(
            Fixture fixture, ZLinkSpotRetireControl.StageRequest request) {
        return ZLinkRelocationHandOff.relocate(
                fixture.source,
                request,
                ignored -> CompletableFuture.completedFuture(null),
                Duration.ofSeconds(2),
                STAGE_DEADLINE,
                new ZLinkRelocationMetricOperation(request, System.nanoTime()),
                () -> CompletableFuture.completedFuture(null),
                () -> CompletableFuture.completedFuture(null),
                () -> CompletableFuture.completedFuture(null),
                ignored -> CompletableFuture.completedFuture(null));
    }

    private Fixture fixture() {
        return fixture(new CountingEndpoint());
    }

    private Fixture fixtureWithTransientPrepareDisconnect() {
        return fixture(new CountingEndpoint(), true);
    }

    /**
     * Builds one wired source/target pair with a committed source Actor authority ready for PREPARE
     * — the shared setup underlying the tests above.
     */
    private Fixture fixture(CountingEndpoint endpoint) {
        return fixture(endpoint, false);
    }

    private Fixture fixture(CountingEndpoint endpoint, boolean disconnectFirstPrepare) {
        return fixture(endpoint, disconnectFirstPrepare, null, null);
    }

    private Fixture fixture(
            CountingEndpoint endpoint,
            boolean disconnectFirstPrepare,
            CompletableFuture<Void> sessionRoute,
            List<Runnable> routeDeadlines) {
        return fixture(endpoint, disconnectFirstPrepare, sessionRoute, routeDeadlines, null);
    }

    private Fixture fixture(
            CountingEndpoint endpoint,
            boolean disconnectFirstPrepare,
            CompletableFuture<Void> sessionRoute,
            List<Runnable> routeDeadlines,
            java.util.function.BooleanSupplier targetAdmissionSealed) {
        return fixture(
                endpoint,
                disconnectFirstPrepare,
                sessionRoute,
                routeDeadlines,
                targetAdmissionSealed,
                java.util.function.UnaryOperator.identity());
    }

    private Fixture fixture(
            CountingEndpoint endpoint,
            boolean disconnectFirstPrepare,
            CompletableFuture<Void> sessionRoute,
            List<Runnable> routeDeadlines,
            java.util.function.BooleanSupplier targetAdmissionSealed,
            java.util.function.UnaryOperator<ZLinkInternalMeshNode> decorateSource) {
        return fixture(
                endpoint,
                disconnectFirstPrepare,
                sessionRoute,
                routeDeadlines,
                targetAdmissionSealed,
                decorateSource,
                new ZLinkInMemoryLocationRepository(STORE_CLOCK));
    }

    private Fixture fixture(
            CountingEndpoint endpoint,
            boolean disconnectFirstPrepare,
            CompletableFuture<Void> sessionRoute,
            List<Runnable> routeDeadlines,
            java.util.function.BooleanSupplier targetAdmissionSealed,
            java.util.function.UnaryOperator<ZLinkInternalMeshNode> decorateSource,
            ZLinkLocationRepository locations) {
        return fixture(
                endpoint,
                disconnectFirstPrepare,
                sessionRoute,
                routeDeadlines,
                targetAdmissionSealed,
                decorateSource,
                locations,
                ignored -> true);
    }

    private Fixture fixture(
            CountingEndpoint endpoint,
            boolean disconnectFirstPrepare,
            CompletableFuture<Void> sessionRoute,
            List<Runnable> routeDeadlines,
            java.util.function.BooleanSupplier targetAdmissionSealed,
            java.util.function.UnaryOperator<ZLinkInternalMeshNode> decorateSource,
            ZLinkLocationRepository locations,
            java.util.function.Predicate<ZLinkLocationOwnerToken> ownerLeaseValid) {
        RoutingId sourceRid = RoutingId.from("source-node");
        RoutingId targetRid = RoutingId.from("target-node");
        String actorId = "actor-a";
        String authorityKey = ZLinkAuthorityKeyCodec.actor(actorId);
        ZLinkLocationOwnerToken sourceOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                locations
                                        .claimOwnerLease("source-owner", Duration.ofMinutes(5))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        ZLinkLocationOwnerToken targetOwner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                locations
                                        .claimOwnerLease("target-owner", Duration.ofMinutes(5))
                                        .toCompletableFuture()
                                        .join())
                        .token();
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
        var prepareInvocations = new AtomicInteger();
        var sourcePhaseWrites = new CopyOnWriteArrayList<Map.Entry<String, byte[]>>();
        ZLinkLocationRepository tracedLocations =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("compareExchange")
                                            && args[1] instanceof ZLinkAuthorityExpectFound expected
                                            && args[2] instanceof ZLinkAuthorityPut put) {
                                        if (ZLinkAggregateRelocationCoordinatorTestAccess
                                                .isStandalonePrepare(method, args))
                                            prepareInvocations.incrementAndGet();
                                        else
                                            sourcePhaseWrites.add(
                                                    Map.entry(
                                                            expected.storeVersion(),
                                                            put.payload()));
                                    }
                                    try {
                                        return method.invoke(locations, args);
                                    } catch (InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        var coordinator = new ZLinkAggregateRelocationCoordinator(tracedLocations, ownerLeaseValid);
        UUID relocationId = UUID.randomUUID();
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
        ZLinkSealedActorInventoryFixture.seal(
                coordinator, relocationId, authorityKey, sourceSnapshot, targetAuthority, OPEN);
        AtomicReference<ZLinkCanonicalRelocationStateMachine> source = new AtomicReference<>();
        AtomicReference<ZLinkCanonicalRelocationStateMachine> target = new AtomicReference<>();
        var sourceCommands = new CopyOnWriteArrayList<Integer>();
        var targetCommands = new CopyOnWriteArrayList<Integer>();
        var targetState = new AtomicReference<>(MeshNodeState.READY);
        var routeWaitStarted = new CompletableFuture<Void>();
        var securedRoutes = new CopyOnWriteArrayList<Map.Entry<RoutingId, Long>>();
        ZLinkInternalMeshNode sourceNode =
                disconnectFirstPrepare
                        ? requestReplyNode(sourceRid, 11, target, sourceCommands)
                        : node(
                                sourceRid,
                                11,
                                target,
                                sourceCommands,
                                new AtomicReference<>(MeshNodeState.READY),
                                CompletableFuture.completedFuture(null),
                                new CopyOnWriteArrayList<>(),
                                targetCommands);
        sourceNode = decorateSource.apply(sourceNode);
        var sentPrepare = new AtomicReference<ZLinkCanonicalRelocationProtocol.Prepare>();
        var sourceDelegate = sourceNode;
        sourceNode =
                (ZLinkInternalMeshNode)
                        Proxy.newProxyInstance(
                                ZLinkInternalMeshNode.class.getClassLoader(),
                                new Class<?>[] {ZLinkInternalMeshNode.class},
                                (proxy, method, args) -> {
                                    if (method.getName()
                                            .equals("requestCanonicalRelocationPrepare"))
                                        sentPrepare.set(
                                                ZLinkCanonicalRelocationProtocolTest.decodePrepare(
                                                        ZLinkCanonicalRelocationProtocolTest
                                                                .prepareHead(args[1])));
                                    try {
                                        return method.invoke(sourceDelegate, args);
                                    } catch (InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        // Tests advance only the route deadlines they explicitly capture below.
        ZLinkCanonicalRelocationStateMachine.RetentionScheduler retention =
                (deadline, cleanup) -> {};
        ZLinkCanonicalRelocationStateMachine.DelayScheduler delay = (duration, work) -> {};
        source.set(
                new ZLinkCanonicalRelocationStateMachine(
                        sourceNode,
                        "mesh",
                        "source-entry",
                        locations,
                        coordinator,
                        new CountingEndpoint(),
                        retention,
                        ZLinkRelocationPayloadTransfer.Options.defaults(),
                        () -> 1L,
                        delay));
        var targetNode =
                node(
                        targetRid,
                        12,
                        source,
                        targetCommands,
                        targetState,
                        sessionRoute == null
                                ? CompletableFuture.completedFuture(null)
                                : sessionRoute,
                        securedRoutes);
        target.set(
                targetAdmissionSealed == null
                        ? new ZLinkCanonicalRelocationStateMachine(
                                targetNode,
                                "mesh",
                                "target-entry",
                                locations,
                                coordinator,
                                endpoint,
                                retention,
                                ZLinkRelocationPayloadTransfer.Options.defaults(),
                                () -> 1L,
                                routeDeadlines == null
                                        ? delay
                                        : (duration, work) -> {
                                            routeDeadlines.add(work);
                                            routeWaitStarted.complete(null);
                                        })
                        : new ZLinkCanonicalRelocationStateMachine(
                                targetNode,
                                "mesh",
                                "target-entry",
                                locations,
                                coordinator,
                                endpoint,
                                retention,
                                ZLinkRelocationPayloadTransfer.Options.defaults(),
                                targetAdmissionSealed));
        return new Fixture(
                sourceRid,
                targetRid,
                actorId,
                authorityKey,
                sourceOwner,
                targetOwner,
                sourceSnapshot,
                relocationId,
                source.get(),
                target.get(),
                endpoint,
                sourceCommands,
                targetCommands,
                targetState,
                routeWaitStarted,
                securedRoutes,
                prepareInvocations,
                sentPrepare,
                sourcePhaseWrites,
                locations);
    }

    record Fixture(
            RoutingId sourceRid,
            RoutingId targetRid,
            String actorId,
            String authorityKey,
            ZLinkLocationOwnerToken sourceOwner,
            ZLinkLocationOwnerToken targetOwner,
            ZLinkAuthoritySnapshot sourceSnapshot,
            UUID relocationId,
            ZLinkCanonicalRelocationStateMachine source,
            ZLinkCanonicalRelocationStateMachine target,
            CountingEndpoint endpoint,
            List<Integer> sourceCommands,
            List<Integer> targetCommands,
            AtomicReference<MeshNodeState> targetState,
            CompletableFuture<Void> routeWaitStarted,
            List<Map.Entry<RoutingId, Long>> securedRoutes,
            AtomicInteger prepareInvocations,
            AtomicReference<ZLinkCanonicalRelocationProtocol.Prepare> sentPrepare,
            List<Map.Entry<String, byte[]>> sourcePhaseWrites,
            ZLinkLocationRepository locations) {
        ZLinkSpotRetireControl.StageRequest boundRequest() {
            return boundRequest(13);
        }

        ZLinkSpotRetireControl.StageRequest boundRequest(long sessionOwnerGeneration) {
            var base = request(new byte[] {1});
            var root =
                    ZLinkCanonicalActorRelocationEnvelope.encodePayload(
                            relocationId,
                            actorId,
                            sourceSnapshot.objectGeneration(),
                            sourceSnapshot.authorityOwnerGeneration(),
                            1,
                            true,
                            new byte[] {1},
                            List.of(),
                            ZLinkSpotTimerRelocationEnvelope.encodeCanonical(List.of()),
                            null,
                            List.of(
                                    zlink.framework.service.v1.ServiceWireV1
                                            .RelocationSessionBinding.newBuilder()
                                            .setParticipantId(1)
                                            .setSessionOwnerNodeRid(
                                                    com.google.protobuf.ByteString.copyFrom(
                                                            RoutingId.from("session-owner")
                                                                    .toBytes()))
                                            .setSessionOwnerNodeGeneration(sessionOwnerGeneration)
                                            .setSessionOwnerId("session-owner-id")
                                            .setSessionOwnerLeaseGeneration(1)
                                            .setSessionRid(
                                                    com.google.protobuf.ByteString.copyFrom(
                                                            RoutingId.from("session").toBytes()))
                                            .setBindingGeneration(1)
                                            .build()));
            return new ZLinkSpotRetireControl.StageRequest(
                    base.fence(),
                    base.sourceNodeRid(),
                    base.sourceNodeGeneration(),
                    base.sourceOwnerId(),
                    base.sourceOwnerLeaseGeneration(),
                    base.targetNodeRid(),
                    base.targetNodeGeneration(),
                    base.targetOwnerId(),
                    base.targetOwnerLeaseGeneration(),
                    base.meshName(),
                    base.spotId(),
                    base.stableType(),
                    base.instanceSpot(),
                    base.restoreSpotSnapshot(),
                    root,
                    base.participants(),
                    List.of());
        }

        byte[] root(byte[] applicationState) {
            return ZLinkCanonicalActorRelocationEnvelope.encode(
                    relocationId,
                    actorId,
                    sourceSnapshot.objectGeneration(),
                    sourceSnapshot.authorityOwnerGeneration(),
                    true,
                    applicationState,
                    List.of());
        }

        ZLinkSpotRetireControl.StageRequest request(byte[] applicationState) {
            return request(applicationState, 1);
        }

        ZLinkSpotRetireControl.StageRequest request(
                byte[] applicationState, long targetAttemptGeneration) {
            return new ZLinkSpotRetireControl.StageRequest(
                    new ZLinkSpotRetireControl.Fence(relocationId, targetAttemptGeneration),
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
                    ZLinkRelocationStreamFixture.receive(root(applicationState)),
                    List.of(
                            new ZLinkSpotRetireControl.ParticipantFence(
                                    authorityKey,
                                    1,
                                    actorId,
                                    "actor-type",
                                    true,
                                    sourceSnapshot.objectGeneration(),
                                    sourceSnapshot.authorityOwnerGeneration())),
                    List.of());
        }

        ZLinkSpotRetireControl.StageRequest requestWithAdvertisedLimit(
                byte[] applicationState, long advertisedReceiveChunkLimitBytes) {
            return new ZLinkSpotRetireControl.StageRequest(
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
                    ZLinkRelocationStreamFixture.receive(root(applicationState)),
                    List.of(
                            new ZLinkSpotRetireControl.ParticipantFence(
                                    authorityKey,
                                    1,
                                    actorId,
                                    "actor-type",
                                    true,
                                    sourceSnapshot.objectGeneration(),
                                    sourceSnapshot.authorityOwnerGeneration())),
                    List.of(),
                    advertisedReceiveChunkLimitBytes);
        }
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

    static ZLinkCanonicalRelocationStateMachine.TargetAttempt targetAttempt(
            ZLinkCanonicalRelocationStateMachine machine, ZLinkSpotRetireControl.Fence fence) {
        var targets = machine.targets;
        var attempt = targets.get(ZLinkCanonicalRelocationStateMachine.Fence.from(fence));
        return attempt != null ? attempt : targets.values().stream().findFirst().orElse(null);
    }

    static ZLinkMeshNodeDescriptor descriptor(
            RoutingId rid, long generation, ZLinkLocationOwnerToken owner, String entrySpotId) {
        return descriptor(
                rid, generation, owner, entrySpotId, ZLinkFrameworkRuntimeState.SERVING, 1);
    }

    static ZLinkMeshNodeDescriptor descriptor(
            RoutingId rid,
            long generation,
            ZLinkLocationOwnerToken owner,
            String entrySpotId,
            ZLinkFrameworkRuntimeState state,
            long descriptorRevision) {
        return new ZLinkMeshNodeDescriptor(
                "mesh",
                rid,
                generation,
                descriptorRevision,
                "tcp://127.0.0.1:" + (7000 + generation),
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
                state,
                "security",
                owner.ownerId(),
                owner.leaseGeneration(),
                Instant.now());
    }

    static ZLinkInternalMeshNode node(
            RoutingId localRid,
            long generation,
            AtomicReference<ZLinkCanonicalRelocationStateMachine> peer,
            List<Integer> commands) {
        return node(
                localRid, generation, peer, commands, new AtomicReference<>(MeshNodeState.READY));
    }

    private static ZLinkInternalMeshNode node(
            RoutingId localRid,
            long generation,
            AtomicReference<ZLinkCanonicalRelocationStateMachine> peer,
            List<Integer> commands,
            AtomicReference<MeshNodeState> state) {
        return node(
                localRid,
                generation,
                peer,
                commands,
                state,
                CompletableFuture.completedFuture(null),
                new CopyOnWriteArrayList<>());
    }

    private static ZLinkInternalMeshNode node(
            RoutingId localRid,
            long generation,
            AtomicReference<ZLinkCanonicalRelocationStateMachine> peer,
            List<Integer> commands,
            AtomicReference<MeshNodeState> state,
            CompletableFuture<Void> sessionRoute,
            List<Map.Entry<RoutingId, Long>> securedRoutes) {
        return node(
                localRid,
                generation,
                peer,
                commands,
                state,
                sessionRoute,
                securedRoutes,
                new CopyOnWriteArrayList<>());
    }

    private static ZLinkInternalMeshNode node(
            RoutingId localRid,
            long generation,
            AtomicReference<ZLinkCanonicalRelocationStateMachine> peer,
            List<Integer> commands,
            AtomicReference<MeshNodeState> state,
            CompletableFuture<Void> sessionRoute,
            List<Map.Entry<RoutingId, Long>> securedRoutes,
            List<Integer> replies) {
        return (ZLinkInternalMeshNode)
                Proxy.newProxyInstance(
                        ZLinkInternalMeshNode.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalMeshNode.class},
                        (proxy, method, args) ->
                                switch (method.getName()) {
                                    case "secureSessionOwnerRoute" -> {
                                        securedRoutes.add(
                                                Map.entry((RoutingId) args[0], (Long) args[1]));
                                        yield sessionRoute;
                                    }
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
                                    case "status" ->
                                            new MeshNodeStatus(
                                                    state.get(),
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
                                    case "requestCanonicalRelocationPrepare" -> {
                                        byte[] encoded =
                                                ZLinkCanonicalRelocationProtocolTest.prepareHead(
                                                        args[1]);
                                        commands.add(
                                                ZLinkCanonicalRelocationProtocolTest.command(
                                                        encoded));
                                        var physical =
                                                ZLinkCanonicalRelocationProtocolTest.applyControl(
                                                        peer.get(),
                                                        localRid,
                                                        1L,
                                                        ServiceRecord
                                                                .RELOCATION_PREPARE_FIELD_NUMBER,
                                                        encoded);
                                        ((CompletableFuture<Void>) args[3]).complete(null);
                                        yield physical.thenApply(
                                                reply -> {
                                                    int command =
                                                            ZLinkCanonicalRelocationProtocolTest
                                                                    .command(reply);
                                                    replies.add(command);
                                                    IntConsumer hook = canonicalControlHook.get();
                                                    if (hook != null) hook.accept(command);
                                                    return ZLinkCanonicalRelocationProtocolTest
                                                            .replyRecord(reply);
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
                                        commands.add(command);
                                        IntConsumer hook = canonicalControlHook.get();
                                        if (hook != null) {
                                            hook.accept(command);
                                        }
                                        yield ZLinkCanonicalRelocationProtocolTest.deliverControl(
                                                peer.get(), localRid, frames);
                                    }
                                    case "awaitPendingCanonicalPrepareReplies" ->
                                            CompletableFuture.completedFuture(null);
                                    default ->
                                            throw new UnsupportedOperationException(
                                                    method.getName());
                                });
    }

    private static ZLinkInternalMeshNode requestReplyNode(
            RoutingId localRid,
            long generation,
            AtomicReference<ZLinkCanonicalRelocationStateMachine> peer,
            List<Integer> commands) {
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
        AtomicInteger prepareRequests = new AtomicInteger();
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
                                        commands.add(
                                                ZLinkCanonicalRelocationProtocolTest.command(
                                                        encoded));
                                        CompletionStage<byte[]> reply =
                                                ZLinkCanonicalRelocationProtocolTest.applyControl(
                                                        peer.get(),
                                                        localRid,
                                                        1L,
                                                        ServiceRecord
                                                                .RELOCATION_PREPARE_FIELD_NUMBER,
                                                        encoded);
                                        ((CompletableFuture<Void>) args[3]).complete(null);
                                        if (prepareRequests.incrementAndGet() == 1) {
                                            // The request was admitted and the target owns its
                                            // stage, but the selected pair disappears before the
                                            // callback can expose READY to the source.
                                            yield reply.thenCompose(
                                                    ignored ->
                                                            CompletableFuture.failedFuture(
                                                                    new ZlinkRequestException(
                                                                            RequestResult
                                                                                    .NOT_CONNECTED)));
                                        }
                                        yield reply.thenApply(
                                                ZLinkCanonicalRelocationProtocolTest::replyRecord);
                                    }
                                    case "sendCanonicalRelocationControl" -> {
                                        var frames =
                                                ZLinkCanonicalRelocationProtocolTest.wireFrames(
                                                        args);
                                        byte[] encoded = frames.getFirst();
                                        int command =
                                                ZLinkCanonicalRelocationProtocolTest.command(
                                                        encoded);
                                        commands.add(command);
                                        yield ZLinkCanonicalRelocationProtocolTest.deliverControl(
                                                peer.get(), localRid, frames);
                                    }
                                    case "awaitPendingCanonicalPrepareReplies" ->
                                            CompletableFuture.completedFuture(null);
                                    default ->
                                            throw new UnsupportedOperationException(
                                                    method.getName());
                                });
    }

    private static class CountingEndpoint implements ZLinkSpotRetireControl.TargetEndpoint {
        private final AtomicInteger staged = new AtomicInteger();
        private final AtomicInteger aborted = new AtomicInteger();
        private final AtomicInteger published = new AtomicInteger();
        private final AtomicInteger relayed = new AtomicInteger();
        private final AtomicReference<ZLinkSpotRetireControl.StageRequest> lastStaged =
                new AtomicReference<>();
        private Runnable onPublish;

        @Override
        public CompletionStage<Void> stage(ZLinkSpotRetireControl.StageRequest request) {
            staged.incrementAndGet();
            lastStaged.set(request);
            return CompletableFuture.completedFuture(null);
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
            if (onPublish != null) {
                onPublish.run();
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void requireReplayable(
                ZLinkCanonicalRelocationProtocol.ObjectFence unit, WireRecord frozenRecord) {}

        @Override
        public CompletionStage<Void> stageRelayedRecord(
                ZLinkSpotRetireControl.StageRequest request, WireRecord frozenRecord) {
            assertEquals(
                    ZLinkCanonicalRelocationProtocolTest.frozenPayload(new byte[] {1, 2, 3}),
                    frozenRecord);
            relayed.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> abort(ZLinkSpotRetireControl.StageRequest request) {
            aborted.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }
    }

    private static final class FailingCleanupEndpoint extends CountingEndpoint {
        @Override
        public CompletionStage<Void> stage(ZLinkSpotRetireControl.StageRequest request) {
            return CompletableFuture.failedFuture(new IllegalStateException("pre-stage failure"));
        }

        @Override
        public CompletionStage<Void> abort(ZLinkSpotRetireControl.StageRequest request) {
            throw new IllegalStateException("target stage is unavailable");
        }
    }

    @Test
    void publishCommittedTargetReleasesTargetOnUnrecoverablePhaseFailure() {
        var released = new CopyOnWriteArrayList<ZLinkSpotRetireControl.Fence>();
        var endpoint =
                new CountingEndpoint() {
                    @Override
                    public CompletionStage<Void> releaseUnpublishedTarget(
                            ZLinkSpotRetireControl.Fence fence) {
                        released.add(fence);
                        return CompletableFuture.completedFuture(null);
                    }
                };
        var accesses = new CopyOnWriteArrayList<String>();
        ZLinkLocationRepository base = markerlessLocations(accesses);
        ZLinkLocationRepository failingAdvance =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if ("compareExchange".equals(method.getName())
                                            && args[2] instanceof ZLinkAuthorityPut put
                                            && put.relocation() != null
                                            && "activating".equals(put.relocation().phase())) {
                                        return CompletableFuture.failedFuture(
                                                new IllegalStateException(
                                                        "injected advancePublished failure"));
                                    }
                                    return method.invoke(base, args);
                                });
        var fixture = markerlessFixture(endpoint, failingAdvance);
        var request = fixture.request(new byte[] {1});
        fixture.source()
                .stage(fixture.targetRid(), request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .join();

        assertThrows(
                java.util.concurrent.CompletionException.class,
                () ->
                        fixture.source()
                                .publish(
                                        fixture.targetRid(), request.fence(), Duration.ofSeconds(2))
                                .toCompletableFuture()
                                .join());
        assertEquals(List.of(request.fence()), released);
        assertEquals(0, ((CountingEndpoint) endpoint).published.get());
    }

    @Test
    void sealAcceptedTargetRelocationsRejectsSubsequentPrepare() {
        var endpoint = new CountingEndpoint();
        var fixture =
                markerlessFixture(endpoint, markerlessLocations(new CopyOnWriteArrayList<>()));
        fixture.target().sealAcceptedTargetRelocations().toCompletableFuture().join();

        var request = fixture.request(new byte[] {1});
        var failure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                fixture.source()
                                        .stage(
                                                fixture.targetRid(),
                                                request,
                                                Duration.ofSeconds(2),
                                                STAGE_DEADLINE)
                                        .toCompletableFuture()
                                        .join());
        var explicit =
                assertInstanceOf(ZLinkRelocationHandOff.ExplicitFailure.class, failure.getCause());
        var error = assertInstanceOf(ZLinkFrameworkException.class, explicit.getCause());
        assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, error.kind());
        assertEquals(0, endpoint.staged.get());
    }

    @Test
    void closeSourceSettlementsUsesUnsettledExceptionAfterStopDeadline() {
        var blockRead = new java.util.concurrent.atomic.AtomicBoolean();
        var readStarted = new CompletableFuture<Void>();
        var readGate = new CompletableFuture<Void>();
        var base = markerlessLocations(new CopyOnWriteArrayList<>());
        ZLinkLocationRepository blockedRead =
                (ZLinkLocationRepository)
                        Proxy.newProxyInstance(
                                ZLinkLocationRepository.class.getClassLoader(),
                                new Class<?>[] {ZLinkLocationRepository.class},
                                (proxy, method, args) -> {
                                    if ("read".equals(method.getName()) && blockRead.get()) {
                                        readStarted.complete(null);
                                        return readGate.thenCompose(
                                                ignored -> {
                                                    try {
                                                        return (CompletionStage<?>)
                                                                method.invoke(base, args);
                                                    } catch (Exception e) {
                                                        return CompletableFuture.failedFuture(e);
                                                    }
                                                });
                                    }
                                    return method.invoke(base, args);
                                });
        var fixture = markerlessFixture(new CountingEndpoint(), blockedRead);
        var request = fixture.request(new byte[] {1});
        fixture.source()
                .stage(fixture.targetRid(), request, Duration.ofSeconds(2), STAGE_DEADLINE)
                .toCompletableFuture()
                .orTimeout(5, java.util.concurrent.TimeUnit.SECONDS)
                .join();

        blockRead.set(true);
        var unsettledReported = new CompletableFuture<ZLinkAuthorityUnsettledAtStopException>();
        var settled =
                fixture.source()
                        .settleAuthority(
                                fixture.targetRid(),
                                request.fence(),
                                Instant.now().plusSeconds(30),
                                unsettledReported::complete)
                        .toCompletableFuture();
        try {
            readStarted.orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join();
            fixture.source().stopAt(ZLinkDrainDeadline.after(Duration.ZERO));
            fixture.source()
                    .closeSourceSettlements()
                    .toCompletableFuture()
                    .orTimeout(5, java.util.concurrent.TimeUnit.SECONDS)
                    .join();

            var failure =
                    assertThrows(
                            java.util.concurrent.CompletionException.class,
                            () ->
                                    settled.orTimeout(5, java.util.concurrent.TimeUnit.SECONDS)
                                            .join());
            assertInstanceOf(ZLinkAuthorityUnsettledAtStopException.class, failure.getCause());
            assertNotNull(
                    unsettledReported.orTimeout(5, java.util.concurrent.TimeUnit.SECONDS).join());
        } finally {
            readGate.complete(null);
        }
    }

    @Test
    void sealAcceptedTargetRelocationsWaitsForPendingPrepareReplySnapshot() throws Exception {
        var pendingReply = new CompletableFuture<Void>();
        var snapshotCalls = new java.util.concurrent.atomic.AtomicInteger();
        var locations = markerlessLocations(new CopyOnWriteArrayList<>());
        var coordinator = new ZLinkAggregateRelocationCoordinator(locations, owner -> true);
        var targetRid = RoutingId.from("seal-target");
        var targetRef = new AtomicReference<ZLinkCanonicalRelocationStateMachine>();
        var targetCommands = new CopyOnWriteArrayList<Integer>();
        var baseTargetNode =
                node(
                        targetRid,
                        12,
                        targetRef,
                        targetCommands,
                        new AtomicReference<>(MeshNodeState.READY),
                        CompletableFuture.completedFuture(null),
                        new CopyOnWriteArrayList<>());
        var targetNode =
                (ZLinkInternalMeshNode)
                        Proxy.newProxyInstance(
                                ZLinkInternalMeshNode.class.getClassLoader(),
                                new Class<?>[] {ZLinkInternalMeshNode.class},
                                (proxy, method, args) -> {
                                    if ("awaitPendingCanonicalPrepareReplies"
                                            .equals(method.getName())) {
                                        snapshotCalls.incrementAndGet();
                                        return pendingReply;
                                    }
                                    try {
                                        return method.invoke(baseTargetNode, args);
                                    } catch (InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                                });
        var target =
                new ZLinkCanonicalRelocationStateMachine(
                        targetNode,
                        "mesh",
                        "target-entry",
                        locations,
                        coordinator,
                        new CountingEndpoint(),
                        (deadline, cleanup) -> {},
                        ZLinkRelocationPayloadTransfer.Options.defaults(),
                        () -> 1L,
                        (duration, work) -> {});
        targetRef.set(target);

        var sealed = target.sealAcceptedTargetRelocations().toCompletableFuture();
        assertEquals(1, snapshotCalls.get());
        assertFalse(
                sealed.isDone(),
                "sealAcceptedTargetRelocations must wait for the pending prepare reply snapshot");
        pendingReply.complete(null);
        sealed.get(2, java.util.concurrent.TimeUnit.SECONDS);
    }
}
