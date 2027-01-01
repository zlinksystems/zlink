/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreMutation;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteConflict;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkObjectCapability;
import systems.zlink.framework.locations.ZLinkObjectMaintenancePolicyKind;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityDelete;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityExpectFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationOperationIdentity;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationOperationTerminal;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationTerminalFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationTerminalReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationTerminalState;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectAbortResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectCommitResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectCreationDeadline;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectConflict;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectOperationCompleted;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectRejectResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservation;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservationRequest;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReserveResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReserved;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityExhausted;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.internal.locations.ZLinkTargetReservation;
import systems.zlink.framework.runtime.internal.locations.ZLinkUnconfirmedReservationTracker;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.testing.ZLinkLocationStoreTestAdapter;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Deterministic contract tests for target-owned creation (#624, Location Runtime §7, §7.1, §12).
 * All ordering uses explicit signals and clocks.
 */
final class ZLinkTargetOwnedCreationContractTest {
    private static final String MESH = "mesh-624";
    private static final String ACTOR_TYPE = "worker";
    private static final String SPOT_TYPE = "room";
    private static final RoutingId SRC_RID = RoutingId.from("src-1");
    private static final RoutingId TARGET_A = RoutingId.from("tgt-a");
    private static final RoutingId TARGET_B = RoutingId.from("tgt-b");
    private static final Instant NOW = Instant.parse("2026-12-25T09:00:00Z");

    @Test
    void providerReserveStoresOnlyAuthorityAndNeverCreationRequestRecord() throws Exception {
        var writes = new CopyOnWriteArrayList<String>();
        var raw = new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var recording =
                new systems.zlink.framework.locationprovider.ZLinkLocationStore() {
                    @Override
                    public CompletionStage<ZLinkStoreReadResult> read(
                            systems.zlink.framework.locationprovider.ZLinkStoreKey key,
                            systems.zlink.framework.locationprovider.ZLinkStoreCancellation
                                    cancellation) {
                        return raw.read(key, cancellation);
                    }

                    @Override
                    public CompletionStage<ZLinkStoreWriteResult> write(
                            ZLinkStoreWriteRequest request,
                            systems.zlink.framework.locationprovider.ZLinkStoreCancellation
                                    cancellation) {
                        for (ZLinkStoreMutation m : request.mutations()) {
                            if (m instanceof ZLinkStorePut put) {
                                writes.add(put.key().value());
                            }
                        }
                        return raw.write(request, cancellation);
                    }

                    @Override
                    public CompletionStage<ZLinkStoreScanResult> scan(
                            ZLinkStoreScanRequest request,
                            systems.zlink.framework.locationprovider.ZLinkStoreCancellation
                                    cancellation) {
                        return raw.scan(request, cancellation);
                    }
                };
        var repo = new ZLinkProviderLocationRepository(recording);
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                repo.claimOwnerLease("owner-a", Duration.ofHours(1))
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .token();
        var descriptor = descriptor(TARGET_A, owner, 1, 1);
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                repo.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS)
                        .status());
        writes.clear();

        var op = new ZLinkCreationOperationIdentity(SRC_RID, 1, 10, 11);
        var req = actorRequest("actor-only-auth", owner, descriptor, op);
        var reserved =
                assertInstanceOf(
                        ZLinkObjectReserved.class,
                        repo.reserve(req, () -> false)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
        assertTrue(
                writes.stream().noneMatch(k -> k.startsWith("creation-request\0")),
                "No creation-request record may be written: " + writes);
        var snapshot =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        repo.read(req.authorityKey(), () -> false)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
        assertEquals(
                reserved.reservation().reservationVersion(),
                snapshot.pendingCreation().orElseThrow().reservationId());
    }

    @Test
    void reserveReturnsStoredTerminalEvenAfterObjectIsDeleted() throws Exception {
        var store = new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var ownerA = claim(store, "owner-a");
        var ownerB = claim(store, "owner-b");
        var descA = descriptor(TARGET_A, ownerA, 1, 1);
        var descB = descriptor(TARGET_B, ownerB, 1, 1);
        store.updateMeshNode(descA, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        store.updateMeshNode(descB, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);

        var op = new ZLinkCreationOperationIdentity(SRC_RID, 1, 20, 21);
        var reqA = actorRequest("actor-replay", ownerA, descA, op);
        var reserved =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                store.reserve(reqA, () -> false)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .reservation();
        byte[] envelope = createdEnvelope("actor-replay", reserved.objectGeneration(), TARGET_A);
        var terminal =
                new ZLinkCreationOperationTerminal(
                        op,
                        reserved,
                        ZLinkCreationTerminalState.CREATED,
                        envelope,
                        NOW.plus(Duration.ofMinutes(5)));
        byte[] ready =
                new ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                ZLinkActorAuthorityPayloadCodec.State.READY,
                                ACTOR_TYPE,
                                "actor-replay",
                                descA.entrySpotId().orElseThrow(),
                                1,
                                1,
                                ownerA.ownerId(),
                                ownerA.leaseGeneration(),
                                MESH,
                                TARGET_A,
                                1);
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                store.commit(reserved, ready, terminal, () -> false)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
        var readySnap =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        store.read(reqA.authorityKey(), () -> false)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
        store.compareExchange(
                        reqA.authorityKey(),
                        new ZLinkAuthorityExpectFound(readySnap.storeVersion()),
                        new ZLinkAuthorityDelete(),
                        () -> false)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);

        var reqB = actorRequest("actor-replay", ownerB, descB, op);
        var replayed =
                assertInstanceOf(
                        ZLinkObjectOperationCompleted.class,
                        store.reserve(reqB, () -> false)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
        var decoded =
                new ZLinkServiceM6BWireCodec()
                        .decodeCreationOperationTerminal(
                                replayed.terminalEnvelope(), MESH, TARGET_A);
        assertEquals(
                ZLinkServiceM6BWireCodec.ActorCreateResult.CREATED, decoded.creation().result());
        assertInstanceOf(
                ZLinkAuthorityMissing.class,
                store.read(reqB.authorityKey(), () -> false)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
    }

    @Test
    void userSpotCreatedTerminalIsStoredAtomicallyWithReadyAndReplayedAfterDelete()
            throws Exception {
        var store = new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var ownerA = claim(store, "owner-a");
        var ownerB = claim(store, "owner-b");
        var descA = descriptor(TARGET_A, ownerA, 1, 1);
        var descB = descriptor(TARGET_B, ownerB, 1, 1);
        store.updateMeshNode(descA, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        store.updateMeshNode(descB, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);

        var op = new ZLinkCreationOperationIdentity(SRC_RID, 1, 25, 26);
        var spotCodec = new ZLinkServiceAuthorityPayloadCodec();
        String key = ZLinkAuthorityKeyCodec.spot("room-created");
        byte[] creating =
                spotCodec.encodeUser(
                        ZLinkServiceAuthorityPayloadCodec.State.CREATING,
                        SPOT_TYPE,
                        "room-created",
                        ownerA.ownerId(),
                        ownerA.leaseGeneration(),
                        MESH,
                        TARGET_A,
                        1);
        var reqA =
                new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.USER_SPOT,
                        key,
                        SPOT_TYPE,
                        op,
                        new ZLinkMeshNodeDescriptorKey(MESH, TARGET_A),
                        1,
                        ownerA,
                        creating,
                        ZLinkPlacementCapacityBundle.spot(
                                ZLinkPlacementObjectKind.USER_SPOT, SPOT_TYPE, 1));
        var reserved =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                store.reserve(reqA, () -> false)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .reservation();
        byte[] ready =
                spotCodec.encodeUser(
                        ZLinkServiceAuthorityPayloadCodec.State.READY,
                        SPOT_TYPE,
                        "room-created",
                        ownerA.ownerId(),
                        ownerA.leaseGeneration(),
                        MESH,
                        TARGET_A,
                        1);
        byte[] envelope = createdEnvelope("room-created", reserved.objectGeneration(), TARGET_A);
        var terminal =
                new ZLinkCreationOperationTerminal(
                        op,
                        reserved,
                        ZLinkCreationTerminalState.CREATED,
                        envelope,
                        NOW.plus(Duration.ofMinutes(5)));
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                store.commit(reserved, ready, terminal, () -> false)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
        assertInstanceOf(
                ZLinkCreationTerminalFound.class,
                store.readCreationTerminal(op, () -> false)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
        var readySnap =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        store.read(key, () -> false)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
        store.compareExchange(
                        key,
                        new ZLinkAuthorityExpectFound(readySnap.storeVersion()),
                        new ZLinkAuthorityDelete(),
                        () -> false)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);

        var reqB =
                new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.USER_SPOT,
                        key,
                        SPOT_TYPE,
                        op,
                        new ZLinkMeshNodeDescriptorKey(MESH, TARGET_B),
                        1,
                        ownerB,
                        spotCodec.encodeUser(
                                ZLinkServiceAuthorityPayloadCodec.State.CREATING,
                                SPOT_TYPE,
                                "room-created",
                                ownerB.ownerId(),
                                ownerB.leaseGeneration(),
                                MESH,
                                TARGET_B,
                                1),
                        ZLinkPlacementCapacityBundle.spot(
                                ZLinkPlacementObjectKind.USER_SPOT, SPOT_TYPE, 1));
        assertInstanceOf(
                ZLinkObjectOperationCompleted.class,
                store.reserve(reqB, () -> false).toCompletableFuture().get(5, TimeUnit.SECONDS));
    }

    @Test
    void lostReserveResponseRecoversExistingReservationAndRunsOnce() throws Exception {
        var delegate = new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var owner = claim(delegate, "owner-a");
        var desc = descriptor(TARGET_A, owner, 1, 1);
        delegate.updateMeshNode(desc, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);

        var droppedOnce = new AtomicBoolean();
        var reserveCalls = new AtomicInteger();
        var ids = new CopyOnWriteArrayList<String>();
        var wrapper =
                new ZLinkLocationStoreTestAdapter() {
                    @Override
                    public CompletionStage<ZLinkObjectReserveResult> reserve(
                            ZLinkObjectReservationRequest request,
                            ZLinkStoreCancellation cancellation,
                            String reservationId) {
                        reserveCalls.incrementAndGet();
                        ids.add(reservationId);
                        return delegate.reserve(request, cancellation, reservationId)
                                .thenCompose(
                                        result -> {
                                            if (droppedOnce.compareAndSet(false, true)) {
                                                return CompletableFuture.failedFuture(
                                                        new TimeoutException(
                                                                "simulated lost Reserve response"));
                                            }
                                            return CompletableFuture.completedFuture(result);
                                        });
                    }

                    @Override
                    public CompletionStage<ZLinkAuthorityReadResult> read(
                            String key, ZLinkStoreCancellation cancellation) {
                        return delegate.read(key, cancellation);
                    }

                    @Override
                    public CompletionStage<ZLinkCreationTerminalReadResult> readCreationTerminal(
                            ZLinkCreationOperationIdentity operation,
                            ZLinkStoreCancellation cancellation) {
                        return delegate.readCreationTerminal(operation, cancellation);
                    }
                };
        var op = new ZLinkCreationOperationIdentity(SRC_RID, 1, 30, 31);
        var req = actorRequest("actor-lost-reserve", owner, desc, op);
        var continued = new AtomicBoolean();
        var finished = new AtomicBoolean();
        var unanswered = new AtomicInteger();
        var tracker =
                (ZLinkUnconfirmedReservationTracker)
                        (key, reservationId, token) ->
                                new ZLinkUnconfirmedReservationTracker.Handle() {
                                    @Override
                                    public ZLinkUnconfirmedReservationTracker.Write
                                            writeSubmitted() {
                                        return new ZLinkUnconfirmedReservationTracker.Write() {
                                            @Override
                                            public void answered() {}

                                            @Override
                                            public void unanswered() {
                                                unanswered.incrementAndGet();
                                            }
                                        };
                                    }

                                    @Override
                                    public boolean tryContinue() {
                                        continued.set(true);
                                        return true;
                                    }

                                    @Override
                                    public void markCreationFinished() {
                                        finished.set(true);
                                    }

                                    @Override
                                    public void finishProcessing() {}
                                };
        var result =
                assertInstanceOf(
                        ZLinkObjectReserved.class,
                        ZLinkTargetReservation.reserve(
                                        wrapper, tracker, req, () -> false, () -> true)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
        assertEquals(
                1, reserveCalls.get(), "Must recover applied reservation without resubmitting");
        assertEquals(ids.getFirst(), result.reservation().reservationVersion());
        assertEquals(1, unanswered.get());
        assertTrue(continued.get());
        assertTrue(
                !finished.get(),
                "Earlier unanswered Reserve write must remain tracked until creation finishes");
    }

    @Test
    void canceledCallerStopsRetryAfterAnUnansweredTargetReserve() throws Exception {
        var delegate = new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var owner = claim(delegate, "owner-stop-retry");
        var desc = descriptor(TARGET_A, owner, 1, 1);
        delegate.updateMeshNode(desc, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);

        var reserveCalls = new AtomicInteger();
        var wrapper =
                new ZLinkLocationStoreTestAdapter() {
                    @Override
                    public CompletionStage<ZLinkObjectReserveResult> reserve(
                            ZLinkObjectReservationRequest request,
                            ZLinkStoreCancellation cancellation,
                            String reservationId) {
                        reserveCalls.incrementAndGet();
                        return CompletableFuture.failedFuture(
                                new TimeoutException("simulated unanswered target Reserve"));
                    }

                    @Override
                    public CompletionStage<ZLinkAuthorityReadResult> read(
                            String key, ZLinkStoreCancellation cancellation) {
                        return delegate.read(key, cancellation);
                    }

                    @Override
                    public CompletionStage<ZLinkCreationTerminalReadResult> readCreationTerminal(
                            ZLinkCreationOperationIdentity operation,
                            ZLinkStoreCancellation cancellation) {
                        return delegate.readCreationTerminal(operation, cancellation);
                    }
                };
        var req =
                actorRequest(
                        "actor-stop-retry",
                        owner,
                        desc,
                        new ZLinkCreationOperationIdentity(SRC_RID, 1, 32, 33));
        var failure =
                assertThrows(
                        ExecutionException.class,
                        () ->
                                ZLinkTargetReservation.reserve(
                                                wrapper,
                                                ZLinkUnconfirmedReservationTracker.NOOP,
                                                req,
                                                () -> false,
                                                () -> true,
                                                () -> reserveCalls.get() > 0)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS));
        assertInstanceOf(java.util.concurrent.CancellationException.class, failure.getCause());
        assertEquals(1, reserveCalls.get());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void reservationDeadlineFollowsTheSelectedWrite(int expireOnAttempt) throws Exception {
        assertEquals(expireOnAttempt, cancelledReserveAttempts(expireOnAttempt));
    }

    @Test
    void reserveBacksOffForFourHundredMillisecondsFromFirstWrite() throws Exception {
        int attempts = cancelledReserveAttempts(0);
        assertTrue(attempts >= 2, "Reserve must retry");
        assertTrue(attempts <= 25, "Reserve must back off: " + attempts);
    }

    private static int cancelledReserveAttempts(int expireOnAttempt) throws Exception {
        var delegate = new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var owner = claim(delegate, "owner-retry");
        var desc = descriptor(TARGET_A, owner, 1, 1);
        delegate.updateMeshNode(desc, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        var request =
                actorRequest(
                        "actor-retry",
                        owner,
                        desc,
                        new ZLinkCreationOperationIdentity(SRC_RID, 1, 42, 43));
        var attempts = new AtomicInteger();
        var expired = new AtomicBoolean();
        var started = new AtomicLong();
        var store =
                new ZLinkLocationStoreTestAdapter() {
                    @Override
                    public CompletionStage<ZLinkObjectReserveResult> reserve(
                            ZLinkObjectReservationRequest request,
                            ZLinkStoreCancellation cancellation,
                            String reservationId) {
                        int attempt = attempts.incrementAndGet();
                        if (attempt == 1) {
                            started.set(System.nanoTime());
                        }
                        if (attempt == expireOnAttempt
                                || (expireOnAttempt == 0
                                        && attempt >= 2
                                        && System.nanoTime() - started.get()
                                                >= TimeUnit.MILLISECONDS.toNanos(400))) {
                            expired.set(true);
                        }
                        return CompletableFuture.failedFuture(
                                new CancellationException("Store cancelled"));
                    }

                    @Override
                    public CompletionStage<ZLinkAuthorityReadResult> read(
                            String key, ZLinkStoreCancellation cancellation) {
                        return delegate.read(key, cancellation);
                    }

                    @Override
                    public CompletionStage<ZLinkCreationTerminalReadResult> readCreationTerminal(
                            ZLinkCreationOperationIdentity operation,
                            ZLinkStoreCancellation cancellation) {
                        return delegate.readCreationTerminal(operation, cancellation);
                    }
                };
        var result =
                ZLinkTargetReservation.reserve(store, null, request, expired::get, () -> true)
                        .toCompletableFuture();
        var failure = assertThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS));
        assertEquals(
                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        return attempts.get();
    }

    @Test
    void lostReserveResponseAfterDeadlineStaysTrackedForRenewalCleanup() throws Exception {
        var expired = new AtomicBoolean(false);
        var finished = new AtomicBoolean(false);
        var processingEnded = new AtomicBoolean(false);
        var unanswered = new AtomicInteger();
        var submitted = new AtomicInteger();
        var wrapper =
                new ZLinkLocationStoreTestAdapter() {
                    @Override
                    public CompletionStage<ZLinkObjectReserveResult> reserve(
                            ZLinkObjectReservationRequest request,
                            ZLinkStoreCancellation cancellation,
                            String reservationId) {
                        submitted.incrementAndGet();
                        expired.set(true);
                        return CompletableFuture.failedFuture(new TimeoutException("late write"));
                    }
                };
        var owner = new ZLinkLocationOwnerToken("owner-a", 1);
        var desc = descriptor(TARGET_A, owner, 1, 1);
        var req =
                actorRequest(
                        "actor-late-reserve",
                        owner,
                        desc,
                        new ZLinkCreationOperationIdentity(SRC_RID, 1, 40, 41));
        var tracker =
                (ZLinkUnconfirmedReservationTracker)
                        (key, reservationId, token) ->
                                new ZLinkUnconfirmedReservationTracker.Handle() {
                                    @Override
                                    public ZLinkUnconfirmedReservationTracker.Write
                                            writeSubmitted() {
                                        return new ZLinkUnconfirmedReservationTracker.Write() {
                                            @Override
                                            public void answered() {}

                                            @Override
                                            public void unanswered() {
                                                unanswered.incrementAndGet();
                                            }
                                        };
                                    }

                                    @Override
                                    public boolean tryContinue() {
                                        return true;
                                    }

                                    @Override
                                    public void markCreationFinished() {
                                        finished.set(true);
                                    }

                                    @Override
                                    public void finishProcessing() {
                                        processingEnded.set(true);
                                    }
                                };
        var future =
                ZLinkTargetReservation.reserve(wrapper, tracker, req, expired::get, () -> true)
                        .toCompletableFuture();
        var failure = assertThrows(ExecutionException.class, () -> future.get(5, TimeUnit.SECONDS));
        var framework = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
        assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, framework.kind());
        assertEquals(1, submitted.get());
        assertEquals(1, unanswered.get());
        assertTrue(processingEnded.get());
        assertTrue(
                !finished.get(), "Unconfirmed reservation must stay tracked for renewal cleanup");
    }

    @Test
    void fullTargetLeavesNoPendingReservationAndCapacityExhaustedIsReturned() throws Exception {
        var store = new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var owner = claim(store, "owner-a");
        var desc = descriptor(TARGET_A, owner, 1, 1);
        store.updateMeshNode(desc, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);

        var first =
                actorRequest(
                        "actor-1",
                        owner,
                        desc,
                        new ZLinkCreationOperationIdentity(SRC_RID, 1, 50, 51));
        assertInstanceOf(
                ZLinkObjectReserved.class,
                store.reserve(first, () -> false).toCompletableFuture().get(5, TimeUnit.SECONDS));

        var second =
                actorRequest(
                        "actor-2",
                        owner,
                        desc,
                        new ZLinkCreationOperationIdentity(SRC_RID, 1, 50, 52));
        assertInstanceOf(
                ZLinkPlacementCapacityExhausted.class,
                store.reserve(second, () -> false).toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertInstanceOf(
                ZLinkAuthorityMissing.class,
                store.read(second.authorityKey(), () -> false)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
    }

    @Test
    void rejectedOperationReplayedWithLostReserveReadsAuthorityThenTerminalAndDoesNotResubmit()
            throws Exception {
        var delegate = new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var owner = claim(delegate, "owner-a");
        var desc = descriptor(TARGET_A, owner, 1, 2);
        delegate.updateMeshNode(desc, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);

        var op = new ZLinkCreationOperationIdentity(SRC_RID, 1, 60, 61);
        var req = actorRequest("actor-rejected", owner, desc, op);
        var reserved =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                delegate.reserve(req, () -> false)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .reservation();
        byte[] rejectedEnvelope =
                new ZLinkServiceM6BWireCodec()
                        .encodeCreationOperationTerminal(
                                new ZLinkServiceM6BWireCodec.ActorCreationTerminal(
                                        RequestResult.OK.value(),
                                        FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                                        new ZLinkServiceM6BWireCodec.ActorCreateTerminal(
                                                ZLinkServiceM6BWireCodec.ActorCreateResult.REJECTED,
                                                new ActorRef(
                                                        "actor-rejected",
                                                        reserved.objectGeneration(),
                                                        MESH,
                                                        TARGET_A)),
                                        null));
        var terminal =
                new ZLinkCreationOperationTerminal(
                        op,
                        reserved,
                        ZLinkCreationTerminalState.REJECTED,
                        rejectedEnvelope,
                        NOW.plus(Duration.ofMinutes(5)));
        assertEquals(
                ZLinkObjectRejectResult.REJECTED,
                delegate.reject(reserved, terminal, () -> false)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));

        var reserveCalls = new AtomicInteger();
        var readOrder = new CopyOnWriteArrayList<String>();
        var wrapper =
                new ZLinkLocationStoreTestAdapter() {
                    @Override
                    public CompletionStage<ZLinkObjectReserveResult> reserve(
                            ZLinkObjectReservationRequest request,
                            ZLinkStoreCancellation cancellation,
                            String reservationId) {
                        reserveCalls.incrementAndGet();
                        return CompletableFuture.failedFuture(
                                new TimeoutException("Reserve response lost"));
                    }

                    @Override
                    public CompletionStage<ZLinkAuthorityReadResult> read(
                            String key, ZLinkStoreCancellation cancellation) {
                        readOrder.add("authority");
                        return delegate.read(key, cancellation);
                    }

                    @Override
                    public CompletionStage<ZLinkCreationTerminalReadResult> readCreationTerminal(
                            ZLinkCreationOperationIdentity operation,
                            ZLinkStoreCancellation cancellation) {
                        readOrder.add("terminal");
                        return delegate.readCreationTerminal(operation, cancellation);
                    }
                };

        var result =
                assertInstanceOf(
                        ZLinkObjectOperationCompleted.class,
                        ZLinkTargetReservation.reserve(
                                        wrapper,
                                        ZLinkUnconfirmedReservationTracker.NOOP,
                                        req,
                                        () -> false,
                                        () -> true)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
        assertEquals(1, reserveCalls.get(), "Must not resubmit Reserve after Rejected terminal");
        assertEquals(List.of("authority", "terminal"), readOrder);
        var decoded =
                new ZLinkServiceM6BWireCodec()
                        .decodeCreationOperationTerminal(result.terminalEnvelope(), MESH, TARGET_A);
        assertEquals(
                ZLinkServiceM6BWireCodec.ActorCreateResult.REJECTED, decoded.creation().result());
        assertEquals("actor-rejected", decoded.creation().actor().actorId());
        assertEquals(reserved.objectGeneration(), decoded.creation().actor().objectGeneration());
    }

    @Test
    void reserveConflictReadsAuthorityThenTerminalAndReturnsStoredResult() throws Exception {
        var delegate = new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var owner = claim(delegate, "owner-a");
        var desc = descriptor(TARGET_A, owner, 1, 2);
        delegate.updateMeshNode(desc, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);

        var op = new ZLinkCreationOperationIdentity(SRC_RID, 1, 62, 63);
        var req = actorRequest("actor-reserve-conflict", owner, desc, op);
        var reserved =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                delegate.reserve(req, () -> false)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .reservation();
        byte[] envelope =
                createdEnvelope("actor-reserve-conflict", reserved.objectGeneration(), TARGET_A);
        var terminal =
                new ZLinkCreationOperationTerminal(
                        op,
                        reserved,
                        ZLinkCreationTerminalState.CREATED,
                        envelope,
                        NOW.plus(Duration.ofMinutes(5)));
        byte[] ready =
                new ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                ZLinkActorAuthorityPayloadCodec.State.READY,
                                ACTOR_TYPE,
                                "actor-reserve-conflict",
                                desc.entrySpotId().orElseThrow(),
                                1,
                                1,
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                MESH,
                                TARGET_A,
                                1);
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                delegate.commit(reserved, ready, terminal, () -> false)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));

        var readOrder = new CopyOnWriteArrayList<String>();
        var wrapper =
                new ZLinkLocationStoreTestAdapter() {
                    @Override
                    public CompletionStage<ZLinkObjectReserveResult> reserve(
                            ZLinkObjectReservationRequest request,
                            ZLinkStoreCancellation cancellation,
                            String reservationId) {
                        return CompletableFuture.completedFuture(
                                new ZLinkObjectConflict(new ZLinkAuthorityMissing(NOW)));
                    }

                    @Override
                    public CompletionStage<ZLinkAuthorityReadResult> read(
                            String key, ZLinkStoreCancellation cancellation) {
                        readOrder.add("authority");
                        return delegate.read(key, cancellation);
                    }

                    @Override
                    public CompletionStage<ZLinkCreationTerminalReadResult> readCreationTerminal(
                            ZLinkCreationOperationIdentity operation,
                            ZLinkStoreCancellation cancellation) {
                        readOrder.add("terminal");
                        return delegate.readCreationTerminal(operation, cancellation);
                    }
                };

        var result =
                assertInstanceOf(
                        ZLinkObjectOperationCompleted.class,
                        ZLinkTargetReservation.reserve(
                                        wrapper,
                                        ZLinkUnconfirmedReservationTracker.NOOP,
                                        req,
                                        () -> false,
                                        () -> true)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
        assertEquals(List.of("authority", "terminal"), readOrder);
        var decoded =
                new ZLinkServiceM6BWireCodec()
                        .decodeCreationOperationTerminal(result.terminalEnvelope(), MESH, TARGET_A);
        assertEquals(
                ZLinkServiceM6BWireCodec.ActorCreateResult.CREATED, decoded.creation().result());
    }

    @Test
    void resultBatchConflictOnSameTargetRetriesOnceAndRunsCallbackOnce() throws Exception {
        var raw = new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var conflictedOnce = new AtomicBoolean();
        var commitAttempts = new AtomicInteger();
        var readOrder = new CopyOnWriteArrayList<String>();
        var recordingReads = new AtomicBoolean();
        var store =
                new systems.zlink.framework.locationprovider.ZLinkLocationStore() {
                    @Override
                    public CompletionStage<ZLinkStoreReadResult> read(
                            ZLinkStoreKey key,
                            systems.zlink.framework.locationprovider.ZLinkStoreCancellation
                                    cancellation) {
                        if (recordingReads.get()) {
                            if (key.value().startsWith("authority\0")) {
                                readOrder.add("authority");
                            } else if (key.value().startsWith("creation-terminal\0")) {
                                readOrder.add("terminal");
                            } else if (key.value().startsWith("mesh-node\0")) {
                                readOrder.add("descriptor");
                            }
                        }
                        return raw.read(key, cancellation);
                    }

                    @Override
                    public CompletionStage<ZLinkStoreWriteResult> write(
                            ZLinkStoreWriteRequest request,
                            systems.zlink.framework.locationprovider.ZLinkStoreCancellation
                                    cancellation) {
                        boolean isResultBatch =
                                request.mutations().stream()
                                        .anyMatch(
                                                m ->
                                                        m.key()
                                                                .value()
                                                                .startsWith("creation-terminal\0"));
                        if (isResultBatch) {
                            commitAttempts.incrementAndGet();
                            if (conflictedOnce.compareAndSet(false, true)) {
                                recordingReads.set(true);
                                return CompletableFuture.completedFuture(
                                        new ZLinkStoreWriteConflict(NOW));
                            }
                        }
                        return raw.write(request, cancellation);
                    }

                    @Override
                    public CompletionStage<ZLinkStoreScanResult> scan(
                            ZLinkStoreScanRequest request,
                            systems.zlink.framework.locationprovider.ZLinkStoreCancellation
                                    cancellation) {
                        return raw.scan(request, cancellation);
                    }
                };
        var repo = new ZLinkProviderLocationRepository(store);
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                repo.claimOwnerLease("owner-a", Duration.ofHours(1))
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .token();
        var desc = descriptor(TARGET_A, owner, 1, 2);
        repo.updateMeshNode(desc, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);

        var op = new ZLinkCreationOperationIdentity(SRC_RID, 1, 70, 71);
        var req = actorRequest("actor-commit-conflict", owner, desc, op);
        var reserved =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repo.reserve(req, () -> false)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .reservation();
        byte[] ready =
                new ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                ZLinkActorAuthorityPayloadCodec.State.READY,
                                ACTOR_TYPE,
                                "actor-commit-conflict",
                                desc.entrySpotId().orElseThrow(),
                                1,
                                1,
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                MESH,
                                TARGET_A,
                                1);
        byte[] envelope =
                createdEnvelope("actor-commit-conflict", reserved.objectGeneration(), TARGET_A);
        var terminal =
                new ZLinkCreationOperationTerminal(
                        op,
                        reserved,
                        ZLinkCreationTerminalState.CREATED,
                        envelope,
                        NOW.plus(Duration.ofMinutes(5)));

        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                repo.commit(reserved, ready, terminal, () -> false)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
        assertEquals(2, commitAttempts.get());
        int authIdx = readOrder.indexOf("authority");
        int termIdx = readOrder.indexOf("terminal");
        int descIdx = readOrder.indexOf("descriptor");
        assertTrue(
                authIdx >= 0 && termIdx > authIdx,
                "Must read authority before terminal: " + readOrder);
        assertTrue(
                descIdx > termIdx,
                "Must re-read descriptor/capacity before resubmitting: " + readOrder);
        var snapshot =
                assertInstanceOf(
                        ZLinkAuthoritySnapshot.class,
                        repo.read(req.authorityKey(), () -> false)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
        assertTrue(snapshot.pendingCreation().isEmpty());
    }

    @Test
    void lostResultBatchResponseAppliedReturnsTerminalFoundWithoutResubmitting() throws Exception {
        var delegate = new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var owner = claim(delegate, "owner-a");
        var desc = descriptor(TARGET_A, owner, 1, 2);
        delegate.updateMeshNode(desc, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);

        var op = new ZLinkCreationOperationIdentity(SRC_RID, 1, 80, 81);
        var req = actorRequest("actor-lost-commit-applied", owner, desc, op);
        var reserved =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                delegate.reserve(req, () -> false)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .reservation();
        byte[] ready =
                new ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                ZLinkActorAuthorityPayloadCodec.State.READY,
                                ACTOR_TYPE,
                                "actor-lost-commit-applied",
                                desc.entrySpotId().orElseThrow(),
                                1,
                                1,
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                MESH,
                                TARGET_A,
                                1);
        byte[] envelope =
                createdEnvelope("actor-lost-commit-applied", reserved.objectGeneration(), TARGET_A);
        var terminal =
                new ZLinkCreationOperationTerminal(
                        op,
                        reserved,
                        ZLinkCreationTerminalState.CREATED,
                        envelope,
                        NOW.plus(Duration.ofMinutes(5)));

        var commitCalls = new AtomicInteger();
        var readOrder = new CopyOnWriteArrayList<String>();
        var wrapper =
                new ZLinkLocationStoreTestAdapter() {
                    @Override
                    public CompletionStage<ZLinkObjectCommitResult> commit(
                            ZLinkObjectReservation r,
                            byte[] readyPayload,
                            ZLinkCreationOperationTerminal t,
                            ZLinkStoreCancellation cancellation) {
                        commitCalls.incrementAndGet();
                        return delegate.commit(r, readyPayload, t, cancellation)
                                .thenCompose(
                                        applied ->
                                                CompletableFuture.failedFuture(
                                                        new TimeoutException(
                                                                "commit response lost after apply")));
                    }

                    @Override
                    public CompletionStage<ZLinkAuthorityReadResult> read(
                            String key, ZLinkStoreCancellation cancellation) {
                        readOrder.add("authority");
                        return delegate.read(key, cancellation);
                    }

                    @Override
                    public CompletionStage<ZLinkCreationTerminalReadResult> readCreationTerminal(
                            ZLinkCreationOperationIdentity operation,
                            ZLinkStoreCancellation cancellation) {
                        readOrder.add("terminal");
                        return delegate.readCreationTerminal(operation, cancellation);
                    }
                };

        var settled =
                ZLinkTargetReservation.settle(
                                wrapper,
                                reserved,
                                op,
                                () -> true,
                                current -> wrapper.commit(current, ready, terminal, () -> false),
                                status ->
                                        status == ZLinkObjectCommitResult.COMMITTED
                                                || status
                                                        == ZLinkObjectCommitResult
                                                                .ALREADY_COMMITTED)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        assertEquals(ZLinkTargetReservation.SettleOutcome.TERMINAL_FOUND, settled.outcome());
        assertEquals(1, commitCalls.get());
        assertEquals(List.of("authority", "terminal"), readOrder);
    }

    @Test
    void lostResultBatchResponseUnappliedResubmitsWithoutDeadlineAndStopsWhenLeaseEnds()
            throws Exception {
        var delegate = new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var owner = claim(delegate, "owner-a");
        var desc = descriptor(TARGET_A, owner, 1, 2);
        delegate.updateMeshNode(desc, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);

        var op = new ZLinkCreationOperationIdentity(SRC_RID, 1, 82, 83);
        var req = actorRequest("actor-lost-commit-unapplied", owner, desc, op);
        var reserved =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                delegate.reserve(req, () -> false)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .reservation();
        byte[] ready =
                new ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                ZLinkActorAuthorityPayloadCodec.State.READY,
                                ACTOR_TYPE,
                                "actor-lost-commit-unapplied",
                                desc.entrySpotId().orElseThrow(),
                                1,
                                1,
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                MESH,
                                TARGET_A,
                                1);
        byte[] envelope =
                createdEnvelope(
                        "actor-lost-commit-unapplied", reserved.objectGeneration(), TARGET_A);
        var terminal =
                new ZLinkCreationOperationTerminal(
                        op,
                        reserved,
                        ZLinkCreationTerminalState.CREATED,
                        envelope,
                        NOW.plus(Duration.ofMinutes(5)));

        var dropOnce = new AtomicBoolean();
        var commitCalls = new AtomicInteger();
        var readOrder = new CopyOnWriteArrayList<String>();
        var wrapper =
                new ZLinkLocationStoreTestAdapter() {
                    @Override
                    public CompletionStage<ZLinkObjectCommitResult> commit(
                            ZLinkObjectReservation r,
                            byte[] readyPayload,
                            ZLinkCreationOperationTerminal t,
                            ZLinkStoreCancellation cancellation) {
                        commitCalls.incrementAndGet();
                        if (dropOnce.compareAndSet(false, true)) {
                            return CompletableFuture.failedFuture(
                                    new TimeoutException("commit dropped before apply"));
                        }
                        return delegate.commit(r, readyPayload, t, cancellation);
                    }

                    @Override
                    public CompletionStage<ZLinkAuthorityReadResult> read(
                            String key, ZLinkStoreCancellation cancellation) {
                        readOrder.add("authority");
                        return delegate.read(key, cancellation);
                    }

                    @Override
                    public CompletionStage<ZLinkCreationTerminalReadResult> readCreationTerminal(
                            ZLinkCreationOperationIdentity operation,
                            ZLinkStoreCancellation cancellation) {
                        readOrder.add("terminal");
                        return delegate.readCreationTerminal(operation, cancellation);
                    }
                };

        var settled =
                ZLinkTargetReservation.settle(
                                wrapper,
                                reserved,
                                op,
                                () -> true,
                                current -> wrapper.commit(current, ready, terminal, () -> false),
                                status ->
                                        status == ZLinkObjectCommitResult.COMMITTED
                                                || status
                                                        == ZLinkObjectCommitResult
                                                                .ALREADY_COMMITTED)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        assertEquals(ZLinkTargetReservation.SettleOutcome.APPLIED, settled.outcome());
        assertEquals(2, commitCalls.get());
        assertEquals(List.of("authority", "terminal"), readOrder);

        // Verify settlement stops cleanly once owner lease / lifecycle ends.
        var op2 = new ZLinkCreationOperationIdentity(SRC_RID, 1, 84, 85);
        var req2 = actorRequest("actor-lost-commit-stop", owner, desc, op2);
        var reserved2 =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                delegate.reserve(req2, () -> false)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .reservation();
        var ownsLive = new AtomicBoolean(true);
        var failedAttempts = new AtomicInteger();
        var staleResult =
                ZLinkTargetReservation.settle(
                                wrapper,
                                reserved2,
                                op2,
                                ownsLive::get,
                                current -> {
                                    if (failedAttempts.incrementAndGet() == 2) {
                                        ownsLive.set(false);
                                    }
                                    return CompletableFuture.failedFuture(
                                            new TimeoutException("still unavailable"));
                                },
                                status -> true)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        assertEquals(ZLinkTargetReservation.SettleOutcome.LEASE_ENDED, staleResult.outcome());
        assertEquals(2, failedAttempts.get());
    }

    @Test
    void abortReservationConflictRetriesAndClearsPendingReservation() throws Exception {
        var delegate = new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var owner = claim(delegate, "owner-a");
        var desc = descriptor(TARGET_A, owner, 1, 2);
        delegate.updateMeshNode(desc, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);

        var op = new ZLinkCreationOperationIdentity(SRC_RID, 1, 90, 91);
        var req = actorRequest("actor-abort-conflict", owner, desc, op);
        var reserved =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                delegate.reserve(req, () -> false)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .reservation();

        var conflictOnce = new AtomicBoolean();
        var abortCalls = new AtomicInteger();
        var readOrder = new CopyOnWriteArrayList<String>();
        var wrapper =
                new ZLinkLocationStoreTestAdapter() {
                    @Override
                    public CompletionStage<ZLinkObjectAbortResult> abort(
                            ZLinkObjectReservation r, ZLinkStoreCancellation cancellation) {
                        abortCalls.incrementAndGet();
                        if (conflictOnce.compareAndSet(false, true)) {
                            return CompletableFuture.completedFuture(ZLinkObjectAbortResult.STALE);
                        }
                        return delegate.abort(r, cancellation);
                    }

                    @Override
                    public CompletionStage<ZLinkAuthorityReadResult> read(
                            String key, ZLinkStoreCancellation cancellation) {
                        readOrder.add("authority");
                        return delegate.read(key, cancellation);
                    }
                };

        var settled =
                ZLinkTargetReservation.settle(
                                wrapper,
                                reserved,
                                null,
                                () -> true,
                                current -> wrapper.abort(current, () -> false),
                                status -> status != ZLinkObjectAbortResult.STALE)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        assertEquals(ZLinkTargetReservation.SettleOutcome.APPLIED, settled.outcome());
        assertEquals(2, abortCalls.get());
        assertEquals(List.of("authority"), readOrder);
        assertInstanceOf(
                ZLinkAuthorityMissing.class,
                delegate.read(req.authorityKey(), () -> false)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
    }

    @Test
    void expiredTerminalRetentionOmitsTerminalAndCommitsAuthority() throws Exception {
        var raw = new ZLinkInMemoryLocationStore(Clock.fixed(NOW, ZoneOffset.UTC));
        var repo = new ZLinkProviderLocationRepository(raw);
        var owner =
                assertInstanceOf(
                                ZLinkOwnerLeaseClaimed.class,
                                repo.claimOwnerLease("owner-a", Duration.ofHours(1))
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .token();
        var desc = descriptor(TARGET_A, owner, 1, 2);
        repo.updateMeshNode(desc, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);

        var op = new ZLinkCreationOperationIdentity(SRC_RID, 1, 95, 96);
        var req = actorRequest("actor-expired-terminal", owner, desc, op);
        var reserved =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repo.reserve(req, () -> false)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .reservation();
        byte[] ready =
                new ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                ZLinkActorAuthorityPayloadCodec.State.READY,
                                ACTOR_TYPE,
                                "actor-expired-terminal",
                                desc.entrySpotId().orElseThrow(),
                                1,
                                1,
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                MESH,
                                TARGET_A,
                                1);
        byte[] envelope =
                createdEnvelope("actor-expired-terminal", reserved.objectGeneration(), TARGET_A);
        var expiredTerminal =
                new ZLinkCreationOperationTerminal(
                        op,
                        reserved,
                        ZLinkCreationTerminalState.CREATED,
                        envelope,
                        NOW.minusSeconds(1));

        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                repo.commit(reserved, ready, expiredTerminal, () -> false)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
        assertInstanceOf(
                ZLinkAuthoritySnapshot.class,
                repo.read(req.authorityKey(), () -> false)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
        assertInstanceOf(
                systems.zlink.framework.runtime.internal.locations.ZLinkCreationTerminalMissing
                        .class,
                repo.readCreationTerminal(op, () -> false)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS));
    }

    @Test
    void creationPayloadBoundariesAcceptZeroAndOneMiBAndRejectOneMiBPlusOne() {
        var codec = new ZLinkServiceM6BWireCodec();
        int max = ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES;
        for (int size : new int[] {0, max}) {
            byte[] bytes = new byte[size];
            var payload =
                    new ZLinkServiceM6AWireCodec.ApplicationPayload(
                            "ZLinkFrameworkCreationRequest", "application/octet-stream", bytes);
            var actorCmd =
                    new ZLinkServiceM6BWireCodec.ActorCreate(
                            1, 2, 3, SRC_RID, 1, "a", ACTOR_TYPE, TARGET_A, 1, payload, 9999L);
            byte[] encodedActor = codec.encodeActorCreateHeader(actorCmd);
            var decodedActor =
                    systems.zlink.framework.runtime.internal.service.ZLinkControlWireTestDecoder
                            .decodeActorCreateHeader(codec, encodedActor);
            assertEquals(size, decodedActor.payload().payload().length);

            var spotCmd =
                    new ZLinkServiceM6BWireCodec.UserSpotCreate(
                            1, 2, 3, SRC_RID, 1, "s", SPOT_TYPE, TARGET_A, 1, payload, 9999L);
            byte[] encodedSpot = codec.encodeUserSpotCreateHeader(spotCmd);
            var decodedSpot =
                    systems.zlink.framework.runtime.internal.service.ZLinkControlWireTestDecoder
                            .decodeUserSpotCreateHeader(codec, encodedSpot);
            assertEquals(size, decodedSpot.payload().payload().length);
        }

        var oversized =
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        "ZLinkFrameworkCreationRequest",
                        "application/octet-stream",
                        new byte[max + 1]);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ZLinkServiceM6BWireCodec.ActorCreate(
                                1,
                                2,
                                3,
                                SRC_RID,
                                1,
                                "a",
                                ACTOR_TYPE,
                                TARGET_A,
                                1,
                                oversized,
                                9999L));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ZLinkServiceM6BWireCodec.UserSpotCreate(
                                1, 2, 3, SRC_RID, 1, "s", SPOT_TYPE, TARGET_A, 1, oversized,
                                9999L));
        var actorIntentErr =
                assertThrows(
                        ZLinkFrameworkException.class,
                        () ->
                                new ZLinkInternalMeshNode.ActorCreateIntent(
                                        "a", ACTOR_TYPE, TARGET_A, 1, oversized, 2, 3, 9999L));
        assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, actorIntentErr.kind());
        var spotIntentErr =
                assertThrows(
                        ZLinkFrameworkException.class,
                        () ->
                                new ZLinkInternalMeshNode.UserSpotCreateIntent(
                                        "s", SPOT_TYPE, TARGET_A, 1, oversized, 9999L));
        assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, spotIntentErr.kind());
    }

    private static ZLinkLocationOwnerToken claim(ZLinkInMemoryLocationStore store, String ownerId)
            throws Exception {
        return assertInstanceOf(
                        ZLinkOwnerLeaseClaimed.class,
                        store.claimOwnerLease(ownerId, Duration.ofHours(1))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS))
                .token();
    }

    private static ZLinkMeshNodeDescriptor descriptor(
            RoutingId rid, ZLinkLocationOwnerToken owner, long generation, int actorLimit) {
        return new ZLinkMeshNodeDescriptor(
                MESH,
                rid,
                generation,
                1,
                "tcp://127.0.0.1:7100",
                Map.of(),
                1,
                List.of(
                        new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.ACTOR,
                                ACTOR_TYPE,
                                ZLinkObjectMaintenancePolicyKind.DISABLED,
                                false,
                                0),
                        new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.USER_SPOT,
                                SPOT_TYPE,
                                ZLinkObjectMaintenancePolicyKind.DISABLED,
                                false,
                                0)),
                ZLinkMeshNodeObjectRole.SERVER,
                Optional.of("entry-" + rid.toHex()),
                100,
                new ZLinkPlacementCapacity(
                        new ZLinkCapacityUsage(0, 0, actorLimit),
                        new ZLinkCapacityUsage(0, 0, 10),
                        List.of(
                                new systems.zlink.framework.locations.ZLinkSpotTypeCapacity(
                                        ZLinkPlacementObjectKind.USER_SPOT,
                                        SPOT_TYPE,
                                        new ZLinkCapacityUsage(0, 0, 10)))),
                new ZLinkActivationConcurrency(0, 64),
                Optional.empty(),
                ZLinkFrameworkRuntimeState.SERVING,
                "sec",
                owner.ownerId(),
                owner.leaseGeneration(),
                NOW);
    }

    private static ZLinkObjectReservationRequest actorRequest(
            String actorId,
            ZLinkLocationOwnerToken owner,
            ZLinkMeshNodeDescriptor desc,
            ZLinkCreationOperationIdentity op) {
        byte[] creating =
                new ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                ZLinkActorAuthorityPayloadCodec.State.CREATING,
                                ACTOR_TYPE,
                                actorId,
                                desc.entrySpotId().orElseThrow(),
                                desc.lifecycleGeneration(),
                                1,
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                MESH,
                                desc.rid(),
                                desc.lifecycleGeneration());
        return new ZLinkObjectReservationRequest(
                ZLinkPlacementObjectKind.ACTOR,
                ZLinkAuthorityKeyCodec.actor(actorId),
                ACTOR_TYPE,
                op,
                new ZLinkMeshNodeDescriptorKey(MESH, desc.rid()),
                desc.lifecycleGeneration(),
                owner,
                creating,
                ZLinkPlacementCapacityBundle.actor(1));
    }

    private static byte[] createdEnvelope(String actorId, long generation, RoutingId targetRid) {
        return new ZLinkServiceM6BWireCodec()
                .encodeCreationOperationTerminal(
                        new ZLinkServiceM6BWireCodec.ActorCreationTerminal(
                                RequestResult.OK.value(),
                                FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                                new ZLinkServiceM6BWireCodec.ActorCreateTerminal(
                                        ZLinkServiceM6BWireCodec.ActorCreateResult.CREATED,
                                        new ActorRef(actorId, generation, MESH, targetRid)),
                                null));
    }
}
