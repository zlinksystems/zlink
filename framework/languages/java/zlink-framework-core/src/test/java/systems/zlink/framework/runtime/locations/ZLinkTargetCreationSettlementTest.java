/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkObjectCapability;
import systems.zlink.framework.locations.ZLinkObjectMaintenancePolicyKind;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationOperationIdentity;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationTerminalFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectAbortResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectCommitResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectConflict;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservation;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservationRequest;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReserved;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkTargetReservation;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess;
import systems.zlink.framework.spots.ZLinkActorCreateResponse;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotCreateResponse;
import systems.zlink.framework.spots.ZLinkSpotCreateState;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * How a target finishes a creation whose Store answers or owner lease it lost (Location runtime §7,
 * §7.1), and what its next renewal removes.
 */
final class ZLinkTargetCreationSettlementTest {
    private static final String MESH = "settlement";
    private static final String ACTOR_TYPE = "worker";
    private static final String SPOT_TYPE = "room";
    private static final Duration TTL = Duration.ofSeconds(30);
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final Instant NOW = Instant.parse("2026-12-25T11:00:00Z");

    @Test
    void aRenewalLeavesAReservationThatIsStillProcessed() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        var reserveApplied = new CompletableFuture<Void>();
        var releaseReserve = new CompletableFuture<Void>();
        var heldOnce = new AtomicBoolean();
        var abortedByRenewal = new AtomicInteger();

        try (var host = new FixtureHost("one", null, backing)) {
            host.calls =
                    (method, args, call) -> {
                        if (method.equals("abort")) {
                            abortedByRenewal.incrementAndGet();
                            return call.get();
                        }
                        if (method.equals("reserve") && heldOnce.compareAndSet(false, true)) {
                            return call.get()
                                    .thenCompose(
                                            result -> {
                                                reserveApplied.complete(null);
                                                return releaseReserve.thenApply(ignored -> result);
                                            });
                        }
                        return call.get();
                    };

            String actorId = "inflight-actor-1";
            var first = host.runtime.actorManager().create(actorId, ACTOR_TYPE).submit();
            reserveApplied.get(WAIT.toNanos(), TimeUnit.NANOSECONDS);

            // Renewal runs while the Reserve response is held in flight.
            assertTrue(
                    host.locations
                            .renewOwnerLeaseOnce()
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS),
                    host.locations::lastError);
            assertEquals(0, abortedByRenewal.get(), "renewal must not abort an in-flight Reserve");
            assertInstanceOf(
                    ZLinkAuthoritySnapshot.class,
                    host.provider
                            .read(ZLinkAuthorityKeyCodec.actor(actorId), () -> false)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS),
                    "in-flight reservation must remain in the Store");

            // While the first Reserve is held, a second Create must wait and fail ALREADY_EXISTS.
            var second = host.runtime.actorManager().create(actorId, ACTOR_TYPE).submit();
            assertFalse(
                    second.toCompletableFuture().isDone(),
                    "second Create must not finish before the in-flight first Create completes");

            releaseReserve.complete(null);
            var created =
                    assertInstanceOf(
                            ZLinkActorCreateResult.Created.class,
                            first.toCompletableFuture().get(WAIT.toNanos(), TimeUnit.NANOSECONDS));
            assertEquals(actorId, created.actor().actorId());
            var secondOutcome =
                    assertThrows(
                            ExecutionException.class,
                            () -> second.toCompletableFuture().get(5, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.ALREADY_EXISTS,
                    assertInstanceOf(ZLinkFrameworkException.class, secondOutcome.getCause())
                            .kind());
            assertEquals(1, host.state.actorFactories.get());
        }
    }

    @Test
    void aRenewalRemovesAReservationThatArrivesLate() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        var actorId = "unanswered-first-actor";
        var key = ZLinkAuthorityKeyCodec.actor(actorId);
        var firstAttemptStarted = new AtomicBoolean();
        var secondAttemptConflict = new AtomicBoolean();
        var writeCount = new AtomicInteger();

        try (var host = new FixtureHost("tracker", null, backing)) {
            var owner = host.locations.currentOwnerToken();
            var descriptor =
                    host.provider
                            .listMeshNodes(MESH, new ZLinkPageRequest(10, null))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .items()
                            .getFirst();
            var op = new ZLinkCreationOperationIdentity(descriptor.rid(), 1, 10, 20);
            var request = actorRequest(actorId, owner, descriptor, op);
            var competingRepo = new ZLinkProviderLocationRepository(backing);
            var competingOwner = claim(competingRepo, "competing-owner");
            var competingDesc = descriptor(RoutingId.from("other-node"), competingOwner, 1, 10);
            competingRepo
                    .updateMeshNode(competingDesc, ZLinkLocationWriteIntent.NEW_CLAIM)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            ZLinkObjectReservation[] competingReservation = new ZLinkObjectReservation[1];

            var firstReservationId = new AtomicReference<String>();
            var wrapped =
                    proxyRepo(
                            host.provider,
                            (method, args, call) -> {
                                if (!method.equals("reserve")) {
                                    return call.get();
                                }
                                int attempt = writeCount.incrementAndGet();
                                if (attempt == 1) {
                                    firstAttemptStarted.set(true);
                                    firstReservationId.set((String) args[2]);
                                    // Lose response of attempt 1 before it reaches the Store.
                                    return CompletableFuture.failedFuture(
                                            new IllegalStateException("lost reserve reply"));
                                }
                                if (attempt == 2) {
                                    secondAttemptConflict.set(true);
                                    // Another reservation occupies the key before attempt 2
                                    // returns.
                                    var otherOp =
                                            new ZLinkCreationOperationIdentity(
                                                    competingDesc.rid(), 1, 30, 40);
                                    var otherReq =
                                            actorRequest(
                                                    actorId,
                                                    competingOwner,
                                                    competingDesc,
                                                    otherOp);
                                    var otherRes =
                                            competingRepo
                                                    .reserve(otherReq, () -> false, "other-res")
                                                    .toCompletableFuture()
                                                    .join();
                                    competingReservation[0] =
                                            assertInstanceOf(ZLinkObjectReserved.class, otherRes)
                                                    .reservation();
                                    return CompletableFuture.completedFuture(
                                            new ZLinkObjectConflict(
                                                    new ZLinkAuthorityMissing(NOW)));
                                }
                                return call.get();
                            });

            var result =
                    ZLinkTargetReservation.reserve(
                                    wrapped,
                                    host.locations.unconfirmedReservationTracker(),
                                    request,
                                    () -> false,
                                    () -> host.locations.holdsOwnerLease(owner))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);

            assertTrue(firstAttemptStarted.get());
            assertTrue(secondAttemptConflict.get());
            assertInstanceOf(ZLinkObjectConflict.class, result);

            // Renewal while the competing reservation occupies the key must NOT drop tracking.
            assertTrue(
                    host.locations
                            .renewOwnerLeaseOnce()
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS),
                    host.locations::lastError);

            // Now the competing reservation aborts and the delayed attempt 1 applies late.
            competingRepo
                    .abort(competingReservation[0], () -> false)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            host.provider
                    .reserve(request, () -> false, firstReservationId.get())
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertInstanceOf(
                    ZLinkAuthoritySnapshot.class,
                    host.provider
                            .read(key, () -> false)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));

            // Next renewal MUST still be tracking attempt 1 and delete the late reservation.
            assertTrue(
                    host.locations
                            .renewOwnerLeaseOnce()
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS),
                    host.locations::lastError);
            assertInstanceOf(
                    ZLinkAuthorityMissing.class,
                    host.provider
                            .read(key, () -> false)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS),
                    "delayed earlier Reserve must still be tracked and cleaned up by renewal");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"actor", "spot"})
    void anUndecodableRequestStoresNoResult(String kind) throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        try (var host = new FixtureHost("decode", null, backing)) {
            var meshNode = host.node();
            long targetGen = meshNode.status().lifecycleGeneration();
            var badPayload =
                    new ZLinkServiceM6AWireCodec.ApplicationPayload(
                            ZLinkServiceM6AWireCodec.CREATION_REQUEST_PACKET_NAME,
                            "application/x-unknown-settlement",
                            new byte[] {1, 2, 3});
            long deadline = System.currentTimeMillis() + 10_000L;

            if (kind.equals("actor")) {
                var intent =
                        new ZLinkInternalMeshNode.ActorCreateIntent(
                                "bad-payload-actor",
                                ACTOR_TYPE,
                                meshNode.status().routingId(),
                                targetGen,
                                badPayload,
                                101L,
                                202L,
                                deadline);
                var resp =
                        meshNode.requestActorCreate(
                                        meshNode.status().routingId(), intent, WAIT, newAppOp())
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
                var decoded =
                        new ZLinkServiceM6BWireCodec()
                                .decodeCreationOperationTerminal(
                                        resp.terminalEnvelope(),
                                        MESH,
                                        meshNode.status().routingId());
                assertTrue(decoded.terminalResult() != RequestResult.OK.value());
                assertInstanceOf(
                        ZLinkAuthorityMissing.class,
                        host.provider
                                .read(
                                        ZLinkAuthorityKeyCodec.actor("bad-payload-actor"),
                                        () -> false)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
                assertEquals(0, host.state.actorFactories.get());
            } else {
                var intent =
                        new ZLinkInternalMeshNode.UserSpotCreateIntent(
                                "bad-payload-spot",
                                SPOT_TYPE,
                                meshNode.status().routingId(),
                                targetGen,
                                badPayload,
                                deadline);
                assertThrows(
                        ExecutionException.class,
                        () ->
                                meshNode.requestUserSpotCreate(
                                                meshNode.status().routingId(),
                                                intent,
                                                WAIT,
                                                303L,
                                                404L,
                                                newAppOp())
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS));
                assertInstanceOf(
                        ZLinkAuthorityMissing.class,
                        host.provider
                                .read(ZLinkAuthorityKeyCodec.spot("bad-payload-spot"), () -> false)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS));
                assertEquals(0, host.state.spotCreates.get());
            }

            var terminals =
                    assertInstanceOf(
                            systems.zlink.framework.locationprovider.ZLinkStoreScanPageResult.class,
                            backing.scan(
                                            new ZLinkStoreScanRequest(
                                                    "creation-terminal\0", null, 100),
                                            () -> false)
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS));
            assertEquals(
                    0,
                    terminals.value().items().size(),
                    "pre-callback payload decode failure must not store a Failed terminal");
        }
    }

    @Test
    void remoteUserSpotCreationKeepsOperationIdAcrossLostReply() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        var observedOperation = new AtomicReference<ZLinkCreationOperationIdentity>();
        var commitApplied = new CompletableFuture<Void>();
        var releaseCommitReply = new CompletableFuture<Void>();
        try (var target = new FixtureHost("spot-operation-target", null, backing);
                var source = new FixtureHost("spot-operation-source", target.endpoint(), backing)) {
            var targetMesh = target.node();
            var sourceMesh = source.node();
            target.awaitPeer();
            source.awaitPeer();
            var operation =
                    new ZLinkCreationOperationIdentity(
                            sourceMesh.status().routingId(),
                            sourceMesh.status().lifecycleGeneration(),
                            701L,
                            702L);
            target.calls =
                    (method, args, call) -> {
                        if (method.equals("reserve")) {
                            observedOperation.set(
                                    ((ZLinkObjectReservationRequest) args[0]).creationOperation());
                        }
                        if (method.equals("commit")) {
                            return call.get()
                                    .thenCompose(
                                            result -> {
                                                commitApplied.complete(null);
                                                return releaseCommitReply.thenApply(
                                                        ignored -> result);
                                            });
                        }
                        return call.get();
                    };
            var payload =
                    new ZLinkServiceM6AWireCodec.ApplicationPayload(
                            ZLinkServiceM6AWireCodec.CREATION_REQUEST_PACKET_NAME,
                            "application/json",
                            "{}".getBytes());
            var intent =
                    new ZLinkInternalMeshNode.UserSpotCreateIntent(
                            "operation-id-spot",
                            SPOT_TYPE,
                            targetMesh.status().routingId(),
                            targetMesh.status().lifecycleGeneration(),
                            payload,
                            System.currentTimeMillis() + WAIT.toMillis());

            var first =
                    sourceMesh
                            .requestAcceptedUserSpotCreate(
                                    targetMesh.status().routingId(),
                                    intent,
                                    Duration.ofMillis(600),
                                    operation.operationIdHigh(),
                                    operation.operationIdLow(),
                                    newAppOp(),
                                    null)
                            .toCompletableFuture();
            commitApplied.get(5, TimeUnit.SECONDS);
            assertThrows(ExecutionException.class, () -> first.get(5, TimeUnit.SECONDS));
            assertEquals(operation, observedOperation.get());
            releaseCommitReply.complete(null);

            target.calls = (method, args, call) -> call.get();
            var replay =
                    sourceMesh
                            .requestAcceptedUserSpotCreate(
                                    targetMesh.status().routingId(),
                                    intent,
                                    WAIT,
                                    operation.operationIdHigh(),
                                    operation.operationIdLow(),
                                    newAppOp(),
                                    null)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            assertEquals(ZLinkServiceM6BWireCodec.UserSpotCreateResult.CREATED, replay.result());
            assertEquals(1, target.state.spotCreates.get());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"actor", "spot"})
    void aRenewalKeepsAConfirmedObject(String kind) throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        try (var host = new FixtureHost("ready", null, backing)) {
            var id = kind.equals("actor") ? "confirmed-actor" : "confirmed-spot";
            var key =
                    kind.equals("actor")
                            ? ZLinkAuthorityKeyCodec.actor(id)
                            : ZLinkAuthorityKeyCodec.spot(id);
            var lostReserve = new AtomicBoolean();
            var lostOnce = new AtomicBoolean();
            host.calls =
                    (method, args, call) -> {
                        if (method.equals("reserve") && lostReserve.compareAndSet(false, true)) {
                            return call.get()
                                    .thenCompose(
                                            ignored ->
                                                    CompletableFuture.failedFuture(
                                                            new IllegalStateException(
                                                                    "lost Reserve reply")));
                        }
                        if (method.equals("commit") && lostOnce.compareAndSet(false, true)) {
                            return call.get()
                                    .thenCompose(
                                            ignored ->
                                                    CompletableFuture.failedFuture(
                                                            new IllegalStateException(
                                                                    "lost commit reply")));
                        }
                        return call.get();
                    };

            if (kind.equals("actor")) {
                host.runtime
                        .actorManager()
                        .create(id, ACTOR_TYPE)
                        .submit()
                        .toCompletableFuture()
                        .get(WAIT.toNanos(), TimeUnit.NANOSECONDS);
            } else {
                var res =
                        host.runtime
                                .spotManager()
                                .getOrCreate(id, SPOT_TYPE)
                                .submit()
                                .toCompletableFuture()
                                .get(WAIT.toNanos(), TimeUnit.NANOSECONDS);
                assertEquals(ZLinkSpotCreateState.CREATED, res.state());
            }
            assertTrue(lostReserve.get(), "Reserve response loss must have fired");
            assertTrue(lostOnce.get(), "commit response loss must have fired");

            // Renewal must NOT delete the confirmed live object's record.
            assertTrue(
                    host.locations
                            .renewOwnerLeaseOnce()
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS),
                    host.locations::lastError);
            var afterRenewal =
                    host.provider
                            .read(key, () -> false)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            assertInstanceOf(
                    ZLinkAuthoritySnapshot.class,
                    afterRenewal,
                    "confirmed object record must survive renewal");
            assertTrue(((ZLinkAuthoritySnapshot) afterRenewal).steadyReady());
        }
    }

    @Test
    void settlingContinuesUntilTheStoreAnswers() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        var repo = new ZLinkProviderLocationRepository(backing);
        var owner = claim(repo, "owner-retry");
        var desc = descriptor(RoutingId.from("tgt-retry"), owner, 1, 10);
        repo.updateMeshNode(desc, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        var op = new ZLinkCreationOperationIdentity(desc.rid(), 1, 77, 88);
        var req = actorRequest("retry-actor", owner, desc, op);
        var res =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repo.reserve(req, () -> false, "res-retry")
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .reservation();
        byte[] envelope = createdEnvelope("retry-actor", res.objectGeneration(), desc.rid());

        var readCalls = new AtomicInteger();
        var wrapped =
                proxyRepo(
                        repo,
                        (method, args, call) -> {
                            if (method.equals("read") && readCalls.incrementAndGet() <= 2) {
                                return CompletableFuture.failedFuture(
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                "Store temporarily unreachable"));
                            }
                            return call.get();
                        });

        var commitCalls = new AtomicInteger();
        var settled =
                ZLinkTargetReservation.settle(
                                wrapped,
                                res,
                                op,
                                () -> true,
                                current -> {
                                    if (commitCalls.incrementAndGet() == 1) {
                                        return CompletableFuture.failedFuture(
                                                new IllegalStateException("lost commit reply"));
                                    }
                                    return CompletableFuture.completedFuture(
                                            ZLinkObjectCommitResult.COMMITTED);
                                },
                                r -> r == ZLinkObjectCommitResult.COMMITTED)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        // Two reads fail, the third finds the reservation, and the second commit applies.
        assertTrue(readCalls.get() >= 3);
        assertEquals(2, commitCalls.get());
        assertEquals(ZLinkTargetReservation.SettleOutcome.APPLIED, settled.outcome());
    }

    @Test
    void theActorTargetAnswersNothingOnceItsLeaseEnded() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        var commitSubmitted = new CompletableFuture<Void>();
        var releaseCommit = new CompletableFuture<Void>();
        try (var target = new FixtureHost("target", null, backing);
                var source = new FixtureHost("source", target.endpoint(), backing)) {
            target.calls =
                    (method, args, call) -> {
                        if (method.equals("commit")) {
                            commitSubmitted.complete(null);
                            return releaseCommit.thenCompose(
                                    ignored ->
                                            CompletableFuture.failedFuture(
                                                    new IllegalStateException(
                                                            "lost commit reply")));
                        }
                        return call.get();
                    };
            var targetMesh = target.node();
            var sourceMesh = source.node();
            target.awaitPeer();
            source.awaitPeer();
            var payload =
                    new ZLinkServiceM6AWireCodec.ApplicationPayload(
                            ZLinkServiceM6AWireCodec.CREATION_REQUEST_PACKET_NAME,
                            "application/json",
                            "{}".getBytes());
            var intent =
                    new ZLinkInternalMeshNode.ActorCreateIntent(
                            "unconfirmed-final-actor",
                            ACTOR_TYPE,
                            targetMesh.status().routingId(),
                            targetMesh.status().lifecycleGeneration(),
                            payload,
                            501L,
                            502L,
                            System.currentTimeMillis() + 600L);
            var requestFuture =
                    sourceMesh
                            .requestActorCreate(
                                    targetMesh.status().routingId(),
                                    intent,
                                    Duration.ofMillis(600),
                                    newAppOp())
                            .toCompletableFuture();
            commitSubmitted.get(WAIT.toNanos(), TimeUnit.NANOSECONDS);
            // Lose target's lease while final-result commit is unconfirmed.
            target.replaceLease();
            releaseCommit.complete(null);

            var failed =
                    assertThrows(
                            ExecutionException.class, () -> requestFuture.get(5, TimeUnit.SECONDS));
            var framework = assertInstanceOf(ZLinkFrameworkException.class, failed.getCause());
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    framework.kind(),
                    "target must send no reply so source ends at its deadline, got: " + framework);
        }
    }

    /** Neither an unanswered write nor a result that a read brings later changes the outcome. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void settlingEndsWithTheLease(boolean reading) throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        var repo = new ZLinkProviderLocationRepository(backing);
        var owner = claim(repo, "owner-lost");
        var desc = descriptor(RoutingId.from("tgt-lost"), owner, 1, 10);
        repo.updateMeshNode(desc, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        var op = new ZLinkCreationOperationIdentity(desc.rid(), 1, 95, 96);
        var reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repo.reserve(
                                                actorRequest("lost-actor", owner, desc, op),
                                                () -> false,
                                                "res-lost")
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .reservation();
        var waiting = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var live = new AtomicBoolean(true);
        var leaseLost = new CompletableFuture<Void>();
        var wrapped =
                proxyRepo(
                        repo,
                        (method, args, call) -> {
                            if (!method.equals("readCreationTerminal")) return call.get();
                            waiting.complete(null);
                            return release.thenApply(
                                    ignored ->
                                            new ZLinkCreationTerminalFound(
                                                    createdEnvelope(
                                                            "lost-actor",
                                                            reservation.objectGeneration(),
                                                            desc.rid())));
                        });
        var settled =
                ZLinkTargetReservation.settle(
                                wrapped,
                                reservation,
                                op,
                                live::get,
                                reading ? null : leaseLost,
                                current -> {
                                    if (reading)
                                        return CompletableFuture.failedFuture(
                                                new IllegalStateException("lost commit reply"));
                                    waiting.complete(null);
                                    return new CompletableFuture<ZLinkObjectCommitResult>();
                                },
                                result -> result == ZLinkObjectCommitResult.COMMITTED)
                        .toCompletableFuture();
        waiting.get(5, TimeUnit.SECONDS);
        assertFalse(settled.isDone());
        live.set(false);
        leaseLost.complete(null);
        release.complete(null);
        assertEquals(
                ZLinkTargetReservation.SettleOutcome.LEASE_ENDED,
                settled.get(5, TimeUnit.SECONDS).outcome());
    }

    @Test
    void aWriteConfirmedAfterTheLeaseEndedIsNoAnswer() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        var repo = new ZLinkProviderLocationRepository(backing);
        var owner = claim(repo, "owner-late");
        var desc = descriptor(RoutingId.from("tgt-late"), owner, 1, 10);
        repo.updateMeshNode(desc, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        var op = new ZLinkCreationOperationIdentity(desc.rid(), 1, 97, 98);
        var reservation =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repo.reserve(
                                                actorRequest("late-actor", owner, desc, op),
                                                () -> false,
                                                "res-late")
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .reservation();
        var live = new AtomicBoolean(true);
        var settled =
                ZLinkTargetReservation.settle(
                                repo,
                                reservation,
                                op,
                                live::get,
                                new CompletableFuture<Void>(),
                                current -> {
                                    live.set(false);
                                    return CompletableFuture.completedFuture(
                                            ZLinkObjectCommitResult.COMMITTED);
                                },
                                result -> result == ZLinkObjectCommitResult.COMMITTED)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        assertEquals(ZLinkTargetReservation.SettleOutcome.LEASE_ENDED, settled.outcome());
    }

    @Test
    void aReservationThatIsGoneHasEnded() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        var repo = new ZLinkProviderLocationRepository(backing);
        var owner = claim(repo, "owner-ended");
        var desc = descriptor(RoutingId.from("tgt-ended"), owner, 1, 10);
        repo.updateMeshNode(desc, ZLinkLocationWriteIntent.NEW_CLAIM)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        var op = new ZLinkCreationOperationIdentity(desc.rid(), 1, 91, 92);
        var req = actorRequest("ended-actor", owner, desc, op);
        var res =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                repo.reserve(req, () -> false, "res-ended")
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS))
                        .reservation();
        var settled =
                ZLinkTargetReservation.settle(
                                repo,
                                res,
                                op,
                                () -> true,
                                current -> {
                                    // Another actor/cleanup deleted the reservation before commit.
                                    repo.abort(current, () -> false).toCompletableFuture().join();
                                    return CompletableFuture.completedFuture(
                                            ZLinkObjectCommitResult.STALE);
                                },
                                r -> r == ZLinkObjectCommitResult.COMMITTED)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        assertEquals(ZLinkTargetReservation.SettleOutcome.RESERVATION_ENDED, settled.outcome());
    }

    @Test
    void renewalRetriesMissingOnlyForTheCurrentLeaseGeneration() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        try (var host = new FixtureHost("lease-watch", null, backing)) {
            var current = host.locations.currentOwnerToken();
            var other =
                    new ZLinkLocationOwnerToken(current.ownerId(), current.leaseGeneration() + 1);
            var key = ZLinkAuthorityKeyCodec.spot("late-room");
            var tracker = host.locations.unconfirmedReservationTracker();
            var pending = tracker.track(key, "unconfirmed-room", other);
            pending.writeSubmitted().unanswered();
            pending.finishProcessing();
            var liveKey = ZLinkAuthorityKeyCodec.spot("live-room");
            var live = tracker.track(liveKey, "unconfirmed-live", current);
            live.writeSubmitted().unanswered();
            live.finishProcessing();
            var reads = new AtomicInteger();
            var liveReads = new AtomicInteger();
            host.calls =
                    (method, args, call) -> {
                        if (method.equals("read") && key.equals(args[0])) reads.incrementAndGet();
                        if (method.equals("read") && liveKey.equals(args[0]))
                            liveReads.incrementAndGet();
                        return call.get();
                    };
            assertTrue(
                    host.locations
                            .renewOwnerLeaseOnce()
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
            assertTrue(
                    host.locations
                            .renewOwnerLeaseOnce()
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
            assertEquals(1, reads.get());
            assertEquals(2, liveReads.get());
        }
    }

    @Test
    void onlyEndedContinuedReservationsAreCheckedOnRenewal() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        try (var host = new FixtureHost("continued", null, backing)) {
            var owner = host.locations.currentOwnerToken();
            var tracker = host.locations.unconfirmedReservationTracker();
            var key = ZLinkAuthorityKeyCodec.actor("continued-actor");
            var desc = descriptor(RoutingId.from("tgt-continued"), owner, 1, 10);
            host.provider
                    .updateMeshNode(desc, ZLinkLocationWriteIntent.NEW_CLAIM)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            var op = new ZLinkCreationOperationIdentity(desc.rid(), 1, 101, 102);
            var request = actorRequest("continued-actor", owner, desc, op);
            var lost = new AtomicBoolean();
            var store =
                    proxyRepo(
                            host.provider,
                            (method, args, call) -> {
                                if (method.equals("reserve") && lost.compareAndSet(false, true)) {
                                    return call.get()
                                            .thenCompose(
                                                    ignored ->
                                                            CompletableFuture.failedFuture(
                                                                    new IllegalStateException(
                                                                            "lost Reserve reply")));
                                }
                                return call.get();
                            });
            var reserved =
                    assertInstanceOf(
                            ZLinkObjectReserved.class,
                            ZLinkTargetReservation.reserve(
                                            store,
                                            tracker,
                                            request,
                                            () -> false,
                                            () -> host.locations.holdsOwnerLease(owner))
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS));
            assertTrue(lost.get());
            var reads = new AtomicInteger();
            var aborts = new AtomicInteger();
            host.calls =
                    (method, args, call) -> {
                        if (method.equals("read") && key.equals(args[0])) reads.incrementAndGet();
                        if (method.equals("abort") && aborts.getAndIncrement() == 0)
                            return CompletableFuture.completedFuture(ZLinkObjectAbortResult.STALE);
                        return call.get();
                    };
            assertTrue(
                    host.locations
                            .renewOwnerLeaseOnce()
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
            assertEquals(0, reads.get());
            tracker.releaseUnconfirmedReservation(reserved.reservation().reservationVersion());
            assertTrue(
                    host.locations
                            .renewOwnerLeaseOnce()
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
            assertEquals(1, reads.get());
            assertTrue(
                    host.locations
                            .renewOwnerLeaseOnce()
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
            assertEquals(2, reads.get());
            assertEquals(2, aborts.get());
            assertInstanceOf(
                    ZLinkAuthorityMissing.class,
                    host.provider
                            .read(key, () -> false)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
            assertTrue(
                    host.locations
                            .renewOwnerLeaseOnce()
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
            assertEquals(2, reads.get());
        }
    }

    @Test
    void aReservationBeingRemovedIsNotContinued() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        var readStarted = new CompletableFuture<Void>();
        var releaseRead = new CompletableFuture<Void>();
        try (var host = new FixtureHost("race", null, backing)) {
            var owner = host.locations.currentOwnerToken();
            var tracker = host.locations.unconfirmedReservationTracker();
            var handle =
                    tracker.track(ZLinkAuthorityKeyCodec.actor("race-actor"), "res-race", owner);
            var write = handle.writeSubmitted();
            write.unanswered();
            handle.finishProcessing();

            host.calls =
                    (method, args, call) -> {
                        if (method.equals("read")
                                && ZLinkAuthorityKeyCodec.actor("race-actor").equals(args[0])) {
                            readStarted.complete(null);
                            return releaseRead.thenCompose(ignored -> call.get());
                        }
                        return call.get();
                    };

            var renewal = host.locations.renewOwnerLeaseOnce().toCompletableFuture();
            readStarted.get(WAIT.toNanos(), TimeUnit.NANOSECONDS);
            // Once renewal cleanup has begun, a late continuation MUST be refused.
            assertFalse(handle.tryContinue(), "cleanup already started; late continue must fail");
            releaseRead.complete(null);
            assertTrue(renewal.get(5, TimeUnit.SECONDS), host.locations::lastError);
        }
    }

    @Test
    void theUserSpotTargetAnswersNothingOnceItsLeaseEnded() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        var commitSubmitted = new CompletableFuture<Void>();
        var releaseCommit = new CompletableFuture<Void>();
        try (var target = new FixtureHost("spot-target", null, backing);
                var source = new FixtureHost("spot-source", target.endpoint(), backing)) {
            target.calls =
                    (method, args, call) -> {
                        if (method.equals("commit")) {
                            commitSubmitted.complete(null);
                            return releaseCommit.thenCompose(
                                    ignored ->
                                            CompletableFuture.failedFuture(
                                                    new IllegalStateException(
                                                            "lost commit reply")));
                        }
                        return call.get();
                    };
            var targetMesh = target.node();
            var sourceMesh = source.node();
            target.awaitPeer();
            source.awaitPeer();
            var payload =
                    new ZLinkServiceM6AWireCodec.ApplicationPayload(
                            ZLinkServiceM6AWireCodec.CREATION_REQUEST_PACKET_NAME,
                            "application/json",
                            "{}".getBytes());
            var intent =
                    new ZLinkInternalMeshNode.UserSpotCreateIntent(
                            "unconfirmed-final-spot",
                            SPOT_TYPE,
                            targetMesh.status().routingId(),
                            targetMesh.status().lifecycleGeneration(),
                            payload,
                            System.currentTimeMillis() + 600L);
            var requestFuture =
                    sourceMesh
                            .requestUserSpotCreate(
                                    targetMesh.status().routingId(),
                                    intent,
                                    Duration.ofMillis(600),
                                    701L,
                                    702L,
                                    newAppOp())
                            .toCompletableFuture();
            commitSubmitted.get(WAIT.toNanos(), TimeUnit.NANOSECONDS);
            target.replaceLease();
            releaseCommit.complete(null);

            var failed =
                    assertThrows(
                            ExecutionException.class, () -> requestFuture.get(5, TimeUnit.SECONDS));
            var framework = assertInstanceOf(ZLinkFrameworkException.class, failed.getCause());
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    framework.kind(),
                    "User Spot target must send no reply when lease ends after final write, got: "
                            + framework);

            // Verify target left no pending terminal slot for (701, 702) by checking that a
            // follow-up request with the same operation ID gets a prompt answer (not a hang).
            target.calls = (method, args, call) -> call.get();
            var followUpIntent =
                    new ZLinkInternalMeshNode.UserSpotCreateIntent(
                            "unconfirmed-final-spot",
                            SPOT_TYPE,
                            targetMesh.status().routingId(),
                            targetMesh.status().lifecycleGeneration(),
                            payload,
                            System.currentTimeMillis() + 5_000L);
            var followUp =
                    sourceMesh
                            .requestUserSpotCreate(
                                    targetMesh.status().routingId(),
                                    followUpIntent,
                                    Duration.ofSeconds(5),
                                    701L,
                                    702L,
                                    newAppOp())
                            .toCompletableFuture()
                            .handle((r, err) -> err);
            // The answer itself depends on what the renewal removed; a leftover slot gives none.
            followUp.get(4, TimeUnit.SECONDS);
        }
    }

    @Test
    void anUnansweredReserveIsStillAnswered() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        var reserveFailed = new AtomicBoolean();
        try (var target = new FixtureHost("res-target", null, backing);
                var source = new FixtureHost("res-source", target.endpoint(), backing)) {
            target.calls =
                    (method, args, call) -> {
                        if (method.equals("reserve") && reserveFailed.compareAndSet(false, true)) {
                            return CompletableFuture.failedFuture(
                                    new IllegalStateException("lost reserve reply"));
                        }
                        return call.get();
                    };
            var targetMesh = target.node();
            var sourceMesh = source.node();
            target.awaitPeer();
            source.awaitPeer();
            var payload =
                    new ZLinkServiceM6AWireCodec.ApplicationPayload(
                            ZLinkServiceM6AWireCodec.CREATION_REQUEST_PACKET_NAME,
                            "application/json",
                            "{}".getBytes());
            var intent =
                    new ZLinkInternalMeshNode.ActorCreateIntent(
                            "unknown-reserve-only-actor",
                            ACTOR_TYPE,
                            targetMesh.status().routingId(),
                            targetMesh.status().lifecycleGeneration(),
                            payload,
                            801L,
                            802L,
                            System.currentTimeMillis() + 5_000L);
            // Reserve fails unanswered once without applying, then recovery reads Missing and
            // succeeds on attempt 2 — proving Reserve-only uncertainty never suppresses the reply.
            var resp =
                    sourceMesh
                            .requestActorCreate(
                                    targetMesh.status().routingId(),
                                    intent,
                                    Duration.ofSeconds(5),
                                    newAppOp())
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            assertTrue(reserveFailed.get());
            var decoded =
                    new ZLinkServiceM6BWireCodec()
                            .decodeCreationOperationTerminal(
                                    resp.terminalEnvelope(), MESH, targetMesh.status().routingId());
            assertEquals(RequestResult.OK.value(), decoded.terminalResult());
        }
    }

    private static ZLinkLocationRepository proxyRepo(
            ZLinkLocationRepository delegate, CallInterceptor interceptor) {
        return (ZLinkLocationRepository)
                Proxy.newProxyInstance(
                        ZLinkLocationRepository.class.getClassLoader(),
                        new Class<?>[] {ZLinkLocationRepository.class},
                        (proxy, method, args) -> {
                            if (!CompletionStage.class.isAssignableFrom(method.getReturnType())) {
                                return invoke(delegate, method, args);
                            }
                            return interceptor.invoke(
                                    method.getName(),
                                    args,
                                    () -> (CompletionStage<?>) invoke(delegate, method, args));
                        });
    }

    @FunctionalInterface
    private interface CallInterceptor {
        CompletionStage<?> invoke(
                String method, Object[] args, java.util.function.Supplier<CompletionStage<?>> call);
    }

    private static Object invoke(Object target, java.lang.reflect.Method method, Object[] args) {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException failure) {
            if (failure.getCause() instanceof RuntimeException runtime) throw runtime;
            throw new CompletionException(failure.getCause());
        } catch (IllegalAccessException failure) {
            throw new IllegalStateException(failure);
        }
    }

    private static ZLinkServiceOperationRegistry.Operation<Void> newAppOp() {
        return ZLinkServiceOperationRegistry.prepareOperation(ZLinkServiceOperationIds.next());
    }

    private static ZLinkLocationOwnerToken claim(
            ZLinkProviderLocationRepository repo, String ownerId) throws Exception {
        return assertInstanceOf(
                        ZLinkOwnerLeaseClaimed.class,
                        repo.claimOwnerLease(ownerId, Duration.ofHours(1))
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
                                0)),
                ZLinkMeshNodeObjectRole.SERVER,
                Optional.of("entry-" + rid.toHex()),
                100,
                new ZLinkPlacementCapacity(
                        new ZLinkCapacityUsage(0, 0, actorLimit),
                        new ZLinkCapacityUsage(0, 0, 10),
                        List.of()),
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
                new systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                systems.zlink.framework.runtime.locations
                                        .ZLinkActorAuthorityPayloadCodec.State.CREATING,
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

    public static final class FixtureState {
        final AtomicInteger actorFactories = new AtomicInteger();
        final AtomicInteger spotCreates = new AtomicInteger();
    }

    public static final class FixtureEntry implements ZLinkEntrySpot<FixtureActor> {
        private final ZLinkEntrySpotContext context;

        public FixtureEntry(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public void configure() {}

        @Override
        public CompletionStage<ZLinkActorCreateResponse> onCreateActor(
                FixtureActor actor, ZLinkMessage createRequest) {
            return CompletableFuture.completedFuture(ZLinkActorCreateResponse.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(FixtureActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(FixtureActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public record FixtureActorFactory(FixtureState state) implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            state.actorFactories.incrementAndGet();
            return CompletableFuture.completedFuture(new FixtureActor(context));
        }
    }

    public static final class FixtureActor implements ZLinkActor {
        private final ZLinkActorContext context;

        public FixtureActor(ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }
    }

    public static final class FixtureSpot implements ZLinkSpot<FixtureActor> {
        private final ZLinkSpotContext context;
        private final FixtureState state;

        public FixtureSpot(ZLinkSpotContext context, FixtureState state) {
            this.context = context;
            this.state = state;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public void configure() {}

        @Override
        public CompletionStage<ZLinkSpotCreateResponse> onCreate(ZLinkMessage request) {
            state.spotCreates.incrementAndGet();
            return CompletableFuture.completedFuture(ZLinkSpotCreateResponse.accept());
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(FixtureActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(FixtureActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    private static final class FixtureHost implements AutoCloseable {
        final AtomicLong now = new AtomicLong(1);
        final ZLinkLocationRepository provider;
        final ZLinkLocationRuntime locations;
        final ZLinkFrameworkRuntime runtime;
        final FixtureState state = new FixtureState();
        volatile CallInterceptor calls = (method, args, call) -> call.get();

        FixtureHost(String name, String peer, ZLinkInMemoryLocationRepository backing)
                throws Exception {
            provider =
                    new ZLinkProviderLocationRepository(backing, now::get, Duration.ofSeconds(5));
            var options = new DefaultZLinkFrameworkOptions();
            options.addLocationStore(backing);
            var mesh = options.addRouteMesh(MESH).listen("tcp://127.0.0.1:0");
            if (peer != null) mesh.peerConnections().connect(peer);
            var objects = mesh.objects().server();
            objects.addEntrySpot(FixtureEntry.class);
            objects.addActorFactory(
                    ACTOR_TYPE,
                    FixtureActor.class,
                    FixtureActorFactory.class,
                    factory -> factory.disableRelocation());
            objects.addSpotFactory(
                    SPOT_TYPE, FixtureSpot.class, factory -> factory.disableRelocation());
            var repo =
                    proxyRepo(provider, (method, args, call) -> calls.invoke(method, args, call));
            var registered = ZLinkRegisteredLocationStores.fromUnified(repo);
            locations =
                    new ZLinkLocationRuntime(
                            registered,
                            "settlement-" + name,
                            TTL,
                            Duration.ofSeconds(5),
                            Duration.ofSeconds(3),
                            now::get,
                            new ZLinkLocationFirstHeartbeatTest.RecordingScheduler(),
                            new ZLinkStateLane(Runnable::run));
            runtime =
                    ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                            options,
                            new ZLinkJavaBackendAdapterFactory(),
                            ZLinkHandlerActivator.services().add(FixtureState.class, state),
                            null,
                            new ZLinkFrameworkRuntimeTestAccess.Construction()
                                    .locationRuntime(locations)
                                    .locationStores(registered));
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT.toNanos(), TimeUnit.NANOSECONDS);
        }

        String endpoint() {
            return runtime.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
        }

        void replaceLease() throws Exception {
            provider.releaseOwnerLease(locations.descriptorPublicationOwnerToken())
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            now.incrementAndGet();
            assertTrue(
                    locations.renewOwnerLeaseOnce().toCompletableFuture().get(5, TimeUnit.SECONDS),
                    locations::lastError);
        }

        ZLinkInternalMeshNode node() {
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            return ZLinkSpotRuntimeTestAccess.routeMeshNodesByName(spots).get(MESH);
        }

        void awaitPeer() throws Exception {
            var n = node();
            long until = System.nanoTime() + WAIT.toNanos();
            while (n.peers().stream().noneMatch(peer -> peer.state() == MeshPeerState.ADMITTED)) {
                assertTrue(System.nanoTime() < until, "peer was not admitted");
                Thread.sleep(5);
            }
        }

        @Override
        public void close() throws Exception {
            runtime.close();
        }
    }
}
