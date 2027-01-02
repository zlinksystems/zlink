/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshBackendAdapter;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationOperationIdentity;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationTerminalFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectCommitResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservationRequest;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReserved;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityExhausted;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess;
import systems.zlink.framework.spots.SpotRef;
import systems.zlink.framework.spots.ZLinkActorCreateResponse;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotCreateResponse;
import systems.zlink.framework.spots.ZLinkSpotCreateResult;
import systems.zlink.framework.spots.ZLinkSpotCreateState;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/** Contract verification for creation outcomes and target finality (Location runtime §7, §12). */
final class ZLinkCreationSpec12ContractTest {
    private static final String MESH = "spec12-create";
    private static final String ACTOR_TYPE = "worker";
    private static final String SPOT_TYPE = "room";
    private static final Duration TTL = Duration.ofSeconds(30);
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final Instant NOW = Instant.parse("2026-12-25T12:00:00Z");

    @Test
    void rejectedUserSpotRefAndReplyMatchAcrossFirstReplayAndStoredRead() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        var wire = new ZLinkServiceM6BWireCodec();
        var reservedGen = new AtomicLong();
        var observedOp = new AtomicReference<ZLinkCreationOperationIdentity>();
        var targetReject =
                new AtomicReference<ZLinkSpotCreateResponse>(
                        ZLinkSpotCreateResponse.reject(ZLinkMessage.of("no-capacity")));

        try (var target = new FixtureHost("spot-rej-target", 100, null, backing, targetReject);
                var source =
                        new FixtureHost("spot-rej-source", 0, target.endpoint(), backing, null)) {
            target.calls =
                    (method, args, call) -> {
                        if (method.equals("reserve")) {
                            var req = (ZLinkObjectReservationRequest) args[0];
                            observedOp.set(req.creationOperation());
                            return call.get()
                                    .thenApply(
                                            result -> {
                                                if (result instanceof ZLinkObjectReserved res) {
                                                    reservedGen.set(
                                                            res.reservation().objectGeneration());
                                                }
                                                return result;
                                            });
                        }
                        return call.get();
                    };
            awaitPeer(target.runtime, source.rid());
            awaitPeer(source.runtime, target.rid());

            String spotId = "rejected-spot-1";
            var first =
                    source.runtime
                            .spotManager()
                            .getOrCreate(spotId, SPOT_TYPE)
                            .timeout(Duration.ofSeconds(5))
                            .submit()
                            .toCompletableFuture()
                            .get(WAIT.toSeconds(), TimeUnit.SECONDS);

            assertEquals(ZLinkSpotCreateState.REJECTED, first.state());
            assertTrue(reservedGen.get() > 0);
            var expectedRef = new SpotRef(spotId, reservedGen.get(), MESH, target.rid());
            assertEquals(expectedRef, first.spot());
            assertEquals("no-capacity", first.reply().decode(String.class));

            // Authority was removed by rejection; stored terminal carries the same ref and reply.
            var op = observedOp.get();
            assertNotNull(op);
            assertInstanceOf(
                    ZLinkAuthorityMissing.class,
                    target.provider
                            .read(ZLinkAuthorityKeyCodec.spot(spotId), () -> false)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
            var stored =
                    assertInstanceOf(
                            ZLinkCreationTerminalFound.class,
                            source.provider
                                    .readCreationTerminal(op, () -> false)
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS));
            var decodedStored =
                    wire.decodeCreationOperationTerminal(
                            stored.terminalEnvelope(), MESH, target.rid());
            assertEquals(
                    ZLinkServiceM6BWireCodec.ActorCreateResult.REJECTED,
                    decodedStored.creation().result());
            assertEquals(spotId, decodedStored.creation().actor().actorId());
            assertEquals(reservedGen.get(), decodedStored.creation().actor().objectGeneration());
            assertEquals(
                    "no-capacity",
                    new String(decodedStored.applicationPayload().payload(), StandardCharsets.UTF_8)
                            .replace("\"", ""));

            // Replaying the same operation to another target without authority returns the same
            // stored ref and reply.
            var replayed =
                    new FixtureHost("spot-rej-target-2", 0, source.endpoint(), backing, null);
            try (replayed) {
                awaitPeer(source.runtime, replayed.rid());
                awaitPeer(replayed.runtime, source.rid());
                var payload =
                        new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                ZLinkServiceM6AWireCodec.CREATION_REQUEST_PACKET_NAME,
                                "application/json",
                                "{}".getBytes(StandardCharsets.UTF_8));
                var replayIntent =
                        new ZLinkInternalMeshNode.UserSpotCreateIntent(
                                spotId,
                                SPOT_TYPE,
                                replayed.rid(),
                                replayed.node().status().lifecycleGeneration(),
                                payload,
                                System.currentTimeMillis() + 5_000L);
                var replayResponse =
                        source.node()
                                .requestUserSpotCreate(
                                        replayed.rid(),
                                        replayIntent,
                                        Duration.ofSeconds(5),
                                        op.operationIdHigh(),
                                        op.operationIdLow(),
                                        newAppOp())
                                .toCompletableFuture()
                                .get(WAIT.toSeconds(), TimeUnit.SECONDS);
                assertEquals(
                        ZLinkServiceM6BWireCodec.UserSpotCreateResult.REJECTED,
                        replayResponse.result());
                assertEquals(
                        expectedRef,
                        new SpotRef(
                                replayResponse.spotId(),
                                replayResponse.objectGeneration(),
                                MESH,
                                target.rid()));
                assertEquals(
                        "no-capacity",
                        new String(
                                        replayResponse.applicationReply().getLast().toByteArray(),
                                        StandardCharsets.UTF_8)
                                .replace("\"", ""));
                assertEquals(0, replayed.state.spotCreates.get());
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"true,false", "true,true", "false,false", "false,true"})
    void aReplyLostWithTheConnectionEndsWithTheStoredResult(boolean actor, boolean rejected)
            throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        var stored = new CompletableFuture<Void>();
        var reservedGen = new AtomicLong();
        var name = "lost-" + (actor ? "actor-" : "spot-") + (rejected ? "rejected" : "created");
        var spotResponse =
                rejected
                        ? new AtomicReference<>(
                                ZLinkSpotCreateResponse.reject(ZLinkMessage.of("denied")))
                        : null;
        var actorResponse =
                rejected
                        ? new AtomicReference<>(
                                ZLinkActorCreateResponse.reject(ZLinkMessage.of("denied")))
                        : null;
        try (var target =
                        new FixtureHost(
                                name + "-target", 100, null, backing, spotResponse, actorResponse);
                var source =
                        new FixtureHost(name + "-source", 0, target.endpoint(), backing, null)) {
            holdReplyAfterFinalWrite(target, stored, reservedGen);
            var storedResultReads = new AtomicInteger();
            source.calls =
                    (method, args, call) -> {
                        if (method.equals("readCreationTerminal"))
                            storedResultReads.incrementAndGet();
                        return call.get();
                    };
            awaitPeer(source.runtime, target.rid());

            var create = submitCreate(source, actor, name, WAIT);
            stored.get(WAIT.toSeconds(), TimeUnit.SECONDS);
            assertFalse(create.isDone());
            var targetRid = target.rid();
            target.close();

            var result = create.get(WAIT.toSeconds(), TimeUnit.SECONDS);
            ZLinkMessage reply;
            if (result instanceof ZLinkSpotCreateResult spot) {
                assertEquals(
                        rejected ? ZLinkSpotCreateState.REJECTED : ZLinkSpotCreateState.CREATED,
                        spot.state());
                assertEquals(new SpotRef(name, reservedGen.get(), MESH, targetRid), spot.spot());
                reply = spot.reply();
            } else if (rejected) {
                reply = assertInstanceOf(ZLinkActorCreateResult.Rejected.class, result).reply();
            } else {
                var created = assertInstanceOf(ZLinkActorCreateResult.Created.class, result);
                assertEquals(
                        new ActorRef(name, reservedGen.get(), MESH, targetRid), created.actor());
                reply = null;
            }
            if (rejected) assertEquals("denied", reply.decode(String.class));
            assertEquals(1, storedResultReads.get());
            assertEquals(1, source.creationRequests.get());
            assertEquals(
                    1, actor ? target.state.actorFactories.get() : target.state.spotCreates.get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aFullCandidateIsFollowedByTheNextOne(boolean actor) throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        var name = "full-" + (actor ? "actor" : "spot");
        var full = new AtomicReference<FixtureHost>();
        var storedResultReads = new AtomicInteger();
        try (var source = new FixtureHost(name + "-src", 0, null, backing, null);
                var target1 = new FixtureHost(name + "-t1", 100, source.endpoint(), backing, null);
                var target2 =
                        new FixtureHost(name + "-t2", 100, source.endpoint(), backing, null)) {
            source.calls =
                    (method, args, call) -> {
                        if (method.equals("readCreationTerminal"))
                            storedResultReads.incrementAndGet();
                        return call.get();
                    };
            for (var target : List.of(target1, target2)) {
                target.calls =
                        (method, args, call) ->
                                method.equals("reserve")
                                                && (full.compareAndSet(null, target)
                                                        || full.get() == target)
                                        ? CompletableFuture.completedFuture(
                                                new ZLinkPlacementCapacityExhausted())
                                        : call.get();
                awaitPeer(source.runtime, target.rid());
            }

            var result =
                    submitCreate(source, actor, name, WAIT).get(WAIT.toSeconds(), TimeUnit.SECONDS);

            var other = full.get() == target1 ? target2 : target1;
            var createdOn =
                    result instanceof ZLinkSpotCreateResult spot
                            ? spot.spot().nodeRid()
                            : assertInstanceOf(ZLinkActorCreateResult.Created.class, result)
                                    .actor()
                                    .nodeRid();
            assertEquals(other.rid(), createdOn);
            assertEquals(0, full.get().state.actorFactories.get());
            assertEquals(0, full.get().state.spotCreates.get());
            assertEquals(0, storedResultReads.get());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aStoredResultThatCannotBeDecodedIsDataLost(boolean actor) throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        var stored = new CompletableFuture<Void>();
        var name = "damaged-" + (actor ? "actor" : "spot");
        try (var target = new FixtureHost(name + "-target", 100, null, backing, null);
                var source =
                        new FixtureHost(name + "-source", 0, target.endpoint(), backing, null)) {
            holdReplyAfterFinalWrite(target, stored, new AtomicLong());
            source.calls =
                    (method, args, call) ->
                            method.equals("readCreationTerminal") && stored.isDone()
                                    ? CompletableFuture.completedFuture(
                                            new ZLinkCreationTerminalFound(new byte[] {1}))
                                    : call.get();
            awaitPeer(source.runtime, target.rid());

            var create = submitCreate(source, actor, name, WAIT);
            stored.get(WAIT.toSeconds(), TimeUnit.SECONDS);
            target.close();

            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () -> create.get(WAIT.toSeconds(), TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.DATA_LOST,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        }
    }

    /** The target writes its final result, but its own confirmation never arrives. */
    private static void holdReplyAfterFinalWrite(
            FixtureHost target, CompletableFuture<Void> stored, AtomicLong reservedGen) {
        var confirmation = new CompletableFuture<Void>();
        target.calls =
                (method, args, call) -> {
                    if (method.equals("reserve")) {
                        return call.get()
                                .thenApply(
                                        result -> {
                                            if (result instanceof ZLinkObjectReserved reserved) {
                                                reservedGen.set(
                                                        reserved.reservation().objectGeneration());
                                            }
                                            return result;
                                        });
                    }
                    if (!method.equals("commit") && !method.equals("reject")) return call.get();
                    return call.get()
                            .thenCompose(
                                    result -> {
                                        stored.complete(null);
                                        return confirmation.thenApply(ignored -> result);
                                    });
                };
    }

    private static CompletableFuture<?> submitCreate(
            FixtureHost source, boolean actor, String id, Duration timeout) {
        return actor
                ? source.runtime
                        .actorManager()
                        .create(id, ACTOR_TYPE)
                        .timeout(timeout)
                        .submit()
                        .toCompletableFuture()
                : source.runtime
                        .spotManager()
                        .getOrCreate(id, SPOT_TYPE)
                        .timeout(timeout)
                        .submit()
                        .toCompletableFuture();
    }

    @Test
    void rejectedActorStoredTerminalAndReplyMatch() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        var wire = new ZLinkServiceM6BWireCodec();
        var reservedGen = new AtomicLong();
        var observedOp = new AtomicReference<ZLinkCreationOperationIdentity>();
        var actorReject =
                new AtomicReference<ZLinkActorCreateResponse>(
                        ZLinkActorCreateResponse.reject(ZLinkMessage.of("denied")));

        try (var target = new FixtureHost("act-rej-target", 100, null, backing, null, actorReject);
                var source =
                        new FixtureHost("act-rej-source", 0, target.endpoint(), backing, null)) {
            target.calls =
                    (method, args, call) -> {
                        if (method.equals("reserve")) {
                            var req = (ZLinkObjectReservationRequest) args[0];
                            observedOp.set(req.creationOperation());
                            return call.get()
                                    .thenApply(
                                            result -> {
                                                if (result instanceof ZLinkObjectReserved res) {
                                                    reservedGen.set(
                                                            res.reservation().objectGeneration());
                                                }
                                                return result;
                                            });
                        }
                        return call.get();
                    };
            awaitPeer(target.runtime, source.rid());
            awaitPeer(source.runtime, target.rid());

            String actorId = "rejected-actor-1";
            var result =
                    assertInstanceOf(
                            ZLinkActorCreateResult.Rejected.class,
                            source.runtime
                                    .actorManager()
                                    .create(actorId, ACTOR_TYPE)
                                    .timeout(Duration.ofSeconds(5))
                                    .submit()
                                    .toCompletableFuture()
                                    .get(WAIT.toSeconds(), TimeUnit.SECONDS));
            assertEquals("denied", result.reply().decode(String.class));
            assertTrue(reservedGen.get() > 0);

            var op = observedOp.get();
            assertNotNull(op);
            var stored =
                    assertInstanceOf(
                            ZLinkCreationTerminalFound.class,
                            source.provider
                                    .readCreationTerminal(op, () -> false)
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS));
            var decodedStored =
                    wire.decodeCreationOperationTerminal(
                            stored.terminalEnvelope(), MESH, target.rid());
            assertEquals(
                    ZLinkServiceM6BWireCodec.ActorCreateResult.REJECTED,
                    decodedStored.creation().result());
            assertEquals(actorId, decodedStored.creation().actor().actorId());
            assertEquals(reservedGen.get(), decodedStored.creation().actor().objectGeneration());
            assertEquals(
                    "denied",
                    new String(decodedStored.applicationPayload().payload(), StandardCharsets.UTF_8)
                            .replace("\"", ""));

            var payload =
                    new ZLinkServiceM6AWireCodec.ApplicationPayload(
                            ZLinkServiceM6AWireCodec.CREATION_REQUEST_PACKET_NAME,
                            "application/json",
                            "{}".getBytes(StandardCharsets.UTF_8));
            var replayIntent =
                    new ZLinkInternalMeshNode.ActorCreateIntent(
                            actorId,
                            ACTOR_TYPE,
                            target.rid(),
                            target.node().status().lifecycleGeneration(),
                            payload,
                            op.operationIdHigh(),
                            op.operationIdLow(),
                            System.currentTimeMillis() + 5_000L);
            var replayed =
                    source.node()
                            .requestActorCreate(
                                    target.rid(), replayIntent, Duration.ofSeconds(5), newAppOp())
                            .toCompletableFuture()
                            .get(WAIT.toSeconds(), TimeUnit.SECONDS);
            var decodedReplay =
                    wire.decodeCreationOperationTerminal(
                            replayed.terminalEnvelope(), MESH, target.rid());
            assertEquals(
                    ZLinkServiceM6BWireCodec.ActorCreateResult.REJECTED,
                    decodedReplay.creation().result());
            assertEquals(actorId, decodedReplay.creation().actor().actorId());
            assertEquals(reservedGen.get(), decodedReplay.creation().actor().objectGeneration());
            assertEquals(
                    decodedStored.applicationPayload().descriptor(),
                    decodedReplay.applicationPayload().descriptor());
            assertEquals(
                    new String(
                            decodedStored.applicationPayload().payload(), StandardCharsets.UTF_8),
                    new String(
                            decodedReplay.applicationPayload().payload(), StandardCharsets.UTF_8));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void ownerLeaseEndAfterFinalWriteDoesNotReplyOrTryOtherCandidates(boolean stored)
            throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        var commitSubmitted = new CompletableFuture<Void>();
        var releaseCommit = new CompletableFuture<Void>();
        var otherReserveCount = new AtomicInteger();

        try (var source = new FixtureHost("lease-src", 0, null, backing, null);
                var target1 = new FixtureHost("lease-t1", 100, source.endpoint(), backing, null)) {
            var storedResultReads = countStoredResultReads(source);
            var commitResult = new AtomicReference<Object>();
            var observedOp = new AtomicReference<ZLinkCreationOperationIdentity>();
            target1.calls =
                    (method, args, call) -> {
                        if (method.equals("reserve")) {
                            observedOp.set(
                                    ((ZLinkObjectReservationRequest) args[0]).creationOperation());
                        }
                        if (method.equals("commit")) {
                            if (stored) {
                                return call.get()
                                        .thenCompose(
                                                result -> {
                                                    commitResult.set(result);
                                                    commitSubmitted.complete(null);
                                                    return releaseCommit.thenCompose(
                                                            x ->
                                                                    CompletableFuture.failedFuture(
                                                                            new IllegalStateException(
                                                                                    "lost commit"
                                                                                            + " reply")));
                                                });
                            }
                            commitSubmitted.complete(null);
                            return releaseCommit.thenCompose(
                                    x ->
                                            CompletableFuture.failedFuture(
                                                    new IllegalStateException(
                                                            "lost commit reply")));
                        }
                        return call.get();
                    };
            awaitPeer(source.runtime, target1.rid());

            String actorId = "lease-end-actor-" + stored;
            var create =
                    source.runtime
                            .actorManager()
                            .create(actorId, ACTOR_TYPE)
                            .timeout(stored ? WAIT : Duration.ofMillis(700))
                            .submit()
                            .toCompletableFuture();
            commitSubmitted.get(WAIT.toSeconds(), TimeUnit.SECONDS);

            // Add two eligible candidates after target1 has submitted its final write.
            try (var target2 = new FixtureHost("lease-t2", 100, source.endpoint(), backing, null);
                    var target3 =
                            new FixtureHost("lease-t3", 100, source.endpoint(), backing, null)) {
                target2.calls =
                        (method, args, call) -> {
                            if (method.equals("reserve")) otherReserveCount.incrementAndGet();
                            return call.get();
                        };
                target3.calls =
                        (method, args, call) -> {
                            if (method.equals("reserve")) otherReserveCount.incrementAndGet();
                            return call.get();
                        };
                awaitPeer(source.runtime, target2.rid());
                awaitPeer(source.runtime, target3.rid());

                // End target1's owner lease before its final write is confirmed.
                target1.replaceLease();
                releaseCommit.complete(null);

                if (stored) {
                    assertEquals(ZLinkObjectCommitResult.COMMITTED, commitResult.get());
                    var terminalNow =
                            source.provider
                                    .readCreationTerminal(observedOp.get(), () -> false)
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS);
                    assertInstanceOf(
                            ZLinkCreationTerminalFound.class,
                            terminalNow,
                            "terminal must be stored for op " + observedOp.get());
                    // The source learns within its deadline that no answer will come.
                    target1.close();
                    var created =
                            assertInstanceOf(
                                    ZLinkActorCreateResult.Created.class,
                                    create.get(WAIT.toSeconds(), TimeUnit.SECONDS));
                    assertEquals(actorId, created.actor().actorId());
                    assertEquals(target1.rid(), created.actor().nodeRid());
                    assertEquals(1, storedResultReads.get(), "the target must not have replied");
                } else {
                    var failed =
                            assertThrows(
                                    ExecutionException.class,
                                    () -> create.get(WAIT.toSeconds(), TimeUnit.SECONDS));
                    assertEquals(
                            ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                            assertInstanceOf(ZLinkFrameworkException.class, failed.getCause())
                                    .kind());
                }
                assertEquals(0, otherReserveCount.get());
                assertEquals(0, target2.state.actorFactories.get());
                assertEquals(0, target3.state.actorFactories.get());
            }
        }
    }

    @Test
    void targetLifecycleEndWithValidLeaseAfterFinalWriteDoesNotReplyOrTryOtherCandidates()
            throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        var commitSubmitted = new CompletableFuture<Void>();
        var releaseCommit = new CompletableFuture<Void>();
        var otherReserveCount = new AtomicInteger();

        var target1 = new FixtureHost("life-t1", 100, null, backing, null);
        try (var source = new FixtureHost("life-src", 0, target1.endpoint(), backing, null)) {
            var storedResultReads = countStoredResultReads(source);
            var heldOwner = target1.locations.currentOwnerToken();
            target1.calls =
                    (method, args, call) -> {
                        if (method.equals("releaseOwnerLease")) {
                            // Keep the owner lease valid while only the target lifecycle stops.
                            return CompletableFuture.completedFuture(null);
                        }
                        if (method.equals("commit")) {
                            commitSubmitted.complete(null);
                            return call.get()
                                    .thenCompose(
                                            ignored ->
                                                    releaseCommit.thenCompose(
                                                            x ->
                                                                    CompletableFuture.failedFuture(
                                                                            new IllegalStateException(
                                                                                    "lost commit"
                                                                                            + " reply"))));
                        }
                        return call.get();
                    };
            awaitPeer(source.runtime, target1.rid());

            String actorId = "lifecycle-end-actor";
            var create =
                    source.runtime
                            .actorManager()
                            .create(actorId, ACTOR_TYPE)
                            .timeout(WAIT)
                            .submit()
                            .toCompletableFuture();
            commitSubmitted.get(WAIT.toSeconds(), TimeUnit.SECONDS);

            // Add two eligible candidates after target1 has submitted its final write.
            try (var target2 = new FixtureHost("life-t2", 100, source.endpoint(), backing, null);
                    var target3 =
                            new FixtureHost("life-t3", 100, source.endpoint(), backing, null)) {
                target2.calls =
                        (method, args, call) -> {
                            if (method.equals("reserve")) otherReserveCount.incrementAndGet();
                            return call.get();
                        };
                target3.calls =
                        (method, args, call) -> {
                            if (method.equals("reserve")) otherReserveCount.incrementAndGet();
                            return call.get();
                        };
                awaitPeer(source.runtime, target2.rid());
                awaitPeer(source.runtime, target3.rid());

                // End target1's lifecycle while its owner lease remains valid in the Store.
                target1.runtime.close();
                var lease =
                        assertInstanceOf(
                                ZLinkOwnerLeaseFound.class,
                                source.provider
                                        .readOwnerLease(heldOwner.ownerId(), () -> false)
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS));
                assertEquals(heldOwner.leaseGeneration(), lease.token().leaseGeneration());
                releaseCommit.complete(null);

                var created =
                        assertInstanceOf(
                                ZLinkActorCreateResult.Created.class,
                                create.get(WAIT.toSeconds(), TimeUnit.SECONDS));
                assertEquals(actorId, created.actor().actorId());
                assertEquals(target1.rid(), created.actor().nodeRid());
                assertEquals(1, storedResultReads.get(), "the target must not have replied");
                assertEquals(0, otherReserveCount.get());
                assertEquals(0, target2.state.actorFactories.get());
                assertEquals(0, target3.state.actorFactories.get());
            }
        } finally {
            target1.runtime.close();
        }
    }

    @Test
    void storedTerminalReplayedAtOtherTargetAfterDeleteSkipsFactory() throws Exception {
        var backing = new ZLinkInMemoryLocationRepository(Clock.fixed(NOW, ZoneOffset.UTC));
        var wire = new ZLinkServiceM6BWireCodec();
        var observedOp = new AtomicReference<ZLinkCreationOperationIdentity>();
        var authorityDeleted = new CompletableFuture<Void>();
        String actorId = "replayed-after-delete";
        String authorityKey = ZLinkAuthorityKeyCodec.actor(actorId);
        try (var source = new FixtureHost("replay-src", 0, null, backing, null);
                var target1 = new FixtureHost("replay-t1", 100, source.endpoint(), backing, null);
                var target2 = new FixtureHost("replay-t2", 0, source.endpoint(), backing, null)) {
            target1.calls =
                    (method, args, call) -> {
                        if (method.equals("reserve")) {
                            observedOp.set(
                                    ((ZLinkObjectReservationRequest) args[0]).creationOperation());
                        }
                        if (method.equals("compareExchange")
                                || method.equals("delete")
                                || method.equals("deleteActive")
                                || method.equals("abort")) {
                            return call.get()
                                    .thenCompose(
                                            result ->
                                                    source.provider
                                                            .read(authorityKey, () -> false)
                                                            .thenApply(
                                                                    row -> {
                                                                        if (row
                                                                                instanceof
                                                                                ZLinkAuthorityMissing)
                                                                            authorityDeleted
                                                                                    .complete(null);
                                                                        return result;
                                                                    }));
                        }
                        return call.get();
                    };
            awaitPeer(source.runtime, target1.rid());
            awaitPeer(source.runtime, target2.rid());

            var created =
                    assertInstanceOf(
                            ZLinkActorCreateResult.Created.class,
                            source.runtime
                                    .actorManager()
                                    .create(actorId, ACTOR_TYPE)
                                    .timeout(Duration.ofSeconds(5))
                                    .submit()
                                    .toCompletableFuture()
                                    .get(WAIT.toSeconds(), TimeUnit.SECONDS));
            assertEquals(1, target1.state.actorFactories.get());
            assertTrue(
                    source.runtime
                            .actorManager()
                            .destroy(created.actor())
                            .toCompletableFuture()
                            .get(WAIT.toSeconds(), TimeUnit.SECONDS));
            authorityDeleted.get(WAIT.toSeconds(), TimeUnit.SECONDS);

            var op = observedOp.get();
            assertNotNull(op);
            var payload =
                    new ZLinkServiceM6AWireCodec.ApplicationPayload(
                            ZLinkServiceM6AWireCodec.CREATION_REQUEST_PACKET_NAME,
                            "application/json",
                            "{}".getBytes(StandardCharsets.UTF_8));
            var replayIntent =
                    new ZLinkInternalMeshNode.ActorCreateIntent(
                            actorId,
                            ACTOR_TYPE,
                            target2.rid(),
                            target2.node().status().lifecycleGeneration(),
                            payload,
                            op.operationIdHigh(),
                            op.operationIdLow(),
                            System.currentTimeMillis() + 5_000L);
            var reply =
                    source.node()
                            .requestActorCreate(
                                    target2.rid(), replayIntent, Duration.ofSeconds(5), newAppOp())
                            .toCompletableFuture()
                            .get(WAIT.toSeconds(), TimeUnit.SECONDS);
            var decoded =
                    wire.decodeCreationOperationTerminal(
                            reply.terminalEnvelope(), MESH, target2.rid());
            assertEquals(
                    ZLinkServiceM6BWireCodec.ActorCreateResult.CREATED,
                    decoded.creation().result());
            assertEquals(actorId, decoded.creation().actor().actorId());
            assertEquals(
                    created.actor().objectGeneration(),
                    decoded.creation().actor().objectGeneration());
            assertEquals(0, target2.state.actorFactories.get());
        }
    }

    /** Counts the reads that found a result. A source reads it only without a reply. */
    private static AtomicInteger countStoredResultReads(FixtureHost source) {
        var found = new AtomicInteger();
        source.calls =
                (method, args, call) ->
                        method.equals("readCreationTerminal")
                                ? call.get()
                                        .thenApply(
                                                result -> {
                                                    if (result
                                                            instanceof ZLinkCreationTerminalFound)
                                                        found.incrementAndGet();
                                                    return result;
                                                })
                                : call.get();
        return found;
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
            ready.get(WAIT.toSeconds(), TimeUnit.SECONDS);
        }
    }

    private static ZLinkServiceOperationRegistry.Operation<Void> newAppOp() {
        return ZLinkServiceOperationRegistry.prepareOperation(ZLinkServiceOperationIds.next());
    }

    @FunctionalInterface
    private interface CallInterceptor {
        CompletionStage<?> invoke(
                String method, Object[] args, Supplier<CompletionStage<?>> proceed);
    }

    private static ZLinkLocationRepository proxyRepo(
            ZLinkLocationRepository delegate, CallInterceptor interceptor) {
        return (ZLinkLocationRepository)
                Proxy.newProxyInstance(
                        ZLinkLocationRepository.class.getClassLoader(),
                        new Class<?>[] {ZLinkLocationRepository.class},
                        (proxy, method, args) -> {
                            if (method.getDeclaringClass() == Object.class) {
                                return method.invoke(delegate, args);
                            }
                            if (!CompletionStage.class.isAssignableFrom(method.getReturnType())) {
                                return method.invoke(delegate, args);
                            }
                            return interceptor.invoke(
                                    method.getName(),
                                    args,
                                    () -> {
                                        try {
                                            return (CompletionStage<?>)
                                                    method.invoke(delegate, args);
                                        } catch (InvocationTargetException e) {
                                            return CompletableFuture.failedFuture(e.getCause());
                                        } catch (IllegalAccessException e) {
                                            return CompletableFuture.failedFuture(e);
                                        }
                                    });
                        });
    }

    public static final class FixtureState {
        final AtomicInteger actorFactories = new AtomicInteger();
        final AtomicInteger spotCreates = new AtomicInteger();
        final AtomicReference<ZLinkSpotCreateResponse> spotResponse;
        final AtomicReference<ZLinkActorCreateResponse> actorResponse;

        FixtureState(
                AtomicReference<ZLinkSpotCreateResponse> spotResponse,
                AtomicReference<ZLinkActorCreateResponse> actorResponse) {
            this.spotResponse = spotResponse;
            this.actorResponse = actorResponse;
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

    public static final class FixtureActorFactory implements ZLinkActorFactory {
        private final FixtureState state;

        public FixtureActorFactory(FixtureState state) {
            this.state = state;
        }

        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            state.actorFactories.incrementAndGet();
            return CompletableFuture.completedFuture(new FixtureActor(context));
        }
    }

    public static final class FixtureEntry implements ZLinkEntrySpot<FixtureActor> {
        private final ZLinkEntrySpotContext context;
        private final FixtureState state;

        public FixtureEntry(ZLinkEntrySpotContext context, FixtureState state) {
            this.context = context;
            this.state = state;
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
            var override = state.actorResponse == null ? null : state.actorResponse.get();
            return CompletableFuture.completedFuture(
                    override != null ? override : ZLinkActorCreateResponse.accept());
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
            var override = state.spotResponse == null ? null : state.spotResponse.get();
            return CompletableFuture.completedFuture(
                    override != null ? override : ZLinkSpotCreateResponse.accept());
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
        final FixtureState state;
        final AtomicInteger creationRequests = new AtomicInteger();
        volatile CallInterceptor calls = (method, args, call) -> call.get();

        FixtureHost(
                String name,
                int placementWeight,
                String peer,
                ZLinkInMemoryLocationRepository backing,
                AtomicReference<ZLinkSpotCreateResponse> spotResponse)
                throws Exception {
            this(name, placementWeight, peer, backing, spotResponse, null);
        }

        FixtureHost(
                String name,
                int placementWeight,
                String peer,
                ZLinkInMemoryLocationRepository backing,
                AtomicReference<ZLinkSpotCreateResponse> spotResponse,
                AtomicReference<ZLinkActorCreateResponse> actorResponse)
                throws Exception {
            this.state = new FixtureState(spotResponse, actorResponse);
            provider =
                    new ZLinkProviderLocationRepository(backing, now::get, Duration.ofSeconds(5));
            var options = new DefaultZLinkFrameworkOptions();
            options.addLocationStore(backing);
            var mesh =
                    options.addRouteMesh(MESH)
                            .listen("tcp://127.0.0.1:0")
                            .setPlacementWeight(placementWeight);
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
                            "spec12-" + name,
                            TTL,
                            Duration.ofSeconds(5),
                            Duration.ofSeconds(3),
                            now::get,
                            new ZLinkLocationFirstHeartbeatTest.RecordingScheduler(),
                            new ZLinkStateLane(Runnable::run));
            runtime =
                    ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                            options,
                            countingCreationRequests(),
                            ZLinkHandlerActivator.services().add(FixtureState.class, state),
                            null,
                            new ZLinkFrameworkRuntimeTestAccess.Construction()
                                    .locationRuntime(locations)
                                    .locationStores(registered));
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT.toNanos(), TimeUnit.NANOSECONDS);
        }

        /** The Java backend, with each creation request this host sends counted. */
        private ZLinkBackendAdapterProvider countingCreationRequests() {
            var backend = new ZLinkJavaBackendAdapterFactory();
            return proxy(
                    ZLinkBackendAdapterProvider.class,
                    (proxy, method, args) -> {
                        var made = forward(method, backend, args);
                        if (!(made instanceof ZLinkMeshBackendAdapter adapter)) return made;
                        return (ZLinkMeshBackendAdapter)
                                (context, name) -> {
                                    var node = adapter.createMeshNode(context, name);
                                    return proxy(
                                            ZLinkInternalMeshNode.class,
                                            (self, call, values) -> {
                                                if (call.getName().equals("requestActorCreate")
                                                        || call.getName()
                                                                .equals("requestUserSpotCreate")
                                                        || call.getName()
                                                                .equals(
                                                                        "requestAcceptedActorCreate")
                                                        || call.getName()
                                                                .equals(
                                                                        "requestAcceptedUserSpotCreate"))
                                                    creationRequests.incrementAndGet();
                                                return forward(call, node, values);
                                            });
                                };
                    });
        }

        private static <T> T proxy(Class<T> type, InvocationHandler handler) {
            return type.cast(
                    Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, handler));
        }

        private static Object forward(Method method, Object target, Object[] args)
                throws Throwable {
            try {
                return method.invoke(target, args);
            } catch (InvocationTargetException failure) {
                throw failure.getCause();
            }
        }

        String endpoint() {
            return runtime.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
        }

        RoutingId rid() {
            return node().status().routingId();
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

        @Override
        public void close() {
            runtime.close();
        }
    }
}
