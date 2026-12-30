package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture.authoritySnapshot;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.actors.ZLinkActorJoinOperationId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.actors.ZLinkActorDispatchTarget.QueuedTurn;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime.LocalActorReply;
import systems.zlink.framework.runtime.actors.ZLinkSessionRelocationPeerClient;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBoundSessionSequence;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.relocation.ZLinkActorJoinRelocationPort;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationAdapterRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryProviderLocationStore;
import systems.zlink.framework.runtime.spots.ZLinkUserSpotAggregateStagingOwner.PreparedSpot;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Drives the canonical Actor Join relocation temporary queue (spec 15 §4.2) end to end through
 * production entry points only: {@link ZLinkActorJoinCanonicalAdapter#admit}, {@link
 * ZLinkUserSpotRetireTargetEndpoint#handleActor} and {@code stage}/{@code publish}/{@code abort}.
 * No test pokes {@code TemporaryQueue.offer(...)} or any other private queue — every arrival is
 * delivered the way real ingress would deliver it.
 */
final class ZLinkActorJoinPrewarmIngressTest {
    private static final ZLinkStoreCancellation OPEN = () -> false;
    private static final String MESH = "prewarm-ingress";
    private static final String ACTOR_TYPE = "player";
    private static final String SPOT_TYPE = "room";
    private static final String TARGET_SPOT_ID = "room-a";
    private static final RoutingId SOURCE_RID = RoutingId.from("source-node");
    private static final RoutingId TARGET_RID = RoutingId.from("target-node");
    private static final long TARGET_NODE_GENERATION = 17;
    private static final long SOURCE_NODE_GENERATION = 11;
    private static final RoutingId SESSION_RID = RoutingId.from("session-a");
    private static final ZLinkInternalMeshNode.PeerAuthorityFence SESSION_OWNER =
            new ZLinkInternalMeshNode.PeerAuthorityFence(
                    RoutingId.from("session-owner-node"), 5, "session-owner", 2);

    @Test
    void missingPrewarmDoesNotCaptureTheAcceptedJournal() throws Exception {
        try (Harness harness =
                        Harness.start(
                                (request, cancellation) ->
                                        CompletableFuture.completedFuture(null));
                Message payload = Message.from("missing")) {
            var captures = new java.util.concurrent.atomic.AtomicInteger();
            assertFalse(
                    harness.endpoint.handleActor(
                            harness.sourceFence(),
                            new ZLinkServiceM6BWireCodec.ActorMessage(
                                    false,
                                    null,
                                    0,
                                    0,
                                    1,
                                    null,
                                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                            new ZLinkBackendActorRef(
                                                    TARGET_RID,
                                                    harness.actorId,
                                                    harness.objectGeneration),
                                            TARGET_NODE_GENERATION,
                                            harness.sourceAuthorityOwnerGeneration + 1,
                                            23)),
                            () -> {
                                captures.incrementAndGet();
                                return actorRecord(harness.actorId, "missing");
                            },
                            List.of(payload),
                            null,
                            ignored -> {
                                throw new AssertionError("missing prewarm must not reply");
                            },
                            ignored -> {
                                throw new AssertionError(
                                        "missing prewarm must not consume ingress");
                            }));
            assertEquals(0, captures.get());
        }
    }

    @Test
    void arrivalBetweenAcceptedAndPrepareIsDeliveredAfterRelocationCompletes() throws Exception {
        try (Harness harness =
                Harness.start((request, cancellation) -> CompletableFuture.completedFuture(null))) {
            harness.admit();

            //  Step 2: a message for this exact Actor arrives at the
            //  target's production ingress endpoint before PREPARE
            //  (Restore) has installed the real staged queue. Without the
            //  fix this is dropped — handleActor only consulted the real
            //  stage map. With the fix it must be accepted (parked).
            var parkFailure = new AtomicReference<Throwable>();
            boolean parkedAccepted = harness.arrive(harness.sourceFence(), "EARLY", parkFailure);
            assertTrue(
                    parkedAccepted,
                    "production ingress must park an arrival between Accepted "
                            + "and PREPARE instead of dropping it");
            assertEquals(null, parkFailure.get());

            //  Step 3 (spec 15 §4.2 step 4): PREPARE (Restore) installs
            //  the real stage and must atomically migrate the parked
            //  arrival into it.
            harness.stageAndCommit();

            //  A further arrival after install must also reach the actor
            //  (through the real stage directly this time).
            boolean postInstallAccepted =
                    harness.arrive(harness.sourceFence(), "AFTER_INSTALL", parkFailure);
            assertTrue(postInstallAccepted);
            assertEquals(null, parkFailure.get());

            //  Step 4 (spec 15 §4.2 step 7): publish commits and drains
            //  the durable backlog — the parked arrival, migrated at
            //  install time, must come out in order ahead of the arrival
            //  that landed straight in the real stage.
            harness.endpoint
                    .publish(
                            harness.request,
                            harness.endpoint.prepareCompletions(
                                    harness.request, List.of(), Runnable::run))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);

            assertTrue(
                    harness.joinedCalled.get(),
                    "OnJoinedActor must run as part of the direct-Join publish");
            //  Both arrivals reached the actor, in order: the one parked
            //  between Accepted and PREPARE (migrated atomically when the
            //  real stage installed) ahead of the one that landed
            //  straight in the real stage after install.
            harness.recordingBackend
                    .actors
                    .actorRelocationLaneAsync(harness.actorId)
                    .thenCompose(ZLinkSerialExecutionQueue::awaitQuiescence)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertEquals(List.of("EARLY", "AFTER_INSTALL"), harness.recordingBackend.replayed);
            assertNotEquals(
                    harness.sourceAuthorityOwnerGeneration,
                    harness.endpoint.currentOwnerGeneration(
                            harness.sourceFence(),
                            true,
                            harness.actorId,
                            harness.objectGeneration,
                            harness.sourceAuthorityOwnerGeneration),
                    "a Join moves the Actor too, so its source may still pass messages on");
        }
    }

    /**
     * Spec 04-session/02 §8.2: command 44 is submitted after the target closed its relocation
     * temporary queue and replayed it, and the Session owner resumes relaying to the target route
     * as soon as it applies that command. The first relay therefore lands while the target is still
     * finishing publish (Location Store normalization, stage release). The relocation temporary
     * queue is closed by then, so that arrival must fall through to normal Actor ingress — the
     * endpoint must not report it as staged and let the closed queue swallow it.
     */
    @Test
    void arrivalAfterTemporaryQueueClosedFallsThroughToNormalIngress() throws Exception {
        var normalizeEntered = new CompletableFuture<Void>();
        var normalizeRelease = new CompletableFuture<Void>();
        try (Harness harness =
                Harness.start(
                        (request, cancellation) -> {
                            normalizeEntered.complete(null);
                            return normalizeRelease;
                        })) {
            harness.admit();
            harness.stageAndCommit();

            //  Publish closes the temporary queue, replays it and submits
            //  command 44, then blocks in normalization: this is the window
            //  in which the Session owner's first relay reaches the target.
            CompletionStage<Void> publish =
                    harness.endpoint.publish(
                            harness.request,
                            harness.endpoint.prepareCompletions(
                                    harness.request, List.of(), Runnable::run));
            normalizeEntered.get(5, TimeUnit.SECONDS);

            //  The relay arrives from the Session owner, not from the
            //  relocation source, so only the admission-time placeholder can
            //  claim it.
            var failure = new AtomicReference<Throwable>();
            boolean staged =
                    harness.arrive(
                            new ZLinkInternalMeshNode.PeerAuthorityFence(
                                    RoutingId.from("session-owner-node"), 5, "session-owner", 2),
                            "AFTER_CLOSE",
                            failure);

            normalizeRelease.complete(null);
            publish.toCompletableFuture().get(5, TimeUnit.SECONDS);

            assertFalse(
                    staged,
                    "an arrival after the temporary queue closed must fall "
                            + "through to normal Actor ingress, not be reported as "
                            + "staged");
            assertEquals(null, failure.get());
            assertEquals(
                    List.of(),
                    harness.recordingBackend.replayed,
                    "the closed temporary queue must not replay the late arrival");
        }
    }

    /**
     * The binding that moves with a Join accepts only a larger Session sequence, also while its
     * messages wait for the publication (04-session/02 §5).
     */
    @Test
    void repeatedOrSmallerSessionSequenceThatWaitedForTheJoinDoesNotRun() throws Exception {
        try (Harness harness =
                new Harness(
                        (request, cancellation) -> CompletableFuture.completedFuture(null), true)) {
            harness.admit();
            var parked = harness.arriveBound(11, "PARKED");
            harness.stageAndCommit();
            var repeated = harness.arriveBound(11, "REPEATED");
            var smaller = harness.arriveBound(10, "SMALLER");
            var next = harness.arriveBound(12, "NEXT");
            harness.endpoint
                    .publish(
                            harness.request,
                            harness.endpoint.prepareCompletions(
                                    harness.request, List.of(), Runnable::run))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            harness.recordingBackend
                    .actors
                    .actorRelocationLaneAsync(harness.actorId)
                    .thenCompose(ZLinkSerialExecutionQueue::awaitQuiescence)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertEquals(List.of("PARKED", "NEXT"), harness.recordingBackend.replayed);
            assertFalse(parked.isDone());
            assertFalse(next.isDone());
            for (var refused : List.of(repeated, smaller)) {
                assertEquals(
                        ZLinkFrameworkErrorKind.INVALID_OPERATION,
                        assertInstanceOf(
                                        ZLinkFrameworkException.class,
                                        refused.get(5, TimeUnit.SECONDS))
                                .kind());
            }
            var installed = harness.recordingBackend.installedSequence;
            assertFalse(installed.accept(12), "the binding continues from the waiting messages");
            assertTrue(installed.accept(13));
        }
    }

    @Test
    void directJoinReplayAndPublishHiddenFailuresDeliverFailedOnceUnlessClosing() throws Exception {
        for (boolean failReplay : new boolean[] {true, false}) {
            for (boolean closing : new boolean[] {false, true}) {
                PlayerActor.completions.clear();
                try (Harness harness =
                        new Harness(
                                (request, cancellation) -> CompletableFuture.completedFuture(null),
                                false)) {
                    harness.admit();
                    harness.stageAndCommit();
                    var injected = new IllegalStateException("replay or publish");
                    var failure = harness.inject(injected, closing);
                    if (failReplay) {
                        harness.arrive(
                                harness.sourceFence(), "REPLAY_FAIL", new AtomicReference<>());
                        harness.recordingBackend.failReplay = failure;
                    } else {
                        harness.recordingBackend.failPublish = failure;
                    }
                    var completions =
                            harness.endpoint.prepareCompletions(
                                    harness.request, List.of(), Runnable::run);
                    var failed =
                            org.junit.jupiter.api.Assertions.assertThrows(
                                    java.util.concurrent.ExecutionException.class,
                                    () ->
                                            harness.endpoint
                                                    .publish(harness.request, completions)
                                                    .toCompletableFuture()
                                                    .get(5, TimeUnit.SECONDS));
                    assertSame(injected, failed.getCause());
                    if (closing) {
                        assertEquals(
                                0,
                                PlayerActor.completions.size(),
                                "closing target must not deliver Failed callback (failReplay="
                                        + failReplay
                                        + ")");
                    } else {
                        assertEquals(
                                1,
                                PlayerActor.completions.size(),
                                "live target must deliver Failed once (failReplay="
                                        + failReplay
                                        + ")");
                        assertInstanceOf(
                                systems.zlink.framework.actors.ZLinkActorJoinCompletion.Failed
                                        .class,
                                PlayerActor.completions.getFirst());
                    }
                }
            }
        }
    }

    @Test
    void directJoinPostCommitFailureBeforeReplayDeliversFailedOnceUnlessClosing() throws Exception {
        for (boolean failRead : new boolean[] {true, false}) {
            for (boolean closing : new boolean[] {false, true}) {
                PlayerActor.completions.clear();
                try (Harness harness =
                        new Harness(
                                (request, cancellation) -> CompletableFuture.completedFuture(null),
                                false)) {
                    harness.admit();
                    harness.stageAndCommit();
                    var injected = new IllegalStateException("read or sync replay");
                    var failure = harness.inject(injected, closing);
                    if (failRead) {
                        harness.authority.failReadProgress = failure;
                    } else {
                        harness.arrive(
                                harness.sourceFence(), "REPLAY_SYNC", new AtomicReference<>());
                        harness.recordingBackend.failReplaySync = failure;
                    }
                    var completions =
                            harness.endpoint.prepareCompletions(
                                    harness.request, List.of(), Runnable::run);
                    var failed =
                            org.junit.jupiter.api.Assertions.assertThrows(
                                    java.util.concurrent.ExecutionException.class,
                                    () ->
                                            harness.endpoint
                                                    .publish(harness.request, completions)
                                                    .toCompletableFuture()
                                                    .get(5, TimeUnit.SECONDS));
                    assertSame(injected, failed.getCause());
                    if (closing) {
                        assertEquals(
                                0,
                                PlayerActor.completions.size(),
                                "closing target must not deliver Failed callback (failRead="
                                        + failRead
                                        + ")");
                    } else {
                        assertEquals(
                                1,
                                PlayerActor.completions.size(),
                                "live target must deliver Failed once (failRead=" + failRead + ")");
                        assertInstanceOf(
                                systems.zlink.framework.actors.ZLinkActorJoinCompletion.Failed
                                        .class,
                                PlayerActor.completions.getFirst());
                    }
                }
            }
        }
    }

    @Test
    void directJoinNotifiesTheActorOnlyAfterTheLastParticipantIsSteady() throws Exception {
        PlayerActor.completions.clear();
        var entered = new CompletableFuture<Void>();
        var cleared = new CompletableFuture<Void>();
        try (var harness =
                Harness.start(
                        (request, cancellation) -> {
                            entered.complete(null);
                            return cleared;
                        })) {
            harness.admit();
            harness.stageAndCommit();
            var replies =
                    harness.endpoint.prepareCompletions(harness.request, List.of(), Runnable::run);
            var published =
                    harness.endpoint.publish(harness.request, replies).toCompletableFuture();
            try {
                entered.get(5, TimeUnit.SECONDS);
                assertTrue(PlayerActor.completions.isEmpty());
                assertFalse(published.isDone());
            } finally {
                cleared.complete(null);
            }
            published.get(5, TimeUnit.SECONDS);
            assertEquals(1, PlayerActor.completions.size());
            assertInstanceOf(
                    systems.zlink.framework.actors.ZLinkActorJoinCompletion.Accepted.class,
                    PlayerActor.completions.getFirst());
        }
    }

    @Test
    void unresponsiveStoreDelaysJoinCallbackOnlyUntilRenewTimeout() throws Exception {
        PlayerActor.completions.clear();
        var entered = new CompletableFuture<Void>();
        var reply = new CompletableFuture<Void>();
        PlayerActor.firstCompletion = new CompletableFuture<>();
        try (var harness =
                Harness.start(
                        (prepared, cancellation) -> {
                            entered.complete(null);
                            return reply;
                        })) {
            harness.admit();
            var failure = new AtomicReference<Throwable>();
            assertTrue(harness.arrive(harness.sourceFence(), "FIRST", failure));
            assertEquals(null, failure.get());
            harness.stageAndCommit();
            var replies =
                    harness.endpoint.prepareCompletions(harness.request, List.of(), Runnable::run);
            var published =
                    harness.endpoint.publish(harness.request, replies).toCompletableFuture();
            try {
                entered.get(5, TimeUnit.SECONDS);
                var timeout =
                        new systems.zlink.framework.locations.ZLinkLocationOptions()
                                .ownerLeaseRenewTimeout();
                assertFalse(PlayerActor.firstCompletion.isDone());
                PlayerActor.firstCompletion.get(timeout.toMillis() + 500, TimeUnit.MILLISECONDS);
                assertInstanceOf(
                        systems.zlink.framework.actors.ZLinkActorJoinCompletion.Accepted.class,
                        PlayerActor.completions.getFirst());
                assertFalse(published.isDone());
            } finally {
                reply.complete(null);
            }
            published.get(5, TimeUnit.SECONDS);
            harness.recordingBackend
                    .actors
                    .actorRelocationLaneAsync(harness.actorId)
                    .thenCompose(ZLinkSerialExecutionQueue::awaitQuiescence)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertEquals(List.of("FIRST"), harness.recordingBackend.replayed);
            assertEquals(1, PlayerActor.completions.size());
        }
    }

    @Test
    void directJoinNonRetryableNormalizationFailureDeliversFailedOnceUnlessClosing()
            throws Exception {
        for (boolean closing : new boolean[] {false, true}) {
            PlayerActor.completions.clear();
            var normalized = new java.util.concurrent.atomic.AtomicInteger();
            var spotsRef = new AtomicReference<ZLinkSpotRuntime>();
            try (Harness harness =
                    new Harness(
                            (request, cancellation) -> {
                                normalized.incrementAndGet();
                                if (closing) {
                                    spotsRef.get().beginClose();
                                }
                                return CompletableFuture.failedFuture(
                                        new ZLinkAggregateRelocationCoordinator
                                                .RelocationDataLostException(
                                                "injected non-retryable normalization failure"));
                            },
                            false)) {
                spotsRef.set(harness.targetSpots);
                harness.admit();
                harness.stageAndCommit();
                var completions =
                        harness.endpoint.prepareCompletions(
                                harness.request, List.of(), Runnable::run);
                var failed =
                        org.junit.jupiter.api.Assertions.assertThrows(
                                java.util.concurrent.ExecutionException.class,
                                () ->
                                        harness.endpoint
                                                .publish(harness.request, completions)
                                                .toCompletableFuture()
                                                .get(5, TimeUnit.SECONDS));
                assertInstanceOf(
                        ZLinkAggregateRelocationCoordinator.RelocationDataLostException.class,
                        failed.getCause());
                assertEquals(1, normalized.get());
                if (closing) {
                    assertEquals(0, PlayerActor.completions.size());
                } else {
                    assertEquals(1, PlayerActor.completions.size());
                    assertInstanceOf(
                            systems.zlink.framework.actors.ZLinkActorJoinCompletion.Failed.class,
                            PlayerActor.completions.getFirst());
                }
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"false, 0", "true, 0", "false, 2", "true, 2", "true, 1"})
    void pendingJoinEndsOnLeaseLossOrDrain(boolean drain, int heldAttempt) throws Exception {
        PlayerActor.completions.clear();
        var entered = new CompletableFuture<Void>();
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        var running = new CompletableFuture<ZLinkStoreCancellation>();
        var storeReply = new CompletableFuture<Void>();
        var active = new AtomicReference<Harness>();
        try (var harness =
                new Harness(
                        (prepared, cancellation) -> {
                            var target = active.get();
                            var location =
                                    ZLinkFrameworkRuntimeTestAccess.locationRuntime(
                                            target.targetHost);
                            return target.targetSpots.cleanCommitted(
                                    location.currentOwnerToken(),
                                    signal -> {
                                        int attempt = attempts.incrementAndGet();
                                        entered.complete(null);
                                        if (attempt == heldAttempt) {
                                            running.complete(signal);
                                            return storeReply;
                                        }
                                        return CompletableFuture.failedFuture(
                                                new IllegalStateException("Store unavailable"));
                                    });
                        },
                        false,
                        heldAttempt == 2)) {
            active.set(harness);
            harness.admit();
            harness.stageAndCommit();
            var replies =
                    harness.endpoint.prepareCompletions(harness.request, List.of(), Runnable::run);
            var published =
                    harness.endpoint.publish(harness.request, replies).toCompletableFuture();
            entered.get(5, TimeUnit.SECONDS);
            assertFalse(published.isDone());
            assertTrue(PlayerActor.completions.isEmpty());
            var followingJoin =
                    ZLinkActorJoinCanonicalAdapter.waitForPublication(
                            published.thenRun(harness.endpoint::checkAdmissionAfterPublication),
                            System.nanoTime() + TimeUnit.SECONDS.toNanos(10),
                            System::nanoTime);
            assertFalse(followingJoin.isDone());
            var location = ZLinkFrameworkRuntimeTestAccess.locationRuntime(harness.targetHost);
            if (heldAttempt > 0) {
                assertFalse(running.get(5, TimeUnit.SECONDS).isCancellationRequested());
            }
            if (drain) {
                harness.targetSpots.beginDrain().toCompletableFuture().get(5, TimeUnit.SECONDS);
            } else {
                var owner = location.currentOwnerToken();
                harness.repository
                        .releaseOwnerLease(owner)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
                harness.repository
                        .readOwnerLease(owner.ownerId())
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
            }
            if (drain) {
                published.get(5, TimeUnit.SECONDS);
                assertInstanceOf(
                        ZLinkActorJoinCompletion.Accepted.class,
                        PlayerActor.completions.getFirst());
                assertTrue(harness.recordingBackend.admissionOpened);
            } else {
                var failure =
                        org.junit.jupiter.api.Assertions.assertThrows(
                                java.util.concurrent.ExecutionException.class,
                                () -> published.get(5, TimeUnit.SECONDS));
                assertEquals(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
                var completion =
                        assertInstanceOf(
                                ZLinkActorJoinCompletion.Failed.class,
                                PlayerActor.completions.getFirst());
                assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, completion.kind());
                assertFalse(harness.recordingBackend.admissionOpened);
            }
            var stopped =
                    org.junit.jupiter.api.Assertions.assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> followingJoin.get(5, TimeUnit.SECONDS));
            assertEquals(
                    drain
                            ? ZLinkFrameworkErrorKind.SHUTTING_DOWN
                            : ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, stopped.getCause()).kind());
            assertEquals(Math.max(1, heldAttempt), attempts.get());
            if (heldAttempt > 0) {
                assertTrue(running.getNow(null).isCancellationRequested());
                storeReply.complete(null);
            }
            assertEquals(1, PlayerActor.completions.size());
        }
    }

    /**
     * One relocation of one Actor driven through the production target endpoint: admission (spec 15
     * §4.2 step 2), PREPARE + target-only CAS (steps 4/6) and publish (step 7) each run for real;
     * only handler dispatch is recorded instead of routed.
     */
    private static final class Harness implements AutoCloseable {
        final String actorId = "actor-prewarm";
        final long objectGeneration = 4;
        final long sourceAuthorityOwnerGeneration = 7;
        final UUID relocationId = UUID.randomUUID();
        final String actorAuthorityKey = ZLinkAuthorityKeyCodec.actor(actorId);
        final java.util.concurrent.atomic.AtomicBoolean joinedCalled =
                new java.util.concurrent.atomic.AtomicBoolean();
        final ZLinkInMemoryProviderLocationStore store = new ZLinkInMemoryProviderLocationStore();
        final ZLinkProviderLocationRepository repository =
                new ZLinkProviderLocationRepository(store);
        final ZLinkFrameworkRuntime targetHost;
        final ZLinkSpotRuntime targetSpots;
        final AuthorityState authority = new AuthorityState();
        final ZLinkAggregateRelocationCoordinator coordinator;
        final RecordingActorBackend recordingBackend;
        final ZLinkActorJoinCanonicalAdapter targetJoin;
        final ZLinkUserSpotRetireTargetEndpoint endpoint;
        final Object targetSpot;
        final ZLinkSpotRetireControl.StageRequest request;

        private Harness(
                ZLinkUserSpotRetireTargetEndpoint.SteadyNormalizer normalizer, boolean boundSession)
                throws Exception {
            this(normalizer, boundSession, false);
        }

        private Harness(
                ZLinkUserSpotRetireTargetEndpoint.SteadyNormalizer normalizer,
                boolean boundSession,
                boolean awaitRetry)
                throws Exception {
            var options = hostOptions(store);
            if (awaitRetry) {
                options.configureLocations().setOwnerLeaseRenewInterval(Duration.ofSeconds(1));
            }
            targetHost =
                    ZLinkFrameworkRuntimeTestAccess.awaitServingByRenewal(
                            ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                                    options,
                                    new ZLinkJavaBackendAdapterFactory(),
                                    ZLinkHandlerActivator.reflection(),
                                    null,
                                    new ZLinkFrameworkRuntimeTestAccess.Construction()
                                            .hostLocationStore(repository)));
            this.targetSpots =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.spots(
                            targetHost);
            ZLinkSpotRuntime targetSpots = this.targetSpots;
            ZLinkActorRuntime targetActors =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.actors(
                            targetHost);
            targetHost
                    .spotManager()
                    .getOrCreate(TARGET_SPOT_ID, SPOT_TYPE)
                    .submit()
                    .toCompletableFuture()
                    .get();
            targetSpot = targetSpots.spotFor(TARGET_SPOT_ID);
            var targetAdapters =
                    new ZLinkRelocationAdapterRegistry(
                            options.registration(), ZLinkHandlerActivator.reflection());

            authority.seedActorReady(
                    actorAuthorityKey,
                    objectGeneration,
                    sourceAuthorityOwnerGeneration,
                    "source-owner",
                    12,
                    SOURCE_RID,
                    SOURCE_NODE_GENERATION,
                    "lobby",
                    3);
            ZLinkLocationRepository authorityStore = authority.proxy();
            coordinator = new ZLinkAggregateRelocationCoordinator(authorityStore, ignored -> true);

            //  Production creation and lifecycle calls
            //  (prepare/openAdmission/publish/discard) run for real
            //  against the real Actor runtime; only the handler dispatch
            //  a real packet name would need is faked, since this test's
            //  focus is the relocation temporary queue plumbing, not
            //  application handler routing.
            recordingBackend =
                    new RecordingActorBackend(
                            targetSpots.primaryNode(),
                            targetSpots.actorSessions(),
                            targetAdapters,
                            targetSpots);
            var actorStaging = new ZLinkStandaloneActorRelocationStagingOwner(recordingBackend);
            targetJoin = new ZLinkActorJoinCanonicalAdapter(targetActors, targetSpots);
            endpoint =
                    new ZLinkUserSpotRetireTargetEndpoint(
                            TARGET_RID,
                            TARGET_NODE_GENERATION,
                            coordinator,
                            unusedSpotStaging(),
                            (kind, stableType) -> null,
                            (lane, queued) ->
                                    CompletableFuture.failedFuture(
                                            new AssertionError(
                                                    "no journal-backed saved/relayed record in this"
                                                            + " test — only parked (temporary)"
                                                            + " arrivals")),
                            new ZLinkSessionRelocationPeerClient(sessionOwner()),
                            Duration.ofSeconds(1),
                            normalizer,
                            targetSpots,
                            null,
                            authorityStore,
                            actorStaging,
                            targetJoin,
                            moving -> new ZLinkMovingSessions(targetSpots.primaryNode(), moving));

            var participants =
                    List.of(
                            new ZLinkSpotRetireControl.ParticipantFence(
                                    actorAuthorityKey,
                                    1,
                                    actorId,
                                    ACTOR_TYPE,
                                    true,
                                    objectGeneration,
                                    sourceAuthorityOwnerGeneration));
            byte[] root =
                    ZLinkCanonicalActorRelocationEnvelope.encode(
                            relocationId,
                            actorId,
                            objectGeneration,
                            sourceAuthorityOwnerGeneration,
                            true,
                            new byte[] {7, 2, 6},
                            List.of());
            request =
                    new ZLinkSpotRetireControl.StageRequest(
                            new ZLinkSpotRetireControl.Fence(relocationId, 1),
                            SOURCE_RID,
                            SOURCE_NODE_GENERATION,
                            "source-owner",
                            12,
                            TARGET_RID,
                            TARGET_NODE_GENERATION,
                            "target-owner",
                            23,
                            MESH,
                            TARGET_SPOT_ID,
                            ACTOR_TYPE,
                            false,
                            true,
                            ZLinkRelocationStreamFixture.receive(root),
                            participants,
                            boundSession
                                    ? List.of(
                                            new ZLinkSpotRetireControl.SessionRouteFence(
                                                    actorId,
                                                    objectGeneration,
                                                    sourceAuthorityOwnerGeneration,
                                                    "seed-1",
                                                    SESSION_OWNER.sourceNodeRid(),
                                                    SESSION_OWNER.sourceNodeGeneration(),
                                                    SESSION_OWNER.ownerId(),
                                                    SESSION_OWNER.ownerLeaseGeneration(),
                                                    SESSION_RID,
                                                    9))
                                    : List.of());
        }

        static Harness start(ZLinkUserSpotRetireTargetEndpoint.SteadyNormalizer normalizer)
                throws Exception {
            return new Harness(normalizer, false);
        }

        // Closing before publication cancels the authority read before the injected failure.
        Supplier<RuntimeException> inject(RuntimeException failure, boolean closing) {
            return () -> {
                if (closing) targetSpots.beginClose();
                return failure;
            };
        }

        /**
         * Spec 15 §4.2 step 2: OnActorJoin admits — the exact production call the target makes
         * before Accepted returns to source, and what registers the relocation temporary queue.
         */
        void admit() {
            var admission =
                    new ZLinkActorJoinRelocationPort.Admission(
                            relocationId,
                            new ZLinkActorJoinOperationId(1, 1),
                            actorId,
                            ACTOR_TYPE,
                            objectGeneration,
                            TARGET_SPOT_ID,
                            targetSpot,
                            actor -> {
                                joinedCalled.set(true);
                                return CompletableFuture.completedFuture(null);
                            },
                            ZLinkMessage.empty(),
                            Instant.now().plusSeconds(30),
                            true);
            targetJoin.admit(admission);
        }

        /**
         * Spec 15 §4.2 steps 4 and 6: reserve the aggregate progress marker, PREPARE (install the
         * real stage), then the target-only Location Store CAS — the same order production follows.
         */
        void stageAndCommit() throws Exception {
            var storeRequest =
                    new ZLinkAggregateRelocationCoordinator.Request(
                            relocationId,
                            1,
                            1,
                            List.of(
                                    new ZLinkAggregateRelocationCoordinator.Participant(
                                            actorAuthorityKey,
                                            ZLinkPlacementObjectKind.ACTOR,
                                            objectGeneration,
                                            sourceAuthorityOwnerGeneration,
                                            "seed-1",
                                            ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                            authority.rows.get(actorAuthorityKey).payload(),
                                            new byte[] {'[', ']'})),
                            ZLinkRelocationStreamFixture.receive(request.relocationPayload()),
                            new ZLinkMeshNodeDescriptorKey(MESH, TARGET_RID),
                            TARGET_NODE_GENERATION,
                            new ZLinkPlacementCapacityBundle(1, 0, Optional.empty()),
                            new ZLinkLocationOwnerToken("target-owner", 23),
                            "seed-1");
            var prepared =
                    coordinator
                            .prepare(storeRequest, OPEN)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            endpoint.stage(
                            request,
                            new ZLinkAggregateRelocationCoordinator.TargetIngressAuthority(
                                    () -> prepared, () -> null))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            coordinator
                    .commit(prepared, List.of(), OPEN)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
        }

        ZLinkInternalMeshNode.PeerAuthorityFence sourceFence() {
            return new ZLinkInternalMeshNode.PeerAuthorityFence(
                    SOURCE_RID, SOURCE_NODE_GENERATION, "source-owner", 12);
        }

        /** One Request that the previous owner passed on from the bound Session. */
        CompletableFuture<Throwable> arriveBound(long sequence, String packetName) {
            var failure = new CompletableFuture<Throwable>();
            var header =
                    new ZLinkServiceM6BWireCodec.ActorMessage(
                            true,
                            sequence,
                            1,
                            sequence,
                            1,
                            null,
                            new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                    new ZLinkBackendActorRef(TARGET_RID, actorId, objectGeneration),
                                    TARGET_NODE_GENERATION,
                                    sourceAuthorityOwnerGeneration,
                                    23),
                            new ZLinkServiceM6BWireCodec.BoundSessionTail(
                                    SESSION_RID, 9, sequence));
            assertTrue(
                    endpoint.handleActor(
                            sourceFence(),
                            header,
                            () ->
                                    ZLinkServiceFrozenRecordCodec.encodeActor(
                                            sourceFence(),
                                            sourceFence(),
                                            header,
                                            Map.of(),
                                            new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                                    packetName,
                                                    "application/zlink-framework-json-v1",
                                                    new byte[] {1})),
                            List.of(),
                            null,
                            reply -> reply.forEach(Message::close),
                            failure::complete));
            return failure;
        }

        /** One production ingress arrival for the relocating Actor. */
        boolean arrive(
                ZLinkInternalMeshNode.PeerAuthorityFence from,
                String packetName,
                AtomicReference<Throwable> failure) {
            WireRecord record = actorRecord(actorId, packetName);
            return endpoint.handleActor(
                    from,
                    new ZLinkServiceM6BWireCodec.ActorMessage(
                            false,
                            null,
                            0,
                            0,
                            1,
                            null,
                            new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                    new ZLinkBackendActorRef(TARGET_RID, actorId, objectGeneration),
                                    TARGET_NODE_GENERATION,
                                    sourceAuthorityOwnerGeneration + 1,
                                    23)),
                    () -> record,
                    List.of(Message.from(packetName)),
                    null,
                    reply -> {
                        throw new AssertionError("a one-way arrival must not reply: " + packetName);
                    },
                    failure::set);
        }

        @Override
        public void close() throws Exception {
            targetHost.close();
        }
    }

    private static WireRecord actorRecord(String actorId, String packetName) {
        return ZLinkAcceptedJournalTestRecords.actor(
                actorId, 0, packetName, Map.of(), new byte[] {1});
    }

    private static DefaultZLinkFrameworkOptions hostOptions(
            ZLinkInMemoryProviderLocationStore store) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        var mesh =
                options.addRouteMesh(MESH)
                        .setRoutingId(TARGET_RID)
                        .listen("inproc://prewarm-ingress-target");
        mesh.channelName(MESH).server();
        mesh.objects()
                .server()
                .addSpotFactory(SPOT_TYPE, RoomSpot.class, factory -> factory.disableRelocation())
                .addActorFactory(
                        ACTOR_TYPE,
                        PlayerActor.class,
                        PlayerActorFactory.class,
                        factory -> factory.preserveStateWith(NoopAdapter.class));
        options.validate();
        return options;
    }

    /** Accepts the route switch the endpoint sends to the Session owner. */
    private static ZLinkInternalMeshNode sessionOwner() {
        return (ZLinkInternalMeshNode)
                Proxy.newProxyInstance(
                        ZLinkInternalMeshNode.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalMeshNode.class},
                        (proxy, method, arguments) -> {
                            if (method.getDeclaringClass() == Object.class) {
                                return method.invoke(proxy, arguments);
                            }
                            assertEquals("sendSessionRelocationRoute", method.getName());
                            return CompletableFuture.completedFuture(null);
                        });
    }

    private static ZLinkUserSpotAggregateStagingOwner unusedSpotStaging() {
        return new ZLinkUserSpotAggregateStagingOwner(
                new ZLinkUserSpotAggregateStagingOwner.StagingBackend() {
                    @Override
                    public CompletionStage<QueuedTurn> prepareIngress(Object actor) {
                        return CompletableFuture.failedFuture(
                                new AssertionError("unused aggregate Actor dispatch"));
                    }

                    @Override
                    public CompletionStage<Void> enqueueIngress(
                            PreparedSpot spot,
                            List<QueuedTurn> dispatches,
                            String lane,
                            Supplier<WireRecord> record,
                            long recordSizeHint,
                            Supplier<CompletionStage<Void>> turn,
                            CompletableFuture<Void> admission) {
                        var failure =
                                new AssertionError(
                                        "Actor-only fixture must not dispatch aggregate backlog");
                        admission.completeExceptionally(failure);
                        return CompletableFuture.failedFuture(failure);
                    }

                    private <T> CompletionStage<T> unused() {
                        return CompletableFuture.failedFuture(
                                new AssertionError("Spot aggregate path is unused"));
                    }

                    @Override
                    public CompletionStage<PreparedSpot> prepareSpot(
                            ZLinkUserSpotAggregateStagingOwner.Request request) {
                        return unused();
                    }

                    @Override
                    public CompletionStage<Void> restoreSpot(
                            PreparedSpot spot,
                            ZLinkUserSpotAggregateStagingOwner.Request request,
                            systems.zlink.framework.actors.ZLinkRelocationCancellation
                                    cancellation) {
                        return unused();
                    }

                    @Override
                    public CompletionStage<Object> prepareActor(
                            ZLinkUserSpotAggregateStagingOwner.ActorParticipant actor,
                            systems.zlink.framework.actors.ZLinkRelocationCancellation
                                    cancellation) {
                        return unused();
                    }

                    @Override
                    public CompletionStage<Void> publishSpot(PreparedSpot spot) {
                        throw new AssertionError("unused");
                    }

                    @Override
                    public CompletionStage<Void> publishActor(
                            PreparedSpot preparedSpot,
                            Object actor,
                            String targetSpotId,
                            Long targetOwnerGeneration) {
                        throw new AssertionError("unused");
                    }

                    @Override
                    public void completeActor(Object actor) {
                        throw new AssertionError("unused");
                    }

                    @Override
                    public void publishTimers(PreparedSpot spot) {
                        throw new AssertionError("unused");
                    }

                    @Override
                    public CompletionStage<Void> discardActor(Object actor) {
                        return unused();
                    }

                    @Override
                    public CompletionStage<Void> discardSpot(PreparedSpot spot) {
                        throw new AssertionError("unused");
                    }
                });
    }

    /**
     * Minimal fake authority store — proxy pattern mirrors the one in {@code
     * ZLinkUserSpotRetireTargetEndpointTest}, trimmed to a single standalone Actor participant and
     * adding direct row seeding so a plausible pre-existing source-owned row can be set up without
     * driving a full creation flow.
     */
    /**
     * Delegates Actor creation and lifecycle (prepare/openAdmission/ publish/discard) to the real
     * production {@link ZLinkActorSessionCoordinator} so the whole relocation temporary queue path
     * runs against a real staged Actor. Only {@code replay} is faked — it just records the packet
     * name instead of dispatching to a real handler method, since this test is not exercising
     * application handler routing.
     */
    private static final class RecordingActorBackend
            implements ZLinkStandaloneActorRelocationStagingOwner.Backend {
        private boolean admissionOpened;

        @Override
        public CompletionStage<List<CompletableFuture<Void>>> admitBacklogPrefix(
                Object actor,
                ZLinkStandaloneActorRelocationStagingOwner.Request request,
                List<ZLinkQueuedWireRecord> records,
                java.util.function.BiFunction<
                                ZLinkQueuedWireRecord,
                                CompletableFuture<Void>,
                                Supplier<CompletionStage<Void>>>
                        replay) {
            if (failReplaySync != null) {
                throw failReplaySync.get();
            }
            if (failReplay != null) {
                return CompletableFuture.failedFuture(failReplay.get());
            }
            return spots.admitActorRelocationPrefix(
                    actors,
                    (ZLinkActorRuntime.PreparedTransferredActor) actor,
                    request.targetSpotId(),
                    records,
                    replay);
        }

        private final systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode
                targetNode;
        private final ZLinkActorSessionCoordinator actors;
        private final ZLinkRelocationAdapterRegistry adapters;
        private final ZLinkSpotRuntime spots;
        final List<String> replayed = new CopyOnWriteArrayList<>();
        volatile Supplier<RuntimeException> failReplaySync;
        volatile Supplier<RuntimeException> failReplay;
        volatile Supplier<RuntimeException> failPublish;
        ZLinkBoundSessionSequence installedSequence;

        RecordingActorBackend(
                systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode targetNode,
                ZLinkActorSessionCoordinator actors,
                ZLinkRelocationAdapterRegistry adapters,
                ZLinkSpotRuntime spots) {
            this.targetNode = targetNode;
            this.actors = actors;
            this.adapters = adapters;
            this.spots = spots;
        }

        @Override
        public CompletionStage<Object> prepare(
                ZLinkStandaloneActorRelocationStagingOwner.Request request,
                byte[] state,
                systems.zlink.framework.actors.ZLinkRelocationCancellation cancellation) {
            return actors.prepareRelocatedActor(
                            MESH,
                            request.actorId(),
                            request.stableType(),
                            state,
                            request.restoreSnapshot(),
                            adapters,
                            cancellation,
                            new ZLinkBackendActorRef(
                                    targetNode.routingId(),
                                    request.actorId(),
                                    request.objectGeneration()))
                    .thenApply(value -> value);
        }

        @Override
        public CompletionStage<Optional<LocalActorReply>> replay(
                Object actor,
                ZLinkStandaloneActorRelocationStagingOwner.Request request,
                ZLinkActorAcceptedJournal.Record record) {
            if (record.header().packetName().equals("FIRST")) {
                assertTrue(PlayerActor.firstCompletion.isDone());
            }
            replayed.add(record.header().packetName());
            return CompletableFuture.completedFuture(Optional.empty());
        }

        @Override
        public CompletionStage<Void> prepareBoundSession(
                Object actor,
                ZLinkStandaloneActorRelocationStagingOwner.Request request,
                ZLinkServiceM6BWireCodec.ActorRouteFence actorRoute,
                ZLinkServiceM6BWireCodec.SessionOwnerFence session,
                ZLinkBoundSessionSequence sequence) {
            installedSequence = sequence;
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void openAdmission(Object actor) {
            actors.openRelocatedActorAdmission((ZLinkActorRuntime.PreparedTransferredActor) actor);
            admissionOpened = true;
        }

        @Override
        public void setCommittedAuthority(Object actor, ZLinkAuthoritySnapshot snapshot) {
            ((ZLinkActorRuntime.PreparedTransferredActor) actor).setCommittedAuthority(snapshot);
        }

        @Override
        public CompletionStage<Void> publish(
                Object actor,
                ZLinkStandaloneActorRelocationStagingOwner.Request request,
                long targetOwnerGeneration) {
            if (failPublish != null) {
                throw failPublish.get();
            }
            return actors.publishRelocatedActor(
                    (ZLinkActorRuntime.PreparedTransferredActor) actor,
                    request.targetSpotId(),
                    targetOwnerGeneration,
                    null);
        }

        @Override
        public CompletionStage<Void> discard(
                Object actor, ZLinkStandaloneActorRelocationStagingOwner.Request request) {
            return actors.discardRelocatedActor((ZLinkActorRuntime.PreparedTransferredActor) actor);
        }
    }

    private static final class AuthorityState {
        private final Map<String, ZLinkAuthoritySnapshot> rows = new ConcurrentHashMap<>();
        volatile Supplier<RuntimeException> failReadProgress;
        private ZLinkAggregatePrepareRequest prepared;
        private boolean progress;
        private String progressStoreVersion;

        void seedActorReady(
                String authorityKey,
                long objectGeneration,
                long authorityOwnerGeneration,
                String ownerId,
                long ownerLeaseGeneration,
                RoutingId nodeRid,
                long nodeGeneration,
                String currentSpotId,
                long currentSpotGeneration) {
            byte[] payload =
                    new ZLinkActorAuthorityPayloadCodec()
                            .encode(
                                    ZLinkActorAuthorityPayloadCodec.State.READY,
                                    ACTOR_TYPE,
                                    "actor",
                                    currentSpotId,
                                    currentSpotGeneration,
                                    1,
                                    ownerId,
                                    ownerLeaseGeneration,
                                    MESH,
                                    nodeRid,
                                    nodeGeneration);
            rows.put(
                    authorityKey,
                    authoritySnapshot(
                            "seed-1",
                            payload,
                            objectGeneration,
                            authorityOwnerGeneration,
                            ownerId,
                            ownerLeaseGeneration,
                            new ZLinkPlacementAllocation(
                                    ZLinkPlacementAllocationState.ACTIVE,
                                    ZLinkPlacementObjectKind.ACTOR,
                                    ACTOR_TYPE,
                                    new ZLinkMeshNodeDescriptorKey(MESH, nodeRid),
                                    nodeGeneration,
                                    new ZLinkPlacementCapacityBundle(1, 0, Optional.empty())),
                            Instant.now()));
        }

        ZLinkLocationRepository proxy() {
            return (ZLinkLocationRepository)
                    Proxy.newProxyInstance(
                            ZLinkLocationRepository.class.getClassLoader(),
                            new Class<?>[] {ZLinkLocationRepository.class},
                            (proxy, method, arguments) ->
                                    switch (method.getName()) {
                                        case "prepareAggregate" ->
                                                prepare(
                                                        (ZLinkAggregatePrepareRequest)
                                                                arguments[0]);
                                        case "commitAggregate" ->
                                                commit((ZLinkAggregateFence) arguments[0]);
                                        case "abortAggregate" ->
                                                CompletableFuture.completedFuture(
                                                        ZLinkAggregateAbortResult.ABORTED);
                                        case "read" ->
                                                CompletableFuture.completedFuture(
                                                        rows.getOrDefault(
                                                                                (String)
                                                                                        arguments[
                                                                                                0],
                                                                                null)
                                                                        == null
                                                                ? new ZLinkAuthorityMissing(
                                                                        Instant.now())
                                                                : rows.get((String) arguments[0]));
                                        case "readAggregateProgress" ->
                                                failReadProgress != null
                                                        ? CompletableFuture.failedFuture(
                                                                failReadProgress.get())
                                                        : readAggregateProgress(
                                                                (ZLinkAggregateFence) arguments[0]);
                                        case "removeAggregateProgress" ->
                                                removeAggregateProgress(
                                                        (ZLinkAggregateFence) arguments[0],
                                                        (String) arguments[1]);
                                        default ->
                                                throw new UnsupportedOperationException(
                                                        method.getName());
                                    });
        }

        private CompletionStage<ZLinkAggregatePrepareResult> prepare(
                ZLinkAggregatePrepareRequest request) {
            prepared = request;
            return CompletableFuture.completedFuture(
                    new ZLinkAggregatePrepared(
                            new ZLinkAggregateFence(
                                    request.aggregateId(), request.aggregateGeneration())));
        }

        private CompletionStage<ZLinkAggregateCommitResult> commit(ZLinkAggregateFence fence) {
            if (prepared == null
                    || !prepared.aggregateId().equals(fence.aggregateId())
                    || prepared.aggregateGeneration() != fence.aggregateGeneration()) {
                return CompletableFuture.completedFuture(ZLinkAggregateCommitResult.STALE);
            }
            for (var participant : prepared.participants()) {
                ZLinkAuthoritySnapshot current = rows.get(participant.authorityKey());
                rows.put(
                        participant.authorityKey(),
                        authoritySnapshot(
                                "version-2",
                                participant.authorityPayload(),
                                current == null ? 1 : current.objectGeneration(),
                                current == null ? 1 : current.authorityOwnerGeneration() + 1,
                                prepared.targetOwner().ownerId(),
                                prepared.targetOwner().leaseGeneration(),
                                new ZLinkPlacementAllocation(
                                        ZLinkPlacementAllocationState.ACTIVE,
                                        ZLinkPlacementObjectKind.ACTOR,
                                        ACTOR_TYPE,
                                        prepared.targetDescriptor(),
                                        prepared.targetDescriptorLifecycleGeneration(),
                                        prepared.capacityBundle()),
                                Optional.empty(),
                                Instant.now(),
                                participant.relocation() == null
                                        ? null
                                        : participant.relocation().phase("committed"),
                                0));
            }
            progress = true;
            progressStoreVersion = "aggregate-commit";
            return CompletableFuture.completedFuture(ZLinkAggregateCommitResult.COMMITTED);
        }

        private CompletionStage<Optional<ZLinkAggregateProgressSnapshot>> readAggregateProgress(
                ZLinkAggregateFence fence) {
            return CompletableFuture.completedFuture(
                    !progress
                            ? Optional.empty()
                            : Optional.of(
                                    new ZLinkAggregateProgressSnapshot(
                                            fence, progressStoreVersion, prepared)));
        }

        private CompletionStage<Boolean> removeAggregateProgress(
                ZLinkAggregateFence fence, String expectedStoreVersion) {
            if (!progress || !progressStoreVersion.equals(expectedStoreVersion)) {
                return CompletableFuture.completedFuture(false);
            }
            progress = false;
            progressStoreVersion = null;
            return CompletableFuture.completedFuture(true);
        }
    }

    public static final class RoomSpot
            implements systems.zlink.framework.spots.ZLinkSpot<ZLinkActor> {
        private final systems.zlink.framework.spots.ZLinkSpotContext context;

        public RoomSpot(systems.zlink.framework.spots.ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public systems.zlink.framework.spots.ZLinkSpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<systems.zlink.framework.spots.ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(
                    systems.zlink.framework.spots.ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class PlayerActor implements ZLinkActor {
        static volatile CompletableFuture<Void> firstCompletion = new CompletableFuture<>();
        static final List<systems.zlink.framework.actors.ZLinkActorJoinCompletion> completions =
                new CopyOnWriteArrayList<>();
        private final systems.zlink.framework.actors.ZLinkActorContext context;

        public PlayerActor(systems.zlink.framework.actors.ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public systems.zlink.framework.actors.ZLinkActorContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinCompleted(
                systems.zlink.framework.actors.ZLinkActorJoinCompletion completion) {
            completions.add(completion);
            firstCompletion.complete(null);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class PlayerActorFactory
            implements systems.zlink.framework.actors.ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(
                systems.zlink.framework.actors.ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new PlayerActor(context));
        }
    }

    public static final class NoopAdapter
            implements systems.zlink.framework.actors.ZLinkActorRelocationAdapter<PlayerActor> {
        @Override
        public CompletionStage<byte[]> capture(
                PlayerActor actor,
                systems.zlink.framework.actors.ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(new byte[] {7, 2, 6});
        }

        @Override
        public CompletionStage<Void> restore(
                PlayerActor actor,
                byte[] state,
                systems.zlink.framework.actors.ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(null);
        }
    }
}
