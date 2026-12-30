package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.runtime.spots.ZLinkUserSpotRetireTargetFixture.*;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.actors.ZLinkActorSpotRoutePackets;
import systems.zlink.framework.runtime.actors.ZLinkSessionRelocationPeerClient;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.PeerAuthorityFence;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.*;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.spots.ZLinkUserSpotAggregateStagingOwner.PreparedSpot;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkTargetEarlyAdmissionTest {
    private static final RoutingId SOURCE = RoutingId.from("source");
    private static final RoutingId TARGET = RoutingId.from("target");
    private static final RoutingId PEER = RoutingId.from("peer");
    private static final PeerAuthorityFence SOURCE_FENCE =
            new PeerAuthorityFence(SOURCE, 11, "source-owner", 12);
    private static final PeerAuthorityFence PEER_FENCE =
            new PeerAuthorityFence(PEER, 21, "peer-owner", 31);
    private static final RoutingId SESSION = RoutingId.from("session");
    private static final String ACTOR = "actor-a";
    private static final String SPOT = "room-a";
    private static final String ACTOR_KEY = ZLinkAuthorityKeyCodec.actor(ACTOR);
    private static final String SPOT_KEY = ZLinkAuthorityKeyCodec.spot(SPOT);

    @Test
    void localActorRequestsReplayInOrder() throws Exception {
        verifyActorRequestOrder(new PeerAuthorityFence(TARGET, 17, "target-owner", 23));
    }

    @Test
    void remoteActorRequestsReplayInOrder() throws Exception {
        verifyActorRequestOrder(new PeerAuthorityFence(PEER, 21, "peer-owner", 31));
    }

    private void verifyActorRequestOrder(PeerAuthorityFence source) throws Exception {
        var fixture = new Fixture();
        var first = fixture.actor(source, 1);
        var second = fixture.actor(source, 2);
        assertFalse(first.isDone());
        assertFalse(second.isDone());
        fixture.open();
        assertEquals(1, first.get(5, TimeUnit.SECONDS));
        assertEquals(2, second.get(5, TimeUnit.SECONDS));
        assertEquals(List.of("actor-1", "actor-2"), fixture.executed);
    }

    @Test
    void spotRequestsReplayInOrderAndRejectWrongGeneration() throws Exception {
        var fixture = new Fixture();
        var first = fixture.spot(6, 1);
        var second = fixture.spot(6, 2);
        var stale = fixture.spot(9, 3);
        assertFalse(first.isDone());
        assertFalse(second.isDone());
        var rejection = assertThrows(java.util.concurrent.CompletionException.class, stale::join);
        assertArrayEquals(
                new int[] {
                    RequestResult.CONFLICT.value(), FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE
                },
                ZLinkRequestFailureMapping.outgoing(rejection));
        fixture.open();
        assertEquals(1, first.get(5, TimeUnit.SECONDS));
        assertEquals(2, second.get(5, TimeUnit.SECONDS));
        assertEquals(List.of("spot-1", "spot-2"), fixture.executed);
    }

    @Test
    void pendingActorAuthorityCheckDoesNotBlockOtherObjectIngress() throws Exception {
        var fixture = new Fixture();
        fixture.blockedKey.set(ACTOR_KEY);
        var first = fixture.actor(new PeerAuthorityFence(TARGET, 17, "target-owner", 23), 1);
        try {
            fixture.readStarted.get(5, TimeUnit.SECONDS);
            var spot = fixture.spot(6, 1);
            assertTrue(fixture.spotRead.isDone());
            var second = fixture.actor(new PeerAuthorityFence(PEER, 21, "peer-owner", 31), 2);
            assertFalse(first.isDone());
            assertFalse(second.isDone());
            assertFalse(spot.isDone());
            var opening =
                    fixture.endpoint
                            .publish(
                                    fixture.request,
                                    fixture.endpoint.prepareCompletions(
                                            fixture.request, List.of(), Runnable::run))
                            .toCompletableFuture();
            opening.get(5, TimeUnit.SECONDS);
            assertEquals(List.of("spot-1"), fixture.executed);
            assertFalse(first.isDone());
            assertFalse(second.isDone());
            fixture.releaseRead.complete(null);
            fixture.backend.drainIngress();
            assertEquals(1, spot.get(5, TimeUnit.SECONDS));
            assertEquals(1, first.get(5, TimeUnit.SECONDS));
            assertEquals(2, second.get(5, TimeUnit.SECONDS));
            assertEquals(
                    List.of("actor-1", "actor-2"),
                    fixture.executed.stream().filter(value -> value.startsWith("actor-")).toList());
        } finally {
            fixture.releaseRead.complete(null);
        }
    }

    @Test
    void pendingSpotAuthorityCheckDoesNotBlockActorIngress() throws Exception {
        var fixture = new Fixture();
        fixture.blockedKey.set(SPOT_KEY);
        var spot = fixture.spot(6, 1);
        try {
            fixture.readStarted.get(5, TimeUnit.SECONDS);
            var actor = fixture.actor(new PeerAuthorityFence(PEER, 21, "peer-owner", 31), 1);
            assertTrue(fixture.actorRead.isDone());
            assertFalse(actor.isDone());
            assertFalse(spot.isDone());
            var opening =
                    fixture.endpoint
                            .publish(
                                    fixture.request,
                                    fixture.endpoint.prepareCompletions(
                                            fixture.request, List.of(), Runnable::run))
                            .toCompletableFuture();
            opening.get(5, TimeUnit.SECONDS);
            assertEquals(List.of("actor-1"), fixture.executed);
            assertFalse(spot.isDone());
            fixture.releaseRead.complete(null);
            fixture.backend.drainIngress();
            assertEquals(1, spot.get(5, TimeUnit.SECONDS));
            assertEquals(1, actor.get(5, TimeUnit.SECONDS));
        } finally {
            fixture.releaseRead.complete(null);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void relayedAndConfirmedWorkReplayWhileLaterIngressAwaitsConfirmation(
            boolean readAfterNormalization) throws Exception {
        var fixture = new Fixture(true, readAfterNormalization);
        fixture.endpoint
                .stageRelayedRecord(fixture.request, acceptedSpotRequest(SPOT, 0))
                .toCompletableFuture()
                .join();
        var first = fixture.spot(6, 1);
        var opening =
                fixture.endpoint
                        .publish(
                                fixture.request,
                                fixture.endpoint.prepareCompletions(
                                        fixture.request, List.of(), Runnable::run))
                        .toCompletableFuture();
        assertFalse(opening.isDone());
        var late = new ArrayList<CompletableFuture<Integer>>();
        try {
            for (int value = 2; value <= 5; value++) {
                if (value != 5) fixture.blockedKey.set(SPOT_KEY);
                late.add(fixture.spot(6, value));
            }
            fixture.ready.complete(null);
            fixture.firstAuthority.get(5, TimeUnit.SECONDS);
            assertEquals(List.of("relayed-spot", "spot-1"), fixture.executed);
            assertEquals(1, first.join());
            assertTrue(late.stream().noneMatch(CompletableFuture::isDone));
            assertNull(
                    assertInstanceOf(
                                    ZLinkAuthoritySnapshot.class,
                                    fixture.authority
                                            .proxy()
                                            .read(SPOT_KEY, () -> false)
                                            .toCompletableFuture()
                                            .join())
                            .relocation());

            fixture.releaseRead.complete(null);
            fixture.backend.drainIngress();
            opening.get(5, TimeUnit.SECONDS);
            for (int index = 0; index < late.size(); index++) {
                assertEquals(index + 2, late.get(index).get(5, TimeUnit.SECONDS));
            }
            assertEquals(
                    List.of("relayed-spot", "spot-1", "spot-2", "spot-3", "spot-4", "spot-5"),
                    fixture.executed);
        } finally {
            fixture.releaseRead.complete(null);
            fixture.backend.drainIngress();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void confirmationReadsAuthorityAndUsesLocalLease(boolean leaseValid) throws Exception {
        var fixture = new Fixture();
        fixture.ownerLeaseValid.set(leaseValid);
        var before = fixture.authority.storeReads();
        var reply = fixture.spot(6, 1);
        var after = fixture.authority.storeReads();
        assertEquals(
                List.of(1, 0, 0),
                List.of(
                        after.get(0) - before.get(0),
                        after.get(1) - before.get(1),
                        after.get(2) - before.get(2)),
                "authority, aggregate progress, owner lease Store reads");
        if (leaseValid) {
            fixture.open();
            assertEquals(1, reply.get(5, TimeUnit.SECONDS));
        } else {
            var rejection =
                    assertThrows(java.util.concurrent.CompletionException.class, reply::join);
            assertArrayEquals(
                    new int[] {
                        RequestResult.CONFLICT.value(),
                        FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE
                    },
                    ZLinkRequestFailureMapping.outgoing(rejection));
            var openFailure =
                    assertThrows(java.util.concurrent.ExecutionException.class, fixture::open);
            assertInstanceOf(
                    java.util.concurrent.CancellationException.class, openFailure.getCause());
            assertTrue(fixture.executed.isEmpty());
        }
    }

    @Test
    void sendAndRelayedMessageWithTheCommittedGenerationWaitForThePublication() throws Exception {
        var fixture = new Fixture();
        assertTrue(fixture.offerSpot(SOURCE_FENCE, false, 1, 6, 1, new CompletableFuture<>()));
        assertTrue(
                fixture.offerActor(SOURCE_FENCE, false, 1, 8, null, 1, new CompletableFuture<>()));
        var relayedSpot = new CompletableFuture<Integer>();
        assertTrue(fixture.offerSpot(SOURCE_FENCE, true, 1, 6, 2, relayedSpot));
        var relayedActor = new CompletableFuture<Integer>();
        assertTrue(fixture.offerActor(SOURCE_FENCE, true, 1, 8, null, 2, relayedActor));
        assertEquals(List.of(), fixture.executed);
        fixture.open();
        assertEquals(2, relayedSpot.get(5, TimeUnit.SECONDS));
        assertEquals(2, relayedActor.get(5, TimeUnit.SECONDS));
        assertEquals(
                List.of("spot-1", "spot-2"),
                fixture.executed.stream().filter(value -> value.startsWith("spot-")).toList());
        assertEquals(
                List.of("actor-1", "actor-2"),
                fixture.executed.stream().filter(value -> value.startsWith("actor-")).toList());
    }

    @Test
    void messageThatWaitedForTheCommitIsQueuedWithTheCommittedGeneration() throws Exception {
        var fixture = new Fixture();
        assertTrue(fixture.offerSpot(SOURCE_FENCE, true, 1, 5, 1, new CompletableFuture<>()));
        assertTrue(
                fixture.offerActor(SOURCE_FENCE, true, 1, 7, null, 1, new CompletableFuture<>()));
        fixture.open();
        assertEquals(List.of(6L, 8L), fixture.backend.queuedOwnerGenerations());
    }

    @Test
    void onlyTheBindingThatMovesWithTheActorIsHeld() throws Exception {
        var fixture = new Fixture(true);
        var reply = new CompletableFuture<Integer>();
        assertTrue(
                fixture.offerActor(
                        SOURCE_FENCE, true, 1, 8, new BoundSessionTail(SESSION, 9, 1), 1, reply));
        for (var other :
                List.of(
                        new BoundSessionTail(SESSION, 10, 2),
                        new BoundSessionTail(RoutingId.from("other-session"), 9, 2))) {
            assertFalse(
                    fixture.offerActor(
                            SOURCE_FENCE, true, 1, 8, other, 2, new CompletableFuture<>()));
        }
        var tail = new BoundSessionTail(SESSION, 9, 2);
        for (var other :
                List.of(
                        new PeerAuthorityFence(SOURCE, 21, "peer-owner", 31),
                        new PeerAuthorityFence(PEER, 22, "peer-owner", 31))) {
            assertFalse(
                    fixture.offerActor(other, true, 0, 8, tail, 3, new CompletableFuture<>()),
                    "only the Session owner sends the first hop");
        }
        var direct = new CompletableFuture<Integer>();
        assertTrue(fixture.offerActor(PEER_FENCE, true, 0, 8, tail, 4, direct));
        fixture.open();
        assertEquals(1, reply.get(5, TimeUnit.SECONDS));
        assertEquals(4, direct.get(5, TimeUnit.SECONDS));
        assertEquals(List.of("actor-1", "actor-4"), fixture.executed);
    }

    @Test
    void abortedRelocationRefusesTheMessagesItHeld() throws Exception {
        var fixture = new Fixture();
        fixture.blockedKey.set(SPOT_KEY);
        var held =
                List.of(
                        new CompletableFuture<Integer>(),
                        new CompletableFuture<Integer>(),
                        new CompletableFuture<Integer>());
        assertTrue(fixture.offerSpot(SOURCE_FENCE, true, 1, 5, 1, held.get(0)));
        assertTrue(fixture.offerSpot(SOURCE_FENCE, true, 1, 6, 2, held.get(1)));
        assertTrue(fixture.offerActor(SOURCE_FENCE, true, 1, 7, null, 3, held.get(2)));
        fixture.endpoint.abort(fixture.request).toCompletableFuture().get(5, TimeUnit.SECONDS);
        fixture.releaseRead.complete(null);
        fixture.backend.drainIngress();
        for (var reply : held) {
            assertThrows(
                    java.util.concurrent.ExecutionException.class,
                    () -> reply.get(5, TimeUnit.SECONDS));
        }
        assertEquals(List.of(), fixture.executed);
        assertEquals(5, fixture.current(SOURCE_FENCE, false, SPOT, 3, 5));
    }

    @Test
    void onlyTheOriginOfTheMoveMaySendItsEarlierGeneration() throws Exception {
        var fixture = new Fixture();
        assertEquals(5, fixture.current(SOURCE_FENCE, false, SPOT, 3, 5), "before the commit");
        fixture.open();
        assertEquals(6, fixture.current(SOURCE_FENCE, false, SPOT, 3, 5));
        assertEquals(8, fixture.current(SOURCE_FENCE, true, ACTOR, 4, 7));

        assertEquals(
                5,
                fixture.current(
                        new PeerAuthorityFence(PEER, 11, "source-owner", 12), false, SPOT, 3, 5),
                "another node");
        assertEquals(
                5,
                fixture.current(
                        new PeerAuthorityFence(SOURCE, 13, "source-owner", 12), false, SPOT, 3, 5),
                "the origin after a restart");
        assertEquals(4, fixture.current(SOURCE_FENCE, false, SPOT, 3, 4), "an older generation");
        assertEquals(5, fixture.current(SOURCE_FENCE, false, SPOT, 2, 5), "another object");
        assertEquals(7, fixture.current(SOURCE_FENCE, false, ACTOR, 4, 7), "another kind");

        fixture.endpoint.objectEnded(false, SPOT, 3);
        assertEquals(5, fixture.current(SOURCE_FENCE, false, SPOT, 3, 5), "the object ended");
        assertEquals(8, fixture.current(SOURCE_FENCE, true, ACTOR, 4, 7));
        fixture.endpoint.messageFollowEnded(UUID.randomUUID());
        assertEquals(8, fixture.current(SOURCE_FENCE, true, ACTOR, 4, 7));
        fixture.endpoint.messageFollowEnded(fixture.request.fence().aggregateId());
        assertEquals(7, fixture.current(SOURCE_FENCE, true, ACTOR, 4, 7), "the follow ended");
    }

    static void replayFollowedDisconnect(
            byte[] identity, Runnable beforePublication, java.util.function.Consumer<byte[]> replay)
            throws Exception {
        var fixture = new Fixture(true);
        var reply = new CompletableFuture<Void>();
        var packet = ZLinkActorSpotRoutePackets.SESSION_DISCONNECTED_PACKET_NAME;
        var header = new ZLinkStreamHeader(packet, Map.of(), Optional.of(17L));
        fixture.onReplay =
                record -> {
                    assertEquals(packet, record.header().name());
                    replay.accept(record.payload());
                };
        assertTrue(
                fixture.endpoint.handleActor(
                        SOURCE_FENCE,
                        new ActorMessage(
                                true,
                                17L,
                                1,
                                17,
                                1,
                                null,
                                new ActorRouteFence(
                                        new ZLinkBackendActorRef(TARGET, ACTOR, 4), 17, 7, 23)),
                        () ->
                                ZLinkAcceptedJournalTestRecords.actorMultipart(
                                        ACTOR, header, identity),
                        List.of(),
                        null,
                        parts -> {
                            try (var part = parts.getFirst()) {
                                assertTrue(
                                        ZLinkStreamFrameCodec.tryDecode(part.toByteArray())
                                                .isPresent());
                                assertTrue(reply.complete(null));
                            }
                        },
                        reply::completeExceptionally));
        assertFalse(reply.isDone());
        beforePublication.run();
        fixture.open();
        reply.get(5, TimeUnit.SECONDS);
        assertEquals(1, fixture.executed.size());
    }

    private static final class Fixture {
        java.util.function.Consumer<ZLinkActorAcceptedJournal.Record> onReplay;
        final AuthorityState authority = new AuthorityState();
        final List<String> executed = new ArrayList<>();
        final AtomicReference<String> blockedKey = new AtomicReference<>();
        final CompletableFuture<Void> readStarted = new CompletableFuture<>();
        final CompletableFuture<Void> releaseRead = new CompletableFuture<>();
        final CompletableFuture<Void> firstAuthority;
        final AtomicBoolean committed = new AtomicBoolean();
        final AtomicBoolean ownerLeaseValid = new AtomicBoolean(true);
        final CompletableFuture<Void> spotRead = new CompletableFuture<>();
        final CompletableFuture<Void> actorRead = new CompletableFuture<>();
        final ZLinkUserSpotRetireTargetEndpoint endpoint;
        final ZLinkSpotRetireControl.StageRequest request;

        final CompletableFuture<Void> ready = new CompletableFuture<>();
        final FakeStagingBackend backend;

        Fixture() {
            this(false, false);
        }

        Fixture(boolean boundSession) {
            this(false, false, boundSession);
        }

        Fixture(boolean delayReady, boolean readAfterNormalization) {
            this(delayReady, readAfterNormalization, false);
        }

        private Fixture(boolean delayReady, boolean readAfterNormalization, boolean boundSession) {
            if (!delayReady) ready.complete(null);
            var store =
                    authority.proxy(
                            (key, value) -> {
                                if (key.equals(blockedKey.get())) {
                                    blockedKey.set(null);
                                    readStarted.complete(null);
                                    return releaseRead.thenCompose(
                                            ignored ->
                                                    readAfterNormalization
                                                            ? authority
                                                                    .proxy()
                                                                    .read(key, () -> false)
                                                            : CompletableFuture.completedFuture(
                                                                    value));
                                }
                                if (key.equals(SPOT_KEY) && committed.get())
                                    spotRead.complete(null);
                                if (key.equals(ACTOR_KEY) && committed.get()) {
                                    actorRead.complete(null);
                                }
                                return CompletableFuture.completedFuture(value);
                            });
            var coordinator =
                    new ZLinkAggregateRelocationCoordinator(
                            store,
                            owner ->
                                    ownerLeaseValid.get()
                                            && owner.equals(
                                                    new ZLinkLocationOwnerToken(
                                                            "target-owner", 23)));
            var participants =
                    List.of(
                            new ZLinkSpotRetireControl.ParticipantFence(
                                    ACTOR_KEY, 1, ACTOR, "player", false, 4, 7),
                            new ZLinkSpotRetireControl.ParticipantFence(
                                    SPOT_KEY, 2, SPOT, "room", false, 3, 5));
            var id = UUID.randomUUID();
            var envelope =
                    new ZLinkUserSpotAggregateStagingOwner.Request(
                            TestSpot.class,
                            "room",
                            SPOT,
                            3,
                            new byte[0],
                            false,
                            new byte[0],
                            List.of(
                                    new ZLinkUserSpotAggregateStagingOwner.ActorParticipant(
                                            ACTOR,
                                            "player",
                                            new byte[0],
                                            false,
                                            new ZLinkBackendActorRef(TARGET, ACTOR, 4))),
                            Map.of());
            byte[] root =
                    ZLinkCanonicalUserSpotRelocationEnvelope.encode(
                            envelope, id, 5, 1, participants);
            var storeRequest =
                    new ZLinkAggregateRelocationCoordinator.Request(
                            id,
                            1,
                            1,
                            participants.stream()
                                    .map(
                                            participant ->
                                                    new ZLinkAggregateRelocationCoordinator
                                                            .Participant(
                                                            participant.authorityKey(),
                                                            participant.objectId().equals(ACTOR)
                                                                    ? ZLinkPlacementObjectKind.ACTOR
                                                                    : ZLinkPlacementObjectKind
                                                                            .USER_SPOT,
                                                            participant.objectGeneration(),
                                                            participant
                                                                    .sourceAuthorityOwnerGeneration(),
                                                            "version-1",
                                                            ZLinkAuthorityGenerationTransition
                                                                    .NEW_OWNER,
                                                            sourceAuthority(
                                                                    participant.objectId(), SOURCE),
                                                            "[]".getBytes(StandardCharsets.UTF_8)))
                                    .toList(),
                            ZLinkRelocationStreamFixture.receive(root),
                            new ZLinkMeshNodeDescriptorKey("mesh", TARGET),
                            17,
                            new ZLinkPlacementCapacityBundle(
                                    1,
                                    1,
                                    Optional.of(
                                            new ZLinkSpotTypeCapacityDelta(
                                                    ZLinkPlacementObjectKind.USER_SPOT,
                                                    "room",
                                                    1))),
                            new ZLinkLocationOwnerToken("target-owner", 23),
                            "version-1");
            authority.seed(storeRequest);
            var prepared =
                    coordinator.prepare(storeRequest, () -> false).toCompletableFuture().join();
            backend =
                    new FakeStagingBackend(ZLinkExecutionLanePolicy.spot()) {
                        @Override
                        public java.util.concurrent.CompletionStage<Void> completeRelocationReady(
                                PreparedSpot spot) {
                            return ready;
                        }

                        @Override
                        public java.util.concurrent.CompletionStage<Optional<byte[]>> replayActor(
                                PreparedSpot spot,
                                Object actor,
                                ZLinkActorAcceptedJournal.Record record) {
                            if (onReplay != null) onReplay.accept(record);
                            byte[] payload = record.payload();
                            executed.add("actor-" + payload[0]);
                            return CompletableFuture.completedFuture(Optional.of(payload));
                        }

                        @Override
                        public java.util.concurrent.CompletionStage<List<byte[]>> replaySpot(
                                PreparedSpot spot, ZLinkSpotAcceptedJournal.Record record) {
                            byte[] payload = record.parts().getLast();
                            executed.add("spot-" + payload[0]);
                            return CompletableFuture.completedFuture(List.of(payload));
                        }
                    };
            endpoint =
                    new ZLinkUserSpotRetireTargetEndpoint(
                            TARGET,
                            17,
                            coordinator,
                            new ZLinkUserSpotAggregateStagingOwner(backend),
                            ignored -> TestSpot.class,
                            (lane, record) -> {
                                executed.add("relayed-" + lane);
                                return CompletableFuture.completedFuture(null);
                            },
                            boundSession ? sessionRoutes() : null,
                            Duration.ofSeconds(1),
                            (preparedAuthority, cancellation) ->
                                    coordinator.normalizePublished(preparedAuthority, cancellation),
                            null,
                            null,
                            store,
                            null);
            request =
                    new ZLinkSpotRetireControl.StageRequest(
                            new ZLinkSpotRetireControl.Fence(id, 1),
                            SOURCE,
                            11,
                            "source-owner",
                            12,
                            TARGET,
                            17,
                            "target-owner",
                            23,
                            "mesh",
                            SPOT,
                            "room",
                            false,
                            false,
                            ZLinkRelocationStreamFixture.receive(root),
                            participants,
                            boundSession
                                    ? List.of(
                                            new ZLinkSpotRetireControl.SessionRouteFence(
                                                    ACTOR,
                                                    4,
                                                    7,
                                                    "version-1",
                                                    PEER,
                                                    21,
                                                    "peer-owner",
                                                    31,
                                                    SESSION,
                                                    9))
                                    : List.of());
            var publication =
                    new CompletableFuture<ZLinkAggregateRelocationCoordinator.Published>();
            endpoint.stage(
                            request,
                            new ZLinkAggregateRelocationCoordinator.TargetIngressAuthority(
                                    () -> prepared, () -> publication.getNow(null)))
                    .toCompletableFuture()
                    .join();
            firstAuthority = prepared.firstAuthority();
            publication.complete(
                    coordinator
                            .commit(prepared, List.of(), () -> false)
                            .toCompletableFuture()
                            .join());
            committed.set(true);
        }

        CompletableFuture<Integer> actor(PeerAuthorityFence source, int value) {
            var result = new CompletableFuture<Integer>();
            if (!offerActor(source, true, 0, 8, null, value, result))
                result.completeExceptionally(new AssertionError("Actor ingress rejected"));
            return result;
        }

        boolean offerActor(
                PeerAuthorityFence source,
                boolean request,
                int hop,
                long generation,
                BoundSessionTail session,
                int value,
                CompletableFuture<Integer> result) {
            return endpoint.handleActor(
                    source,
                    new ActorMessage(
                            request,
                            request ? (long) value : null,
                            1,
                            1,
                            hop,
                            null,
                            new ActorRouteFence(
                                    new ZLinkBackendActorRef(TARGET, ACTOR, 4), 17, generation, 23),
                            session),
                    () ->
                            ZLinkAcceptedJournalTestRecords.actor(
                                    ACTOR,
                                    request ? value : 0,
                                    "probe",
                                    Map.of(),
                                    new byte[] {(byte) value}),
                    List.of(),
                    null,
                    parts -> completeActor(result, parts),
                    result::completeExceptionally);
        }

        CompletableFuture<Integer> spot(long generation, int value) {
            var result = new CompletableFuture<Integer>();
            if (!offerSpot(PEER_FENCE, true, 0, generation, value, result))
                result.completeExceptionally(new AssertionError("Spot ingress rejected"));
            return result;
        }

        boolean offerSpot(
                PeerAuthorityFence source,
                boolean request,
                int hop,
                long generation,
                int value,
                CompletableFuture<Integer> result) {
            return endpoint.handleSpot(
                    source,
                    new SpotMessage(
                            request,
                            request ? (long) value : null,
                            1,
                            1,
                            hop,
                            "source-spot",
                            new SpotRouteFence(SPOT, 3, TARGET, 17, generation, 23)),
                    MetadataFrame.getDefaultInstance(),
                    () -> acceptedSpotRequest(SPOT, value),
                    0,
                    List.of(),
                    null,
                    parts -> complete(result, parts),
                    result::completeExceptionally);
        }

        /** Accepts the route switch the endpoint sends to the Session owner. */
        private static ZLinkSessionRelocationPeerClient sessionRoutes() {
            return new ZLinkSessionRelocationPeerClient(
                    (ZLinkInternalMeshNode)
                            Proxy.newProxyInstance(
                                    ZLinkInternalMeshNode.class.getClassLoader(),
                                    new Class<?>[] {ZLinkInternalMeshNode.class},
                                    (proxy, method, arguments) -> {
                                        assertEquals(
                                                "sendSessionRelocationRoute", method.getName());
                                        assertEquals(PEER, arguments[0]);
                                        return CompletableFuture.completedFuture(null);
                                    }));
        }

        long current(
                PeerAuthorityFence source,
                boolean actor,
                String objectId,
                long objectGeneration,
                long generation) {
            return endpoint.currentOwnerGeneration(
                    source, actor, objectId, objectGeneration, generation);
        }

        void open() throws Exception {
            endpoint.publish(
                            request, endpoint.prepareCompletions(request, List.of(), Runnable::run))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
        }

        /** The caller of an Actor request reads its reply from a STREAM frame. */
        private static void completeActor(CompletableFuture<Integer> result, List<Message> parts) {
            try (var part = parts.getFirst()) {
                result.complete(
                        (int)
                                ZLinkStreamFrameCodec.tryDecode(part.toByteArray())
                                        .orElseThrow()
                                        .body()[0]);
            } catch (RuntimeException invalidFrame) {
                result.completeExceptionally(invalidFrame);
            }
        }

        private static void complete(CompletableFuture<Integer> result, List<Message> parts) {
            try (var part = parts.getFirst()) {
                result.complete((int) part.dataBuffer().get(0));
            }
        }
    }
}
