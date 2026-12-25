package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationEnvelopeCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.spots.ZLinkRelocationSettlementFixture.Fixture;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

/** A target rejects a record it cannot run before its commit, so the source keeps the unit. */
final class ZLinkRelocationRecordAdmissionTest {
    private static final RoutingId SOURCE = RoutingId.from("source-node");
    private static final RoutingId TARGET = RoutingId.from("target-node");
    private static final String SPOT = "room-a";
    private static final String ACTOR = "actor-a";
    private static final long ACTOR_PARTICIPANT = 1;
    private static final long SPOT_PARTICIPANT = 2;
    private static final long WAIT_SECONDS = 3;

    private enum Rejected {
        UNSUPPORTED_KIND,
        ACTOR_PUBLISH,
        UNDECODABLE
    }

    @ParameterizedTest
    @EnumSource(Rejected.class)
    void savedRecordOfASpotUnitIsRejectedBeforeTheTargetPreparesAnything(Rejected rejected) {
        var saved =
                switch (rejected) {
                    case UNSUPPORTED_KIND ->
                            new Saved(
                                    SPOT_PARTICIPANT,
                                    ZLinkAcceptedJournalTestRecords.unsupported());
                    case ACTOR_PUBLISH -> new Saved(ACTOR_PARTICIPANT, publish());
                    case UNDECODABLE ->
                            new Saved(
                                    SPOT_PARTICIPANT,
                                    ZLinkAcceptedJournalTestRecords.undecodable(publish()));
                };

        assertStageRejected(ZLinkPlacementObjectKind.USER_SPOT, List.of(actor(), spot()), saved);
    }

    @ParameterizedTest
    @EnumSource(Rejected.class)
    void savedRecordOfAnActorUnitIsRejectedBeforeTheTargetPreparesAnything(Rejected rejected) {
        assertStageRejected(
                ZLinkPlacementObjectKind.ACTOR,
                List.of(actor()),
                new Saved(ACTOR_PARTICIPANT, actorUnitRecord(rejected, ACTOR)));
    }

    /** The stage failure above ends here: a FAILED reply, no commit and an unchanged owner. */
    @Test
    void rejectedSavedWorkRepliesFailedAndNeverCommits() {
        var fixture = new Fixture();
        fixture.endpoint.stageCompletion =
                CompletableFuture.failedFuture(
                        new IllegalArgumentException("saved work cannot run on the target"));

        assertThrows(CompletionException.class, () -> fixture.startStage().join());

        assertEquals(1, fixture.failedReplies.get());
        assertEquals(0, fixture.commits.get());
        assertEquals(0, fixture.endpoint.published.get());
        assertEquals(fixture.sourceOwner.ownerId(), fixture.authority().ownerId());
    }

    @ParameterizedTest
    @EnumSource(Rejected.class)
    void relayedRecordIsRejectedWithTheCutoverAndTheSourceStaysOwner(Rejected rejected)
            throws Exception {
        var fixture = new Fixture();
        fixture.endpoint.checkRelayed.set(true);
        String actorId = fixture.request.participants().getFirst().objectId();
        fixture.stageAndRelay(message(actorId), actorUnitRecord(rejected, actorId));

        var failure = assertThrows(CompletionException.class, fixture::publish);
        assertEquals(
                "canonical relocation cutover boundary cannot run",
                failure.getCause().getMessage());
        assertEquals(0, fixture.commits.get(), "the target must not submit its commit CAS");
        assertEquals(List.of(), fixture.endpoint.relayed());
        assertEquals(0, fixture.endpoint.published.get());

        assertEquals(
                ZLinkRelocationTransitionClient.Settlement.SOURCE_PRESERVED,
                fixture.source
                        .settle(fixture.targetRid, fixture.request.fence(), Instant.now())
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS));
        assertEquals(fixture.sourceOwner.ownerId(), fixture.authority().ownerId());
        fixture.cutoverWarning.get().run();
        fixture.endpoint.abortedEvent.get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertEquals(0, fixture.commits.get());
    }

    @Test
    void relayedRecordsRunOnTheLaneTheirUnitOwns() {
        var spotUnit = unit(ZLinkPlacementObjectKind.USER_SPOT, SPOT);
        var actorUnit = unit(ZLinkPlacementObjectKind.ACTOR, ACTOR);

        assertDoesNotThrow(
                () -> {
                    requireRelayReplayable(spotUnit, publish());
                    requireRelayReplayable(spotUnit, message(ACTOR));
                    requireRelayReplayable(actorUnit, message(ACTOR));
                });
        for (WireRecord record :
                List.of(
                        ZLinkAcceptedJournalTestRecords.unsupported(),
                        ZLinkAcceptedJournalTestRecords.undecodable(publish()))) {
            assertThrows(
                    IllegalArgumentException.class, () -> requireRelayReplayable(spotUnit, record));
        }
        for (WireRecord record : List.of(publish(), message("another-actor"))) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> requireRelayReplayable(actorUnit, record));
        }
    }

    private static void requireRelayReplayable(
            ZLinkCanonicalRelocationProtocol.ObjectFence unit, WireRecord record) {
        ZLinkAcceptedJournalReplayer.requireRelayReplayable(unit, record);
    }

    private static WireRecord actorUnitRecord(Rejected rejected, String actorId) {
        return switch (rejected) {
            case UNSUPPORTED_KIND -> ZLinkAcceptedJournalTestRecords.unsupported();
            case ACTOR_PUBLISH -> publish();
            case UNDECODABLE ->
                    ZLinkAcceptedJournalTestRecords.undecodable(
                            ZLinkAcceptedJournalTestRecords.actorMultipart(
                                    actorId,
                                    new ZLinkStreamHeader(
                                            ZLinkStreamMessageKind.SEND,
                                            ZLinkStreamCodec.JSON,
                                            EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                            Optional.empty(),
                                            "message",
                                            Map.of()),
                                    new byte[] {1}));
        };
    }

    private static WireRecord message(String actorId) {
        return ZLinkAcceptedJournalTestRecords.actor(
                actorId, 0, "message", Map.of(), new byte[] {1});
    }

    private static WireRecord publish() {
        try (Message payload = Message.from("payload")) {
            return ZLinkAcceptedJournalTestRecords.publish("events", "orders", List.of(payload));
        }
    }

    private static ZLinkSpotRetireControl.ParticipantFence actor() {
        return new ZLinkSpotRetireControl.ParticipantFence(
                ZLinkAuthorityKeyCodec.actor(ACTOR),
                ZLinkPlacementObjectKind.ACTOR.value(),
                ACTOR,
                "player",
                false,
                4,
                7);
    }

    private static ZLinkSpotRetireControl.ParticipantFence spot() {
        return new ZLinkSpotRetireControl.ParticipantFence(
                ZLinkAuthorityKeyCodec.spot(SPOT),
                ZLinkPlacementObjectKind.USER_SPOT.value(),
                SPOT,
                "room",
                false,
                3,
                5);
    }

    private static ZLinkCanonicalRelocationProtocol.ObjectFence unit(
            ZLinkPlacementObjectKind kind, String objectId) {
        return kind == ZLinkPlacementObjectKind.ACTOR
                ? new ZLinkCanonicalRelocationProtocol.ObjectFence(kind, objectId, "", 4, 7)
                : new ZLinkCanonicalRelocationProtocol.ObjectFence(kind, objectId, "", 3, 5);
    }

    private record Saved(long participantId, WireRecord record) {}

    private static void assertStageRejected(
            ZLinkPlacementObjectKind kind,
            List<ZLinkSpotRetireControl.ParticipantFence> participants,
            Saved saved) {
        var relocationId = UUID.randomUUID();
        var request =
                new ZLinkSpotRetireControl.StageRequest(
                        new ZLinkSpotRetireControl.Fence(relocationId, 1),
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
                        kind == ZLinkPlacementObjectKind.ACTOR ? "player" : "room",
                        false,
                        false,
                        ZLinkRelocationStreamFixture.receive(
                                stream(relocationId, kind, participants.size(), saved)),
                        participants,
                        List.of());
        var endpoint =
                new ZLinkUserSpotRetireTargetEndpoint(
                        TARGET,
                        17,
                        new ZLinkAggregateRelocationCoordinator(
                                new ZLinkUserSpotRetireTargetFixture.AuthorityState().proxy(),
                                ignored -> true),
                        new ZLinkUserSpotAggregateStagingOwner(
                                untouched(ZLinkUserSpotAggregateStagingOwner.StagingBackend.class)),
                        ignored -> ZLinkUserSpotRetireTargetFixture.TestSpot.class,
                        (lane, record) -> CompletableFuture.failedFuture(new AssertionError()),
                        null,
                        Duration.ofSeconds(1),
                        (ignored, cancellation) -> CompletableFuture.completedFuture(null),
                        null,
                        null,
                        null,
                        new ZLinkStandaloneActorRelocationStagingOwner(
                                untouched(
                                        ZLinkStandaloneActorRelocationStagingOwner.Backend.class)));

        assertThrows(IllegalArgumentException.class, () -> endpoint.stage(request));
    }

    private static byte[] stream(
            UUID relocationId, ZLinkPlacementObjectKind kind, int participants, Saved saved) {
        try {
            var writer =
                    new ZLinkServiceRelocationEnvelopeCodec.Writer(
                            ZLinkCanonicalRelocationProtocol.generatedId(relocationId),
                            ZLinkCanonicalRelocationProtocol.generatedObject(
                                    unit(
                                            kind,
                                            kind == ZLinkPlacementObjectKind.ACTOR ? ACTOR : SPOT)),
                            1);
            for (int participant = 1; participant <= participants; participant++) {
                writer.writeApplicationState(participant, false, null);
            }
            writer.writeSavedWork(saved.participantId(), 1, saved.record());
            return writer.finish();
        } catch (java.io.IOException failure) {
            throw new AssertionError(failure);
        }
    }

    private static <T> T untouched(Class<T> backend) {
        return backend.cast(
                Proxy.newProxyInstance(
                        backend.getClassLoader(),
                        new Class<?>[] {backend},
                        (proxy, method, arguments) -> {
                            throw new AssertionError(
                                    "a rejected relocation must not reach " + method.getName());
                        }));
    }
}
