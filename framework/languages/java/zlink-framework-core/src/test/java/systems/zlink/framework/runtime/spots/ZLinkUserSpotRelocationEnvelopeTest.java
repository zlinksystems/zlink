package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.service.ZLinkRelocationStreamFixture;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.file.Files;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

final class ZLinkUserSpotRelocationEnvelopeTest {
    @Test
    void canonicalEnvelopeRoundTripsParticipantsTimersAndJournal() {
        RoutingId source = RoutingId.from("source-node");
        RoutingId target = RoutingId.from("target-node");
        LinkedHashMap<String, List<ZLinkSerialExecutionQueue.QueuedRecord>> journal =
                new LinkedHashMap<>();
        journal.put(
                "spot",
                List.of(
                        new ZLinkSerialExecutionQueue.QueuedRecord(
                                3,
                                ZLinkAcceptedJournalTestRecords.spot(
                                        "source", "room-a", 0, "first", Map.of(), new byte[] {3})),
                        new ZLinkSerialExecutionQueue.QueuedRecord(
                                4,
                                ZLinkAcceptedJournalTestRecords.spot(
                                        "source",
                                        "room-a",
                                        0,
                                        "second",
                                        Map.of(),
                                        new byte[] {4}))));
        journal.put(
                "actor:actor-a",
                List.of(
                        new ZLinkSerialExecutionQueue.QueuedRecord(
                                7,
                                ZLinkAcceptedJournalTestRecords.actor(
                                        "actor-a", 0, "actor", Map.of(), new byte[] {7}))));
        byte[] timerEnvelope =
                ZLinkSpotTimerRelocationEnvelope.encodeCanonical(
                        List.of(
                                new ZLinkSpotTimerRelocationEnvelope.CanonicalTimer(
                                        "heartbeat",
                                        TestSpot.class.getName(),
                                        1000,
                                        ServiceWireV1.TimerOverrunPolicyKind
                                                .TIMER_OVERRUN_POLICY_KIND_SKIP_LATE_TICKS,
                                        1,
                                        true,
                                        5,
                                        6,
                                        1_700_000_000_000L,
                                        null)));
        byte[] actorTimerEnvelope =
                ZLinkSpotTimerRelocationEnvelope.encodeCanonical(
                        List.of(
                                new ZLinkSpotTimerRelocationEnvelope.CanonicalTimer(
                                        "actor-heartbeat",
                                        TestSpot.class.getName(),
                                        250,
                                        ServiceWireV1.TimerOverrunPolicyKind
                                                .TIMER_OVERRUN_POLICY_KIND_CATCH_UP_BOUNDED,
                                        3,
                                        false,
                                        8,
                                        9,
                                        1_700_000_000_250L,
                                        new ZLinkSpotTimerRelocationEnvelope.CanonicalPending(
                                                10, 11, 1_700_000_000_200L, 2))));
        var request =
                new ZLinkUserSpotAggregateStagingOwner.Request(
                        TestSpot.class,
                        "room",
                        "room-a",
                        5,
                        new byte[] {1, 2},
                        true,
                        timerEnvelope,
                        List.of(
                                new ZLinkUserSpotAggregateStagingOwner.ActorParticipant(
                                        "actor-a",
                                        "player",
                                        new byte[] {6},
                                        true,
                                        new ZLinkBackendActorRef(source, "actor-a", 11),
                                        actorTimerEnvelope)),
                        journal);

        UUID relocationId = UUID.randomUUID();
        var participants =
                List.of(
                        new ZLinkSpotRetireControl.ParticipantFence(
                                "actor/actor-a", 1, "actor-a", "player", true, 11, 4),
                        new ZLinkSpotRetireControl.ParticipantFence(
                                "spot/room-a", 2, "room-a", "room", true, 5, 9));
        var stage = stage(relocationId, source, target, participants, true);
        byte[] encoded =
                ZLinkCanonicalUserSpotRelocationEnvelope.encode(
                        request, relocationId, 9, 9, participants);
        var root = ZLinkRelocationStreamFixture.decode(encoded);
        var decoded =
                ZLinkCanonicalUserSpotRelocationEnvelope.decode(
                        root,
                        target,
                        (kind, stableType) -> stableType.equals("room") ? TestSpot.class : null,
                        stage);

        assertEquals("room-a", decoded.spotId());
        assertEquals(9, root.applicationVersion());
        assertEquals(5, decoded.objectGeneration());
        assertArrayEquals(new byte[] {1, 2}, decoded.spotState());
        assertEquals(
                "heartbeat",
                ZLinkSpotTimerRelocationEnvelope.canonicalize(decoded.timerEnvelope())
                        .getFirst()
                        .name());
        assertEquals(target, decoded.actors().getFirst().preparedActorRef().nodeRid());
        assertEquals(11, decoded.actors().getFirst().preparedActorRef().generation());
        var actorTimer =
                ZLinkSpotTimerRelocationEnvelope.canonicalize(
                                decoded.actors().getFirst().timerEnvelope())
                        .getFirst();
        assertEquals("actor-heartbeat", actorTimer.name());
        assertEquals(10, actorTimer.pending().deliveryIndex());
        assertEquals(7, decoded.acceptedJournal().get("actor:actor-a").getFirst().sequence());
    }

    /**
     * Golden A (canonical-wire-regressions-v2): the PREPARE (command 40) Java sends carries the
     * target application version the source put into the User Spot envelope. The send path is the
     * production envelope encoder, the envelope decoder the source state machine reads, and the
     * generated command 40 encoder. The PREPARE fields mirror the state machine's projection
     * (ZLinkCanonicalRelocationStateMachine source prepare): object fence from the primary
     * participant and the envelope, application version from the envelope. The manifest describes
     * the golden payload, because golden A's manifest is not that of an envelope.
     */
    @Test
    void prepareSendPathMatchesCanonicalWireRegressionTargetVersion() throws Exception {
        var golden =
                new ObjectMapper()
                        .readTree(
                                Files.readString(
                                        ZLinkWireFiles.golden(
                                                "canonical-wire-regressions-v1.json")))
                        .path("A");
        var v2Golden =
                new ObjectMapper()
                        .readTree(
                                Files.readString(
                                        ZLinkWireFiles.golden(
                                                "canonical-wire-regressions-v2.json")))
                        .path("canonical")
                        .get(0);
        assertEquals("A", v2Golden.path("legacy").asText());
        var hex = HexFormat.of();
        long targetApplicationVersion =
                Long.parseLong(golden.path("targetApplicationVersion").asText());
        assertEquals(
                golden.path("expected").path("applicationVersion").asText(),
                Long.toString(targetApplicationVersion));
        UUID relocationId = new UUID(4, 5);
        var primary =
                new ZLinkSpotRetireControl.ParticipantFence(
                        "spot/spot-1", 2, "spot-1", "room", false, 9, 10);
        byte[] envelopeBytes =
                ZLinkCanonicalUserSpotRelocationEnvelope.encode(
                        new ZLinkUserSpotAggregateStagingOwner.Request(
                                TestSpot.class,
                                "room",
                                "spot-1",
                                9,
                                new byte[0],
                                false,
                                new byte[0],
                                List.of(),
                                Map.of()),
                        relocationId,
                        primary.sourceAuthorityOwnerGeneration(),
                        targetApplicationVersion,
                        List.of(primary));
        var envelope = ZLinkRelocationStreamFixture.decode(envelopeBytes);
        RoutingId sourceNode = RoutingId.from("node-a");
        var prepare =
                new ZLinkCanonicalRelocationProtocol.Prepare(
                        relocationId,
                        6,
                        new ZLinkCanonicalRelocationProtocol.Coordinator(
                                "coordinator", 7, sourceNode, 11, "store-3"),
                        new ZLinkCanonicalRelocationProtocol.Target(
                                RoutingId.from("node-b"), 12, "target-owner", 8),
                        ZLinkCanonicalRelocationProtocol.SOURCE,
                        new ZLinkCanonicalRelocationProtocol.ObjectFence(
                                primary.placementKind(),
                                primary.objectId(),
                                envelope.object().stableType(),
                                primary.objectGeneration(),
                                envelope.object().expectedAuthorityOwnerGeneration()),
                        sourceNode,
                        11,
                        ZLinkRelocationPayloadTransfer.manifest(
                                hex.parseHex(golden.path("payloadHex").asText()), 12),
                        envelope.applicationVersion(),
                        1_700_000_000_000L);

        assertArrayEquals(
                hex.parseHex(v2Golden.path("framesHex").get(0).asText()),
                ZLinkCanonicalRelocationProtocolTest.encodePrepare(prepare));
    }

    @Test
    void unknownStableTypeAndTrailingBytesAreRejected() {
        RoutingId node = RoutingId.from("node");
        var request =
                new ZLinkUserSpotAggregateStagingOwner.Request(
                        TestSpot.class,
                        "room",
                        "room-a",
                        1,
                        new byte[0],
                        false,
                        new byte[0],
                        List.of(),
                        Map.of());
        UUID relocationId = UUID.randomUUID();
        var participants =
                List.of(
                        new ZLinkSpotRetireControl.ParticipantFence(
                                "spot/room-a", 2, "room-a", "room", false, 1, 1));
        var stage = stage(relocationId, node, node, participants, false);
        byte[] encoded =
                ZLinkCanonicalUserSpotRelocationEnvelope.encode(
                        request, relocationId, 1, 1, participants);

        var root = ZLinkRelocationStreamFixture.decode(encoded);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkCanonicalUserSpotRelocationEnvelope.decode(
                                root, node, (kind, stableType) -> null, stage));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkRelocationStreamFixture.decode(
                                Arrays.copyOf(encoded, encoded.length + 1)));
    }

    private static ZLinkSpotRetireControl.StageRequest stage(
            UUID relocationId,
            RoutingId source,
            RoutingId target,
            List<ZLinkSpotRetireControl.ParticipantFence> participants,
            boolean restoreSpotSnapshot) {
        return new ZLinkSpotRetireControl.StageRequest(
                new ZLinkSpotRetireControl.Fence(relocationId, 1),
                source,
                1,
                "source-owner",
                1,
                target,
                2,
                "target-owner",
                2,
                "mesh",
                "room-a",
                "room",
                false,
                restoreSpotSnapshot,
                ZLinkRelocationStreamFixture.placeholder(),
                participants,
                List.of());
    }

    private static final class TestSpot implements ZLinkSpot<ZLinkActor> {
        @Override
        public ZLinkSpotContext context() {
            return null;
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
}
