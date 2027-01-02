package systems.zlink.framework.runtime.actors;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.execution.ZLinkSerialExecutionQueueTestAccess.fixtureRecord;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceMessageFollowWireCodec;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddress;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.spots.ZLinkSpotKind;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

final class ZLinkActorTransferHandoffTest {
    @Test
    void confirmedLaterOwnerCompletesWithoutAFirstTargetFollowRoute() {
        var handoff = new ZLinkActorTransferHandoff();
        try {
            var source = route("node-a", 11, 3);
            var target =
                    new java.util.concurrent.CompletableFuture<
                            ZLinkServiceM6BWireCodec.ActorRouteFence>();
            handoff.stageRelocationRouteAsync("mesh-b", source, ref("node-b", 7), target)
                    .toCompletableFuture()
                    .orTimeout(10, TimeUnit.SECONDS)
                    .join();
            var staged = handoff.messageFollowSource(source).orElseThrow();
            target.complete(null);
            assertTrue(
                    staged.targetReady().toCompletableFuture().isDone(),
                    "a confirmed later owner settles the pending route without waiting for a timer");
            handoff.commitRelocationRouteAsync(source, Duration.ofSeconds(30))
                    .toCompletableFuture()
                    .orTimeout(10, TimeUnit.SECONDS)
                    .join();
            assertEquals(0, handoff.messageFollowSourceCount());
        } finally {
            handoff.close();
        }
    }

    @Test
    void closePreservesSourceRemovalFailuresAndRetiresEveryOwnedSource() {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        IllegalStateException first = new IllegalStateException("first removal failed");
        IllegalStateException second = new IllegalStateException("second removal failed");
        List<String> removed = new ArrayList<>();
        handoff.retain(
                "first",
                "game",
                ref("source", 1),
                ref("target", 2),
                "game",
                Duration.ofMinutes(1),
                source -> {
                    removed.add("first");
                    throw first;
                });
        handoff.retain(
                "second",
                "game",
                ref("source", 3),
                ref("target", 4),
                "game",
                Duration.ofMinutes(1),
                source -> {
                    removed.add("second");
                    throw second;
                });

        IllegalStateException failure = assertThrows(IllegalStateException.class, handoff::close);

        assertTrue(failure == first || failure == second);
        assertArrayEquals(
                new Throwable[] {failure == first ? second : first}, failure.getSuppressed());
        assertEquals(java.util.Set.of("first", "second"), java.util.Set.copyOf(removed));
        assertEquals(0, handoff.messageFollowSourceCount());
    }

    @Test
    void sourceRemovalFailureDoesNotLeaveOwnedPacketsPending() {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        IllegalStateException removalFailure = new IllegalStateException("source removal failed");
        handoff.retain(
                "source",
                "game",
                ref("source", 1),
                ref("target", 2),
                "game",
                Duration.ofMinutes(1),
                source -> {
                    throw removalFailure;
                });
        handoff.begin("actor");
        List<ZLinkActorHandoffPacket> packets =
                List.of(capture(handoff, "P1", Map.of()), capture(handoff, "P2", Map.of()));
        assertSame(removalFailure, assertThrows(IllegalStateException.class, handoff::close));
        for (ZLinkActorHandoffPacket packet : packets) {
            assertTrue(packet.reply().toCompletableFuture().isCompletedExceptionally());
        }
    }

    @Test
    void inFlightHandoffKeepsArrivalOrder() {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        handoff.begin("actor");
        capture(handoff, "P1", Map.of());
        capture(handoff, "P2", Map.of());
        capture(handoff, "P3", Map.of());

        List<ZLinkActorHandoffPacket> backlog = handoff.take("actor");
        assertEquals(
                List.of("P1", "P2", "P3"),
                backlog.stream().map(packet -> packet.header().packetName()).toList());
        assertTrue(backlog.get(0).arrivalIndex() < backlog.get(1).arrivalIndex());
        assertTrue(backlog.get(1).arrivalIndex() < backlog.get(2).arrivalIndex());
        backlog.forEach(ZLinkActorHandoffPacket::close);
    }

    @Test
    void packetsAfterCommitSnapshotRemainBehindSnapshot() {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        handoff.begin("actor");
        capture(handoff, "B1", Map.of());
        capture(handoff, "B2", Map.of());
        List<ZLinkActorHandoffPacket> committed = handoff.take("actor");
        capture(handoff, "D1", Map.of());
        List<ZLinkActorHandoffPacket> trailing = handoff.finish("actor");

        assertEquals(
                List.of("B1", "B2", "D1"),
                Stream.concat(committed.stream(), trailing.stream())
                        .map(packet -> packet.header().packetName())
                        .toList());
        committed.forEach(ZLinkActorHandoffPacket::close);
        trailing.forEach(ZLinkActorHandoffPacket::close);
    }

    @Test
    void boundSessionRouteMetadataSurvivesHandoff() {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        handoff.begin("actor");
        capture(handoff, "S1", Map.of("actor-id", "actor", "session", "bound-1"));

        ZLinkActorHandoffPacket packet = handoff.take("actor").get(0);
        assertEquals("actor", packet.header().metadata().get("actor-id"));
        assertEquals("bound-1", packet.header().metadata().get("session"));
        packet.close();
    }

    @Test
    void canonicalAcceptedJournalSurvivesHandoff() {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        handoff.begin("actor");
        byte[] journal = new byte[] {9, 8, 7, 6};
        try (Message payload = Message.from("payload")) {
            handoff.capture(
                    "actor",
                    new ZLinkStreamHeader("DeferredSend", Map.of(), Optional.empty()),
                    payload,
                    null,
                    fixtureRecord(journal));
        }

        ZLinkActorHandoffPacket packet = handoff.take("actor").get(0);
        assertArrayEquals(journal, packet.acceptedJournalRecord().payload());
        byte[] copy = packet.acceptedJournalRecord().payload();
        copy[0] = 0;
        assertArrayEquals(journal, packet.acceptedJournalRecord().payload());
        packet.close();
    }

    @Test
    void messageFollowDurationRemovesRoute() throws Exception {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        try {
            CountDownLatch removed = new CountDownLatch(1);
            try (var gate = pauseRetirements(handoff, "gate-retain")) {
                handoff.retain(
                        "actor",
                        "game",
                        ref("source", 1),
                        ref("target", 2),
                        "game",
                        Duration.ofMillis(25),
                        ignored -> removed.countDown());

                assertEquals(1, handoff.messageFollowSourceCount());
                gate.release();
            }
            assertTrue(removed.await(5, TimeUnit.SECONDS));
            assertEquals(0, handoff.messageFollowSourceCount());
        } finally {
            handoff.close();
        }
    }

    @Test
    void relocationFollowDurationStartsOnlyWhenTargetCommitIsObserved() throws Exception {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        try {
            var source = route("node-a", 11, 3);
            var target = route("node-b", 12, 5);
            handoff.stageRelocationRoute("mesh-b", source, target, rawRoute(target));

            CountDownLatch preCommitWindow = new CountDownLatch(1);
            handoff.retain(
                    "pre-commit-probe",
                    "probe",
                    ref("probe-src", 1),
                    ref("probe-dst", 2),
                    "probe",
                    Duration.ofMillis(25),
                    ignored -> preCommitWindow.countDown());
            assertTrue(preCommitWindow.await(5, TimeUnit.SECONDS));
            assertTrue(
                    handoff.messageFollowSource(source).isPresent(),
                    "pre-commit capture time must not consume Message Follow duration");
            var committedTarget = route("node-b", 12, 8);
            handoff.refreshRelocationRoute(source, committedTarget, rawRoute(committedTarget));

            CountDownLatch postExpiryProbe = new CountDownLatch(1);
            try (var gate = pauseRetirements(handoff, "gate-commit")) {
                handoff.commitRelocationRoute(source, Duration.ofMillis(25));
                handoff.retain(
                        "post-expiry-probe",
                        "probe",
                        ref("post-src", 1),
                        ref("post-dst", 2),
                        "probe",
                        Duration.ofMillis(30),
                        ignored -> postExpiryProbe.countDown());
                assertEquals(
                        committedTarget,
                        handoff.messageFollowSource(source).orElseThrow().targetRoute(),
                        "commit must retain the authority generation returned by target CAS");
                gate.release();
            }
            assertTrue(postExpiryProbe.await(5, TimeUnit.SECONDS));
            assertTrue(handoff.messageFollowSource(source).isEmpty());
        } finally {
            handoff.close();
        }
    }

    private static RetirementGate pauseRetirements(ZLinkActorTransferHandoff handoff, String gateId)
            throws InterruptedException {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        handoff.retain(
                gateId,
                "gate",
                ref(gateId + "-src", 1),
                ref(gateId + "-dst", 2),
                "gate",
                Duration.ofMillis(1),
                ignored -> {
                    entered.countDown();
                    try {
                        release.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                });
        assertTrue(entered.await(5, TimeUnit.SECONDS));
        return new RetirementGate(release);
    }

    private record RetirementGate(CountDownLatch latch) implements AutoCloseable {
        void release() {
            latch.countDown();
        }

        @Override
        public void close() {
            latch.countDown();
        }
    }

    @Test
    void zeroDurationCommitsRelocationWithoutCreatingFollowRoute() {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        var source = route("node-a", 11, 3);
        var target = route("node-b", 12, 5);
        handoff.stageRelocationRoute("mesh-b", source, target, rawRoute(target));

        handoff.commitRelocationRoute(source, Duration.ZERO);

        assertTrue(handoff.messageFollowSource(source).isEmpty());
        assertEquals(0, handoff.messageFollowSourceCount());
        handoff.close();
    }

    @Test
    void oldTenureExpiryCannotRemoveReinstalledActorRoute() throws Exception {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        var firstSource = route("node-a", 11, 3);
        var firstTarget = route("node-b", 12, 5);
        var secondSource = route("node-b", 13, 7);
        var secondTarget = route("node-a", 14, 9);
        handoff.stageRelocationRoute("mesh-b", firstSource, firstTarget, rawRoute(firstTarget));
        handoff.commitRelocationRoute(firstSource, Duration.ofMillis(25));
        handoff.stageRelocationRoute("mesh-a", secondSource, secondTarget, rawRoute(secondTarget));
        handoff.commitRelocationRoute(secondSource, Duration.ofMinutes(1));

        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (handoff.messageFollowSource(firstSource).isPresent()) {
            assertTrue(System.nanoTime() < deadline, "the first route did not expire");
            Thread.sleep(1);
        }
        assertTrue(handoff.messageFollowSource(secondSource).isPresent());
        assertEquals(1, handoff.messageFollowSourceCount());
        handoff.close();
    }

    @Test
    void multiHopRelocationChainRetainsEachExactSourceTargetTenure() {
        ZLinkActorTransferHandoff firstOwner = new ZLinkActorTransferHandoff();
        ZLinkActorTransferHandoff secondOwner = new ZLinkActorTransferHandoff();
        var routeA = route("node-a", 11, 3);
        var routeB = route("node-b", 12, 5);
        var routeC = route("node-c", 13, 7);
        firstOwner.stageRelocationRoute("mesh-b", routeA, routeB, rawRoute(routeB));
        firstOwner.commitRelocationRoute(routeA, Duration.ofMinutes(1));
        secondOwner.stageRelocationRoute("mesh-c", routeB, routeC, rawRoute(routeC));
        secondOwner.commitRelocationRoute(routeB, Duration.ofMinutes(1));

        assertEquals(routeB, firstOwner.messageFollowSource(routeA).orElseThrow().targetRoute());
        assertEquals(routeC, secondOwner.messageFollowSource(routeB).orElseThrow().targetRoute());
        firstOwner.close();
        secondOwner.close();
    }

    @Test
    void repeatedRelocationReplacesMessageFollowRouteWithoutLeakingEntries() throws Exception {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        List<Long> removedTargets = new CopyOnWriteArrayList<>();
        CountDownLatch removed = new CountDownLatch(2);
        handoff.retain(
                "actor",
                "game",
                ref("source", 1),
                ref("target", 2),
                "game",
                Duration.ofMillis(30),
                source -> {
                    removedTargets.add(source.targetActorRef().generation());
                    removed.countDown();
                });
        handoff.retain(
                "actor",
                "game",
                ref("source", 3),
                ref("target", 4),
                "game",
                Duration.ofMillis(60),
                source -> {
                    removedTargets.add(source.targetActorRef().generation());
                    removed.countDown();
                });

        assertEquals(1, handoff.messageFollowSourceCount());
        assertEquals(
                4,
                handoff.messageFollowSource("actor").orElseThrow().targetActorRef().generation());
        assertTrue(removed.await(1, TimeUnit.SECONDS));
        assertEquals(List.of(2L, 4L), removedTargets);
        assertEquals(0, handoff.messageFollowSourceCount());
        handoff.close();
    }

    @Test
    void closeRemovesOwnedMessageFollowRoutesImmediately() {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        List<Long> removedTargets = new CopyOnWriteArrayList<>();
        handoff.retain(
                "actor",
                "game",
                ref("source", 1),
                ref("target", 2),
                "game",
                Duration.ofMinutes(1),
                source -> removedTargets.add(source.targetActorRef().generation()));

        handoff.close();

        assertEquals(List.of(2L), removedTargets);
        assertEquals(0, handoff.messageFollowSourceCount());
    }

    @Test
    void inFlightRequestPreservesReplyCorrelationFraming() {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        handoff.begin("actor");
        ZLinkStreamHeader header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.REQUEST,
                        ZLinkStreamCodec.JSON,
                        EnumSet.of(ZLinkStreamHeaderFlag.HAS_METADATA),
                        Optional.of(77L),
                        "ProbeReq",
                        Map.of("trace", "handoff"),
                        Optional.of("corr-77"));
        ZLinkActorReplyRoute route =
                new ZLinkActorReplyRoute(
                        ref("source", 9),
                        RoutingId.from("caller-node"),
                        RoutingId.from("caller-session"),
                        91L,
                        5);
        try (Message payload = Message.from(new byte[] {1})) {
            handoff.capture("actor", header, payload, route, fixtureRecord(new byte[] {1}));
        }

        ZLinkActorHandoffPacket packet = handoff.take("actor").get(0);
        assertEquals(Optional.of(77L), packet.header().requestSequence());
        assertEquals(Optional.of("corr-77"), packet.header().correlationId());
        assertEquals("handoff", packet.header().metadata().get("trace"));
        assertEquals(route, packet.replyRoute());
        packet.close();
    }

    //  The committed Message Follow route has no message-count or stored-size
    //  bound, so a large backlog of oversized records is accepted.
    @Test
    void committedMessageFollowRouteHasNoVolumeBound() {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        handoff.retain(
                "actor",
                "game",
                ref("source", 7),
                ref("target", 7),
                "game",
                Duration.ofMinutes(1),
                ignored -> {});
        List<CompletableFuture<Void>> pending = new ArrayList<>();
        for (int index = 0; index < 2048; index++) {
            CompletableFuture<Void> operation = new CompletableFuture<>();
            pending.add(operation);
            handoff.follow("actor", 7, 64L * 1024 * 1024, () -> operation);
        }
        pending.forEach(value -> value.complete(null));
        handoff.close();
    }

    @Test
    void messageFollowRejectsDifferentObjectGeneration() {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        handoff.retain(
                "actor",
                "game",
                ref("source", 7),
                ref("target", 7),
                "game",
                Duration.ofMinutes(1),
                ignored -> {});

        CompletionException failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                handoff.follow(
                                                "actor",
                                                8,
                                                1,
                                                () -> CompletableFuture.completedFuture(null))
                                        .toCompletableFuture()
                                        .orTimeout(10, TimeUnit.SECONDS)
                                        .join());
        assertEquals(
                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                ((ZLinkFrameworkException) failure.getCause()).kind());
        handoff.close();
    }

    @Test
    void missingMessageFollowRouteIsUnavailable() {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();

        CompletionException failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                handoff.follow(
                                                "actor",
                                                7,
                                                1,
                                                () -> CompletableFuture.completedFuture(null))
                                        .toCompletableFuture()
                                        .orTimeout(10, TimeUnit.SECONDS)
                                        .join());

        assertEquals(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                ((ZLinkFrameworkException) failure.getCause()).kind());
        handoff.close();
    }

    @Test
    void precommitBacklogHasNoPerTransferLimit() {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        handoff.begin("actor");
        for (int index = 0; index < 2048; index++) {
            capture(handoff, "P" + index, Map.of());
        }
        assertEquals(2048, handoff.pendingCount("actor"));
        handoff.close();
    }

    @Test
    void precommitBacklogHasNoSixteenMebibyteRelocationLimit() {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        handoff.begin("actor");
        try (Message payload = Message.from(new byte[17 * 1024 * 1024])) {
            handoff.capture(
                    "actor",
                    new ZLinkStreamHeader("Large", Map.of(), Optional.empty()),
                    payload,
                    null,
                    fixtureRecord(new byte[] {1}));
        }

        assertEquals(1, handoff.pendingCount("actor"));
        handoff.finish("actor").forEach(ZLinkActorHandoffPacket::close);
        handoff.close();
    }

    @Test
    void messageFollowNoticeSaturatesLogicalQueueDiagnosticsAtUint32() {
        var source =
                new ZLinkServiceMessageFollowWireCodec.ActorRoute(
                        "actor", 7, RoutingId.from("source"), 2, 3, 4);
        var target =
                new ZLinkServiceMessageFollowWireCodec.ActorRoute(
                        "actor", 7, RoutingId.from("target"), 5, 6, 7);
        long overUint32 = 0x1_0000_0000L + 19L;

        var notice =
                ZLinkActorRuntime.messageFollowNotice(
                        source,
                        target,
                        1,
                        new ZLinkActorTransferHandoff.MessageFollowQueueSnapshot(
                                overUint32, overUint32 + 1),
                        11,
                        13,
                        17);

        assertEquals(0xffff_ffffL, notice.queuedMessages());
        assertEquals(0xffff_ffffL, notice.queuedBytes());
        assertEquals(
                notice,
                new ZLinkServiceMessageFollowWireCodec()
                        .decode(new ZLinkServiceMessageFollowWireCodec().encode(notice)));
    }

    @Test
    void messageFollowNoticeClaimIsSingleUseUntilMatchingClaimIsAborted() {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute =
                new ZLinkServiceMessageFollowWireCodec.ActorRoute(
                        "actor", 7, RoutingId.from("source"), 2, 3, 4);
        ZLinkServiceMessageFollowWireCodec.ActorRoute targetRoute =
                new ZLinkServiceMessageFollowWireCodec.ActorRoute(
                        "actor", 7, RoutingId.from("target"), 5, 6, 7);
        SpotTransportAddress targetAddress =
                new SpotTransportAddress(
                        "router", RoutingId.from("target"), "spot", 7, 5, 6, 7, ZLinkSpotKind.USER);
        handoff.retain(
                "actor",
                "first",
                ref("source", 7),
                ref("target", 7),
                targetAddress,
                "second",
                sourceRoute,
                targetRoute,
                Duration.ofMinutes(1),
                ignored -> {});

        ZLinkActorTransferHandoff.MessageFollowSource source =
                handoff.messageFollowSource("actor").orElseThrow();
        assertEquals("second", source.targetMeshName());
        assertNotEquals(source.targetAddress().routerChannelId(), source.targetMeshName());
        ZLinkServiceMessageFollowWireCodec.ActorRoute newerSourceRoute =
                new ZLinkServiceMessageFollowWireCodec.ActorRoute(
                        "actor", 7, RoutingId.from("source"), 2, 4, 4);
        assertTrue(source.matchesSourceRoute(sourceRoute));
        assertFalse(source.matchesSourceRoute(newerSourceRoute));
        assertTrue(source.beginMessageFollowNotice(newerSourceRoute).isEmpty());
        ZLinkMessageFollowSuppressionRegistry.Claim first =
                source.beginMessageFollowNotice(sourceRoute).orElseThrow();
        assertTrue(source.beginMessageFollowNotice(sourceRoute).isEmpty());

        source.abortMessageFollowNotice(first);
        assertTrue(source.beginMessageFollowNotice(sourceRoute).isPresent());
        handoff.close();
    }

    @Test
    void messageFollowQueueSnapshotSurvivesCompletionRelease() {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        handoff.retain(
                "actor",
                "game",
                ref("source", 7),
                ref("target", 7),
                "game",
                Duration.ofMinutes(1),
                ignored -> {});
        CompletableFuture<String> operation = new CompletableFuture<>();

        CompletionStage<ZLinkActorTransferHandoff.FollowResult<String>> result =
                handoff.followWithQueueSnapshot("actor", 7, 3, () -> operation);
        ZLinkActorTransferHandoff.MessageFollowSource source =
                handoff.messageFollowSource("actor").orElseThrow();
        assertEquals(1, source.pendingMessages());
        assertEquals(3, source.pendingBytes());

        operation.complete("relayed");
        ZLinkActorTransferHandoff.FollowResult<String> completed =
                result.toCompletableFuture().orTimeout(10, TimeUnit.SECONDS).join();
        assertEquals("relayed", completed.value());
        assertEquals(1, completed.queue().messages());
        assertEquals(3, completed.queue().bytes());
        assertEquals(0, source.pendingMessages());
        assertEquals(0, source.pendingBytes());
        handoff.close();
    }

    @Test
    void sameNodeActorHandoffPreservesTerminalRequestFailureExactlyOnce() {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        try {
            handoff.retain(
                    "actor",
                    "same-mesh",
                    ref("same-node", 7),
                    ref("same-node", 7),
                    "same-mesh",
                    Duration.ofMinutes(1),
                    ignored -> {});
            var failure =
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "same-node target rejected request",
                            null,
                            Map.of(
                                    "user.code", "same-node-closed",
                                    "user.request", "same-node-payload"));
            var submitted = new CompletableFuture<String>();
            int[] submissions = {0};

            CompletionStage<String> result =
                    handoff.follow(
                            "actor",
                            7,
                            4,
                            () -> {
                                submissions[0]++;
                                return submitted;
                            });
            assertEquals(1, handoff.messageFollowSource("actor").orElseThrow().pendingMessages());
            assertEquals(4, handoff.messageFollowSource("actor").orElseThrow().pendingBytes());

            submitted.completeExceptionally(failure);
            CompletionException observed =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    result.toCompletableFuture()
                                            .orTimeout(10, TimeUnit.SECONDS)
                                            .join());
            assertSame(failure, observed.getCause());
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, failure.kind());
            assertEquals("same-node-closed", failure.metadata().get("user.code"));
            assertEquals("same-node-payload", failure.metadata().get("user.request"));
            assertEquals(1, submissions[0]);
            assertEquals(0, handoff.messageFollowSource("actor").orElseThrow().pendingMessages());
            assertEquals(0, handoff.messageFollowSource("actor").orElseThrow().pendingBytes());
        } finally {
            handoff.close();
        }
    }

    @Test
    void rejectedFollowSubmissionPreservesTerminalErrorAndReleasesBudget() {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        try {
            handoff.retain(
                    "actor",
                    "same-mesh",
                    ref("same-node", 7),
                    ref("same-node", 7),
                    "same-mesh",
                    Duration.ofMinutes(1),
                    ignored -> {});
            var rejection =
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "actor-route-unavailable",
                            null,
                            Map.of(
                                    "user.code", "actor-route-closed",
                                    "user.request", "rejected-payload"));
            int[] submissions = {0};

            CompletionException observed =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    handoff.follow(
                                                    "actor",
                                                    7,
                                                    4,
                                                    () -> {
                                                        submissions[0]++;
                                                        throw rejection;
                                                    })
                                            .toCompletableFuture()
                                            .orTimeout(10, TimeUnit.SECONDS)
                                            .join());

            assertSame(rejection, observed.getCause());
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, rejection.kind());
            assertEquals("actor-route-closed", rejection.metadata().get("user.code"));
            assertEquals("rejected-payload", rejection.metadata().get("user.request"));
            assertEquals(1, submissions[0]);
            assertEquals(0, handoff.messageFollowSource("actor").orElseThrow().pendingMessages());
            assertEquals(0, handoff.messageFollowSource("actor").orElseThrow().pendingBytes());
        } finally {
            handoff.close();
        }
    }

    @Test
    void messageFollowRetainsTargetRouteFenceAtInstallation() {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute =
                new ZLinkServiceMessageFollowWireCodec.ActorRoute(
                        "actor", 7, RoutingId.from("source"), 2, 3, 4);
        ZLinkServiceMessageFollowWireCodec.ActorRoute targetRoute =
                new ZLinkServiceMessageFollowWireCodec.ActorRoute(
                        "actor", 7, RoutingId.from("target"), 11, 13, 17);
        SpotTransportAddress targetAddress =
                new SpotTransportAddress(
                        "router",
                        RoutingId.from("target"),
                        "spot",
                        7,
                        11,
                        13,
                        17,
                        ZLinkSpotKind.USER);
        handoff.retain(
                "actor",
                "first",
                ref("source", 7),
                ref("target", 7),
                targetAddress,
                "second",
                sourceRoute,
                targetRoute,
                Duration.ofMinutes(1),
                ignored -> {});

        assertEquals(sourceRoute, handoff.messageFollowSource("actor").orElseThrow().sourceRoute());
        assertEquals(targetRoute, handoff.messageFollowSource("actor").orElseThrow().targetRoute());
        handoff.close();
    }

    @Test
    void messageFollowRejectsAddressWithoutTargetRouteFence() {
        ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
        SpotTransportAddress targetAddress =
                new SpotTransportAddress(
                        "router",
                        RoutingId.from("target"),
                        "spot",
                        7,
                        11,
                        13,
                        17,
                        ZLinkSpotKind.USER);

        assertThrows(
                IllegalArgumentException.class,
                () ->
                        handoff.retain(
                                "actor",
                                "first",
                                ref("source", 7),
                                ref("target", 7),
                                targetAddress,
                                "second",
                                null,
                                null,
                                Duration.ofMinutes(1),
                                ignored -> {}));
        handoff.close();
    }

    @Test
    void messageFollowTargetRouteMatchesBackendActorRefByFields() {
        RoutingId targetNode = RoutingId.from("target");
        ZLinkStoreLocationResolvers.ActorRoute route =
                new ZLinkStoreLocationResolvers.ActorRoute(
                        new ActorRef("actor", 7, "mesh", targetNode),
                        ZLinkSpotKind.USER,
                        "spot",
                        7,
                        "mesh",
                        targetNode,
                        11,
                        13,
                        17);
        ZLinkBackendActorRef targetActor = new ZLinkBackendActorRef(targetNode, "actor", 7);
        SpotTransportAddress targetAddress =
                new SpotTransportAddress(
                        "router", targetNode, "spot", 7, 11, 13, 17, ZLinkSpotKind.USER);

        assertTrue(
                ZLinkActorRuntime.messageFollowTargetRouteMatches(
                        route, targetActor, targetAddress));
        assertFalse(
                ZLinkActorRuntime.messageFollowTargetRouteMatches(
                        route, new ZLinkBackendActorRef(targetNode, "actor", 8), targetAddress));
    }

    private static ZLinkActorHandoffPacket capture(
            ZLinkActorTransferHandoff handoff, String packetName, Map<String, String> metadata) {
        try (Message payload = Message.from(packetName.getBytes(StandardCharsets.UTF_8))) {
            return handoff.capture(
                    "actor",
                    new ZLinkStreamHeader(packetName, metadata, Optional.empty()),
                    payload,
                    null,
                    fixtureRecord(new byte[] {1}));
        }
    }

    private static ZLinkBackendActorRef ref(String node, long generation) {
        return new ZLinkBackendActorRef(RoutingId.from(node), "actor", generation);
    }

    private static ZLinkServiceMessageFollowWireCodec.ActorRoute route(
            String node, long authorityGeneration, long leaseGeneration) {
        return new ZLinkServiceMessageFollowWireCodec.ActorRoute(
                "actor",
                7,
                RoutingId.from(node),
                authorityGeneration,
                authorityGeneration,
                leaseGeneration);
    }

    private static ZLinkServiceM6BWireCodec.ActorRouteFence rawRoute(
            ZLinkServiceMessageFollowWireCodec.ActorRoute route) {
        return new ZLinkServiceM6BWireCodec.ActorRouteFence(
                new ZLinkBackendActorRef(
                        route.targetNodeRid(), route.actorId(), route.objectGeneration()),
                route.targetNodeGeneration(),
                route.authorityOwnerGeneration(),
                route.ownerLeaseGeneration());
    }
}
