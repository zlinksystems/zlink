package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkSpotRelocationReplyRoutesTest {
    @Test
    void unavailableNotificationFailureDoesNotSkipOtherPendingRoutes() {
        var routes = new ZLinkSpotRelocationReplyRoutes();
        var deliveryFailure = new IllegalStateException("reply transport failed");
        AtomicInteger notifications = new AtomicInteger();
        for (long requestId : new long[] {41, 42}) {
            WireRecord accepted =
                    ZLinkAcceptedJournalTestRecords.spot(
                            "source-spot",
                            "room-1",
                            requestId,
                            "room.query",
                            Map.of(),
                            new byte[] {1},
                            requestId);
            var received =
                    new ZLinkBackendReceived(
                            ZLinkBackendRequestResult.OK,
                            Optional.of(RoutingId.from("journal-node")),
                            Optional.of("room-1"),
                            Optional.of(requestId),
                            MetadataFrame.getDefaultInstance(),
                            accepted,
                            List.of(),
                            parts -> {
                                notifications.incrementAndGet();
                                parts.forEach(Message::close);
                                if (requestId == 41) throw deliveryFailure;
                            },
                            () -> {});
            routes.register(accepted, received, "room-1", 1).releaseForRelocation();
        }
        var failure =
                org.junit.jupiter.api.Assertions.assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                routes.failUnavailable(false, "room-1", 1)
                                        .toCompletableFuture()
                                        .join());
        org.junit.jupiter.api.Assertions.assertSame(deliveryFailure, failure.getCause());
        assertEquals(2, notifications.get());
    }

    @Test
    void committedJournalWithAPublishBindsNoReplyRouteForIt() {
        WireRecord publish;
        try (Message payload = Message.from("payload")) {
            publish = ZLinkAcceptedJournalTestRecords.publish("events", "orders", List.of(payload));
        }
        var routes = new ZLinkSpotRelocationReplyRoutes();

        routes.bindCommittedAsync(
                        Map.of("spot", List.of(new ZLinkQueuedWireRecord(1, publish))),
                        new ZLinkSpotRelocationReplyRoutes.TargetFence(
                                RoutingId.from("target-node"), 5, 6))
                .toCompletableFuture()
                .join();
    }

    @Test
    void highBitReplyRouteIdIsAnOpaqueU64() {
        long highBit = Long.MIN_VALUE;
        var relay =
                new ZLinkSpotRelocationReplyRoutes.Relay(
                        new ZLinkSpotRelocationReplyRoutes.OperationId(1, 2),
                        highBit,
                        "room-1",
                        1,
                        "journal-owner",
                        1,
                        RoutingId.from("journal-node"),
                        1,
                        7,
                        9,
                        0,
                        List.of());
        assertEquals(highBit, relay.replyRouteId());
    }

    @Test
    void capturedReplySurvivesReceiveReleaseAndAcknowledgesExactlyOnce() {
        WireRecord accepted =
                ZLinkAcceptedJournalTestRecords.spot(
                        "source-spot", "room-1", 41, "room.query", Map.of(), new byte[] {1});
        AtomicBoolean receiveClosed = new AtomicBoolean();
        AtomicInteger replies = new AtomicInteger();
        var received =
                new ZLinkBackendReceived(
                        ZLinkBackendRequestResult.OK,
                        Optional.of(RoutingId.from("journal-node")),
                        Optional.of("room-1"),
                        Optional.of(41L),
                        MetadataFrame.getDefaultInstance(),
                        accepted,
                        List.of(),
                        parts -> {
                            replies.incrementAndGet();
                            parts.forEach(Message::close);
                        },
                        () -> receiveClosed.set(true));
        var routes = new ZLinkSpotRelocationReplyRoutes();
        var registration = routes.register(accepted, received, "room-1", 1);
        RoutingId target = RoutingId.from("target-node");

        registration.releaseForRelocation();
        routes.bindCommittedAsync(
                        Map.of("spot", List.of(new ZLinkQueuedWireRecord(1, accepted))),
                        new ZLinkSpotRelocationReplyRoutes.TargetFence(target, 7, 9))
                .toCompletableFuture()
                .join();
        var relay =
                new ZLinkSpotRelocationReplyRoutes.Relay(
                        new ZLinkSpotRelocationReplyRoutes.OperationId(1, 2),
                        41,
                        "room-1",
                        1,
                        "journal-owner",
                        1,
                        RoutingId.from("journal-node"),
                        1,
                        7,
                        9,
                        0,
                        List.of(new byte[] {9, 8, 7}));

        assertTrue(receiveClosed.get());
        assertEquals(
                ZLinkSpotRelocationReplyRoutes.Ack.TERMINAL_RECEIVED,
                routes.relay(relay, target).toCompletableFuture().join());
        assertEquals(
                ZLinkSpotRelocationReplyRoutes.Ack.ALREADY_TERMINAL,
                routes.relay(relay, target).toCompletableFuture().join());
        assertEquals(1, replies.get());
        assertEquals(1, routes.size());
    }

    @Test
    void completeLocalDoesNotWaitForABusyRouteLane() throws Exception {
        WireRecord accepted =
                ZLinkAcceptedJournalTestRecords.spot(
                        "source-spot", "room-1", 41, "room.query", Map.of(), new byte[] {1});
        var received =
                new ZLinkBackendReceived(
                        ZLinkBackendRequestResult.OK,
                        Optional.of(RoutingId.from("journal-node")),
                        Optional.of("room-1"),
                        Optional.of(41L),
                        MetadataFrame.getDefaultInstance(),
                        accepted,
                        List.of(),
                        parts -> parts.forEach(Message::close),
                        () -> {});
        var lane = new ZLinkStateLane();
        var routes = new ZLinkSpotRelocationReplyRoutes(lane);
        var registration = routes.register(accepted, received, "room-1", 1);
        var held = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        lane.runAsync(
                () -> {
                    held.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                    return null;
                });
        try {
            assertTrue(held.await(2, TimeUnit.SECONDS));
            var completing = new Thread(registration::completeLocal, "test-completion-callback");
            completing.start();
            completing.join(2_000);
            assertFalse(
                    completing.isAlive(), "a completion callback must not wait for the route lane");
        } finally {
            release.countDown();
        }
        assertEquals(0, routes.size(), "the route is removed in lane order after the busy turn");
    }

    @Test
    void wrongTransportSourceCannotConsumeCapturedReply() {
        WireRecord accepted =
                ZLinkAcceptedJournalTestRecords.spot(
                        "source-spot", "room-1", 41, "room.query", Map.of(), new byte[] {1});
        AtomicInteger replies = new AtomicInteger();
        var received =
                new ZLinkBackendReceived(
                        ZLinkBackendRequestResult.OK,
                        Optional.of(RoutingId.from("journal-node")),
                        Optional.of("room-1"),
                        Optional.of(41L),
                        MetadataFrame.getDefaultInstance(),
                        accepted,
                        List.of(),
                        parts -> replies.incrementAndGet(),
                        () -> {});
        var routes = new ZLinkSpotRelocationReplyRoutes();
        routes.register(accepted, received, "room-1", 1).releaseForRelocation();
        RoutingId target = RoutingId.from("target-node");
        routes.bindCommittedAsync(
                        Map.of("spot", List.of(new ZLinkQueuedWireRecord(1, accepted))),
                        new ZLinkSpotRelocationReplyRoutes.TargetFence(target, 7, 9))
                .toCompletableFuture()
                .join();

        var ack =
                routes.relay(
                                new ZLinkSpotRelocationReplyRoutes.Relay(
                                        new ZLinkSpotRelocationReplyRoutes.OperationId(1, 2),
                                        41,
                                        "room-1",
                                        1,
                                        "journal-owner",
                                        1,
                                        RoutingId.from("journal-node"),
                                        1,
                                        7,
                                        9,
                                        0,
                                        List.of(new byte[] {1})),
                                RoutingId.from("spoofed-target"))
                        .toCompletableFuture()
                        .join();

        assertEquals(ZLinkSpotRelocationReplyRoutes.Ack.NOT_ACKNOWLEDGED, ack);
        assertEquals(0, replies.get());
    }

    @Test
    void actorReplyUsesSameClosedAckAndExactFenceComponent() {
        WireRecord accepted =
                ZLinkAcceptedJournalTestRecords.actor(
                        "actor-1", 51, "actor.query", Map.of(), new byte[] {2});
        AtomicBoolean released = new AtomicBoolean();
        AtomicInteger replies = new AtomicInteger();
        var routes = new ZLinkSpotRelocationReplyRoutes();
        routes.registerActor(
                        accepted,
                        "actor-1",
                        1,
                        parts -> {
                            assertArrayEquals(new byte[] {7}, parts.getFirst());
                            replies.incrementAndGet();
                            return CompletableFuture.completedFuture(null);
                        },
                        CompletableFuture::failedFuture,
                        () -> released.set(true))
                .releaseForRelocation();
        RoutingId target = RoutingId.from("actor-target");
        var journal = Map.of("actor:actor-1", List.of(new ZLinkQueuedWireRecord(1, accepted)));
        var abortedFence = new ZLinkSpotRelocationReplyRoutes.TargetFence(target, 5, 6);
        var replacementFence = new ZLinkSpotRelocationReplyRoutes.TargetFence(target, 5, 6);
        routes.bindCommittedAsync(journal, abortedFence).toCompletableFuture().join();
        routes.bindCommittedAsync(journal, replacementFence).toCompletableFuture().join();
        routes.clearCommittedAsync(abortedFence).toCompletableFuture().join();
        var relay =
                new ZLinkSpotRelocationReplyRoutes.Relay(
                        new ZLinkSpotRelocationReplyRoutes.OperationId(1, 2),
                        51,
                        "actor-1",
                        1,
                        "journal-owner",
                        1,
                        RoutingId.from("journal-node"),
                        1,
                        5,
                        6,
                        0,
                        List.of(new byte[] {7}));

        assertTrue(released.get());
        assertEquals(
                ZLinkSpotRelocationReplyRoutes.Ack.TERMINAL_RECEIVED,
                routes.relay(relay, target).toCompletableFuture().join());
        assertEquals(
                ZLinkSpotRelocationReplyRoutes.Ack.ALREADY_TERMINAL,
                routes.relay(relay, target).toCompletableFuture().join());
        assertEquals(1, replies.get());
    }
}
